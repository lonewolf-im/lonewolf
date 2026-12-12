// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::muc::{MucRoomError, MucRoomReads, MucRoomWrites};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::StanzaErrorCondition;

use super::room::RoomRecord;
use super::{Muc, STORED_PAGE};
use crate::account::AccountHandler;
use crate::delivery::{Failure, FailureKind, HandlerError, HostLookup};
use crate::{Deliver, Effects, ExtensionFuture};

/// Changes no room and sends nothing while the deletion's write transaction is open. Deletes the account's records
/// and refuses their writes until the returned delivery has ended the account's rooms in memory. That delivery also
/// removes the account's affiliations and remembered roles from every other room.
impl<A: ChunkAllocator, S: Storage> AccountHandler<A, S> for Muc<A> {
    fn forget_account<'a>(
        &'a self,
        transaction: &'a mut S::Write,
        account: &'a AccountKey,
        before: Arc<S::Read>,
        _hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Deliver<A>, HandlerError>> {
        Box::pin(async move {
            let guard = self.forgotten.insert(account.as_str());
            for service in &self.services {
                delete_owned(&*before, transaction, service.domain(), account.as_str())
                    .await
                    .map_err(forget_failure)?;
            }
            let registries = self.registries.to_vec();
            // Runs under the deletion's global ticket, which a room actor may be waiting behind, so it never waits.
            let effects = Effects::new(Vec::new(), move |_| {
                for registry in &registries {
                    registry.forget(guard.owner());
                }
                drop(guard);
                Box::pin(async { Ok(()) })
            });
            Ok(effects.deliver)
        })
    }
}

/// Deletes the records of `domain` that `owner` holds, as `read` shows them. Leaves a record whose owner is unreadable.
async fn delete_owned<R: MucRoomReads, W: MucRoomWrites>(
    read: &R,
    write: &mut W,
    domain: &str,
    owner: &str,
) -> Result<(), MucRoomError> {
    let mut after: Option<Box<str>> = None;
    loop {
        let page = read
            .muc_rooms_after(domain, after.as_deref(), STORED_PAGE)
            .await?;
        let last = page.len() < STORED_PAGE.get();
        for stored in &page {
            if RoomRecord::owner(&stored.record) == Some(owner) {
                write.delete_muc_room(domain, &stored.room).await?;
            }
        }
        after = page.into_iter().last().map(|stored| stored.room);
        if last {
            return Ok(());
        }
    }
}

fn forget_failure(error: MucRoomError) -> HandlerError {
    let kind = match error {
        MucRoomError::Storage(error) => error.kind(),
        MucRoomError::TooLarge => StorageErrorKind::Other,
    };
    HandlerError::Internal {
        condition: StanzaErrorCondition::InternalServerError,
        failure: Failure {
            kind: FailureKind::Storage(kind),
            operation: "muc_room_forget",
        },
    }
}
