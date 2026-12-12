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

/// Changes no room and sends nothing while the deletion's write transaction is open. Deletes the records of the rooms
/// the account owns alone, removes it from the records of the rooms it owns with others, deletes its stored entries in
/// every other room, and refuses writes that name the account until the returned delivery has done the same to the
/// rooms in memory. That delivery also removes the account's affiliations and remembered roles from every other room.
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
                forget_stored(&*before, transaction, service.domain(), account.as_str())
                    .await
                    .map_err(forget_failure)?;
            }
            let registries = self.registries.to_vec();
            // Runs under the deletion's global ticket, which a room actor may be waiting behind, so it never waits.
            let effects = Effects::new(Vec::new(), move |_| {
                for registry in &registries {
                    registry.forget(guard.account());
                }
                drop(guard);
                Box::pin(async { Ok(()) })
            });
            Ok(effects.deliver)
        })
    }
}

/// Deletes the stored rooms of `domain` whose only owner is `account`, as `read` shows them, rewrites those that name
/// the account with other owners or as holder, and deletes the account's stored entry in every other one. Leaves a
/// record whose owners are unreadable as it is.
async fn forget_stored<R: MucRoomReads, W: MucRoomWrites>(
    read: &R,
    write: &mut W,
    domain: &str,
    account: &str,
) -> Result<(), MucRoomError> {
    let mut after: Option<Box<str>> = None;
    loop {
        let page = read
            .muc_rooms_after(domain, after.as_deref(), STORED_PAGE)
            .await?;
        let last = page.len() < STORED_PAGE.get();
        for stored in &page {
            let named = RoomRecord::owners(&stored.record)
                .is_some_and(|mut owners| owners.any(|owner| owner == account))
                || RoomRecord::holder(&stored.record) == Some(account);
            let rewritten = named
                .then(|| RoomRecord::without_owner(&stored.record, account))
                .flatten();
            if named && rewritten.is_none() {
                write.delete_muc_room(domain, &stored.room).await?;
                continue;
            }
            if let Some(record) = rewritten {
                write.put_muc_room(domain, &stored.room, &record).await?;
            }
            write
                .delete_muc_affiliation(domain, &stored.room, account)
                .await?;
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
