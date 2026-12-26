// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::{BookmarkReads, BookmarkSource};
use lonewolf_storage::private::PrivateXmlReads;
use lonewolf_storage::pubsub::PubsubReads;
use lonewolf_storage::{Storage, WriteTransaction};
use lonewolf_util::arena::ChunkAllocator;

use super::super::metrics::{ChangeSource, ImportOutcome};
use super::super::{Denial, Pace, Pep, news_of, storage_refusal, unix_now};
use super::node::last_item;
use super::{
    Document, LIST_DECODE, ListFault, StoredList, Tally, encode_room, has_valid_id, is_imported,
    load_list, mark_imported, stored_list,
};
use crate::Effects;
use crate::bookmarks::{LEGACY_NAMESPACE, ListMode, NATIVE_NODE, read_legacy};
use crate::delivery::{DeliveryError, DeliveryFuture, DeliveryHandle, FailureKind};
use crate::detached::Unreadable;
use crate::observer::{SessionChange, SessionEvent, SessionObserver};
use crate::pubsub::{
    Edit, Edited, Profile, Refusal, close_node, edit, every_item_id, item_limit, unreadable,
};

/// Adds the bookmarks of the lists stored before to the native ones, once for each account and method, when a session
/// starts. The session waits for it, so that its first request finds all bookmarks.
pub(in crate::pep) struct BookmarkImport<S> {
    pub(in crate::pep) pep: Arc<Pep<S>>,
    /// The first one that holds a room decides about its fields.
    pub(in crate::pep) sources: &'static [BookmarkSource],
}

impl<A: ChunkAllocator, S: Storage> SessionObserver<A, S> for BookmarkImport<S> {
    fn session_changed<'a>(
        &'a self,
        change: SessionChange<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move {
            if !matches!(change.event, SessionEvent::Bound) {
                return Ok(());
            }
            let owner = AccountKey::try_from(change.session.bare()).map_err(|_| DeliveryError)?;
            for source in self.sources {
                match self.pep.import(&owner, *source, storage, delivery).await {
                    Ok(Some(effects)) => (effects.deliver)(delivery).await?,
                    Ok(None) => {}
                    Err(denial) => {
                        self.pep
                            .metrics
                            .bookmark_import(*source, ImportOutcome::Failed);
                        log_failure(&owner, denial);
                        // A later list must not bring a room that this one holds with other fields.
                        break;
                    }
                }
            }
            Ok(())
        })
    }
}

/// The rooms of a stored list, ready to be stored as items.
#[derive(Default)]
struct Candidates {
    /// The payload is missing for a room that exceeds the limits of an item.
    rooms: Vec<(String, Option<String>)>,
    /// The entries without an address.
    skipped: usize,
}

impl Candidates {
    async fn load(owner: &AccountKey, xml: &StoredList, profile: &Profile) -> Result<Self, Denial> {
        match load_list(xml).await {
            Ok(document) => Self::read(&document, profile).await,
            // No later attempt can read it either.
            Err(error @ Unreadable::Corrupt) => {
                log_failure(owner, unreadable(error, LIST_DECODE).into());
                Ok(Self::default())
            }
            Err(error @ Unreadable::Overloaded) => Err(unreadable(error, LIST_DECODE).into()),
        }
    }

    async fn read(document: &Document, profile: &Profile) -> Result<Self, Denial> {
        let list = document
            .value()
            .resolve(document.arena())
            .map_err(Refusal::from)?;
        let list = read_legacy(&list, ListMode::Lenient).map_err(|_| Refusal::Internal)?;
        let mut rooms = Vec::with_capacity(list.rooms().len());
        let mut pace = Pace::default();
        for room in list.rooms() {
            let payload = match encode_room(room, None, profile).await {
                Ok(payload) => has_valid_id(room).then_some(payload),
                Err(
                    Denial::List(ListFault::RoomTooBig { .. })
                    | Denial::Refused(Refusal::PayloadTooComplex),
                ) => None,
                Err(denial) => return Err(denial),
            };
            pace.spend(payload.as_ref().map_or(0, String::len)).await;
            rooms.push((room.jid.into(), payload));
        }
        Ok(Self {
            rooms,
            skipped: list.skipped(),
        })
    }
}

impl<S: Storage> Pep<S> {
    /// Returns nothing when there was nothing to import. Announce the effects before anything else, because nothing
    /// else orders them among the changes of the account.
    async fn import<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        source: BookmarkSource,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<Option<Effects<A>>, Denial> {
        let snapshot = storage
            .begin_read()
            .await
            .map_err(|error| storage_refusal(&error, "bookmark_import_read"))?;
        let pending = pending_list(owner, source, &snapshot).await?;
        drop(snapshot);
        let Some(xml) = pending else {
            return Ok(None);
        };
        let context = self.owned(owner)?;
        // Every other write of the server waits while a write transaction is open, so this comes first.
        let mut candidates = Candidates::load(owner, &xml, context.profile).await?;

        let mut transaction = storage
            .begin_write()
            .await
            .map_err(|error| storage_refusal(&error, "bookmark_import_write"))?;
        // Meanwhile another session can have imported or replaced the list, or the account can be gone.
        if pending_list(owner, source, &transaction).await? != Some(xml) {
            return Ok(None);
        }
        let skipped = candidates.skipped;
        let ids = every_item_id(&context, NATIVE_NODE, &transaction).await?;
        let free = item_limit(&context, NATIVE_NODE, &transaction)
            .await?
            .saturating_sub(ids.len());
        let ids: HashSet<_> = ids.into_iter().collect();
        let mut tally = Tally::default();
        let mut left_out = 0;
        let mut published = Vec::new();
        for (id, payload) in &mut candidates.rooms {
            if ids.contains(id) {
                tally.unchanged += 1;
                continue;
            }
            match payload.take() {
                Some(payload) if published.len() < free => published.push((id.as_str(), payload)),
                _ => left_out += 1,
            }
        }
        left_out += published.len();
        let additions = Edit {
            node: NATIVE_NODE,
            removed: Vec::new(),
            published,
            publisher: owner.as_str(),
            published_at: unix_now(),
        };
        let Edited { mut applied, .. } = edit(&context, additions, &mut transaction).await?;
        tally.added = applied.published.len();
        left_out -= tally.added;
        tally.skipped = skipped + left_out;
        if source == BookmarkSource::LegacyNode {
            close_node(&context, LEGACY_NAMESPACE, &mut transaction).await?;
        }
        mark_imported(owner, source, &mut transaction).await?;
        let announcement = self
            .notifier
            .prepare(
                owner,
                owner.as_str(),
                &mut applied,
                &mut transaction,
                (delivery, None),
            )
            .await?;
        transaction
            .commit()
            .await
            .map_err(|error| storage_refusal(&error, "bookmark_import_commit"))?;
        let outcome = match (left_out, tally.added) {
            (0, 0) => ImportOutcome::Nothing,
            (0, _) => ImportOutcome::Imported,
            _ => ImportOutcome::Limit,
        };
        if left_out > 0 {
            tracing::warn!(
                account_jid = ?owner.as_str(),
                added = tally.added,
                left_out,
                "bookmark import reached a limit"
            );
        }
        Ok(Some(self.effects(
            move |metrics| {
                metrics.bookmark_import(source, outcome);
                tally.record(ChangeSource::Import, metrics);
            },
            news_of(owner, announcement),
        )))
    }
}

/// The stored list, unless the account needs no import anymore.
async fn pending_list<T: BookmarkReads + PrivateXmlReads + PubsubReads>(
    owner: &AccountKey,
    source: BookmarkSource,
    transaction: &T,
) -> Result<Option<StoredList>, Refusal> {
    if is_imported(owner, source, transaction).await? {
        return Ok(None);
    }
    match source {
        BookmarkSource::PrivateXml => stored_list(owner, transaction).await,
        BookmarkSource::LegacyNode => {
            let item = last_item(owner, LEGACY_NAMESPACE, transaction).await?;
            Ok(item.map(|item| Ok(item.payload.into())))
        }
    }
}

fn log_failure(owner: &AccountKey, denial: Denial) {
    let (failure_kind, operation) = match denial {
        Denial::Refused(Refusal::Storage { kind, operation }) => {
            (FailureKind::Storage(kind).as_str(), operation)
        }
        _ => ("internal", "bookmark_import"),
    };
    tracing::error!(
        failure_kind,
        operation,
        account_jid = ?owner.as_str(),
        "bookmark import failed"
    );
}
