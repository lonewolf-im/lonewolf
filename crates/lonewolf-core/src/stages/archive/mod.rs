// SPDX-License-Identifier: Apache-2.0

use std::io::Write;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_extension::archive::{
    ArchiveDirection, ArchiveHandler, ArchiveId, ArchiveReport, ArchiveRequest, PreparedEntry,
    STANZA_ID_NAMESPACE, stanza_ids_by,
};
use lonewolf_extension::delivery::{DeliveryError, HandlerError};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::archive::{ArchiveAppend, ArchiveError, ArchiveGuard, NewArchiveEntry};
use lonewolf_storage::{Storage, StorageError, StorageErrorKind};
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    Element, MessageType, StanzaErrorCondition, StanzaErrorText, StanzaType,
};

use super::{Stage, StageFailure};
use crate::delivery::{report_failure, report_handler_failure, storage_failure};
use crate::router::local::SessionLiveness;
use crate::router::{RoutedStanza, RouterHandle};

pub(crate) struct Archived<A: ChunkAllocator> {
    /// Only the recipient may see it, because it can carry an ID of the recipient's archive.
    pub(crate) stanza: RoutedStanza<A>,
    /// The message as the sender wrote it, when `stanza` is not that. Replies to the sender repeat this one.
    pub(crate) unstamped: Option<RoutedStanza<A>>,
    pub(crate) sent: Option<ArchiveId>,
    /// Equals `sent` when both parties are one account, which has one entry.
    pub(crate) received: Option<ArchiveId>,
}

impl<A: ChunkAllocator> Archived<A> {
    pub(crate) fn none(stanza: RoutedStanza<A>) -> Self {
        Self {
            stanza,
            unstamped: None,
            sent: None,
            received: None,
        }
    }
}

pub(crate) enum ArchiveStep<A: ChunkAllocator> {
    Accepted(Archived<A>),
    Rejected {
        stanza: RoutedStanza<A>,
        condition: StanzaErrorCondition,
        text: StanzaErrorText,
    },
}

/// Whether a message between these local accounts can be archived, so that it needs a place in the order.
pub(crate) fn applies<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    sender: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    kind: StanzaType,
) -> bool {
    matches!(kind, StanzaType::Message(kind) if kind != MessageType::Error)
        && sender
            .into_iter()
            .chain(recipient)
            .any(|account| router.archive_handler(account.domain()).is_some())
}

struct Side<'a, A: ChunkAllocator> {
    owner: &'a AccountKey,
    handler: &'a Arc<dyn ArchiveHandler<A>>,
    direction: ArchiveDirection,
}

impl<'a, A: ChunkAllocator + Clone> Side<'a, A> {
    fn of(
        router: &'a RouterHandle<A>,
        owner: Option<&'a AccountKey>,
        direction: ArchiveDirection,
    ) -> Option<Self> {
        let owner = owner?;
        let handler = router.archive_handler(owner.domain())?;
        Some(Self {
            owner,
            handler,
            direction,
        })
    }
}

/// Reports a prepared entry when it is dropped, and as failed unless the outcome is known.
struct Reporter<'a, A: ChunkAllocator> {
    side: Side<'a, A>,
    report: ArchiveReport,
}

impl<A: ChunkAllocator> Drop for Reporter<'_, A> {
    fn drop(&mut self) {
        self.side.handler.report(self.side.owner, self.report);
    }
}

#[derive(Default)]
struct Ids {
    sent: Option<ArchiveId>,
    received: Option<ArchiveId>,
}

/// Commits the local sender's and recipient's entries in one transaction before routing.
///
/// The caller must hold the message's turn, and no snapshot, because this waits for the store's writer.
pub(crate) async fn archive_addressed<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    sender: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    liveness: Option<&SessionLiveness>,
) -> Result<ArchiveStep<A>, StageFailure> {
    if !applies(
        stage.router,
        sender,
        recipient,
        routed.resolve()?.stanza_type(),
    ) {
        return Ok(ArchiveStep::Accepted(Archived::none(routed)));
    }
    let same_account = recipient.is_some() && sender == recipient;
    let sides = [
        Side::of(stage.router, sender, ArchiveDirection::Sent),
        Side::of(
            stage.router,
            recipient.filter(|_| !same_account),
            ArchiveDirection::Received,
        ),
    ];
    let received_at = crate::clock::wall_now();
    let prepared = match prepare(stage, &routed, sides, received_at).await? {
        Ok(prepared) => prepared,
        Err(error) => {
            return Ok(ArchiveStep::Rejected {
                stanza: routed,
                condition: error.condition(),
                text: error.text(),
            });
        }
    };
    let mut ids = Ids::default();
    if !prepared.is_empty() {
        if liveness.is_some_and(|session| !session.is_alive()) {
            return Ok(ArchiveStep::Accepted(Archived::none(routed)));
        }
        let Ok(stored) = append(stage, prepared, received_at).await else {
            let condition = StanzaErrorCondition::InternalServerError;
            return Ok(ArchiveStep::Rejected {
                stanza: routed,
                condition,
                text: condition.default_text(),
            });
        };
        ids = stored;
    }
    if same_account {
        ids.received = ids.sent;
    }
    let stamped = match recipient {
        Some(recipient) if stage.router.archive_handler(recipient.domain()).is_some() => {
            stamped(stage, &routed, recipient, ids.received)?
        }
        _ => None,
    };
    let (stanza, unstamped) = match stamped {
        Some(stamped) => (stamped, Some(routed)),
        None => (routed, None),
    };
    Ok(ArchiveStep::Accepted(Archived {
        stanza,
        unstamped,
        sent: ids.sent,
        received: ids.received,
    }))
}

type PreparedSides<'a, A> = Vec<(Reporter<'a, A>, PreparedEntry)>;

async fn prepare<'a, A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: &RoutedStanza<A>,
    sides: [Option<Side<'a, A>>; 2],
    received_at: SystemTime,
) -> Result<Result<PreparedSides<'a, A>, HandlerError>, StageFailure> {
    let view = routed.resolve()?;
    let mut prepared: PreparedSides<'a, A> = Vec::new();
    for side in sides.into_iter().flatten() {
        // Each side needs the whole arena, or a large message could have an entry for only one of its parties.
        let mut scratch = Arena::try_new_in(ArenaConfig::default(), stage.allocator.clone())?;
        // The entry copies the stanza, so the scratch space holds whatever secret made the stanza ask for a wipe.
        if routed.wipes_on_release() {
            scratch.wipe_on_release();
        }
        let peer = match side.direction {
            ArchiveDirection::Sent => view.to()?,
            ArchiveDirection::Received => view.from()?,
        };
        let request = ArchiveRequest {
            owner: side.owner,
            direction: side.direction,
            peer: peer.ok_or(StageFailure)?,
            stanza: routed,
            received_at,
        };
        match side.handler.prepare(request, &mut scratch).await {
            Ok(Some(entry)) => {
                let report = ArchiveReport::Failed;
                prepared.push((Reporter { side, report }, entry));
            }
            Ok(None) => {}
            Err(error) => {
                report_handler_failure(&error, side.owner);
                return Ok(Err(error));
            }
        }
    }
    Ok(Ok(prepared))
}

/// The append failed, and the failure is already logged.
struct AppendFailure;

async fn append<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    prepared: PreparedSides<'_, A>,
    received_at: SystemTime,
) -> Result<Ids, AppendFailure> {
    let received_at = received_at
        .duration_since(UNIX_EPOCH)
        .map_or(0, |age| u64::try_from(age.as_micros()).unwrap_or(u64::MAX));
    let (mut reporters, entries): (Vec<_>, Vec<_>) = prepared
        .into_iter()
        .map(|(reporter, entry)| {
            let owner = reporter.side.owner;
            let entry = NewArchiveEntry {
                archive: owner.as_str().into(),
                guard: ArchiveGuard::Account(owner.clone()),
                received_at,
                peer: entry.peer,
                meta: entry.meta,
                payload: entry.payload,
                max_bytes: entry.max_bytes,
            };
            (reporter, entry)
        })
        .unzip();
    let outcomes = match stage.storage.append_archive(entries).await {
        Ok(outcomes) => outcomes,
        Err(error) => {
            let error = match error {
                ArchiveError::Storage(error) => error,
                ArchiveError::InvalidName => StorageError::new(StorageErrorKind::Other),
            };
            if let Some(Reporter { side, .. }) = reporters.first() {
                report_failure(storage_failure(error, "archive_append"), side.owner);
            }
            return Err(AppendFailure);
        }
    };
    let mut ids = Ids::default();
    for (reporter, outcome) in reporters.iter_mut().zip(outcomes) {
        reporter.report = match outcome {
            ArchiveAppend::Stored { id, evicted } => {
                match reporter.side.direction {
                    ArchiveDirection::Sent => ids.sent = Some(id),
                    ArchiveDirection::Received => ids.received = Some(id),
                }
                ArchiveReport::Stored { evicted }
            }
            ArchiveAppend::GuardMissing => ArchiveReport::NoAccount,
            ArchiveAppend::TooLarge => ArchiveReport::TooLarge,
        };
    }
    Ok(ids)
}

/// The message with every stanza ID that names the recipient replaced with the server's own, or with none.
/// None when that is the message itself.
fn stamped<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: &RoutedStanza<A>,
    recipient: &AccountKey,
    id: Option<ArchiveId>,
) -> Result<Option<RoutedStanza<A>>, StageFailure> {
    let view = routed.resolve()?;
    let new_arena = || Arena::try_new_in(ArenaConfig::default(), stage.allocator.clone());
    let forged = stanza_ids_by(&view, &[recipient.as_str()], || Ok(new_arena()?))
        .map_err(|DeliveryError| StageFailure)?;
    if forged.is_empty() && id.is_none() {
        return Ok(None);
    }
    let mut arena = new_arena()?;
    if routed.wipes_on_release() {
        arena.wipe_on_release();
    }
    let own = id
        .map(|id| {
            let mut buffer = [0; 36];
            write!(buffer.as_mut_slice(), "{id}").map_err(|_| StageFailure)?;
            let id = std::str::from_utf8(&buffer).map_err(|_| StageFailure)?;
            Ok::<_, StageFailure>(
                Element::builder_in("stanza-id", STANZA_ID_NAMESPACE, &mut arena)?
                    .attribute("id", "", id)?
                    .attribute("by", "", recipient.as_str())?
                    .build()?,
            )
        })
        .transpose()?;
    let mut forged = forged.into_iter().peekable();
    let mut position = 0..;
    let mut builder = view.to_builder_in_filtered(&mut arena, |_| {
        let position = position.next();
        Ok(forged.next_if(|forged| Some(*forged) == position).is_none())
    })?;
    if let Some(own) = own {
        builder = builder.child(own)?;
    }
    let stanza = builder.build()?;
    Ok(Some(RoutedStanza::from_parts(stanza, arena)))
}

#[cfg(test)]
mod tests;
