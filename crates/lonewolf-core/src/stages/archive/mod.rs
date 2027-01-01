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
use lonewolf_util::arena::{Arena, ArenaConfig, ArenaError, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, Element, MessageType, Stanza, StanzaErrorCondition, StanzaErrorText, StanzaType,
};

use super::{Stage, StageFailure};
use crate::delivery::{report_failure, report_handler_failure, storage_failure};
use crate::router::local::SessionLiveness;
use crate::router::{RoutedStanza, RouterHandle};

/// The ID in a stamped copy until the store assigns the real one, which has the same length.
const PENDING_ID: &str = "00000000-0000-0000-0000-000000000000";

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

/// Whether a message of this type between these local accounts can be archived, so that it needs a place in the order.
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

/// Removes the stanza IDs in the name of an archiving party, then commits the local sender's and recipient's entries in
/// one transaction before routing. An error message only loses these IDs.
///
/// The caller must hold the message's turn, and no snapshot, because this waits for the store's writer.
pub(crate) async fn archive_addressed<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    sender: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    liveness: Option<&SessionLiveness>,
) -> Result<ArchiveStep<A>, StageFailure> {
    let StanzaType::Message(kind) = routed.resolve()?.stanza_type() else {
        return Ok(ArchiveStep::Accepted(Archived::none(routed)));
    };
    let same_account = recipient.is_some() && sender == recipient;
    let mut sides = [
        Side::of(stage.router, sender, ArchiveDirection::Sent),
        Side::of(
            stage.router,
            recipient.filter(|_| !same_account),
            ArchiveDirection::Received,
        ),
    ];
    if sides.iter().all(Option::is_none) {
        return Ok(ArchiveStep::Accepted(Archived::none(routed)));
    }
    let claims = own_ids(stage, &routed, &sides).await?;
    if kind == MessageType::Error {
        sides = [None, None];
    }
    let stripped = if claims.is_empty() {
        None
    } else {
        match without(stage, &routed, &claims) {
            Ok(stripped) => Some(stripped),
            Err(error) if error.exceeds_stanza_limit() => {
                return Ok(rejected(routed, StanzaErrorCondition::PolicyViolation));
            }
            Err(error) => return Err(error.into()),
        }
    };
    let message = stripped.as_ref().unwrap_or(&routed);
    let received_at = crate::clock::wall_now();
    let mut prepared = match prepare(stage, message, sides, received_at).await? {
        Ok(prepared) => prepared,
        Err(error) => {
            return Ok(ArchiveStep::Rejected {
                stanza: routed,
                condition: error.condition(),
                text: error.text(),
            });
        }
    };
    if liveness.is_some_and(|session| !session.is_alive()) {
        prepared.clear();
    }
    let mut stamp = None;
    if let Some(recipient) = recipient
        && let Some(own) = prepared
            .iter()
            .position(|(reporter, _)| reporter.side.owner == recipient)
    {
        match Stamped::new(stage, message, recipient) {
            Ok(stamped) => stamp = Some(stamped),
            Err(error) if error.exceeds_stanza_limit() => {
                let (mut reporter, _) = prepared.swap_remove(own);
                reporter.report = ArchiveReport::TooLarge;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let mut ids = Ids::default();
    if !prepared.is_empty() {
        let Ok(stored) = append(stage, prepared, received_at).await else {
            return Ok(rejected(routed, StanzaErrorCondition::InternalServerError));
        };
        ids = stored;
    }
    if same_account {
        ids.received = ids.sent;
    }
    let delivered = match (stamp, ids.received) {
        (Some(stamp), Some(id)) => Some(stamp.with(id)?),
        _ => stripped,
    };
    let (stanza, unstamped) = match delivered {
        Some(delivered) => (delivered, Some(routed)),
        None => (routed, None),
    };
    Ok(ArchiveStep::Accepted(Archived {
        stanza,
        unstamped,
        sent: ids.sent,
        received: ids.received,
    }))
}

fn rejected<A: ChunkAllocator>(
    stanza: RoutedStanza<A>,
    condition: StanzaErrorCondition,
) -> ArchiveStep<A> {
    ArchiveStep::Rejected {
        stanza,
        condition,
        text: condition.default_text(),
    }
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
    let mut scratch = arena_for(stage, routed)?;
    for side in sides.into_iter().flatten() {
        // Each side needs the whole arena, or a large message could have an entry for only one of its parties.
        if scratch.stats().used_bytes > 0 {
            scratch = arena_for(stage, routed)?;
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

/// The positions of the stanza IDs that name an archiving party, whose server alone may give them.
async fn own_ids<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: &RoutedStanza<A>,
    sides: &[Option<Side<'_, A>>; 2],
) -> Result<Vec<usize>, StageFailure> {
    let [sender, recipient] = sides
        .each_ref()
        .map(|side| side.as_ref().map(|side| side.owner.as_str()));
    let Some(accounts) = sender.or(recipient).zip(recipient.or(sender)) else {
        return Ok(Vec::new());
    };
    stanza_ids_by(&routed.resolve()?, &<[_; 2]>::from(accounts), || {
        Ok(arena_for(stage, routed)?)
    })
    .await
    .map_err(|DeliveryError| StageFailure)
}

/// An arena that holds as much as one stanza may, and is wiped if `routed` is.
fn arena_for<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: &RoutedStanza<A>,
) -> Result<Arena<A>, ArenaError> {
    let arena = Arena::try_new_in(ArenaConfig::default(), stage.allocator.clone())?;
    if routed.wipes_on_release() {
        arena.wipe_on_release();
    }
    Ok(arena)
}

/// A copy of the message without the children at the ascending positions of `claims`.
fn without<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    routed: &RoutedStanza<A>,
    claims: &[usize],
) -> Result<RoutedStanza<A>, BuildError> {
    let mut arena = arena_for(stage, routed)?;
    let mut claims = claims.iter().peekable();
    let mut position = 0..;
    let stanza = routed
        .resolve()?
        .to_builder_in_filtered(&mut arena, |_| {
            let position = position.next();
            Ok(claims.next_if(|claim| Some(**claim) == position).is_none())
        })?
        .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// The copy for the recipient, made before the append so that nothing about it can exceed a limit afterwards.
struct Stamped<A: ChunkAllocator> {
    stanza: Stanza,
    own: Element,
    arena: Arena<A>,
}

impl<A: ChunkAllocator + Clone> Stamped<A> {
    fn new(
        stage: &Stage<'_, A>,
        routed: &RoutedStanza<A>,
        recipient: &AccountKey,
    ) -> Result<Self, BuildError> {
        let mut arena = arena_for(stage, routed)?;
        let own = Element::builder_in("stanza-id", STANZA_ID_NAMESPACE, &mut arena)?
            .attribute("id", "", PENDING_ID)?
            .attribute("by", "", recipient.as_str())?
            .build()?;
        let builder = routed.resolve()?.to_builder_in(&mut arena)?;
        let stanza = builder.child(own)?.build()?;
        Ok(Self { stanza, own, arena })
    }

    fn with(mut self, id: ArchiveId) -> Result<RoutedStanza<A>, StageFailure> {
        let mut buffer = [0; PENDING_ID.len()];
        write!(buffer.as_mut_slice(), "{id}").map_err(|_| StageFailure)?;
        let id = std::str::from_utf8(&buffer).map_err(|_| StageFailure)?;
        if !self.own.overwrite_attribute("id", id, &mut self.arena)? {
            return Err(StageFailure);
        }
        Ok(RoutedStanza::from_parts(self.stanza, self.arena))
    }
}

#[cfg(test)]
mod tests;
