// SPDX-License-Identifier: Apache-2.0

use std::io::Write;
use std::num::NonZeroU64;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lonewolf_storage::account::AccountKey;
pub use lonewolf_storage::archive::ArchiveId;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_runtime;
use lonewolf_xmpp::jid::{Jid, JidError, JidRef};
use lonewolf_xmpp::stanza::{BuildError, RoutedStanza, StanzaRef};

use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, HandlerError};

/// Qualifies the `<stanza-id/>` that an archive adds to its messages (XEP-0359).
pub const STANZA_ID_NAMESPACE: &str = "urn:xmpp:sid:0";

pub(crate) const ARCHIVE_ID_BYTES: usize = 36;

pub(crate) fn id_text(
    id: ArchiveId,
    into: &mut [u8; ARCHIVE_ID_BYTES],
) -> Result<&str, BuildError> {
    write!(into.as_mut_slice(), "{id}").map_err(|_| BuildError::InvalidText)?;
    std::str::from_utf8(into).map_err(|_| BuildError::InvalidText)
}

/// The first position at `now` that an archive with this retention time keeps.
pub fn oldest_position(now: SystemTime, retention: Duration) -> u64 {
    let oldest = now
        .checked_sub(retention)
        .and_then(|oldest| oldest.duration_since(UNIX_EPOCH).ok())
        .unwrap_or_default();
    ArchiveId::first_position(u64::try_from(oldest.as_millis()).unwrap_or(u64::MAX))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveDirection {
    Sent,
    Received,
}

pub struct ArchiveRequest<'a, A: ChunkAllocator> {
    /// The local account whose archive receives the entry.
    pub owner: &'a AccountKey,
    pub direction: ArchiveDirection,
    /// The recipient of a sent message or the sender of a received one.
    pub peer: JidRef<'a>,
    /// The accepted message before the server adds its stanza ID, without those in the name of an archiving party.
    pub stanza: &'a RoutedStanza<A>,
    pub received_at: SystemTime,
}

/// One archive entry, built before any storage work.
pub struct PreparedEntry {
    /// The bare address that a `with` filter matches.
    pub peer: Box<str>,
    pub meta: Box<[u8]>,
    pub payload: Box<[u8]>,
    /// The byte limit of the owner's archive.
    pub max_bytes: NonZeroU64,
}

/// What happened to a prepared entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveReport {
    Stored {
        evicted: u32,
    },
    NoAccount,
    TooLarge,
    /// The message was refused or dropped, or its session ended before the entry was stored.
    Failed,
}

pub type PrepareFuture<'a> = ExtensionFuture<'a, Result<Option<PreparedEntry>, HandlerError>>;

pub trait ArchiveHandler<A: ChunkAllocator>: Send + Sync {
    /// Builds the entry for the request's owner without storage access, or selects none.
    /// The message holds its accounts' place in the order while this runs, so never await work that needs a turn here.
    fn prepare<'a>(
        &'a self,
        request: ArchiveRequest<'a, A>,
        scratch: &'a mut Arena<A>,
    ) -> PrepareFuture<'a>;

    /// Runs once for each prepared entry, when its outcome is known or its message is dropped.
    /// A write that has started can still finish after the message is dropped, so a `Failed` entry may be stored.
    fn report(&self, _owner: &AccountKey, _report: ArchiveReport) {}
}

/// How much address text is normalized before other tasks run and the memory for it is released.
const STEP_BYTES: usize = 16_384;
/// What a short address costs besides its text.
const ADDRESS_BYTES: usize = 64;

/// The ascending positions of the message's children that are stanza IDs in the name of `accounts`, given as bare JIDs.
///
/// An address counts in any spelling that normalizes to the bare JID. An address that is not valid counts too, because
/// no server gives an ID with it. A full address names no account.
/// Takes an arena only to normalize addresses that are not written like one of `accounts`, and never fills one.
pub async fn stanza_ids_by<A: ChunkAllocator, R: ArenaRead>(
    message: &StanzaRef<'_, R>,
    accounts: &[&str],
    arena: impl Fn() -> Result<Arena<A>, DeliveryError>,
) -> Result<Vec<usize>, DeliveryError> {
    let mut positions = Vec::new();
    let mut scratch = None;
    let mut step = 0;
    for (position, child) in message.children()?.enumerate() {
        let child = child?;
        if child.name() != "stanza-id" || child.namespace() != STANZA_ID_NAMESPACE {
            continue;
        }
        let Some(by) = child.attribute("by", "")?.filter(|by| !by.is_empty()) else {
            continue;
        };
        let named = accounts.contains(&by) || {
            step += ADDRESS_BYTES + by.len();
            if step > STEP_BYTES {
                step = 0;
                scratch = None;
                yield_to_runtime().await;
            }
            let scratch = match &mut scratch {
                Some(scratch) => scratch,
                None => scratch.insert(arena()?),
            };
            match Jid::parse_in(by, scratch) {
                Ok(jid) => accounts.contains(&jid.resolve(scratch)?.as_str()),
                Err(error @ JidError::AllocationFailed(_)) => return Err(error.into()),
                Err(_) => true,
            }
        };
        if named {
            positions.push(position);
        }
    }
    Ok(positions)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::error::Error;
    use std::num::NonZeroUsize;
    use std::pin::pin;

    use futures_util::FutureExt as _;
    use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};

    use super::*;
    use crate::tests::from_stream;

    #[test]
    fn the_oldest_position_starts_the_millisecond_at_the_end_of_the_retention_time() {
        let day = Duration::from_secs(86_400);
        let at = |micros| UNIX_EPOCH + day + Duration::from_micros(micros);
        for (now, unix_ms) in [
            (at(0), 0),
            (at(999), 0),
            (at(1_000), 1),
            (at(5_999), 5),
            (UNIX_EPOCH + day / 2, 0),
            (UNIX_EPOCH, 0),
            (UNIX_EPOCH - day, 0),
        ] {
            assert_eq!(
                oldest_position(now, day),
                ArchiveId::first_position(unix_ms),
                "{now:?}"
            );
        }
        assert_eq!(oldest_position(UNIX_EPOCH, Duration::MAX), 0);
    }

    #[test]
    fn many_addresses_use_little_memory_and_let_other_tasks_run() -> Result<(), Box<dyn Error>> {
        let long = format!("{}@x/{}", "a".repeat(1_023), "b".repeat(1_023));
        for (by, count, pauses) in [
            ("\u{fc}@x", 9_000, 36),
            ("b@@", 9_000, 36),
            (&*long, 2_000, 250),
        ] {
            let id = format!("<stanza-id xmlns='{STANZA_ID_NAMESPACE}' by='{by}'/>");
            let ids = id.repeat(count);
            let own = id.replace(by, "BOB@localhost");
            let message = from_stream(
                "jabber:client",
                &format!("<message>{own}{ids}{own}</message>"),
            );
            let view = message.resolve()?;
            let arenas = Cell::new(0);
            let config = ArenaConfig {
                max_reserved_bytes: NonZeroUsize::new(262_144).ok_or("limit")?,
                ..ArenaConfig::default()
            };
            let mut found = pin!(stanza_ids_by(&view, &["bob@localhost"], || {
                arenas.set(arenas.get() + 1);
                Ok(Arena::try_new_in(config, GlobalChunkAllocator)?)
            }));
            let mut paused = 0;
            let positions = loop {
                match found.as_mut().now_or_never() {
                    Some(positions) => break positions?,
                    None => paused += 1,
                }
            };
            assert!(paused >= pauses, "{by} {paused}");
            assert_eq!(arenas.get(), paused + 1, "{by}");
            let named = if by == "b@@" { count + 2 } else { 2 };
            assert_eq!(positions.len(), named, "{by}");
            assert_eq!(positions.last(), Some(&(count + 1)), "{by}");
        }
        Ok(())
    }

    #[test]
    fn a_shortage_of_memory_is_no_reason_to_remove_an_id() -> Result<(), Box<dyn Error>> {
        let by = format!("{}@x/{}", "a".repeat(1_023), "b".repeat(1_023));
        let id = format!("<stanza-id xmlns='{STANZA_ID_NAMESPACE}' by='{by}'/>");
        let message = from_stream("jabber:client", &format!("<message>{id}{id}</message>"));
        let view = message.resolve()?;
        let config = ArenaConfig {
            max_reserved_bytes: NonZeroUsize::new(4_096).ok_or("limit")?,
            ..ArenaConfig::default()
        };
        let found = stanza_ids_by(&view, &[], || {
            Ok(Arena::try_new_in(config, GlobalChunkAllocator)?)
        });
        assert!(matches!(found.now_or_never(), Some(Err(DeliveryError))));
        Ok(())
    }
}
