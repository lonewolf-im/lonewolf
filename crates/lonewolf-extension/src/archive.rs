// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU64;
use std::time::SystemTime;

use lonewolf_storage::account::AccountKey;
pub use lonewolf_storage::archive::ArchiveId;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidError, JidRef};
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaRef};

use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, HandlerError};

/// Qualifies the `<stanza-id/>` that an archive adds to its messages (XEP-0359).
pub const STANZA_ID_NAMESPACE: &str = "urn:xmpp:sid:0";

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
    /// The accepted message before the server adds its stanza ID.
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

/// The ascending positions of the message's children that are stanza IDs by one of `accounts`, given as bare JIDs.
///
/// An address counts in any spelling that normalizes to the bare JID. A full or an invalid address names no account.
/// Takes an arena only to normalize an address that is not written like one of `accounts`.
pub fn stanza_ids_by<A: ChunkAllocator, R: ArenaRead>(
    message: &StanzaRef<'_, R>,
    accounts: &[&str],
    arena: impl Fn() -> Result<Arena<A>, DeliveryError>,
) -> Result<Vec<usize>, DeliveryError> {
    let mut positions = Vec::new();
    let mut scratch = None;
    for (position, child) in message.children()?.enumerate() {
        let child = child?;
        if child.name() != "stanza-id" || child.namespace() != STANZA_ID_NAMESPACE {
            continue;
        }
        let Some(by) = child.attribute("by", "")? else {
            continue;
        };
        let named = accounts.contains(&by) || {
            let scratch = match &mut scratch {
                Some(scratch) => scratch,
                None => scratch.insert(arena()?),
            };
            match Jid::parse_in(by, scratch) {
                Ok(jid) => accounts.contains(&jid.resolve(scratch)?.as_str()),
                Err(error @ JidError::AllocationFailed(_)) => return Err(error.into()),
                Err(_) => false,
            }
        };
        if named {
            positions.push(position);
        }
    }
    Ok(positions)
}
