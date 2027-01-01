// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroU64;
use std::time::SystemTime;

use lonewolf_storage::account::AccountKey;
pub use lonewolf_storage::archive::ArchiveId;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::RoutedStanza;

use crate::ExtensionFuture;
use crate::delivery::HandlerError;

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
