// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_extension::message::MessageHandler;
use lonewolf_storage::RedbStorage;
use lonewolf_storage::offline::OfflineSequence;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::Stanza;

use crate::router::{MailboxCharge, RoutedStanza};

/// Counts stanzas the session hands to its writer, starting at one.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct OutputSequence(u64);

impl OutputSequence {
    pub(super) fn next(self) -> Self {
        Self(self.0 + 1)
    }

    #[cfg(test)]
    pub(super) const fn new(value: u64) -> Self {
        Self(value)
    }
}

pub(super) enum Outgoing<A: ChunkAllocator> {
    Routed(RoutedStanza<A>),
    /// Keeps the mailbox charge until the writer has written the stanza.
    Delivered {
        stanza: RoutedStanza<A>,
        charge: MailboxCharge,
    },
    Owned {
        stanza: Stanza,
        arena: Arena<A>,
    },
}

/// A stored copy that output releases once its last stanza reaches the release stage.
pub(super) enum Release<A: ChunkAllocator> {
    Message {
        handler: Arc<dyn MessageHandler<A, RedbStorage>>,
        sequence: OfflineSequence,
    },
    Backlog {
        handler: Arc<dyn MessageHandler<A, RedbStorage>>,
        through: OfflineSequence,
    },
}
