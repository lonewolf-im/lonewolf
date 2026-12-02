// SPDX-License-Identifier: Apache-2.0

use std::time::SystemTime;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::offline::{OfflineSequence, StoredMessage};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaErrorCondition};

use crate::ExtensionFuture;
use crate::delivery::HandlerError;
use crate::presence::PresenceFuture;

pub struct UndeliverableMessage<'a, A: ChunkAllocator> {
    pub recipient: &'a AccountKey,
    /// The `from` address is the authenticated sender.
    pub stanza: &'a RoutedStanza<A>,
    /// The server receive time determines the delay stamp.
    pub received_at: SystemTime,
    /// The record that [`MessageHandler::prepare`] returned for this message.
    pub prepared: Option<&'a PreparedMessage>,
}

/// The stored form of a message, built before the storage write lock is taken.
pub struct PreparedMessage {
    /// Seconds since the Unix epoch.
    pub stored_at: u64,
    pub xml: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StoreOutcome {
    Stored(OfflineSequence),
    /// The sender receives no reply.
    Discarded,
    /// The recipient has no account and the sender receives no reply.
    NoRecipient,
}

pub struct Backlog {
    /// The first messages of the snapshot, in sequence order. Later ones come from
    /// [`MessageHandler::backlog_after`].
    pub messages: Vec<StoredMessage>,
    /// The highest sequence in the snapshot.
    pub through: OfflineSequence,
}

pub type StoreFuture<'a> = ExtensionFuture<'a, Result<StoreOutcome, HandlerError>>;

/// Futures run on the connection worker and can be cancelled on shutdown.
pub trait MessageHandler<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Builds the stored form of a message before the stage takes the storage write lock.
    ///
    /// Returning `None` leaves all work to [`Self::store`].
    ///
    /// # Errors
    ///
    /// The stage answers the sender as it does for a failed [`Self::store`].
    fn prepare(
        &self,
        _message: &UndeliverableMessage<'_, A>,
        _scratch: &mut Arena<A>,
    ) -> Result<Option<PreparedMessage>, HandlerError> {
        Ok(None)
    }

    /// Stores a message when the recipient has no resource with non-negative priority.
    fn store<'a>(
        &'a self,
        _message: UndeliverableMessage<'a, A>,
        _transaction: &'a mut S::Write,
        _scratch: &'a mut Arena<A>,
    ) -> StoreFuture<'a> {
        Box::pin(async { Err(StanzaErrorCondition::ServiceUnavailable.into()) })
    }

    /// Reads messages from the availability snapshot for a newly eligible resource.
    fn backlog<'a>(
        &'a self,
        _account: &'a AccountKey,
        _transaction: &'a S::Read,
    ) -> PresenceFuture<'a, Option<Backlog>> {
        Box::pin(async { Ok(None) })
    }

    /// Reads the next messages of a snapshot after the sequence `after` and up to `through`.
    ///
    /// A handler whose [`Self::backlog`] returns less than `through` must override this, because
    /// the default returns nothing. An override returns nothing once the account is no longer the
    /// one that the snapshot was read from.
    fn backlog_after<'a>(
        &'a self,
        _account: &'a AccountKey,
        _after: OfflineSequence,
        _through: OfflineSequence,
        _transaction: &'a S::Read,
    ) -> PresenceFuture<'a, Vec<StoredMessage>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// Removes messages through `through` after a session delivers the replayed copies.
    fn acknowledge<'a>(
        &'a self,
        _account: &'a AccountKey,
        _through: OfflineSequence,
        _transaction: &'a mut S::Write,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Ok(()) })
    }

    /// Removes a stored message after a session delivers its live copy; the row may already be gone.
    fn acknowledge_one<'a>(
        &'a self,
        _account: &'a AccountKey,
        _sequence: OfflineSequence,
        _transaction: &'a mut S::Write,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Ok(()) })
    }
}
