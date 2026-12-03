// SPDX-License-Identifier: Apache-2.0

pub mod redb;

use std::error::Error;
use std::fmt;
use std::future::Future;

use crate::StorageError;
use crate::account::AccountKey;

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct OfflineSequence(u64);

impl OfflineSequence {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct StoredMessage {
    pub sequence: OfflineSequence,
    /// Seconds since the Unix epoch.
    pub stored_at: u64,
    pub stanza: Box<[u8]>,
}

impl fmt::Debug for StoredMessage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredMessage")
            .field("sequence", &self.sequence)
            .field("stored_at", &self.stored_at)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum OfflineError {
    /// The owner has no account record.
    NoAccount,
    /// The record exceeds the storage limit or the sequence overflows.
    ValueTooLarge,
    Storage(StorageError),
}

fn window(
    messages: Vec<StoredMessage>,
    after: Option<OfflineSequence>,
    through: OfflineSequence,
    max_bytes: usize,
) -> Vec<StoredMessage> {
    let mut total = 0usize;
    let mut kept = Vec::new();
    for message in messages {
        if after.is_some_and(|after| message.sequence <= after) {
            continue;
        }
        if message.sequence > through {
            break;
        }
        total = total.saturating_add(message.stanza.len());
        if !kept.is_empty() && total > max_bytes {
            break;
        }
        kept.push(message);
    }
    kept
}

pub trait OfflineReads {
    /// Returns all stored messages in sequence order.
    fn offline_messages(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<Vec<StoredMessage>, OfflineError>> + Send;

    /// Returns the messages after `after` and up to `through`, in sequence order. It stops before
    /// the first message that would take the total past `max_bytes`, except that the first
    /// message is always returned.
    fn offline_messages_within(
        &self,
        owner: &AccountKey,
        after: Option<OfflineSequence>,
        through: OfflineSequence,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Vec<StoredMessage>, OfflineError>> + Send
    where
        Self: Sync,
    {
        async move {
            let messages = self.offline_messages(owner).await?;
            Ok(window(messages, after, through, max_bytes))
        }
    }

    /// Returns the owner's counter, which is absent after the account's messages are cleared
    /// until it stores another. A reader that tracks sequences across reads uses it to notice
    /// that the account was deleted. The default returns the largest sequence, so that a backend
    /// without a counter never reports a deleted account.
    fn offline_sequence(
        &self,
        _owner: &AccountKey,
    ) -> impl Future<Output = Result<Option<OfflineSequence>, OfflineError>> + Send {
        async { Ok(Some(OfflineSequence::new(u64::MAX))) }
    }

    /// Returns the highest stored sequence.
    fn offline_last_sequence(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<Option<OfflineSequence>, OfflineError>> + Send
    where
        Self: Sync,
    {
        async move {
            let messages = self.offline_messages(owner).await?;
            Ok(messages.last().map(|message| message.sequence))
        }
    }

    fn offline_count(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<usize, OfflineError>> + Send;
}

pub trait OfflineWrites {
    /// Fails with [`OfflineError::NoAccount`] if the owner has no account record.
    fn push_offline_message(
        &mut self,
        owner: &AccountKey,
        stored_at: u64,
        stanza: &[u8],
    ) -> impl Future<Output = Result<OfflineSequence, OfflineError>> + Send;

    /// Removes messages up to and including `through` without resetting the sequence.
    fn remove_offline_messages_through(
        &mut self,
        owner: &AccountKey,
        through: OfflineSequence,
    ) -> impl Future<Output = Result<usize, OfflineError>> + Send;

    fn remove_offline_message(
        &mut self,
        owner: &AccountKey,
        sequence: OfflineSequence,
    ) -> impl Future<Output = Result<bool, OfflineError>> + Send;

    /// Removes all messages and the owner's counter; use only for account deletion. Sequences
    /// still never repeat for an owner: a recreated account continues above every counter
    /// removed this way.
    fn clear_offline_messages(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), OfflineError>> + Send;
}

impl fmt::Display for OfflineError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoAccount => formatter.write_str("offline message owner has no account"),
            Self::ValueTooLarge => formatter.write_str("offline message value is too large"),
            Self::Storage(error) => write!(formatter, "offline message storage failed: {error}"),
        }
    }
}

impl Error for OfflineError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NoAccount | Self::ValueTooLarge => None,
            Self::Storage(error) => Some(error),
        }
    }
}

impl From<StorageError> for OfflineError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

#[cfg(test)]
mod tests;
