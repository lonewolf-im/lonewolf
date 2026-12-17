// SPDX-License-Identifier: Apache-2.0

use std::future::Future;

use lonewolf_xmpp::jid::JidRef;

use crate::StorageError;
use crate::account::AccountKey;
use crate::error::domain_error;
use crate::roster::RosterJid;

pub(crate) mod redb;

pub const MAX_BLOCKLIST_ITEMS: usize = 1024;

/// Counts serialized item elements, excluding their enclosing stanza and blocklist element.
pub const MAX_BLOCKLIST_ITEM_BYTES: usize = 64 * 1024;

pub enum BlockChange<'a> {
    Block(&'a [RosterJid]),
    Unblock(&'a [RosterJid]),
    Clear,
}

#[derive(Debug, Default)]
pub struct BlockDelta {
    pub inserted: Vec<RosterJid>,
    pub removed: Vec<RosterJid>,
    unchanged: Vec<RosterJid>,
}

impl BlockDelta {
    pub fn before_rules(&self) -> impl Iterator<Item = &RosterJid> {
        self.unchanged.iter().chain(&self.removed)
    }

    pub fn after_rules(&self) -> impl Iterator<Item = &RosterJid> {
        self.unchanged.iter().chain(&self.inserted)
    }
}

#[derive(Debug)]
pub enum BlockError {
    NoAccount,
    QuotaExceeded,
    Storage(StorageError),
}

domain_error!(BlockError, "blocklist storage failed", {
    NoAccount => "blocklist owner has no account",
    QuotaExceeded => "blocklist exceeds the account quota",
});

pub trait BlockingReads {
    /// Returns distinct rules in canonical JID byte order.
    fn blocklist(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<Vec<RosterJid>, BlockError>> + Send;

    fn is_blocked(
        &self,
        owner: &AccountKey,
        peer: JidRef<'_>,
    ) -> impl Future<Output = Result<bool, BlockError>> + Send;
}

pub trait BlockingWrites {
    fn change_blocklist(
        &mut self,
        owner: &AccountKey,
        change: BlockChange<'_>,
    ) -> impl Future<Output = Result<BlockDelta, BlockError>> + Send;

    /// Erases the rules without decoding them, even if the account is absent.
    fn delete_blocklist(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}

#[cfg(test)]
mod tests;
