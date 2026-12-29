// SPDX-License-Identifier: Apache-2.0

pub mod redb;

use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;

use crate::StorageError;
use crate::account::AccountKey;
use crate::error::domain_error;
use crate::page::StoredPage;

mod key;

pub use key::RosterJid;

pub type PendingPage = StoredPage<RosterJid>;

/// Bounds XML node metadata independently of stored string bytes.
pub const MAX_GROUPS_PER_ITEM: usize = 8;

/// Roster sets enforce this limit, but stored items may exceed it.
pub const MAX_ITEM_NAME_BYTES: usize = 1023;

/// Roster sets enforce this limit, but stored items may exceed it.
pub const MAX_GROUP_NAME_BYTES: usize = 1023;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RosterQuota {
    pub max_items: NonZeroUsize,
    /// Includes each encoded owner/contact key and item value.
    pub max_bytes: NonZeroUsize,
}

impl Default for RosterQuota {
    fn default() -> Self {
        Self {
            max_items: const { NonZeroUsize::new(1_000).unwrap() },
            max_bytes: const { NonZeroUsize::new(2_097_152).unwrap() },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum SubscriptionState {
    #[default]
    None,
    To,
    From,
    Both,
}

impl SubscriptionState {
    /// Whether the contact gets the presence of the owner.
    pub const fn gets_presence(self) -> bool {
        matches!(self, Self::From | Self::Both)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RosterSubscription {
    pub state: SubscriptionState,
    pub pending_out: bool,
    pub approved: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct RosterVersion(u64);

impl RosterVersion {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct RosterItem {
    pub jid: RosterJid,
    pub name: Option<Box<str>>,
    pub groups: Vec<Box<str>>,
    pub subscription: RosterSubscription,
}

impl fmt::Debug for RosterItem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("RosterItem").finish_non_exhaustive()
    }
}

/// A contact that gets the presence of the owner.
#[derive(Debug, Eq, PartialEq)]
pub struct ApprovedContact {
    pub item: RosterItem,
    /// The roster version of the write that last gave it the presence. Zero if that was before versions were recorded.
    pub approved: RosterVersion,
    /// By the place of a group in the item, the roster version of the write that last put the contact in it. A group
    /// without one is as old as the approval.
    grouped: Vec<u64>,
}

impl ApprovedContact {
    /// The groups in which the contact was at this version of the roster and has been since then.
    pub fn groups_since(&self, version: RosterVersion) -> impl Iterator<Item = &str> {
        let groups = self.item.groups.iter().enumerate();
        groups.filter_map(move |(place, group)| {
            let since = self.grouped.get(place).copied();
            (since.map_or(self.approved, RosterVersion) <= version).then_some(&**group)
        })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct RosterSnapshot {
    pub version: RosterVersion,
    pub items: Vec<RosterItem>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct RosterMutation<T> {
    pub version: RosterVersion,
    pub value: T,
}

#[derive(Clone, Eq, PartialEq)]
pub struct PendingSubscription {
    pub sender: RosterJid,
    pub stanza: Box<[u8]>,
}

impl fmt::Debug for PendingSubscription {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PendingSubscription")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub enum RosterError {
    ValueTooLarge,
    PendingLimitExceeded,
    QuotaExceeded,
    /// The owner of the written state has no account record.
    NoAccount,
    Storage(StorageError),
}

pub trait RosterReads {
    /// Rejects raw count and byte overflow before decoding each item.
    fn roster(
        &self,
        owner: &AccountKey,
        quota: RosterQuota,
    ) -> impl Future<Output = Result<RosterSnapshot, RosterError>> + Send;

    fn roster_item(
        &self,
        owner: &AccountKey,
        jid: &RosterJid,
        quota: RosterQuota,
    ) -> impl Future<Output = Result<Option<RosterItem>, RosterError>> + Send;

    /// Returns `None` for a contact that does not get the presence of the owner.
    fn approved_contact(
        &self,
        owner: &AccountKey,
        jid: &RosterJid,
        quota: RosterQuota,
    ) -> impl Future<Output = Result<Option<ApprovedContact>, RosterError>> + Send;

    fn roster_version(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<RosterVersion, RosterError>> + Send;

    fn roster_subscription(
        &self,
        owner: &AccountKey,
        jid: &RosterJid,
    ) -> impl Future<Output = Result<Option<RosterSubscription>, RosterError>> + Send;

    /// Returns one header after the exclusive cursor without decoding metadata.
    fn next_roster_subscription(
        &self,
        owner: &AccountKey,
        after: Option<&RosterJid>,
    ) -> impl Future<Output = Result<Option<(RosterJid, RosterSubscription)>, RosterError>> + Send;

    /// Returns one sender after the exclusive cursor without copying its stanza.
    fn next_pending_sender(
        &self,
        owner: &AccountKey,
        after: Option<&RosterJid>,
    ) -> impl Future<Output = Result<Option<RosterJid>, RosterError>> + Send;

    fn pending_request_exists(
        &self,
        owner: &AccountKey,
        sender: &RosterJid,
    ) -> impl Future<Output = Result<bool, RosterError>> + Send;

    /// Refills `page` with pending requests after the sender `after`, in sender order.
    ///
    /// The page holds at least one request when any remain, and stops before a request
    /// that would take its stanza bytes over `max_bytes`.
    fn pending_page(
        &self,
        owner: &AccountKey,
        after: Option<&RosterJid>,
        max_bytes: NonZeroUsize,
        page: PendingPage,
    ) -> impl Future<Output = Result<PendingPage, RosterError>> + Send;

    /// Copies every pending request in sender order. Delivery paths read pages.
    fn pending_requests(
        &self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<Vec<PendingSubscription>, RosterError>> + Send;

    fn pending_request(
        &self,
        owner: &AccountKey,
        sender: &RosterJid,
    ) -> impl Future<Output = Result<Option<PendingSubscription>, RosterError>> + Send;
}

/// Roster writes, each taking effect when the transaction commits.
pub trait RosterWrites {
    type Snapshot: crate::ReadTransaction;
    /// Advances the version only after admission; non-growing replacements may recover over-budget accounts.
    fn put_roster_item(
        &mut self,
        owner: &AccountKey,
        item: &RosterItem,
        quota: RosterQuota,
    ) -> impl Future<Output = Result<RosterVersion, RosterError>> + Send;

    /// Rejects a stale source and copies its unchanged metadata without decoding it.
    fn set_roster_subscription(
        &mut self,
        before: &Self::Snapshot,
        owner: &AccountKey,
        jid: &RosterJid,
        subscription: RosterSubscription,
    ) -> impl Future<Output = Result<Option<RosterVersion>, RosterError>> + Send;

    /// Changes only the expected header while preserving the committed metadata bytes.
    fn transition_roster_subscription(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
        expected: RosterSubscription,
        subscription: RosterSubscription,
    ) -> impl Future<Output = Result<Option<RosterVersion>, RosterError>> + Send;

    /// Removes legacy rows without decoding metadata or applying snapshot quotas.
    fn remove_roster_subscription(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
    ) -> impl Future<Output = Result<Option<RosterMutation<RosterSubscription>>, RosterError>> + Send;

    /// Removes an item and returns `None` without advancing the version if absent.
    fn remove_roster_item(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
    ) -> impl Future<Output = Result<Option<RosterMutation<RosterItem>>, RosterError>> + Send;

    /// Replaces existing senders even at the limit; rejects new senders at capacity.
    /// Returns [`RosterError::NoAccount`] for owners without an account.
    fn put_pending_request(
        &mut self,
        owner: &AccountKey,
        request: PendingSubscription,
        max_pending_subscription_requests: NonZeroUsize,
    ) -> impl Future<Output = Result<(), RosterError>> + Send;

    /// Returns whether a pending request existed.
    fn remove_pending_request(
        &mut self,
        owner: &AccountKey,
        sender: &RosterJid,
    ) -> impl Future<Output = Result<bool, RosterError>> + Send;

    /// Deletes items, pending requests, and the version for one account.
    fn clear_roster(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), RosterError>> + Send;
}

domain_error!(RosterError, "roster storage failed", {
    ValueTooLarge => "roster value is too large",
    PendingLimitExceeded => "pending subscription request limit reached",
    QuotaExceeded => "roster quota exceeded",
    NoAccount => "roster owner has no account",
});

#[cfg(test)]
mod tests;
