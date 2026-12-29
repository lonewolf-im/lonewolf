// SPDX-License-Identifier: Apache-2.0

pub(crate) mod redb;

use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;

use crate::StorageError;
use crate::error::domain_error;

pub const MAX_PUBSUB_NODE_ID_BYTES: usize = 255;
pub const MAX_PUBSUB_ITEM_ID_BYTES: usize = 2_047;
pub const MAX_PUBSUB_NODE_RECORD_BYTES: usize = 16_384;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PubsubQuota {
    /// Counts the nodes of one service.
    pub max_nodes: NonZeroUsize,
    /// Counts the key and value bytes of the node, item and subscription rows of one service.
    pub max_bytes: NonZeroUsize,
    /// Counts the subscriptions of one node.
    pub max_subscriptions: NonZeroUsize,
}

#[derive(Clone, Eq, PartialEq)]
pub struct StoredPubsubNode {
    pub node: String,
    pub record: Vec<u8>,
    pub items: u32,
    /// Random, so it tells the node from earlier and later ones with its name.
    pub number: u64,
    /// Counts the key and value bytes of the node, its items and its subscriptions.
    pub bytes: u64,
}

impl fmt::Debug for StoredPubsubNode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredPubsubNode")
            .field("node", &self.node)
            .field("items", &self.items)
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct StoredPubsubItem {
    /// Never reused while the node exists.
    pub sequence: u64,
    pub id: String,
    pub publisher: String,
    pub published_at: i64,
    pub payload: String,
}

impl fmt::Debug for StoredPubsubItem {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredPubsubItem")
            .field("sequence", &self.sequence)
            .field("id", &self.id)
            .field("publisher", &self.publisher)
            .field("published_at", &self.published_at)
            .finish_non_exhaustive()
    }
}

pub struct NewPubsubItem<'a> {
    pub id: &'a str,
    pub publisher: &'a str,
    pub published_at: i64,
    pub payload: &'a str,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PubsubItemPage {
    pub items: Vec<StoredPubsubItem>,
    /// Reports that no older item is left after this page.
    pub complete: bool,
}

/// Ends a page of items at the first limit that it reaches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PubsubPageLimits {
    pub items: NonZeroUsize,
    pub payload_bytes: NonZeroUsize,
    /// Counts the key and value bytes of the item rows, because a row can be much longer than its payload.
    pub row_bytes: NonZeroUsize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PubsubItemIdPage {
    /// The sequence number and the id of each item.
    pub items: Vec<(u64, String)>,
    /// Reports that no older item is left after this page.
    pub complete: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PubsubUsage {
    pub nodes: u32,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PubsubPut {
    pub replaced: bool,
    /// The ids of the items removed to fit the item limit, oldest first.
    pub evicted: Vec<String>,
}

#[derive(Debug)]
pub enum PubsubError {
    NodeExists,
    NodeMissing,
    NodeLimit,
    ByteLimit,
    SubscriptionLimit,
    TooLarge,
    Storage(StorageError),
}

/// Keys are compared byte for byte as given, and the service key has no meaning here.
///
/// Reads return rows as stored, without checking any limit. A missing node reads as empty.
pub trait PubsubReads {
    fn pubsub_node(
        &self,
        service: &str,
        node: &str,
    ) -> impl Future<Output = Result<Option<StoredPubsubNode>, PubsubError>> + Send;

    /// Returns up to `limit` nodes in node order. A missing `after` node is a valid cursor.
    fn pubsub_nodes_after(
        &self,
        service: &str,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<StoredPubsubNode>, PubsubError>> + Send;

    fn pubsub_item(
        &self,
        service: &str,
        node: &str,
        item: &str,
    ) -> impl Future<Output = Result<Option<StoredPubsubItem>, PubsubError>> + Send;

    fn pubsub_last_item(
        &self,
        service: &str,
        node: &str,
    ) -> impl Future<Output = Result<Option<StoredPubsubItem>, PubsubError>> + Send;

    /// Returns items newest first, starting below the sequence number `before`.
    ///
    /// Always returns one item when one exists. Reads at most one item more than it returns.
    fn pubsub_items_before(
        &self,
        service: &str,
        node: &str,
        before: Option<u64>,
        limits: PubsubPageLimits,
    ) -> impl Future<Output = Result<PubsubItemPage, PubsubError>> + Send;

    /// Like [`Self::pubsub_items_before`], but reads only an index, so large items cost no more than small ones.
    ///
    /// Stops at `limit` items or `max_bytes` of index rows, but always returns one id when one exists.
    fn pubsub_item_ids_before(
        &self,
        service: &str,
        node: &str,
        before: Option<u64>,
        limit: NonZeroUsize,
        max_bytes: NonZeroUsize,
    ) -> impl Future<Output = Result<PubsubItemIdPage, PubsubError>> + Send;

    fn pubsub_subscription(
        &self,
        service: &str,
        node: &str,
        jid: &str,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, PubsubError>> + Send;

    /// Returns up to `limit` subscriptions in address order. A missing `after` address is a valid cursor.
    fn pubsub_subscriptions_after(
        &self,
        service: &str,
        node: &str,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<(String, Vec<u8>)>, PubsubError>> + Send;

    fn pubsub_usage(
        &self,
        service: &str,
    ) -> impl Future<Output = Result<PubsubUsage, PubsubError>> + Send;
}

/// Writes that add data must fit the quota. Removals and writes that do not grow the stored bytes
/// work above a lowered byte limit.
///
/// Writes never check what `service` names, so a caller that serves accounts must check in the same
/// transaction that the account exists.
///
/// Drop the transaction after a [`PubsubError::Storage`] error to abort every change.
/// Every other error leaves the transaction unchanged and committable.
pub trait PubsubWrites {
    fn create_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
        record: &[u8],
        quota: PubsubQuota,
    ) -> impl Future<Output = Result<(), PubsubError>> + Send;

    /// Replaces the record and returns the ids of the items removed to fit `max_items`, oldest first.
    fn update_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
        record: &[u8],
        max_items: NonZeroUsize,
        quota: PubsubQuota,
    ) -> impl Future<Output = Result<Vec<String>, PubsubError>> + Send;

    /// Makes the item the newest one. Only an item with a new id removes older items to fit `max_items`.
    fn put_pubsub_item(
        &mut self,
        service: &str,
        node: &str,
        item: NewPubsubItem<'_>,
        max_items: NonZeroUsize,
        quota: PubsubQuota,
    ) -> impl Future<Output = Result<PubsubPut, PubsubError>> + Send;

    /// Reports whether the item existed.
    fn remove_pubsub_item(
        &mut self,
        service: &str,
        node: &str,
        item: &str,
    ) -> impl Future<Output = Result<bool, PubsubError>> + Send;

    /// Returns the number of removed items, which is zero for a missing node.
    fn purge_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
    ) -> impl Future<Output = Result<u32, PubsubError>> + Send;

    /// Removes the node with its items and subscriptions, and reports whether it existed.
    fn delete_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
    ) -> impl Future<Output = Result<bool, PubsubError>> + Send;

    /// Returns false when the row existed and only its value changed.
    fn put_pubsub_subscription(
        &mut self,
        service: &str,
        node: &str,
        jid: &str,
        value: &[u8],
        quota: PubsubQuota,
    ) -> impl Future<Output = Result<bool, PubsubError>> + Send;

    /// Reports whether the subscription existed.
    fn remove_pubsub_subscription(
        &mut self,
        service: &str,
        node: &str,
        jid: &str,
    ) -> impl Future<Output = Result<bool, PubsubError>> + Send;

    /// Ends the subscriptions of a bare address and of its resources to every node. The work grows only with how many
    /// it has.
    fn clear_pubsub_subscriber(
        &mut self,
        subscriber: &str,
    ) -> impl Future<Output = Result<(), PubsubError>> + Send;

    /// Removes every row without decoding it and succeeds when nothing is stored.
    fn clear_pubsub_service(
        &mut self,
        service: &str,
    ) -> impl Future<Output = Result<(), PubsubError>> + Send;
}

domain_error!(PubsubError, "pubsub storage failed", {
    NodeExists => "pubsub node already exists",
    NodeMissing => "pubsub node does not exist",
    NodeLimit => "pubsub service reached its node limit",
    ByteLimit => "pubsub service exceeds its byte limit",
    SubscriptionLimit => "pubsub node reached its subscription limit",
    TooLarge => "pubsub id or node record exceeds its byte limit",
});

#[cfg(test)]
mod tests;
