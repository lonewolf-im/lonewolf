// SPDX-License-Identifier: Apache-2.0

use std::mem::take;
use std::num::NonZeroUsize;
use std::ops::Bound;

use ::redb::{Range, ReadableTable, Table, TableDefinition, WriteTransaction};

use super::{
    MAX_PUBSUB_ITEM_ID_BYTES, MAX_PUBSUB_NODE_ID_BYTES, MAX_PUBSUB_NODE_RECORD_BYTES,
    NewPubsubItem, PubsubError, PubsubItemIdPage, PubsubItemPage, PubsubPageLimits, PubsubPut,
    PubsubQuota, PubsubReads, PubsubUsage, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use crate::redb::{RedbBackendRead, RedbBackendWrite, storage_error, successor};
use crate::{StorageError, StorageErrorKind};

pub(crate) const NODES: TableDefinition<(&str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_nodes");
pub(crate) const ITEMS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_items");
pub(crate) const ITEM_ORDER: TableDefinition<(&str, &str, u64), &str> =
    TableDefinition::new("lonewolf_pubsub_item_order");
pub(crate) const SUBSCRIPTIONS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_subscriptions");
/// Finds the subscriptions of an address. Has one row for each row of the subscriptions.
pub(crate) const SUBSCRIBERS: TableDefinition<(&str, &str, &str), ()> =
    TableDefinition::new("lonewolf_pubsub_subscribers");
pub(crate) const SERVICES: TableDefinition<&str, (u32, u64)> =
    TableDefinition::new("lonewolf_pubsub_services");

pub(crate) fn initialize(transaction: &WriteTransaction) -> Result<(), StorageError> {
    transaction.open_table(NODES).map_err(storage_error)?;
    transaction.open_table(ITEMS).map_err(storage_error)?;
    transaction.open_table(ITEM_ORDER).map_err(storage_error)?;
    transaction
        .open_table(SUBSCRIPTIONS)
        .map_err(storage_error)?;
    transaction.open_table(SUBSCRIBERS).map_err(storage_error)?;
    transaction.open_table(SERVICES).map_err(storage_error)?;
    Ok(())
}

const COUNTERS_BYTES: usize = 32;

#[derive(Default)]
struct NodeCounters {
    items: u32,
    subscriptions: u32,
    bytes: u64,
    /// Survives the removal of the newest item, so no later item reuses its number.
    last_sequence: u64,
    /// The one of [`StoredPubsubNode`], which never changes.
    number: u64,
}

impl NodeCounters {
    fn split(row: &[u8]) -> Option<(Self, &[u8])> {
        let (items, rest) = row.split_first_chunk()?;
        let (subscriptions, rest) = rest.split_first_chunk()?;
        let (bytes, rest) = rest.split_first_chunk()?;
        let (last_sequence, rest) = rest.split_first_chunk()?;
        let (number, record) = rest.split_first_chunk()?;
        let counters = Self {
            items: u32::from_be_bytes(*items),
            subscriptions: u32::from_be_bytes(*subscriptions),
            bytes: u64::from_be_bytes(*bytes),
            last_sequence: u64::from_be_bytes(*last_sequence),
            number: u64::from_be_bytes(*number),
        };
        Some((counters, record))
    }

    fn write_to(&self, row: &mut [u8]) {
        row[..4].copy_from_slice(&self.items.to_be_bytes());
        row[4..8].copy_from_slice(&self.subscriptions.to_be_bytes());
        row[8..16].copy_from_slice(&self.bytes.to_be_bytes());
        row[16..24].copy_from_slice(&self.last_sequence.to_be_bytes());
        row[24..COUNTERS_BYTES].copy_from_slice(&self.number.to_be_bytes());
    }
}

const SEQUENCE_BYTES: usize = 8;

/// How many subscriptions of one address are held in memory while they are removed.
const SUBSCRIPTIONS_PER_ROUND: usize = 256;

struct ItemRow<'a> {
    sequence: u64,
    published_at: i64,
    publisher: &'a str,
    payload: &'a str,
}

impl<'a> ItemRow<'a> {
    /// Leaves the sequence number zero, because only the write transaction can assign it.
    fn encode(item: &NewPubsubItem<'_>) -> Result<Vec<u8>, PubsubError> {
        let publisher_bytes =
            u32::try_from(item.publisher.len()).map_err(|_| PubsubError::TooLarge)?;
        let mut row = Vec::with_capacity(
            SEQUENCE_BYTES
                + size_of::<i64>()
                + size_of::<u32>()
                + item.publisher.len()
                + item.payload.len(),
        );
        row.extend_from_slice(&[0; SEQUENCE_BYTES]);
        row.extend_from_slice(&item.published_at.to_be_bytes());
        row.extend_from_slice(&publisher_bytes.to_be_bytes());
        row.extend_from_slice(item.publisher.as_bytes());
        row.extend_from_slice(item.payload.as_bytes());
        Ok(row)
    }

    fn decode(row: &'a [u8]) -> Option<Self> {
        let (sequence, rest) = row.split_first_chunk()?;
        let (published_at, rest) = rest.split_first_chunk()?;
        let (publisher_bytes, rest) = rest.split_first_chunk()?;
        let (publisher, payload) =
            rest.split_at_checked(u32::from_be_bytes(*publisher_bytes) as usize)?;
        Some(Self {
            sequence: u64::from_be_bytes(*sequence),
            published_at: i64::from_be_bytes(*published_at),
            publisher: str::from_utf8(publisher).ok()?,
            payload: str::from_utf8(payload).ok()?,
        })
    }

    fn sequence(row: &[u8]) -> Option<u64> {
        let (sequence, _) = row.split_first_chunk()?;
        Some(u64::from_be_bytes(*sequence))
    }

    fn to_stored(&self, id: &str) -> StoredPubsubItem {
        StoredPubsubItem {
            sequence: self.sequence,
            id: id.to_owned(),
            publisher: self.publisher.to_owned(),
            published_at: self.published_at,
            payload: self.payload.to_owned(),
        }
    }
}

macro_rules! pubsub_reads {
    ($handle:ty) => {
        impl PubsubReads for $handle {
            async fn pubsub_node(
                &self,
                service: &str,
                node: &str,
            ) -> Result<Option<StoredPubsubNode>, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                self.read(move |transaction| {
                    transaction
                        .open_table(NODES)
                        .map_err(storage_error)?
                        .get((&*service, &*node))
                        .map_err(storage_error)?
                        .map(|row| stored_node(&node, row.value()))
                        .transpose()
                })
                .await
            }

            async fn pubsub_nodes_after(
                &self,
                service: &str,
                after: Option<&str>,
                limit: NonZeroUsize,
            ) -> Result<Vec<StoredPubsubNode>, PubsubError> {
                let service = Box::<str>::from(service);
                let after = after.map(Box::<str>::from);
                self.read(move |transaction| {
                    let nodes = transaction.open_table(NODES).map_err(storage_error)?;
                    nodes_after(&nodes, &service, after.as_deref(), limit)
                })
                .await
            }

            async fn pubsub_item(
                &self,
                service: &str,
                node: &str,
                item: &str,
            ) -> Result<Option<StoredPubsubItem>, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                let item = Box::<str>::from(item);
                self.read(move |transaction| {
                    transaction
                        .open_table(ITEMS)
                        .map_err(storage_error)?
                        .get((&*service, &*node, &*item))
                        .map_err(storage_error)?
                        .map(|row| {
                            let row = ItemRow::decode(row.value()).ok_or_else(corrupt)?;
                            Ok(row.to_stored(&item))
                        })
                        .transpose()
                })
                .await
            }

            async fn pubsub_last_item(
                &self,
                service: &str,
                node: &str,
            ) -> Result<Option<StoredPubsubItem>, PubsubError> {
                let limits = PubsubPageLimits {
                    items: NonZeroUsize::MIN,
                    payload_bytes: NonZeroUsize::MAX,
                    row_bytes: NonZeroUsize::MAX,
                };
                let mut page = self
                    .pubsub_items_before(service, node, None, limits)
                    .await?;
                Ok(page.items.pop())
            }

            async fn pubsub_items_before(
                &self,
                service: &str,
                node: &str,
                before: Option<u64>,
                limits: PubsubPageLimits,
            ) -> Result<PubsubItemPage, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                self.read(move |transaction| {
                    let items = transaction.open_table(ITEMS).map_err(storage_error)?;
                    let order = transaction.open_table(ITEM_ORDER).map_err(storage_error)?;
                    items_before(&items, &order, (&service, &node), before, limits)
                })
                .await
            }

            async fn pubsub_item_ids_before(
                &self,
                service: &str,
                node: &str,
                before: Option<u64>,
                limit: NonZeroUsize,
                max_bytes: NonZeroUsize,
            ) -> Result<PubsubItemIdPage, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                self.read(move |transaction| {
                    let order = transaction.open_table(ITEM_ORDER).map_err(storage_error)?;
                    item_ids_before(&order, (&service, &node), before, limit, max_bytes)
                })
                .await
            }

            async fn pubsub_subscription(
                &self,
                service: &str,
                node: &str,
                jid: &str,
            ) -> Result<Option<Vec<u8>>, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                let jid = Box::<str>::from(jid);
                self.read(move |transaction| {
                    let value = transaction
                        .open_table(SUBSCRIPTIONS)
                        .map_err(storage_error)?
                        .get((&*service, &*node, &*jid))
                        .map_err(storage_error)?
                        .map(|value| value.value().to_vec());
                    Ok(value)
                })
                .await
            }

            async fn pubsub_subscriptions_after(
                &self,
                service: &str,
                node: &str,
                after: Option<&str>,
                limit: NonZeroUsize,
            ) -> Result<Vec<(String, Vec<u8>)>, PubsubError> {
                let service = Box::<str>::from(service);
                let node = Box::<str>::from(node);
                let after = after.map(Box::<str>::from);
                self.read(move |transaction| {
                    let table = transaction
                        .open_table(SUBSCRIPTIONS)
                        .map_err(storage_error)?;
                    subscriptions_after(&table, (&service, &node), after.as_deref(), limit)
                })
                .await
            }

            async fn pubsub_usage(&self, service: &str) -> Result<PubsubUsage, PubsubError> {
                let service = Box::<str>::from(service);
                self.read(move |transaction| {
                    let services = transaction.open_table(SERVICES).map_err(storage_error)?;
                    Ok(usage(&services, &service)?)
                })
                .await
            }
        }
    };
}

pubsub_reads!(RedbBackendRead);
pubsub_reads!(RedbBackendWrite);

impl PubsubWrites for RedbBackendWrite {
    async fn create_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
        record: &[u8],
        quota: PubsubQuota,
    ) -> Result<(), PubsubError> {
        if node.len() > MAX_PUBSUB_NODE_ID_BYTES || record.len() > MAX_PUBSUB_NODE_RECORD_BYTES {
            return Err(PubsubError::TooLarge);
        }
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let mut row = Vec::with_capacity(COUNTERS_BYTES + record.len());
        row.extend_from_slice(&[0; COUNTERS_BYTES]);
        row.extend_from_slice(record);
        let number = getrandom::u64()
            .map_err(|error| StorageError::with_source(StorageErrorKind::Other, error))?;
        self.run(move |transaction| {
            let nodes = transaction.open_table(NODES).map_err(storage_error)?;
            if nodes
                .get((&*service, &*node))
                .map_err(storage_error)?
                .is_some()
            {
                return Err(PubsubError::NodeExists);
            }
            let services = transaction.open_table(SERVICES).map_err(storage_error)?;
            let mut usage = usage(&services, &service)?;
            usage.nodes = admit_one(usage.nodes, quota.max_nodes).ok_or(PubsubError::NodeLimit)?;
            let added = row_bytes(&[&service, &node], row.len());
            let mut open = OpenNode {
                nodes,
                services,
                key: (&service, &node),
                counters: NodeCounters {
                    number,
                    ..NodeCounters::default()
                },
                row,
                usage,
            };
            open.resize_within(0, added, quota)?;
            open.store()
        })
        .await
    }

    async fn update_pubsub_node(
        &mut self,
        service: &str,
        node: &str,
        record: &[u8],
        max_items: NonZeroUsize,
        quota: PubsubQuota,
    ) -> Result<Vec<String>, PubsubError> {
        if record.len() > MAX_PUBSUB_NODE_RECORD_BYTES {
            return Err(PubsubError::TooLarge);
        }
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let record = Box::<[u8]>::from(record);
        self.run(move |transaction| {
            let mut open =
                OpenNode::load(transaction, &service, &node)?.ok_or(PubsubError::NodeMissing)?;
            let mut rows = ItemRows::open(transaction, &service, &node)?;
            let excess = (open.counters.items as usize).saturating_sub(max_items.get());
            let oldest = rows.oldest(excess)?;
            let old_record = open.row.len() - COUNTERS_BYTES;
            open.resize_within(oldest.bytes + old_record as u64, record.len() as u64, quota)?;
            open.row.truncate(COUNTERS_BYTES);
            open.row.extend_from_slice(&record);
            open.remove_items(oldest.ids.len())?;
            rows.evict(&oldest)?;
            open.store()?;
            Ok(oldest.ids)
        })
        .await
    }

    async fn put_pubsub_item(
        &mut self,
        service: &str,
        node: &str,
        item: NewPubsubItem<'_>,
        max_items: NonZeroUsize,
        quota: PubsubQuota,
    ) -> Result<PubsubPut, PubsubError> {
        if item.id.len() > MAX_PUBSUB_ITEM_ID_BYTES {
            return Err(PubsubError::TooLarge);
        }
        let mut row = ItemRow::encode(&item)?;
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let id = Box::<str>::from(item.id);
        self.run(move |transaction| {
            let mut open =
                OpenNode::load(transaction, &service, &node)?.ok_or(PubsubError::NodeMissing)?;
            let mut rows = ItemRows::open(transaction, &service, &node)?;
            let old = rows.find(&id)?;
            let oldest = if old.is_some() {
                Oldest::default()
            } else {
                let kept = max_items.get() - 1;
                rows.oldest((open.counters.items as usize).saturating_sub(kept))?
            };
            open.resize_within(
                oldest.bytes + old.as_ref().map_or(0, |old| old.bytes),
                row_bytes(&[&service, &node, &id], row.len()),
                quota,
            )?;
            open.remove_items(oldest.ids.len() + usize::from(old.is_some()))?;
            open.counters.items = open.counters.items.checked_add(1).ok_or_else(corrupt)?;
            let sequence = open
                .counters
                .last_sequence
                .checked_add(1)
                .ok_or_else(corrupt)?;
            open.counters.last_sequence = sequence;
            row[..SEQUENCE_BYTES].copy_from_slice(&sequence.to_be_bytes());
            rows.evict(&oldest)?;
            if let Some(old) = &old {
                rows.remove_order(old.sequence)?;
            }
            rows.insert(&id, sequence, &row)?;
            open.store()?;
            Ok(PubsubPut {
                replaced: old.is_some(),
                evicted: oldest.ids,
            })
        })
        .await
    }

    async fn remove_pubsub_item(
        &mut self,
        service: &str,
        node: &str,
        item: &str,
    ) -> Result<bool, PubsubError> {
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let id = Box::<str>::from(item);
        self.run(move |transaction| {
            let Some(mut open) = OpenNode::load(transaction, &service, &node)? else {
                return Ok(false);
            };
            let mut rows = ItemRows::open(transaction, &service, &node)?;
            let Some(old) = rows.find(&id)? else {
                return Ok(false);
            };
            open.resize(old.bytes, 0)?;
            open.remove_items(1)?;
            rows.remove(&id)?;
            rows.remove_order(old.sequence)?;
            open.store()?;
            Ok(true)
        })
        .await
    }

    async fn purge_pubsub_node(&mut self, service: &str, node: &str) -> Result<u32, PubsubError> {
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        self.run(move |transaction| {
            let Some(mut open) = OpenNode::load(transaction, &service, &node)? else {
                return Ok(0);
            };
            let bytes = ItemRows::open(transaction, &service, &node)?.clear()?;
            open.resize(bytes, 0)?;
            let removed = take(&mut open.counters.items);
            open.store()?;
            Ok(removed)
        })
        .await
    }

    async fn delete_pubsub_node(&mut self, service: &str, node: &str) -> Result<bool, PubsubError> {
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        self.run(move |transaction| {
            let Some(open) = OpenNode::load(transaction, &service, &node)? else {
                return Ok(false);
            };
            ItemRows::open(transaction, &service, &node)?.clear()?;
            end_subscriptions(
                transaction,
                (&service, &node),
                (&service, &successor(&node)),
            )?;
            open.delete()?;
            Ok(true)
        })
        .await
    }

    async fn put_pubsub_subscription(
        &mut self,
        service: &str,
        node: &str,
        jid: &str,
        value: &[u8],
        quota: PubsubQuota,
    ) -> Result<bool, PubsubError> {
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let jid = Box::<str>::from(jid);
        let value = Box::<[u8]>::from(value);
        self.run(move |transaction| {
            let mut open =
                OpenNode::load(transaction, &service, &node)?.ok_or(PubsubError::NodeMissing)?;
            let mut table = transaction
                .open_table(SUBSCRIPTIONS)
                .map_err(storage_error)?;
            let key = (&*service, &*node, &*jid);
            let bytes = |value: &[u8]| row_bytes(&[&service, &node, &jid], value.len());
            let old = table
                .get(key)
                .map_err(storage_error)?
                .map(|old| bytes(old.value()));
            if old.is_none() {
                open.counters.subscriptions =
                    admit_one(open.counters.subscriptions, quota.max_subscriptions)
                        .ok_or(PubsubError::SubscriptionLimit)?;
            }
            open.resize_within(old.unwrap_or(0), bytes(&value), quota)?;
            table.insert(key, &*value).map_err(storage_error)?;
            transaction
                .open_table(SUBSCRIBERS)
                .map_err(storage_error)?
                .insert((&*jid, &*service, &*node), ())
                .map_err(storage_error)?;
            open.store()?;
            Ok(old.is_none())
        })
        .await
    }

    async fn remove_pubsub_subscription(
        &mut self,
        service: &str,
        node: &str,
        jid: &str,
    ) -> Result<bool, PubsubError> {
        let service = Box::<str>::from(service);
        let node = Box::<str>::from(node);
        let jid = Box::<str>::from(jid);
        self.run(move |transaction| end_subscription(transaction, &service, &node, &jid))
            .await
    }

    async fn clear_pubsub_subscriber(&mut self, subscriber: &str) -> Result<(), PubsubError> {
        let subscriber = Box::<str>::from(subscriber);
        self.run(move |transaction| {
            let resources = format!("{subscriber}/");
            // The character after the slash ends the range of the resources.
            let after_resources = format!("{subscriber}0");
            let after_bare = successor(&subscriber);
            loop {
                let held = {
                    let table = transaction.open_table(SUBSCRIBERS).map_err(storage_error)?;
                    let bare = (&*subscriber, "", "")..(after_bare.as_str(), "", "");
                    let full = (&*resources, "", "")..(after_resources.as_str(), "", "");
                    table
                        .range(bare)
                        .map_err(storage_error)?
                        .chain(table.range(full).map_err(storage_error)?)
                        .take(SUBSCRIPTIONS_PER_ROUND)
                        .map(|entry| {
                            let (key, _) = entry.map_err(storage_error)?;
                            let (jid, service, node) = key.value();
                            Ok([jid, service, node].map(str::to_owned))
                        })
                        .collect::<Result<Vec<_>, PubsubError>>()?
                };
                if held.is_empty() {
                    return Ok(());
                }
                for [jid, service, node] in &held {
                    end_subscription(transaction, service, node, jid)?;
                }
            }
        })
        .await
    }

    async fn clear_pubsub_service(&mut self, service: &str) -> Result<(), PubsubError> {
        let service = Box::<str>::from(service);
        self.run(move |transaction| {
            let end = successor(&service);
            transaction
                .open_table(NODES)
                .map_err(storage_error)?
                .retain_in((&*service, "")..(end.as_str(), ""), |_, _| false)
                .map_err(storage_error)?;
            transaction
                .open_table(ITEM_ORDER)
                .map_err(storage_error)?
                .retain_in((&*service, "", 0)..(end.as_str(), "", 0), |_, _| false)
                .map_err(storage_error)?;
            transaction
                .open_table(ITEMS)
                .map_err(storage_error)?
                .retain_in((&*service, "", "")..(end.as_str(), "", ""), |_, _| false)
                .map_err(storage_error)?;
            end_subscriptions(transaction, (&service, ""), (&end, ""))?;
            transaction
                .open_table(SERVICES)
                .map_err(storage_error)?
                .remove(&*service)
                .map_err(storage_error)?;
            Ok(())
        })
        .await
    }
}

/// Returns whether the subscription existed.
fn end_subscription(
    transaction: &WriteTransaction,
    service: &str,
    node: &str,
    jid: &str,
) -> Result<bool, PubsubError> {
    transaction
        .open_table(SUBSCRIBERS)
        .map_err(storage_error)?
        .remove((jid, service, node))
        .map_err(storage_error)?;
    let Some(mut open) = OpenNode::load(transaction, service, node)? else {
        return Ok(false);
    };
    let mut table = transaction
        .open_table(SUBSCRIPTIONS)
        .map_err(storage_error)?;
    let Some(bytes) = table
        .remove((service, node, jid))
        .map_err(storage_error)?
        .map(|value| row_bytes(&[service, node, jid], value.value().len()))
    else {
        return Ok(false);
    };
    open.resize(bytes, 0)?;
    open.counters.subscriptions = open
        .counters
        .subscriptions
        .checked_sub(1)
        .ok_or_else(corrupt)?;
    open.store()?;
    Ok(true)
}

/// Removes the subscriptions of the nodes from `start` to before `end`, without changing the counters of these nodes.
fn end_subscriptions(
    transaction: &WriteTransaction,
    start: (&str, &str),
    end: (&str, &str),
) -> Result<(), PubsubError> {
    let mut subscribers = transaction.open_table(SUBSCRIBERS).map_err(storage_error)?;
    let mut failure = None;
    transaction
        .open_table(SUBSCRIPTIONS)
        .map_err(storage_error)?
        .retain_in(
            (start.0, start.1, "")..(end.0, end.1, ""),
            |(service, node, jid), _| {
                if failure.is_none() {
                    failure = subscribers.remove((jid, service, node)).err();
                }
                false
            },
        )
        .map_err(storage_error)?;
    match failure {
        Some(error) => Err(storage_error(error).into()),
        None => Ok(()),
    }
}

/// The counters of one node and its service, which change together with the rows they count.
///
/// Check every limit before the first row changes, because a refused change is not undone.
struct OpenNode<'a> {
    nodes: Table<'a, (&'static str, &'static str), &'static [u8]>,
    services: Table<'a, &'static str, (u32, u64)>,
    key: (&'a str, &'a str),
    counters: NodeCounters,
    row: Vec<u8>,
    usage: PubsubUsage,
}

impl<'a> OpenNode<'a> {
    fn load(
        transaction: &'a WriteTransaction,
        service: &'a str,
        node: &'a str,
    ) -> Result<Option<Self>, PubsubError> {
        let nodes = transaction.open_table(NODES).map_err(storage_error)?;
        let Some(row) = nodes
            .get((service, node))
            .map_err(storage_error)?
            .map(|row| row.value().to_vec())
        else {
            return Ok(None);
        };
        let (counters, _) = NodeCounters::split(&row).ok_or_else(corrupt)?;
        let services = transaction.open_table(SERVICES).map_err(storage_error)?;
        let usage = usage(&services, service)?;
        Ok(Some(Self {
            nodes,
            services,
            key: (service, node),
            counters,
            row,
            usage,
        }))
    }

    fn resize(&mut self, removed: u64, added: u64) -> Result<(), PubsubError> {
        for bytes in [&mut self.counters.bytes, &mut self.usage.bytes] {
            *bytes = bytes
                .checked_sub(removed)
                .and_then(|bytes| bytes.checked_add(added))
                .ok_or_else(corrupt)?;
        }
        Ok(())
    }

    /// Refuses only growth, so data above a lowered limit can still be replaced by less.
    fn resize_within(
        &mut self,
        removed: u64,
        added: u64,
        quota: PubsubQuota,
    ) -> Result<(), PubsubError> {
        self.resize(removed, added)?;
        if added > removed && self.usage.bytes > quota.max_bytes.get() as u64 {
            return Err(PubsubError::ByteLimit);
        }
        Ok(())
    }

    fn remove_items(&mut self, removed: usize) -> Result<(), PubsubError> {
        self.counters.items = u32::try_from(removed)
            .ok()
            .and_then(|removed| self.counters.items.checked_sub(removed))
            .ok_or_else(corrupt)?;
        Ok(())
    }

    fn store(mut self) -> Result<(), PubsubError> {
        self.counters.write_to(&mut self.row);
        self.nodes
            .insert(self.key, self.row.as_slice())
            .map_err(storage_error)?;
        self.services
            .insert(self.key.0, (self.usage.nodes, self.usage.bytes))
            .map_err(storage_error)?;
        Ok(())
    }

    fn delete(mut self) -> Result<(), PubsubError> {
        self.nodes.remove(self.key).map_err(storage_error)?;
        let nodes = self.usage.nodes.checked_sub(1).ok_or_else(corrupt)?;
        let bytes = self
            .usage
            .bytes
            .checked_sub(self.counters.bytes)
            .ok_or_else(corrupt)?;
        if nodes == 0 {
            self.services.remove(self.key.0).map_err(storage_error)?;
        } else {
            self.services
                .insert(self.key.0, (nodes, bytes))
                .map_err(storage_error)?;
        }
        Ok(())
    }
}

struct FoundItem {
    sequence: u64,
    bytes: u64,
}

#[derive(Default)]
struct Oldest {
    ids: Vec<String>,
    last_sequence: u64,
    bytes: u64,
}

struct ItemRows<'a> {
    items: Table<'a, (&'static str, &'static str, &'static str), &'static [u8]>,
    order: Table<'a, (&'static str, &'static str, u64), &'static str>,
    service: &'a str,
    node: &'a str,
}

impl<'a> ItemRows<'a> {
    fn open(
        transaction: &'a WriteTransaction,
        service: &'a str,
        node: &'a str,
    ) -> Result<Self, PubsubError> {
        Ok(Self {
            items: transaction.open_table(ITEMS).map_err(storage_error)?,
            order: transaction.open_table(ITEM_ORDER).map_err(storage_error)?,
            service,
            node,
        })
    }

    fn find(&self, id: &str) -> Result<Option<FoundItem>, PubsubError> {
        self.items
            .get((self.service, self.node, id))
            .map_err(storage_error)?
            .map(|row| {
                Ok(FoundItem {
                    sequence: ItemRow::sequence(row.value()).ok_or_else(corrupt)?,
                    bytes: row_bytes(&[self.service, self.node, id], row.value().len()),
                })
            })
            .transpose()
    }

    fn oldest(&self, count: usize) -> Result<Oldest, PubsubError> {
        let mut oldest = Oldest::default();
        for entry in self
            .order
            .range((self.service, self.node, 0)..=(self.service, self.node, u64::MAX))
            .map_err(storage_error)?
            .take(count)
        {
            let (key, id) = entry.map_err(storage_error)?;
            let item = self.find(id.value())?.ok_or_else(corrupt)?;
            oldest.ids.push(id.value().to_owned());
            oldest.last_sequence = key.value().2;
            oldest.bytes += item.bytes;
        }
        Ok(oldest)
    }

    fn evict(&mut self, oldest: &Oldest) -> Result<(), PubsubError> {
        if oldest.ids.is_empty() {
            return Ok(());
        }
        for id in &oldest.ids {
            self.remove(id)?;
        }
        self.order
            .retain_in(
                (self.service, self.node, 0)..=(self.service, self.node, oldest.last_sequence),
                |_, _| false,
            )
            .map_err(storage_error)?;
        Ok(())
    }

    fn insert(&mut self, id: &str, sequence: u64, row: &[u8]) -> Result<(), PubsubError> {
        self.items
            .insert((self.service, self.node, id), row)
            .map_err(storage_error)?;
        self.order
            .insert((self.service, self.node, sequence), id)
            .map_err(storage_error)?;
        Ok(())
    }

    fn remove(&mut self, id: &str) -> Result<(), PubsubError> {
        self.items
            .remove((self.service, self.node, id))
            .map_err(storage_error)?;
        Ok(())
    }

    fn remove_order(&mut self, sequence: u64) -> Result<(), PubsubError> {
        self.order
            .remove((self.service, self.node, sequence))
            .map_err(storage_error)?;
        Ok(())
    }

    /// Returns the bytes of the removed items.
    fn clear(mut self) -> Result<u64, PubsubError> {
        let mut bytes = 0;
        self.items
            .retain_in(
                (self.service, self.node, "")..(self.service, successor(self.node).as_str(), ""),
                |(service, node, id), row| {
                    bytes += row_bytes(&[service, node, id], row.len());
                    false
                },
            )
            .map_err(storage_error)?;
        self.order
            .retain_in(
                (self.service, self.node, 0)..=(self.service, self.node, u64::MAX),
                |_, _| false,
            )
            .map_err(storage_error)?;
        Ok(bytes)
    }
}

fn admit_one(count: u32, limit: NonZeroUsize) -> Option<u32> {
    count
        .checked_add(1)
        .filter(|count| *count as usize <= limit.get())
}

fn row_bytes(key: &[&str], value: usize) -> u64 {
    key.iter().map(|part| part.len() as u64).sum::<u64>() + value as u64
}

fn usage(
    services: &impl ReadableTable<&'static str, (u32, u64)>,
    service: &str,
) -> Result<PubsubUsage, StorageError> {
    let row = services.get(service).map_err(storage_error)?;
    Ok(row.map_or_else(PubsubUsage::default, |row| {
        let (nodes, bytes) = row.value();
        PubsubUsage { nodes, bytes }
    }))
}

fn stored_node(node: &str, row: &[u8]) -> Result<StoredPubsubNode, PubsubError> {
    let (counters, record) = NodeCounters::split(row).ok_or_else(corrupt)?;
    Ok(StoredPubsubNode {
        node: node.to_owned(),
        record: record.to_vec(),
        items: counters.items,
        number: counters.number,
        bytes: counters.bytes,
    })
}

fn nodes_after(
    nodes: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    service: &str,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<StoredPubsubNode>, PubsubError> {
    let end = successor(service);
    let start = after.map_or(Bound::Included((service, "")), |node| {
        Bound::Excluded((service, node))
    });
    nodes
        .range((start, Bound::Excluded((end.as_str(), ""))))
        .map_err(storage_error)?
        .take(limit.get())
        .map(|entry| {
            let (key, row) = entry.map_err(storage_error)?;
            stored_node(key.value().1, row.value())
        })
        .collect()
}

fn items_before(
    items: &impl ReadableTable<(&'static str, &'static str, &'static str), &'static [u8]>,
    order: &impl ReadableTable<(&'static str, &'static str, u64), &'static str>,
    (service, node): (&str, &str),
    before: Option<u64>,
    limits: PubsubPageLimits,
) -> Result<PubsubItemPage, PubsubError> {
    let mut page = PubsubItemPage::default();
    let mut payload_bytes = 0usize;
    let mut read_bytes = 0u64;
    for entry in order_before(order, (service, node), before)?.rev() {
        if page.items.len() == limits.items.get() {
            return Ok(page);
        }
        let (_, id) = entry.map_err(storage_error)?;
        let row = items
            .get((service, node, id.value()))
            .map_err(storage_error)?
            .ok_or_else(corrupt)?;
        let item = ItemRow::decode(row.value()).ok_or_else(corrupt)?;
        payload_bytes = payload_bytes.saturating_add(item.payload.len());
        read_bytes += row_bytes(&[service, node, id.value()], row.value().len());
        let is_full = payload_bytes > limits.payload_bytes.get()
            || read_bytes > limits.row_bytes.get() as u64;
        if is_full && !page.items.is_empty() {
            return Ok(page);
        }
        page.items.push(item.to_stored(id.value()));
    }
    page.complete = true;
    Ok(page)
}

fn item_ids_before(
    order: &impl ReadableTable<(&'static str, &'static str, u64), &'static str>,
    (service, node): (&str, &str),
    before: Option<u64>,
    limit: NonZeroUsize,
    max_bytes: NonZeroUsize,
) -> Result<PubsubItemIdPage, PubsubError> {
    let mut page = PubsubItemIdPage::default();
    let mut bytes = 0u64;
    for entry in order_before(order, (service, node), before)?.rev() {
        if page.items.len() == limit.get() {
            return Ok(page);
        }
        let (key, id) = entry.map_err(storage_error)?;
        bytes += row_bytes(&[service, node, id.value()], SEQUENCE_BYTES);
        if bytes > max_bytes.get() as u64 && !page.items.is_empty() {
            return Ok(page);
        }
        page.items.push((key.value().2, id.value().to_owned()));
    }
    page.complete = true;
    Ok(page)
}

/// The order rows of a node below the sequence number `before`, oldest first.
fn order_before<'a>(
    order: &'a impl ReadableTable<(&'static str, &'static str, u64), &'static str>,
    (service, node): (&str, &str),
    before: Option<u64>,
) -> Result<Range<'a, (&'static str, &'static str, u64), &'static str>, StorageError> {
    let end = before.map_or(Bound::Included((service, node, u64::MAX)), |sequence| {
        Bound::Excluded((service, node, sequence))
    });
    order
        .range((Bound::Included((service, node, 0)), end))
        .map_err(storage_error)
}

fn subscriptions_after(
    table: &impl ReadableTable<(&'static str, &'static str, &'static str), &'static [u8]>,
    (service, node): (&str, &str),
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<(String, Vec<u8>)>, PubsubError> {
    let end = successor(node);
    let start = after.map_or(Bound::Included((service, node, "")), |jid| {
        Bound::Excluded((service, node, jid))
    });
    table
        .range((start, Bound::Excluded((service, end.as_str(), ""))))
        .map_err(storage_error)?
        .take(limit.get())
        .map(|entry| {
            let (key, value) = entry.map_err(storage_error)?;
            Ok((key.value().2.to_owned(), value.value().to_vec()))
        })
        .collect()
}

fn corrupt() -> PubsubError {
    StorageError::new(StorageErrorKind::CorruptData).into()
}
