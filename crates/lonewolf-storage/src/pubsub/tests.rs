// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU32, NonZeroUsize};

use ::redb::backends::InMemoryBackend;
use ::redb::{
    Database, Key, ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition, Value,
};
use futures_executor::block_on;
use lonewolf_auth::scram::{ScramCredentials, ScramVerifier, ScramVerifierData};

use super::redb::{ITEM_ORDER, ITEMS, NODES, SERVICES, SUBSCRIBERS, SUBSCRIPTIONS};
use super::{
    MAX_PUBSUB_ITEM_ID_BYTES, MAX_PUBSUB_NODE_ID_BYTES, MAX_PUBSUB_NODE_RECORD_BYTES,
    NewPubsubItem, PubsubError, PubsubItemPage, PubsubPageLimits, PubsubPut, PubsubQuota,
    PubsubReads, PubsubUsage, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use crate::account::{AccountError, AccountReads, AccountWrites, NewAccount};
use crate::bookmarks::{BookmarkReads, BookmarkSource};
use crate::tests::{TestResult, assert_storage_error, key, new_account, write};
use crate::{RedbBackend, RedbStorage, Storage, StorageErrorKind, WriteTransaction};

const SERVICE: &str = "a@x";
const NODE: &str = "urn:example:node";
const PUBLISHER: &str = "a@x/desk";
const SOURCES: [BookmarkSource; 2] = [BookmarkSource::PrivateXml, BookmarkSource::LegacyNode];
const PUBLISHED_AT: i64 = 1_700_000_000;

const QUOTA: PubsubQuota = PubsubQuota {
    max_nodes: count(10),
    max_bytes: count(1_048_576),
    max_subscriptions: count(10),
};

const fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

fn bytes_quota(max_bytes: u64) -> TestResult<PubsubQuota> {
    Ok(PubsubQuota {
        max_bytes: NonZeroUsize::new(usize::try_from(max_bytes)?).ok_or("zero byte limit")?,
        ..QUOTA
    })
}

fn item<'a>(id: &'a str, payload: &'a str) -> NewPubsubItem<'a> {
    NewPubsubItem {
        id,
        publisher: PUBLISHER,
        published_at: PUBLISHED_AT,
        payload,
    }
}

fn stored(sequence: u64, id: &str, payload: &str) -> StoredPubsubItem {
    StoredPubsubItem {
        sequence,
        id: id.to_owned(),
        publisher: PUBLISHER.to_owned(),
        published_at: PUBLISHED_AT,
        payload: payload.to_owned(),
    }
}

fn put(replaced: bool, evicted: &[&str]) -> PubsubPut {
    PubsubPut {
        replaced,
        evicted: evicted.iter().copied().map(str::to_owned).collect(),
    }
}

fn ids(page: &PubsubItemPage) -> Vec<&str> {
    page.items.iter().map(|item| item.id.as_str()).collect()
}

const NO_LIMITS: PubsubPageLimits = PubsubPageLimits {
    items: NonZeroUsize::MAX,
    payload_bytes: NonZeroUsize::MAX,
    row_bytes: NonZeroUsize::MAX,
};

async fn all_items(
    reader: &impl PubsubReads,
    service: &str,
    node: &str,
) -> TestResult<PubsubItemPage> {
    let page = reader
        .pubsub_items_before(service, node, None, NO_LIMITS)
        .await?;
    assert!(page.complete);
    Ok(page)
}

async fn all_nodes(reader: &impl PubsubReads, service: &str) -> TestResult<Vec<String>> {
    Ok(reader
        .pubsub_nodes_after(service, None, NonZeroUsize::MAX)
        .await?
        .into_iter()
        .map(|stored| stored.node)
        .collect())
}

async fn all_subscriptions(
    reader: &impl PubsubReads,
    service: &str,
    node: &str,
) -> TestResult<Vec<(String, Vec<u8>)>> {
    Ok(reader
        .pubsub_subscriptions_after(service, node, None, NonZeroUsize::MAX)
        .await?)
}

async fn put_items(
    writer: &mut impl PubsubWrites,
    service: &str,
    node: &str,
    ids: &[&str],
) -> TestResult {
    for id in ids {
        writer
            .put_pubsub_item(service, node, item(id, "<a/>"), count(100), QUOTA)
            .await?;
    }
    Ok(())
}

fn dump<K: Key + 'static, V: Value + 'static>(
    reader: &ReadTransaction,
    table: TableDefinition<K, V>,
    rows: &mut Vec<String>,
) -> TestResult {
    for entry in reader.open_table(table)?.iter()? {
        let (key, value) = entry?;
        rows.push(format!("{table} {:?} {:?}", key.value(), value.value()));
    }
    Ok(())
}

fn rows(storage: &impl AsRef<Database>) -> TestResult<Vec<String>> {
    let reader = storage.as_ref().begin_read()?;
    let mut rows = Vec::new();
    dump(&reader, NODES, &mut rows)?;
    dump(&reader, ITEMS, &mut rows)?;
    dump(&reader, ITEM_ORDER, &mut rows)?;
    dump(&reader, SUBSCRIPTIONS, &mut rows)?;
    dump(&reader, SUBSCRIBERS, &mut rows)?;
    dump(&reader, SERVICES, &mut rows)?;
    Ok(rows)
}

async fn assert_counters_match_rows<S: Storage + AsRef<Database>>(storage: &S) -> TestResult {
    let raw = storage.as_ref().begin_read()?;
    let mut nodes = BTreeMap::new();
    for entry in raw.open_table(NODES)?.iter()? {
        let (key, row) = entry?;
        let (service, node) = key.value();
        let bytes = service.len() + node.len() + row.value().len();
        nodes.insert((service.to_owned(), node.to_owned()), (0u32, bytes as u64));
    }
    for (table, counted) in [(ITEMS, 1), (SUBSCRIPTIONS, 0)] {
        for entry in raw.open_table(table)?.iter()? {
            let (key, row) = entry?;
            let (service, node, id) = key.value();
            let (items, bytes) = nodes
                .get_mut(&(service.to_owned(), node.to_owned()))
                .ok_or("row without a node")?;
            *items += counted;
            *bytes += (service.len() + node.len() + id.len() + row.value().len()) as u64;
        }
    }

    let reader = storage.begin_read().await?;
    let mut services = BTreeMap::new();
    for ((service, node), (items, bytes)) in &nodes {
        let stored = reader
            .pubsub_node(service, node)
            .await?
            .ok_or("missing node")?;
        assert_eq!((stored.items, stored.bytes), (*items, *bytes), "{node}");
        let (nodes, total) = services.entry(service.clone()).or_insert((0u32, 0u64));
        *nodes += 1;
        *total += bytes;
    }
    let mut stored_services = BTreeMap::new();
    for entry in raw.open_table(SERVICES)?.iter()? {
        let (service, usage) = entry?;
        stored_services.insert(service.value().to_owned(), usage.value());
    }
    assert_eq!(stored_services, services);

    let mut subscriptions = BTreeSet::new();
    for entry in raw.open_table(SUBSCRIPTIONS)?.iter()? {
        let (key, _) = entry?;
        let (service, node, jid) = key.value();
        subscriptions.insert([jid, service, node].map(str::to_owned));
    }
    let mut subscribers = BTreeSet::new();
    for entry in raw.open_table(SUBSCRIBERS)?.iter()? {
        let (key, _) = entry?;
        let (jid, service, node) = key.value();
        subscribers.insert([jid, service, node].map(str::to_owned));
    }
    assert_eq!(subscribers, subscriptions);

    let order = raw.open_table(ITEM_ORDER)?;
    assert_eq!(order.len()?, raw.open_table(ITEMS)?.len()?);
    for entry in order.iter()? {
        let (key, id) = entry?;
        let (service, node, sequence) = key.value();
        let item = reader
            .pubsub_item(service, node, id.value())
            .await?
            .ok_or("order row without an item")?;
        assert_eq!(item.sequence, sequence);
    }
    Ok(())
}

macro_rules! on_each_backend {
    ($($name:ident),* $(,)?) => {
        mod backend {
            $(#[test]
            fn $name() -> super::TestResult {
                super::$name(super::RedbBackend::new(super::database()?)?)
            })*
        }

        mod cached {
            $(#[test]
            fn $name() -> super::TestResult {
                super::$name(super::RedbStorage::new(super::database()?)?)
            })*
        }
    };
}

on_each_backend!(
    a_node_is_created_once_per_service,
    a_node_keeps_its_number_and_the_next_one_with_its_name_has_another,
    creating_a_node_above_the_node_limit_changes_nothing,
    nodes_are_read_in_node_order_and_paged_by_node_id,
    a_new_item_on_a_full_node_removes_the_oldest_items,
    an_existing_id_replaces_the_item_and_makes_it_the_newest,
    items_follow_publication_order_when_the_clock_steps_back,
    a_removed_newest_item_does_not_free_its_sequence_number,
    writes_over_the_byte_limit_change_nothing,
    a_service_at_its_byte_limit_accepts_smaller_and_equal_replacements,
    items_are_read_newest_first_within_the_limits_of_a_page,
    a_page_of_items_ends_when_their_rows_are_long,
    item_ids_are_read_newest_first_whatever_the_size_of_the_items,
    updating_a_node_replaces_its_record_and_removes_the_oldest_items,
    purging_a_node_keeps_the_node_and_its_subscriptions,
    deleting_a_node_removes_only_its_own_rows,
    subscriptions_are_limited_per_node_and_replaced_in_place,
    data_over_a_lowered_quota_stays_readable_and_removable,
    ids_and_records_over_their_constant_are_refused,
    clearing_a_service_spares_services_that_share_its_prefix,
    clearing_a_subscriber_ends_the_subscriptions_of_all_its_addresses,
    a_subscriber_with_many_subscriptions_is_cleared_completely,
    a_new_account_inherits_nothing_that_was_left_for_its_address,
    a_refused_creation_of_an_account_clears_nothing,
    changes_to_a_missing_node_are_refused_or_report_nothing,
    a_dropped_write_leaves_every_row_unchanged,
);

fn database() -> TestResult<Database> {
    Ok(Database::builder()
        .set_cache_size(1024 * 1024)
        .create_with_backend(InMemoryBackend::new())?)
}

fn a_node_is_created_once_per_service<S: Storage + AsRef<Database>>(storage: S) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, NODE, b"\0first\xff", QUOTA)
            .await?;
        let error = writer
            .create_pubsub_node(SERVICE, NODE, b"second", QUOTA)
            .await
            .expect_err("existing node created again");
        assert!(matches!(error, PubsubError::NodeExists));
        writer
            .create_pubsub_node("b@x", NODE, b"other", QUOTA)
            .await?;
        assert_eq!(
            writer
                .pubsub_node(SERVICE, NODE)
                .await?
                .ok_or("missing node")?
                .record,
            b"\0first\xff"
        );
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        for (service, record) in [(SERVICE, &b"\0first\xff"[..]), ("b@x", b"other")] {
            let node = reader
                .pubsub_node(service, NODE)
                .await?
                .ok_or("missing node")?;
            assert_eq!((node.node.as_str(), node.items), (NODE, 0));
            assert_eq!(node.record, record);
            let usage = reader.pubsub_usage(service).await?;
            assert_eq!((usage.nodes, usage.bytes), (1, node.bytes));
        }
        assert!(reader.pubsub_node(SERVICE, "urn").await?.is_none());
        assert!(reader.pubsub_node("a@", NODE).await?.is_none());
        assert_counters_match_rows(&storage).await
    })
}

fn a_node_keeps_its_number_and_the_next_one_with_its_name_has_another(
    storage: impl Storage,
) -> TestResult {
    block_on(async {
        let number = async || {
            let reader = storage.begin_read().await?;
            let node = reader.pubsub_node(SERVICE, NODE).await?;
            TestResult::Ok(node.ok_or("missing node")?.number)
        };
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, NODE, b"record", QUOTA)
            .await?;
        writer.commit().await?;
        let first = number().await?;

        let mut writer = storage.begin_write().await?;
        writer
            .put_pubsub_item(SERVICE, NODE, item("a", "x"), count(1), QUOTA)
            .await?;
        writer
            .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"value", QUOTA)
            .await?;
        writer
            .update_pubsub_node(SERVICE, NODE, b"other", count(2), QUOTA)
            .await?;
        writer.purge_pubsub_node(SERVICE, NODE).await?;
        writer.commit().await?;
        assert_eq!(number().await?, first);

        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_pubsub_node(SERVICE, NODE).await?);
        writer
            .create_pubsub_node(SERVICE, NODE, b"record", QUOTA)
            .await?;
        writer.commit().await?;
        assert_ne!(number().await?, first);
        Ok(())
    })
}

fn creating_a_node_above_the_node_limit_changes_nothing<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    let quota = PubsubQuota {
        max_nodes: count(2),
        ..QUOTA
    };
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, "1", b"", quota).await?;
        writer.create_pubsub_node(SERVICE, "2", b"", quota).await?;
        writer.commit().await?;
        let before = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        let error = writer
            .create_pubsub_node(SERVICE, "3", b"", quota)
            .await
            .expect_err("node above the limit created");
        assert!(matches!(error, PubsubError::NodeLimit));
        assert_eq!(writer.pubsub_usage(SERVICE).await?.nodes, 2);
        writer.commit().await?;
        assert_eq!(rows(&storage)?, before);

        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node("b@x", "3", b"", quota).await?;
        assert!(writer.delete_pubsub_node(SERVICE, "1").await?);
        writer.create_pubsub_node(SERVICE, "3", b"", quota).await?;
        writer.commit().await?;
        assert_counters_match_rows(&storage).await
    })
}

fn nodes_are_read_in_node_order_and_paged_by_node_id<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for node in ["d", "b", "", "c"] {
            writer
                .create_pubsub_node(SERVICE, node, node.as_bytes(), QUOTA)
                .await?;
        }
        writer
            .create_pubsub_node("a@x.example", "a", b"", QUOTA)
            .await?;
        assert_eq!(all_nodes(&writer, SERVICE).await?, ["", "b", "c", "d"]);
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        let page = async |after, limit| -> TestResult<Vec<String>> {
            let nodes = reader
                .pubsub_nodes_after(SERVICE, after, count(limit))
                .await?;
            assert!(
                nodes
                    .iter()
                    .all(|stored| stored.record == stored.node.as_bytes())
            );
            Ok(nodes.into_iter().map(|stored| stored.node).collect())
        };
        assert_eq!(page(None, 2).await?, ["", "b"]);
        assert_eq!(page(Some("b"), 2).await?, ["c", "d"]);
        assert_eq!(page(Some("bb"), 1).await?, ["c"]);
        assert_eq!(page(Some(""), 9).await?, ["b", "c", "d"]);
        assert!(page(Some("d"), 9).await?.is_empty());
        assert!(all_nodes(&reader, "a@").await?.is_empty());
        Ok(())
    })
}

fn a_new_item_on_a_full_node_removes_the_oldest_items<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        for id in ["z", "y", "x"] {
            assert_eq!(
                writer
                    .put_pubsub_item(SERVICE, NODE, item(id, "<a/>"), count(3), QUOTA)
                    .await?,
                put(false, &[])
            );
        }
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, NODE, item("w", "<a/>"), count(3), QUOTA)
                .await?,
            put(false, &["z"])
        );
        assert_eq!(
            ids(&all_items(&writer, SERVICE, NODE).await?),
            ["w", "x", "y"]
        );
        assert!(writer.pubsub_item(SERVICE, NODE, "z").await?.is_none());
        writer.commit().await?;
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, NODE, item("v", "<a/>"), count(2), QUOTA)
                .await?,
            put(false, &["y", "x"])
        );
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, NODE, item("u", "<a/>"), NonZeroUsize::MIN, QUOTA)
                .await?,
            put(false, &["w", "v"])
        );
        writer.commit().await?;
        assert_eq!(
            ids(&all_items(&storage.begin_read().await?, SERVICE, NODE).await?),
            ["u"]
        );
        assert_counters_match_rows(&storage).await
    })
}

fn an_existing_id_replaces_the_item_and_makes_it_the_newest<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        put_items(&mut writer, SERVICE, NODE, &["a", "b", "c"]).await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<longer/>"), count(3), QUOTA)
                .await?,
            put(true, &[])
        );
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        let newest = stored(4, "a", "<longer/>");
        assert_eq!(
            all_items(&reader, SERVICE, NODE).await?.items,
            [
                newest.clone(),
                stored(3, "c", "<a/>"),
                stored(2, "b", "<a/>")
            ]
        );
        assert_eq!(
            reader.pubsub_last_item(SERVICE, NODE).await?,
            Some(newest.clone())
        );
        assert_eq!(reader.pubsub_item(SERVICE, NODE, "a").await?, Some(newest));
        assert_eq!(
            reader
                .pubsub_node(SERVICE, NODE)
                .await?
                .ok_or("missing node")?
                .items,
            3
        );
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<b/>"), NonZeroUsize::MIN, QUOTA)
                .await?,
            put(true, &[])
        );
        writer.commit().await?;
        assert_counters_match_rows(&storage).await
    })
}

fn items_follow_publication_order_when_the_clock_steps_back<S: Storage>(storage: S) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        for (id, published_at) in [("first", 30), ("second", 30), ("third", i64::MIN)] {
            let item = NewPubsubItem {
                published_at,
                ..item(id, "<a/>")
            };
            writer
                .put_pubsub_item(SERVICE, NODE, item, count(9), QUOTA)
                .await?;
        }
        writer.commit().await?;
        let page = all_items(&storage.begin_read().await?, SERVICE, NODE).await?;
        assert_eq!(ids(&page), ["third", "second", "first"]);
        assert_eq!(page.items[0].published_at, i64::MIN);
        Ok(())
    })
}

fn a_removed_newest_item_does_not_free_its_sequence_number<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        put_items(&mut writer, SERVICE, NODE, &["a", "b"]).await?;
        assert!(writer.remove_pubsub_item(SERVICE, NODE, "b").await?);
        assert!(!writer.remove_pubsub_item(SERVICE, NODE, "b").await?);
        writer.commit().await?;
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        put_items(&mut writer, SERVICE, NODE, &["c"]).await?;
        assert_eq!(writer.purge_pubsub_node(SERVICE, NODE).await?, 2);
        put_items(&mut writer, SERVICE, NODE, &["d"]).await?;
        writer.commit().await?;
        assert_eq!(
            storage
                .begin_read()
                .await?
                .pubsub_last_item(SERVICE, NODE)
                .await?,
            Some(stored(4, "d", "<a/>"))
        );
        Ok(())
    })
}

fn writes_over_the_byte_limit_change_nothing<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, NODE, b"record", QUOTA)
            .await?;
        let empty = writer.pubsub_usage(SERVICE).await?.bytes;
        put_items(&mut writer, SERVICE, NODE, &["a"]).await?;
        let item_bytes = writer.pubsub_usage(SERVICE).await?.bytes - empty;
        put_items(&mut writer, SERVICE, NODE, &["b"]).await?;
        writer
            .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"value", QUOTA)
            .await?;
        writer.commit().await?;
        let before = rows(&storage)?;
        let used = storage.begin_read().await?.pubsub_usage(SERVICE).await?;
        let full = bytes_quota(used.bytes)?;
        let almost = bytes_quota(used.bytes + item_bytes - 1)?;

        let mut writer = storage.begin_write().await?;
        let refused = [
            writer
                .create_pubsub_node(SERVICE, "n", b"", full)
                .await
                .err(),
            writer
                .update_pubsub_node(SERVICE, NODE, b"records", count(9), full)
                .await
                .err(),
            writer
                .put_pubsub_item(SERVICE, NODE, item("c", "<a/>"), count(9), almost)
                .await
                .err(),
            writer
                .put_pubsub_item(SERVICE, NODE, item("c", "<aa/>"), count(2), full)
                .await
                .err(),
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<aa/>"), count(9), full)
                .await
                .err(),
            writer
                .put_pubsub_subscription(SERVICE, NODE, "c@x", b"", full)
                .await
                .err(),
            writer
                .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"values", full)
                .await
                .err(),
        ];
        for error in refused {
            assert!(matches!(error, Some(PubsubError::ByteLimit)), "{error:?}");
        }
        assert_eq!(writer.pubsub_usage(SERVICE).await?, used);
        writer.commit().await?;
        assert_eq!(rows(&storage)?, before);

        let mut writer = storage.begin_write().await?;
        writer
            .put_pubsub_item(
                SERVICE,
                NODE,
                item("c", "<a/>"),
                count(9),
                bytes_quota(used.bytes + item_bytes)?,
            )
            .await?;
        writer.commit().await?;
        assert_counters_match_rows(&storage).await
    })
}

fn a_service_at_its_byte_limit_accepts_smaller_and_equal_replacements<
    S: Storage + AsRef<Database>,
>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, NODE, b"record", QUOTA)
            .await?;
        put_items(&mut writer, SERVICE, NODE, &["a", "b"]).await?;
        writer
            .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"value", QUOTA)
            .await?;
        let used = writer.pubsub_usage(SERVICE).await?.bytes;
        writer.commit().await?;

        for max_bytes in [used, 1] {
            let quota = bytes_quota(max_bytes)?;
            let mut writer = storage.begin_write().await?;
            assert_eq!(
                writer
                    .put_pubsub_item(SERVICE, NODE, item("a", "<b/>"), count(9), quota)
                    .await?,
                put(true, &[])
            );
            assert_eq!(
                writer
                    .put_pubsub_item(SERVICE, NODE, item("c", "<c/>"), count(2), quota)
                    .await?,
                put(false, &["b"])
            );
            writer
                .update_pubsub_node(SERVICE, NODE, b"recorD", count(9), quota)
                .await?;
            writer
                .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"VALUE", quota)
                .await?;
            assert_eq!(writer.pubsub_usage(SERVICE).await?.bytes, used);
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<>"), count(9), quota)
                .await?;
            writer
                .update_pubsub_node(SERVICE, NODE, b"rec", count(9), quota)
                .await?;
            writer
                .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"val", quota)
                .await?;
            assert_eq!(writer.pubsub_usage(SERVICE).await?.bytes, used - 7);
            drop(writer);
        }
        assert_counters_match_rows(&storage).await
    })
}

fn items_are_read_newest_first_within_the_limits_of_a_page<S: Storage>(storage: S) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for node in [NODE, "urn:example:node2"] {
            writer.create_pubsub_node(SERVICE, node, b"", QUOTA).await?;
        }
        for (id, payload) in [("a", "1"), ("b", "22"), ("c", "333"), ("d", "4444")] {
            writer
                .put_pubsub_item(SERVICE, NODE, item(id, payload), count(9), QUOTA)
                .await?;
        }
        put_items(&mut writer, SERVICE, "urn:example:node2", &["other"]).await?;
        assert_eq!(
            ids(&all_items(&writer, SERVICE, NODE).await?),
            ["d", "c", "b", "a"]
        );
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        let page = async |before, items, payload_bytes| -> TestResult<(Vec<String>, bool)> {
            let limits = PubsubPageLimits {
                items,
                payload_bytes,
                ..NO_LIMITS
            };
            let page = reader
                .pubsub_items_before(SERVICE, NODE, before, limits)
                .await?;
            let ids = page.items.into_iter().map(|item| item.id).collect();
            Ok((ids, page.complete))
        };
        let expected = |ids: &[&str], complete| {
            (
                ids.iter().copied().map(str::to_owned).collect::<Vec<_>>(),
                complete,
            )
        };
        const MAX: NonZeroUsize = NonZeroUsize::MAX;
        for (before, limit, max_bytes, ids, complete) in [
            (None, MAX, MAX, &["d", "c", "b", "a"][..], true),
            (None, count(4), count(10), &["d", "c", "b", "a"], true),
            (None, count(3), MAX, &["d", "c", "b"], false),
            (None, count(1), MAX, &["d"], false),
            (None, MAX, count(9), &["d", "c", "b"], false),
            (None, MAX, count(7), &["d", "c"], false),
            (None, MAX, count(6), &["d"], false),
            (None, MAX, count(1), &["d"], false),
            (Some(5), count(2), MAX, &["d", "c"], false),
            (Some(4), count(2), MAX, &["c", "b"], false),
            (Some(3), count(2), MAX, &["b", "a"], true),
            (Some(2), MAX, count(1), &["a"], true),
            (Some(1), MAX, MAX, &[], true),
            (Some(0), MAX, MAX, &[], true),
            (Some(u64::MAX), count(1), MAX, &["d"], false),
        ] {
            assert_eq!(
                page(before, limit, max_bytes).await?,
                expected(ids, complete),
                "before {before:?}, limit {limit}, max_bytes {max_bytes}"
            );
        }
        for (service, node) in [("a@", NODE), (SERVICE, "urn:example:nod")] {
            assert!(all_items(&reader, service, node).await?.items.is_empty());
            assert!(reader.pubsub_last_item(service, node).await?.is_none());
        }
        Ok(())
    })
}

fn a_page_of_items_ends_when_their_rows_are_long(storage: impl Storage) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        let created = writer.pubsub_usage(SERVICE).await?.bytes;
        put_items(&mut writer, SERVICE, NODE, &["a", "b", "c"]).await?;
        let row = usize::try_from(writer.pubsub_usage(SERVICE).await?.bytes - created)? / 3;
        for (row_bytes, found, complete) in [
            (3 * row, &["c", "b", "a"][..], true),
            (3 * row - 1, &["c", "b"], false),
            (2 * row - 1, &["c"], false),
            (1, &["c"], false),
        ] {
            let limits = PubsubPageLimits {
                row_bytes: count(row_bytes),
                ..NO_LIMITS
            };
            let page = writer
                .pubsub_items_before(SERVICE, NODE, None, limits)
                .await?;
            assert_eq!((ids(&page).as_slice(), page.complete), (found, complete));
        }
        Ok(())
    })
}

fn item_ids_are_read_newest_first_whatever_the_size_of_the_items(
    storage: impl Storage,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for node in [NODE, "urn:example:node2"] {
            writer.create_pubsub_node(SERVICE, node, b"", QUOTA).await?;
        }
        for (id, payload) in [("a", "1"), ("b", &"2".repeat(500)), ("c", "3")] {
            writer
                .put_pubsub_item(SERVICE, NODE, item(id, payload), count(9), QUOTA)
                .await?;
        }
        put_items(&mut writer, SERVICE, "urn:example:node2", &["other"]).await?;
        let row = SERVICE.len() + NODE.len() + "a".len() + size_of::<u64>();
        const MAX: NonZeroUsize = NonZeroUsize::MAX;
        for (before, limit, max_bytes, found, complete) in [
            (None, MAX, MAX, &[(3, "c"), (2, "b"), (1, "a")][..], true),
            (None, count(2), MAX, &[(3, "c"), (2, "b")], false),
            (
                None,
                MAX,
                count(3 * row),
                &[(3, "c"), (2, "b"), (1, "a")],
                true,
            ),
            (None, MAX, count(3 * row - 1), &[(3, "c"), (2, "b")], false),
            (None, MAX, count(1), &[(3, "c")], false),
            (Some(3), MAX, MAX, &[(2, "b"), (1, "a")], true),
            (Some(1), MAX, MAX, &[], true),
        ] {
            let page = writer
                .pubsub_item_ids_before(SERVICE, NODE, before, limit, max_bytes)
                .await?;
            let ids: Vec<_> = page
                .items
                .iter()
                .map(|(sequence, id)| (*sequence, id.as_str()))
                .collect();
            assert_eq!((ids.as_slice(), page.complete), (found, complete));
        }
        Ok(())
    })
}

fn updating_a_node_replaces_its_record_and_removes_the_oldest_items<
    S: Storage + AsRef<Database>,
>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, NODE, b"old record", QUOTA)
            .await?;
        put_items(&mut writer, SERVICE, NODE, &["c", "b", "a", "d"]).await?;
        writer
            .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"value", QUOTA)
            .await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(
            writer
                .update_pubsub_node(SERVICE, NODE, b"new", count(4), QUOTA)
                .await?
                .is_empty()
        );
        assert_eq!(
            writer
                .update_pubsub_node(SERVICE, NODE, b"newest record", count(2), QUOTA)
                .await?,
            ["c", "b"]
        );
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        let node = reader
            .pubsub_node(SERVICE, NODE)
            .await?
            .ok_or("missing node")?;
        assert_eq!(
            (node.record.as_slice(), node.items),
            (&b"newest record"[..], 2)
        );
        assert_eq!(ids(&all_items(&reader, SERVICE, NODE).await?), ["d", "a"]);
        assert_eq!(all_subscriptions(&reader, SERVICE, NODE).await?.len(), 1);
        assert_counters_match_rows(&storage).await
    })
}

async fn seed_neighbours(writer: &mut impl PubsubWrites, service: &str) -> TestResult {
    for node in ["n", "n\0", "n1"] {
        writer
            .create_pubsub_node(service, node, node.as_bytes(), QUOTA)
            .await?;
        put_items(writer, service, node, &["", "a", "b"]).await?;
        for jid in ["", "b@x/desk"] {
            writer
                .put_pubsub_subscription(service, node, jid, b"value", QUOTA)
                .await?;
        }
    }
    Ok(())
}

fn purging_a_node_keeps_the_node_and_its_subscriptions<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, SERVICE).await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert_eq!(writer.purge_pubsub_node(SERVICE, "n").await?, 3);
        assert_eq!(writer.purge_pubsub_node(SERVICE, "n").await?, 0);
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        assert_eq!(all_nodes(&reader, SERVICE).await?, ["n", "n\0", "n1"]);
        assert!(all_items(&reader, SERVICE, "n").await?.items.is_empty());
        let node = reader
            .pubsub_node(SERVICE, "n")
            .await?
            .ok_or("missing node")?;
        assert_eq!((node.record.as_slice(), node.items), (&b"n"[..], 0));
        for node in ["n", "n\0", "n1"] {
            assert_eq!(all_subscriptions(&reader, SERVICE, node).await?.len(), 2);
        }
        for node in ["n\0", "n1"] {
            assert_eq!(all_items(&reader, SERVICE, node).await?.items.len(), 3);
        }
        assert_counters_match_rows(&storage).await
    })
}

fn deleting_a_node_removes_only_its_own_rows<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, SERVICE).await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(writer.delete_pubsub_node(SERVICE, "n").await?);
        assert!(!writer.delete_pubsub_node(SERVICE, "n").await?);
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        assert!(reader.pubsub_node(SERVICE, "n").await?.is_none());
        assert!(all_items(&reader, SERVICE, "n").await?.items.is_empty());
        assert!(all_subscriptions(&reader, SERVICE, "n").await?.is_empty());
        for node in ["n\0", "n1"] {
            assert!(reader.pubsub_node(SERVICE, node).await?.is_some());
            assert_eq!(all_items(&reader, SERVICE, node).await?.items.len(), 3);
            assert_eq!(all_subscriptions(&reader, SERVICE, node).await?.len(), 2);
        }
        assert_eq!(reader.pubsub_usage(SERVICE).await?.nodes, 2);
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        for node in ["n\0", "n1"] {
            assert!(writer.delete_pubsub_node(SERVICE, node).await?);
        }
        assert_eq!(writer.pubsub_usage(SERVICE).await?, PubsubUsage::default());
        writer.commit().await?;
        assert!(rows(&storage)?.is_empty());
        Ok(())
    })
}

fn subscriptions_are_limited_per_node_and_replaced_in_place<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    let quota = PubsubQuota {
        max_subscriptions: count(2),
        ..QUOTA
    };
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for node in [NODE, "urn:example:node2"] {
            writer.create_pubsub_node(SERVICE, node, b"", quota).await?;
        }
        for jid in ["c@x/desk", "b@x/desk"] {
            assert!(
                writer
                    .put_pubsub_subscription(SERVICE, NODE, jid, jid.as_bytes(), quota)
                    .await?
            );
        }
        writer.commit().await?;
        let before = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        let error = writer
            .put_pubsub_subscription(SERVICE, NODE, "d@x/desk", b"", quota)
            .await
            .expect_err("subscription above the limit stored");
        assert!(matches!(error, PubsubError::SubscriptionLimit));
        writer.commit().await?;
        assert_eq!(rows(&storage)?, before);

        let mut writer = storage.begin_write().await?;
        for value in [&b"longer than before"[..], b"\0\xff"] {
            assert!(
                !writer
                    .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", value, quota)
                    .await?
            );
            assert_eq!(
                writer
                    .pubsub_subscription(SERVICE, NODE, "b@x/desk")
                    .await?
                    .as_deref(),
                Some(value)
            );
        }
        assert!(
            writer
                .put_pubsub_subscription(SERVICE, "urn:example:node2", "d@x/desk", b"", quota)
                .await?
        );
        assert!(
            writer
                .remove_pubsub_subscription(SERVICE, NODE, "c@x/desk")
                .await?
        );
        assert!(
            !writer
                .remove_pubsub_subscription(SERVICE, NODE, "c@x/desk")
                .await?
        );
        assert!(
            writer
                .put_pubsub_subscription(SERVICE, NODE, "a@x/desk", b"a", quota)
                .await?
        );
        writer.commit().await?;
        assert_counters_match_rows(&storage).await?;

        let reader = storage.begin_read().await?;
        assert_eq!(
            all_subscriptions(&reader, SERVICE, NODE).await?,
            [
                ("a@x/desk".to_owned(), b"a".to_vec()),
                ("b@x/desk".to_owned(), b"\0\xff".to_vec())
            ]
        );
        for (after, limit, expected) in [
            (None, 1, &["a@x/desk"][..]),
            (Some("a@x/desk"), 9, &["b@x/desk"]),
            (Some("aa"), 9, &["b@x/desk"]),
            (Some("b@x/desk"), 9, &[]),
        ] {
            let page = reader
                .pubsub_subscriptions_after(SERVICE, NODE, after, count(limit))
                .await?;
            assert_eq!(
                page.iter().map(|(jid, _)| jid.as_str()).collect::<Vec<_>>(),
                expected
            );
        }
        assert!(
            reader
                .pubsub_subscription(SERVICE, NODE, "b@x")
                .await?
                .is_none()
        );
        Ok(())
    })
}

fn data_over_a_lowered_quota_stays_readable_and_removable<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    let lowered = PubsubQuota {
        max_nodes: NonZeroUsize::MIN,
        max_bytes: NonZeroUsize::MIN,
        max_subscriptions: NonZeroUsize::MIN,
    };
    block_on(async {
        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, SERVICE).await?;
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(matches!(
            writer.create_pubsub_node(SERVICE, "m", b"", lowered).await,
            Err(PubsubError::NodeLimit)
        ));
        assert!(matches!(
            writer
                .put_pubsub_item(SERVICE, "n", item("c", "<a/>"), count(9), lowered)
                .await,
            Err(PubsubError::ByteLimit)
        ));
        assert!(matches!(
            writer
                .put_pubsub_subscription(SERVICE, "n", "c@x/desk", b"", lowered)
                .await,
            Err(PubsubError::SubscriptionLimit)
        ));
        assert_eq!(
            writer
                .put_pubsub_item(SERVICE, "n1", item("c", "<a/>"), count(2), lowered)
                .await?,
            put(false, &["", "a"])
        );
        assert!(
            !writer
                .put_pubsub_subscription(SERVICE, "n", "", b"v", lowered)
                .await?
        );
        writer.commit().await?;

        let reader = storage.begin_read().await?;
        assert_eq!(all_nodes(&reader, SERVICE).await?.len(), 3);
        assert_eq!(
            ids(&all_items(&reader, SERVICE, "n").await?),
            ["b", "a", ""]
        );
        assert_eq!(all_subscriptions(&reader, SERVICE, "n").await?.len(), 2);
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        assert!(writer.remove_pubsub_item(SERVICE, "n", "a").await?);
        assert!(writer.remove_pubsub_subscription(SERVICE, "n", "").await?);
        assert_eq!(writer.purge_pubsub_node(SERVICE, "n\0").await?, 3);
        assert!(writer.delete_pubsub_node(SERVICE, "n1").await?);
        writer.commit().await?;
        assert_counters_match_rows(&storage).await?;

        let mut writer = storage.begin_write().await?;
        writer.clear_pubsub_service(SERVICE).await?;
        writer.commit().await?;
        assert!(rows(&storage)?.is_empty());
        Ok(())
    })
}

fn ids_and_records_over_their_constant_are_refused<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    let node = "n".repeat(MAX_PUBSUB_NODE_ID_BYTES);
    let id = "i".repeat(MAX_PUBSUB_ITEM_ID_BYTES);
    let record = vec![0xff; MAX_PUBSUB_NODE_RECORD_BYTES + 1];
    let largest = &record[1..];
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_pubsub_node(SERVICE, &node, largest, QUOTA)
            .await?;
        writer
            .update_pubsub_node(SERVICE, &node, largest, count(9), QUOTA)
            .await?;
        writer
            .put_pubsub_item(SERVICE, &node, item(&id, "<a/>"), count(9), QUOTA)
            .await?;
        writer.commit().await?;
        let before = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        let refused = [
            writer
                .create_pubsub_node(SERVICE, &format!("{node}n"), b"", QUOTA)
                .await
                .err(),
            writer
                .create_pubsub_node(SERVICE, NODE, &record, QUOTA)
                .await
                .err(),
            writer
                .update_pubsub_node(SERVICE, &node, &record, count(9), QUOTA)
                .await
                .err(),
            writer
                .put_pubsub_item(
                    SERVICE,
                    &node,
                    item(&format!("{id}i"), "<a/>"),
                    count(9),
                    QUOTA,
                )
                .await
                .err(),
        ];
        for error in refused {
            assert!(matches!(error, Some(PubsubError::TooLarge)), "{error:?}");
        }
        writer.commit().await?;
        assert_eq!(rows(&storage)?, before);
        assert_counters_match_rows(&storage).await
    })
}

fn clearing_a_service_spares_services_that_share_its_prefix<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    let others = ["a@", "a@x\0", "a@x.example", "b@x"];
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for service in others {
            seed_neighbours(&mut writer, service).await?;
        }
        writer.commit().await?;
        let without = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, SERVICE).await?;
        writer.commit().await?;
        assert_ne!(rows(&storage)?, without);

        let mut writer = storage.begin_write().await?;
        writer.clear_pubsub_service(SERVICE).await?;
        writer.clear_pubsub_service(SERVICE).await?;
        assert_eq!(writer.pubsub_usage(SERVICE).await?, PubsubUsage::default());
        writer.commit().await?;
        assert_eq!(rows(&storage)?, without);
        assert_counters_match_rows(&storage).await
    })
}

fn clearing_a_subscriber_ends_the_subscriptions_of_all_its_addresses<
    S: Storage + AsRef<Database>,
>(
    storage: S,
) -> TestResult {
    let others = [
        "b@x.example/desk",
        "b@x0",
        "b@x0/desk",
        "ab@x/desk",
        "b@xy",
        "b",
    ];
    block_on(async {
        let mut writer = storage.begin_write().await?;
        for service in ["a@x", "b@x"] {
            for node in ["n", "n1"] {
                writer.create_pubsub_node(service, node, b"", QUOTA).await?;
                put_items(&mut writer, service, node, &["a"]).await?;
                for jid in others {
                    writer
                        .put_pubsub_subscription(service, node, jid, b"value", QUOTA)
                        .await?;
                }
            }
        }
        writer.commit().await?;
        let without = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        for (service, node, jid) in [
            ("a@x", "n", "b@x"),
            ("a@x", "n", "b@x/desk"),
            ("a@x", "n", "b@x/"),
            ("a@x", "n1", "b@x/desk"),
            ("b@x", "n", "b@x/\u{10ffff}"),
        ] {
            writer
                .put_pubsub_subscription(service, node, jid, b"value", QUOTA)
                .await?;
        }
        writer.commit().await?;
        assert_ne!(rows(&storage)?, without);
        assert_counters_match_rows(&storage).await?;

        let mut dropped = storage.begin_write().await?;
        dropped.clear_pubsub_subscriber("b@x").await?;
        drop(dropped);
        assert_ne!(rows(&storage)?, without);

        let mut writer = storage.begin_write().await?;
        writer.clear_pubsub_subscriber("b@x").await?;
        writer.clear_pubsub_subscriber("b@x").await?;
        writer.clear_pubsub_subscriber("nobody@x").await?;
        writer.commit().await?;
        assert_eq!(rows(&storage)?, without);
        assert_counters_match_rows(&storage).await
    })
}

fn a_subscriber_with_many_subscriptions_is_cleared_completely<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        let quota = PubsubQuota {
            max_subscriptions: count(600),
            ..QUOTA
        };
        writer.create_pubsub_node(SERVICE, NODE, b"", quota).await?;
        for resource in 0..600 {
            writer
                .put_pubsub_subscription(SERVICE, NODE, &format!("b@x/{resource}"), b"", quota)
                .await?;
        }
        writer.clear_pubsub_subscriber("b@x").await?;
        writer.commit().await?;
        let reader = storage.begin_read().await?;
        assert!(all_subscriptions(&reader, SERVICE, NODE).await?.is_empty());
        assert_counters_match_rows(&storage).await
    })
}

async fn seed_address(writer: &mut impl WriteTransaction, address: &str) -> TestResult {
    seed_neighbours(writer, address).await?;
    for jid in [address.to_owned(), format!("{address}/desk")] {
        writer
            .put_pubsub_subscription("c@x", "n", &jid, b"value", QUOTA)
            .await?;
    }
    let owner = key(address)?;
    for source in SOURCES {
        writer.mark_bookmarks_imported(&owner, source).await?;
    }
    Ok(())
}

fn a_new_account_inherits_nothing_that_was_left_for_its_address<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_pubsub_node("c@x", "n", b"", QUOTA).await?;
        seed_address(&mut writer, "b@x").await?;
        writer.commit().await?;
        let without = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        seed_address(&mut writer, SERVICE).await?;
        writer.commit().await?;
        assert_ne!(rows(&storage)?, without);

        let mut dropped = storage.begin_write().await?;
        dropped.create_account(new_account(SERVICE, 1)?).await?;
        drop(dropped);
        assert_ne!(rows(&storage)?, without);

        let mut writer = storage.begin_write().await?;
        writer.create_account(new_account(SERVICE, 1)?).await?;
        writer.commit().await?;
        assert_eq!(rows(&storage)?, without);
        assert_counters_match_rows(&storage).await?;
        let reader = storage.begin_read().await?;
        for source in SOURCES {
            assert!(!reader.bookmarks_imported(&key(SERVICE)?, source).await?);
            assert!(reader.bookmarks_imported(&key("b@x")?, source).await?);
        }
        Ok(())
    })
}

fn a_refused_creation_of_an_account_clears_nothing<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_account(new_account(SERVICE, 1)?).await?;
        writer.create_pubsub_node("c@x", "n", b"", QUOTA).await?;
        for address in [SERVICE, "b@x"] {
            seed_address(&mut writer, address).await?;
        }
        writer.commit().await?;
        let before = rows(&storage)?;

        let unsupported = NewAccount {
            key: key("b@x")?,
            credentials: ScramCredentials::new(ScramVerifier::Sha256(ScramVerifierData::new(
                [1; 16],
                NonZeroU32::MIN.saturating_add(4095),
                [2; 32],
                [3; 32],
            ))),
        };
        let mut writer = storage.begin_write().await?;
        assert!(matches!(
            writer.create_account(new_account(SERVICE, 2)?).await,
            Err(AccountError::AlreadyExists)
        ));
        assert!(matches!(
            writer.create_account(unsupported).await,
            Err(AccountError::UnsupportedIterations)
        ));
        writer.commit().await?;
        assert_eq!(rows(&storage)?, before);
        let reader = storage.begin_read().await?;
        for address in [SERVICE, "b@x"] {
            for source in SOURCES {
                assert!(reader.bookmarks_imported(&key(address)?, source).await?);
            }
        }
        Ok(())
    })
}

fn changes_to_a_missing_node_are_refused_or_report_nothing<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        let refused = [
            writer
                .update_pubsub_node(SERVICE, NODE, b"", count(9), QUOTA)
                .await
                .err(),
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<a/>"), count(9), QUOTA)
                .await
                .err(),
            writer
                .put_pubsub_subscription(SERVICE, NODE, "b@x/desk", b"", QUOTA)
                .await
                .err(),
        ];
        for error in refused {
            assert!(matches!(error, Some(PubsubError::NodeMissing)), "{error:?}");
        }
        assert!(!writer.remove_pubsub_item(SERVICE, NODE, "a").await?);
        assert!(
            !writer
                .remove_pubsub_subscription(SERVICE, NODE, "b@x/desk")
                .await?
        );
        assert_eq!(writer.purge_pubsub_node(SERVICE, NODE).await?, 0);
        assert!(!writer.delete_pubsub_node(SERVICE, NODE).await?);
        writer.clear_pubsub_service(SERVICE).await?;
        writer.commit().await?;
        assert!(rows(&storage)?.is_empty());
        Ok(())
    })
}

fn a_dropped_write_leaves_every_row_unchanged<S: Storage + AsRef<Database>>(
    storage: S,
) -> TestResult {
    block_on(async {
        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, SERVICE).await?;
        writer.commit().await?;
        let before = rows(&storage)?;

        let mut writer = storage.begin_write().await?;
        put_items(&mut writer, SERVICE, "n", &["c", "a"]).await?;
        writer.delete_pubsub_node(SERVICE, "n1").await?;
        writer.create_pubsub_node(SERVICE, NODE, b"", QUOTA).await?;
        drop(writer);
        assert_eq!(rows(&storage)?, before);
        assert_counters_match_rows(&storage).await
    })
}

#[test]
fn opening_a_database_without_pubsub_tables_adds_them_and_keeps_accounts() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let owner = key("alice@example.com")?;
    let account = new_account(owner.as_str(), 10)?;
    let storage = RedbStorage::open(&path)?;
    block_on(write(&storage, async |tx| tx.create_account(account).await))?;
    let transaction = storage.as_ref().begin_write()?;
    assert!(transaction.delete_table(NODES)?);
    assert!(transaction.delete_table(ITEMS)?);
    assert!(transaction.delete_table(ITEM_ORDER)?);
    assert!(transaction.delete_table(SUBSCRIPTIONS)?);
    assert!(transaction.delete_table(SERVICES)?);
    transaction.commit()?;
    drop(storage);

    let storage = RedbStorage::open(&path)?;
    assert!(rows(&storage)?.is_empty());
    block_on(async {
        assert!(storage.begin_read().await?.account(&owner).await?.is_some());
        let mut writer = storage.begin_write().await?;
        seed_neighbours(&mut writer, owner.as_str()).await?;
        writer.commit().await?;
        TestResult::Ok(())
    })?;
    let before = rows(&storage)?;
    drop(storage);

    let storage = RedbStorage::open(&path)?;
    assert_eq!(rows(&storage)?, before);
    Ok(())
}

#[test]
fn invalid_rows_are_reported_as_corrupt_and_can_be_cleared() -> TestResult {
    let storage = RedbStorage::new(database()?)?;
    let transaction = storage.as_ref().begin_write()?;
    transaction
        .open_table(NODES)?
        .insert((SERVICE, NODE), &b"short"[..])?;
    let mut items = transaction.open_table(ITEMS)?;
    let mut invalid_text = [0; 20].to_vec();
    invalid_text.push(0xff);
    let mut long_publisher = [0; 20].to_vec();
    long_publisher[19] = 1;
    for (id, row) in [
        ("short", &b"short"[..]),
        ("text", &invalid_text),
        ("publisher", &long_publisher),
    ] {
        items.insert((SERVICE, NODE, id), row)?;
    }
    drop(items);
    transaction
        .open_table(ITEM_ORDER)?
        .insert((SERVICE, NODE, 1), "missing")?;
    transaction.commit()?;

    block_on(async {
        let reader = storage.begin_read().await?;
        assert_storage_error(
            reader.pubsub_node(SERVICE, NODE).await,
            StorageErrorKind::CorruptData,
        );
        for id in ["short", "text", "publisher"] {
            assert_storage_error(
                reader.pubsub_item(SERVICE, NODE, id).await,
                StorageErrorKind::CorruptData,
            );
        }
        assert_storage_error(
            reader.pubsub_last_item(SERVICE, NODE).await,
            StorageErrorKind::CorruptData,
        );

        let mut writer = storage.begin_write().await?;
        assert_storage_error(
            writer
                .put_pubsub_item(SERVICE, NODE, item("a", "<a/>"), count(9), QUOTA)
                .await,
            StorageErrorKind::CorruptData,
        );
        drop(writer);
        let mut writer = storage.begin_write().await?;
        writer.clear_pubsub_service(SERVICE).await?;
        writer.commit().await?;
        TestResult::Ok(())
    })?;
    assert!(rows(&storage)?.is_empty());
    Ok(())
}

#[test]
fn debug_output_omits_node_records_and_payloads() {
    let node = StoredPubsubNode {
        node: "n".to_owned(),
        record: b"private record".to_vec(),
        items: 1,
        number: 1,
        bytes: 2,
    };
    assert_eq!(
        format!("{node:?}"),
        r#"StoredPubsubNode { node: "n", items: 1, bytes: 2, .. }"#
    );
    assert_eq!(
        format!("{:?}", stored(1, "a", "<private/>")),
        r#"StoredPubsubItem { sequence: 1, id: "a", publisher: "a@x/desk", published_at: 1700000000, .. }"#
    );
}
