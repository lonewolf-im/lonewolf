// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU64, NonZeroUsize};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::{Pin, pin};
use std::sync::mpsc;
use std::task::Poll;
use std::thread;
use std::time::{Duration, Instant};

use ::redb::backends::InMemoryBackend;
use ::redb::{
    Database, Key, ReadTransaction, ReadableDatabase, ReadableTable, ReadableTableMetadata,
    TableDefinition, TableHandle, Value,
};
use futures_executor::block_on;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use uuid::{Uuid, Variant};

use super::redb::{DELETED_FLOOR, ENTRIES, PEERS, USAGE};
use super::{
    ARCHIVE_ENTRY_OVERHEAD_BYTES, ArchiveAppend, ArchiveError, ArchiveGuard, ArchiveId,
    ArchiveIdError, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads, ArchiveTrim,
    ArchiveUsage, ArchiveWrites, MAX_ARCHIVE_META_BYTES, MAX_ARCHIVE_NAME_BYTES,
    MAX_ARCHIVE_PEER_BYTES, NewArchiveEntry, StoredArchiveEntry, TrimLimits,
};
use crate::account::{AccountError, AccountWrites};
use crate::metrics::{StoreMetrics, StoreOperation};
use crate::muc::MucRoomWrites;
use crate::redb::tests::{failing_storage, observed_storage};
use crate::tests::{TIMEOUT, TestResult, key, new_account, poll, write};
use crate::{RedbBackend, RedbStorage, Storage, StorageErrorKind, WriteTransaction};

const ARCHIVE: &str = "a@x";
const NEIGHBOUR: &str = "a@x.example";
const PEER: &str = "bob@y";
const SERVICE: &str = "rooms.x";
const ROOM: &str = "hall";
const ROOM_ARCHIVE: &str = "hall@rooms.x";

/// The sub-millisecond part, 456 µs, is 1,867 of 4,096.
const RECEIVED_AT: u64 = 1_700_000_000_123_456;
const RECEIVED_MS: u64 = RECEIVED_AT / 1_000;
const RECEIVED_POSITION: u64 = (RECEIVED_MS << 12) | 1_867;

const EVERYTHING: ArchiveRange<'static> = ArchiveRange {
    from: 0,
    through: u64::MAX,
    peer: None,
};

const fn count(value: usize) -> NonZeroUsize {
    NonZeroUsize::new(value).unwrap()
}

const fn bytes(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

trait Backend: Storage + AsRef<Database> {
    fn store_metrics(&self) -> &StoreMetrics;

    fn commits(&self) -> TestResult<u64> {
        observations(self.store_metrics().commit_duration())
    }

    fn write_waits(&self) -> TestResult<u64> {
        observations(self.store_metrics().write_wait_duration())
    }
}

fn observations(histogram: &Histogram) -> TestResult<u64> {
    let mut registry = Registry::default();
    registry.register("duration", "Duration.", histogram.clone());
    let mut output = String::new();
    encode(&mut output, &registry)?;
    let count = output
        .lines()
        .find_map(|line| line.strip_prefix("duration_count "))
        .ok_or("missing count")?;
    Ok(count.parse()?)
}

impl Backend for RedbBackend {
    fn store_metrics(&self) -> &StoreMetrics {
        self.metrics()
    }
}

impl Backend for RedbStorage {
    fn store_metrics(&self) -> &StoreMetrics {
        self.metrics()
    }
}

fn database() -> TestResult<Database> {
    Ok(Database::builder()
        .set_cache_size(1024 * 1024)
        .create_with_backend(InMemoryBackend::new())?)
}

async fn seed(storage: &impl Storage) -> TestResult {
    write(storage, async |writer| {
        for account in [ARCHIVE, NEIGHBOUR] {
            writer.create_account(new_account(account, 1)?).await?;
        }
        writer.put_muc_room(SERVICE, ROOM, b"record").await?;
        TestResult::Ok(())
    })
    .await
}

fn entry(archive: &str, payload: &str) -> TestResult<NewArchiveEntry> {
    Ok(NewArchiveEntry {
        archive: archive.into(),
        guard: ArchiveGuard::Account(key(archive)?),
        received_at: RECEIVED_AT,
        peer: PEER.into(),
        meta: Box::from(&b"meta"[..]),
        payload: payload.as_bytes().into(),
        max_bytes: NonZeroU64::MAX,
    })
}

fn room_entry(room: &str) -> TestResult<NewArchiveEntry> {
    Ok(NewArchiveEntry {
        archive: format!("{room}@{SERVICE}").into(),
        guard: ArchiveGuard::MucRoom {
            service: SERVICE.into(),
            room: room.into(),
        },
        ..entry(ARCHIVE, "groupchat")?
    })
}

fn size(entry: &NewArchiveEntry) -> u64 {
    ARCHIVE_ENTRY_OVERHEAD_BYTES
        + (2 * entry.peer.len() + entry.meta.len() + entry.payload.len()) as u64
}

async fn append(storage: &impl Storage, entry: NewArchiveEntry) -> TestResult<ArchiveAppend> {
    write(storage, async |writer| {
        writer.append_archive_entry(&entry).await
    })
    .await
}

async fn trim(
    storage: &impl Storage,
    archive: &str,
    before: u64,
    max_entries: usize,
) -> TestResult<u32> {
    let limits = TrimLimits {
        entries: count(max_entries),
        ..unlimited()
    };
    Ok(trim_within(storage, archive, before, limits).await?.removed)
}

fn unlimited() -> TrimLimits {
    TrimLimits {
        entries: NonZeroUsize::MAX,
        bytes: NonZeroU64::MAX,
        deadline: Instant::now() + Duration::from_secs(3_600),
    }
}

async fn trim_within(
    storage: &impl Storage,
    archive: &str,
    before: u64,
    limits: TrimLimits,
) -> TestResult<ArchiveTrim> {
    write(storage, async |writer| {
        writer.trim_archive(archive, before, limits).await
    })
    .await
}

async fn clear(storage: &impl Storage, archive: &str) -> TestResult<u64> {
    write(storage, async |writer| writer.clear_archive(archive).await).await
}

fn stored_id(outcome: ArchiveAppend) -> TestResult<ArchiveId> {
    match outcome {
        ArchiveAppend::Stored { id, .. } => Ok(id),
        outcome => Err(format!("entry not stored: {outcome:?}").into()),
    }
}

async fn append_all(
    storage: &impl Storage,
    archive: &str,
    payloads: &[&str],
) -> TestResult<Vec<ArchiveId>> {
    let mut ids = Vec::new();
    for payload in payloads {
        ids.push(stored_id(append(storage, entry(archive, payload)?).await?)?);
    }
    Ok(ids)
}

async fn page(
    reader: &impl ArchiveReads,
    archive: &str,
    range: ArchiveRange<'_>,
    order: ArchiveOrder,
) -> TestResult<ArchivePage> {
    limited_page(reader, archive, range, order, (usize::MAX, usize::MAX)).await
}

async fn limited_page(
    reader: &impl ArchiveReads,
    archive: &str,
    range: ArchiveRange<'_>,
    order: ArchiveOrder,
    (limit, max_bytes): (usize, usize),
) -> TestResult<ArchivePage> {
    let (limit, max_bytes) = (count(limit), count(max_bytes));
    Ok(reader
        .archive_page(archive, range, order, limit, max_bytes, ArchivePage::new())
        .await?)
}

fn payloads(page: &ArchivePage) -> TestResult<Vec<&str>> {
    page.iter()
        .map(|(header, record)| Ok(str::from_utf8(&record[header.meta_len.into()..])?))
        .collect()
}

async fn all_payloads(storage: &impl Storage, archive: &str) -> TestResult<Vec<String>> {
    let reader = storage.begin_read().await?;
    let page = page(&reader, archive, EVERYTHING, ArchiveOrder::OldestFirst).await?;
    Ok(payloads(&page)?.into_iter().map(str::to_owned).collect())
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
    dump(&reader, ENTRIES, &mut rows)?;
    dump(&reader, PEERS, &mut rows)?;
    dump(&reader, USAGE, &mut rows)?;
    dump(&reader, DELETED_FLOOR, &mut rows)?;
    Ok(rows)
}

async fn assert_usage_matches_rows(storage: &impl Backend) -> TestResult {
    let reader = storage.begin_read().await?;
    let mut entries = 0;
    let mut expected_peers = BTreeSet::new();
    for (archive, usage) in reader.archives_after(None, NonZeroUsize::MAX).await? {
        let page = page(&reader, &archive, EVERYTHING, ArchiveOrder::OldestFirst).await?;
        let mut bytes = 0;
        for (header, _) in page.iter() {
            let stored = reader
                .archive_entry(&archive, header.id)
                .await?
                .ok_or("missing entry")?;
            let content = 2 * stored.peer.len() + stored.meta.len() + stored.payload.len();
            bytes += ARCHIVE_ENTRY_OVERHEAD_BYTES + content as u64;
            assert!(header.id.position() <= usage.last_position);
            let peer = (archive.clone(), stored.peer, header.id.position());
            expected_peers.insert(peer);
        }
        assert_eq!((usage.entries, usage.bytes), (page.len() as u64, bytes));
        entries += usage.entries;
    }
    let raw = storage.as_ref().begin_read()?;
    assert_eq!(raw.open_table(ENTRIES)?.len()?, entries);
    let mut peers = BTreeSet::new();
    for row in raw.open_table(PEERS)?.iter()? {
        let (row, ()) = row.map(|(key, value)| (key, value.value()))?;
        let (archive, peer, position) = row.value();
        peers.insert((archive.into(), peer.into(), position));
    }
    assert_eq!(peers, expected_peers);
    Ok(())
}

macro_rules! on_each_backend {
    ($($name:ident),* $(,)?) => {
        mod backend {
            $(#[test]
            fn $name() -> super::TestResult {
                let storage = super::RedbBackend::new(super::database()?)?;
                super::block_on(async {
                    super::seed(&storage).await?;
                    super::$name(storage).await
                })
            })*
        }

        mod cached {
            $(#[test]
            fn $name() -> super::TestResult {
                let storage = super::RedbStorage::new(super::database()?)?;
                super::block_on(async {
                    super::seed(&storage).await?;
                    super::$name(storage).await
                })
            })*
        }
    };
}

on_each_backend!(
    positions_increase_when_receive_times_repeat_or_go_back,
    the_last_position_cannot_be_passed,
    archives_with_a_shared_prefix_are_independent,
    removals_spare_an_archive_with_a_shared_prefix,
    an_entry_is_found_only_by_its_whole_id,
    an_entry_is_stored_only_while_its_account_exists,
    an_entry_is_stored_only_while_its_room_exists,
    a_full_archive_drops_its_oldest_entries,
    an_entry_over_the_limit_is_refused_and_changes_nothing,
    a_lowered_limit_drops_entries_until_the_new_one_fits,
    an_archive_far_over_a_lowered_limit_shrinks_with_every_append,
    pages_follow_the_order_and_the_bounds_of_the_range,
    pages_stop_at_the_entry_limit_and_at_the_payload_bytes,
    pages_of_a_peer_hold_only_its_entries,
    bounds_are_the_first_and_the_last_entry_from_a_position,
    trimming_removes_only_the_oldest_entries_below_the_position,
    trimming_stops_at_each_of_its_limits,
    positions_continue_after_every_entry_is_trimmed,
    clearing_an_archive_leaves_none_of_its_rows,
    positions_continue_above_a_cleared_archive,
    a_new_account_inherits_no_archive_that_was_left_for_its_address,
    a_refused_creation_of_an_account_clears_no_archive,
    archives_are_paged_in_name_order,
    the_guard_of_an_archive_follows_its_record,
    the_usage_keeps_the_guard_of_the_newest_entry,
    a_write_transaction_reads_its_own_entries,
    append_archive_stores_all_its_entries_in_one_commit,
    append_archive_stores_the_other_entries_when_one_is_refused,
    append_archive_stores_nothing_when_one_entry_fails,
    append_archive_does_not_commit_when_no_entry_is_stored,
    overlapping_appends_share_one_commit,
    one_commit_stores_at_most_256_appends,
    one_commit_stores_about_a_mebibyte,
    an_append_with_an_invalid_name_fails_alone,
    an_append_to_a_damaged_archive_fails_alone,
    the_guard_and_the_limit_hold_for_each_append_of_a_batch,
    an_append_sees_an_account_deleted_while_it_waited,
    one_commit_shrinks_archives_far_over_their_limit_by_about_a_mebibyte,
    a_dropped_append_that_waits_stores_nothing,
    a_dropped_leader_hands_the_batch_to_the_next_append,
    an_append_dropped_after_its_commit_stays_stored,
    a_batch_that_removes_much_is_split,
    one_append_can_remove_more_than_a_batch,
    a_damaged_archive_fails_only_its_own_append_of_a_split_batch,
    invalid_names_are_refused_by_every_operation,
    invalid_peers_are_refused,
    the_longest_names_are_stored,
);

async fn positions_increase_when_receive_times_repeat_or_go_back(
    storage: impl Backend,
) -> TestResult {
    let mut positions = Vec::new();
    for received_at in [
        RECEIVED_AT,
        RECEIVED_AT,
        RECEIVED_AT - 5_000_000,
        0,
        RECEIVED_AT + 1_000,
    ] {
        let new = NewArchiveEntry {
            received_at,
            ..entry(ARCHIVE, "message")?
        };
        positions.push(stored_id(append(&storage, new).await?)?.position());
    }
    assert_eq!(
        positions,
        [
            RECEIVED_POSITION,
            RECEIVED_POSITION + 1,
            RECEIVED_POSITION + 2,
            RECEIVED_POSITION + 3,
            RECEIVED_POSITION + 4_096,
        ]
    );
    let usage = storage.begin_read().await?.archive_usage(ARCHIVE).await?;
    assert_eq!(
        usage.ok_or("missing usage")?.last_position,
        RECEIVED_POSITION + 4_096
    );
    Ok(())
}

async fn the_last_position_cannot_be_passed(storage: impl Backend) -> TestResult {
    let latest = || {
        TestResult::Ok(NewArchiveEntry {
            received_at: u64::MAX,
            ..entry(ARCHIVE, "message")?
        })
    };
    let first = stored_id(append(&storage, latest()?).await?)?;
    assert_eq!(first.unix_ms(), (1 << 48) - 1);
    let transaction = storage.as_ref().begin_write()?;
    transaction.open_table(USAGE)?.insert(
        ARCHIVE,
        ((None, ARCHIVE), 1, size(&latest()?), (1 << 60) - 1),
    )?;
    transaction.commit()?;
    let before = rows(&storage)?;

    let mut writer = storage.begin_write().await?;
    let result = writer.append_archive_entry(&latest()?).await;
    assert!(matches!(result, Err(ArchiveError::Storage(_))));
    drop(writer);
    assert_eq!(rows(&storage)?, before);
    Ok(())
}

async fn archives_with_a_shared_prefix_are_independent(storage: impl Backend) -> TestResult {
    let own = append_all(&storage, ARCHIVE, &["own 1", "own 2"]).await?;
    let other = append_all(&storage, NEIGHBOUR, &["other 1", "other 2"]).await?;
    for (own, other) in own.iter().zip(&other) {
        assert_eq!(own.position(), other.position());
    }

    let reader = storage.begin_read().await?;
    for order in [ArchiveOrder::OldestFirst, ArchiveOrder::NewestFirst] {
        for peer in [None, Some(PEER)] {
            let range = ArchiveRange { peer, ..EVERYTHING };
            let page = page(&reader, ARCHIVE, range, order).await?;
            assert_eq!(page.len(), 2);
            assert!(payloads(&page)?.iter().all(|text| text.starts_with("own")));
        }
    }
    assert_eq!(
        reader.archive_bounds(ARCHIVE, 0).await?,
        Some((own[0], own[1]))
    );
    assert!(reader.archive_entry(NEIGHBOUR, own[0]).await?.is_none());
    assert!(reader.archive_bounds("a@", 0).await?.is_none());
    Ok(())
}

async fn removals_spare_an_archive_with_a_shared_prefix(storage: impl Backend) -> TestResult {
    append_all(&storage, ARCHIVE, &["own 1", "own 2"]).await?;
    append_all(&storage, NEIGHBOUR, &["other 1", "other 2"]).await?;
    let trimmed = trim(&storage, ARCHIVE, u64::MAX, 1).await?;
    assert_eq!(trimmed, 1);
    let cleared = clear(&storage, ARCHIVE).await?;
    assert_eq!(cleared, 1);
    assert_eq!(
        all_payloads(&storage, NEIGHBOUR).await?,
        ["other 1", "other 2"]
    );
    assert_usage_matches_rows(&storage).await
}

async fn an_entry_is_found_only_by_its_whole_id(storage: impl Backend) -> TestResult {
    let id = append_all(&storage, ARCHIVE, &["payload", "later"]).await?[0];
    let reader = storage.begin_read().await?;
    assert_eq!(
        reader.archive_entry(ARCHIVE, id).await?,
        Some(StoredArchiveEntry {
            id,
            peer: PEER.into(),
            meta: Box::from(&b"meta"[..]),
            payload: Box::from(&b"payload"[..]),
        })
    );
    for other in [
        ArchiveId::new(id.position(), id.nonce() ^ 1),
        ArchiveId::new(id.position(), id.nonce() ^ (1 << 61)),
        ArchiveId::new(id.position() - 1, id.nonce()),
        ArchiveId::new(id.position() + 1, id.nonce()),
    ] {
        assert!(reader.archive_entry(ARCHIVE, other).await?.is_none());
    }
    Ok(())
}

async fn an_entry_is_stored_only_while_its_account_exists(storage: impl Backend) -> TestResult {
    let archive = "new@x";
    let before = rows(&storage)?;
    let refused = append(&storage, entry(archive, "early")?).await?;
    assert_eq!(refused, ArchiveAppend::GuardMissing);
    let oversized = NewArchiveEntry {
        max_bytes: NonZeroU64::MIN,
        ..entry(archive, "early")?
    };
    assert_eq!(
        append(&storage, oversized).await?,
        ArchiveAppend::GuardMissing
    );
    assert_eq!(rows(&storage)?, before);

    let account = new_account(archive, 1)?;
    write(&storage, async |writer| {
        writer.create_account(account).await
    })
    .await?;
    append_all(&storage, archive, &["stored"]).await?;
    let before = rows(&storage)?;

    let account = key(archive)?;
    write(&storage, async |writer| {
        writer.delete_account(&account).await
    })
    .await?;
    let refused = append(&storage, entry(archive, "late")?).await?;
    assert_eq!(refused, ArchiveAppend::GuardMissing);
    assert_eq!(rows(&storage)?, before);
    Ok(())
}

async fn an_entry_is_stored_only_while_its_room_exists(storage: impl Backend) -> TestResult {
    let before = rows(&storage)?;
    for room in ["hal", "hall2", "a"] {
        let refused = append(&storage, room_entry(room)?).await?;
        assert_eq!(refused, ArchiveAppend::GuardMissing, "{room}");
    }
    let elsewhere = NewArchiveEntry {
        guard: ArchiveGuard::MucRoom {
            service: "rooms".into(),
            room: ROOM.into(),
        },
        ..room_entry(ROOM)?
    };
    let refused = append(&storage, elsewhere).await?;
    assert_eq!(refused, ArchiveAppend::GuardMissing);
    assert_eq!(rows(&storage)?, before);

    stored_id(append(&storage, room_entry(ROOM)?).await?)?;
    assert_eq!(all_payloads(&storage, ROOM_ARCHIVE).await?, ["groupchat"]);

    write(&storage, async |writer| {
        writer.delete_muc_room(SERVICE, ROOM).await
    })
    .await?;
    let refused = append(&storage, room_entry(ROOM)?).await?;
    assert_eq!(refused, ArchiveAppend::GuardMissing);
    Ok(())
}

async fn a_full_archive_drops_its_oldest_entries(storage: impl Backend) -> TestResult {
    let one = size(&entry(ARCHIVE, "1")?);
    let limited = |payload: &str| {
        TestResult::Ok(NewArchiveEntry {
            max_bytes: bytes(3 * one),
            ..entry(ARCHIVE, payload)?
        })
    };
    for (payload, expected) in [("1", 0), ("2", 0), ("3", 0), ("4", 1)] {
        match append(&storage, limited(payload)?).await? {
            ArchiveAppend::Stored { evicted, .. } => assert_eq!(evicted, expected, "{payload}"),
            outcome => return Err(format!("{payload}: {outcome:?}").into()),
        }
        assert_usage_matches_rows(&storage).await?;
    }
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["2", "3", "4"]);

    let outcome = append(&storage, limited("55")?).await?;
    assert!(matches!(outcome, ArchiveAppend::Stored { evicted: 2, .. }));
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["4", "55"]);
    assert_usage_matches_rows(&storage).await
}

async fn an_entry_over_the_limit_is_refused_and_changes_nothing(
    storage: impl Backend,
) -> TestResult {
    append_all(&storage, ARCHIVE, &["1", "2"]).await?;
    let before = rows(&storage)?;
    let large = || entry(ARCHIVE, "a payload of some length");
    let over = NewArchiveEntry {
        max_bytes: bytes(size(&large()?) - 1),
        ..large()?
    };
    assert_eq!(append(&storage, over).await?, ArchiveAppend::TooLarge);
    for bytes in [MAX_ARCHIVE_META_BYTES + 1, usize::from(u16::MAX) + 1] {
        let over = NewArchiveEntry {
            meta: vec![b'm'; bytes].into(),
            ..entry(ARCHIVE, "3")?
        };
        assert_eq!(append(&storage, over).await?, ArchiveAppend::TooLarge);
    }
    assert_eq!(rows(&storage)?, before);

    let longest_meta = NewArchiveEntry {
        meta: vec![b'm'; MAX_ARCHIVE_META_BYTES].into(),
        ..entry(ARCHIVE, "3")?
    };
    stored_id(append(&storage, longest_meta).await?)?;
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["1", "2", "3"]);
    let exact = NewArchiveEntry {
        max_bytes: bytes(size(&large()?)),
        ..large()?
    };
    let outcome = append(&storage, exact).await?;
    assert!(matches!(outcome, ArchiveAppend::Stored { evicted: 3, .. }));
    assert_usage_matches_rows(&storage).await
}

async fn a_lowered_limit_drops_entries_until_the_new_one_fits(storage: impl Backend) -> TestResult {
    append_all(&storage, ARCHIVE, &["1", "2", "3", "4", "5"]).await?;
    let new = NewArchiveEntry {
        max_bytes: bytes(2 * size(&entry(ARCHIVE, "6")?) + 1),
        ..entry(ARCHIVE, "6")?
    };
    let outcome = append(&storage, new).await?;
    assert!(matches!(outcome, ArchiveAppend::Stored { evicted: 4, .. }));
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["5", "6"]);
    assert_usage_matches_rows(&storage).await
}

async fn an_archive_far_over_a_lowered_limit_shrinks_with_every_append(
    storage: impl Backend,
) -> TestResult {
    let quarter = "x".repeat(262_144);
    append_all(&storage, ARCHIVE, &[&*quarter; 12]).await?;
    let one = size(&entry(ARCHIVE, &quarter)?);
    for (payload, expected) in [("1", 4), (&*quarter, 5), ("2", 3), ("3", 1)] {
        let new = NewArchiveEntry {
            max_bytes: bytes(one + 2 * size(&entry(ARCHIVE, "1")?)),
            ..entry(ARCHIVE, payload)?
        };
        let outcome = append(&storage, new).await?;
        let ArchiveAppend::Stored { evicted, .. } = outcome else {
            return Err(format!("{outcome:?}").into());
        };
        assert_eq!(evicted, expected);
        assert_usage_matches_rows(&storage).await?;
    }
    assert_eq!(
        all_payloads(&storage, ARCHIVE).await?,
        [&*quarter, "2", "3"]
    );
    Ok(())
}

async fn pages_follow_the_order_and_the_bounds_of_the_range(storage: impl Backend) -> TestResult {
    let ids = append_all(&storage, ARCHIVE, &["1", "2", "3", "4"]).await?;
    let [first, second, third, _] = ids[..] else {
        return Err("wrong number of ids".into());
    };
    let reader = storage.begin_read().await?;
    for (from, through, expected) in [
        (0, u64::MAX, &["1", "2", "3", "4"][..]),
        (second.position(), third.position(), &["2", "3"]),
        (second.position(), second.position(), &["2"]),
        (third.position() + 1, u64::MAX, &["4"]),
        (0, first.position() - 1, &[]),
        (third.position(), second.position(), &[]),
    ] {
        let range = ArchiveRange {
            from,
            through,
            peer: None,
        };
        let oldest_first = page(&reader, ARCHIVE, range, ArchiveOrder::OldestFirst).await?;
        assert_eq!(payloads(&oldest_first)?, expected);
        assert!(oldest_first.is_complete());
        let newest_first = page(&reader, ARCHIVE, range, ArchiveOrder::NewestFirst).await?;
        let mut reversed = payloads(&newest_first)?;
        reversed.reverse();
        assert_eq!(reversed, expected);
        assert!(newest_first.is_complete());
    }

    let all = page(&reader, ARCHIVE, EVERYTHING, ArchiveOrder::OldestFirst).await?;
    for ((header, record), id) in all.iter().zip(&ids) {
        assert_eq!(header.id, *id);
        assert_eq!(&record[..header.meta_len.into()], b"meta");
    }
    let refilled = reader
        .archive_page(
            "missing@x",
            EVERYTHING,
            ArchiveOrder::OldestFirst,
            NonZeroUsize::MAX,
            NonZeroUsize::MAX,
            all,
        )
        .await?;
    assert!(refilled.is_empty());
    assert!(refilled.is_complete());
    Ok(())
}

async fn pages_stop_at_the_entry_limit_and_at_the_payload_bytes(
    storage: impl Backend,
) -> TestResult {
    append_all(&storage, ARCHIVE, &["12", "3456789", "01", "23"]).await?;
    let reader = storage.begin_read().await?;
    let (oldest, newest) = (ArchiveOrder::OldestFirst, ArchiveOrder::NewestFirst);
    for peer in [None, Some(PEER)] {
        for (order, limits, expected, complete) in [
            (oldest, (1, usize::MAX), &["12"][..], false),
            (oldest, (3, usize::MAX), &["12", "3456789", "01"][..], false),
            (
                oldest,
                (4, usize::MAX),
                &["12", "3456789", "01", "23"],
                true,
            ),
            (newest, (2, usize::MAX), &["23", "01"], false),
            (oldest, (usize::MAX, 8), &["12"], false),
            (oldest, (usize::MAX, 9), &["12", "3456789"], false),
            (oldest, (usize::MAX, 10), &["12", "3456789"], false),
            (
                oldest,
                (usize::MAX, 13),
                &["12", "3456789", "01", "23"],
                true,
            ),
            (newest, (usize::MAX, 4), &["23", "01"], false),
            (newest, (usize::MAX, 1), &["23"], false),
        ] {
            let range = ArchiveRange { peer, ..EVERYTHING };
            let page = limited_page(&reader, ARCHIVE, range, order, limits).await?;
            assert_eq!(payloads(&page)?, expected, "{order:?} {limits:?}");
            assert_eq!(page.is_complete(), complete, "{order:?} {limits:?}");
        }
    }

    let large = page(&reader, ARCHIVE, EVERYTHING, oldest).await?;
    let (second, _) = large.iter().nth(1).ok_or("missing entry")?;
    let range = ArchiveRange {
        from: second.id.position(),
        ..EVERYTHING
    };
    let alone = limited_page(&reader, ARCHIVE, range, oldest, (usize::MAX, 6)).await?;
    assert_eq!(payloads(&alone)?, ["3456789"]);
    assert!(!alone.is_complete());
    Ok(())
}

async fn pages_of_a_peer_hold_only_its_entries(storage: impl Backend) -> TestResult {
    let mut ids = Vec::new();
    for (peer, payload) in [
        ("bob@y", "1"),
        ("bob@y.example", "2"),
        ("bob@y", "3"),
        ("bo", "4"),
        ("bob@y", "5"),
    ] {
        let new = NewArchiveEntry {
            peer: peer.into(),
            ..entry(ARCHIVE, payload)?
        };
        ids.push(stored_id(append(&storage, new).await?)?);
    }
    append_all(&storage, NEIGHBOUR, &["elsewhere"]).await?;

    let reader = storage.begin_read().await?;
    let (oldest, newest) = (ArchiveOrder::OldestFirst, ArchiveOrder::NewestFirst);
    for (peer, from, through, order, expected) in [
        ("bob@y", 0, u64::MAX, oldest, &["1", "3", "5"][..]),
        ("bob@y", 0, u64::MAX, newest, &["5", "3", "1"]),
        ("bob@y.example", 0, u64::MAX, oldest, &["2"]),
        ("bob@", 0, u64::MAX, oldest, &[]),
        (
            "bob@y",
            ids[1].position(),
            ids[4].position(),
            oldest,
            &["3", "5"],
        ),
        (
            "bob@y",
            ids[0].position(),
            ids[2].position(),
            newest,
            &["3", "1"],
        ),
    ] {
        let range = ArchiveRange {
            from,
            through,
            peer: Some(peer),
        };
        let page = page(&reader, ARCHIVE, range, order).await?;
        assert_eq!(payloads(&page)?, expected, "{peer}");
        assert!(page.is_complete());
    }
    Ok(())
}

async fn bounds_are_the_first_and_the_last_entry_from_a_position(
    storage: impl Backend,
) -> TestResult {
    let reader = storage.begin_read().await?;
    assert_eq!(reader.archive_bounds(ARCHIVE, 0).await?, None);
    let ids = append_all(&storage, ARCHIVE, &["1", "2", "3"]).await?;
    let reader = storage.begin_read().await?;
    for (from, expected) in [
        (0, Some((ids[0], ids[2]))),
        (ids[0].position(), Some((ids[0], ids[2]))),
        (ids[0].position() + 1, Some((ids[1], ids[2]))),
        (ids[2].position(), Some((ids[2], ids[2]))),
        (ids[2].position() + 1, None),
    ] {
        assert_eq!(reader.archive_bounds(ARCHIVE, from).await?, expected);
    }
    Ok(())
}

async fn trimming_removes_only_the_oldest_entries_below_the_position(
    storage: impl Backend,
) -> TestResult {
    let ids = append_all(&storage, ARCHIVE, &["1", "2", "3", "4", "5"]).await?;
    for (before, max_entries, removed, left) in [
        (ids[0].position(), 10, 0, &["1", "2", "3", "4", "5"][..]),
        (ids[3].position(), 2, 2, &["3", "4", "5"]),
        (ids[3].position(), 2, 1, &["4", "5"]),
        (ids[3].position(), 2, 0, &["4", "5"]),
        (u64::MAX, usize::MAX, 2, &[]),
    ] {
        let trimmed = trim(&storage, ARCHIVE, before, max_entries).await?;
        assert_eq!(trimmed, removed);
        assert_eq!(all_payloads(&storage, ARCHIVE).await?, left);
        assert_usage_matches_rows(&storage).await?;
    }
    let before = rows(&storage)?;
    let trimmed = trim(&storage, "missing@x", u64::MAX, usize::MAX).await?;
    assert_eq!(trimmed, 0);
    assert_eq!(rows(&storage)?, before);
    Ok(())
}

async fn trimming_stops_at_each_of_its_limits(storage: impl Backend) -> TestResult {
    let large = "x".repeat(1_000);
    let payloads = ["1", &large, "3", &large, "5", "6"];
    let sizes = payloads
        .iter()
        .map(|payload| Ok(size(&entry(ARCHIVE, payload)?)))
        .collect::<TestResult<Vec<_>>>()?;
    let first_two = sizes[0] + sizes[1];
    let before = append_all(&storage, ARCHIVE, &payloads).await?[5].position();
    let past = Instant::now();
    for (limits, removed, complete) in [
        (
            TrimLimits {
                entries: NonZeroUsize::MIN,
                ..unlimited()
            },
            1,
            false,
        ),
        (
            TrimLimits {
                entries: count(2),
                ..unlimited()
            },
            2,
            false,
        ),
        (
            TrimLimits {
                entries: count(5),
                ..unlimited()
            },
            5,
            false,
        ),
        (
            TrimLimits {
                entries: count(6),
                ..unlimited()
            },
            5,
            true,
        ),
        (
            TrimLimits {
                bytes: NonZeroU64::MIN,
                ..unlimited()
            },
            1,
            false,
        ),
        (
            TrimLimits {
                bytes: bytes(sizes[0]),
                ..unlimited()
            },
            1,
            false,
        ),
        (
            TrimLimits {
                bytes: bytes(sizes[0] + 1),
                ..unlimited()
            },
            2,
            false,
        ),
        (
            TrimLimits {
                bytes: bytes(first_two),
                ..unlimited()
            },
            2,
            false,
        ),
        (
            TrimLimits {
                bytes: bytes(first_two + 1),
                ..unlimited()
            },
            3,
            false,
        ),
        (
            TrimLimits {
                deadline: past,
                ..unlimited()
            },
            1,
            false,
        ),
        (unlimited(), 5, true),
    ] {
        let mut writer = storage.begin_write().await?;
        let trim = writer.trim_archive(ARCHIVE, before, limits).await?;
        assert_eq!(trim, ArchiveTrim { removed, complete }, "{limits:?}");
        let page = page(&writer, ARCHIVE, EVERYTHING, ArchiveOrder::OldestFirst).await?;
        assert_eq!(
            self::payloads(&page)?,
            payloads[removed as usize..],
            "{limits:?}"
        );
    }
    let trim = trim_within(&storage, ARCHIVE, before, unlimited()).await?;
    assert_eq!(trim.removed, 5);
    assert_usage_matches_rows(&storage).await?;
    let trim = trim_within(&storage, ARCHIVE, before, unlimited()).await?;
    let nothing = ArchiveTrim {
        removed: 0,
        complete: true,
    };
    assert_eq!(trim, nothing);
    assert_eq!(
        trim_within(&storage, "missing@x", before, unlimited()).await?,
        nothing
    );
    Ok(())
}

async fn positions_continue_after_every_entry_is_trimmed(storage: impl Backend) -> TestResult {
    let last = append_all(&storage, ARCHIVE, &["1", "2"]).await?[1];
    trim(&storage, ARCHIVE, u64::MAX, usize::MAX).await?;
    let usage = storage.begin_read().await?.archive_usage(ARCHIVE).await?;
    assert_eq!(
        usage,
        Some(ArchiveUsage {
            guard: ArchiveGuard::Account(key(ARCHIVE)?),
            entries: 0,
            bytes: 0,
            last_position: last.position(),
        })
    );
    let next = append_all(&storage, ARCHIVE, &["3"]).await?[0];
    assert_eq!(next.position(), last.position() + 1);
    Ok(())
}

async fn clearing_an_archive_leaves_none_of_its_rows(storage: impl Backend) -> TestResult {
    append_all(&storage, NEIGHBOUR, &["kept"]).await?;
    let kept = rows(&storage)?;
    let mut last = 0;
    for peer in ["bob@y", "carol@y", "\u{10ffff}"] {
        let new = NewArchiveEntry {
            peer: peer.into(),
            ..entry(ARCHIVE, "cleared")?
        };
        last = stored_id(append(&storage, new).await?)?.position();
    }

    let cleared = clear(&storage, ARCHIVE).await?;
    assert_eq!(cleared, 3);
    let reader = storage.begin_read().await?;
    assert!(reader.archive_usage(ARCHIVE).await?.is_none());
    let mut expected = kept;
    expected.push(format!("{DELETED_FLOOR} () {last}"));
    assert_eq!(rows(&storage)?, expected);

    let cleared = clear(&storage, ARCHIVE).await?;
    assert_eq!(cleared, 0);
    assert_eq!(rows(&storage)?, expected);
    Ok(())
}

async fn positions_continue_above_a_cleared_archive(storage: impl Backend) -> TestResult {
    let last = append_all(&storage, ARCHIVE, &["1", "2", "3"]).await?[2];
    let early = |archive: &str| {
        TestResult::Ok(NewArchiveEntry {
            received_at: 1_000_000,
            ..entry(archive, "early")?
        })
    };
    let other = stored_id(append(&storage, early(NEIGHBOUR)?).await?)?;
    assert!(other.position() < last.position());
    for archive in [ARCHIVE, NEIGHBOUR] {
        trim(&storage, archive, u64::MAX, usize::MAX).await?;
        clear(&storage, archive).await?;
    }
    for archive in [ARCHIVE, NEIGHBOUR] {
        let next = stored_id(append(&storage, early(archive)?).await?)?;
        assert_eq!(next.position(), last.position() + 1, "{archive}");
    }
    let next = stored_id(append(&storage, early(ARCHIVE)?).await?)?;
    assert_eq!(next.position(), last.position() + 2);
    Ok(())
}

async fn a_new_account_inherits_no_archive_that_was_left_for_its_address(
    storage: impl Backend,
) -> TestResult {
    append_all(&storage, NEIGHBOUR, &["kept"]).await?;
    let kept = rows(&storage)?;
    let last = append_all(&storage, ARCHIVE, &["old 1", "old 2"]).await?[1];
    let owner = key(ARCHIVE)?;
    write(&storage, async |writer| writer.delete_account(&owner).await).await?;
    let left = rows(&storage)?;
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["old 1", "old 2"]);

    let mut dropped = storage.begin_write().await?;
    dropped.create_account(new_account(ARCHIVE, 2)?).await?;
    drop(dropped);
    assert_eq!(rows(&storage)?, left);

    let account = new_account(ARCHIVE, 2)?;
    write(&storage, async |writer| {
        writer.create_account(account).await
    })
    .await?;
    let mut expected = kept;
    expected.push(format!("{DELETED_FLOOR} () {}", last.position()));
    assert_eq!(rows(&storage)?, expected);

    let early = NewArchiveEntry {
        received_at: 0,
        ..entry(ARCHIVE, "new")?
    };
    let next = stored_id(append(&storage, early).await?)?;
    assert_eq!(next.position(), last.position() + 1);
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["new"]);
    assert_usage_matches_rows(&storage).await
}

async fn a_refused_creation_of_an_account_clears_no_archive(storage: impl Backend) -> TestResult {
    append_all(&storage, ARCHIVE, &["1", "2"]).await?;
    let before = rows(&storage)?;
    let mut writer = storage.begin_write().await?;
    let result = writer.create_account(new_account(ARCHIVE, 2)?).await;
    assert!(matches!(result, Err(AccountError::AlreadyExists)));
    writer.commit().await?;
    assert_eq!(rows(&storage)?, before);
    Ok(())
}

async fn archives_are_paged_in_name_order(storage: impl Backend) -> TestResult {
    append(&storage, room_entry(ROOM)?).await?;
    append_all(&storage, NEIGHBOUR, &["1"]).await?;
    append_all(&storage, ARCHIVE, &["1", "2"]).await?;
    trim(&storage, NEIGHBOUR, u64::MAX, usize::MAX).await?;

    let reader = storage.begin_read().await?;
    let mut after = None;
    for expected in [ARCHIVE, NEIGHBOUR, ROOM_ARCHIVE] {
        let found = reader
            .archives_after(after.as_deref(), NonZeroUsize::MIN)
            .await?;
        let [(name, usage)] = &found[..] else {
            return Err(format!("{} archives in a page of one", found.len()).into());
        };
        assert_eq!(&**name, expected);
        assert_eq!(reader.archive_usage(name).await?.as_ref(), Some(usage));
        after = Some(name.clone());
    }
    let found = reader
        .archives_after(after.as_deref(), NonZeroUsize::MIN)
        .await?;
    assert!(found.is_empty());
    for (after, limit, expected) in [
        (None, 2, &[ARCHIVE, NEIGHBOUR][..]),
        (Some("a@x."), 5, &[NEIGHBOUR, ROOM_ARCHIVE]),
        (Some("z"), 5, &[]),
    ] {
        let found = reader.archives_after(after, count(limit)).await?;
        assert!(
            found
                .iter()
                .map(|(name, _)| &**name)
                .eq(expected.iter().copied()),
            "{after:?}"
        );
    }
    Ok(())
}

async fn the_guard_of_an_archive_follows_its_record(storage: impl Backend) -> TestResult {
    let exists = async || {
        let reader = storage.begin_read().await?;
        let account = reader.archive_guard_exists(ARCHIVE).await?;
        let room = reader.archive_guard_exists(ROOM_ARCHIVE).await?;
        TestResult::Ok((account, room))
    };
    assert_eq!(exists().await?, (false, false));
    append_all(&storage, ARCHIVE, &["1"]).await?;
    append(&storage, room_entry(ROOM)?).await?;
    assert_eq!(exists().await?, (true, true));

    let account = key(ARCHIVE)?;
    write(&storage, async |writer| {
        writer.delete_account(&account).await
    })
    .await?;
    assert_eq!(exists().await?, (false, true));
    write(&storage, async |writer| {
        writer.delete_muc_room(SERVICE, ROOM).await
    })
    .await?;
    assert_eq!(exists().await?, (false, false));
    let account = new_account(ARCHIVE, 2)?;
    write(&storage, async |writer| {
        writer.create_account(account).await
    })
    .await?;
    assert_eq!(exists().await?, (false, false));
    append_all(&storage, ARCHIVE, &["2"]).await?;
    assert_eq!(exists().await?, (true, false));
    Ok(())
}

async fn the_usage_keeps_the_guard_of_the_newest_entry(storage: impl Backend) -> TestResult {
    append(&storage, room_entry(ROOM)?).await?;
    let usage = async || {
        let reader = storage.begin_read().await?;
        let usage = reader.archive_usage(ROOM_ARCHIVE).await?;
        TestResult::Ok(usage.ok_or("missing usage")?)
    };
    let room = ArchiveGuard::MucRoom {
        service: SERVICE.into(),
        room: ROOM.into(),
    };
    assert_eq!(usage().await?.guard, room);
    trim(&storage, ROOM_ARCHIVE, u64::MAX, usize::MAX).await?;
    assert_eq!(usage().await?.guard, room);

    let account = ArchiveGuard::Account(key(ARCHIVE)?);
    let new = NewArchiveEntry {
        guard: account.clone(),
        ..room_entry(ROOM)?
    };
    append(&storage, new).await?;
    assert_eq!(usage().await?.guard, account);
    Ok(())
}

async fn a_write_transaction_reads_its_own_entries(storage: impl Backend) -> TestResult {
    let mut writer = storage.begin_write().await?;
    let id = stored_id(writer.append_archive_entry(&entry(ARCHIVE, "1")?).await?)?;
    assert!(writer.archive_entry(ARCHIVE, id).await?.is_some());
    let page = page(&writer, ARCHIVE, EVERYTHING, ArchiveOrder::NewestFirst).await?;
    assert_eq!(payloads(&page)?, ["1"]);
    assert_eq!(writer.archive_bounds(ARCHIVE, 0).await?, Some((id, id)));
    assert!(writer.archive_usage(ARCHIVE).await?.is_some());
    assert!(writer.archive_guard_exists(ARCHIVE).await?);
    let archives = writer.archives_after(None, NonZeroUsize::MAX).await?;
    assert_eq!(archives.len(), 1);
    drop(writer);
    assert!(rows(&storage)?.is_empty());
    Ok(())
}

async fn append_archive_stores_all_its_entries_in_one_commit(storage: impl Backend) -> TestResult {
    let commits = storage.commits()?;
    let outcomes = storage
        .append_archive(vec![entry(ARCHIVE, "sent")?, entry(NEIGHBOUR, "received")?])
        .await?;
    assert_eq!(storage.commits()?, commits + 1);
    let reader = storage.begin_read().await?;
    assert_eq!(outcomes.len(), 2);
    for (outcome, archive, payload) in [
        (outcomes[0], ARCHIVE, "sent"),
        (outcomes[1], NEIGHBOUR, "received"),
    ] {
        let stored = reader.archive_entry(archive, stored_id(outcome)?).await?;
        let stored = stored.ok_or("missing entry")?;
        assert_eq!(&*stored.payload, payload.as_bytes());
    }
    Ok(())
}

async fn append_archive_stores_the_other_entries_when_one_is_refused(
    storage: impl Backend,
) -> TestResult {
    let too_large = NewArchiveEntry {
        max_bytes: NonZeroU64::MIN,
        ..entry(ARCHIVE, "sent")?
    };
    let outcomes = storage
        .append_archive(vec![
            too_large,
            entry(NEIGHBOUR, "received")?,
            entry("missing@x", "lost")?,
        ])
        .await?;
    assert_eq!(outcomes.len(), 3);
    assert_eq!(outcomes[0], ArchiveAppend::TooLarge);
    stored_id(outcomes[1])?;
    assert_eq!(outcomes[2], ArchiveAppend::GuardMissing);
    assert!(all_payloads(&storage, ARCHIVE).await?.is_empty());
    assert_eq!(all_payloads(&storage, NEIGHBOUR).await?, ["received"]);
    Ok(())
}

async fn append_archive_stores_nothing_when_one_entry_fails(storage: impl Backend) -> TestResult {
    let commits = storage.commits()?;
    let unnamed = NewArchiveEntry {
        archive: "".into(),
        ..entry(ARCHIVE, "unnamed")?
    };
    let result = storage
        .append_archive(vec![entry(NEIGHBOUR, "received")?, unnamed])
        .await;
    assert!(matches!(result, Err(ArchiveError::InvalidName)));
    assert!(rows(&storage)?.is_empty());
    assert_eq!(storage.commits()?, commits);
    Ok(())
}

async fn append_archive_does_not_commit_when_no_entry_is_stored(
    storage: impl Backend,
) -> TestResult {
    let commits = storage.commits()?;
    let too_large = NewArchiveEntry {
        max_bytes: NonZeroU64::MIN,
        ..entry(ARCHIVE, "sent")?
    };
    let outcomes = storage
        .append_archive(vec![too_large, entry("missing@x", "lost")?])
        .await?;
    assert_eq!(
        outcomes,
        [ArchiveAppend::TooLarge, ArchiveAppend::GuardMissing]
    );
    assert_eq!(storage.commits()?, commits);
    Ok(())
}

fn is_refused<T>(result: Result<T, ArchiveError>) -> bool {
    matches!(result, Err(ArchiveError::InvalidName))
}

async fn invalid_names_are_refused_by_every_operation(storage: impl Backend) -> TestResult {
    const ORDER: ArchiveOrder = ArchiveOrder::OldestFirst;
    const MAX: NonZeroUsize = NonZeroUsize::MAX;

    let mut writer = storage.begin_write().await?;
    for length in [0, MAX_ARCHIVE_NAME_BYTES + 1] {
        let name = "n".repeat(length);
        let new = NewArchiveEntry {
            archive: name.as_str().into(),
            ..entry(ARCHIVE, "1")?
        };
        let page = ArchivePage::new();
        let id = ArchiveId::new(1, 1);
        let refused = [
            is_refused(writer.append_archive_entry(&new).await),
            is_refused(writer.trim_archive(&name, u64::MAX, unlimited()).await),
            is_refused(writer.clear_archive(&name).await),
            is_refused(writer.archive_entry(&name, id).await),
            is_refused(
                writer
                    .archive_page(&name, EVERYTHING, ORDER, MAX, MAX, page)
                    .await,
            ),
            is_refused(writer.archive_bounds(&name, 0).await),
            is_refused(writer.archive_usage(&name).await),
            is_refused(writer.archive_guard_exists(&name).await),
        ];
        assert_eq!(refused, [true; 8], "{length}");
    }
    Ok(())
}

async fn invalid_peers_are_refused(storage: impl Backend) -> TestResult {
    let mut writer = storage.begin_write().await?;
    for length in [0, MAX_ARCHIVE_PEER_BYTES + 1] {
        let peer = "p".repeat(length);
        let new = NewArchiveEntry {
            peer: peer.as_str().into(),
            ..entry(ARCHIVE, "1")?
        };
        assert!(is_refused(writer.append_archive_entry(&new).await));
        let range = ArchiveRange {
            peer: Some(&peer),
            ..EVERYTHING
        };
        let result = writer.archive_page(
            ARCHIVE,
            range,
            ArchiveOrder::OldestFirst,
            NonZeroUsize::MAX,
            NonZeroUsize::MAX,
            ArchivePage::new(),
        );
        assert!(is_refused(result.await));
    }
    Ok(())
}

async fn the_longest_names_are_stored(storage: impl Backend) -> TestResult {
    let name = "n".repeat(MAX_ARCHIVE_NAME_BYTES);
    let longest = NewArchiveEntry {
        archive: name.as_str().into(),
        peer: "p".repeat(MAX_ARCHIVE_PEER_BYTES).into(),
        ..entry(ARCHIVE, "1")?
    };
    stored_id(append(&storage, longest).await?)?;
    assert_eq!(all_payloads(&storage, &name).await?, ["1"]);
    assert_usage_matches_rows(&storage).await
}

#[test]
fn ids_are_standard_uuids_of_version_7_with_the_time_of_the_entry() -> TestResult {
    for (position, nonce) in [
        (0, 0),
        (RECEIVED_POSITION, 0x0123_4567_89ab_cdef),
        (u64::MAX, u64::MAX),
    ] {
        let id = ArchiveId::new(position, nonce);
        let text = id.to_string();
        assert_eq!(text.parse::<ArchiveId>(), Ok(id));
        let uuid = Uuid::try_parse(&text)?;
        assert_eq!(uuid.to_string(), text);
        assert_eq!(uuid.get_version_num(), 7);
        assert_eq!(uuid.get_variant(), Variant::RFC4122);
        let (seconds, nanos) = uuid.get_timestamp().ok_or("no timestamp")?.to_unix();
        let unix_ms = seconds * 1_000 + u64::from(nanos / 1_000_000);
        assert_eq!(unix_ms, id.unix_ms());
    }
    assert_eq!(ArchiveId::new(RECEIVED_POSITION, 0).unix_ms(), RECEIVED_MS);
    Ok(())
}

#[test]
fn the_example_of_rfc_9562_round_trips() {
    let text = "017f22e2-79b0-7cc3-98c4-dc0c0c07398f";
    let position = (0x017f_22e2_79b0 << 12) | 0xcc3;
    let id = ArchiveId::new(position, 0x18c4_dc0c_0c07_398f);
    assert_eq!(id.to_string(), text);
    assert_eq!(text.parse(), Ok(id));
}

#[test]
fn text_in_another_form_is_not_an_id() {
    for text in [
        "",
        "017F22E2-79B0-7CC3-98C4-DC0C0C07398F",
        "017f22e279b07cc398c4dc0c0c07398f",
        "{017f22e2-79b0-7cc3-98c4-dc0c0c07398f}",
        "017f22e2-79b7-7cc8-98c4-dc0c0c07398",
        "017f22e2-79b0-77c3-98c4-dc0c0c07398f0",
        "017f22e2-79b0-7cc3-98c4-dc0c0c07398g",
        "017f22e2-79b0-7cc3-98c4-dc0c0c07398\u{e9}",
        "017f22e2079b0-7cc3-98c4-dc0c0c07398f",
        "017f22e27-9b0-7cc3-98c4-dc0c0c07398f",
        "-17f22e2-79b0-7cc3-98c4-dc0c0c07398f",
        "017f22e2-79b0-4cc3-98c4-dc0c0c07398f",
        "017f22e2-79b0-8cc3-98c4-dc0c0c07398f",
        "017f22e2-79b0-7cc3-18c4-dc0c0c07398f",
        "017f22e2-79b0-7cc3-58c4-dc0c0c07398f",
        "017f22e2-79b0-7cc3-c8c4-dc0c0c07398f",
    ] {
        assert_eq!(text.parse::<ArchiveId>(), Err(ArchiveIdError), "{text}");
    }
}

#[test]
fn ids_order_by_position_and_hold_every_position_of_a_millisecond() {
    assert!(ArchiveId::new(1, u64::MAX) < ArchiveId::new(2, 0));
    let (first, last) = (
        ArchiveId::first_position(RECEIVED_MS),
        ArchiveId::last_position(RECEIVED_MS),
    );
    assert!((first..=last).contains(&RECEIVED_POSITION));
    assert_eq!(ArchiveId::new(first, 0).unix_ms(), RECEIVED_MS);
    assert_eq!(ArchiveId::new(last, 0).unix_ms(), RECEIVED_MS);
    assert_eq!(ArchiveId::new(first - 1, 0).unix_ms(), RECEIVED_MS - 1);
    assert_eq!(ArchiveId::new(last + 1, 0).unix_ms(), RECEIVED_MS + 1);
}

#[test]
fn a_time_that_no_id_can_hold_counts_as_the_last_one() {
    let last_ms = (1 << 48) - 1;
    for unix_ms in [last_ms, last_ms + 1, u64::MAX] {
        assert_eq!(ArchiveId::first_position(unix_ms), last_ms << 12);
        assert_eq!(ArchiveId::last_position(unix_ms), (1 << 60) - 1);
    }
}

#[test]
fn stored_entry_debug_omits_the_peer_and_the_content() {
    let entry = StoredArchiveEntry {
        id: ArchiveId::new(1, 2),
        peer: "private peer".into(),
        meta: Box::from(&b"private metadata"[..]),
        payload: Box::from(&b"private message"[..]),
    };
    assert_eq!(
        format!("{entry:?}"),
        "StoredArchiveEntry { id: ArchiveId { position: 1, nonce: 2 }, .. }"
    );
}

#[test]
fn a_database_without_archives_gains_empty_tables_that_survive_reopening() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let storage = RedbStorage::open(&path)?;
    block_on(seed(&storage))?;
    let transaction = storage.as_ref().begin_write()?;
    assert!(transaction.delete_table(ENTRIES)?);
    assert!(transaction.delete_table(PEERS)?);
    assert!(transaction.delete_table(USAGE)?);
    assert!(transaction.delete_table(DELETED_FLOOR)?);
    let tables = transaction.list_tables()?.count();
    transaction.commit()?;
    drop(storage);

    let storage = RedbStorage::open(&path)?;
    let reader = storage.as_ref().begin_read()?;
    let mut names: Vec<_> = reader
        .list_tables()?
        .map(|table| table.name().to_owned())
        .collect();
    assert_eq!(names.len(), tables + 4);
    names.retain(|name| name.starts_with("lonewolf_archive_"));
    assert_eq!(
        names,
        [
            "lonewolf_archive_deleted_floor",
            "lonewolf_archive_entries",
            "lonewolf_archive_peers",
            "lonewolf_archive_usage",
        ]
    );
    assert!(rows(&storage)?.is_empty());
    let first = block_on(append_all(&storage, ARCHIVE, &["1"]))?[0];
    drop(reader);
    drop(storage);

    let storage = RedbStorage::open(&path)?;
    let second = block_on(append_all(&storage, ARCHIVE, &["2"]))?[0];
    assert_eq!(second.position(), first.position() + 1);
    assert_eq!(block_on(all_payloads(&storage, ARCHIVE))?, ["1", "2"]);
    Ok(())
}

type Append<'a> = Pin<Box<dyn Future<Output = Result<Vec<ArchiveAppend>, ArchiveError>> + 'a>>;

fn message(payload: &str) -> TestResult<Vec<NewArchiveEntry>> {
    Ok(vec![entry(ARCHIVE, payload)?, entry(NEIGHBOUR, payload)?])
}

/// Starts an append that cannot finish yet.
fn waiting(storage: &impl Storage, entries: Vec<NewArchiveEntry>) -> Append<'_> {
    let mut append: Append<'_> = Box::pin(storage.append_archive(entries));
    assert!(poll(append.as_mut()).is_pending());
    append
}

async fn overlapping_appends_share_one_commit(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let (commits, write_waits) = (storage.commits()?, storage.write_waits()?);
    let appends = (0..10)
        .map(|index| Ok(waiting(&storage, message(&index.to_string())?)))
        .collect::<TestResult<Vec<_>>>()?;
    drop(writer);
    let mut outcomes = Vec::new();
    for append in appends {
        outcomes.push(append.await?);
    }
    assert_eq!(storage.commits()?, commits + 1);
    assert_eq!(storage.write_waits()?, write_waits + 1);

    let reader = storage.begin_read().await?;
    for (index, outcomes) in outcomes.into_iter().enumerate() {
        assert_eq!(outcomes.len(), 2);
        for (archive, outcome) in [ARCHIVE, NEIGHBOUR].into_iter().zip(outcomes) {
            let id = stored_id(outcome)?;
            assert_eq!(id.position(), RECEIVED_POSITION + index as u64);
            let stored = reader.archive_entry(archive, id).await?;
            let stored = stored.ok_or("missing entry")?;
            assert_eq!(&*stored.payload, index.to_string().as_bytes());
        }
    }
    assert_usage_matches_rows(&storage).await
}

async fn one_commit_stores_at_most_256_appends(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let mut appends = Vec::new();
    for _ in 0..257 {
        appends.push(waiting(&storage, vec![entry(ARCHIVE, "1")?]));
    }
    drop(writer);
    let last = appends.pop().ok_or("missing append")?;
    for append in appends {
        stored_id(append.await?[0])?;
    }
    assert_eq!(storage.commits()?, commits + 1);
    assert_eq!(all_payloads(&storage, ARCHIVE).await?.len(), 256);
    stored_id(last.await?[0])?;
    assert_eq!(storage.commits()?, commits + 2);
    Ok(())
}

async fn one_commit_stores_about_a_mebibyte(storage: impl Backend) -> TestResult {
    let half = "h".repeat(600_000);
    let whole = "w".repeat(1_100_000);
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let mut appends = Vec::new();
    for payload in [&half, &half, "small", &whole, "small"] {
        appends.push(waiting(&storage, vec![entry(ARCHIVE, payload)?]));
    }
    drop(writer);
    let mut seen = Vec::new();
    for append in appends {
        stored_id(append.await?[0])?;
        seen.push(storage.commits()? - commits);
    }
    assert_eq!(seen, [1, 2, 2, 3, 4]);
    assert_usage_matches_rows(&storage).await
}

async fn an_append_with_an_invalid_name_fails_alone(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let first = waiting(&storage, message("first")?);
    let unnamed = NewArchiveEntry {
        archive: "".into(),
        ..entry(ARCHIVE, "unnamed")?
    };
    let mut refused = pin!(storage.append_archive(vec![entry(ARCHIVE, "sent")?, unnamed]));
    assert!(matches!(
        poll(refused.as_mut()),
        Poll::Ready(Err(ArchiveError::InvalidName))
    ));
    let last = waiting(&storage, message("last")?);
    drop(writer);
    first.await?;
    last.await?;
    assert_eq!(storage.commits()?, commits + 1);
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["first", "last"]);
    assert_eq!(all_payloads(&storage, NEIGHBOUR).await?, ["first", "last"]);
    Ok(())
}

async fn an_append_to_a_damaged_archive_fails_alone(storage: impl Backend) -> TestResult {
    const DAMAGED: &str = "damaged";
    let raw = storage.as_ref().begin_write()?;
    raw.open_table(USAGE)?
        .insert(DAMAGED, ((None, ARCHIVE), 0, 0, u64::MAX))?;
    raw.commit()?;
    for failing in 0..3 {
        let writer = storage.begin_write().await?;
        let mut appends = Vec::new();
        for index in 0..3 {
            let mut entries = message("kept")?;
            if index == failing {
                entries.push(NewArchiveEntry {
                    archive: DAMAGED.into(),
                    ..entry(ARCHIVE, "lost")?
                });
            }
            appends.push(waiting(&storage, entries));
        }
        drop(writer);
        let before = all_payloads(&storage, ARCHIVE).await?.len();
        for (index, append) in appends.into_iter().enumerate() {
            match append.await {
                Ok(outcomes) => {
                    assert_ne!(index, failing);
                    stored_id(outcomes[0])?;
                    stored_id(outcomes[1])?;
                }
                Err(ArchiveError::Storage(error)) => {
                    assert_eq!(index, failing);
                    assert_eq!(error.kind(), StorageErrorKind::CorruptData);
                }
                Err(ArchiveError::InvalidName) => return Err("wrong error".into()),
            }
        }
        for archive in [ARCHIVE, NEIGHBOUR] {
            assert_eq!(all_payloads(&storage, archive).await?.len(), before + 2);
        }
    }
    assert_usage_matches_rows(&storage).await
}

async fn the_guard_and_the_limit_hold_for_each_append_of_a_batch(
    storage: impl Backend,
) -> TestResult {
    let limited = |payload| {
        let entry = entry(ARCHIVE, payload)?;
        TestResult::Ok(NewArchiveEntry {
            max_bytes: bytes(size(&entry)),
            ..entry
        })
    };
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let first = waiting(&storage, vec![limited("1")?]);
    let missing = waiting(&storage, vec![entry("missing@x", "lost")?]);
    let second = waiting(&storage, vec![limited("2")?]);
    drop(writer);
    let (first, missing, second) = (first.await?, missing.await?, second.await?);
    assert_eq!(storage.commits()?, commits + 1);
    assert!(matches!(
        first[..],
        [ArchiveAppend::Stored { evicted: 0, .. }]
    ));
    assert_eq!(missing, [ArchiveAppend::GuardMissing]);
    assert!(matches!(
        second[..],
        [ArchiveAppend::Stored { evicted: 1, .. }]
    ));
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["2"]);
    assert_usage_matches_rows(&storage).await
}

async fn an_append_sees_an_account_deleted_while_it_waited(storage: impl Backend) -> TestResult {
    let mut writer = storage.begin_write().await?;
    let append = waiting(&storage, message("late")?);
    writer.delete_account(&key(ARCHIVE)?).await?;
    writer.commit().await?;
    let outcomes = append.await?;
    assert_eq!(outcomes[0], ArchiveAppend::GuardMissing);
    stored_id(outcomes[1])?;
    assert!(all_payloads(&storage, ARCHIVE).await?.is_empty());
    Ok(())
}

async fn one_commit_shrinks_archives_far_over_their_limit_by_about_a_mebibyte(
    storage: impl Backend,
) -> TestResult {
    let large = "l".repeat(100_000);
    for archive in [ARCHIVE, NEIGHBOUR] {
        append_all(&storage, archive, &[&*large; 30]).await?;
    }
    let writer = storage.begin_write().await?;
    let mut appends = Vec::new();
    for archive in [ARCHIVE, NEIGHBOUR] {
        let lowered = NewArchiveEntry {
            max_bytes: bytes(200_000),
            ..entry(archive, "new")?
        };
        appends.push(waiting(&storage, vec![lowered]));
    }
    drop(writer);
    let mut evicted = Vec::new();
    for append in appends {
        match append.await?[..] {
            [ArchiveAppend::Stored { evicted: count, .. }] => evicted.push(count),
            _ => return Err("entry not stored".into()),
        }
    }
    assert_eq!(evicted, [11, 1]);
    assert_usage_matches_rows(&storage).await
}

async fn a_dropped_append_that_waits_stores_nothing(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let first = waiting(&storage, message("first")?);
    let dropped = waiting(&storage, message("dropped")?);
    let last = waiting(&storage, message("last")?);
    drop(dropped);
    drop(writer);
    first.await?;
    last.await?;
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["first", "last"]);
    assert_eq!(all_payloads(&storage, NEIGHBOUR).await?, ["first", "last"]);
    Ok(())
}

async fn a_dropped_leader_hands_the_batch_to_the_next_append(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let leader = waiting(&storage, message("leader")?);
    let next = waiting(&storage, message("next")?);
    let mut last = waiting(&storage, message("last")?);
    drop(leader);
    drop(next);
    assert!(poll(last.as_mut()).is_pending());
    drop(writer);
    last.await?;
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["last"]);
    assert_eq!(storage.commits()?, commits + 1);
    Ok(())
}

async fn an_append_dropped_after_its_commit_stays_stored(storage: impl Backend) -> TestResult {
    let writer = storage.begin_write().await?;
    let leader = waiting(&storage, message("leader")?);
    let follower = waiting(&storage, message("follower")?);
    drop(writer);
    leader.await?;
    drop(follower);
    storage.append_archive(message("next")?).await?;
    assert_eq!(
        all_payloads(&storage, ARCHIVE).await?,
        ["leader", "follower", "next"]
    );
    Ok(())
}

/// Returns appends that each remove an entry of 1.4 MB, so one commit stores three of them.
async fn replacements(storage: &impl Storage, count: usize) -> TestResult<Vec<Append<'_>>> {
    let large = "l".repeat(1_400_000);
    let mut messages = Vec::new();
    for index in 0..count {
        let archive = format!("large{index}");
        let replaced = NewArchiveEntry {
            archive: archive.as_str().into(),
            ..entry(ARCHIVE, &large)?
        };
        let max_bytes = bytes(size(&replaced));
        storage.append_archive(vec![replaced]).await?;
        let index = index.to_string();
        let replacing = NewArchiveEntry {
            archive: archive.into(),
            max_bytes,
            ..entry(ARCHIVE, &index)?
        };
        messages.push(vec![replacing, entry(ARCHIVE, &index)?]);
    }
    let writer = storage.begin_write().await?;
    let appends = messages
        .into_iter()
        .map(|message| waiting(storage, message))
        .collect();
    drop(writer);
    Ok(appends)
}

fn assert_replaced(outcomes: &[ArchiveAppend]) {
    assert!(matches!(
        outcomes,
        [
            ArchiveAppend::Stored { evicted: 1, .. },
            ArchiveAppend::Stored { evicted: 0, .. }
        ]
    ));
}

async fn a_batch_that_removes_much_is_split(storage: impl Backend) -> TestResult {
    let appends = replacements(&storage, 7).await?;
    let commits = storage.commits()?;
    let mut seen = Vec::new();
    let mut positions = Vec::new();
    for append in appends {
        let outcomes = append.await?;
        assert_replaced(&outcomes);
        seen.push(storage.commits()? - commits);
        positions.push(stored_id(outcomes[1])?.position() - RECEIVED_POSITION);
    }
    assert_eq!(seen, [1, 1, 1, 2, 2, 2, 3]);
    assert_eq!(positions, [0, 1, 2, 3, 4, 5, 6]);
    assert_eq!(
        all_payloads(&storage, ARCHIVE).await?,
        ["0", "1", "2", "3", "4", "5", "6"]
    );
    assert_usage_matches_rows(&storage).await
}

async fn one_append_can_remove_more_than_a_batch(storage: impl Backend) -> TestResult {
    let large = "l".repeat(1_400_000);
    let mut entries = Vec::new();
    for index in 0..4 {
        let archive = format!("large{index}");
        let replaced = NewArchiveEntry {
            archive: archive.as_str().into(),
            ..entry(ARCHIVE, &large)?
        };
        entries.push(NewArchiveEntry {
            archive: archive.into(),
            max_bytes: bytes(size(&replaced)),
            ..entry(ARCHIVE, "new")?
        });
        storage.append_archive(vec![replaced]).await?;
    }
    let writer = storage.begin_write().await?;
    let commits = storage.commits()?;
    let first = waiting(&storage, entries);
    let second = waiting(&storage, message("next")?);
    drop(writer);
    for outcome in first.await? {
        assert!(matches!(outcome, ArchiveAppend::Stored { evicted: 1, .. }));
    }
    assert_eq!(storage.commits()?, commits + 1);
    second.await?;
    assert_eq!(storage.commits()?, commits + 2);
    Ok(())
}

async fn a_damaged_archive_fails_only_its_own_append_of_a_split_batch(
    storage: impl Backend,
) -> TestResult {
    let appends = replacements(&storage, 5).await?;
    let commits = storage.commits()?;
    let raw = storage.as_ref().begin_write()?;
    raw.open_table(USAGE)?
        .insert("large1", ((None, ARCHIVE), 0, 0, u64::MAX))?;
    raw.commit()?;
    let mut seen = Vec::new();
    for (index, append) in appends.into_iter().enumerate() {
        match append.await {
            Ok(outcomes) => assert_replaced(&outcomes),
            Err(_) => assert_eq!(index, 1),
        }
        seen.push(storage.commits()? - commits);
    }
    assert_eq!(seen, [1, 1, 1, 1, 2]);
    assert_eq!(all_payloads(&storage, ARCHIVE).await?, ["0", "2", "3", "4"]);
    Ok(())
}

#[test]
fn a_waiting_write_gets_its_turn_between_the_parts_of_a_split_batch() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    let mut appends = block_on(replacements(&storage, 5))?;
    let commits = storage.commits()?;
    let mut write = Box::pin(storage.begin_write());
    let (committing, release) = backend.block_next_sync();
    assert!(poll(appends[0].as_mut()).is_pending());
    assert!(poll(write.as_mut()).is_pending());
    committing.recv_timeout(TIMEOUT)?;
    let mut left = appends.split_off(3);
    assert!(poll(left[0].as_mut()).is_pending());
    release.send(())?;
    for append in appends {
        assert_replaced(&block_on(append)?);
    }
    assert!(poll(left[0].as_mut()).is_pending());
    let writer = block_on(write)?;
    assert_eq!(storage.commits()?, commits + 1);
    drop(writer);
    for append in left {
        assert_replaced(&block_on(append)?);
    }
    assert_eq!(storage.commits()?, commits + 2);
    Ok(())
}

#[test]
fn callers_dropped_after_a_split_leave_no_append_waiting() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    let mut appends = block_on(replacements(&storage, 5))?;
    let (committing, release) = backend.block_next_sync();
    assert!(poll(appends[0].as_mut()).is_pending());
    committing.recv_timeout(TIMEOUT)?;
    let last = appends.pop().ok_or("missing append")?;
    drop(appends);
    release.send(())?;
    assert_replaced(&block_on(last)?);
    assert_eq!(
        block_on(all_payloads(&storage, ARCHIVE))?,
        ["0", "1", "2", "4"]
    );
    block_on(assert_usage_matches_rows(&storage))
}

#[test]
fn a_failed_commit_of_a_split_batch_leaves_no_append_waiting() -> TestResult {
    for panics in [false, true] {
        let (storage, backend) = failing_storage()?;
        block_on(seed(&storage))?;
        let mut appends = block_on(replacements(&storage, 5))?;
        let left = appends.split_off(3);
        let mut appends = appends.into_iter();
        let leader = appends.next().ok_or("missing append")?;
        if panics {
            backend.panic_in_next_sync();
        } else {
            backend.fail_next_sync();
        }
        let leader = catch_unwind(AssertUnwindSafe(|| block_on(leader)));
        assert_eq!(leader.is_err(), panics);
        for append in appends {
            let Err(ArchiveError::Storage(error)) = block_on(append) else {
                return Err("append did not fail".into());
            };
            assert_eq!(error.kind(), StorageErrorKind::CommitUnknown);
        }
        for append in left {
            let _ = block_on(append);
        }
    }
    Ok(())
}

#[test]
fn a_leader_dropped_before_its_batch_starts_hands_it_to_the_next_append() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    let (committing, release) = backend.block_next_sync();
    let mut write = Box::pin(block_on(storage.begin_write())?.commit());
    assert!(poll(write.as_mut()).is_pending());
    committing.recv_timeout(TIMEOUT)?;
    drop(write);

    let leader = waiting(&storage, message("leader")?);
    let next = waiting(&storage, message("next")?);
    drop(leader);
    release.send(())?;
    block_on(next)?;
    assert_eq!(block_on(all_payloads(&storage, ARCHIVE))?, ["next"]);
    Ok(())
}

#[test]
fn a_lone_append_starts_its_commit_at_once() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    let commits = storage.commits()?;
    let (committing, release) = backend.block_next_sync();
    let append = waiting(&storage, message("alone")?);
    committing.recv_timeout(TIMEOUT)?;
    release.send(())?;
    block_on(append)?;
    assert_eq!(storage.commits()?, commits + 1);
    Ok(())
}

#[test]
fn a_waiting_write_gets_its_turn_after_one_batch() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    // Growing the file syncs it too, so it must not happen when the test waits for the sync of a commit.
    let filler = "f".repeat(100_000);
    block_on(append_all(&storage, ARCHIVE, &[&*filler; 20]))?;
    block_on(clear(&storage, ARCHIVE))?;
    let commits = storage.commits()?;
    let (committing, release) = backend.block_next_sync();
    let first = waiting(&storage, message("first")?);
    committing.recv_timeout(TIMEOUT)?;

    let mut second = waiting(&storage, message("second")?);
    let mut write = Box::pin(storage.begin_write());
    assert!(poll(write.as_mut()).is_pending());
    let mut later = Vec::new();
    for _ in 0..300 {
        later.push(waiting(&storage, message("later")?));
    }
    release.send(())?;
    block_on(first)?;

    let (committing, release) = backend.block_next_sync();
    assert!(poll(second.as_mut()).is_pending());
    committing.recv_timeout(TIMEOUT)?;
    for append in &mut later {
        assert!(poll(append.as_mut()).is_pending());
    }
    release.send(())?;
    block_on(second)?;
    let mut rest = later.split_off(255);
    for append in later {
        block_on(append)?;
    }
    for append in &mut rest {
        assert!(poll(append.as_mut()).is_pending());
    }
    let writer = block_on(write)?;
    assert_eq!(storage.commits()?, commits + 2);
    drop(writer);
    for append in rest {
        block_on(append)?;
    }
    assert_eq!(storage.commits()?, commits + 3);
    Ok(())
}

#[test]
fn callers_dropped_during_the_commit_leave_whole_messages() -> TestResult {
    let (storage, backend) = observed_storage()?;
    block_on(seed(&storage))?;
    let writer = block_on(storage.begin_write())?;
    let mut leader = waiting(&storage, message("leader")?);
    let follower = waiting(&storage, message("follower")?);
    let last = waiting(&storage, message("last")?);
    drop(writer);
    let (committing, release) = backend.block_next_sync();
    assert!(poll(leader.as_mut()).is_pending());
    committing.recv_timeout(TIMEOUT)?;
    drop(leader);
    drop(follower);
    release.send(())?;
    let outcomes = block_on(last)?;
    stored_id(outcomes[0])?;
    stored_id(outcomes[1])?;
    for archive in [ARCHIVE, NEIGHBOUR] {
        assert_eq!(
            block_on(all_payloads(&storage, archive))?,
            ["leader", "follower", "last"]
        );
    }
    block_on(assert_usage_matches_rows(&storage))
}

#[test]
fn a_failed_commit_fails_every_append_of_the_batch() -> TestResult {
    let (storage, backend) = failing_storage()?;
    block_on(seed(&storage))?;
    let writer = block_on(storage.begin_write())?;
    let appends = ["1", "2", "3"]
        .into_iter()
        .map(|payload| Ok(waiting(&storage, message(payload)?)))
        .collect::<TestResult<Vec<_>>>()?;
    drop(writer);
    backend.fail_next_sync();
    for append in appends {
        let Err(ArchiveError::Storage(error)) = block_on(append) else {
            return Err("append did not fail".into());
        };
        assert_eq!(error.kind(), StorageErrorKind::CommitUnknown);
    }
    let failures: Vec<_> = storage
        .metrics()
        .failures()
        .filter(|(.., count)| *count > 0)
        .collect();
    assert_eq!(
        failures,
        [(StoreOperation::Commit, StorageErrorKind::CommitUnknown, 1)]
    );
    Ok(())
}

#[test]
fn a_panic_during_the_commit_leaves_no_append_waiting() -> TestResult {
    let (storage, backend) = failing_storage()?;
    block_on(seed(&storage))?;
    let writer = block_on(storage.begin_write())?;
    let leader = waiting(&storage, message("leader")?);
    let follower = waiting(&storage, message("follower")?);
    drop(writer);
    backend.panic_in_next_sync();
    assert!(catch_unwind(AssertUnwindSafe(|| block_on(leader))).is_err());
    let Err(ArchiveError::Storage(error)) = block_on(follower) else {
        return Err("append did not fail".into());
    };
    assert_eq!(error.kind(), StorageErrorKind::CommitUnknown);
    let _ = block_on(storage.append_archive(message("next")?));
    Ok(())
}

#[test]
fn concurrent_appends_store_each_entry_once_in_increasing_positions() -> TestResult {
    const THREADS: usize = 8;
    const MESSAGES: usize = 40;

    let storage = RedbStorage::new(database()?)?;
    block_on(seed(&storage))?;
    let worker = |thread: usize| {
        let mut written = Vec::new();
        for index in 0..MESSAGES {
            let payload = format!("{thread}-{index}");
            let outcomes = block_on(storage.append_archive(message(&payload)?))?;
            written.push((payload, [stored_id(outcomes[0])?, stored_id(outcomes[1])?]));
        }
        TestResult::Ok(written)
    };
    let (sender, receiver) = mpsc::channel();
    thread::scope(|scope| {
        for thread in 0..THREADS {
            let sender = sender.clone();
            scope.spawn(move || sender.send(worker(thread).map_err(|error| error.to_string())));
        }
    });
    drop(sender);
    let ids = receiver.into_iter().collect::<Result<Vec<_>, String>>()?;

    for (side, archive) in [ARCHIVE, NEIGHBOUR].into_iter().enumerate() {
        let mut expected = BTreeMap::new();
        for written in &ids {
            assert!(written.is_sorted_by(|(_, a), (_, b)| a[side].position() < b[side].position()));
            for (payload, ids) in written {
                assert!(expected.insert(ids[side], payload.clone()).is_none());
            }
        }
        assert_eq!(expected.len(), THREADS * MESSAGES);
        let expected: Vec<_> = expected.into_values().collect();
        assert_eq!(block_on(all_payloads(&storage, archive))?, expected);
    }
    block_on(assert_usage_matches_rows(&storage))
}

#[test]
fn shutdown_with_waiting_appends_leaves_whole_messages() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    {
        let storage = RedbStorage::open(&path)?;
        block_on(seed(&storage))?;
        let _appends = (0..20)
            .map(|index| {
                let mut append = Box::pin(storage.append_archive(message(&index.to_string())?));
                let _ = poll(append.as_mut());
                Ok(append)
            })
            .collect::<TestResult<Vec<_>>>()?;
    }
    let deadline = Instant::now() + TIMEOUT;
    let storage = loop {
        match RedbStorage::open(&path) {
            Ok(storage) => break storage,
            Err(_) if Instant::now() < deadline => thread::yield_now(),
            Err(error) => return Err(error.into()),
        }
    };
    let sent = block_on(all_payloads(&storage, ARCHIVE))?;
    assert_eq!(block_on(all_payloads(&storage, NEIGHBOUR))?, sent);
    block_on(assert_usage_matches_rows(&storage))?;
    stored_id(block_on(storage.append_archive(message("next")?))?[0])?;
    Ok(())
}
