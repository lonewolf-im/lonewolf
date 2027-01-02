// SPDX-License-Identifier: Apache-2.0

mod task;

use std::cell::Cell;
use std::error::Error;
use std::future::{Future, poll_fn};
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use compio::runtime::Runtime;
use futures_util::future::join;
use lonewolf_storage::account::{AccountKey, AccountWrites};
use lonewolf_storage::archive::{
    ArchiveAppend, ArchiveGuard, ArchiveId, ArchiveReads, ArchiveWrites, NewArchiveEntry,
};
use lonewolf_storage::muc::MucRoomWrites;
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;
use redb::backends::InMemoryBackend;
use redb::{
    BackendError, Database, ReadableDatabase, ReadableTableMetadata, StorageBackend,
    TableDefinition,
};

use super::{
    ARCHIVES_PER_READ, BATCH_ENTRIES, DEFAULT_RETENTION, Pass, PassFailure, Removal,
    RetentionTimes, pass,
};
use crate::archive_fixtures::{archive_ids, create_accounts, write_count};
use crate::metrics::ExpiryMetrics;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const ALICE: &str = "alice@one.example";
const BOB: &str = "bob@two.example";
const ROOMS: &str = "rooms.one.example";
const ROOM: &str = "hall@rooms.one.example";
const DAY: Duration = Duration::from_secs(86_400);
const MILLI: Duration = Duration::from_millis(1);

const ENTRIES: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("lonewolf_archive_entries");
const PEERS: TableDefinition<(&str, &str, u64), ()> =
    TableDefinition::new("lonewolf_archive_peers");

fn now() -> SystemTime {
    UNIX_EPOCH + Duration::from_micros(1_800_000_000_123_456)
}

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(20), test))?
}

fn key(bare: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(bare, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

fn open(backend: impl StorageBackend, cache_bytes: usize) -> TestResult<RedbStorage> {
    let database = Database::builder()
        .set_cache_size(cache_bytes)
        .create_with_backend(backend)?;
    Ok(RedbStorage::new(database)?)
}

fn entry(owner: &str, received_at: SystemTime, payload: &[u8]) -> TestResult<NewArchiveEntry> {
    Ok(NewArchiveEntry {
        archive: owner.into(),
        guard: ArchiveGuard::Account(key(owner)?),
        received_at: u64::try_from(received_at.duration_since(UNIX_EPOCH)?.as_micros())?,
        peer: "peer@example.net".into(),
        meta: Box::new([]),
        payload: payload.into(),
        max_bytes: NonZeroU64::MAX,
    })
}

struct Fixture {
    storage: RedbStorage,
    retention: RetentionTimes,
    metrics: ExpiryMetrics,
    stopped: Cell<bool>,
}

impl Fixture {
    async fn new(accounts: &[&str]) -> TestResult<Self> {
        Self::on(open(InMemoryBackend::new(), 1_048_576)?, accounts).await
    }

    /// The archives of `one.example` keep an entry for one day, and those of `two.example` for ten.
    async fn on(storage: RedbStorage, accounts: &[&str]) -> TestResult<Self> {
        let accounts = accounts
            .iter()
            .map(|account| key(account))
            .collect::<TestResult<Vec<_>>>()?;
        create_accounts(&storage, &accounts.iter().collect::<Vec<_>>()).await?;
        Ok(Self {
            storage,
            retention: [
                ("one.example".into(), DAY),
                (ROOMS.into(), 2 * DAY),
                ("two.example".into(), 10 * DAY),
            ]
            .into_iter()
            .collect(),
            metrics: ExpiryMetrics::default(),
            stopped: Cell::new(false),
        })
    }

    async fn append(&self, entries: Vec<NewArchiveEntry>) -> TestResult<Vec<ArchiveId>> {
        self.storage
            .append_archive(entries)
            .await?
            .into_iter()
            .map(|outcome| match outcome {
                ArchiveAppend::Stored { id, .. } => Ok(id),
                outcome => Err(format!("not stored: {outcome:?}").into()),
            })
            .collect()
    }

    /// Stores one entry for each age, which is its time before [`now`].
    async fn store(&self, owner: &str, ages: &[Duration]) -> TestResult<Vec<ArchiveId>> {
        let entries = ages
            .iter()
            .map(|age| entry(owner, now() - *age, b"payload"));
        self.append(entries.collect::<TestResult<_>>()?).await
    }

    async fn store_old(&self, owner: &str, count: usize) -> TestResult<Vec<ArchiveId>> {
        self.store(owner, &vec![40 * DAY; count]).await
    }

    async fn delete_account(&self, owner: &str) -> TestResult {
        let mut transaction = self.storage.begin_write().await?;
        transaction.delete_account(&key(owner)?).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn pass(&self) -> Result<(), PassFailure> {
        pass(
            &self.storage,
            &self.retention,
            now(),
            &self.metrics,
            &self.stopped,
        )
        .await
    }

    async fn completed_pass(&self) -> TestResult {
        self.pass()
            .await
            .map_err(|failure| format!("{failure:?}"))?;
        Ok(())
    }

    fn samples(&self) -> TestResult<Vec<String>> {
        let mut registry = Registry::default();
        self.metrics.register(&mut registry);
        let mut output = String::new();
        encode(&mut output, &registry)?;
        Ok(output
            .lines()
            .filter(|line| !line.starts_with('#'))
            .map(Into::into)
            .collect())
    }

    fn sample(&self, series: &str) -> TestResult<u64> {
        let samples = self.samples()?;
        let value = samples
            .iter()
            .find_map(|sample| sample.strip_prefix(series)?.strip_prefix(' '));
        Ok(value.map_or(Ok(0), str::parse)?)
    }

    async fn ids(&self, owner: &str) -> TestResult<Vec<ArchiveId>> {
        archive_ids(&self.storage, owner).await
    }

    async fn stored(&self, archive: &str) -> TestResult<Option<u64>> {
        let usage = self
            .storage
            .begin_read()
            .await?
            .archive_usage(archive)
            .await?;
        Ok(usage.map(|usage| usage.entries))
    }

    /// Checks that the entries, the index and the totals of the store agree.
    async fn assert_consistent(&self, entries: u64) -> TestResult {
        let reader = self.storage.as_ref().begin_read()?;
        assert_eq!(reader.open_table(ENTRIES)?.len()?, entries);
        assert_eq!(reader.open_table(PEERS)?.len()?, entries);
        let archives = self.storage.begin_read().await?;
        let usage = archives.archives_after(None, ARCHIVES_PER_READ).await?;
        assert_eq!(
            usage.iter().map(|(_, usage)| usage.entries).sum::<u64>(),
            entries
        );
        Ok(())
    }
}

/// Resolves in the first turn of the runtime in which `reached` holds.
async fn until(reached: impl Fn() -> bool) {
    poll_fn(|context| {
        if reached() {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

const EXPIRED: &str = r#"archive_expiry_removed_entries_total{reason="expired"}"#;
const ORPHANED: &str = r#"archive_expiry_removed_entries_total{reason="orphaned"}"#;
const COMPLETED: &str = r#"archive_expiry_passes_total{outcome="completed"}"#;
const FAILED: &str = r#"archive_expiry_passes_total{outcome="failed"}"#;

#[test]
fn each_archive_loses_what_its_own_domain_does_not_keep() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        let of_alice = fixture
            .store(ALICE, &[9 * DAY, DAY + MILLI, DAY, Duration::ZERO])
            .await?;
        let of_bob = fixture
            .store(BOB, &[11 * DAY, 10 * DAY + MILLI, 10 * DAY, 2 * DAY])
            .await?;

        fixture.completed_pass().await?;
        assert_eq!(fixture.ids(ALICE).await?, of_alice[2..]);
        assert_eq!(fixture.ids(BOB).await?, of_bob[2..]);
        assert_eq!(
            fixture.samples()?,
            [format!("{EXPIRED} 4"), format!("{COMPLETED} 1")]
        );
        fixture.assert_consistent(4).await?;

        fixture.completed_pass().await?;
        assert_eq!(
            fixture.samples()?,
            [format!("{EXPIRED} 4"), format!("{COMPLETED} 2")]
        );
        fixture.assert_consistent(4).await
    })
}

#[test]
fn an_archive_of_a_domain_without_a_retention_time_keeps_thirty_days() -> TestResult {
    run_test(async {
        assert_eq!(DEFAULT_RETENTION, 30 * DAY);
        let owner = "carol@gone.example";
        let fixture = Fixture::new(&[owner]).await?;
        let ids = fixture
            .store(owner, &[30 * DAY + MILLI, 30 * DAY, 29 * DAY])
            .await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.ids(owner).await?, ids[1..]);
        Ok(())
    })
}

#[test]
fn a_clock_before_the_epoch_removes_nothing() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let first = UNIX_EPOCH + MILLI;
        fixture.append(vec![entry(ALICE, first, b"early")?]).await?;
        for now in [UNIX_EPOCH - DAY, UNIX_EPOCH, UNIX_EPOCH + DAY] {
            pass(
                &fixture.storage,
                &fixture.retention,
                now,
                &fixture.metrics,
                &fixture.stopped,
            )
            .await
            .map_err(|failure| format!("{failure:?}"))?;
            assert_eq!(fixture.stored(ALICE).await?, Some(1), "{now:?}");
        }
        Ok(())
    })
}

#[test]
fn the_archive_of_a_room_follows_its_service_and_its_record() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[]).await?;
        let mut transaction = fixture.storage.begin_write().await?;
        transaction.put_muc_room(ROOMS, "hall", b"record").await?;
        transaction.commit().await?;
        let ages = [2 * DAY + MILLI, 2 * DAY];
        let entries = ages.map(|age| {
            Ok(NewArchiveEntry {
                archive: ROOM.into(),
                guard: ArchiveGuard::MucRoom {
                    service: ROOMS.into(),
                    room: "hall".into(),
                },
                ..entry(ALICE, now() - age, b"groupchat")?
            })
        });
        let ids = fixture
            .append(entries.into_iter().collect::<TestResult<_>>()?)
            .await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.ids(ROOM).await?, ids[1..]);

        let mut transaction = fixture.storage.begin_write().await?;
        assert!(transaction.delete_muc_room(ROOMS, "hall").await?);
        transaction.commit().await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.stored(ROOM).await?, None);
        assert_eq!(
            (fixture.sample(EXPIRED)?, fixture.sample(ORPHANED)?),
            (1, 1)
        );
        Ok(())
    })
}

#[test]
fn a_large_backlog_leaves_the_store_to_other_writers_between_its_transactions() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let total = 2 * BATCH_ENTRIES.get() + 1;
        fixture.store_old(ALICE, total).await?;
        let kept = fixture.store(ALICE, &[Duration::ZERO]).await?;
        let other_writer = async {
            let mut seen = Vec::new();
            loop {
                let transaction = fixture.storage.begin_write().await?;
                let usage = transaction.archive_usage(ALICE).await?.ok_or("no usage")?;
                drop(transaction);
                let left = usize::try_from(usage.entries)? - kept.len();
                seen.push(left);
                if left == 0 {
                    return TestResult::Ok(seen);
                }
            }
        };
        let before = write_count(&fixture.storage)?;
        let (result, seen) = join(fixture.completed_pass(), other_writer).await;
        result?;
        let seen = seen?;
        assert!(
            seen.iter().any(|left| (1..total).contains(left)),
            "{seen:?}"
        );
        let all = write_count(&fixture.storage)? - before;
        assert!(all - seen.len() as u64 >= 3, "{all} {seen:?}");
        assert_eq!(fixture.ids(ALICE).await?, kept);
        assert_eq!(fixture.sample(EXPIRED)?, total as u64);
        Ok(())
    })
}

#[test]
fn a_transaction_stops_after_four_mebibytes() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let payload = vec![b'x'; 2_200_000];
        let old = now() - 2 * DAY;
        let entries = (0..3).map(|_| entry(ALICE, old, &payload));
        fixture.append(entries.collect::<TestResult<_>>()?).await?;
        let before = write_count(&fixture.storage)?;
        fixture.completed_pass().await?;
        assert!(write_count(&fixture.storage)? >= before + 2);
        assert_eq!(fixture.stored(ALICE).await?, Some(0));
        Ok(())
    })
}

/// A backend with slow parts, whose content outlives the database.
#[derive(Clone, Debug, Default)]
struct SlowBackend {
    inner: Arc<InMemoryBackend>,
    read_millis: Arc<AtomicU64>,
    sync_millis: Arc<AtomicU64>,
}

impl SlowBackend {
    fn wait(millis: &AtomicU64) {
        match millis.load(Ordering::Relaxed) {
            0 => {}
            millis => std::thread::sleep(Duration::from_millis(millis)),
        }
    }
}

impl StorageBackend for SlowBackend {
    fn len(&self) -> Result<u64, BackendError> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        Self::wait(&self.read_millis);
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        Self::wait(&self.sync_millis);
        self.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.inner.write(offset, data)
    }
}

#[test]
fn a_transaction_stops_reading_when_the_disk_is_slow() -> TestResult {
    const COUNT: usize = 24;
    run_test(async {
        let backend = SlowBackend::default();
        let storage = open(backend.clone(), 1_048_576)?;
        let fixture = Fixture::on(storage, &[ALICE]).await?;
        let old = now() - 2 * DAY;
        let payload = [b'x'; 20_000];
        let entries = (0..COUNT).map(|_| entry(ALICE, old, &payload));
        fixture.append(entries.collect::<TestResult<_>>()?).await?;
        let Fixture {
            storage,
            retention,
            metrics,
            stopped,
        } = fixture;
        drop(storage);

        let fixture = Fixture {
            storage: open(backend.clone(), 0)?,
            retention,
            metrics,
            stopped,
        };
        backend.read_millis.store(10, Ordering::Relaxed);
        let first_batch = async {
            until(|| fixture.sample(EXPIRED).is_ok_and(|removed| removed > 0)).await;
            fixture.stopped.set(true);
            TestResult::Ok(())
        };
        let (result, stopped) = join(fixture.completed_pass(), first_batch).await;
        result?;
        stopped?;
        backend.read_millis.store(0, Ordering::Relaxed);
        let removed = fixture.sample(EXPIRED)?;
        assert!((1..COUNT as u64).contains(&removed), "{removed}");
        fixture.assert_consistent(COUNT as u64 - removed).await
    })
}

#[test]
fn a_pass_leaves_the_store_free_for_as_long_as_it_uses_it() -> TestResult {
    run_test(async {
        let backend = SlowBackend::default();
        let fixture = Fixture::on(open(backend.clone(), 1_048_576)?, &[ALICE]).await?;
        fixture
            .store_old(ALICE, 2 * BATCH_ENTRIES.get() + 1)
            .await?;
        let before = write_count(&fixture.storage)?;
        let held = Duration::from_millis(40);
        backend.sync_millis.store(40, Ordering::Relaxed);
        let started = Instant::now();
        fixture.completed_pass().await?;
        let elapsed = started.elapsed();
        let transactions = u32::try_from(write_count(&fixture.storage)? - before)?;
        assert!(
            elapsed >= 2 * held * transactions,
            "{elapsed:?} for {transactions}"
        );
        Ok(())
    })
}

#[test]
fn a_pass_with_nothing_to_remove_opens_no_write_transaction() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        fixture.store(ALICE, &[DAY, Duration::ZERO]).await?;
        fixture.store_old(BOB, 2).await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.stored(BOB).await?, Some(0));
        let before = write_count(&fixture.storage)?;
        fixture.completed_pass().await?;
        assert_eq!(write_count(&fixture.storage)?, before);
        Ok(())
    })
}

#[test]
fn only_the_archive_of_an_account_that_is_gone_is_removed() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        let gone = BATCH_ENTRIES.get() + 1;
        fixture.store(ALICE, &vec![Duration::ZERO; gone]).await?;
        let of_bob = fixture.store(BOB, &[DAY, Duration::ZERO]).await?;
        fixture.delete_account(ALICE).await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(gone as u64));

        fixture.completed_pass().await?;
        assert_eq!(fixture.stored(ALICE).await?, None);
        assert_eq!(fixture.ids(BOB).await?, of_bob);
        fixture.assert_consistent(2).await?;
        assert_eq!(
            fixture.samples()?,
            [format!("{ORPHANED} {gone}"), format!("{COMPLETED} 1")]
        );
        Ok(())
    })
}

#[test]
fn an_account_without_entries_keeps_its_usage_row_until_it_is_gone() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        fixture.store_old(ALICE, 1).await?;
        for _ in 0..2 {
            fixture.completed_pass().await?;
            assert_eq!(fixture.stored(ALICE).await?, Some(0));
        }
        fixture.delete_account(ALICE).await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.stored(ALICE).await?, None);
        assert_eq!(fixture.sample(ORPHANED)?, 0);
        Ok(())
    })
}

#[test]
fn a_new_entry_gets_a_position_above_the_removed_ones() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE, BOB]).await?;
        let expired = fixture.store_old(ALICE, 2).await?[1];
        let orphaned = fixture.store(BOB, &[Duration::ZERO]).await?[0];
        fixture.delete_account(BOB).await?;
        fixture.completed_pass().await?;
        assert_eq!(fixture.stored(ALICE).await?, Some(0));
        create_accounts(&fixture.storage, &[&key(BOB)?]).await?;
        for (owner, removed) in [(ALICE, expired), (BOB, orphaned)] {
            let next = fixture.store(owner, &[300 * DAY]).await?[0];
            assert!(next.position() > removed.position(), "{owner}");
        }
        Ok(())
    })
}

#[test]
fn a_pass_visits_more_archives_than_one_read_returns() -> TestResult {
    run_test(async {
        for count in [ARCHIVES_PER_READ.get(), 2 * ARCHIVES_PER_READ.get() + 1] {
            let names = (0..count)
                .map(|index| format!("user{index:04}@one.example"))
                .collect::<Vec<_>>();
            let fixture =
                Fixture::new(&names.iter().map(String::as_str).collect::<Vec<_>>()).await?;
            let mut entries = Vec::new();
            for name in &names {
                entries.push(entry(name, now() - 2 * DAY, b"expired")?);
                entries.push(entry(name, now(), b"kept")?);
            }
            fixture.append(entries).await?;
            fixture.completed_pass().await?;
            assert_eq!(fixture.sample(EXPIRED)?, count as u64);
            for name in &names {
                assert_eq!(fixture.stored(name).await?, Some(1), "{name}");
            }
        }
        Ok(())
    })
}

impl Fixture {
    /// A pass that has read what to remove from Alice's archive, so that a test can change the store before it writes.
    async fn found(&self) -> TestResult<(Pass<'_, RedbStorage>, Removal)> {
        let pass = Pass {
            storage: &self.storage,
            retention: &self.retention,
            now: now(),
            metrics: &self.metrics,
            stopped: &self.stopped,
            removed: 0,
        };
        let guard = ArchiveGuard::Account(key(ALICE)?);
        let removal = pass.find_removal(ALICE, &guard).await?;
        Ok((pass, removal.ok_or("nothing to remove")?))
    }
}

#[test]
fn an_account_created_again_after_the_read_keeps_its_entries() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        fixture.store(ALICE, &[3 * DAY, Duration::ZERO]).await?;
        fixture.delete_account(ALICE).await?;
        let (mut pass, removal) = fixture.found().await?;
        create_accounts(&fixture.storage, &[&key(ALICE)?]).await?;
        let ids = fixture.store(ALICE, &[2 * DAY, Duration::ZERO]).await?;
        assert!(matches!(removal, Removal::Orphaned));
        pass.remove(ALICE, removal).await?;
        assert_eq!(fixture.ids(ALICE).await?, ids);
        assert!(fixture.samples()?.is_empty());
        Ok(())
    })
}

#[test]
fn an_account_created_again_between_two_transactions_keeps_its_entries() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        let total = 3 * BATCH_ENTRIES.get();
        fixture.store_old(ALICE, total).await?;
        fixture.delete_account(ALICE).await?;
        let created_again = async {
            until(|| fixture.sample(ORPHANED).is_ok_and(|removed| removed > 0)).await;
            create_accounts(&fixture.storage, &[&key(ALICE)?]).await?;
            fixture.store(ALICE, &[Duration::ZERO; 2]).await
        };
        let (result, ids) = join(fixture.completed_pass(), created_again).await;
        result?;
        assert_eq!(fixture.ids(ALICE).await?, ids?);
        let removed = fixture.sample(ORPHANED)?;
        assert!(removed < total as u64, "the account came back too late");
        fixture.assert_consistent(2).await
    })
}

#[test]
fn an_entry_stored_after_the_read_is_not_removed() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        fixture.store_old(ALICE, 2).await?;
        let (mut pass, removal) = fixture.found().await?;
        let ids = fixture.store(ALICE, &[DAY, Duration::ZERO]).await?;
        pass.remove(ALICE, removal).await?;
        assert_eq!(fixture.ids(ALICE).await?, ids);
        Ok(())
    })
}

#[test]
fn an_archive_emptied_after_the_read_is_left_alone() -> TestResult {
    run_test(async {
        let fixture = Fixture::new(&[ALICE]).await?;
        fixture.store_old(ALICE, 2).await?;
        let (mut pass, removal) = fixture.found().await?;
        let mut transaction = fixture.storage.begin_write().await?;
        transaction.clear_archive(ALICE).await?;
        transaction.commit().await?;
        pass.remove(ALICE, removal).await?;
        assert_eq!(fixture.stored(ALICE).await?, None);
        assert!(fixture.samples()?.is_empty());
        Ok(())
    })
}
