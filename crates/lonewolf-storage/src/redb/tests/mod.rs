// SPDX-License-Identifier: Apache-2.0

use crate::roster::RosterQuota;

mod appends;
mod backend;
mod snapshots;

use std::error::Error;
use std::fs;
use std::num::NonZeroUsize;
use std::os::unix::fs::PermissionsExt;
use std::sync::mpsc;
use std::thread;

use ::redb::backends::InMemoryBackend;
use ::redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, StorageBackend,
    TableDefinition, TableHandle,
};
use futures_executor::block_on;
use lonewolf_auth::scram::{ScramCredentials, ScramHash, ScramVerifier};

use self::backend::{FailingSyncBackend, ObservedBackend};
use super::initialize;
use crate::account::redb::{ACCOUNTS, DECOY_SECRET, DECOY_SECRET_KEY};
use crate::account::{AccountReads, AccountWrites};
use crate::archive::redb::{
    DELETED_FLOOR as ARCHIVE_DELETED_FLOOR, ENTRIES as ARCHIVE_ENTRIES, PEERS as ARCHIVE_PEERS,
    USAGE as ARCHIVE_USAGE,
};
use crate::blocking::redb::ITEMS as BLOCKLIST_ITEMS;
use crate::muc::redb::{MUC_AFFILIATIONS, MUC_ROOMS};
use crate::offline::redb::{DELETED_SEQUENCE_FLOOR, MESSAGES, SEQUENCES};
use crate::offline::{OfflineReads, OfflineWrites};
use crate::private::redb::ELEMENTS;
use crate::private::{PrivateXmlChange, PrivateXmlQuota, PrivateXmlReads, PrivateXmlWrites};
use crate::pubsub::redb::{
    ITEM_ORDER as PUBSUB_ITEM_ORDER, ITEMS as PUBSUB_ITEMS, NODES as PUBSUB_NODES,
    SERVICES as PUBSUB_SERVICES, SUBSCRIBERS as PUBSUB_SUBSCRIBERS,
    SUBSCRIPTIONS as PUBSUB_SUBSCRIPTIONS,
};
use crate::roster::redb::{APPROVALS, ITEMS, PENDING, VERSIONS};
use crate::roster::{RosterReads, RosterSubscription, RosterWrites, SubscriptionState};
use crate::tests::{
    TIMEOUT, TestResult, assert_scram, assert_storage_error, assert_verifier, credentials,
    decoy_salt, item, item_with_subscription, jid, key, new_account, pending, poll, read, verifier,
    write,
};
use crate::vcard::redb::VCARDS;
use crate::vcard::{VCardQuota, VCardReads, VCardWrites};
use crate::{RedbStorage, Storage, StorageErrorKind, WriteTransaction};

const METADATA: TableDefinition<&str, u32> = TableDefinition::new("lonewolf_metadata");

pub(crate) fn storage() -> TestResult<RedbStorage> {
    Ok(RedbStorage::new(database(
        InMemoryBackend::new(),
        1024 * 1024,
    )?)?)
}

pub(crate) fn observed_storage() -> TestResult<(RedbStorage, ObservedBackend)> {
    let backend = ObservedBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
    Ok((storage, backend))
}

pub(crate) fn failing_storage() -> TestResult<(RedbStorage, FailingSyncBackend)> {
    let backend = FailingSyncBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
    Ok((storage, backend))
}

fn database(
    backend: impl StorageBackend,
    cache_size: usize,
) -> Result<Database, ::redb::DatabaseError> {
    Database::builder()
        .set_cache_size(cache_size)
        .create_with_backend(backend)
}

fn assert_worker_threads(backend: &ObservedBackend) {
    let threads = backend.take_threads();
    assert!(!threads.is_empty());
    assert!(threads.iter().all(|id| *id != thread::current().id()));
}

crate::tests::storage_contract_tests!(storage);

#[test]
fn fresh_database_initializes_all_tables() -> TestResult {
    let database = database(InMemoryBackend::new(), 1024 * 1024)?;
    assert_eq!(database.begin_read()?.list_tables()?.count(), 0);

    let storage = RedbStorage::new(database)?;
    let transaction = storage.as_ref().begin_read()?;
    let tables: Vec<_> = transaction.list_tables()?.collect();
    assert_eq!(tables.len(), 24);
    for expected in [
        ACCOUNTS.name(),
        DECOY_SECRET.name(),
        ITEMS.name(),
        APPROVALS.name(),
        PENDING.name(),
        VERSIONS.name(),
        MESSAGES.name(),
        SEQUENCES.name(),
        DELETED_SEQUENCE_FLOOR.name(),
        VCARDS.name(),
        ELEMENTS.name(),
        BLOCKLIST_ITEMS.name(),
        MUC_ROOMS.name(),
        MUC_AFFILIATIONS.name(),
        PUBSUB_NODES.name(),
        PUBSUB_ITEMS.name(),
        PUBSUB_ITEM_ORDER.name(),
        PUBSUB_SUBSCRIPTIONS.name(),
        PUBSUB_SUBSCRIBERS.name(),
        PUBSUB_SERVICES.name(),
        ARCHIVE_ENTRIES.name(),
        ARCHIVE_PEERS.name(),
        ARCHIVE_USAGE.name(),
        ARCHIVE_DELETED_FLOOR.name(),
    ] {
        assert!(
            tables.iter().any(|table| table.name() == expected),
            "missing table {expected}"
        );
    }
    assert_eq!(
        transaction
            .open_table(DECOY_SECRET)?
            .get(DECOY_SECRET_KEY)?
            .ok_or("missing decoy secret")?
            .value()
            .len(),
        32
    );
    Ok(())
}

#[test]
fn opening_a_database_without_blocklists_adds_an_empty_table_and_preserves_accounts() -> TestResult
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let owner = key("alice@example.com")?;
    let storage = RedbStorage::open(&path)?;
    let account = new_account(owner.as_str(), 10)?;
    block_on(write(&storage, async |tx| tx.create_account(account).await))?;

    let existing_tables = [
        ACCOUNTS.name(),
        DECOY_SECRET.name(),
        ITEMS.name(),
        APPROVALS.name(),
        PENDING.name(),
        VERSIONS.name(),
        MESSAGES.name(),
        SEQUENCES.name(),
        DELETED_SEQUENCE_FLOOR.name(),
        VCARDS.name(),
        ELEMENTS.name(),
        MUC_ROOMS.name(),
        MUC_AFFILIATIONS.name(),
        PUBSUB_NODES.name(),
        PUBSUB_ITEMS.name(),
        PUBSUB_ITEM_ORDER.name(),
        PUBSUB_SUBSCRIPTIONS.name(),
        PUBSUB_SUBSCRIBERS.name(),
        PUBSUB_SERVICES.name(),
        ARCHIVE_ENTRIES.name(),
        ARCHIVE_PEERS.name(),
        ARCHIVE_USAGE.name(),
        ARCHIVE_DELETED_FLOOR.name(),
    ];
    let transaction = storage.as_ref().begin_write()?;
    for table in transaction.list_tables()? {
        if !existing_tables.contains(&table.name()) {
            transaction.delete_table(table)?;
        }
    }
    transaction.commit()?;
    let account_record = |storage: &RedbStorage| -> TestResult<Vec<u8>> {
        Ok(storage
            .as_ref()
            .begin_read()?
            .open_table(ACCOUNTS)?
            .get(owner.as_str())?
            .ok_or("missing account")?
            .value()
            .to_vec())
    };
    let before = account_record(&storage)?;
    drop(storage);

    let reopened = RedbStorage::open(&path)?;
    assert_eq!(account_record(&reopened)?, before);
    let reader = reopened.as_ref().begin_read()?;
    let mut added = reader
        .list_tables()?
        .filter(|table| !existing_tables.contains(&table.name()));
    let table = added.next().ok_or("missing blocklist table")?;
    assert!(reader.open_untyped_table(table)?.is_empty()?);
    assert!(added.next().is_none());
    Ok(())
}

#[test]
fn unknown_tables_are_left_untouched() -> TestResult {
    let storage = storage()?;
    let before = decoy_salt(storage.scram_decoy())?;
    let transaction = storage.as_ref().begin_write()?;
    transaction
        .open_table(METADATA)?
        .insert("accounts_schema", 1)?;
    transaction.commit()?;

    let reinitialized = initialize(storage.as_ref())?;
    assert_eq!(decoy_salt(&reinitialized)?, before);
    let transaction = storage.as_ref().begin_read()?;
    assert_eq!(transaction.list_tables()?.count(), 25);
    assert_eq!(
        transaction
            .open_table(METADATA)?
            .get("accounts_schema")?
            .ok_or("missing metadata")?
            .value(),
        1
    );
    Ok(())
}

#[test]
fn existing_database_gains_offline_tables_without_changing_accounts() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let storage = RedbStorage::open(&path)?;
    let owner = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    let decoy = decoy_salt(storage.scram_decoy())?;
    block_on(write(&storage, async |tx| tx.create_account(account).await))?;
    let transaction = storage.as_ref().begin_write()?;
    assert!(transaction.delete_table(MESSAGES)?);
    assert!(transaction.delete_table(SEQUENCES)?);
    assert!(transaction.delete_table(DELETED_SEQUENCE_FLOOR)?);
    transaction.commit()?;
    drop(storage);

    let storage = RedbStorage::open(&path)?;
    assert_eq!(decoy_salt(storage.scram_decoy())?, decoy);
    block_on(async {
        let reader = storage.begin_read().await?;
        assert!(reader.account(&owner).await?.is_some());
        assert_scram(reader.scram(&owner, ScramHash::Sha1).await?, 10)?;
        assert_scram(reader.scram(&owner, ScramHash::Sha256).await?, 13)?;
        assert!(reader.offline_messages(&owner).await?.is_empty());
        assert_eq!(reader.offline_count(&owner).await?, 0);
        Ok::<_, Box<dyn Error>>(())
    })?;
    let reader = storage.as_ref().begin_read()?;
    assert_eq!(reader.list_tables()?.count(), 24);
    reader.open_table(MESSAGES)?;
    reader.open_table(SEQUENCES)?;
    reader.open_table(DELETED_SEQUENCE_FLOOR)?;
    Ok(())
}

#[test]
fn missing_decoy_table_is_rejected_for_an_empty_account_store() -> TestResult {
    let database = database(InMemoryBackend::new(), 1024 * 1024)?;
    let transaction = database.begin_write()?;
    transaction.open_table(ACCOUNTS)?;
    transaction.commit()?;

    assert_storage_error(initialize(&database), StorageErrorKind::CorruptData);
    let transaction = database.begin_read()?;
    assert_eq!(transaction.list_tables()?.count(), 1);
    assert!(transaction.open_table(ACCOUNTS)?.is_empty()?);
    drop(transaction);
    assert_storage_error(RedbStorage::new(database), StorageErrorKind::CorruptData);
    Ok(())
}

#[test]
fn missing_decoy_table_with_accounts_is_rejected() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    block_on(write(&storage, async |tx| tx.create_account(account).await))?;
    let transaction = storage.as_ref().begin_write()?;
    transaction.delete_table(DECOY_SECRET)?;
    transaction.commit()?;
    storage.forget_shared_snapshot();

    assert_storage_error(initialize(storage.as_ref()), StorageErrorKind::CorruptData);
    let transaction = storage.as_ref().begin_read()?;
    assert!(
        !transaction
            .list_tables()?
            .any(|table| table.name() == DECOY_SECRET.name())
    );
    drop(transaction);
    assert!(block_on(read(&storage, async |tx| tx.account(&alice).await))?.is_some());
    Ok(())
}

#[test]
fn missing_accounts_table_with_decoy_secret_is_rejected() -> TestResult {
    let storage = storage()?;
    let transaction = storage.as_ref().begin_write()?;
    transaction.delete_table(ACCOUNTS)?;
    transaction.commit()?;

    assert_storage_error(initialize(storage.as_ref()), StorageErrorKind::CorruptData);
    let transaction = storage.as_ref().begin_read()?;
    assert!(
        !transaction
            .list_tables()?
            .any(|table| table.name() == ACCOUNTS.name())
    );
    assert!(
        transaction
            .open_table(DECOY_SECRET)?
            .get(DECOY_SECRET_KEY)?
            .is_some()
    );
    Ok(())
}

#[test]
fn missing_or_invalid_persisted_decoy_secret_is_not_replaced() -> TestResult {
    for value in [None, Some(&[7][..]), Some(&[9; 32][..])] {
        let storage = storage()?;
        let transaction = storage.as_ref().begin_write()?;
        {
            let mut table = transaction.open_table(DECOY_SECRET)?;
            match value {
                Some(bytes) => {
                    table.insert(DECOY_SECRET_KEY, bytes)?;
                }
                None => {
                    table.remove(DECOY_SECRET_KEY)?;
                }
            }
            if value.is_some_and(|bytes| bytes.len() == 32) {
                table.insert("extra", &[1][..])?;
            }
        }
        transaction.commit()?;

        assert_storage_error(initialize(storage.as_ref()), StorageErrorKind::CorruptData);
        let transaction = storage.as_ref().begin_read()?;
        let table = transaction.open_table(DECOY_SECRET)?;
        assert_eq!(
            table
                .get(DECOY_SECRET_KEY)?
                .map(|stored| stored.value().to_vec()),
            value.map(<[u8]>::to_vec)
        );
    }
    Ok(())
}

#[test]
fn decoy_secret_survives_reopening_and_differs_between_databases() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("lonewolf.redb");
    let initial = decoy_salt(RedbStorage::open(&path)?.scram_decoy())?;
    assert_eq!(
        decoy_salt(RedbStorage::open(&path)?.scram_decoy())?,
        initial
    );
    assert_ne!(
        decoy_salt(RedbStorage::open(directory.path().join("other.redb"))?.scram_decoy())?,
        initial
    );
    Ok(())
}

#[test]
fn committed_state_survives_reopening() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("lonewolf.redb");
    let alice = key("alice@example.com")?;
    let other = key("alice@example.org")?;
    let deleted = key("deleted@example.com")?;
    let bob = item_with_subscription(
        "bob@example.com",
        Some("Bob"),
        &["Friends"],
        RosterSubscription {
            state: SubscriptionState::Both,
            pending_out: false,
            approved: true,
        },
    )?;
    let request = pending("bob@example.com", b"<presence/>")?;
    {
        let storage = RedbStorage::open(&path)?;
        block_on(async {
            let mut writer = storage.begin_write().await?;
            for input in [
                "alice@example.com",
                "alice@example.org",
                "deleted@example.com",
            ] {
                writer.create_account(new_account(input, 10)?).await?;
            }
            writer
                .replace_credentials(
                    &alice,
                    ScramCredentials::new(ScramVerifier::Sha256(verifier(20))),
                )
                .await?;
            writer.delete_account(&deleted).await?;
            writer
                .replace_vcard(&alice, "persisted vCard", VCardQuota::default())
                .await?;
            writer
                .put_roster_item(&alice, &bob, RosterQuota::default())
                .await?;
            writer
                .put_pending_request(&alice, request.clone(), std::num::NonZeroUsize::MAX)
                .await?;
            writer.commit().await?;
            Ok::<(), Box<dyn Error>>(())
        })?;
    }

    let storage = RedbStorage::open(&path)?;
    block_on(async {
        let reader = storage.begin_read().await?;
        assert_eq!(
            reader.account(&alice).await?.ok_or("missing account")?.key,
            alice
        );
        assert!(reader.scram(&alice, ScramHash::Sha1).await?.is_none());
        assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, 20)?;
        assert!(reader.account(&deleted).await?.is_none());
        assert_eq!(
            reader
                .vcard(&alice)
                .await?
                .ok_or("missing vCard")?
                .xml
                .as_ref(),
            "persisted vCard"
        );
        for hash in [ScramHash::Sha1, ScramHash::Sha256] {
            assert!(reader.scram(&deleted, hash).await?.is_none());
            assert!(reader.scram(&other, hash).await?.is_some());
        }
        let snapshot = reader.roster(&alice, RosterQuota::default()).await?;
        assert_eq!(snapshot.version.get(), 1);
        assert_eq!(snapshot.items, [bob]);
        assert_eq!(reader.pending_requests(&alice).await?, [request]);
        Ok(())
    })
}

#[test]
fn opening_a_locked_database_reports_unavailable() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("lonewolf.redb");
    let _storage = RedbStorage::open(&path)?;
    assert_storage_error(RedbStorage::open(&path), StorageErrorKind::Unavailable);
    Ok(())
}

#[test]
fn new_database_files_are_private_to_the_owner() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("lonewolf.redb");
    let _storage = RedbStorage::open(&path)?;
    assert_eq!(fs::metadata(path)?.permissions().mode() & 0o077, 0);
    Ok(())
}

#[test]
fn commit_failure_reports_unknown_outcome_and_recovers_a_complete_record() -> TestResult {
    let backend = FailingSyncBackend::default();
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    {
        let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
        block_on(async {
            write(&storage, async |tx| tx.create_account(account).await).await?;
            let mut writer = storage.begin_write().await?;
            writer.replace_credentials(&alice, credentials(20)).await?;
            backend.fail_next_sync();
            assert_storage_error(writer.commit().await, StorageErrorKind::CommitUnknown);
            Ok::<(), Box<dyn Error>>(())
        })?;
    }

    let storage = RedbStorage::new(database(backend, 1024 * 1024)?)?;
    block_on(async {
        let reader = storage.begin_read().await?;
        let Some(ScramVerifier::Sha1(value)) = reader.scram(&alice, ScramHash::Sha1).await? else {
            return Err("lost account during failed commit".into());
        };
        let marker = value.salt()[0];
        assert!(matches!(marker, 10 | 20));
        assert_verifier(&value, marker);
        assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, marker + 3)?;
        Ok(())
    })
}

#[test]
fn failed_deletion_commit_recovers_either_the_complete_account_or_its_absence() -> TestResult {
    let backend = FailingSyncBackend::default();
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    {
        let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
        block_on(async {
            write(&storage, async |tx| tx.create_account(account).await).await?;
            let mut writer = storage.begin_write().await?;
            writer.delete_account(&alice).await?;
            backend.fail_next_sync();
            assert_storage_error(writer.commit().await, StorageErrorKind::CommitUnknown);
            Ok::<(), Box<dyn Error>>(())
        })?;
    }

    let storage = RedbStorage::new(database(backend, 1024 * 1024)?)?;
    block_on(async {
        let reader = storage.begin_read().await?;
        if reader.account(&alice).await?.is_some() {
            assert_scram(reader.scram(&alice, ScramHash::Sha1).await?, 10)?;
            assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, 13)?;
        } else {
            for hash in [ScramHash::Sha1, ScramHash::Sha256] {
                assert!(reader.scram(&alice, hash).await?.is_none());
            }
        }
        Ok(())
    })
}

#[test]
fn all_operations_do_database_io_off_the_callers_thread() -> TestResult {
    let backend = ObservedBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 0)?)?;
    let alice = key("alice@example.com")?;
    let bob = jid("bob@example.com")?;
    backend.take_threads();
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_account(new_account("alice@example.com", 10)?)
            .await?;
        assert_worker_threads(&backend);
        assert!(writer.account(&alice).await?.is_some());
        assert_worker_threads(&backend);
        assert_scram(writer.scram(&alice, ScramHash::Sha256).await?, 13)?;
        assert_worker_threads(&backend);
        writer.replace_credentials(&alice, credentials(20)).await?;
        assert_worker_threads(&backend);
        writer
            .replace_vcard(&alice, "worker vCard", VCardQuota::default())
            .await?;
        assert_worker_threads(&backend);
        assert!(writer.vcard(&alice).await?.is_some());
        assert_worker_threads(&backend);
        writer
            .update_private_xml(
                &alice,
                &[PrivateXmlChange {
                    namespace: "urn:worker",
                    name: "worker",
                    xml: Some("worker private XML"),
                }],
                PrivateXmlQuota::default(),
            )
            .await?;
        assert_worker_threads(&backend);
        assert!(
            writer
                .private_xml(&alice, "urn:worker", "worker")
                .await?
                .is_some()
        );
        assert_worker_threads(&backend);
        assert_eq!(
            writer.accounts_after(None, NonZeroUsize::MAX).await?.len(),
            1
        );
        assert_worker_threads(&backend);
        writer
            .put_roster_item(
                &alice,
                &item("bob@example.com", None, &[])?,
                RosterQuota::default(),
            )
            .await?;
        assert_worker_threads(&backend);
        writer
            .put_pending_request(
                &alice,
                pending("bob@example.com", b"<presence/>")?,
                std::num::NonZeroUsize::MAX,
            )
            .await?;
        assert_worker_threads(&backend);
        assert_eq!(
            writer
                .roster(&alice, RosterQuota::default())
                .await?
                .items
                .len(),
            1
        );
        assert_worker_threads(&backend);
        assert!(
            writer
                .roster_item(&alice, &bob, RosterQuota::default())
                .await?
                .is_some()
        );
        assert_worker_threads(&backend);
        assert_eq!(writer.pending_requests(&alice).await?.len(), 1);
        assert_worker_threads(&backend);
        assert!(writer.pending_request(&alice, &bob).await?.is_some());
        assert_worker_threads(&backend);
        writer.commit().await?;
        assert_worker_threads(&backend);

        let reader = storage.begin_read().await?;
        assert!(reader.account(&alice).await?.is_some());
        assert_worker_threads(&backend);
        assert!(reader.vcard(&alice).await?.is_some());
        assert_worker_threads(&backend);
        assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, 23)?;
        assert_worker_threads(&backend);
        assert_eq!(
            reader.accounts_after(None, NonZeroUsize::MAX).await?.len(),
            1
        );
        assert_worker_threads(&backend);
        assert_eq!(
            reader
                .roster(&alice, RosterQuota::default())
                .await?
                .items
                .len(),
            1
        );
        assert_worker_threads(&backend);
        assert!(
            reader
                .roster_item(&alice, &bob, RosterQuota::default())
                .await?
                .is_some()
        );
        assert_worker_threads(&backend);
        assert_eq!(reader.pending_requests(&alice).await?.len(), 1);
        assert_worker_threads(&backend);
        assert!(reader.pending_request(&alice, &bob).await?.is_some());
        assert_worker_threads(&backend);
        drop(reader);

        let mut writer = storage.begin_write().await?;
        assert!(writer.remove_pending_request(&alice, &bob).await?);
        assert_worker_threads(&backend);
        assert!(writer.remove_roster_item(&alice, &bob).await?.is_some());
        assert_worker_threads(&backend);
        writer.clear_roster(&alice).await?;
        assert_worker_threads(&backend);
        writer.delete_account(&alice).await?;
        assert_worker_threads(&backend);
        writer.delete_vcard(&alice).await?;
        assert_worker_threads(&backend);
        writer.clear_private_xml(&alice).await?;
        assert_worker_threads(&backend);
        writer.commit().await?;
        assert_worker_threads(&backend);
        Ok(())
    })
}

#[test]
fn only_operations_that_can_store_something_count_as_changes() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    let bob = jid("bob@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    block_on(async {
        write(&storage, async |tx| tx.create_account(account).await).await?;

        let mut writer = storage.begin_write().await?;
        assert!(writer.account(&alice).await?.is_some());
        assert!(!writer.pending_request_exists(&alice, &bob).await?);
        assert!(!writer.remove_pending_request(&alice, &bob).await?);
        assert!(!writer.has_changes());
        writer
            .put_pending_request(
                &alice,
                pending("bob@example.com", b"<presence/>")?,
                NonZeroUsize::MIN,
            )
            .await?;
        assert!(writer.has_changes());
        writer.commit().await?;

        let mut writer = storage.begin_write().await?;
        assert!(!writer.has_changes());
        assert!(writer.remove_pending_request(&alice, &bob).await?);
        assert!(writer.has_changes());
        Ok(())
    })
}

#[test]
fn full_read_capacity_does_not_block_a_writer() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    block_on(async {
        let reader = storage.begin_read().await?;
        let mut blocked = Vec::with_capacity(32);
        for _ in 0..32 {
            let (entered, started) = mpsc::channel();
            let (release, gate) = mpsc::channel();
            let mut operation = Box::pin(reader.inner().read(move |_| {
                let _ = entered.send(());
                gate.recv_timeout(TIMEOUT)
            }));
            assert!(poll(operation.as_mut()).is_pending());
            started.recv_timeout(TIMEOUT)?;
            blocked.push((operation, release));
        }
        let mut waiting = Box::pin(reader.inner().read(|_| 42));
        assert!(poll(waiting.as_mut()).is_pending());

        write(&storage, async |tx| tx.create_account(account).await).await?;

        for (operation, release) in blocked {
            release.send(())?;
            operation.await?;
        }
        assert_eq!(waiting.await, 42);
        assert!(reader.account(&alice).await?.is_none());
        Ok(())
    })
}

#[test]
fn full_read_capacity_does_not_block_opening_a_snapshot() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    block_on(async {
        let busy = storage.begin_read().await?;
        let mut blocked = Vec::with_capacity(32);
        for _ in 0..32 {
            let (entered, started) = mpsc::channel();
            let (release, gate) = mpsc::channel();
            let mut operation = Box::pin(busy.inner().read(move |_| {
                let _ = entered.send(());
                gate.recv_timeout(TIMEOUT)
            }));
            assert!(poll(operation.as_mut()).is_pending());
            started.recv_timeout(TIMEOUT)?;
            blocked.push((operation, release));
        }

        let snapshot = storage.begin_read().await?;
        write(&storage, async |tx| tx.create_account(account).await).await?;

        for (operation, release) in blocked {
            release.send(())?;
            operation.await?;
        }
        assert!(snapshot.account(&alice).await?.is_none());
        Ok(())
    })
}

#[test]
fn a_committing_writer_and_queued_writers_do_not_block_reads() -> TestResult {
    let backend = ObservedBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
    let existing = key("existing@example.com")?;
    let new = key("new@example.com")?;
    let existing_account = new_account("existing@example.com", 10)?;
    let new_account = new_account("new@example.com", 20)?;
    block_on(async {
        write(&storage, async |tx| {
            tx.create_account(existing_account).await
        })
        .await?;
        let mut writer = storage.begin_write().await?;
        writer.create_account(new_account).await?;
        let (entered, release) = backend.block_next_sync();
        let mut commit = Box::pin(writer.commit());
        assert!(poll(commit.as_mut()).is_pending());
        entered.recv_timeout(TIMEOUT)?;

        let mut waiting = Vec::with_capacity(32);
        for _ in 0..32 {
            let mut queued = Box::pin(storage.begin_write());
            assert!(poll(queued.as_mut()).is_pending());
            waiting.push(queued);
        }
        let reader = storage.begin_read().await?;
        assert!(reader.account(&existing).await?.is_some());
        assert_scram(reader.scram(&existing, ScramHash::Sha256).await?, 13)?;
        assert!(reader.account(&new).await?.is_none());
        drop(reader);

        release.send(())?;
        commit.await?;
        for queued in waiting {
            let mut writer = queued.await?;
            writer
                .replace_credentials(&existing, credentials(30))
                .await?;
            writer.commit().await?;
        }
        let reader = storage.begin_read().await?;
        assert!(reader.account(&new).await?.is_some());
        assert_scram(reader.scram(&existing, ScramHash::Sha256).await?, 33)?;
        Ok(())
    })
}

#[test]
fn a_blocked_writer_does_not_block_writes_to_another_database() -> TestResult {
    let backend = ObservedBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
    let independent = self::storage()?;
    let account = new_account("alice@example.com", 10)?;
    let other = new_account("alice@example.com", 20)?;
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_account(account).await?;
        let (entered, release) = backend.block_next_sync();
        let mut commit = Box::pin(writer.commit());
        assert!(poll(commit.as_mut()).is_pending());
        entered.recv_timeout(TIMEOUT)?;

        write(&independent, async |tx| tx.create_account(other).await).await?;
        release.send(())?;
        commit.await?;
        Ok(())
    })
}

#[test]
fn cancelling_a_submitted_commit_still_persists_the_write() -> TestResult {
    let backend = ObservedBackend::default();
    let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
    let alice = key("alice@example.com")?;
    let next = key("next@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    let next_account = new_account("next@example.com", 20)?;
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer.create_account(account).await?;
        let (entered, release) = backend.block_next_sync();
        let mut commit = Box::pin(writer.commit());
        assert!(poll(commit.as_mut()).is_pending());
        entered.recv_timeout(TIMEOUT)?;
        drop(commit);
        release.send(())?;

        write(&storage, async |tx| tx.create_account(next_account).await).await?;
        let reader = storage.begin_read().await?;
        assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, 13)?;
        assert!(reader.account(&next).await?.is_some());
        Ok(())
    })
}

#[test]
fn commit_fails_while_a_cancelled_operation_still_holds_the_transaction() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    let account = new_account("alice@example.com", 10)?;
    block_on(async {
        let writer = storage.begin_write().await?;
        let (entered, started) = mpsc::channel();
        let (release, gate) = mpsc::channel();
        let mut blocked = Box::pin(writer.inner().run(move |_| {
            let _ = entered.send(());
            gate.recv_timeout(TIMEOUT)
        }));
        assert!(poll(blocked.as_mut()).is_pending());
        started.recv_timeout(TIMEOUT)?;
        drop(blocked);

        assert_storage_error(writer.commit().await, StorageErrorKind::Other);
        release.send(())?;
        write(&storage, async |tx| tx.create_account(account).await).await?;
        assert!(
            read(&storage, async |tx| tx.account(&alice).await)
                .await?
                .is_some()
        );
        Ok(())
    })
}

#[test]
fn pending_limit_serializes_simultaneous_writers() -> TestResult {
    let storage = storage()?;
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_account(new_account("alice@example.com", 10)?)
            .await?;
        writer.commit().await?;
        TestResult::Ok(())
    })?;
    let barrier = std::sync::Barrier::new(2);
    thread::scope(|scope| -> TestResult {
        let mut writers = Vec::new();
        for sender in ["bob@example.com", "carol@example.com"] {
            let storage = storage.clone();
            let barrier = &barrier;
            writers.push(scope.spawn(move || -> Result<bool, String> {
                let alice = key("alice@example.com").map_err(|error| error.to_string())?;
                let request = pending(sender, b"request").map_err(|error| error.to_string())?;
                barrier.wait();
                block_on(async {
                    let mut writer = storage
                        .begin_write()
                        .await
                        .map_err(|error| error.to_string())?;
                    match writer
                        .put_pending_request(&alice, request, NonZeroUsize::MIN)
                        .await
                    {
                        Ok(()) => {
                            writer.commit().await.map_err(|error| error.to_string())?;
                            Ok(true)
                        }
                        Err(crate::roster::RosterError::PendingLimitExceeded) => Ok(false),
                        Err(error) => Err(error.to_string()),
                    }
                })
            }));
        }
        let admitted = writers
            .into_iter()
            .map(|writer| writer.join().map_err(|_| "writer panicked")?)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(admitted.iter().filter(|admitted| **admitted).count(), 1);
        Ok(())
    })?;
    block_on(async {
        assert_eq!(
            storage
                .begin_read()
                .await?
                .pending_requests(&key("alice@example.com")?)
                .await?
                .len(),
            1
        );
        TestResult::Ok(())
    })?;
    Ok(())
}

#[test]
fn reopened_pending_queue_preserves_rows_above_a_lower_limit() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("pending.redb");
    let alice = key("alice@example.com")?;
    {
        let storage = RedbStorage::open(&path)?;
        block_on(async {
            let mut writer = storage.begin_write().await?;
            writer
                .create_account(new_account("alice@example.com", 10)?)
                .await?;
            for sender in ["bob@example.com", "carol@example.com", "dave@example.com"] {
                writer
                    .put_pending_request(
                        &alice,
                        pending(sender, sender.as_bytes())?,
                        NonZeroUsize::MAX,
                    )
                    .await?;
            }
            writer.commit().await?;
            TestResult::Ok(())
        })?;
    }
    let storage = RedbStorage::open(&path)?;
    block_on(async {
        let cap = NonZeroUsize::new(2).ok_or("invalid cap")?;
        let mut writer = storage.begin_write().await?;
        assert_eq!(writer.pending_requests(&alice).await?.len(), 3);
        writer
            .put_pending_request(&alice, pending("bob@example.com", b"updated")?, cap)
            .await?;
        assert!(matches!(
            writer
                .put_pending_request(&alice, pending("erin@example.com", b"new")?, cap)
                .await,
            Err(crate::roster::RosterError::PendingLimitExceeded)
        ));
        assert_eq!(
            writer.pending_requests(&alice).await?,
            [
                pending("bob@example.com", b"updated")?,
                pending("carol@example.com", b"carol@example.com")?,
                pending("dave@example.com", b"dave@example.com")?
            ]
        );
        writer
            .remove_pending_request(&alice, &jid("bob@example.com")?)
            .await?;
        assert!(matches!(
            writer
                .put_pending_request(&alice, pending("erin@example.com", b"new")?, cap)
                .await,
            Err(crate::roster::RosterError::PendingLimitExceeded)
        ));
        writer
            .remove_pending_request(&alice, &jid("carol@example.com")?)
            .await?;
        writer
            .put_pending_request(&alice, pending("erin@example.com", b"new")?, cap)
            .await?;
        writer.commit().await?;
        assert_eq!(
            storage.begin_read().await?.pending_requests(&alice).await?,
            [
                pending("dave@example.com", b"dave@example.com")?,
                pending("erin@example.com", b"new")?
            ]
        );
        TestResult::Ok(())
    })
}

#[test]
fn existing_database_gains_only_an_empty_vcard_table_without_rewriting_other_rows() -> TestResult {
    let storage = storage()?;
    let alice = key("alice@example.com")?;
    block_on(async {
        let mut writer = storage.begin_write().await?;
        writer
            .create_account(new_account("alice@example.com", 10)?)
            .await?;
        writer
            .put_roster_item(
                &alice,
                &item("bob@example.com", Some("Bob"), &["Friends"])?,
                RosterQuota::default(),
            )
            .await?;
        writer
            .put_pending_request(
                &alice,
                pending("bob@example.com", b"pending")?,
                NonZeroUsize::MAX,
            )
            .await?;
        writer.push_offline_message(&alice, 100, b"offline").await?;
        writer.commit().await?;
        TestResult::Ok(())
    })?;
    let transaction = storage.as_ref().begin_write()?;
    transaction.delete_table(VCARDS)?;
    transaction.delete_table(ELEMENTS)?;
    transaction.open_table(METADATA)?.insert("unknown", 42)?;
    transaction.commit()?;
    let before = storage.as_ref().begin_read()?;
    assert_eq!(before.list_tables()?.count(), 23);
    let snapshot = |transaction: &::redb::ReadTransaction| -> TestResult<_> {
        let account = transaction
            .open_table(ACCOUNTS)?
            .get(alice.as_str())?
            .ok_or("missing account")?
            .value()
            .to_vec();
        let decoy = transaction
            .open_table(DECOY_SECRET)?
            .get(DECOY_SECRET_KEY)?
            .ok_or("missing decoy")?
            .value()
            .to_vec();
        let item = transaction
            .open_table(ITEMS)?
            .iter()?
            .next()
            .ok_or("missing item")??
            .1
            .value()
            .to_vec();
        let pending = transaction
            .open_table(PENDING)?
            .iter()?
            .next()
            .ok_or("missing pending")??
            .1
            .value()
            .to_vec();
        let version = transaction
            .open_table(VERSIONS)?
            .get(alice.as_str())?
            .ok_or("missing version")?
            .value();
        let message = transaction
            .open_table(MESSAGES)?
            .get((alice.as_str(), 1))?
            .ok_or("missing message")?
            .value()
            .to_vec();
        let sequence = transaction
            .open_table(SEQUENCES)?
            .get(alice.as_str())?
            .ok_or("missing sequence")?
            .value();
        let unknown = transaction
            .open_table(METADATA)?
            .get("unknown")?
            .ok_or("missing unknown row")?
            .value();
        Ok((
            account, decoy, item, pending, version, message, sequence, unknown,
        ))
    };
    let expected = snapshot(&before)?;
    initialize(storage.as_ref())?;
    let after = storage.as_ref().begin_read()?;
    assert_eq!(after.list_tables()?.count(), 25);
    assert!(after.open_table(VCARDS)?.is_empty()?);
    assert!(after.open_table(ELEMENTS)?.is_empty()?);
    assert_eq!(snapshot(&after)?, expected);
    assert_eq!(snapshot(&before)?, expected);
    Ok(())
}

#[test]
fn failed_vcard_commit_recovers_a_complete_document_with_its_account_changes() -> TestResult {
    let backend = FailingSyncBackend::default();
    let alice = key("alice@example.com")?;
    let old = "old document".repeat(4096);
    let new = "new document".repeat(4096);
    {
        let storage = RedbStorage::new(database(backend.clone(), 1024 * 1024)?)?;
        block_on(async {
            let mut writer = storage.begin_write().await?;
            writer
                .create_account(new_account("alice@example.com", 10)?)
                .await?;
            writer
                .replace_vcard(&alice, &old, VCardQuota::default())
                .await?;
            writer.commit().await?;
            let mut writer = storage.begin_write().await?;
            writer.replace_credentials(&alice, credentials(20)).await?;
            writer
                .replace_vcard(&alice, &new, VCardQuota::default())
                .await?;
            backend.fail_next_sync();
            assert_storage_error(writer.commit().await, StorageErrorKind::CommitUnknown);
            TestResult::Ok(())
        })?;
    }
    let storage = RedbStorage::new(database(backend, 1024 * 1024)?)?;
    block_on(async {
        let reader = storage.begin_read().await?;
        let xml = reader.vcard(&alice).await?.ok_or("lost vCard")?.xml;
        let marker = if xml.as_ref() == old {
            10
        } else {
            assert_eq!(xml.as_ref(), new);
            20
        };
        assert_scram(reader.scram(&alice, ScramHash::Sha1).await?, marker)?;
        assert_scram(reader.scram(&alice, ScramHash::Sha256).await?, marker + 3)?;
        Ok(())
    })
}
