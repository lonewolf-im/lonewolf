// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use compio::time::sleep;
use futures_channel::oneshot;
use futures_util::future::{Either, join, select};
use futures_util::{FutureExt, poll, select_biased};
use lonewolf_admin::DeleterError;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::account::AccountHandler;
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::{HandlerError, HostLookup};
use lonewolf_extension::service::Sent;
use lonewolf_extension::{
    Deliver, Effects, Extension, ExtensionFuture, Extensions, RegistrationError, Slots,
};
use lonewolf_storage::account::{AccountKey, AccountReads, AccountWrites, NewAccount};
use lonewolf_storage::archive::{ArchiveAppend, ArchiveGuard, ArchiveReads, NewArchiveEntry};
use lonewolf_storage::blocking::{BlockChange, BlockingReads, BlockingWrites};
use lonewolf_storage::offline::{OfflineReads, OfflineWrites};
use lonewolf_storage::private::{
    PrivateXmlChange, PrivateXmlQuota, PrivateXmlReads, PrivateXmlWrites,
};
use lonewolf_storage::pubsub::{NewPubsubItem, PubsubQuota, PubsubReads, PubsubWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::vcard::{MAX_VCARD_BYTES, VCardQuota, VCardReads, VCardWrites};
use lonewolf_storage::{RedbStorage, Storage, StorageErrorKind, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{IqType, MessageType, StanzaKind, StanzaType};
use parking_lot::Mutex as PlMutex;
use redb::backends::InMemoryBackend;
use redb::{
    BackendError, Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, StorageBackend,
    TableDefinition, TableHandle,
};

use super::delete;
use crate::config::{Config, HostConfig, HostTlsConfig, HostTlsSource};
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::order::Order;
use crate::router::local::{LocalRouter, Registration, RetireCause, SessionLiveness};
use crate::router::{RoutedStanza, Router};
use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
use crate::stages::Stage;
use crate::stages::account::send_headline;
use crate::stages::ingress::{Origin, message};
use crate::test_time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const CARD: &str = "<vCard xmlns='vcard-temp'><FN>Alice</FN></vCard>";
const OTHER_CARD: &str = "<vCard xmlns='vcard-temp'><FN>Bob</FN></vCard>";
const VCARDS: TableDefinition<&str, &[u8]> = TableDefinition::new("lonewolf_vcards");
const MESSAGES: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("lonewolf_offline_messages");
const SEQUENCES: TableDefinition<&str, u64> = TableDefinition::new("lonewolf_offline_sequences");
const PRIVATE_XML: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("lonewolf_private_xml");
const PUBSUB_NODES: TableDefinition<(&str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_nodes");
const PUBSUB_ITEMS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_items");
const PUBSUB_ITEM_ORDER: TableDefinition<(&str, &str, u64), &str> =
    TableDefinition::new("lonewolf_pubsub_item_order");
const PUBSUB_SUBSCRIPTIONS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("lonewolf_pubsub_subscriptions");
const PUBSUB_SUBSCRIBERS: TableDefinition<(&str, &str, &str), ()> =
    TableDefinition::new("lonewolf_pubsub_subscribers");
const PUBSUB_SERVICES: TableDefinition<&str, (u32, u64)> =
    TableDefinition::new("lonewolf_pubsub_services");
const ARCHIVE_ENTRIES: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("lonewolf_archive_entries");
const ARCHIVE_PEERS: TableDefinition<(&str, &str, u64), ()> =
    TableDefinition::new("lonewolf_archive_peers");
const PREFS: &str = "<prefs xmlns='urn:test:prefs' xml:lang='' xml:space='default'>alice</prefs>";

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(timeout(Duration::from_secs(5), test))?
}

fn key(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

fn new_account(key: &AccountKey) -> NewAccount {
    NewAccount {
        key: key.clone(),
        credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
            [1; 16],
            SCRAM_POLICY_ITERATIONS,
            [2; 20],
            [3; 20],
        ))),
    }
}

fn storage(backend: impl StorageBackend) -> TestResult<RedbStorage> {
    Ok(RedbStorage::new(
        Database::builder()
            .set_cache_size(1024 * 1024)
            .create_with_backend(backend)?,
    )?)
}

fn router() -> TestResult<Router<GlobalChunkAllocator>> {
    let mut config = Config::default();
    for host in config.hosts.values_mut() {
        host.extensions.clear();
    }
    let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
    Ok(Router::new(hosts, LocalRouter::new(GlobalChunkAllocator)))
}

async fn seed(storage: &RedbStorage, owner: &AccountKey, card: &str) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction.create_account(new_account(owner)).await?;
    transaction
        .replace_vcard(owner, card, VCardQuota::default())
        .await?;
    transaction
        .push_offline_message(owner, 10, b"<message/>")
        .await?;
    transaction.commit().await?;
    Ok(())
}

#[test]
fn disabled_extension_cleanup_is_atomic_and_recreation_has_no_previous_card() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("Alice@LOCALHOST")?;
        let bob = key("bob@localhost")?;
        assert!(handle.account_handlers(alice.domain()).is_empty());
        seed(&storage, &alice, CARD).await?;
        seed(&storage, &bob, OTHER_CARD).await?;
        let before = storage.begin_read().await?;
        let raw_before = storage.as_ref().begin_read()?;

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert!(before.account(&alice).await?.is_some());
        assert_eq!(
            before
                .vcard(&alice)
                .await?
                .ok_or("old card missing")?
                .xml
                .as_ref(),
            CARD
        );
        assert_eq!(before.offline_count(&alice).await?, 1);
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_none());
        assert!(after.vcard(&alice).await?.is_none());
        assert_eq!(after.offline_count(&alice).await?, 0);
        assert!(after.account(&bob).await?.is_some());
        assert_eq!(
            after
                .vcard(&bob)
                .await?
                .ok_or("other card missing")?
                .xml
                .as_ref(),
            OTHER_CARD
        );
        assert_eq!(after.offline_count(&bob).await?, 1);
        let raw_after = storage.as_ref().begin_read()?;
        for name in [
            "lonewolf_accounts",
            "lonewolf_vcards",
            "lonewolf_scram_decoy",
            "lonewolf_roster_items",
            "lonewolf_roster_pending_subscriptions",
        ] {
            let definition: TableDefinition<&str, &[u8]> = TableDefinition::new(name);
            let old = raw_before.open_table(definition)?;
            let new = raw_after.open_table(definition)?;
            let deletes_owner = matches!(name, "lonewolf_accounts" | "lonewolf_vcards");
            assert_eq!(new.len()?, old.len()? - u64::from(deletes_owner), "{name}");
            for entry in old.iter()? {
                let (owner, value) = entry?;
                let current = new.get(owner.value())?;
                if deletes_owner && owner.value() == alice.as_str() {
                    assert!(current.is_none());
                } else {
                    assert_eq!(
                        current.ok_or("unrelated row missing")?.value(),
                        value.value(),
                        "{name}"
                    );
                }
            }
        }
        for name in ["lonewolf_roster_versions", "lonewolf_offline_sequences"] {
            let definition: TableDefinition<&str, u64> = TableDefinition::new(name);
            let old = raw_before.open_table(definition)?;
            let new = raw_after.open_table(definition)?;
            let deletes_owner = name == "lonewolf_offline_sequences";
            assert_eq!(new.len()?, old.len()? - u64::from(deletes_owner), "{name}");
            for entry in old.iter()? {
                let (owner, value) = entry?;
                let current = new.get(owner.value())?;
                if deletes_owner && owner.value() == alice.as_str() {
                    assert!(current.is_none());
                } else {
                    assert_eq!(
                        current.ok_or("unrelated row missing")?.value(),
                        value.value(),
                        "{name}"
                    );
                }
            }
        }
        let old = raw_before.open_table(MESSAGES)?;
        let new = raw_after.open_table(MESSAGES)?;
        assert_eq!(new.len()?, old.len()? - 1);
        for entry in old.iter()? {
            let (key, value) = entry?;
            let current = new.get(key.value())?;
            if key.value().0 == alice.as_str() {
                assert!(current.is_none());
            } else {
                assert_eq!(
                    current.ok_or("other message missing")?.value(),
                    value.value()
                );
            }
        }

        let mut transaction = storage.begin_write().await?;
        transaction
            .create_account(new_account(&key("alice@localhost")?))
            .await?;
        transaction.commit().await?;
        assert!(storage.begin_read().await?.vcard(&alice).await?.is_none());
        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
        assert!(!delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_account_cleanup_removes_orphaned_invalid_and_oversized_raw_cards() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        for bytes in [
            CARD.as_bytes().to_vec(),
            b"<not-valid-xml\xff".to_vec(),
            vec![b'x'; MAX_VCARD_BYTES + 1],
        ] {
            let transaction = storage.as_ref().begin_write()?;
            transaction
                .open_table(VCARDS)?
                .insert(alice.as_str(), bytes.as_slice())?;
            transaction.commit()?;
            assert!(!delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
            assert!(storage.begin_read().await?.vcard(&alice).await?.is_none());
            assert!(!delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
        }
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn precommit_offline_cleanup_failure_preserves_account_card_and_session() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        let session = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let transaction = storage.as_ref().begin_write()?;
        transaction.delete_table(SEQUENCES)?;
        let wrong_type: TableDefinition<&str, &str> =
            TableDefinition::new("lonewolf_offline_sequences");
        transaction
            .open_table(wrong_type)?
            .insert(alice.as_str(), "invalid")?;
        transaction.commit()?;

        let error = delete(&alice, &storage, &handle, &GlobalChunkAllocator)
            .await
            .expect_err("cleanup accepted a wrong table type");
        assert!(
            matches!(error, DeleterError::Storage(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_some());
        assert_eq!(
            after
                .vcard(&alice)
                .await?
                .ok_or("card changed")?
                .xml
                .as_ref(),
            CARD
        );
        assert_eq!(after.offline_count(&alice).await?, 1);
        assert!(session.liveness().is_alive());
        drop(session);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn precommit_vcard_cleanup_failure_rolls_back_account_and_offline_cleanup() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        let transaction = storage.as_ref().begin_write()?;
        transaction.delete_table(VCARDS)?;
        let wrong_type: TableDefinition<&str, &str> = TableDefinition::new("lonewolf_vcards");
        transaction
            .open_table(wrong_type)?
            .insert(alice.as_str(), CARD)?;
        transaction.commit()?;

        let error = delete(&alice, &storage, &handle, &GlobalChunkAllocator)
            .await
            .expect_err("cleanup accepted a wrong table type");
        assert!(
            matches!(error, DeleterError::Storage(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_some());
        assert_eq!(after.offline_count(&alice).await?, 1);
        let raw = storage.as_ref().begin_read()?;
        assert_eq!(
            raw.open_table(wrong_type)?
                .get(alice.as_str())?
                .ok_or("card changed")?
                .value(),
            CARD
        );
        assert_eq!(
            raw.open_table(SEQUENCES)?
                .get(alice.as_str())?
                .ok_or("sequence changed")?
                .value(),
            1
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn deletion_waits_for_older_effects_before_session_retirement_and_completion() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        let session = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let (_, older) = handle
            .order()
            .fix(vec![key("bob@localhost")?], async { TestResult::Ok(()) })
            .await?;
        let mut deletion = Box::pin(delete(&alice, &storage, &handle, &GlobalChunkAllocator));
        let committed = async {
            loop {
                if storage.begin_read().await?.account(&alice).await?.is_none() {
                    return TestResult::Ok(());
                }
                sleep(Duration::from_millis(1)).await;
            }
        };
        select_biased! {
            result = deletion.as_mut().fuse() => { result?; return Err("deletion completed ahead of older effects".into()); },
            result = committed.fuse() => result?,
        }
        assert!(storage.begin_read().await?.vcard(&alice).await?.is_none());
        assert!(session.liveness().is_alive());
        let carol = key("carol@localhost")?;
        // A visible commit can precede barrier admission and release of the ordering lock.
        let (_, mut later) = select_biased! {
            result = deletion.as_mut().fuse() => { result?; return Err("deletion completed ahead of older effects".into()); },
            later = handle.order().fix(vec![carol], async { TestResult::Ok(()) }).fuse() => later?,
        };
        assert!(poll!(deletion.as_mut()).is_pending());
        assert!(poll!(pin!(later.turn())).is_pending());
        drop(older);
        assert!(deletion.await?);
        assert!(!session.liveness().is_alive());
        assert_eq!(
            session.wait_retired().await?.cause,
            RetireCause::AccountDeleted
        );
        later.turn().await;
        drop(later);
        drop(session);
        router.shutdown().await?;
        Ok(())
    })
}

type HeldSync = (oneshot::Sender<()>, mpsc::Receiver<()>);

#[derive(Clone, Debug, Default)]
struct FailingSyncBackend {
    inner: Arc<InMemoryBackend>,
    fail_next_sync: Arc<AtomicBool>,
    held_sync: Arc<PlMutex<Option<HeldSync>>>,
}

impl FailingSyncBackend {
    fn hold_next_sync(&self) -> (oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (entered, held) = oneshot::channel();
        let (free, release) = mpsc::channel();
        *self.held_sync.lock() = Some((entered, release));
        (held, free)
    }

    /// Runs the deletion into its commit, which continues when the returned sender is dropped.
    async fn hold_commit(
        &self,
        mut deletion: Pin<&mut impl Future<Output = Result<bool, DeleterError>>>,
        order: &Arc<Order>,
    ) -> TestResult<mpsc::Sender<()>> {
        let (mut held, mut free) = self.hold_next_sync();
        loop {
            let Either::Right((Ok(()), _)) = select(deletion.as_mut(), held).await else {
                return Err("the deletion ended before its commit".into());
            };
            // A table that grows also syncs, but only the commit has the ordering lock.
            let lock = order.fix(Vec::new(), async { TestResult::Ok(()) });
            if lock.now_or_never().is_none() {
                return Ok(free);
            }
            (held, free) = self.hold_next_sync();
        }
    }
}

impl StorageBackend for FailingSyncBackend {
    fn len(&self) -> Result<u64, BackendError> {
        self.inner.len()
    }

    fn read(&self, offset: u64, out: &mut [u8]) -> Result<(), BackendError> {
        self.inner.read(offset, out)
    }

    fn set_len(&self, len: u64) -> Result<(), BackendError> {
        self.inner.set_len(len)
    }

    fn sync_data(&self) -> Result<(), BackendError> {
        let held = self.held_sync.lock().take();
        if let Some((entered, release)) = held {
            let _ = entered.send(());
            let _ = release.recv();
        }
        self.inner.sync_data()?;
        if self.fail_next_sync.swap(false, Ordering::SeqCst) {
            Err(io::Error::other("injected sync failure").into())
        } else {
            Ok(())
        }
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.inner.write(offset, data)
    }
}

#[test]
fn submitted_deletion_commit_failure_remains_typed_and_recovery_keeps_state_atomic() -> TestResult {
    run_test(async {
        let backend = FailingSyncBackend::default();
        let alice = key("alice@localhost")?;
        {
            let storage = storage(backend.clone())?;
            let router = router()?;
            let handle = router.handle();
            seed(&storage, &alice, CARD).await?;
            backend.fail_next_sync.store(true, Ordering::SeqCst);
            let error = delete(&alice, &storage, &handle, &GlobalChunkAllocator)
                .await
                .expect_err("sync failure accepted");
            assert!(
                matches!(error, DeleterError::Storage(error) if error.kind() == StorageErrorKind::CommitUnknown)
            );
            router.shutdown().await?;
        }
        let storage = storage(backend)?;
        let after = storage.begin_read().await?;
        let account_exists = after.account(&alice).await?.is_some();
        assert_eq!(after.vcard(&alice).await?.is_some(), account_exists);
        assert_eq!(
            after.offline_count(&alice).await?,
            usize::from(account_exists)
        );
        if account_exists {
            assert_eq!(
                after
                    .vcard(&alice)
                    .await?
                    .ok_or("card missing")?
                    .xml
                    .as_ref(),
                CARD
            );
        }
        Ok(())
    })
}

async fn seed_private_xml(storage: &RedbStorage, owner: &AccountKey) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction
        .update_private_xml(
            owner,
            &[
                PrivateXmlChange {
                    namespace: "urn:test:prefs",
                    name: "prefs",
                    xml: Some(PREFS),
                },
                PrivateXmlChange {
                    namespace: "storage:bookmarks",
                    name: "storage",
                    xml: Some(
                        "<storage xmlns='storage:bookmarks' xml:lang='' xml:space='default'/>",
                    ),
                },
            ],
            PrivateXmlQuota::default(),
        )
        .await?;
    transaction.commit().await?;
    Ok(())
}

#[test]
fn disabled_extension_cleanup_removes_only_the_deleted_owners_private_xml() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("Alice@LOCALHOST")?;
        let bob = key("bob@localhost")?;
        seed(&storage, &alice, CARD).await?;
        seed(&storage, &bob, OTHER_CARD).await?;
        seed_private_xml(&storage, &alice).await?;
        seed_private_xml(&storage, &bob).await?;
        let before = storage.begin_read().await?;

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert!(
            before
                .private_xml(&alice, "urn:test:prefs", "prefs")
                .await?
                .is_some()
        );
        let after = storage.begin_read().await?;
        for (namespace, name) in [
            ("urn:test:prefs", "prefs"),
            ("storage:bookmarks", "storage"),
        ] {
            assert!(after.private_xml(&alice, namespace, name).await?.is_none());
            assert!(after.private_xml(&bob, namespace, name).await?.is_some());
        }
        let raw = storage.as_ref().begin_read()?;
        assert_eq!(raw.open_table(PRIVATE_XML)?.len()?, 2);
        let mut transaction = storage.begin_write().await?;
        transaction.create_account(new_account(&alice)).await?;
        transaction.commit().await?;
        assert!(
            storage
                .begin_read()
                .await?
                .private_xml(&alice, "urn:test:prefs", "prefs")
                .await?
                .is_none()
        );
        router.shutdown().await?;
        Ok(())
    })
}

async fn seed_pubsub(storage: &RedbStorage, owner: &AccountKey) -> TestResult {
    let quota = PubsubQuota {
        max_nodes: NonZeroUsize::MAX,
        max_bytes: NonZeroUsize::MAX,
        max_subscriptions: NonZeroUsize::MAX,
    };
    let service = owner.as_str();
    let mut transaction = storage.begin_write().await?;
    for node in ["urn:test:avatar", "urn:test:bookmarks"] {
        transaction
            .create_pubsub_node(service, node, b"record", quota)
            .await?;
        for id in ["1", "2"] {
            let item = NewPubsubItem {
                id,
                publisher: service,
                published_at: 0,
                payload: PREFS,
            };
            transaction
                .put_pubsub_item(service, node, item, NonZeroUsize::MAX, quota)
                .await?;
        }
        transaction
            .put_pubsub_subscription(service, node, "carol@localhost/desk", b"", quota)
            .await?;
    }
    transaction.commit().await?;
    Ok(())
}

fn pubsub_row_counts(storage: &RedbStorage) -> TestResult<[u64; 6]> {
    let raw = storage.as_ref().begin_read()?;
    Ok([
        raw.open_table(PUBSUB_NODES)?.len()?,
        raw.open_table(PUBSUB_ITEMS)?.len()?,
        raw.open_table(PUBSUB_ITEM_ORDER)?.len()?,
        raw.open_table(PUBSUB_SUBSCRIPTIONS)?.len()?,
        raw.open_table(PUBSUB_SUBSCRIBERS)?.len()?,
        raw.open_table(PUBSUB_SERVICES)?.len()?,
    ])
}

#[test]
fn disabled_extension_cleanup_removes_the_nodes_and_the_subscriptions_of_the_deleted_owner()
-> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("Alice@LOCALHOST")?;
        let neighbour = key("alice@localhost.example")?;
        assert!(handle.account_handlers(alice.domain()).is_empty());
        seed(&storage, &alice, CARD).await?;
        seed_pubsub(&storage, &alice).await?;
        assert_eq!(pubsub_row_counts(&storage)?, [2, 4, 4, 2, 2, 1]);
        seed_pubsub(&storage, &neighbour).await?;
        let before = storage.begin_read().await?;
        let kept = before.pubsub_usage(neighbour.as_str()).await?;
        let mut transaction = storage.begin_write().await?;
        for jid in ["alice@localhost", "alice@localhost/desk"] {
            transaction
                .put_pubsub_subscription(
                    neighbour.as_str(),
                    "urn:test:avatar",
                    jid,
                    b"",
                    PubsubQuota {
                        max_nodes: NonZeroUsize::MAX,
                        max_bytes: NonZeroUsize::MAX,
                        max_subscriptions: NonZeroUsize::MAX,
                    },
                )
                .await?;
        }
        transaction.commit().await?;

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert_eq!(before.pubsub_usage(alice.as_str()).await?.nodes, 2);
        assert_eq!(pubsub_row_counts(&storage)?, [2, 4, 4, 2, 2, 1]);
        let after = storage.begin_read().await?;
        assert_eq!(after.pubsub_usage(alice.as_str()).await?.nodes, 0);
        assert_eq!(after.pubsub_usage(neighbour.as_str()).await?, kept);

        assert!(!delete(&neighbour, &storage, &handle, &GlobalChunkAllocator).await?);
        assert_eq!(pubsub_row_counts(&storage)?, [0; 6]);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn precommit_pubsub_cleanup_failure_rolls_back_every_other_cleanup() -> TestResult {
    failed_cleanup_rolls_back(PUBSUB_SERVICES)?;
    failed_cleanup_rolls_back(PUBSUB_SUBSCRIBERS)
}

async fn seed_archive(storage: &RedbStorage, owner: &AccountKey) -> TestResult {
    let entry = |peer: &str| NewArchiveEntry {
        archive: owner.as_str().into(),
        guard: ArchiveGuard::Account(owner.clone()),
        received_at: 1_700_000_000_000_000,
        peer: peer.into(),
        meta: Box::default(),
        payload: PREFS.as_bytes().into(),
        max_bytes: NonZeroU64::MAX,
    };
    let entries = ["bob@localhost", "carol@localhost"].map(entry);
    for outcome in storage.append_archive(entries.into()).await? {
        assert!(matches!(outcome, ArchiveAppend::Stored { .. }));
    }
    Ok(())
}

fn archive_row_counts(storage: &RedbStorage) -> TestResult<[u64; 2]> {
    let raw = storage.as_ref().begin_read()?;
    Ok([
        raw.open_table(ARCHIVE_ENTRIES)?.len()?,
        raw.open_table(ARCHIVE_PEERS)?.len()?,
    ])
}

#[test]
fn disabled_extension_cleanup_removes_only_the_archive_of_the_deleted_owner() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("Alice@LOCALHOST")?;
        let neighbour = key("alice@localhost.example")?;
        assert!(handle.account_handlers(alice.domain()).is_empty());
        for owner in [&alice, &neighbour] {
            seed(&storage, owner, CARD).await?;
            seed_archive(&storage, owner).await?;
        }
        assert_eq!(archive_row_counts(&storage)?, [4, 4]);
        let before = storage.begin_read().await?;
        let kept = before.archive_usage(neighbour.as_str()).await?;

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert!(before.archive_usage(alice.as_str()).await?.is_some());
        let after = storage.begin_read().await?;
        assert!(after.archive_usage(alice.as_str()).await?.is_none());
        assert!(after.archive_bounds(alice.as_str(), 0).await?.is_none());
        assert_eq!(after.archive_usage(neighbour.as_str()).await?, kept);
        assert_eq!(archive_row_counts(&storage)?, [2, 2]);

        assert!(delete(&neighbour, &storage, &handle, &GlobalChunkAllocator).await?);
        assert_eq!(archive_row_counts(&storage)?, [0, 0]);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn precommit_archive_cleanup_failure_rolls_back_every_other_cleanup() -> TestResult {
    failed_cleanup_rolls_back(ARCHIVE_ENTRIES)
}

fn failed_cleanup_rolls_back(broken: impl TableHandle) -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        seed_private_xml(&storage, &alice).await?;
        let transaction = storage.as_ref().begin_write()?;
        let wrong_type: TableDefinition<&str, &str> = TableDefinition::new(broken.name());
        transaction.delete_table(wrong_type)?;
        transaction.open_table(wrong_type)?;
        transaction.commit()?;

        let error = delete(&alice, &storage, &handle, &GlobalChunkAllocator)
            .await
            .expect_err("cleanup accepted a wrong table type");
        assert!(
            matches!(error, DeleterError::Storage(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_some());
        assert!(after.vcard(&alice).await?.is_some());
        assert_eq!(after.offline_count(&alice).await?, 1);
        assert!(
            after
                .private_xml(&alice, "urn:test:prefs", "prefs")
                .await?
                .is_some()
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn delete_with_blocking_disabled_clears_only_owner_rules() -> TestResult {
    run_test(async {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("storage.redb");
        let storage = RedbStorage::open(&path)?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("Alice@LOCALHOST")?;
        let bob = key("bob@localhost")?;
        let alice_rules = [RosterJid::from(&bob)];
        let bob_rules = [RosterJid::from(&alice)];
        assert!(handle.account_handlers(alice.domain()).is_empty());

        let mut writer = storage.begin_write().await?;
        writer.create_account(new_account(&alice)).await?;
        writer.create_account(new_account(&bob)).await?;
        writer
            .change_blocklist(&alice, BlockChange::Block(&alice_rules))
            .await?;
        writer
            .change_blocklist(&bob, BlockChange::Block(&bob_rules))
            .await?;
        writer.commit().await?;

        let before = storage.begin_read().await?;
        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
        assert!(before.account(&alice).await?.is_some());
        assert_eq!(before.blocklist(&alice).await?, alice_rules);
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_none());
        assert!(after.blocklist(&alice).await?.is_empty());
        assert_eq!(after.blocklist(&bob).await?, bob_rules);

        let mut writer = storage.begin_write().await?;
        writer.create_account(new_account(&alice)).await?;
        writer.commit().await?;
        drop(after);
        drop(before);
        drop(storage);

        let reopened = RedbStorage::open(&path)?;
        let current = reopened.begin_read().await?;
        assert!(current.account(&alice).await?.is_some());
        assert!(current.blocklist(&alice).await?.is_empty());
        assert_eq!(current.blocklist(&bob).await?, bob_rules);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_account_cleanup_removes_orphaned_invalid_and_over_budget_private_xml() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        for bytes in [
            PREFS.as_bytes().to_vec(),
            b"<not-valid-xml\xff".to_vec(),
            vec![b'x'; 5_242_881],
        ] {
            let transaction = storage.as_ref().begin_write()?;
            transaction.open_table(PRIVATE_XML)?.insert(
                (alice.as_str(), "urn:test:prefs", "prefs"),
                bytes.as_slice(),
            )?;
            transaction.commit()?;
            assert!(!delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);
            assert!(
                storage
                    .as_ref()
                    .begin_read()?
                    .open_table(PRIVATE_XML)?
                    .is_empty()?
            );
        }
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn precommit_private_xml_cleanup_failure_rolls_back_every_other_cleanup() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let router = router()?;
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        let transaction = storage.as_ref().begin_write()?;
        transaction.delete_table(PRIVATE_XML)?;
        let wrong_type: TableDefinition<&str, &str> = TableDefinition::new("lonewolf_private_xml");
        transaction
            .open_table(wrong_type)?
            .insert(alice.as_str(), PREFS)?;
        transaction.commit()?;

        let error = delete(&alice, &storage, &handle, &GlobalChunkAllocator)
            .await
            .expect_err("cleanup accepted a wrong table type");
        assert!(
            matches!(error, DeleterError::Storage(error) if error.kind() == StorageErrorKind::CorruptData)
        );
        let after = storage.begin_read().await?;
        assert!(after.account(&alice).await?.is_some());
        assert_eq!(
            after
                .vcard(&alice)
                .await?
                .ok_or("card changed")?
                .xml
                .as_ref(),
            CARD
        );
        assert_eq!(after.offline_count(&alice).await?, 1);
        router.shutdown().await?;
        Ok(())
    })
}

/// Records each account it forgets and, when its delivery runs, whether the watched session was still alive.
struct Forgetter {
    name: &'static str,
    every_host: bool,
    log: Arc<PlMutex<Vec<String>>>,
    watched: PlMutex<Option<SessionLiveness>>,
}

impl Forgetter {
    fn new(name: &'static str, every_host: bool, log: &Arc<PlMutex<Vec<String>>>) -> Arc<Self> {
        Arc::new(Self {
            name,
            every_host,
            log: Arc::clone(log),
            watched: PlMutex::new(None),
        })
    }
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Forgetter {
    fn name(&self) -> &'static str {
        self.name
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        if self.every_host {
            slots.every_host_account(self);
        } else {
            slots.account(self);
        }
        Ok(())
    }
}

impl AccountHandler<GlobalChunkAllocator, RedbStorage> for Forgetter {
    fn forget_account<'a>(
        &'a self,
        _: &'a mut <RedbStorage as Storage>::Write,
        account: &'a AccountKey,
        _: Arc<<RedbStorage as Storage>::Read>,
        _: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Deliver<GlobalChunkAllocator>, HandlerError>> {
        self.log
            .lock()
            .push(format!("{} forgets {}", self.name, account.as_str()));
        let name = self.name;
        let log = Arc::clone(&self.log);
        let watched = self.watched.lock().take();
        Box::pin(async move {
            let effects = Effects::new(Vec::new(), move |_| {
                let alive = watched.is_some_and(|session| session.is_alive());
                log.lock()
                    .push(format!("{name} delivers, session alive: {alive}"));
                Box::pin(async { Ok(()) })
            });
            Ok(effects.deliver)
        })
    }
}

fn other_host() -> HostConfig {
    HostConfig {
        tls: Some(HostTlsConfig {
            source: HostTlsSource::LetsEncrypt,
            client_auth: None,
        }),
        extensions: Vec::new(),
        ..HostConfig::default()
    }
}

#[test]
fn every_host_account_handler_runs_once_for_accounts_of_a_host_without_it() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let mut config = Config::default();
        for host in config.hosts.values_mut() {
            host.extensions.clear();
        }
        config.hosts.insert("other.localhost".into(), other_host());
        config.hosts.insert("third.localhost".into(), other_host());
        let log = Arc::default();
        let mut extensions = Extensions::default();
        extensions.register(Forgetter::new("every-host", true, &log))?;
        let mut registries = BTreeMap::new();
        for (domain, enabled) in [
            ("localhost", &["every-host"][..]),
            ("other.localhost", &["every-host"][..]),
            ("third.localhost", &[][..]),
        ] {
            registries.insert(
                domain.to_owned(),
                extensions.enable_host(domain, enabled.iter().copied())?,
            );
        }
        let router = Router::new(
            Hosts::new(&config.hosts, Some("localhost"))?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(registries);
        let handle = router.handle();
        assert_eq!(handle.every_host_account_handlers().len(), 1);
        let accounts = [
            key("alice@localhost")?,
            key("bob@other.localhost")?,
            key("carol@third.localhost")?,
        ];
        for account in &accounts {
            seed(&storage, account, CARD).await?;
            assert!(delete(account, &storage, &handle, &GlobalChunkAllocator).await?);
        }

        assert_eq!(
            *log.lock(),
            [
                "every-host forgets alice@localhost",
                "every-host delivers, session alive: false",
                "every-host forgets bob@other.localhost",
                "every-host delivers, session alive: false",
                "every-host forgets carol@third.localhost",
                "every-host delivers, session alive: false",
            ]
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn every_host_account_delivery_runs_after_sessions_are_retired() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let log = Arc::default();
        let host_only = Forgetter::new("host-only", false, &log);
        let every_host = Forgetter::new("every-host", true, &log);
        let mut extensions = Extensions::default();
        extensions.register(every_host.clone())?;
        extensions.register(host_only.clone())?;
        let mut config = Config::default();
        for host in config.hosts.values_mut() {
            host.extensions.clear();
        }
        let router = Router::new(
            Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".to_owned(),
            extensions.enable_host("localhost", ["every-host", "host-only"])?,
        )]));
        let handle = router.handle();
        let alice = key("alice@localhost")?;
        seed(&storage, &alice, CARD).await?;
        let session = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        *host_only.watched.lock() = Some(session.liveness());
        *every_host.watched.lock() = Some(session.liveness());

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert_eq!(
            *log.lock(),
            [
                "host-only forgets alice@localhost",
                "every-host forgets alice@localhost",
                "host-only delivers, session alive: true",
                "every-host delivers, session alive: false",
            ]
        );
        assert_eq!(
            session.wait_retired().await?.cause,
            RetireCause::AccountDeleted
        );
        drop(session);
        router.shutdown().await?;
        Ok(())
    })
}

type Sends = Vec<(&'static str, RoutedStanza<GlobalChunkAllocator>)>;

struct Farewell {
    sends: PlMutex<Sends>,
    log: Arc<PlMutex<Vec<String>>>,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Farewell {
    fn name(&self) -> &'static str {
        "farewell"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.account(self);
        Ok(())
    }
}

impl AccountHandler<GlobalChunkAllocator, RedbStorage> for Farewell {
    fn forget_account<'a>(
        &'a self,
        _: &'a mut <RedbStorage as Storage>::Write,
        _: &'a AccountKey,
        _: Arc<<RedbStorage as Storage>::Read>,
        _: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Deliver<GlobalChunkAllocator>, HandlerError>> {
        let sends = std::mem::take(&mut *self.sends.lock());
        let log = Arc::clone(&self.log);
        Box::pin(async move {
            let effects = Effects::new(Vec::new(), move |delivery| {
                Box::pin(async move {
                    for (name, stanza) in sends {
                        let outcome = if stanza.resolve()?.kind() == StanzaKind::Iq {
                            let reply = delivery.request_iq(stanza, Duration::from_millis(1)).await;
                            format!("answered: {}", reply.is_ok())
                        } else {
                            format!("{:?}", delivery.account_headline(stanza).await)
                        };
                        log.lock().push(format!("{name} {outcome}"));
                    }
                    Ok(())
                })
            });
            Ok(effects.deliver)
        })
    }
}

#[test]
fn account_sends_during_deletion_follow_the_deleted_accounts_blocklist() -> TestResult {
    run_test(async {
        let storage = storage(InMemoryBackend::new())?;
        let mut remote = RemoteFixture::with_capacity(
            AdmissionState::Link,
            NonZeroUsize::new(8).ok_or("zero queue limit")?,
        )?;
        let log = Arc::default();
        let mut sends = Vec::new();
        for (name, xml) in [
            (
                "blocked local contact",
                "<message type='headline' from='alice@example.com' to='bob@example.com/desk'/>",
            ),
            (
                "local contact",
                "<message type='headline' from='alice@example.com' to='carol@example.com/desk'/>",
            ),
            (
                "blocked remote contact",
                "<message type='headline' from='alice@example.com' to='dave@remote.test/phone'/>",
            ),
            (
                "remote contact",
                "<message type='headline' from='alice@example.com' to='erin@remote.test/phone'/>",
            ),
            (
                "request to blocked contact",
                "<iq type='get' id='1' from='alice@example.com' to='dave@remote.test/phone'><ping xmlns='urn:xmpp:ping'/></iq>",
            ),
            (
                "request to contact",
                "<iq type='get' id='2' from='alice@example.com' to='erin@remote.test/phone'><ping xmlns='urn:xmpp:ping'/></iq>",
            ),
            (
                "from blocked contact",
                "<message type='headline' from='bob@example.com' to='alice@example.com/desk'/>",
            ),
            (
                "from contact",
                "<message type='headline' from='carol@example.com' to='alice@example.com/desk'/>",
            ),
        ] {
            let stanza = crate::retention_fixtures::parse(xml, GlobalChunkAllocator).await?;
            sends.push((name, RoutedStanza::from_parsed(stanza)));
        }
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Blocking))?;
        extensions.register(Arc::new(Farewell {
            sends: PlMutex::new(sends),
            log: Arc::clone(&log),
        }))?;
        let router = Router::new(remote.hosts(), LocalRouter::new(GlobalChunkAllocator))
            .with_remote(remote.remote())
            .with_extensions(BTreeMap::from([(
                "example.com".to_owned(),
                extensions.enable_host("example.com", ["blocking", "farewell"])?,
            )]));
        let handle = router.handle();
        let alice = key("alice@example.com")?;
        seed(&storage, &alice, CARD).await?;
        let blocked = [
            RosterJid::from(&key("bob@example.com")?),
            RosterJid::from(&key("dave@remote.test")?),
        ];
        let mut writer = storage.begin_write().await?;
        writer
            .change_blocklist(&alice, BlockChange::Block(&blocked))
            .await?;
        writer.commit().await?;
        let mut sessions = Vec::new();
        for contact in ["alice@example.com", "bob@example.com", "carol@example.com"] {
            let limit = NonZeroUsize::MIN;
            sessions.push(handle.register(&key(contact)?, Some("desk"), limit).await?);
        }

        assert!(delete(&alice, &storage, &handle, &GlobalChunkAllocator).await?);

        assert_eq!(
            *log.lock(),
            [
                "blocked local contact Filtered",
                "local contact Delivered",
                "blocked remote contact Filtered",
                "remote contact Delivered",
                "request to blocked contact answered: false",
                "request to contact answered: false",
                "from blocked contact Filtered",
                "from contact Delivered",
            ]
        );
        let queued = sessions
            .iter()
            .map(|session| session.take_queued().len())
            .collect::<Vec<_>>();
        assert_eq!(queued, [1, 0, 1]);
        for kind in [
            StanzaType::Message(MessageType::Headline),
            StanzaType::Iq(IqType::Get),
        ] {
            let sent = remote.receive()?.ok_or("remote stanza")?;
            let view = sent.resolve()?;
            assert_eq!(view.stanza_type(), kind);
            assert_eq!(view.to()?.ok_or("to")?.as_str(), "erin@remote.test/phone");
        }
        assert!(remote.receive()?.is_none());
        drop(sessions);
        drop(handle);
        remote
            .finish(Instant::now() + Duration::from_secs(1))
            .await?;
        router.shutdown().await?;
        Ok(())
    })
}

struct BlockedContact {
    storage: RedbStorage,
    router: Router<GlobalChunkAllocator>,
    alice: Registration<GlobalChunkAllocator>,
    bob: Registration<GlobalChunkAllocator>,
}

impl BlockedContact {
    async fn new(backend: impl StorageBackend) -> TestResult<Self> {
        let storage = storage(backend)?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Blocking))?;
        let hosts = BTreeMap::from([("example.com".to_owned(), other_host())]);
        let router = Router::new(
            Hosts::new(&hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "example.com".to_owned(),
            extensions.enable_host("example.com", ["blocking"])?,
        )]));
        let (alice, bob) = (key("alice@example.com")?, key("bob@example.com")?);
        seed(&storage, &alice, CARD).await?;
        seed(&storage, &bob, OTHER_CARD).await?;
        let mut writer = storage.begin_write().await?;
        writer
            .change_blocklist(&alice, BlockChange::Block(&[RosterJid::from(&bob)]))
            .await?;
        writer.commit().await?;
        let handle = router.handle();
        let limit = NonZeroUsize::MIN;
        Ok(Self {
            storage,
            alice: handle.register(&alice, Some("desk"), limit).await?,
            bob: handle.register(&bob, Some("desk"), limit).await?,
            router,
        })
    }

    fn parties(&self, sender: &str) -> [&Registration<GlobalChunkAllocator>; 2] {
        match sender {
            "alice" => [&self.alice, &self.bob],
            _ => [&self.bob, &self.alice],
        }
    }

    /// Runs the deletion of Alice until it is stored and has its place in the order.
    async fn store(
        &self,
        deletion: Pin<&mut impl Future<Output = Result<bool, DeleterError>>>,
    ) -> TestResult {
        let stored = pin!(async {
            let alice = self.alice.account();
            while self
                .storage
                .begin_read()
                .await?
                .account(alice)
                .await?
                .is_some()
            {
                sleep(Duration::from_millis(1)).await;
            }
            let handle = self.router.handle();
            let next = handle.order().fix(Vec::new(), async { Ok(()) });
            next.await.map(drop)
        });
        match select(deletion, stored).await {
            Either::Left(_) => Err("the deletion ended first".into()),
            Either::Right((stored, _)) => stored,
        }
    }

    async fn finish(self) -> TestResult {
        drop((self.alice, self.bob));
        self.router.shutdown().await?;
        Ok(())
    }
}

#[test]
fn a_blocked_contact_is_refused_until_the_sessions_of_a_deleted_account_are_closed() -> TestResult {
    run_test(async {
        for from in ["alice", "bob"] {
            let backend = FailingSyncBackend::default();
            let scene = BlockedContact::new(backend.clone()).await?;
            let (storage, handle) = (&scene.storage, scene.router.handle());
            let [sender, recipient] = scene.parties(from);
            let mut work = WorkGroup::new();
            let stage = Stage {
                router: &handle,
                storage,
                allocator: &GlobalChunkAllocator,
                work: &work.handle(),
            };
            let xml = format!(
                "<message type='chat' from='{}' to='{}'><body>1</body></message>",
                sender.full_jid(),
                recipient.full_jid()
            );
            let stanza = crate::retention_fixtures::parse(&xml, GlobalChunkAllocator).await?;

            let alice = scene.alice.account();
            let mut deletion = Box::pin(delete(alice, storage, &handle, &GlobalChunkAllocator));
            drop(
                backend
                    .hold_commit(deletion.as_mut(), handle.order())
                    .await?,
            );
            while storage.begin_read().await?.account(alice).await?.is_some() {
                sleep(Duration::from_millis(1)).await;
            }
            let origin = Origin::Session(sender);
            let message = message::handle(
                &stage,
                &origin,
                RoutedStanza::from_parsed(stanza),
                MessageType::Chat,
            );
            let (sent, deleted) = join(message, deletion).await;
            sent.map_err(|_| "the message failed")?;
            assert!(deleted?);
            assert!(recipient.take_queued().is_empty(), "from {from}");
            work.drain().await;
            scene.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_view_that_opens_after_a_deletion_is_stored_is_used_after_the_sessions_are_closed() -> TestResult
{
    run_test(async {
        let scene = BlockedContact::new(InMemoryBackend::new()).await?;
        let handle = scene.router.handle();
        let (alice, bob) = (scene.alice.account(), scene.bob.account());
        let session = scene.alice.liveness();
        let (open, opened) = oneshot::channel::<()>();
        let opened = opened.shared();
        let mut message = Box::pin(async {
            let accounts = vec![bob.clone(), alice.clone()];
            let view = async || {
                let _ = opened.clone().await;
                scene.storage.begin_read().await
            };
            let (view, mut ticket) = handle.order().read(accounts, view).await?;
            ticket.turn().await;
            TestResult::Ok((view.blocklist(alice).await?.len(), session.is_alive()))
        });
        assert!(poll!(message.as_mut()).is_pending());
        let mut deletion = Box::pin(delete(
            alice,
            &scene.storage,
            &handle,
            &GlobalChunkAllocator,
        ));
        scene.store(deletion.as_mut()).await?;
        open.send(()).map_err(|()| "the message is gone")?;
        let (message, deleted) = join(message, deletion).await;
        assert!(deleted?);
        assert_eq!(message?, (0, false));
        scene.finish().await
    })
}

#[test]
fn a_headline_on_its_way_is_refused_when_one_of_its_accounts_is_deleted() -> TestResult {
    run_test(async {
        for from in ["alice", "bob"] {
            let scene = BlockedContact::new(InMemoryBackend::new()).await?;
            let handle = scene.router.handle();
            let [sender, recipient] = scene.parties(from);
            let mut work = WorkGroup::new();
            let stage = Stage {
                router: &handle,
                storage: &scene.storage,
                allocator: &GlobalChunkAllocator,
                work: &work.handle(),
            };
            let xml = format!(
                "<message type='headline' from='{}' to='{}'/>",
                sender.account().as_str(),
                recipient.full_jid()
            );
            let stanza = crate::retention_fixtures::parse(&xml, GlobalChunkAllocator).await?;
            let unrelated = vec![key("carol@example.com")?];
            let open_sessions = handle.order().ticket(unrelated);
            let stanza = RoutedStanza::from_parsed(stanza);
            let headline = send_headline(&stage, None, false, stanza).shared();
            headline.clone().now_or_never();
            let alice = scene.alice.account();
            let mut deletion = Box::pin(delete(
                alice,
                &scene.storage,
                &handle,
                &GlobalChunkAllocator,
            ));
            scene.store(deletion.as_mut()).await?;
            assert_eq!(headline.await, Sent::Filtered, "from {from}");
            assert!(scene.alice.liveness().is_alive());
            assert!(recipient.take_queued().is_empty(), "from {from}");
            drop(open_sessions);
            assert!(deletion.await?);
            work.drain().await;
            scene.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn views_do_not_wait_for_the_lock_after_a_deletion_that_failed_or_was_cancelled() -> TestResult {
    run_test(async {
        for cancelled in [true, false] {
            let backend = FailingSyncBackend::default();
            let storage = storage(backend.clone())?;
            let router = router()?;
            let handle = router.handle();
            let alice = key("alice@example.com")?;
            seed(&storage, &alice, CARD).await?;
            {
                let mut deletion = pin!(delete(&alice, &storage, &handle, &GlobalChunkAllocator));
                let commit = backend
                    .hold_commit(deletion.as_mut(), handle.order())
                    .await?;
                if !cancelled {
                    backend.fail_next_sync.store(true, Ordering::SeqCst);
                    drop(commit);
                    assert!(deletion.await.is_err());
                }
            }
            let (_stored, commit) = oneshot::channel::<()>();
            let mut change = pin!(handle.order().fix(Vec::new(), commit));
            assert!(poll!(change.as_mut()).is_pending());
            let read = handle
                .order()
                .read(vec![alice], async || TestResult::Ok(()));
            assert!(read.now_or_never().is_some(), "cancelled: {cancelled}");
            router.shutdown().await?;
        }
        Ok(())
    })
}
