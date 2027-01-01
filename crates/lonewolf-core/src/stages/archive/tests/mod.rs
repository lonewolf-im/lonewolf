// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::io;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use compio::runtime::Runtime;
use futures_util::future::{Either, select};
use futures_util::poll;
use lonewolf_extension::archive::{ArchiveDirection, ArchiveId, ArchiveReport};
use lonewolf_extension::blocking::{Blocking, NAME as BLOCKING};
use lonewolf_extension::carbons::{Carbons, NAME as CARBONS};
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::mam::MamFactory;
use lonewolf_extension::message::{MessageHandler, StoreFuture, UndeliverableMessage};
use lonewolf_extension::observer::{MessageOutcome, MessageRole};
use lonewolf_extension::offline::{NAME as OFFLINE, Offline};
use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::archive::ArchiveReads;
use lonewolf_storage::{RedbStorage, RedbWrite, Storage};
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{
    MessageType, RoutedStanza, StanzaErrorCondition, StanzaErrorText, StanzaType,
};
use parking_lot::Mutex as PlMutex;
use redb::backends::InMemoryBackend;
use redb::{BackendError, Database, StorageBackend};

use super::{ArchiveStep, STANZA_ID_NAMESPACE, archive_addressed};
use crate::archive_fixtures::{
    ARCHIVE, Archive, Gate, Prepared, Request, WATCHER, Watcher, archive_ids, archive_records,
    create_accounts, prepared_entry, write_count,
};
use crate::clock::FrozenWall;
use crate::config::{Config, HostConfig, HostTlsConfig, HostTlsSource};
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::retention_fixtures::parse;
use crate::router::local::LocalRouter;
use crate::router::{Registration, Router, RouterHandle};
use crate::stages::ingress::Origin;
use crate::stages::ingress::message::{MessageDisposition, Reply, handle};
use crate::stages::{Stage, StageFailure};

mod mam;
mod order;
mod replies;
mod stamps;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Allocator = GlobalChunkAllocator;

const HELD_OFFLINE: &str = "test-offline";
const ALICE: &str = "alice@localhost";
const BOB: &str = "bob@localhost";

/// Stores messages as the offline extension does, after an optional wait inside the write transaction.
struct HeldOffline {
    offline: Offline,
    gate: PlMutex<Option<Gate>>,
}

impl Extension<Allocator, RedbStorage> for HeldOffline {
    fn name(&self) -> &'static str {
        HELD_OFFLINE
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, Allocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.offline(self)
    }
}

impl MessageHandler<Allocator, RedbStorage> for HeldOffline {
    fn store<'a>(
        &'a self,
        message: UndeliverableMessage<'a, Allocator>,
        transaction: &'a mut RedbWrite,
        scratch: &'a mut Arena<Allocator>,
    ) -> StoreFuture<'a> {
        let gate = self.gate.lock().take();
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.pass().await;
            }
            let offline: &dyn MessageHandler<_, RedbStorage> = &self.offline;
            offline.store(message, transaction, scratch).await
        })
    }
}

struct Fixture {
    storage: RedbStorage,
    router: Router<Allocator>,
    handle: RouterHandle<Allocator>,
    work: WorkGroup,
    archive: Arc<Archive>,
    watcher: Arc<Watcher>,
    offline: Arc<HeldOffline>,
}

fn memory_storage(backend: impl StorageBackend) -> TestResult<RedbStorage> {
    Ok(RedbStorage::new(
        Database::builder()
            .set_cache_size(1024 * 1024)
            .create_with_backend(backend)?,
    )?)
}

impl Fixture {
    fn new(names: &[&str]) -> TestResult<Self> {
        Self::preparing(names, |_| Ok(Some(prepared_entry())))
    }

    fn preparing(
        names: &[&str],
        prepare: impl Fn(&str) -> Prepared + Send + Sync + 'static,
    ) -> TestResult<Self> {
        Self::with_storage(memory_storage(InMemoryBackend::new())?, names, prepare)
    }

    /// Enables the extensions on `localhost`, and none on `plain.test`.
    fn with_storage(
        storage: RedbStorage,
        names: &[&str],
        prepare: impl Fn(&str) -> Prepared + Send + Sync + 'static,
    ) -> TestResult<Self> {
        let archive = Arc::new(Archive::new(prepare));
        let watcher = Arc::new(Watcher::default());
        let offline = Arc::new(HeldOffline {
            offline: Offline::new(BTreeMap::new()),
            gate: PlMutex::default(),
        });
        let mut extensions = Extensions::default();
        extensions.register(archive.clone())?;
        extensions.register(watcher.clone())?;
        extensions.register(offline.clone())?;
        extensions.register_factory(Box::new(MamFactory))?;
        extensions.register(Arc::new(Blocking))?;
        extensions.register(Arc::new(Carbons))?;
        extensions.register(Arc::new(Offline::new(BTreeMap::new())))?;
        let mut config = Config::default();
        config.hosts.insert(
            "plain.test".into(),
            HostConfig {
                tls: Some(HostTlsConfig {
                    source: HostTlsSource::LetsEncrypt,
                    client_auth: None,
                }),
                extensions: Vec::new(),
                ..HostConfig::default()
            },
        );
        let router = Router::new(
            Hosts::new(&config.hosts, Some("localhost"))?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", names.iter().copied())?,
        )]));
        let handle = router.handle();
        Ok(Self {
            storage,
            router,
            handle,
            work: WorkGroup::new(),
            archive,
            watcher,
            offline,
        })
    }

    async fn session(&self, full: &str) -> TestResult<Registration<Allocator>> {
        let (bare, resource) = full.split_once('/').ok_or("expected a full JID")?;
        let capacity = NonZeroUsize::new(64).ok_or("capacity")?;
        Ok(self
            .handle
            .register(&account(bare)?, Some(resource), capacity)
            .await?)
    }

    async fn accounts(&self, names: &[&str]) -> TestResult {
        let accounts = names
            .iter()
            .map(|name| account(name))
            .collect::<TestResult<Vec<_>>>()?;
        create_accounts(&self.storage, &accounts.iter().collect::<Vec<_>>()).await
    }

    async fn send(
        &self,
        origin: &Origin<'_, Allocator>,
        stanza: RoutedStanza<Allocator>,
    ) -> TestResult<MessageDisposition<Allocator>> {
        let work = self.work.handle();
        let stage = Stage {
            router: &self.handle,
            storage: &self.storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
        };
        let StanzaType::Message(kind) = stanza.resolve()?.stanza_type() else {
            return Err("not a message".into());
        };
        handle(&stage, origin, stanza, kind)
            .await
            .map_err(|StageFailure| "the message stage failed".into())
    }

    async fn ids(&self, owner: &str) -> TestResult<Vec<ArchiveId>> {
        archive_ids(&self.storage, owner).await
    }

    async fn finish(mut self) -> TestResult {
        self.work.drain().await;
        self.router.shutdown().await?;
        Ok(())
    }
}

fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), test))?
}

fn account(bare: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(Default::default())?;
    let jid = Jid::parse_in(bare, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn chat(from: &str, to: &str, children: &str) -> TestResult<RoutedStanza<Allocator>> {
    message("chat", from, to, children).await
}

async fn message(
    kind: &str,
    from: &str,
    to: &str,
    children: &str,
) -> TestResult<RoutedStanza<Allocator>> {
    let error = match kind {
        "error" => {
            "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>"
        }
        _ => "",
    };
    let xml = format!(
        "<message from='{from}' to='{to}' type='{kind}' id='m'>{children}{error}</message>"
    );
    Ok(RoutedStanza::from_parsed(
        parse(&xml, GlobalChunkAllocator).await?,
    ))
}

fn stanza_ids(stanza: &RoutedStanza<Allocator>) -> TestResult<Vec<(String, String)>> {
    let view = stanza.resolve()?;
    let mut ids = Vec::new();
    for child in view.children()? {
        let child = child?;
        if child.name() == "stanza-id" && child.namespace() == STANZA_ID_NAMESPACE {
            ids.push((
                child.attribute("by", "")?.ok_or("by")?.into(),
                child.attribute("id", "")?.ok_or("id")?.into(),
            ));
        }
    }
    Ok(ids)
}

fn stanza_id(by: &str, id: &str) -> String {
    format!("<stanza-id xmlns='{STANZA_ID_NAMESPACE}' by='{by}' id='{id}'/>")
}

fn rejection(disposition: &MessageDisposition<Allocator>) -> Option<StanzaErrorCondition> {
    match disposition {
        MessageDisposition::Reply(Reply::Error { condition, .. }) => Some(*condition),
        _ => None,
    }
}

const STORED: ArchiveReport = ArchiveReport::Stored { evicted: 0 };

#[test]
fn a_message_between_two_accounts_stores_both_entries_in_one_commit() -> TestResult {
    run(async {
        let now = UNIX_EPOCH + Duration::from_micros(1_800_000_000_123_456);
        let _clock = FrozenWall::at(now);
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let writes = write_count(&fixture.storage)?;

        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
        let sent = fixture.send(&Origin::Session(&alice), stanza).await?;

        assert!(matches!(sent, MessageDisposition::Done));
        assert_eq!(write_count(&fixture.storage)? - writes, 1);
        let [_] = fixture.ids(ALICE).await?[..] else {
            return Err("expected one entry of the sender".into());
        };
        let [received] = fixture.ids(BOB).await?[..] else {
            return Err("expected one entry of the recipient".into());
        };
        let delivered = bob.take_queued();
        let [delivered] = &delivered[..] else {
            return Err("expected one delivery".into());
        };
        let ids = stanza_ids(&delivered.stanza)?;
        let [(by, id)] = &ids[..] else {
            return Err("expected only the recipient's ID".into());
        };
        assert_eq!(by, BOB);
        assert_eq!(id.len(), 36);
        assert_eq!(id.parse(), Ok(received));
        let entry = fixture
            .storage
            .begin_read()
            .await?
            .archive_entry(BOB, id.parse().map_err(|_| "not an archive ID")?)
            .await
            .map_err(|error| format!("{error:?}"))?
            .ok_or("the ID finds no entry")?;
        assert_eq!(*entry.payload, *b"payload");
        assert_eq!(&*entry.peer, "peer@example.net");
        assert_eq!(received.unix_ms(), 1_800_000_000_123);
        assert_eq!(
            *fixture.archive.requests.lock(),
            [
                Request {
                    owner: ALICE.into(),
                    direction: ArchiveDirection::Sent,
                    peer: "bob@localhost/phone".into(),
                    received_at: now,
                    wipes: false,
                },
                Request {
                    owner: BOB.into(),
                    direction: ArchiveDirection::Received,
                    peer: "alice@localhost/desk".into(),
                    received_at: now,
                    wipes: false,
                },
            ]
        );
        assert_eq!(
            fixture.archive.take_reports(),
            [(ALICE.into(), STORED), (BOB.into(), STORED)]
        );
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn a_message_within_one_account_is_stored_once_and_carries_that_id() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE, WATCHER])?;
        fixture.accounts(&[ALICE]).await?;
        let desk = fixture.session("alice@localhost/desk").await?;
        let phone = fixture.session("alice@localhost/phone").await?;
        let writes = write_count(&fixture.storage)?;

        let forged = stanza_id(ALICE, "forged");
        let stanza = chat("alice@localhost/desk", "alice@localhost/phone", &forged).await?;
        fixture.send(&Origin::Session(&desk), stanza).await?;

        assert_eq!(write_count(&fixture.storage)? - writes, 1);
        let [id] = fixture.ids(ALICE).await?[..] else {
            return Err("expected one entry".into());
        };
        let delivered = phone.take_queued();
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            stanza_ids(&delivered[0].stanza)?,
            [(ALICE.into(), id.to_string())]
        );
        assert_eq!(fixture.archive.take_reports(), [(ALICE.into(), STORED)]);
        assert_eq!(
            *fixture.watcher.events.lock(),
            [
                (MessageRole::Sent, MessageOutcome::Routed, Some(id)),
                (MessageRole::Received, MessageOutcome::Routed, Some(id)),
            ]
        );
        drop((desk, phone));
        fixture.finish().await
    })
}

#[test]
fn a_message_that_no_handler_selects_opens_no_write_transaction() -> TestResult {
    run(async {
        let fixture = Fixture::preparing(&[ARCHIVE], |_| Ok(None))?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let writes = write_count(&fixture.storage)?;

        let children = [stanza_id(BOB, "forged"), stanza_id("room@muc.test", "kept")].concat();
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", &children).await?;
        fixture.send(&Origin::Session(&alice), stanza).await?;

        assert_eq!(write_count(&fixture.storage)?, writes);
        assert_eq!(fixture.archive.requests.lock().len(), 2);
        assert!(fixture.ids(ALICE).await?.is_empty());
        assert!(fixture.ids(BOB).await?.is_empty());
        let delivered = bob.take_queued();
        assert_eq!(delivered.len(), 1);
        assert_eq!(
            stanza_ids(&delivered[0].stanza)?,
            [("room@muc.test".into(), "kept".into())]
        );
        assert!(fixture.archive.take_reports().is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn a_message_to_a_missing_account_keeps_its_error_and_stores_only_the_senders_entry() -> TestResult
{
    run(async {
        let mut outcomes = Vec::new();
        for names in [&[][..], &[ARCHIVE]] {
            let fixture = Fixture::new(names)?;
            fixture.accounts(&[ALICE]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let stanza = chat("alice@localhost/desk", BOB, "").await?;
            let sent = fixture.send(&Origin::Session(&alice), stanza).await?;
            outcomes.push(rejection(&sent));
            if names.is_empty() {
                assert!(fixture.ids(ALICE).await?.is_empty());
                assert!(fixture.archive.take_reports().is_empty());
            } else {
                assert_eq!(fixture.ids(ALICE).await?.len(), 1);
                assert_eq!(
                    fixture.archive.take_reports(),
                    [
                        (ALICE.into(), STORED),
                        (BOB.into(), ArchiveReport::NoAccount)
                    ]
                );
            }
            assert!(fixture.ids(BOB).await?.is_empty());
            drop(alice);
            fixture.finish().await?;
        }
        assert_eq!(
            outcomes,
            [Some(StanzaErrorCondition::ServiceUnavailable); 2]
        );
        Ok(())
    })
}

#[derive(Clone, Debug, Default)]
struct FailingSyncBackend {
    inner: Arc<InMemoryBackend>,
    fail_next_sync: Arc<AtomicBool>,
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
        if self.fail_next_sync.swap(false, Ordering::SeqCst) {
            return Err(io::Error::other("injected sync failure").into());
        }
        self.inner.sync_data()
    }

    fn write(&self, offset: u64, data: &[u8]) -> Result<(), BackendError> {
        self.inner.write(offset, data)
    }
}

#[test]
fn a_failed_append_refuses_the_message_and_releases_its_turn() -> TestResult {
    run(async {
        for failing_commit in [false, true] {
            let backend = FailingSyncBackend::default();
            let storage = memory_storage(backend.clone())?;
            // The store refuses an entry without a peer after it accepted the first one.
            let fixture = Fixture::with_storage(storage, &[ARCHIVE], move |owner| {
                let mut entry = prepared_entry();
                if !failing_commit && owner == BOB {
                    entry.peer = "".into();
                }
                Ok(Some(entry))
            })?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let bob = fixture.session("bob@localhost/phone").await?;
            backend
                .fail_next_sync
                .store(failing_commit, Ordering::SeqCst);

            let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
            let sent = fixture.send(&Origin::Session(&alice), stanza).await?;

            let MessageDisposition::Reply(Reply::Error {
                condition, text, ..
            }) = sent
            else {
                return Err("expected an error".into());
            };
            assert_eq!(condition, StanzaErrorCondition::InternalServerError);
            assert_eq!(text, condition.default_text());
            assert!(bob.take_queued().is_empty());
            assert_eq!(
                fixture.archive.take_reports(),
                [
                    (ALICE.into(), ArchiveReport::Failed),
                    (BOB.into(), ArchiveReport::Failed)
                ]
            );
            if !failing_commit {
                assert!(fixture.ids(ALICE).await?.is_empty());
                assert!(fixture.ids(BOB).await?.is_empty());
            }
            let accounts = vec![account(ALICE)?, account(BOB)?];
            fixture.handle.order().ticket(accounts).turn().await;
            drop((alice, bob));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_session_that_ended_before_the_append_stores_and_delivers_nothing() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let (gate, reached, resume) = Gate::new();
        *fixture.archive.gate.lock() = Some(gate);
        let writes = write_count(&fixture.storage)?;

        let origin = Origin::Session(&alice);
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
        let message = Box::pin(fixture.send(&origin, stanza));
        let Either::Right((Ok(()), message)) = select(message, reached).await else {
            return Err("the message did not wait for its entry".into());
        };
        fixture.handle.retire_account(&account(ALICE)?).await?;
        resume.send(()).map_err(|()| "the message is gone")?;

        assert!(matches!(message.await?, MessageDisposition::Done));
        assert_eq!(write_count(&fixture.storage)?, writes);
        assert!(fixture.ids(ALICE).await?.is_empty());
        assert!(fixture.ids(BOB).await?.is_empty());
        assert!(bob.take_queued().is_empty());
        assert_eq!(
            fixture.archive.take_reports(),
            [
                (ALICE.into(), ArchiveReport::Failed),
                (BOB.into(), ArchiveReport::Failed)
            ]
        );
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn a_session_that_ended_during_the_append_delivers_nothing() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let writer = fixture.storage.begin_write().await?;

        let origin = Origin::Session(&alice);
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
        let mut message = Box::pin(fixture.send(&origin, stanza));
        while fixture.archive.requests.lock().len() < 2 {
            assert!(poll!(message.as_mut()).is_pending());
            yield_now().await;
        }
        fixture.handle.retire_account(&account(ALICE)?).await?;
        drop(writer);

        assert!(matches!(message.await?, MessageDisposition::Done));
        assert!(bob.take_queued().is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}

async fn yield_now() {
    compio::time::sleep(Duration::ZERO).await;
}

#[test]
fn each_outcome_of_an_entry_is_reported_once_and_none_stops_the_message() -> TestResult {
    run(async {
        let one_entry = NonZeroU64::new(150).ok_or("limit")?;
        let fixture = Fixture::preparing(&[ARCHIVE], move |owner| {
            let mut entry = prepared_entry();
            if owner == ALICE {
                entry.max_bytes = one_entry;
            } else {
                entry.payload = vec![0; 2_000_000].into();
            }
            Ok(Some(entry))
        })?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        for evicted in [0, 1] {
            let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
            fixture.send(&Origin::Session(&alice), stanza).await?;
            assert_eq!(
                fixture.archive.take_reports(),
                [
                    (ALICE.into(), ArchiveReport::Stored { evicted }),
                    (BOB.into(), ArchiveReport::TooLarge),
                ]
            );
            let delivered = bob.take_queued();
            assert_eq!(delivered.len(), 1);
            assert!(stanza_ids(&delivered[0].stanza)?.is_empty());
        }
        assert_eq!(fixture.ids(ALICE).await?.len(), 1);
        assert!(fixture.ids(BOB).await?.is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn a_recipient_that_refuses_the_message_fails_the_senders_entry() -> TestResult {
    run(async {
        let refusal = HandlerError::described(
            StanzaErrorCondition::NotAcceptable,
            StanzaErrorText::Static("Not archived."),
        );
        let fixture = Fixture::preparing(&[ARCHIVE], move |owner| {
            if owner == BOB {
                Err(refusal)
            } else {
                Ok(Some(prepared_entry()))
            }
        })?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let writes = write_count(&fixture.storage)?;
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
        let sent = fixture.send(&Origin::Session(&alice), stanza).await?;
        assert!(matches!(
            sent,
            MessageDisposition::Reply(Reply::Error {
                condition: StanzaErrorCondition::NotAcceptable,
                text: StanzaErrorText::Static("Not archived."),
                ..
            })
        ));
        assert_eq!(write_count(&fixture.storage)?, writes);
        assert!(bob.take_queued().is_empty());
        assert_eq!(
            fixture.archive.take_reports(),
            [(ALICE.into(), ArchiveReport::Failed)]
        );
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn stamping_adds_the_received_id_and_removes_spoofed_ones() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[BOB]).await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let children = [
            stanza_id(BOB, "forged"),
            stanza_id("room@muc.test", "kept"),
            stanza_id("BoB@LOCALHOST", "forged"),
            stanza_id("bob@localhost/phone", "resource"),
            stanza_id("bob@@", "invalid"),
            stanza_id("bob@localhost/", "invalid"),
            stanza_id("\u{ff22}ob@localhost.", "forged"),
        ]
        .concat();
        for wipe in [false, true] {
            let stanza = chat("carol@remote.test/desk", "bob@localhost/phone", &children).await?;
            if wipe {
                stanza.wipe_on_release();
            }
            fixture.send(&origin, stanza).await?;
            let id = *fixture.ids(BOB).await?.last().ok_or("no entry")?;
            let delivered = bob.take_queued();
            assert_eq!(delivered.len(), 1);
            assert_eq!(
                stanza_ids(&delivered[0].stanza)?,
                [
                    ("room@muc.test".into(), "kept".into()),
                    ("bob@localhost/phone".into(), "resource".into()),
                    (BOB.into(), id.to_string()),
                ]
            );
            assert_eq!(delivered[0].stanza.wipes_on_release(), wipe);
            let prepared = fixture.archive.requests.lock().pop().ok_or("request")?;
            assert_eq!(prepared.wipes, wipe);
        }
        assert_eq!(
            fixture.archive.take_reports(),
            [(BOB.into(), STORED), (BOB.into(), STORED)]
        );
        drop(bob);
        fixture.finish().await
    })
}

#[test]
fn messages_without_an_entry_lose_spoofed_ids_and_get_none() -> TestResult {
    run(async {
        let recipient = account(BOB)?;
        for (selected, exists) in [(false, true), (true, false), (true, true)] {
            let fixture = Fixture::preparing(&[ARCHIVE], move |_| {
                let mut entry = prepared_entry();
                entry.max_bytes = NonZeroU64::MIN;
                Ok(selected.then_some(entry))
            })?;
            if exists {
                fixture.accounts(&[BOB]).await?;
            }
            let forged = stanza_id(if exists { "BOB@localhost" } else { BOB }, "forged");
            let children = [forged, stanza_id("room@muc.test", "kept")].concat();
            let stanza = chat("alice@localhost/desk", BOB, &children).await?;
            let work = fixture.work.handle();
            let stage = Stage {
                router: &fixture.handle,
                storage: &fixture.storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let step = archive_addressed(&stage, stanza, None, Some(&recipient), None)
                .await
                .map_err(|StageFailure| "the archive stage failed")?;
            let ArchiveStep::Accepted(archived) = step else {
                return Err("the message was refused".into());
            };
            assert_eq!((archived.sent, archived.received), (None, None));
            assert_eq!(
                stanza_ids(&archived.stanza)?,
                [("room@muc.test".into(), "kept".into())]
            );
            let expected = match (selected, exists) {
                (false, _) => None,
                (true, false) => Some((BOB.to_owned(), ArchiveReport::NoAccount)),
                (true, true) => Some((BOB.to_owned(), ArchiveReport::TooLarge)),
            };
            assert_eq!(fixture.archive.take_reports(), Vec::from_iter(expected));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn error_messages_are_never_archived() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let _ahead = fixture.handle.order().ticket(vec![account(BOB)?]);
        let (from, to) = ("alice@localhost/desk", "bob@localhost/phone");
        let stanza = message("error", from, to, &stanza_id(BOB, "original")).await?;
        let stripped = message("error", from, to, "").await?;
        let mut expected = String::new();
        stripped.resolve()?.write_xml(&mut expected)?;
        let work = fixture.work.handle();
        let stage = Stage {
            router: &fixture.handle,
            storage: &fixture.storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
        };
        let origin = Origin::Session(&alice);
        handle(&stage, &origin, stanza, MessageType::Error)
            .await
            .map_err(|StageFailure| "the message stage failed")?;
        let delivered = bob.take_queued();
        assert_eq!(delivered.len(), 1);
        let mut actual = String::new();
        delivered[0].stanza.resolve()?.write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        assert!(fixture.archive.requests.lock().is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}
