// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::roster::RosterQuota;

use std::alloc::Layout;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::{FutureExt, poll};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::REPLAY_PAGE_BYTES;
use lonewolf_extension::message::MessageHandler;
use lonewolf_extension::offline::Offline;
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::offline::{OfflinePage, OfflineReads, OfflineWrites};
use lonewolf_util::arena::{AllocationError, Chunk, GlobalChunkAllocator};
use lonewolf_util::pool::{PoolConfig, PooledChunkAllocator};
use parking_lot::Mutex as PlMutex;

use super::super::close;
use super::*;
use crate::config::Config;
use crate::hosts::Hosts;
use crate::router::local::{LocalRouter, RetireCause};
use crate::router::{MailboxBudget, MailboxCharge, Router, StoredRelease};

mod blocking;
mod iq_destinations;
mod iq_errors;
mod iq_policy;
mod observers;
mod pep;
mod presence_bounds;
mod remote;
mod replay_budget;
mod replay_policy;
mod roster;
mod session_iq;
mod stop;
mod vcard;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
const MESSAGE: &[u8] =
    b"<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='stored'/>";

#[derive(Default)]
pub(super) struct ControlledWriter {
    pub(super) written: Vec<String>,
    pub(super) flushed: Vec<OutputSequence>,
    pub(super) bytes: String,
    partial_after: usize,
    pub(super) partial_entered: Option<oneshot::Sender<()>>,
    pub(super) partial_release: Option<oneshot::Receiver<()>>,
    pub(super) fail_write: bool,
    fail_write_id: Option<&'static str>,
    fail_flush: bool,
    fail_flush_at: Option<usize>,
    pub(super) flush_entered: Option<oneshot::Sender<()>>,
    pub(super) flush_release: Option<oneshot::Receiver<()>>,
    pool: Option<Arc<PooledChunkAllocator>>,
    maximum_chunks: usize,
    fail_allocation_after_write: Option<Arc<AtomicBool>>,
}

impl ControlledWriter {
    async fn write_stanza<R: ArenaRead>(
        &mut self,
        stanza: &StanzaRef<'_, R>,
    ) -> Result<(), CloseOutcome> {
        if self.fail_write || (self.fail_write_id.is_some() && self.fail_write_id == stanza.id()?) {
            return Err(CloseOutcome::TransportError);
        }
        if let Some(pool) = &self.pool {
            let live = pool
                .stats()
                .buckets
                .iter()
                .map(|bucket| bucket.total_chunks - bucket.available_chunks)
                .sum();
            self.maximum_chunks = self.maximum_chunks.max(live);
        }
        let mut xml = String::new();
        stanza
            .write_xml(&mut xml)
            .map_err(|_| CloseOutcome::InternalError)?;
        if self.written.len() == self.partial_after
            && let Some(release) = self.partial_release.take()
        {
            let split = xml.len() / 2;
            self.bytes.push_str(&xml[..split]);
            if let Some(entered) = self.partial_entered.take() {
                let _ = entered.send(());
            }
            release.await.map_err(|_| CloseOutcome::TransportError)?;
            self.bytes.push_str(&xml[split..]);
        } else {
            self.bytes.push_str(&xml);
        }
        self.written.push(xml);
        if let Some(failure) = &self.fail_allocation_after_write {
            failure.store(true, Ordering::Release);
        }
        Ok(())
    }
}

impl<A: ChunkAllocator> OutboxWriter<A> for ControlledWriter {
    async fn write(&mut self, output: Outgoing<A>) -> Result<(), CloseOutcome> {
        match output {
            Outgoing::Routed(stanza) | Outgoing::Delivered { stanza, .. } => {
                self.write_stanza(&stanza.resolve()?).await
            }
            Outgoing::Owned { stanza, arena } => self.write_stanza(&stanza.resolve(&arena)?).await,
        }
    }

    async fn flush(&mut self, through: OutputSequence) -> Result<(), CloseOutcome> {
        if let Some(entered) = self.flush_entered.take() {
            let _ = entered.send(());
        }
        if let Some(release) = self.flush_release.take() {
            release.await.map_err(|_| CloseOutcome::TransportError)?;
        }
        if self.fail_flush || self.fail_flush_at == Some(self.flushed.len()) {
            Err(CloseOutcome::TransportError)
        } else {
            self.flushed.push(through);
            Ok(())
        }
    }
}

struct AckNotice(PlMutex<Option<oneshot::Sender<()>>>);

impl<A: ChunkAllocator> MessageHandler<A, RedbStorage> for AckNotice {
    fn acknowledge<'a>(
        &'a self,
        account: &'a AccountKey,
        through: lonewolf_storage::offline::OfflineSequence,
        transaction: &'a mut lonewolf_storage::RedbWrite,
    ) -> lonewolf_extension::ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            <Offline as MessageHandler<A, RedbStorage>>::acknowledge(
                &Offline::new(Default::default()),
                account,
                through,
                transaction,
            )
            .await?;
            if let Some(done) = self.0.lock().take() {
                let _ = done.send(());
            }
            Ok(())
        })
    }
}

async fn flush_and_ack<A: ChunkAllocator + Clone>(
    fixture: &Fixture,
    outbox: &mut Outbox<'_, A, ControlledWriter>,
) -> TestResult {
    let (done, acknowledged) = oneshot::channel();
    outbox.push(Output::Offline {
        backlog: fixture.backlog().await?,
        handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
        policy: None,
    });
    outbox.flush().await.map_err(|error| format!("{error:?}"))?;
    acknowledged.await?;
    drop(fixture.storage.begin_write().await?);
    Ok(())
}

pub(super) struct Fixture {
    _directory: tempfile::TempDir,
    pub(super) storage: RedbStorage,
    pub(super) router: Router<GlobalChunkAllocator>,
    pub(super) registration: Registration<GlobalChunkAllocator>,
    pub(super) work: WorkGroup,
}

fn credentials() -> ScramCredentials {
    ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
        [1; 16],
        SCRAM_POLICY_ITERATIONS,
        [2; 20],
        [3; 20],
    )))
}

impl Fixture {
    pub(super) async fn new(messages: &[&[u8]]) -> TestResult<Self> {
        Self::with_mailbox(messages, MailboxBudget::PRODUCTION).await
    }

    async fn with_mailbox(messages: &[&[u8]], budget: MailboxBudget) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let local = LocalRouter::new(GlobalChunkAllocator).with_mailbox_budget(budget);
        let router = Router::new(Hosts::new(&config.hosts, None)?, local);
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let account =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        let mut transaction = storage.begin_write().await?;
        transaction
            .create_account(NewAccount {
                key: account.clone(),
                credentials: credentials(),
            })
            .await?;
        for message in messages {
            transaction
                .push_offline_message(&account, 0, message)
                .await?;
        }
        transaction.commit().await?;
        let registration = router
            .handle()
            .register(&account, Some("phone"), NonZeroUsize::MIN)
            .await?;
        Ok(Self {
            _directory: directory,
            storage,
            router,
            registration,
            work: WorkGroup::new(),
        })
    }

    pub(super) fn outbox<A: ChunkAllocator, W>(&self, allocator: A, writer: W) -> Outbox<'_, A, W> {
        Outbox {
            queue: VecDeque::new(),
            replaying: false,
            writer,
            written: OutputSequence::default(),
            releases: VecDeque::new(),
            allocator,
            account: self.registration.account().clone(),
            storage: self.storage.clone(),
            liveness: self.registration.liveness(),
            acknowledgement: None,
            selective_acknowledgement: None,
            messages: None,
            metrics: C2sWorkerMetrics::detached(),
            work: &self.work,
        }
    }

    pub(super) fn bound_session<A: ChunkAllocator + Clone>(
        &self,
        allocator: A,
        registration: Registration<A>,
        router: RouterHandle<A>,
        incoming: async_channel::Receiver<Incoming<A>>,
    ) -> TestResult<BoundSession<'_, A, ControlledWriter>> {
        let mut outbox = self.outbox(allocator.clone(), ControlledWriter::default());
        outbox.liveness = registration.liveness();
        Ok(BoundSession {
            outbox,
            registration,
            router,
            storage: self.storage.clone(),
            allocator,
            work: self.work.handle(),
            presence: ResourcePresence::default(),
            recipients: RecipientLimiter::new(
                NonZeroUsize::MIN,
                NonZeroUsize::new(100).ok_or("burst")?,
                Instant::now(),
                crate::c2s::metrics::C2sWorkerMetrics::detached(),
            ),
            incoming,
        })
    }

    async fn backlog(&self) -> TestResult<Backlog> {
        let snapshot = self.storage.begin_read().await?;
        let account = self.registration.account();
        let through = snapshot
            .last_offline_sequence(account)
            .await?
            .ok_or("missing backlog")?;
        let page = snapshot
            .offline_page(
                account,
                None,
                through,
                REPLAY_PAGE_BYTES,
                OfflinePage::new(),
            )
            .await?;
        Ok(Backlog { through, page })
    }

    pub(super) async fn count(&self) -> TestResult<usize> {
        Ok(self
            .storage
            .begin_read()
            .await?
            .offline_count(self.registration.account())
            .await?)
    }

    pub(super) async fn finish(self) -> TestResult {
        drop(self.registration);
        self.router.shutdown().await?;
        Ok(())
    }
}

#[test]
fn remote_presence_without_roster_rejects_before_writer_admission_and_keeps_state() -> TestResult {
    use lonewolf_storage::roster::{
        RosterItem, RosterJid, RosterReads, RosterSubscription, RosterWrites, SubscriptionState,
    };
    use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(&[]).await?;
        let router = fixture.router.handle();
        let owner = fixture.registration.account();
        let registration = router.register(owner, Some("desk"), NonZeroUsize::new(2).ok_or("invalid resource limit")?).await?;
        let mut arena = Arena::try_new(Default::default())?;
        let contact = RosterJid::from(Jid::parse_in("alice@remote.example", &mut arena)?.resolve(&arena)?);
        let mut transaction = fixture.storage.begin_write().await?;
        transaction.put_roster_item(owner, &RosterItem {
            jid: contact,
            name: Some("Alice".into()),
            groups: Vec::new(),
            subscription: RosterSubscription { state: SubscriptionState::Both, pending_out: true, approved: true },
        }, RosterQuota::default()).await?;
        transaction.commit().await?;
        let before = fixture.storage.begin_read().await?.roster(owner, RosterQuota::default()).await?;
        let held = fixture.storage.begin_write().await?;
        let (_sender, incoming) = async_channel::bounded(1);
        let mut session = fixture.bound_session(GlobalChunkAllocator, registration, router, incoming)?;
        for target in ["alice@remote.example", "alice@remote.example/phone", "remote.example", "remote.example/phone"] {
            for kind in [" type='subscribe'", " type='subscribed'", " type='unsubscribe'", " type='unsubscribed'", "", " type='unavailable'", " type='probe'"] {
                let input = format!("<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'><presence{kind} to='{target}' from='mallory@localhost/spy' id='remote'/>");
                let mut parser = XmppParser::new(input.as_bytes(), ParserConfig { max_stanza_bytes: NonZeroUsize::new(4096).ok_or("invalid stanza limit")?, arena: ArenaConfig::default() }, GlobalChunkAllocator);
                assert!(matches!(parser.next_event().await?, Some(StreamEvent::StreamStart { .. })));
                let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else { return Err("expected presence stanza".into()); };
                session.handle_stanza(parsed).await.map_err(|error| format!("{error:?}"))?;
                assert_eq!(session.presence.priority, None);
                session.outbox.flush().await.map_err(|error| format!("{error:?}"))?;
                let reply = session.outbox.writer.written.pop().ok_or("missing remote error")?;
                assert!(reply.contains("remote-server-not-found"), "{reply}");
                assert!(reply.contains(target), "{reply}");
                assert!(reply.contains("bob@localhost/desk"), "{reply}");
            }
        }
        drop(session);
        drop(held);
        let after = fixture.storage.begin_read().await?.roster(owner, RosterQuota::default()).await?;
        assert_eq!(after, before);
        assert_eq!(fixture.count().await?, 0);
        fixture.finish().await
    }))?
}

#[test]
fn cancelling_local_writer_admission_does_not_authorize_a_later_commit() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let held = fixture.storage.begin_write().await?;
        let authorized = AtomicBool::new(false);
        let owner = fixture.registration.account();
        let operation = async {
            let mut transaction = fixture.storage.begin_write().await?;
            authorized.store(true, Ordering::Release);
            transaction.push_offline_message(owner, 0, MESSAGE).await?;
            transaction.commit().await?;
            Ok::<_, Box<dyn Error>>(())
        };
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let mut operation = Box::pin(operation);
        let mut pending = Box::pin(outbox.drain_until(&fixture.registration, operation.as_mut()));
        assert!(poll!(pending.as_mut()).is_pending());
        drop(pending);
        drop(operation);
        drop(held);
        drop(fixture.storage.begin_write().await?);
        assert!(!authorized.load(Ordering::Acquire));
        assert_eq!(fixture.count().await?, 0);
        assert!(outbox.writer.written.is_empty());
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn ready_local_preparation_leaves_deliveries_after_its_cut_in_the_mailbox() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        fixture
            .router
            .handle()
            .route_full(routed_presence(
                "alice@localhost/desk",
                Some("bob@localhost/phone"),
                PresenceType::Available,
            )?)
            .await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let prepared = outbox
            .drain_until(&fixture.registration, pin!(std::future::ready(17)))
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(prepared, 17);
        assert!(outbox.writer.written.is_empty());
        assert_eq!(fixture.registration.take_queued().len(), 1);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn failed_write_or_flush_keeps_backlog_for_a_successful_retry() -> TestResult {
    Runtime::new()?.block_on(async {
        for fail_write in [false, true] {
            let fixture = Fixture::new(&[MESSAGE, MESSAGE]).await?;
            let mut outbox = fixture.outbox(
                GlobalChunkAllocator,
                ControlledWriter {
                    fail_write,
                    fail_flush: !fail_write,
                    ..Default::default()
                },
            );
            outbox.push(Output::Offline {
                backlog: fixture.backlog().await?,
                handler: Arc::new(Offline::new(Default::default())),
                policy: None,
            });
            assert_eq!(outbox.flush().await, Err(CloseOutcome::TransportError));
            assert!(outbox.releases.is_empty());
            assert_eq!(fixture.count().await?, 2);
            outbox.writer.fail_write = false;
            outbox.writer.fail_flush = false;
            flush_and_ack(&fixture, &mut outbox).await?;
            assert_eq!(fixture.count().await?, 0);
            drop(outbox);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn delivered_entries_keep_their_mailbox_charge_until_written() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let used = Arc::new(AtomicUsize::new(0));
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let stanza = outbox
            .parse_stored(MESSAGE, StoredKind::Message)
            .await
            .map_err(|_| "invalid stored message")?;
        outbox.push(Output::Delivered(MailboxEntry {
            charge: MailboxCharge::attached(used.clone(), 100),
            stanza,
            release: None,
        }));
        assert_eq!(used.load(Ordering::Relaxed), 100);
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(used.load(Ordering::Relaxed), 0);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn delivered_release_waits_for_the_covering_flush() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let sequence = fixture.backlog().await?.through;
        let handler = Arc::new(Offline::new(Default::default()));
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            ControlledWriter {
                fail_flush: true,
                ..Default::default()
            },
        );
        let stanza = outbox
            .parse_stored(MESSAGE, StoredKind::Message)
            .await
            .map_err(|_| "invalid stored message")?;
        outbox.push(Output::Delivered(MailboxEntry {
            charge: Default::default(),
            stanza: stanza.clone(),
            release: Some(StoredRelease {
                handler: handler.clone(),
                sequence,
            }),
        }));
        assert!(outbox.flush().await.is_err());
        assert!(outbox.releases.is_empty());
        assert!(outbox.messages.is_none());
        assert_eq!(fixture.count().await?, 1);
        outbox.writer.fail_flush = false;
        outbox.push(Output::Delivered(MailboxEntry {
            charge: Default::default(),
            stanza,
            release: Some(StoredRelease { handler, sequence }),
        }));
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        (&mut outbox
            .messages
            .as_mut()
            .ok_or("missing release worker")?
            .task)
            .await?;
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn unflushed_live_handoff_keeps_the_stored_copy() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let sequence = fixture.backlog().await?.through;
        let outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let stanza = outbox
            .parse_stored(
                b"<message xmlns='jabber:client' to='bob@localhost/phone' type='chat'/>",
                StoredKind::Message,
            )
            .await
            .map_err(|_| "invalid live message")?;
        fixture
            .router
            .handle()
            .route_stored_message(
                stanza,
                StoredRelease {
                    handler: Arc::new(Offline::new(Default::default())),
                    sequence,
                },
            )
            .await?;
        assert!(outbox.writer.written.is_empty());
        drop(outbox);
        let owner = fixture.registration.account().clone();
        drop(fixture.registration);
        assert_eq!(
            fixture
                .storage
                .begin_read()
                .await?
                .offline_count(&owner)
                .await?,
            1
        );
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn live_release_waiting_for_a_writer_cannot_delete_a_recreated_accounts_message() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let owner = fixture.registration.account();
        let sequence = fixture.backlog().await?.through;
        let mut lifecycle = fixture.storage.begin_write().await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let stanza = outbox
            .parse_stored(MESSAGE, StoredKind::Message)
            .await
            .map_err(|_| "invalid stored message")?;
        outbox.push(Output::Delivered(MailboxEntry {
            charge: Default::default(),
            stanza,
            release: Some(StoredRelease {
                handler: Arc::new(Offline::new(Default::default())),
                sequence,
            }),
        }));
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        compio::runtime::spawn(async {}).await?;
        assert!(
            !outbox
                .messages
                .as_ref()
                .ok_or("missing release worker")?
                .task
                .is_finished()
        );
        lifecycle.delete_account(owner).await?;
        lifecycle.clear_offline_messages(owner).await?;
        fixture.router.handle().retire_account(owner).await?;
        lifecycle
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: credentials(),
            })
            .await?;
        let fresh = lifecycle.push_offline_message(owner, 1, MESSAGE).await?;
        assert_eq!(fresh.get(), 2);
        lifecycle.commit().await?;
        (&mut outbox
            .messages
            .as_mut()
            .ok_or("missing release worker")?
            .task)
            .await?;
        assert_eq!(fixture.count().await?, 1);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn repeated_live_flushes_coalesce_into_one_worker_and_release_each_sequence() -> TestResult {
    Runtime::new()?.block_on(async {
        let messages: Vec<&[u8]> = (0..80).map(|_| MESSAGE).collect();
        let fixture = Fixture::new(&messages).await?;
        let writer = fixture.storage.begin_write().await?;
        let handler = Arc::new(Offline::new(Default::default()));
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let mut identity = None;
        let backlog = fixture.backlog().await?;
        for (entry, bytes) in backlog.page.iter() {
            let stanza = outbox
                .parse_stored(bytes, StoredKind::Message)
                .await
                .map_err(|_| "invalid stored message")?;
            outbox.push(Output::Delivered(MailboxEntry {
                charge: Default::default(),
                stanza,
                release: Some(StoredRelease {
                    handler: handler.clone(),
                    sequence: entry.sequence,
                }),
            }));
            outbox.flush().await.map_err(|error| format!("{error:?}"))?;
            let worker = outbox.messages.as_ref().ok_or("missing release worker")?;
            assert!(!worker.task.is_finished());
            let original = identity.get_or_insert_with(|| worker.pending.clone());
            assert!(Rc::ptr_eq(original, &worker.pending));
            assert!(Rc::strong_count(&worker.pending) <= 3);
        }
        assert_eq!(
            outbox
                .messages
                .as_ref()
                .ok_or("missing release worker")?
                .pending
                .borrow()
                .len(),
            80
        );
        drop(writer);
        (&mut outbox
            .messages
            .as_mut()
            .ok_or("missing release worker")?
            .task)
            .await?;
        assert_eq!(fixture.count().await?, 0);
        assert_eq!(outbox.writer.written.len(), 80);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn release_through_releases_only_entries_up_to_the_flushed_sequence() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE, MESSAGE]).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let offline = Arc::new(Offline::new(Default::default()));
        outbox.releases.push_back((
            OutputSequence::new(2),
            Release::Backlog {
                handler: offline.clone(),
                through: OfflineSequence::new(1),
            },
        ));
        outbox.releases.push_back((
            OutputSequence::new(5),
            Release::Backlog {
                handler: offline,
                through: OfflineSequence::new(2),
            },
        ));
        outbox.release_through(OutputSequence::new(3));
        assert_eq!(outbox.releases.len(), 1);
        assert_eq!(
            outbox
                .acknowledgement
                .as_ref()
                .ok_or("missing acknowledgement worker")?
                .through
                .get(),
            OfflineSequence::new(1)
        );
        outbox.release_through(OutputSequence::new(5));
        assert!(outbox.releases.is_empty());
        assert_eq!(
            outbox
                .acknowledgement
                .as_ref()
                .ok_or("missing acknowledgement worker")?
                .through
                .get(),
            OfflineSequence::new(2)
        );
        compio::time::timeout(Duration::from_secs(5), async {
            while fixture.count().await? != 0 {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            Ok::<_, Box<dyn Error>>(())
        })
        .await??;
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn replay_parses_only_one_arena_at_a_time_beyond_mailbox_capacity() -> TestResult {
    Runtime::new()?.block_on(async {
        let records = MailboxBudget::PRODUCTION.soft_entries() + 1;
        let messages: Vec<&[u8]> = (0..records).map(|_| MESSAGE).collect();
        let fixture = Fixture::new(&messages).await?;
        let pool = Arc::new(PooledChunkAllocator::try_new(PoolConfig {
            total_bytes: NonZeroUsize::new(8 * 1024 * 1024).ok_or("invalid pool size")?,
            shards_per_bucket: NonZeroUsize::MIN,
        })?);
        let mut outbox = fixture.outbox(
            pool.clone(),
            ControlledWriter {
                pool: Some(pool.clone()),
                ..Default::default()
            },
        );
        flush_and_ack(&fixture, &mut outbox).await?;
        assert_eq!(outbox.writer.written.len(), records);
        assert!(
            outbox.writer.maximum_chunks <= 3,
            "{} live chunks",
            outbox.writer.maximum_chunks
        );
        assert_eq!(pool.stats().heap_allocation_count, 0);
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn flush_reports_the_sequence_of_the_last_written_stanza() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE, b"<message", MESSAGE]).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        for _ in 0..2 {
            outbox.push(Output::Routed(routed_presence(
                "alice@localhost/desk",
                Some("bob@localhost"),
                PresenceType::Available,
            )?));
        }
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.flushed, [OutputSequence::new(2)]);
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(
            outbox.writer.flushed,
            [OutputSequence::new(2), OutputSequence::new(4)]
        );
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn corrupt_records_are_skipped_but_whitespace_and_original_full_targets_are_preserved() -> TestResult
{
    Runtime::new()?.block_on(async {
        let messages: &[&[u8]] = &[
            b"",
            b"<message",
            b"<presence xmlns='jabber:client' to='bob@localhost'/>",
            b"<message xmlns='jabber:server' to='bob@localhost'/>",
            b"<message xmlns='jabber:client' to='bob@localhost' type='headline'/>",
            b"<message xmlns='jabber:client' to='alice@localhost'/>",
            b"<message xmlns='jabber:client' to='bob@localhost'/><message to='bob@localhost'/>",
            b"<message xmlns='jabber:client' to='bob@localhost'/>junk",
            b"<message xmlns='jabber:client' to='bob@localhost'/></stream:stream>",
            b"<message xmlns='jabber:client' to='bob@localhost'/> <message",
            b"<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='valid'/> \t\r\n",
        ];
        let fixture = Fixture::new(messages).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        flush_and_ack(&fixture, &mut outbox).await?;
        assert_eq!(outbox.writer.written.len(), 1);
        assert!(outbox.writer.written[0].contains("bob@localhost/old"));
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn stored_stanzas_with_children_in_another_stanza_namespace_still_replay() -> TestResult {
    Runtime::new()?.block_on(async {
        for namespace in ["jabber:server", "jabber:component:accept"] {
            let content = format!(
                "<body>hi</body><subject xmlns=\"{namespace}\">news</subject><x xmlns=\"{namespace}\"/><error xmlns=\"{namespace}\"/>"
            );
            let message = format!(
                "<message xmlns='jabber:client' to='bob@localhost' id='stored'>{content}</message>"
            );
            let fixture = Fixture::new(&[message.as_bytes()]).await?;
            let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
            flush_and_ack(&fixture, &mut outbox).await?;
            assert_eq!(
                outbox.writer.written,
                [format!("<message xmlns=\"jabber:client\" to=\"bob@localhost\" id=\"stored\">{content}</message>")]
            );

            let request = format!(
                "<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'>{content}</presence>"
            );
            let mut arena = Arena::try_new(Default::default())?;
            let sender = Jid::parse_in("alice@localhost", &mut arena)?;
            let sender = RosterJid::from(sender.resolve(&arena)?);
            let request = outbox
                .parse_stored(request.as_bytes(), StoredKind::Subscription(&sender))
                .await
                .map_err(|_| "invalid stored request")?;
            assert_eq!(request.resolve()?.children()?.count(), 4);
            drop(outbox);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn invalid_backlogs_wait_for_transport_flush_before_releasing_stored_rows() -> TestResult {
    enum Completion {
        Success,
        Failure,
        Cancel,
    }

    Runtime::new()?.block_on(async {
        for completion in [Completion::Success, Completion::Failure, Completion::Cancel] {
            let fixture = Fixture::new(&[b"<message"]).await?;
            let (link, _incoming, transport) = link::link();
            let (notice, entered) = oneshot::channel();
            let (release, blocked) = oneshot::channel();
            let (done, mut acknowledged) = oneshot::channel();
            let mut controlled = ControlledWriter {
                fail_flush: matches!(completion, Completion::Failure),
                flush_entered: Some(notice),
                flush_release: Some(blocked),
                ..Default::default()
            };
            let mut outbox = fixture.outbox(GlobalChunkAllocator, link);
            outbox.push(Output::Offline {
                backlog: fixture.backlog().await?,
                handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
                policy: None,
            });
            {
                let mut running = pin!(transport.write(&mut controlled, None));
                let mut release = Some(release);
                {
                    let mut flushing = pin!(outbox.flush());
                    assert!(poll!(flushing.as_mut()).is_pending());
                    assert!(poll!(running.as_mut()).is_pending());
                    entered.await?;
                    assert!(poll!(flushing.as_mut()).is_pending());
                    assert!(acknowledged.try_recv()?.is_none());
                    assert_eq!(fixture.count().await?, 1);
                    if !matches!(completion, Completion::Cancel) {
                        release
                            .take()
                            .ok_or("missing flush release")?
                            .send(())
                            .map_err(|_| "transport flush cancelled")?;
                        assert!(poll!(running.as_mut()).is_pending());
                        let expected = if matches!(completion, Completion::Failure) {
                            Err(CloseOutcome::TransportError)
                        } else {
                            Ok(())
                        };
                        assert_eq!(poll!(flushing.as_mut()), Poll::Ready(expected));
                    }
                }
                match completion {
                    Completion::Success => {
                        acknowledged.await?;
                        drop(fixture.storage.begin_write().await?);
                        assert_eq!(fixture.count().await?, 0);
                    }
                    Completion::Failure => {
                        assert!(outbox.acknowledgement.is_none());
                        assert_eq!(fixture.count().await?, 1);
                    }
                    Completion::Cancel => {
                        outbox.writer.stop();
                        assert!(poll!(running.as_mut()).is_pending());
                        assert!(release.ok_or("missing flush release")?.send(()).is_err());
                        assert!(outbox.acknowledgement.is_none());
                        assert_eq!(fixture.count().await?, 1);
                    }
                }
                outbox.writer.close(CloseOutcome::StreamEnd).await;
                drop(outbox);
                assert!(poll!(running.as_mut()).is_ready());
            }
            assert!(controlled.written.is_empty());
            assert_eq!(
                controlled.flushed.len(),
                usize::from(matches!(completion, Completion::Success))
            );
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[derive(Clone)]
struct FailingAllocator(Arc<AtomicBool>);

// Successful blocks retain the global allocator's ownership contract.
unsafe impl ChunkAllocator for FailingAllocator {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        if self.0.load(Ordering::Acquire) {
            Err(AllocationError::Exhausted)
        } else {
            GlobalChunkAllocator.allocate(layout)
        }
    }
    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn valid_message_allocation_failure_keeps_the_stored_copy() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE, MESSAGE]).await?;
        let failure = Arc::new(AtomicBool::new(false));
        let mut outbox = fixture.outbox(
            FailingAllocator(failure.clone()),
            ControlledWriter {
                fail_allocation_after_write: Some(failure),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        assert!(outbox.flush().await.is_err());
        assert_eq!(fixture.count().await?, 2);
        assert_eq!(outbox.writer.written.len(), 1);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn acknowledgement_waiting_for_a_writer_cannot_delete_a_recreated_accounts_message() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let owner = fixture.registration.account();
        let mut lifecycle = fixture.storage.begin_write().await?;
        let liveness = fixture.registration.liveness();
        let handler = Offline::new(Default::default());
        let watermark = Cell::new(OfflineSequence::new(1));
        let pending = acknowledge_backlog::<GlobalChunkAllocator>(
            &fixture.storage,
            owner,
            &liveness,
            &handler,
            &watermark,
        );
        let mut pending = Box::pin(pending);
        assert!(poll!(pending.as_mut()).is_pending());
        lifecycle.delete_account(owner).await?;
        lifecycle.clear_offline_messages(owner).await?;
        fixture.router.handle().retire_account(owner).await?;
        lifecycle
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: credentials(),
            })
            .await?;
        let fresh = lifecycle.push_offline_message(owner, 1, MESSAGE).await?;
        assert_eq!(fresh.get(), 2);
        lifecycle.commit().await?;
        pending.await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(fixture.count().await?, 1);
        fixture.finish().await
    })
}

#[test]
fn unretired_session_neither_removes_nor_replays_a_recreated_accounts_messages() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE, MESSAGE]).await?;
        let owner = fixture.registration.account();
        let through = fixture.backlog().await?.through;
        let mut lifecycle = fixture.storage.begin_write().await?;
        lifecycle.delete_account(owner).await?;
        lifecycle.clear_offline_messages(owner).await?;
        lifecycle.commit().await?;
        let mut lifecycle = fixture.storage.begin_write().await?;
        lifecycle
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: credentials(),
            })
            .await?;
        let fresh = lifecycle.push_offline_message(owner, 1, MESSAGE).await?;
        lifecycle.commit().await?;
        assert!(fresh > through);
        let liveness = fixture.registration.liveness();
        assert!(liveness.is_alive());

        let handler = Offline::new(Default::default());
        let stale: Vec<_> = (1..=through.get()).map(OfflineSequence::new).collect();
        let snapshot = fixture.storage.begin_read().await?;
        let page = <Offline as MessageHandler<GlobalChunkAllocator, RedbStorage>>::backlog_page(
            &handler,
            owner,
            &snapshot,
            OfflineSequence::new(0),
            through,
            OfflinePage::new(),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        assert!(page.is_empty());
        for sequence in &stale {
            assert!(
                !<Offline as MessageHandler<GlobalChunkAllocator, RedbStorage>>::replay_contains(
                    &handler, owner, *sequence, &snapshot,
                )
                .await
                .map_err(|error| format!("{error:?}"))?
            );
        }
        drop(snapshot);
        acknowledge_messages::<GlobalChunkAllocator>(
            &fixture.storage,
            owner,
            &liveness,
            &handler,
            &RefCell::new(stale),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        acknowledge_backlog::<GlobalChunkAllocator>(
            &fixture.storage,
            owner,
            &liveness,
            &handler,
            &Cell::new(through),
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        assert_eq!(stored_sequences(&fixture).await?, [fresh.get()]);
        fixture.finish().await
    })
}

#[test]
fn repeated_successful_flushes_coalesce_into_one_worker_and_the_highest_watermark() -> TestResult {
    Runtime::new()?.block_on(async {
        let messages: Vec<&[u8]> = (0..80).map(|_| MESSAGE).collect();
        let fixture = Fixture::new(&messages).await?;
        let writer = fixture.storage.begin_write().await?;
        let (done, acknowledged) = oneshot::channel();
        let handler = Arc::new(AckNotice(PlMutex::new(Some(done))));
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let mut identity = None;
        let backlog = fixture.backlog().await?;
        for (entry, stanza) in backlog.page.iter() {
            let mut page = OfflinePage::new();
            page.push(*entry, stanza);
            page.finish_read(true);
            outbox.push(Output::Offline {
                backlog: Backlog {
                    through: entry.sequence,
                    page,
                },
                handler: handler.clone(),
                policy: None,
            });
            outbox.flush().await.map_err(|error| format!("{error:?}"))?;
            let worker = outbox
                .acknowledgement
                .as_ref()
                .ok_or("missing acknowledgement worker")?;
            assert!(!worker.task.is_finished());
            let original = identity.get_or_insert_with(|| worker.through.clone());
            assert!(Rc::ptr_eq(original, &worker.through));
            assert!(Rc::strong_count(&worker.through) <= 3);
        }
        assert_eq!(
            outbox
                .acknowledgement
                .as_ref()
                .ok_or("missing worker")?
                .through
                .get()
                .get(),
            80
        );
        drop(writer);
        acknowledged.await?;
        drop(fixture.storage.begin_write().await?);
        assert_eq!(fixture.count().await?, 0);
        assert_eq!(outbox.writer.written.len(), 80);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn dropping_the_outbox_cancels_its_pending_acknowledgement_and_replay_can_retry() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let writer = fixture.storage.begin_write().await?;
        let (done, acknowledged) = oneshot::channel();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        (&mut outbox
            .acknowledgement
            .as_mut()
            .ok_or("missing worker")?
            .entered)
            .await?;
        drop(outbox);
        assert!(acknowledged.await.is_err());
        drop(writer);
        assert_eq!(fixture.count().await?, 1);
        let mut retry = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        flush_and_ack(&fixture, &mut retry).await?;
        assert_eq!(fixture.count().await?, 0);
        drop(retry);
        fixture.finish().await
    })
}

#[test]
fn writer_waiting_acknowledgement_does_not_stop_a_healthy_resource_from_draining_live_messages()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let writer = fixture.storage.begin_write().await?;
        let (done, acknowledged) = oneshot::channel();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        for _ in 0..80 {
            let stanza = outbox
                .parse_stored(
                    b"<message xmlns='jabber:client' to='bob@localhost/phone'/>",
                    StoredKind::Message,
                )
                .await
                .map_err(|_| "invalid live message")?;
            fixture.router.handle().route_full(stanza).await?;
            let live = fixture
                .registration
                .recv()
                .await
                .ok_or("missing live delivery")?;
            outbox
                .drain_mailbox(&fixture.registration, live)
                .await
                .map_err(|error| format!("{error:?}"))?;
        }
        assert_eq!(outbox.writer.written.len(), 81);
        assert!(fixture.registration.liveness().is_alive());
        drop(writer);
        acknowledged.await?;
        drop(fixture.storage.begin_write().await?);
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn acknowledgement_preserves_a_message_stored_after_the_replay_snapshot() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let backlog = fixture.backlog().await?;
        let mut writer = fixture.storage.begin_write().await?;
        let fresh = writer
            .push_offline_message(fixture.registration.account(), 1, MESSAGE)
            .await?;
        assert_eq!(fresh.get(), 2);
        let (done, acknowledged) = oneshot::channel();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog,
            handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        writer.commit().await?;
        acknowledged.await?;
        drop(fixture.storage.begin_write().await?);
        let remaining = fixture.backlog().await?;
        assert_eq!(remaining.page.len(), 1);
        assert_eq!(
            remaining
                .page
                .iter()
                .next()
                .ok_or("missing message")?
                .0
                .sequence,
            fresh
        );
        drop(outbox);
        fixture.finish().await
    })
}

struct ControlledAcknowledgement {
    fail: AtomicBool,
    calls: AtomicUsize,
}

impl<A: ChunkAllocator> MessageHandler<A, RedbStorage> for ControlledAcknowledgement {
    fn acknowledge<'a>(
        &'a self,
        account: &'a AccountKey,
        through: OfflineSequence,
        transaction: &'a mut lonewolf_storage::RedbWrite,
    ) -> lonewolf_extension::ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail.load(Ordering::Acquire) {
                return Err(HandlerError::Internal {
                    condition: StanzaErrorCondition::InternalServerError,
                    failure: storage_failure(
                        crate::delivery::failure_tests::seeded_error(
                            lonewolf_storage::StorageErrorKind::Unavailable,
                        ),
                        "offline_acknowledge",
                    ),
                });
            }
            <Offline as MessageHandler<A, RedbStorage>>::acknowledge(
                &Offline::new(Default::default()),
                account,
                through,
                transaction,
            )
            .await
        })
    }
}

#[test]
fn failed_acknowledgement_runs_once_and_restarts_for_the_same_watermark_after_a_later_flush()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let handler = Arc::new(ControlledAcknowledgement {
            fail: AtomicBool::new(true),
            calls: AtomicUsize::new(0),
        });
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: handler.clone(),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        (&mut outbox
            .acknowledgement
            .as_mut()
            .ok_or("missing worker")?
            .task)
            .await?;
        assert_eq!(fixture.count().await?, 1);
        for _ in 0..10 {
            outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        }
        assert_eq!(handler.calls.load(Ordering::Relaxed), 1);
        assert!(
            outbox
                .acknowledgement
                .as_ref()
                .ok_or("missing worker")?
                .task
                .is_finished()
        );
        handler.fail.store(false, Ordering::Release);
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: handler.clone(),
            policy: None,
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        (&mut outbox
            .acknowledgement
            .as_mut()
            .ok_or("missing retry worker")?
            .task)
            .await?;
        assert_eq!(handler.calls.load(Ordering::Relaxed), 2);
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

fn certificate_monitor() -> super::super::certificate::ValidityMonitor {
    let clock = super::super::certificate::Clock::manual();
    let now = clock.now();
    super::super::certificate::ValidityMonitor {
        clock,
        validity: Cell::new(crate::hosts::client_identity::ClientValidity {
            recheck_at: now,
            valid_until: now + Duration::from_secs(1),
        }),
    }
}

#[test]
fn certificate_revalidation_keeps_the_outbox_draining() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        let monitor = certificate_monitor();
        let revalidating = Cell::new(false);
        let flushed = monitor
            .interrupt(
                pin!(async {
                    outbox.push(Output::Offline {
                        backlog: fixture
                            .backlog()
                            .await
                            .map_err(|_| CloseOutcome::InternalError)?,
                        handler: Arc::new(Offline::new(Default::default())),
                        policy: None,
                    });
                    outbox.flush().await
                }),
                |_| {
                    revalidating.set(true);
                    std::future::pending()
                },
            )
            .await;
        assert_eq!(flushed, Ok(()));
        assert!(revalidating.get());
        assert_eq!(outbox.writer.written.len(), 1);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn certificate_expiry_interrupts_a_blocked_outbox_write() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let (entered, writing) = oneshot::channel();
        let (_release, blocked) = oneshot::channel();
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            ControlledWriter {
                flush_entered: Some(entered),
                flush_release: Some(blocked),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        let monitor = certificate_monitor();
        let mut validity = monitor.validity.get();
        validity.valid_until = monitor.clock.now() + Duration::from_millis(30);
        monitor.validity.set(validity);
        let mut flush = Box::pin(outbox.flush());
        let mut operation = Box::pin(monitor.interrupt(flush.as_mut(), |_| std::future::pending()));
        match select(writing, operation.as_mut()).await {
            Either::Left((entered, _)) => entered?,
            Either::Right(_) => return Err("outbox write completed before expiry".into()),
        }
        monitor.clock.advance(Duration::from_millis(30));
        assert_eq!(operation.await, Err(CloseOutcome::CertificateInvalid));
        drop(flush);
        assert_eq!(fixture.count().await?, 1);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn account_retirement_wins_while_certificate_revalidation_is_pending() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let monitor = certificate_monitor();
        let revalidating = Cell::new(false);
        let work = pin!(std::future::pending::<Result<(), CloseOutcome>>());
        let session = monitor.interrupt(work, |_| {
            revalidating.set(true);
            std::future::pending()
        });
        let mut session = Box::pin(session);
        assert!(futures_util::poll!(session.as_mut()).is_pending());
        assert!(revalidating.get());
        fixture.router.handle().retire_account(fixture.registration.account()).await?;
        let retired = pin!(fixture.registration.wait_retired());
        let retirement = select(retired, session.as_mut()).await;
        assert!(matches!(retirement, Either::Left((Ok(retired), _)) if retired.cause == RetireCause::AccountDeleted));
        drop(session);
        fixture.finish().await
    })
}

#[test]
fn late_certificate_revalidation_cannot_retire_a_replacement_resource() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let monitor = certificate_monitor();
        let executor = lonewolf_util::blocking::BlockingExecutor::new(NonZeroUsize::MIN);
        let (entered, started) = std::sync::mpsc::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let (done, completed) = oneshot::channel();
        let blocked = PlMutex::new(Some(blocked));
        let entered = PlMutex::new(Some(entered));
        let done = PlMutex::new(Some(done));
        let work = pin!(std::future::pending::<Result<(), CloseOutcome>>());
        let session = monitor.interrupt(work, |_| {
            let blocked = blocked.lock().take();
            let entered = entered.lock().take();
            let done = done.lock().take();
            let executor = executor.clone();
            async move {
                executor
                    .run(move || {
                        if let Some(entered) = entered {
                            let _ = entered.send(());
                        }
                        if let Some(blocked) = blocked {
                            let _ = blocked.recv();
                        }
                        if let Some(done) = done {
                            let _ = done.send(());
                        }
                        Err(CloseOutcome::CertificateInvalid)
                    })
                    .await
            }
        });
        let mut session = Box::pin(session);
        assert!(futures_util::poll!(session.as_mut()).is_pending());
        started.recv_timeout(Duration::from_secs(5))?;
        fixture
            .router
            .handle()
            .retire_account(fixture.registration.account())
            .await?;
        let replacement = fixture
            .router
            .handle()
            .register(
                fixture.registration.account(),
                Some("phone"),
                NonZeroUsize::MIN,
            )
            .await?;
        fixture.registration.wait_retired().await?;
        drop(session);
        release.send(())?;
        completed.await?;
        assert!(replacement.liveness().is_alive());
        let mut replacement_outbox =
            fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        replacement_outbox.liveness = replacement.liveness();
        replacement_outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        replacement_outbox
            .flush()
            .await
            .map_err(|outcome| format!("{outcome:?}"))?;
        assert_eq!(replacement_outbox.writer.written.len(), 1);
        drop(replacement_outbox);
        drop(replacement);
        fixture.finish().await
    })
}

#[test]
fn shutdown_interrupts_pending_certificate_revalidation() -> TestResult {
    Runtime::new()?.block_on(async {
        let listener = compio::net::TcpListener::bind("127.0.0.1:0").await?;
        let socket = compio::net::TcpStream::connect(listener.local_addr()?).await?;
        let (_peer, _) = listener.accept().await?;
        let (stop, shutdown) = oneshot::channel();
        let context = close::CloseContext {
            socket,
            shutdown: async move { shutdown.await.unwrap_or_else(|_| std::time::Instant::now()) }
                .boxed_local()
                .shared(),
            phase_deadline: None,
        };
        let monitor = certificate_monitor();
        let revalidating = Cell::new(false);
        let work = pin!(std::future::pending::<Result<(), CloseOutcome>>());
        let session = context.interrupt(monitor.interrupt(work, |_| {
            revalidating.set(true);
            std::future::pending()
        }));
        let mut session = Box::pin(session);
        assert!(futures_util::poll!(session.as_mut()).is_pending());
        assert!(revalidating.get());
        stop.send(std::time::Instant::now())
            .map_err(|_| "shutdown receiver closed")?;
        assert_eq!(session.await, Err(CloseOutcome::SystemShutdown));
        Ok(())
    })
}

pub(super) fn routed_presence(
    from: &str,
    to: Option<&str>,
    kind: PresenceType,
) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let mut arena = Arena::try_new(Default::default())?;
    let from = Jid::parse_in(from, &mut arena)?;
    let to = to.map(|to| Jid::parse_in(to, &mut arena)).transpose()?;
    let stanza = Stanza::builder_in(
        StanzaType::Presence(kind),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(to)?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn cancelled_terminal_owner_keeps_directed_withdrawal_and_replacement_grants() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(&[]).await?;
        let handle = fixture.router.handle();
        let mut arena = Arena::try_new(Default::default())?;
        let alice =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let observer = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        fixture
            .registration
            .handle()
            .directed_presence(
                routed_presence(
                    "bob@localhost/phone",
                    Some("alice@localhost/desk"),
                    PresenceType::Available,
                )?,
                true,
            )
            .await?;
        assert_eq!(observer.take_queued().len(), 1);
        let ((), mut blocker) = handle
            .order()
            .fix(vec![fixture.registration.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        blocker.turn().await;
        let pending = Pending::spawn(
            fixture.work.start(),
            PresenceContext {
                session: fixture.registration.handle(),
                router: handle.clone(),
                storage: fixture.storage.clone(),
                allocator: GlobalChunkAllocator,
                work: fixture.work.handle(),
            }
            .end(
                ResourcePresence::default(),
                routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?,
            ),
        );
        assert!(fixture.registration.recv().await.is_none());
        drop(pending);
        let unavailable = observer.recv().await.ok_or("missing terminal withdrawal")?;
        assert_eq!(
            unavailable.stanza.resolve()?.stanza_type(),
            StanzaType::Presence(PresenceType::Unavailable)
        );
        let replacement = handle
            .register(
                fixture.registration.account(),
                Some("phone"),
                NonZeroUsize::MIN,
            )
            .await?;
        replacement
            .handle()
            .directed_presence(
                routed_presence(
                    "bob@localhost/phone",
                    Some("alice@localhost/desk"),
                    PresenceType::Available,
                )?,
                true,
            )
            .await?;
        assert_eq!(observer.take_queued().len(), 1);
        drop(blocker);
        fixture.work.drain().await;
        assert!(observer.take_queued().is_empty());
        let jid = Jid::parse_in("alice@localhost/desk", &mut arena)?.resolve(&arena)?;
        assert!(
            handle
                .has_directed_grant(replacement.account(), replacement.resource(), jid)
                .await?
        );
        drop((replacement, observer));
        fixture.finish().await
    })
}

#[test]
fn cancelled_global_unavailable_keeps_directed_delivery_inside_ticket_owner() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(&[]).await?;
        let handle = fixture.router.handle();
        let mut arena = Arena::try_new(Default::default())?;
        let alice =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let observer = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        fixture
            .registration
            .handle()
            .directed_presence(
                routed_presence(
                    "bob@localhost/phone",
                    Some("alice@localhost/desk"),
                    PresenceType::Available,
                )?,
                true,
            )
            .await?;
        observer.take_queued();
        let ((), mut blocker) = handle
            .order()
            .fix(vec![fixture.registration.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        blocker.turn().await;
        let ((), ticket) = handle
            .order()
            .fix(vec![fixture.registration.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        let work = PresenceWork {
            context: PresenceContext {
                session: fixture.registration.handle(),
                router: handle.clone(),
                storage: fixture.storage.clone(),
                allocator: GlobalChunkAllocator,
                work: fixture.work.handle(),
            },
            service_presence: None,
            completion: None,
            priority: None,
            routed: routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?,
            unavailable: None,
            audience: None,
            backlog: None,
            snapshot: None,
        };
        drop(after_turn(
            fixture.work.start(),
            ticket,
            None,
            move |_: Vec<MailboxEntry<GlobalChunkAllocator>>, ticket| work.run(ticket),
        ));
        drop(blocker);
        fixture.work.drain().await;
        assert_eq!(observer.take_queued().len(), 1);
        let jid = Jid::parse_in("alice@localhost/desk", &mut arena)?.resolve(&arena)?;
        assert!(
            !handle
                .has_directed_grant(
                    fixture.registration.account(),
                    fixture.registration.resource(),
                    jid
                )
                .await?
        );
        Pending::spawn(
            fixture.work.start(),
            PresenceContext {
                session: fixture.registration.handle(),
                router: handle,
                storage: fixture.storage.clone(),
                allocator: GlobalChunkAllocator,
                work: fixture.work.handle(),
            }
            .end(
                ResourcePresence::default(),
                routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?,
            ),
        )
        .finished()
        .await
        .ok_or("missing terminal result")?
        .map_err(|error| format!("{error:?}"))?;
        assert!(observer.take_queued().is_empty());
        drop(observer);
        fixture.finish().await
    })
}

#[test]
fn terminal_claim_prevents_pending_global_unavailable_from_withdrawing_twice() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(&[]).await?;
        let handle = fixture.router.handle();
        let mut arena = Arena::try_new(Default::default())?;
        let alice =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let observer = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        fixture
            .registration
            .handle()
            .directed_presence(
                routed_presence(
                    "bob@localhost/phone",
                    Some("alice@localhost/desk"),
                    PresenceType::Available,
                )?,
                true,
            )
            .await?;
        observer.take_queued();
        let ((), mut blocker) = handle
            .order()
            .fix(vec![fixture.registration.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        blocker.turn().await;
        let ((), ticket) = handle
            .order()
            .fix(vec![fixture.registration.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        let work = PresenceWork {
            context: PresenceContext {
                session: fixture.registration.handle(),
                router: handle.clone(),
                storage: fixture.storage.clone(),
                allocator: GlobalChunkAllocator,
                work: fixture.work.handle(),
            },
            service_presence: None,
            completion: None,
            priority: None,
            routed: routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?,
            unavailable: None,
            audience: None,
            backlog: None,
            snapshot: None,
        };
        drop(after_turn(
            fixture.work.start(),
            ticket,
            None,
            move |_: Vec<MailboxEntry<GlobalChunkAllocator>>, ticket| work.run(ticket),
        ));
        Pending::spawn(
            fixture.work.start(),
            PresenceContext {
                session: fixture.registration.handle(),
                router: handle,
                storage: fixture.storage.clone(),
                allocator: GlobalChunkAllocator,
                work: fixture.work.handle(),
            }
            .end(
                ResourcePresence::default(),
                routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?,
            ),
        )
        .finished()
        .await
        .ok_or("missing terminal result")?
        .map_err(|error| format!("{error:?}"))?;
        assert_eq!(observer.take_queued().len(), 1);
        drop(blocker);
        fixture.work.drain().await;
        assert!(observer.take_queued().is_empty());
        drop(observer);
        fixture.finish().await
    })
}

#[test]
fn iq_order_wait_rechecks_directed_grants_replacement_deletion_and_source_retirement() -> TestResult
{
    Runtime::new()?.block_on(async {
        for action in 0..5 {
            let fixture = Fixture::new(&[]).await?;
            let router = fixture.router.handle();
            let mut arena = Arena::try_new(Default::default())?;
            let to = Jid::parse_in("alice@localhost/desk", &mut arena)?;
            let target_account = AccountKey::try_from(to.resolve(&arena)?.bare())?;
            let target = router
                .register(&target_account, Some("desk"), NonZeroUsize::MIN)
                .await?;
            target
                .handle()
                .directed_presence(
                    routed_presence(
                        "alice@localhost/desk",
                        Some("bob@localhost/phone"),
                        PresenceType::Available,
                    )?,
                    true,
                )
                .await?;
            fixture.registration.take_queued();
            let from = Jid::parse_in("bob@localhost/phone", &mut arena)?;
            let query = Element::builder_in("query", "urn:test:iq", &mut arena)?.build()?;
            let stanza = Stanza::builder_in(
                StanzaType::Iq(IqType::Get),
                StanzaNamespace::Client,
                &mut arena,
            )
            .from(Some(from))?
            .to(Some(to))?
            .id(Some("waiting"))?
            .child(query)?
            .build()?;
            let ((), mut blocker) = router
                .order()
                .fix(vec![target_account.clone()], async {
                    Ok::<_, RouterError>(())
                })
                .await?;
            blocker.turn().await;
            let ((), ticket) = router
                .order()
                .fix(
                    vec![
                        target_account.clone(),
                        fixture.registration.account().clone(),
                    ],
                    async { Ok::<_, RouterError>(()) },
                )
                .await?;
            let source = fixture.registration.account().clone();
            let liveness = fixture.registration.liveness();
            let worker_router = router.clone();
            let storage = fixture.storage.clone();
            let worker_target = target_account.clone();
            let pending = Pending::spawn(fixture.work.start(), async move {
                ResourceIqWork {
                    source: Some(source),
                    liveness: Some(liveness),
                    router: &worker_router,
                    storage: &storage,
                    target: worker_target,
                    request: true,
                    input: RoutedStanza::from_parts(stanza, arena),
                }
                .admit(false, ticket)
                .await
            });
            let mut replacement = None;
            match action {
                1 => {
                    target
                        .handle()
                        .directed_presence(
                            routed_presence(
                                "alice@localhost/desk",
                                Some("bob@localhost/phone"),
                                PresenceType::Unavailable,
                            )?,
                            false,
                        )
                        .await?;
                }
                2 => {
                    router.retire_account(&target_account).await?;
                    replacement = Some(
                        router
                            .register(&target_account, Some("desk"), NonZeroUsize::MIN)
                            .await?,
                    );
                }
                3 => router.retire_account(&target_account).await?,
                4 => {
                    router
                        .retire_account(fixture.registration.account())
                        .await?
                }
                _ => {}
            }
            drop(blocker);
            let result = pending.finished().await.ok_or("missing IQ outcome")?;
            if action == 0 {
                result?;
                assert_eq!(target.take_queued().len(), 1);
            } else {
                assert_eq!(
                    result,
                    if action == 4 {
                        Ok(())
                    } else {
                        Err(RouterError::NotFound)
                    }
                );
                assert!(target.take_queued().is_empty());
                if let Some(replacement) = &replacement {
                    assert!(replacement.take_queued().is_empty());
                }
            }
            drop((target, replacement));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn iq_visibility_reads_prior_roster_revocation_while_delivery_waits_on_order() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_storage::roster::{
            RosterItem, RosterSubscription, RosterWrites, SubscriptionState,
        };
        let mut fixture = Fixture::new(&[]).await?;
        let mut catalog = lonewolf_extension::Extensions::default();
        catalog.register(Arc::new(lonewolf_extension::roster::Roster::new(
            Default::default(),
        )))?;
        fixture.router = fixture
            .router
            .with_extensions(std::collections::BTreeMap::from([(
                "localhost".into(),
                catalog.enable_host("localhost", ["roster"])?,
            )]));
        let router = fixture.router.handle();
        let mut arena = Arena::try_new(Default::default())?;
        let from = Jid::parse_in("alice@localhost/desk", &mut arena)?;
        let account = AccountKey::try_from(from.resolve(&arena)?.bare())?;
        let source = router
            .register(&account, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let owner = fixture.registration.account().clone();
        let contact = RosterJid::from(&account);
        let mut transaction = fixture.storage.begin_write().await?;
        transaction
            .put_roster_item(
                &owner,
                &RosterItem {
                    jid: contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::From,
                        ..Default::default()
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        transaction.commit().await?;
        let to = Jid::parse_in("bob@localhost/phone", &mut arena)?;
        let query = Element::builder_in("query", "urn:test:iq", &mut arena)?.build()?;
        let stanza = Stanza::builder_in(
            StanzaType::Iq(IqType::Get),
            StanzaNamespace::Client,
            &mut arena,
        )
        .from(Some(from))?
        .to(Some(to))?
        .id(Some("revoked"))?
        .child(query)?
        .build()?;
        let work = ResourceIqWork {
            source: Some(account.clone()),
            liveness: Some(source.liveness()),
            router: &router,
            storage: &fixture.storage,
            target: owner.clone(),
            request: true,
            input: RoutedStanza::from_parts(stanza, arena),
        };
        let mut transaction = fixture.storage.begin_write().await?;
        transaction.remove_roster_item(&owner, &contact).await?;
        let ((), mut blocker) = router
            .order()
            .fix(vec![owner, account], transaction.commit())
            .await?;
        blocker.turn().await;
        let ResourceAuthorization::Allowed {
            work,
            subscribed,
            ticket,
        } = work.authorize().await?
        else {
            return Err("unexpected policy rejection".into());
        };
        assert!(!subscribed);
        {
            let mut admission = std::pin::pin!(work.admit(subscribed, ticket));
            assert!(poll!(admission.as_mut()).is_pending());
            drop(blocker);
            assert_eq!(admission.await, Err(RouterError::NotFound));
        }
        assert!(fixture.registration.take_queued().is_empty());
        drop(source);
        fixture.finish().await?;
        Ok(())
    })
}

async fn subscription_effects(
    transaction: &mut RedbWrite,
    stanza: &RoutedStanza<GlobalChunkAllocator>,
    kind: PresenceRequestType,
    delivery: &RouterDelivery<GlobalChunkAllocator>,
) -> TestResult<lonewolf_extension::Effects<GlobalChunkAllocator>> {
    let (sender, target) = presence_addresses(stanza).map_err(|error| format!("{error:?}"))?;
    <lonewolf_extension::roster::Roster as lonewolf_extension::presence::PresenceHandler<
        GlobalChunkAllocator,
        RedbStorage,
    >>::receive(
        &Default::default(),
        PresenceRequest {
            kind,
            sender,
            target,
            stanza,
            record: None,
        },
        transaction,
        delivery,
    )
    .await
    .map_err(|error| format!("{error:?}").into())
}

async fn subscription_fixture() -> TestResult<(Fixture, Registration<GlobalChunkAllocator>)> {
    subscription_fixture_with_mailbox(MailboxBudget::PRODUCTION).await
}

async fn subscription_fixture_with_mailbox(
    budget: MailboxBudget,
) -> TestResult<(Fixture, Registration<GlobalChunkAllocator>)> {
    let fixture = Fixture::with_mailbox(&[], budget).await?;
    let router = fixture.router.handle();
    let mut arena = Arena::try_new(Default::default())?;
    let target =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let mut tx = fixture.storage.begin_write().await?;
    tx.create_account(NewAccount {
        key: target.clone(),
        credentials: credentials(),
    })
    .await?;
    subscription_effects(
        &mut tx,
        &routed_presence(
            "bob@localhost",
            Some("alice@localhost"),
            PresenceType::Subscribe,
        )?,
        PresenceRequestType::Subscribe,
        &RouterDelivery::new(
            &router,
            &fixture.storage,
            &GlobalChunkAllocator,
            Some(&fixture.registration),
        ),
    )
    .await?;
    tx.commit().await?;
    let target = router
        .register(&target, Some("desk"), NonZeroUsize::MIN)
        .await?;
    target
        .handle()
        .tag(lonewolf_extension::delivery::SessionTag::Interested)
        .await?;
    fixture
        .registration
        .handle()
        .tag(lonewolf_extension::delivery::SessionTag::Interested)
        .await?;
    Ok((fixture, target))
}

#[test]
fn subscription_admission_linearizes_at_lookup_before_or_after_replacement() -> TestResult {
    Runtime::new()?.block_on(async {
        for replace_before in [false, true] {
            let (fixture, original) = subscription_fixture().await?;
            let router = fixture.router.handle();
            let original_token = router
                .resource_match(original.account(), "desk")
                .await?
                .ok_or("missing original")?
                .token;
            let mut tx = fixture.storage.begin_write().await?;
            let mut arena = Arena::try_new(Default::default())?;
            let target = Jid::parse_in("alice@localhost/desk", &mut arena)?;
            let replacement = if replace_before {
                router.retire_account(original.account()).await?;
                Some(
                    router
                        .register(original.account(), Some("desk"), NonZeroUsize::MIN)
                        .await?,
                )
            } else {
                None
            };
            // The shard lookup admits this bare operation while the writer excludes account changes.
            let witness = subscription_target(&router, &tx, target.resolve(&arena)?)
                .await
                .map_err(|error| format!("{error:?}"))?
                .ok_or("missing target admission")?;
            let replacement = match replacement {
                Some(replacement) => replacement,
                None => {
                    router.retire_account(original.account()).await?;
                    router
                        .register(original.account(), Some("desk"), NonZeroUsize::MIN)
                        .await?
                }
            };
            let replacement_token = router
                .resource_match(original.account(), "desk")
                .await?
                .ok_or("missing replacement")?
                .token;
            assert_ne!(original_token, replacement_token);
            assert_eq!(
                witness.token,
                if replace_before {
                    replacement_token
                } else {
                    original_token
                }
            );
            replacement
                .handle()
                .tag(lonewolf_extension::delivery::SessionTag::Interested)
                .await?;
            let delivery = RouterDelivery::new(
                &router,
                &fixture.storage,
                &GlobalChunkAllocator,
                Some(&fixture.registration),
            );
            let effects = subscription_effects(
                &mut tx,
                &routed_presence(
                    "bob@localhost",
                    Some("alice@localhost"),
                    PresenceType::Unsubscribe,
                )?,
                PresenceRequestType::Unsubscribe,
                &delivery,
            )
            .await?;
            let committed = commit_and_deliver(
                fixture.work.start(),
                Arc::clone(router.order()),
                tx,
                effects,
                delivery,
                None,
                EffectsDiagnostics {
                    identity: crate::delivery::EffectsIdentity::Account(
                        fixture.registration.account().clone(),
                    ),
                    commit_operation: "presence_subscription_commit",
                    delivery_operation: "presence_subscription_effects",
                },
            );
            assert!(matches!(committed.finished().await, Some(Ok(_))));
            assert_eq!(
                witness.token,
                if replace_before {
                    replacement_token
                } else {
                    original_token
                }
            );
            let notification = replacement
                .recv()
                .await
                .ok_or("missing bare notification")?;
            assert_eq!(
                notification.stanza.resolve()?.stanza_type(),
                StanzaType::Presence(PresenceType::Unsubscribe)
            );
            assert_eq!(
                notification
                    .stanza
                    .resolve()?
                    .to()?
                    .ok_or("missing target")?
                    .as_str(),
                "alice@localhost"
            );
            assert!(replacement.take_queued().is_empty());
            let snapshot = fixture.storage.begin_read().await?;
            use lonewolf_storage::roster::RosterReads;
            assert!(
                snapshot
                    .pending_requests(original.account())
                    .await?
                    .is_empty()
            );
            let roster = snapshot
                .roster(fixture.registration.account(), RosterQuota::default())
                .await?;
            assert_eq!(roster.version.get(), 2);
            assert!(!roster.items[0].subscription.pending_out);
            drop(snapshot);
            drop((original, replacement));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn subscription_admission_ignores_deleted_accounts_and_does_not_survive_rollback() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_storage::roster::RosterReads;
        for deleted in [false, true] {
            let (fixture, target) = subscription_fixture().await?;
            let router = fixture.router.handle();
            let mut arena = Arena::try_new(Default::default())?;
            let jid = Jid::parse_in("alice@localhost/desk", &mut arena)?;
            let mut tx = fixture.storage.begin_write().await?;
            if deleted {
                tx.delete_account(target.account()).await?;
                tx.commit().await?;
                tx = fixture.storage.begin_write().await?;
                assert!(
                    router
                        .resource_match(target.account(), "desk")
                        .await?
                        .is_some()
                );
                assert!(
                    subscription_target(&router, &tx, jid.resolve(&arena)?)
                        .await
                        .map_err(|error| format!("{error:?}"))?
                        .is_none()
                );
            } else {
                assert!(
                    subscription_target(&router, &tx, jid.resolve(&arena)?)
                        .await
                        .map_err(|error| format!("{error:?}"))?
                        .is_some()
                );
                let delivery = RouterDelivery::new(
                    &router,
                    &fixture.storage,
                    &GlobalChunkAllocator,
                    Some(&fixture.registration),
                );
                subscription_effects(
                    &mut tx,
                    &routed_presence(
                        "bob@localhost",
                        Some("alice@localhost"),
                        PresenceType::Unsubscribe,
                    )?,
                    PresenceRequestType::Unsubscribe,
                    &delivery,
                )
                .await?;
                drop(tx);
                router.retire_account(target.account()).await?;
                tx = fixture.storage.begin_write().await?;
                assert!(
                    subscription_target(&router, &tx, jid.resolve(&arena)?)
                        .await
                        .map_err(|error| format!("{error:?}"))?
                        .is_none()
                );
            }
            drop(tx);
            let snapshot = fixture.storage.begin_read().await?;
            assert_eq!(snapshot.pending_requests(target.account()).await?.len(), 1);
            let roster = snapshot
                .roster(fixture.registration.account(), RosterQuota::default())
                .await?;
            assert_eq!(roster.version.get(), 1);
            assert!(roster.items[0].subscription.pending_out);
            assert!(fixture.registration.take_queued().is_empty());
            assert!(target.take_queued().is_empty());
            drop(snapshot);
            drop(target);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn admitted_subscription_writer_and_detached_effects_precede_deletion_and_recreation() -> TestResult
{
    Runtime::new()?.block_on(async {
        use lonewolf_storage::roster::RosterReads;
        let (mut fixture, target) = subscription_fixture().await?;
        let router = fixture.router.handle();
        let mut arena = Arena::try_new(Default::default())?;
        let jid = Jid::parse_in("alice@localhost/desk", &mut arena)?;
        let mut tx = fixture.storage.begin_write().await?;
        assert!(
            subscription_target(&router, &tx, jid.resolve(&arena)?)
                .await
                .map_err(|error| format!("{error:?}"))?
                .is_some()
        );
        let mut deletion = Box::pin(fixture.storage.begin_write());
        assert!(poll!(deletion.as_mut()).is_pending());
        let ((), blocker) = router
            .order()
            .fix(vec![target.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        let delivery = RouterDelivery::new(
            &router,
            &fixture.storage,
            &GlobalChunkAllocator,
            Some(&fixture.registration),
        );
        let effects = subscription_effects(
            &mut tx,
            &routed_presence(
                "bob@localhost",
                Some("alice@localhost"),
                PresenceType::Unsubscribe,
            )?,
            PresenceRequestType::Unsubscribe,
            &delivery,
        )
        .await?;
        let committed = commit_and_deliver(
            fixture.work.start(),
            Arc::clone(router.order()),
            tx,
            effects,
            delivery,
            None,
            EffectsDiagnostics {
                identity: crate::delivery::EffectsIdentity::Account(
                    fixture.registration.account().clone(),
                ),
                commit_operation: "presence_subscription_commit",
                delivery_operation: "presence_subscription_effects",
            },
        );
        let mut deletion = deletion.await?;
        let snapshot = fixture.storage.begin_read().await?;
        assert!(
            snapshot
                .pending_requests(target.account())
                .await?
                .is_empty()
        );
        assert_eq!(
            snapshot
                .roster(fixture.registration.account(), RosterQuota::default())
                .await?
                .version
                .get(),
            2
        );
        drop(snapshot);
        router
            .retire_account(fixture.registration.account())
            .await?;
        drop(committed);
        assert!(target.take_queued().is_empty());
        deletion.delete_account(target.account()).await?;
        let cleanup =
            <lonewolf_extension::roster::Roster as lonewolf_extension::account::AccountHandler<
                GlobalChunkAllocator,
                RedbStorage,
            >>::forget_account(
                &Default::default(),
                &mut deletion,
                target.account(),
                Arc::new(fixture.storage.begin_read().await?),
                &RouterDelivery::new(&router, &fixture.storage, &GlobalChunkAllocator, None),
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        let ((), mut retirement) = router.order().fix_all(deletion.commit()).await?;
        assert!(retirement.turn().now_or_never().is_none());
        drop(blocker);
        retirement.turn().await;
        let notification = target
            .recv()
            .await
            .ok_or("lost withdrawal after requester retirement")?;
        assert_eq!(
            notification.stanza.resolve()?.stanza_type(),
            StanzaType::Presence(PresenceType::Unsubscribe)
        );
        cleanup(&RouterDelivery::new(
            &router,
            &fixture.storage,
            &GlobalChunkAllocator,
            None,
        ))
        .await?;
        router.retire_account(target.account()).await?;
        drop(retirement);
        fixture.work.drain().await;
        let mut recreation = fixture.storage.begin_write().await?;
        recreation
            .create_account(NewAccount {
                key: target.account().clone(),
                credentials: credentials(),
            })
            .await?;
        recreation.commit().await?;
        let replacement = router
            .register(target.account(), Some("desk"), NonZeroUsize::MIN)
            .await?;
        let snapshot = fixture.storage.begin_read().await?;
        assert!(
            snapshot
                .roster(target.account(), RosterQuota::default())
                .await?
                .items
                .is_empty()
        );
        assert_eq!(
            snapshot
                .roster(target.account(), RosterQuota::default())
                .await?
                .version
                .get(),
            0
        );
        assert!(
            snapshot
                .pending_requests(target.account())
                .await?
                .is_empty()
        );
        assert!(replacement.take_queued().is_empty());
        drop(snapshot);
        drop((target, replacement));
        fixture.finish().await
    })
}

#[test]
fn admitted_pending_withdrawal_keeps_healthy_effects_under_mailbox_pressure_and_cancellation()
-> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_storage::roster::RosterReads;
        let (mut fixture, target) =
            subscription_fixture_with_mailbox(MailboxBudget::entries(48, 64)).await?;
        let router = fixture.router.handle();
        let sibling = router
            .register(
                target.account(),
                Some("phone"),
                NonZeroUsize::new(2).ok_or("zero limit")?,
            )
            .await?;
        sibling
            .handle()
            .tag(lonewolf_extension::delivery::SessionTag::Interested)
            .await?;
        for _ in 0..48 {
            router
                .route_full(routed_presence(
                    "bob@localhost",
                    Some("alice@localhost/desk"),
                    PresenceType::Available,
                )?)
                .await?;
        }
        let mut tx = fixture.storage.begin_write().await?;
        let mut arena = Arena::try_new(Default::default())?;
        let jid = Jid::parse_in("alice@localhost/desk", &mut arena)?;
        assert!(
            subscription_target(&router, &tx, jid.resolve(&arena)?)
                .await
                .map_err(|error| format!("{error:?}"))?
                .is_some()
        );
        let ((), blocker) = router
            .order()
            .fix(vec![target.account().clone()], async {
                Ok::<_, RouterError>(())
            })
            .await?;
        let delivery = RouterDelivery::new(
            &router,
            &fixture.storage,
            &GlobalChunkAllocator,
            Some(&fixture.registration),
        );
        let effects = subscription_effects(
            &mut tx,
            &routed_presence(
                "bob@localhost",
                Some("alice@localhost"),
                PresenceType::Unsubscribe,
            )?,
            PresenceRequestType::Unsubscribe,
            &delivery,
        )
        .await?;
        let committed = commit_and_deliver(
            fixture.work.start(),
            Arc::clone(router.order()),
            tx,
            effects,
            delivery,
            None,
            EffectsDiagnostics {
                identity: crate::delivery::EffectsIdentity::Account(
                    fixture.registration.account().clone(),
                ),
                commit_operation: "presence_subscription_commit",
                delivery_operation: "presence_subscription_effects",
            },
        );
        drop(fixture.storage.begin_write().await?);
        router
            .retire_account(fixture.registration.account())
            .await?;
        drop(committed);
        assert!(sibling.take_queued().is_empty());
        drop(blocker);
        fixture.work.drain().await;
        assert!(target.liveness().is_alive());
        assert_eq!(target.take_queued().len(), 48);
        assert_eq!(
            sibling
                .recv()
                .await
                .ok_or("lost sibling notification")?
                .stanza
                .resolve()?
                .stanza_type(),
            StanzaType::Presence(PresenceType::Unsubscribe)
        );
        assert!(sibling.take_queued().is_empty());
        let snapshot = fixture.storage.begin_read().await?;
        assert!(
            snapshot
                .pending_requests(target.account())
                .await?
                .is_empty()
        );
        assert_eq!(
            snapshot
                .roster(fixture.registration.account(), RosterQuota::default())
                .await?
                .version
                .get(),
            2
        );
        drop(snapshot);
        drop((target, sibling));
        fixture.finish().await
    })
}

#[test]
fn core_begin_failure_keeps_stream_close_outcome() -> TestResult {
    use crate::delivery::failure_tests::{KINDS, seeded_error};
    let mut arena = Arena::try_new(Default::default())?;
    let account =
        AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    for kind in KINDS {
        for operation in [
            "iq_get_begin_read",
            "iq_set_begin_write",
            "resource_iq_begin_read",
            "presence_probe_begin_read",
            "presence_snapshot_begin_read",
            "presence_subscription_begin_write",
            "presence_terminal_begin_read",
            "offline_store_begin_write",
        ] {
            assert_eq!(
                close_storage_failure(seeded_error(kind), operation, &account),
                CloseOutcome::InternalError
            );
        }
    }
    Ok(())
}

struct FailedGet {
    kind: Option<lonewolf_storage::StorageErrorKind>,
    entered: PlMutex<Option<oneshot::Sender<()>>>,
    release: PlMutex<Option<oneshot::Receiver<()>>>,
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for FailedGet {
    fn get<'a>(
        &'a self,
        _request: IqRequest<'a, GlobalChunkAllocator>,
        _transaction: &'a RedbRead,
        _response: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        use crate::delivery::failure_tests::seeded_error;
        Box::pin(async move {
            if let Some(entered) = self.entered.lock().take() {
                let _ = entered.send(());
            }
            let blocked = self.release.lock().take();
            if let Some(blocked) = blocked {
                let _ = blocked.await;
            }
            match self.kind {
                Some(kind) => Err(HandlerError::Internal {
                    condition: StanzaErrorCondition::InternalServerError,
                    failure: storage_failure(seeded_error(kind), "roster_read"),
                }
                .into()),
                None => Ok(IqReply::new(
                    None,
                    lonewolf_extension::Effects::new(Vec::new(), |_| {
                        Box::pin(async { Err(lonewolf_extension::delivery::DeliveryError) })
                    }),
                )),
            }
        })
    }
}

#[test]
fn detached_iq_get_keeps_handler_and_effect_failures_and_finishes_after_requester_cancellation()
-> TestResult {
    use crate::delivery::failure_tests::KINDS;
    for (kind, cancel) in KINDS
        .into_iter()
        .map(Some)
        .chain([None])
        .flat_map(|kind| [(kind, true), (kind, false)])
    {
        Runtime::new()?.block_on(async {
            let mut fixture = Fixture::new(&[]).await?;
            let account = fixture.registration.account().clone();
            let mut arena = Arena::try_new(Default::default())?;
            let sender = Jid::parse_in("bob@localhost/phone", &mut arena)?;
            let payload = Element::builder_in("query", "jabber:iq:roster", &mut arena)?.build()?;
            let request = Stanza::builder_in(
                StanzaType::Iq(IqType::Get),
                StanzaNamespace::Client,
                &mut arena,
            )
            .id(Some("private-client-stanza-id"))?
            .from(Some(sender))?
            .child(payload)?
            .build()?;
            let (entered, started) = oneshot::channel();
            let (release, blocked) = oneshot::channel();
            let handler = Arc::new(FailedGet {
                kind,
                entered: PlMutex::new(Some(entered)),
                release: PlMutex::new(Some(blocked)),
            });
            let (transaction, ticket) = fixture
                .router
                .handle()
                .order()
                .fix(vec![account.clone()], fixture.storage.begin_read())
                .await?;
            let work = GetWork {
                query: false,
                received_at: std::time::SystemTime::UNIX_EPOCH,
                target_account: Some(account.clone()),
                diagnostics: Diagnostics::Session(account),
                transaction,
                handler,
                discovery: Arc::new(Discovery::default()),
                arena,
                request,
                sender: Some(sender),
                response: Arena::try_new(Default::default())?,
                delivery: RouterDelivery::new(
                    &fixture.router.handle(),
                    &fixture.storage,
                    &GlobalChunkAllocator,
                    Some(&fixture.registration),
                ),
            };
            let pending = after_turn(
                fixture.work.start(),
                ticket,
                None,
                move |queued, ticket| async move {
                    let result = work.run(queued).await;
                    drop(ticket);
                    result
                },
            );
            started.await?;
            let pending = (!cancel).then_some(pending);
            release.send(()).map_err(|_| "IQ get work was cancelled")?;
            compio::time::timeout(Duration::from_secs(1), fixture.work.drain()).await?;
            if let Some(pending) = pending {
                match (kind, pending.finished().await) {
                    (Some(kind), Some(Ok(completion))) => {
                        let Err(error) = completion.answer.reply else {
                            return Err("failed IQ get must reply with an error".into());
                        };
                        assert_eq!(
                            error.handler_error().failure(),
                            Some(Failure {
                                kind: FailureKind::Storage(kind),
                                operation: "roster_read",
                            })
                        );
                    }
                    (None, Some(Err(crate::stages::StageFailure))) => {}
                    _ => return Err("IQ get finished with an unexpected outcome".into()),
                }
            }
            fixture.finish().await
        })?;
    }
    Ok(())
}

struct FailingAccountReads {
    kind: Option<lonewolf_storage::StorageErrorKind>,
    calls: AtomicUsize,
}

impl AccountReads for FailingAccountReads {
    async fn account(
        &self,
        _: &AccountKey,
    ) -> Result<Option<lonewolf_storage::account::Account>, AccountError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(match self.kind {
            Some(kind) => AccountError::Storage(crate::delivery::failure_tests::seeded_error(kind)),
            None => AccountError::NotFound,
        })
    }

    async fn scram(
        &self,
        _: &AccountKey,
        _: lonewolf_auth::scram::ScramHash,
    ) -> Result<Option<ScramVerifier>, AccountError> {
        Err(AccountError::NotFound)
    }

    async fn accounts_after(
        &self,
        _: Option<&AccountKey>,
        _: NonZeroUsize,
    ) -> Result<Vec<lonewolf_storage::account::Account>, AccountError> {
        Err(AccountError::NotFound)
    }
}

#[test]
fn iq_account_guard_skips_server_scope_and_preserves_read_failures() -> TestResult {
    use crate::delivery::failure_tests::KINDS;
    Runtime::new()?.block_on(async {
        let mut arena = Arena::try_new(Default::default())?;
        let target =
            AccountKey::try_from(Jid::parse_in("missing@localhost", &mut arena)?.resolve(&arena)?)?;
        for kind in KINDS.into_iter().map(Some).chain([None]) {
            let transaction = FailingAccountReads {
                kind,
                calls: AtomicUsize::new(0),
            };
            assert_eq!(require_iq_account(&transaction, None).await, Ok(()));
            assert_eq!(transaction.calls.load(Ordering::SeqCst), 0);
            let Err(error) = require_iq_account(&transaction, Some(&target)).await else {
                return Err("failed account reads must fail the IQ".into());
            };
            assert_eq!(error.condition(), StanzaErrorCondition::InternalServerError);
            assert_eq!(transaction.calls.load(Ordering::SeqCst), 1);
            match kind {
                Some(kind) => {
                    assert_eq!(
                        error.failure(),
                        Some(Failure {
                            kind: FailureKind::Storage(kind),
                            operation: "iq_account_read",
                        })
                    );
                }
                None => assert_eq!(error.failure(), None),
            }
        }
        Ok(())
    })
}

struct AccountGet(AtomicUsize);

impl IqHandler<GlobalChunkAllocator, RedbStorage> for AccountGet {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        transaction: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            let target = AccountKey::try_from(request.target)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            assert!(
                transaction
                    .account(&target)
                    .await
                    .map_err(|_| StanzaErrorCondition::InternalServerError)?
                    .is_some()
            );
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(IqReply::new(None, lonewolf_extension::Effects::none()))
        })
    }
}

fn account_get_work(
    fixture: &Fixture,
    transaction: RedbRead,
    handler: Arc<AccountGet>,
) -> TestResult<GetWork<GlobalChunkAllocator>> {
    let mut arena = Arena::try_new(Default::default())?;
    let sender = Jid::parse_in("bob@localhost/phone", &mut arena)?;
    let payload = Element::builder_in("query", "urn:lonewolf:test:iq", &mut arena)?.build()?;
    let request = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("account-snapshot"))?
    .child(payload)?
    .build()?;
    Ok(GetWork {
        query: false,
        received_at: std::time::SystemTime::UNIX_EPOCH,
        diagnostics: Diagnostics::Session(fixture.registration.account().clone()),
        target_account: Some(fixture.registration.account().clone()),
        transaction,
        handler,
        discovery: Arc::new(Discovery::default()),
        arena,
        request,
        sender: Some(sender),
        response: Arena::try_new(Default::default())?,
        delivery: RouterDelivery::new(
            &fixture.router.handle(),
            &fixture.storage,
            &GlobalChunkAllocator,
            Some(&fixture.registration),
        ),
    })
}

#[test]
fn iq_account_guard_and_get_handler_share_the_fixed_snapshot_across_deletion() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let account = fixture.registration.account();
        let handler = Arc::new(AccountGet(AtomicUsize::new(0)));
        let (transaction, ticket) = fixture
            .router
            .handle()
            .order()
            .fix(vec![account.clone()], fixture.storage.begin_read())
            .await?;
        let work = account_get_work(&fixture, transaction, Arc::clone(&handler))?;
        drop(ticket);
        let mut deletion = fixture.storage.begin_write().await?;
        deletion.delete_account(account).await?;
        deletion.commit().await?;
        let outcome = work
            .run(Vec::new())
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(matches!(outcome.answer.reply, Ok(None)));
        assert_eq!(handler.0.load(Ordering::SeqCst), 1);
        let (transaction, ticket) = fixture
            .router
            .handle()
            .order()
            .fix(vec![account.clone()], fixture.storage.begin_read())
            .await?;
        let work = account_get_work(&fixture, transaction, Arc::clone(&handler))?;
        drop(ticket);
        let outcome = work
            .run(Vec::new())
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(matches!(
            outcome.answer.reply,
            Err(error) if error == HandlerError::Stanza(StanzaErrorCondition::ServiceUnavailable).into()
        ));
        assert!(outcome.answer.results.is_empty());
        assert_eq!(handler.0.load(Ordering::SeqCst), 1);
        fixture.finish().await
    })
}

#[test]
fn iq_account_guard_reads_deletion_and_rollback_from_its_write_transaction() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let account = fixture.registration.account();
        let mut transaction = fixture.storage.begin_write().await?;
        assert_eq!(
            require_iq_account(&transaction, Some(account)).await,
            Ok(())
        );
        transaction.delete_account(account).await?;
        assert_eq!(
            require_iq_account(&transaction, Some(account)).await,
            Err(HandlerError::Stanza(
                StanzaErrorCondition::ServiceUnavailable
            ))
        );
        drop(transaction);
        let mut transaction = fixture.storage.begin_write().await?;
        assert_eq!(
            require_iq_account(&transaction, Some(account)).await,
            Ok(())
        );
        transaction.delete_account(account).await?;
        transaction.commit().await?;
        let transaction = fixture.storage.begin_write().await?;
        assert_eq!(
            require_iq_account(&transaction, Some(account)).await,
            Err(HandlerError::Stanza(
                StanzaErrorCondition::ServiceUnavailable
            ))
        );
        drop(transaction);
        fixture.finish().await
    })
}

struct IqContextObservation {
    path: &'static str,
    lang: Option<&'static str>,
    space: Option<XmlSpace>,
    payload_lang: Option<&'static str>,
    payload_space: Option<&'static str>,
    calls: AtomicUsize,
}

impl IqContextObservation {
    fn observe(&self, request: IqRequest<'_, GlobalChunkAllocator>) -> Result<(), HandlerError> {
        assert_eq!(request.lang, self.lang);
        assert_eq!(request.space, self.space);
        assert_eq!(
            request
                .payload
                .attribute("lang", XML_NAMESPACE)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?,
            self.payload_lang
        );
        assert_eq!(
            request
                .payload
                .attribute("space", XML_NAMESPACE)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?,
            self.payload_space
        );
        let child = request
            .payload
            .child("child", "urn:test:context")
            .map_err(|_| StanzaErrorCondition::InternalServerError)?
            .ok_or(StanzaErrorCondition::InternalServerError)?;
        assert_eq!(
            child
                .attribute("lang", XML_NAMESPACE)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?,
            None
        );
        assert_eq!(
            child
                .attribute("space", XML_NAMESPACE)
                .map_err(|_| StanzaErrorCondition::InternalServerError)?,
            None
        );
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for IqContextObservation {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            assert_eq!(self.path, "get");
            self.observe(request)?;
            Ok(IqReply::new(None, Effects::none()))
        })
    }

    fn get_missing_account(
        &self,
        request: IqRequest<'_, GlobalChunkAllocator>,
        _: &mut Arena<GlobalChunkAllocator>,
    ) -> Result<Option<Element>, IqError> {
        assert_eq!(self.path, "missing");
        self.observe(request)?;
        Ok(None)
    }

    fn set<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a mut RedbWrite,
        _: &'a dyn lonewolf_extension::delivery::HostLookup,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::iq::IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            assert_eq!(self.path, "set");
            self.observe(request)?;
            Ok(IqReply::new(None, Effects::none()))
        })
    }
}

fn context_attributes(lang: Option<&str>, space: Option<&str>) -> String {
    let mut attributes = String::new();
    if let Some(lang) = lang {
        attributes.push_str(&format!(" xml:lang='{lang}'"));
    }
    if let Some(space) = space {
        attributes.push_str(&format!(" xml:space='{space}'"));
    }
    attributes
}

#[test]
fn iq_context_reaches_get_set_and_missing_account_handlers() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(&[]).await?;
        fixture.router = fixture.router.with_extensions(std::collections::BTreeMap::from([(
            "localhost".into(), Default::default(),
        )]));
        let router = fixture.router.handle();
        let registration = router.register(
            fixture.registration.account(), Some("desk"),
            NonZeroUsize::new(2).ok_or("resource limit")?
        ).await?;
        let (_sender, incoming) = async_channel::bounded(1);
        let mut session = fixture.bound_session(GlobalChunkAllocator, registration, router, incoming)?;
        let mut contexts = vec![
            (None, None, None, None, None, None),
            (Some("en"), None, None, Some("preserve"), None, None),
            (Some("en"), None, Some("de"), Some("default"), None, Some("preserve")),
            (Some("en"), Some("fr"), Some("de"), Some("preserve"), Some("default"), Some("preserve")),
            (Some("en"), Some(""), Some("de"), Some("default"), Some("preserve"), Some("default")),
            (None, Some(""), Some(""), None, Some("default"), None),
            (Some(""), None, None, None, None, None),
            (Some("x-Unchecked"), None, None, None, None, None),
            (None, None, Some("de"), None, None, Some("preserve")),
        ];
        for invalid in ["", "unknown", "Preserve", "DEFAULT", " preserve "] {
            contexts.push((Some("en"), None, Some("de"), Some(invalid), None, Some("default")));
            contexts.push((Some("en"), Some(""), Some("de"), Some("preserve"), Some(invalid), Some("preserve")));
        }
        for (stream_lang, iq_lang, payload_lang, stream_space, iq_space, payload_space) in contexts {
            for path in ["get", "set", "missing"] {
                let target = if path == "missing" { "missing@localhost" } else { "bob@localhost" };
                let kind = if path == "set" { "set" } else { "get" };
                let input = format!(
                    "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'{}><iq type='{kind}' id='context' to='{target}'{}><query xmlns='urn:test:context'{}><child/></query></iq>",
                    context_attributes(stream_lang, stream_space),
                    context_attributes(iq_lang, iq_space),
                    context_attributes(payload_lang, payload_space),
                );
                let mut parser = XmppParser::new(input.as_bytes(), ParserConfig {
                    max_stanza_bytes: NonZeroUsize::new(4096).ok_or("stanza limit")?,
                    arena: ArenaConfig::default(),
                }, GlobalChunkAllocator);
                assert!(matches!(parser.next_event().await?, Some(StreamEvent::StreamStart { .. })));
                let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
                    return Err("expected context IQ".into());
                };
                let (request, mut arena) = parsed.into_parts();
                let sender = Jid::parse_in("bob@localhost/desk", &mut arena)?;
                let target = AccountKey::try_from(Jid::parse_in(target, &mut arena)?.resolve(&arena)?)?;
                let handler = Arc::new(IqContextObservation {
                    path,
                    lang: iq_lang.or(stream_lang.filter(|lang| !lang.is_empty())),
                    space: iq_space
                        .or(stream_space.filter(|space| matches!(*space, "default" | "preserve")))
                        .map(XmlSpace::from_attribute),
                    payload_lang,
                    payload_space,
                    calls: AtomicUsize::new(0),
                });
                let response = Arena::try_new(Default::default())?;
                if path == "set" {
                    session.handle_iq_set(request, sender, arena, response, handler.clone(), Some(target))
                        .await.map_err(|error| format!("{path}: {error:?}"))?;
                    session.outbox.flush().await.map_err(|error| format!("{path}: {error:?}"))?;
                    let reply = session.outbox.writer.written.pop().ok_or("missing set reply")?;
                    assert!(reply.contains("type=\"result\""), "{reply}");
                } else {
                    let work = GetWork {
                        query: false,
                        received_at: std::time::SystemTime::UNIX_EPOCH,
                        diagnostics: Diagnostics::Session(fixture.registration.account().clone()),
                        target_account: Some(target),
                        transaction: fixture.storage.begin_read().await?,
                        handler: handler.clone(),
                        discovery: Arc::new(Discovery::default()),
                        arena,
                        request,
                        sender: Some(sender),
                        response,
                        delivery: RouterDelivery::new(&fixture.router.handle(), &fixture.storage, &GlobalChunkAllocator, Some(&fixture.registration)),
                    };
                    let outcome = work.run(Vec::new()).await.map_err(|error| format!("{path}: {error:?}"))?;
                    assert!(matches!(outcome.answer.reply, Ok(None)));
                }
                assert_eq!(handler.calls.load(Ordering::SeqCst), 1, "{path}");
            }
        }
        drop(session);
        fixture.finish().await
    })
}

fn page_message(index: usize, length: usize) -> Vec<u8> {
    let mut bytes = format!(
        "<message xmlns='jabber:client' to='bob@localhost' type='chat' id='page-{index}'><body>"
    )
    .into_bytes();
    let suffix = b"</body></message>";
    assert!(length >= bytes.len() + suffix.len());
    bytes.resize(length - suffix.len(), b'x');
    bytes.extend_from_slice(suffix);
    bytes
}

async fn parsed(xml: &str) -> TestResult<Parsed<Stanza, GlobalChunkAllocator>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4096).ok_or("limit")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(stanza)) => Ok(stanza),
        _ => Err("missing stanza".into()),
    }
}

async fn paged_fixture() -> TestResult<Fixture> {
    let messages: [Vec<u8>; 5] =
        std::array::from_fn(|index| page_message(index, REPLAY_PAGE_BYTES.get() / 2));
    Fixture::new(&messages.each_ref().map(Vec::as_slice)).await
}

fn assert_written_pages(writer: &ControlledWriter, indices: &[usize]) {
    assert_eq!(writer.written.len(), indices.len());
    for (xml, index) in writer.written.iter().zip(indices) {
        assert!(xml.contains(&format!(r#"id="page-{index}""#)));
    }
}

async fn stored_sequences(fixture: &Fixture) -> TestResult<Vec<u64>> {
    let reader = fixture.storage.begin_read().await?;
    Ok(reader
        .offline_messages(fixture.registration.account())
        .await?
        .into_iter()
        .map(|record| record.sequence.get())
        .collect())
}

#[test]
fn offline_replay_writes_every_page_in_order_and_flushes_before_each_later_page() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = paged_fixture().await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });

        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_written_pages(&outbox.writer, &[0, 1, 2, 3, 4]);
        let second = OutputSequence::default().next().next();
        let fourth = second.next().next();
        assert_eq!(outbox.writer.flushed, [second, fourth, fourth.next()]);
        (&mut outbox
            .acknowledgement
            .as_mut()
            .ok_or("missing final acknowledgement")?
            .task)
            .await?;
        assert_eq!(fixture.count().await?, 0);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn failed_later_flush_keeps_only_unflushed_pages_stored() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = paged_fixture().await?;
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            ControlledWriter {
                fail_flush_at: Some(1),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });

        assert_eq!(outbox.flush().await, Err(CloseOutcome::TransportError));
        assert_written_pages(&outbox.writer, &[0, 1, 2, 3]);
        assert_eq!(stored_sequences(&fixture).await?, [3, 4, 5]);
        drop(outbox);
        fixture.finish().await
    })
}

struct FailingAcknowledgement;

impl MessageHandler<GlobalChunkAllocator, RedbStorage> for FailingAcknowledgement {
    fn acknowledge<'a>(
        &'a self,
        _: &'a AccountKey,
        _: OfflineSequence,
        _: &'a mut RedbWrite,
    ) -> lonewolf_extension::ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Err(StanzaErrorCondition::InternalServerError.into()) })
    }
}

#[test]
fn failed_intermediate_acknowledgement_stops_before_the_next_page() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = paged_fixture().await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(FailingAcknowledgement),
            policy: None,
        });

        assert_eq!(outbox.flush().await, Err(CloseOutcome::InternalError));
        assert_written_pages(&outbox.writer, &[0, 1]);
        assert_eq!(outbox.writer.flushed.len(), 1);
        assert_eq!(stored_sequences(&fixture).await?, [1, 2, 3, 4, 5]);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn offline_replay_skips_messages_removed_between_pages() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = paged_fixture().await?;
        let (entered, flushing) = oneshot::channel();
        let (release, paused) = oneshot::channel();
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            ControlledWriter {
                flush_entered: Some(entered),
                flush_release: Some(paused),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        let modify_queue = async {
            flushing.await?;
            let mut transaction = fixture.storage.begin_write().await?;
            assert_eq!(
                transaction
                    .remove_offline_messages_through(
                        fixture.registration.account(),
                        OfflineSequence::new(3),
                    )
                    .await?,
                3
            );
            transaction.commit().await?;
            release.send(()).map_err(|_| "flush ended before release")?;
            Ok::<_, Box<dyn Error>>(())
        };
        let (replay, modified) = join(outbox.flush(), modify_queue).await;
        modified?;
        replay.map_err(|error| format!("{error:?}"))?;
        assert_written_pages(&outbox.writer, &[0, 1, 3, 4]);
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn retired_session_stops_offline_replay_before_the_next_page() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = paged_fixture().await?;
        let (entered, flushing) = oneshot::channel();
        let (release, paused) = oneshot::channel();
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            ControlledWriter {
                flush_entered: Some(entered),
                flush_release: Some(paused),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
            policy: None,
        });
        let recreate = async {
            flushing.await?;
            let account = fixture.registration.account();
            let mut transaction = fixture.storage.begin_write().await?;
            transaction.clear_offline_messages(account).await?;
            transaction.delete_account(account).await?;
            transaction.commit().await?;
            fixture.router.handle().retire_account(account).await?;
            assert!(!fixture.registration.liveness().is_alive());

            let mut transaction = fixture.storage.begin_write().await?;
            transaction
                .create_account(NewAccount {
                    key: account.clone(),
                    credentials: credentials(),
                })
                .await?;
            for expected in 6..=8 {
                let sequence = transaction
                    .push_offline_message(
                        account,
                        1,
                        b"<message xmlns='jabber:client' to='bob@localhost' type='chat' id='recreated'/>",
                    )
                    .await?;
                assert_eq!(sequence.get(), expected);
            }
            transaction.commit().await?;
            release.send(()).map_err(|_| "flush ended before release")?;
            Ok::<_, Box<dyn Error>>(())
        };
        let (replay, recreated) = join(outbox.flush(), recreate).await;
        recreated?;
        replay.map_err(|error| format!("{error:?}"))?;
        assert_written_pages(&outbox.writer, &[0, 1]);
        drop(outbox);
        assert_eq!(stored_sequences(&fixture).await?, [6, 7, 8]);
        fixture.finish().await
    })
}
