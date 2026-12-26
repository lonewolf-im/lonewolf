// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::poll;
use lonewolf_extension::delivery::{FailureKind, HostLookup};
use lonewolf_extension::iq::{IqError, IqFuture, PreparedSet};
use lonewolf_extension::message::StoreFuture;
use lonewolf_extension::presence::{PresenceFuture, PresenceHandler};
use lonewolf_extension::{
    Effects, Extension, ExtensionFuture, Extensions, REPLAY_PAGE_BYTES, RegistrationError, Slots,
};
use lonewolf_storage::account::AccountWrites;
use lonewolf_storage::offline::{OfflinePage, OfflineReads, OfflineWrites};
use lonewolf_util::arena::GlobalChunkAllocator;
use parking_lot::Mutex as PlMutex;

use super::tests::{ControlledWriter, Fixture, routed_presence};
use super::*;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Prepared<'a> = PreparedSet<'a, GlobalChunkAllocator, RedbStorage>;
type TestSession<'a> = BoundSession<'a, GlobalChunkAllocator, ControlledWriter>;

#[derive(Clone, Copy)]
enum Outcome {
    Commit,
    Reject,
    Discard,
    /// Found before the write transaction.
    Unchanged,
}

#[derive(Clone, Copy)]
enum Workflow {
    Iq,
    Offline,
    Subscription,
}

struct Gate {
    entered: PlMutex<Option<oneshot::Sender<()>>>,
    release: PlMutex<Option<oneshot::Receiver<()>>>,
    completed: AtomicBool,
    outcome: Outcome,
    acknowledged: PlMutex<Option<oneshot::Sender<()>>>,
}

impl Gate {
    fn new(outcome: Outcome) -> (Arc<Self>, oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (notice, entered) = oneshot::channel();
        let (release, blocked) = oneshot::channel();
        (
            Arc::new(Self {
                entered: PlMutex::new(Some(notice)),
                release: PlMutex::new(Some(blocked)),
                completed: AtomicBool::new(false),
                outcome,
                acknowledged: PlMutex::new(None),
            }),
            entered,
            release,
        )
    }

    async fn wait(&self) {
        let entered = self.entered.lock().take();
        let release = self.release.lock().take();
        if let Some(entered) = entered {
            let _ = entered.send(());
        }
        if let Some(release) = release {
            let _ = release.await;
        }
        self.completed.store(true, Ordering::Release);
    }

    fn error(operation: &'static str) -> HandlerError {
        HandlerError::Internal {
            condition: StanzaErrorCondition::InternalServerError,
            failure: Failure {
                kind: FailureKind::Storage(lonewolf_storage::StorageErrorKind::Unavailable),
                operation,
            },
        }
    }

    async fn stage(
        &self,
        transaction: &mut RedbWrite,
        account: &AccountKey,
    ) -> Result<OfflineSequence, HandlerError> {
        let sequence = transaction
            .push_offline_message(
                account,
                0,
                b"<message xmlns='jabber:client' type='chat' id='staged'/>",
            )
            .await
            .map_err(|_| Self::error("offline_push"))?;
        self.wait().await;
        Ok(sequence)
    }
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Gate {
    fn name(&self) -> &'static str {
        "controlled-preparation"
    }
    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        for kind in [
            PresenceRequestType::Subscribe,
            PresenceRequestType::Available,
        ] {
            slots.presence(kind, self.clone())?;
        }
        slots.offline(self)
    }
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for Gate {
    fn get<'a>(
        &'a self,
        _: IqRequest<'a, GlobalChunkAllocator>,
        _: &'a RedbRead,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            self.completed.store(true, Ordering::Release);
            Ok(IqReply::new(None, Effects::none()))
        })
    }
    fn prepare_set<'a, 'f>(
        &'a self,
        _: IqRequest<'a, GlobalChunkAllocator>,
        _: &'f RedbStorage,
        _: &'f dyn HostLookup,
        _: &'f mut Arena<GlobalChunkAllocator>,
    ) -> ExtensionFuture<'f, Result<Prepared<'a>, IqError>>
    where
        'a: 'f,
    {
        Box::pin(async move {
            if !matches!(self.outcome, Outcome::Unchanged) {
                return Ok(PreparedSet::Unplanned);
            }
            self.wait().await;
            Ok(PreparedSet::Unchanged)
        })
    }
    fn set<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        transaction: &'a mut RedbWrite,
        _: &'a dyn HostLookup,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            let account = AccountKey::try_from(request.target.bare())
                .map_err(|_| Self::error("roster_write"))?;
            self.stage(transaction, &account).await?;
            match self.outcome {
                Outcome::Commit => Ok(IqReply::new(
                    None,
                    Effects::new(vec![account], |_| Box::pin(async { Ok(()) })),
                )),
                _ => Err(Self::error("roster_write").into()),
            }
        })
    }
}

impl MessageHandler<GlobalChunkAllocator, RedbStorage> for Gate {
    fn store<'a>(
        &'a self,
        message: UndeliverableMessage<'a, GlobalChunkAllocator>,
        transaction: &'a mut RedbWrite,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> StoreFuture<'a> {
        Box::pin(async move {
            let sequence = self.stage(transaction, message.recipient).await?;
            match self.outcome {
                Outcome::Commit => Ok(StoreOutcome::Stored(sequence)),
                Outcome::Discard => Ok(StoreOutcome::Discarded),
                Outcome::Reject | Outcome::Unchanged => Err(Self::error("offline_push")),
            }
        })
    }
    fn backlog<'a>(
        &'a self,
        account: &'a AccountKey,
        transaction: &'a RedbRead,
    ) -> PresenceFuture<'a, Option<Backlog>> {
        Box::pin(async move {
            let through = transaction
                .last_offline_sequence(account)
                .await
                .map_err(|_| Self::error("offline_backlog"))?;
            let Some(through) = through else {
                return Ok(None);
            };
            let page = transaction
                .offline_page(
                    account,
                    None,
                    through,
                    REPLAY_PAGE_BYTES,
                    OfflinePage::new(),
                )
                .await
                .map_err(|_| Self::error("offline_backlog"))?;
            Ok(Some(Backlog { through, page }))
        })
    }

    fn backlog_page<'a>(
        &'a self,
        account: &'a AccountKey,
        transaction: &'a RedbRead,
        after: OfflineSequence,
        through: OfflineSequence,
        page: OfflinePage,
    ) -> PresenceFuture<'a, OfflinePage> {
        Box::pin(async move {
            transaction
                .offline_page(account, Some(after), through, REPLAY_PAGE_BYTES, page)
                .await
                .map_err(|_| Self::error("offline_backlog"))
        })
    }

    fn acknowledge<'a>(
        &'a self,
        account: &'a AccountKey,
        through: OfflineSequence,
        transaction: &'a mut RedbWrite,
    ) -> lonewolf_extension::ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            <lonewolf_extension::offline::Offline as MessageHandler<
                GlobalChunkAllocator,
                RedbStorage,
            >>::acknowledge(
                &lonewolf_extension::offline::Offline::new(Default::default()),
                account,
                through,
                transaction,
            )
            .await?;
            if let Some(notice) = self.acknowledged.lock().take() {
                let _ = notice.send(());
            }
            Ok(())
        })
    }
}

impl PresenceHandler<GlobalChunkAllocator, RedbStorage> for Gate {
    fn receive<'a>(
        &'a self,
        request: PresenceRequest<'a, GlobalChunkAllocator>,
        transaction: &'a mut RedbWrite,
        _: &'a dyn HostLookup,
    ) -> PresenceFuture<'a, Effects<GlobalChunkAllocator>> {
        Box::pin(async move {
            let account = AccountKey::try_from(request.target.bare())
                .map_err(|_| Self::error("roster_write"))?;
            self.stage(transaction, &account).await?;
            match self.outcome {
                Outcome::Commit => Ok(Effects::new(vec![account], |_| Box::pin(async { Ok(()) }))),
                _ => Err(Self::error("roster_write")),
            }
        })
    }
    fn audience<'a>(
        &'a self,
        _: PresenceUpdate<'a>,
        _: &'a RedbRead,
    ) -> PresenceFuture<'a, Option<PresenceAudience>> {
        Box::pin(async move {
            self.wait().await;
            Ok(None)
        })
    }
}

async fn parsed(xml: &str) -> TestResult<Parsed<Stanza, GlobalChunkAllocator>> {
    let input = tokio::io::AsyncReadExt::chain(STORED_STANZA_STREAM_HEADER, xml.as_bytes());
    let mut parser = XmppParser::new(
        input,
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4096).ok_or("zero stanza limit")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(parsed),
        _ => Err("missing test stanza".into()),
    }
}

async fn session<'a>(
    fixture: &'a Fixture,
    partial: bool,
) -> TestResult<(TestSession<'a>, oneshot::Receiver<()>, oneshot::Sender<()>)> {
    let registration = fixture
        .router
        .handle()
        .register(
            fixture.registration.account(),
            Some("preparing"),
            NonZeroUsize::new(2).ok_or("zero limit")?,
        )
        .await?;
    let (notice, entered) = oneshot::channel();
    let (release, blocked) = oneshot::channel();
    let mut writer = ControlledWriter::default();
    if partial {
        writer.partial_entered = Some(notice);
        writer.partial_release = Some(blocked);
    } else {
        writer.flush_entered = Some(notice);
        writer.flush_release = Some(blocked);
    }
    let mut outbox = fixture.outbox(GlobalChunkAllocator, writer);
    outbox.liveness = registration.liveness();
    Ok((
        BoundSession {
            registration,
            router: fixture.router.handle(),
            storage: fixture.storage.clone(),
            allocator: GlobalChunkAllocator,
            work: fixture.work.handle(),
            presence: ResourcePresence::default(),
            recipients: RecipientLimiter::new(
                NonZeroUsize::MIN,
                NonZeroUsize::new(100).ok_or("zero burst")?,
                Instant::now(),
                crate::c2s::metrics::C2sWorkerMetrics::detached(),
            ),
            incoming: async_channel::bounded(1).1,
            outbox,
        },
        entered,
        release,
    ))
}

fn enable(mut fixture: Fixture, gate: &Arc<Gate>) -> TestResult<Fixture> {
    let mut catalog = Extensions::default();
    catalog.register(gate.clone())?;
    fixture.router = fixture
        .router
        .with_extensions(std::collections::BTreeMap::from([(
            "localhost".into(),
            catalog.enable_host("localhost", ["controlled-preparation"])?,
        )]));
    Ok(fixture)
}

async fn drive<F, G>(operation: Pin<&mut F>, checkpoint: G) -> TestResult<G::Output>
where
    F: Future<Output = Result<(), CloseOutcome>>,
    G: Future,
{
    match compio::time::timeout(Duration::from_secs(5), select(operation, pin!(checkpoint))).await?
    {
        Either::Left((result, _)) => Err(format!(
            "operation completed before blocked output was released: {result:?}"
        )
        .into()),
        Either::Right((result, _)) => Ok(result),
    }
}

async fn queue_delivery(fixture: &Fixture) -> TestResult {
    fixture
        .router
        .handle()
        .route_full(routed_presence(
            "alice@localhost/desk",
            Some("bob@localhost/preparing"),
            PresenceType::Available,
        )?)
        .await?;
    Ok(())
}

#[test]
fn guarded_preparations_release_writer_before_blocked_output_resumes() -> TestResult {
    Runtime::new()?.block_on(async {
        for (workflow, outcome) in [(Workflow::Iq, Outcome::Commit), (Workflow::Iq, Outcome::Reject), (Workflow::Offline, Outcome::Commit), (Workflow::Offline, Outcome::Reject), (Workflow::Offline, Outcome::Discard), (Workflow::Subscription, Outcome::Commit), (Workflow::Subscription, Outcome::Reject)] {
            let fixture = Fixture::new(&[]).await?;
            let (gate, entered, release) = Gate::new(outcome);
            let fixture = enable(fixture, &gate)?;
            let (mut session, output_entered, output_release) = session(&fixture, matches!(workflow, Workflow::Iq) && matches!(outcome, Outcome::Commit)).await?;
            let request = parsed(match workflow { Workflow::Iq => "<iq type='set' id='reply'><query xmlns='urn:test:iq'/></iq>", Workflow::Offline => "<message from='bob@localhost/preparing' to='bob@localhost' type='chat' id='store'/>", Workflow::Subscription => "<presence to='bob@localhost' type='subscribe' id='subscription'/>" }).await?;
            let mut operation = Box::pin(async {
                match workflow {
                    Workflow::Iq => {
                        let (request, mut arena) = request.into_parts();
                        let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
                        session.handle_iq_set(request, sender, arena, Arena::try_new(Default::default())?, gate.clone(), Some(fixture.registration.account().clone())).await
                    }
                    Workflow::Offline => session.handle_message(request, MessageType::Chat).await,
                    Workflow::Subscription => session.handle_subscription(request, PresenceRequestType::Subscribe).await,
                }
            });
            drive(operation.as_mut(), entered).await??;
            queue_delivery(&fixture).await?;
            drive(operation.as_mut(), output_entered).await??;
            release.send(()).map_err(|_| "preparation cancelled")?;
            drop(drive(operation.as_mut(), fixture.storage.begin_write()).await??);
            assert!(gate.completed.load(Ordering::Acquire));
            assert_eq!(fixture.count().await?, usize::from(matches!(outcome, Outcome::Commit)));
            output_release.send(()).map_err(|_| "active output was replaced")?;
            operation.await.map_err(|e| format!("{e:?}"))?;
            session.outbox.flush().await.map_err(|e| format!("{e:?}"))?;
            assert_eq!(session.outbox.writer.bytes, session.outbox.writer.written.concat());
            assert_eq!(session.outbox.writer.written.len(), if matches!(workflow, Workflow::Iq) || matches!(outcome, Outcome::Reject) { 2 } else { 1 });
            assert!(session.outbox.writer.written[0].contains("alice@localhost/desk"));
            drop(session);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn availability_handoff_releases_ticket_before_blocked_output_and_preserves_replay_order()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[
            b"<message xmlns='jabber:client' to='bob@localhost' type='chat' id='replay'/>",
        ])
        .await?;
        let (gate, entered, release) = Gate::new(Outcome::Commit);
        let (acknowledged, acknowledgement) = oneshot::channel();
        *gate.acknowledged.lock() = Some(acknowledged);
        let fixture = enable(fixture, &gate)?;
        let (mut session, output_entered, output_release) = session(&fixture, true).await?;
        let request = parsed("<presence id='echo'/>").await?;
        let mut operation = Box::pin(session.handle_availability(request, true));
        drive(operation.as_mut(), entered).await??;
        queue_delivery(&fixture).await?;
        drive(operation.as_mut(), output_entered).await??;
        release.send(()).map_err(|_| "preparation cancelled")?;
        let router = fixture.router.handle();
        drive(operation.as_mut(), async {
            let ((), mut ticket) = router
                .order()
                .fix(vec![fixture.registration.account().clone()], async {
                    Ok::<_, RouterError>(())
                })
                .await?;
            ticket.turn().await;
            Ok::<_, RouterError>(())
        })
        .await??;
        assert!(gate.completed.load(Ordering::Acquire));
        assert_eq!(fixture.count().await?, 1);
        output_release
            .send(())
            .map_err(|_| "partial output was replaced")?;
        operation.await.map_err(|e| format!("{e:?}"))?;
        session.outbox.flush().await.map_err(|e| format!("{e:?}"))?;
        assert_eq!(session.outbox.writer.written.len(), 3);
        assert!(session.outbox.writer.written[0].contains("alice@localhost/desk"));
        assert!(session.outbox.writer.written[1].contains("id=\"echo\""));
        assert!(session.outbox.writer.written[2].contains("id=\"replay\""));
        assert_eq!(
            session.outbox.writer.bytes,
            session.outbox.writer.written.concat()
        );
        compio::time::timeout(Duration::from_secs(5), acknowledgement).await??;
        drop(fixture.storage.begin_write().await?);
        assert_eq!(fixture.count().await?, 0);
        drop(session);
        fixture.finish().await
    })
}

#[test]
fn cancellation_during_blocked_output_obeys_the_precommit_handoff_boundary() -> TestResult {
    Runtime::new()?.block_on(async {
        for handoff in [false, true] {
            let fixture = Fixture::new(&[]).await?;
            let (gate, entered, release) = Gate::new(Outcome::Commit);
            let fixture = enable(fixture, &gate)?;
            let (mut session, output_entered, output_release) = session(&fixture, false).await?;
            let (request, mut arena) =
                parsed("<iq type='set' id='cancelled'><query xmlns='urn:test:iq'/></iq>")
                    .await?
                    .into_parts();
            let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
            let mut operation = Box::pin(session.handle_iq_set(
                request,
                sender,
                arena,
                Arena::try_new(Default::default())?,
                gate.clone(),
                Some(fixture.registration.account().clone()),
            ));
            drive(operation.as_mut(), entered).await??;
            queue_delivery(&fixture).await?;
            drive(operation.as_mut(), output_entered).await??;
            if handoff {
                release.send(()).map_err(|_| "preparation cancelled")?;
                drop(drive(operation.as_mut(), fixture.storage.begin_write()).await??);
                drop(operation);
            } else {
                drop(operation);
                assert!(release.send(()).is_err());
                assert!(!gate.completed.load(Ordering::Acquire));
            }
            assert!(output_release.send(()).is_err());
            drop(fixture.storage.begin_write().await?);
            assert_eq!(fixture.count().await?, usize::from(handoff));
            assert!(session.outbox.queue.is_empty());
            drop(session);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn an_unchanged_set_ends_while_another_write_is_open_or_with_its_session() -> TestResult {
    Runtime::new()?.block_on(async {
        for is_answered in [true, false] {
            let fixture = Fixture::new(&[]).await?;
            let (gate, entered, release) = Gate::new(Outcome::Unchanged);
            let fixture = enable(fixture, &gate)?;
            let (mut session, _, output_release) = session(&fixture, false).await?;
            let (request, mut arena) =
                parsed("<iq type='set' id='unchanged'><query xmlns='urn:test:iq'/></iq>")
                    .await?
                    .into_parts();
            let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
            let mut operation = Box::pin(session.handle_iq_set(
                request,
                sender,
                arena,
                Arena::try_new(Default::default())?,
                gate.clone(),
                Some(fixture.registration.account().clone()),
            ));
            let write = fixture.storage.begin_write().await?;
            drive(operation.as_mut(), entered).await??;
            if is_answered {
                release.send(()).map_err(|_| "preparation cancelled")?;
                compio::time::timeout(Duration::from_secs(5), operation)
                    .await?
                    .map_err(|e| format!("{e:?}"))?;
                output_release.send(()).map_err(|_| "output was replaced")?;
                session.outbox.flush().await.map_err(|e| format!("{e:?}"))?;
                assert_eq!(session.outbox.writer.written.len(), 1);
                assert!(session.outbox.writer.written[0].contains("type=\"result\""));
            } else {
                drop(operation);
                assert!(release.send(()).is_err());
            }
            drop(write);
            assert_eq!(gate.completed.load(Ordering::Acquire), is_answered);
            drop(session);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn iq_snapshot_handoff_and_global_fixing_progress_while_output_is_blocked() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let (gate, _, _) = Gate::new(Outcome::Commit);
        let fixture = enable(fixture, &gate)?;
        let router = fixture.router.handle();
        let (release_fix, blocked_fix) = oneshot::channel();
        let mut fixing = Box::pin(router.order().fix(Vec::new(), async {
            blocked_fix.await.map_err(|_| RouterError::Stopped)
        }));
        assert!(poll!(fixing.as_mut()).is_pending());
        let (mut session, output_entered, output_release) = session(&fixture, false).await?;
        let (request, mut arena) =
            parsed("<iq type='get' id='snapshot'><query xmlns='urn:test:iq'/></iq>")
                .await?
                .into_parts();
        let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
        let mut operation = Box::pin(session.handle_iq_get(
            request,
            sender,
            arena,
            Arena::try_new(Default::default())?,
            gate.clone(),
            Some(fixture.registration.account().clone()),
        ));
        queue_delivery(&fixture).await?;
        drive(operation.as_mut(), output_entered).await??;
        release_fix.send(()).map_err(|_| "fix cancelled")?;
        drop(fixing.await?);
        drive(operation.as_mut(), async {
            let ((), mut ticket) = router
                .order()
                .fix(vec![fixture.registration.account().clone()], async {
                    Ok::<_, RouterError>(())
                })
                .await?;
            ticket.turn().await;
            Ok::<_, RouterError>(())
        })
        .await??;
        assert!(gate.completed.load(Ordering::Acquire));
        output_release.send(()).map_err(|_| "flush cancelled")?;
        operation.await.map_err(|e| format!("{e:?}"))?;
        session.outbox.flush().await.map_err(|e| format!("{e:?}"))?;
        assert_eq!(session.outbox.writer.written.len(), 2);
        assert!(session.outbox.writer.written[1].contains("id=\"snapshot\""));
        drop(session);
        fixture.finish().await
    })
}

struct VCardPreparation {
    gate: Arc<Gate>,
    handler: lonewolf_extension::vcard::VCard,
}

impl IqHandler<GlobalChunkAllocator, RedbStorage> for VCardPreparation {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        transaction: &'a RedbRead,
        response: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        <lonewolf_extension::vcard::VCard as IqHandler<GlobalChunkAllocator, RedbStorage>>::get(
            &self.handler,
            request,
            transaction,
            response,
        )
    }

    fn set<'a>(
        &'a self,
        request: IqRequest<'a, GlobalChunkAllocator>,
        transaction: &'a mut RedbWrite,
        hosts: &'a dyn HostLookup,
        response: &'a mut Arena<GlobalChunkAllocator>,
    ) -> IqFuture<'a, GlobalChunkAllocator> {
        Box::pin(async move {
            let reply = <lonewolf_extension::vcard::VCard as IqHandler<
                GlobalChunkAllocator,
                RedbStorage,
            >>::set(&self.handler, request, transaction, hosts, response)
            .await?;
            self.gate.wait().await;
            Ok(reply)
        })
    }
}

#[test]
fn vcard_staged_cancellation_rolls_back_but_submitted_commit_outlives_requester() -> TestResult {
    use lonewolf_storage::vcard::{VCardQuota, VCardReads, VCardWrites};

    Runtime::new()?.block_on(async {
        for handoff in [false, true] {
            let fixture = Fixture::new(&[]).await?;
            let (gate, entered, release) = Gate::new(Outcome::Commit);
            let fixture = enable(fixture, &gate)?;
            let owner = fixture.registration.account();
            let old = "<vCard xmlns='vcard-temp' xml:lang='' xml:space='default'><FN>old</FN></vCard>";
            let mut transaction = fixture.storage.begin_write().await?;
            transaction.replace_vcard(owner, old, VCardQuota::default()).await?;
            transaction.commit().await?;
            let fixed = fixture.storage.begin_read().await?;
            let handler = Arc::new(VCardPreparation {
                gate: Arc::clone(&gate),
                handler: lonewolf_extension::vcard::VCard::new(Default::default()),
            });
            let (mut session, output_entered, output_release) = session(&fixture, false).await?;
            let (request, mut arena) = parsed("<iq type='set' id='vcard-cancel'><vCard xmlns='vcard-temp'><FN>new</FN></vCard></iq>").await?.into_parts();
            let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
            let mut operation = Box::pin(session.handle_iq_set(request, sender, arena, Arena::try_new(Default::default())?, handler, Some(owner.clone())));
            drive(operation.as_mut(), entered).await??;
            assert_eq!(fixed.vcard(owner).await?.ok_or("missing old card")?.xml.as_ref(), old);
            queue_delivery(&fixture).await?;
            drive(operation.as_mut(), output_entered).await??;
            if handoff {
                release.send(()).map_err(|_| "vCard preparation cancelled")?;
                drop(drive(operation.as_mut(), fixture.storage.begin_write()).await??);
                drop(operation);
            } else {
                drop(operation);
                assert!(release.send(()).is_err());
            }
            assert!(output_release.send(()).is_err());
            drop(fixture.storage.begin_write().await?);
            let stored = fixture.storage.begin_read().await?.vcard(owner).await?.ok_or("missing card")?;
            if handoff {
                assert!(stored.xml.contains("<FN>new</FN>"));
                assert!(!stored.xml.contains("<FN>old</FN>"));
            } else {
                assert_eq!(stored.xml.as_ref(), old);
            }
            assert_eq!(fixed.vcard(owner).await?.ok_or("missing snapshot")?.xml.as_ref(), old);
            assert!(session.outbox.queue.is_empty());
            drop(fixed);
            drop(session);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn vcard_waiting_writer_is_cancelled_by_retirement_before_deleted_account_recreation() -> TestResult
{
    use lonewolf_storage::vcard::{VCardReads, VCardWrites};

    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let (gate, _, _) = Gate::new(Outcome::Commit);
        let fixture = enable(fixture, &gate)?;
        let (mut session, _, _) = session(&fixture, false).await?;
        let owner = fixture.registration.account();
        let handler = Arc::new(VCardPreparation { gate: Arc::clone(&gate), handler: lonewolf_extension::vcard::VCard::new(Default::default()) });
        let mut deletion = fixture.storage.begin_write().await?;
        let (request, mut arena) = parsed("<iq type='set' id='retiring'><vCard xmlns='vcard-temp'><FN>must not resurrect</FN></vCard></iq>").await?.into_parts();
        let sender = Jid::parse_in("bob@localhost/preparing", &mut arena)?;
        let mut operation = Box::pin(session.handle_iq_set(request,sender,arena,Arena::try_new(Default::default())?,handler,Some(owner.clone())));
        assert!(poll!(operation.as_mut()).is_pending());
        fixture.router.handle().retire_account(owner).await?;
        assert!(matches!(operation.await, Err(CloseOutcome::InternalError)));
        assert!(!gate.completed.load(Ordering::Acquire));
        let credentials = lonewolf_auth::scram::ScramCredentials::new(deletion.scram(owner, lonewolf_auth::scram::ScramHash::Sha1).await?.ok_or("missing credentials")?);
        deletion.delete_vcard(owner).await?;
        deletion.delete_account(owner).await?;
        let mut recreation = Box::pin(fixture.storage.begin_write());
        assert!(poll!(recreation.as_mut()).is_pending());
        deletion.commit().await?;
        let mut recreation = recreation.await?;
        assert!(recreation.account(owner).await?.is_none());
        recreation.create_account(lonewolf_storage::account::NewAccount {key:owner.clone(),credentials}).await?;
        recreation.commit().await?;
        assert!(fixture.storage.begin_read().await?.vcard(owner).await?.is_none());
        assert!(session.outbox.queue.is_empty());
        drop(session);
        fixture.finish().await
    })
}

#[test]
fn first_offline_page_is_counted_when_the_presence_echo_write_fails() -> TestResult {
    use crate::c2s::metrics::C2sMetrics;

    Runtime::new()?.block_on(async {
        let stored = b"<message xmlns='jabber:client' to='bob@localhost' type='chat' id='replay'/>";
        let fixture = Fixture::new(&[stored]).await?;
        let (gate, _entered, release) = Gate::new(Outcome::Commit);
        release.send(()).map_err(|_| "preparation cancelled")?;
        let fixture = enable(fixture, &gate)?;
        let (mut session, _output_entered, _output_release) = session(&fixture, true).await?;
        let metrics = C2sMetrics::detached();
        session.outbox.metrics = metrics.worker(0, 0);
        session.outbox.writer.fail_write = true;

        session
            .handle_availability(parsed("<presence id='echo'/>").await?, true)
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(session.outbox.flush().await, Err(CloseOutcome::TransportError));
        assert!(session.outbox.writer.written.is_empty());
        assert_eq!(fixture.count().await?, 1);

        let body = metrics.render()?;
        let bytes = format!(
            r#"lonewolf_c2s_replay_bytes_total{{listener="0",kind="offline_message"}} {}"#,
            stored.len()
        );
        for sample in [
            r#"lonewolf_c2s_replay_pages_total{listener="0",kind="offline_message"} 1"#,
            &bytes,
            r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="delivered"} 0"#,
            r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="invalid"} 0"#,
        ] {
            assert!(body.lines().any(|line| line == sample), "{body}");
        }
        drop(session);
        fixture.finish().await
    })
}
