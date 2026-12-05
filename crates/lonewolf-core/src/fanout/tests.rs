// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::poll;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::{DeliveryError, Failure, FailureKind, HandlerError};
use lonewolf_extension::policy::{PolicyFuture, PolicyHandler, PolicyRequest, Verdict};
use lonewolf_extension::service::{
    FanOut, LaneId, Outgoing, ServiceContext, ServiceHandler, StanzaSource, Undeliverable,
    UndeliverableReport,
};
use lonewolf_extension::{Extension, ExtensionFuture, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbRead, RedbStorage, StorageErrorKind};
use lonewolf_storage::{Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::CoreDispatcher;
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{COMPONENT_NAMESPACE_BINDINGS, ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::StanzaErrorCondition;
use parking_lot::Mutex as PlMutex;
use prometheus_client::registry::Registry;

use super::*;
use crate::clock::FrozenClock;
use crate::component::credentials;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::ComponentRegistry;
use crate::config::limits::default_max_directed_presence_recipients_per_resource;
use crate::config::{ComponentLimits, ComponentsConfig, Config};
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::metrics::{DropReason, MailboxOutcome, MessageOutcome};
use crate::router::{MailboxBudget, Registration, Router, ServiceRoute};
use crate::s2s::outbound::RemoteFailure;
use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
use crate::stages::service::dispatch;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type A = GlobalChunkAllocator;

const DOMAIN: &str = "room.localhost";
const LANE_0: LaneId = LaneId::new(0);
const LANE_1: LaneId = LaneId::new(1);

fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(20), test))?
}

#[derive(Debug, Eq, PartialEq)]
struct Report {
    to: String,
    recipient: u64,
    cause: Undeliverable,
}

#[derive(Default)]
struct Service {
    reports: PlMutex<Vec<Report>>,
    froms: PlMutex<Vec<String>>,
    gate: PlMutex<Option<oneshot::Receiver<()>>>,
    entered: PlMutex<Option<oneshot::Sender<()>>>,
    tasks: PlMutex<Vec<oneshot::Sender<()>>>,
    refused: AtomicUsize,
    returned: AtomicUsize,
    finished: PlMutex<Vec<oneshot::Receiver<()>>>,
}

struct Handler(Arc<Service>);

impl ServiceHandler<A, RedbStorage> for Handler {
    fn route<'a>(
        &'a self,
        _stanza: RoutedStanza<A>,
        context: ServiceContext<'a, A, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let (release, gate) = oneshot::channel::<()>();
            let (done, finished) = oneshot::channel::<()>();
            let task = Box::pin(async move {
                let _ = gate.await;
                let _ = done.send(());
            });
            match context.outbound.detach(task) {
                Ok(()) => {
                    self.0.tasks.lock().push(release);
                    self.0.finished.lock().push(finished);
                }
                Err(task) => {
                    drop(release);
                    self.0.refused.fetch_add(1, Ordering::SeqCst);
                    task.await;
                    if finished.await.is_ok() {
                        self.0.returned.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            Ok(())
        })
    }

    fn undeliverable<'a>(
        &'a self,
        _context: ServiceContext<'a, A, RedbStorage>,
        report: UndeliverableReport<'a>,
    ) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            self.0.froms.lock().push(report.from.as_str().into());
            self.0.reports.lock().push(Report {
                to: report.to.as_str().into(),
                recipient: report.recipient,
                cause: report.cause,
            });
            let entered = self.0.entered.lock().take();
            if let Some(entered) = entered {
                let _ = entered.send(());
            }
            let gate = self.0.gate.lock().take();
            if let Some(gate) = gate {
                let _ = gate.await;
            }
        })
    }
}

struct FailingPolicy;

impl Extension<A, RedbStorage> for FailingPolicy {
    fn name(&self) -> &'static str {
        "failing-policy"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, A, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self);
        Ok(())
    }
}

impl PolicyHandler<RedbStorage> for FailingPolicy {
    fn check<'a>(&'a self, _: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        Box::pin(async {
            Err(HandlerError::Internal {
                condition: StanzaErrorCondition::InternalServerError,
                failure: Failure {
                    kind: FailureKind::Storage(StorageErrorKind::Unavailable),
                    operation: "test_policy_read",
                },
            })
        })
    }
}

struct CountingPolicy(Arc<AtomicUsize>);

impl Extension<A, RedbStorage> for CountingPolicy {
    fn name(&self) -> &'static str {
        "counting-policy"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, A, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self);
        Ok(())
    }
}

impl PolicyHandler<RedbStorage> for CountingPolicy {
    fn check<'a>(&'a self, _: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        Box::pin(async {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Verdict::Allow)
        })
    }
}

struct PanickingSource;

impl StanzaSource<A> for PanickingSource {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        panic!("extension source failure")
    }
}

struct Items(VecDeque<Result<Outgoing<A>, DeliveryError>>);

impl StanzaSource<A> for Items {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.0.pop_front()
    }
}

struct Tracked {
    items: Items,
    dropped: Arc<AtomicBool>,
}

impl StanzaSource<A> for Tracked {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.items.next()
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

async fn parsed(xml: &str) -> TestResult<RoutedStanza<A>> {
    let input = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let mut parser = XmppParser::new(
        input.as_bytes(),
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
        Some(StreamEvent::Stanza(stanza)) => Ok(RoutedStanza::from_parsed(stanza)),
        _ => Err("expected stanza".into()),
    }
}

async fn message(to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='groupchat' id='{id}' from='room@{DOMAIN}/nick' to='{to}'/>"
    ))
    .await
}

async fn message_in(room: &str, nick: &str, to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='groupchat' id='{id}' from='room@{room}/{nick}' to='{to}'/>"
    ))
    .await
}

async fn error_message(to: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='error' id='error' from='room@{DOMAIN}/nick' to='{to}'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>"
    ))
    .await
}

async fn presence(to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<presence id='{id}' from='room@{DOMAIN}/nick' to='{to}'/>"
    ))
    .await
}

async fn items(stanzas: Vec<(RoutedStanza<A>, u64)>) -> Items {
    Items(
        stanzas
            .into_iter()
            .map(|(stanza, recipient)| Ok(Outgoing { stanza, recipient }))
            .collect(),
    )
}

async fn messages(recipient: &str, ids: &[&str]) -> TestResult<Items> {
    let mut stanzas = Vec::with_capacity(ids.len());
    for id in ids {
        stanzas.push((message(recipient, id).await?, 0));
    }
    Ok(items(stanzas).await)
}

fn account(bare: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    Ok(AccountKey::try_from(
        Jid::parse_in(bare, &mut arena)?.resolve(&arena)?,
    )?)
}

fn delivered(registration: &Registration<A>) -> TestResult<Vec<String>> {
    registration
        .take_queued()
        .into_iter()
        .map(|entry| {
            let view = entry.stanza.resolve()?;
            Ok(view.id()?.ok_or("missing id")?.to_owned())
        })
        .collect()
}

fn pending_consumers(consumers: Vec<Consumer>) -> Vec<Pin<Box<dyn Future<Output = ()>>>> {
    consumers
}

struct Fixture {
    _directory: tempfile::TempDir,
    storage: RedbStorage,
    router: Router<A>,
    handle: RouterHandle<A>,
    lanes: Lanes<A>,
    service: Arc<Service>,
}

struct Setup {
    workers: usize,
    blocking: bool,
    failing_policy: bool,
    counting: Option<Arc<AtomicUsize>>,
    limits: Option<Limits>,
    hosts: Option<Hosts>,
    remote: Option<crate::s2s::outbound::RemoteRouter<A>>,
    services: Vec<(String, Option<ComponentRegistry<A>>)>,
    mailbox: MailboxBudget,
}

impl Setup {
    fn new(workers: usize) -> Self {
        Self {
            workers,
            blocking: false,
            failing_policy: false,
            counting: None,
            limits: None,
            hosts: None,
            remote: None,
            services: vec![(DOMAIN.into(), None)],
            mailbox: MailboxBudget::entries(48, 64),
        }
    }

    fn mailbox(mut self, budget: MailboxBudget) -> Self {
        self.mailbox = budget;
        self
    }

    fn blocking(mut self) -> Self {
        self.blocking = true;
        self
    }

    fn failing_policy(mut self) -> Self {
        self.failing_policy = true;
        self
    }

    fn counting(mut self, counter: &Arc<AtomicUsize>) -> Self {
        self.counting = Some(Arc::clone(counter));
        self
    }

    fn limits(mut self, limits: Limits) -> Self {
        self.limits = Some(limits);
        self
    }

    fn rooms(mut self, rooms: &[&str]) -> Self {
        self.services = rooms.iter().map(|room| ((*room).into(), None)).collect();
        self
    }
}

impl Fixture {
    fn new(workers: usize) -> TestResult<Self> {
        Self::assemble(Setup::new(workers))
    }

    fn blocking(workers: usize) -> TestResult<Self> {
        Self::assemble(Setup::new(workers).blocking())
    }

    fn assemble(setup: Setup) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let hosts = match setup.hosts {
            Some(hosts) => hosts,
            None => Hosts::new(&config.hosts, None)?,
        };
        let workers = NonZeroUsize::new(setup.workers).ok_or("zero workers")?;
        let service = Arc::new(Service::default());
        let services: BTreeMap<String, ServiceRoute<A>> = setup
            .services
            .into_iter()
            .map(|(domain, registry)| {
                let route = match registry {
                    Some(registry) => ServiceRoute::component(Arc::from(domain.as_str()), registry),
                    None => ServiceRoute::extension(
                        Arc::from(domain.as_str()),
                        Arc::new(Handler(Arc::clone(&service))),
                    ),
                };
                (domain, route)
            })
            .collect();
        let mut lanes = Lanes::new(
            workers,
            services.keys().map(String::as_str),
            &GlobalChunkAllocator,
        );
        if let Some(limits) = setup.limits {
            lanes.with_limits(limits);
        }
        let local = LocalRouter::with_options(
            GlobalChunkAllocator,
            default_max_directed_presence_recipients_per_resource(),
            workers,
        )
        .with_mailbox_budget(setup.mailbox);
        let mut router = Router::new(hosts, local)
            .with_services(services)
            .with_lanes(lanes.hub());
        if let Some(remote) = setup.remote {
            router = router.with_remote(remote);
        }
        if setup.blocking || setup.failing_policy || setup.counting.is_some() {
            let mut catalog = Extensions::default();
            catalog.register(Arc::new(Blocking))?;
            catalog.register(Arc::new(FailingPolicy))?;
            if let Some(counter) = &setup.counting {
                catalog.register(Arc::new(CountingPolicy(Arc::clone(counter))))?;
            }
            let enabled = if setup.failing_policy {
                "failing-policy"
            } else if setup.counting.is_some() {
                "counting-policy"
            } else {
                "blocking"
            };
            router = router.with_extensions(BTreeMap::from([(
                "localhost".into(),
                catalog.enable_host("localhost", [enabled])?,
            )]));
        }
        let handle = router.handle();
        Ok(Self {
            _directory: directory,
            storage,
            router,
            handle,
            lanes,
            service,
        })
    }

    fn consumers(&mut self) -> Vec<Pin<Box<dyn Future<Output = ()>>>> {
        pending_consumers(self.lanes.inline(&self.handle, &self.storage))
    }

    fn fan_out(&self) -> TestResult<Arc<dyn FanOut<A>>> {
        self.fan_out_for(DOMAIN)
    }

    fn fan_out_for(&self, room: &str) -> TestResult<Arc<dyn FanOut<A>>> {
        self.handle.fan_out(room).ok_or("missing fan out".into())
    }

    fn metrics(&self) -> Arc<ServiceMetrics> {
        self.lanes.hub().metrics()
    }

    async fn register(&self, bare: &str, resource: &str) -> TestResult<Registration<A>> {
        Ok(self
            .handle
            .register(&account(bare)?, Some(resource), NonZeroUsize::MIN)
            .await?)
    }

    async fn block(&self, owner: &str, blocked: &str) -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let target = Jid::parse_in(blocked, &mut arena)?;
        let owner = account(owner)?;
        let mut write = self.storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [21; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [22; 20],
                    [23; 20],
                ))),
            })
            .await?;
        write
            .change_blocklist(
                &owner,
                BlockChange::Block(&[RosterJid::from(target.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        Ok(())
    }

    async fn block_more(&self, owner: &str, blocked: &str) -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let target = Jid::parse_in(blocked, &mut arena)?;
        let mut write = self.storage.begin_write().await?;
        write
            .change_blocklist(
                &account(owner)?,
                BlockChange::Block(&[RosterJid::from(target.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        Ok(())
    }

    fn froms(&self) -> Vec<String> {
        std::mem::take(&mut *self.service.froms.lock())
    }

    fn reports(&self) -> Vec<Report> {
        std::mem::take(&mut *self.service.reports.lock())
    }

    fn sample(&self, expected: &str) -> TestResult {
        let mut registry = Registry::default();
        self.router
            .register_metrics(registry.sub_registry_with_prefix("lonewolf"));
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry)?;
        assert!(
            output.lines().any(|line| line == expected),
            "missing {expected}\n{output}"
        );
        Ok(())
    }
}

async fn pump(consumers: &mut [Pin<Box<dyn Future<Output = ()>>>], mut done: impl FnMut() -> bool) {
    for _ in 0..2000 {
        for consumer in consumers.iter_mut() {
            assert!(poll!(consumer.as_mut()).is_pending());
        }
        if done() {
            return;
        }
        compio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("lanes did not reach the expected state");
}

async fn settle(consumers: &mut [Pin<Box<dyn Future<Output = ()>>>]) {
    for _ in 0..1024 {
        for consumer in consumers.iter_mut() {
            assert!(poll!(consumer.as_mut()).is_pending());
        }
    }
}

async fn step(
    clock: &FrozenClock,
    consumers: &mut [Pin<Box<dyn Future<Output = ()>>>],
    by: Duration,
) {
    clock.advance(by);
    settle(consumers).await;
}

fn parked_recipients(metrics: &ServiceMetrics) -> u32 {
    metrics
        .parked_lane(0)
        .map_or(0, |slot| slot.load(Ordering::Relaxed))
}

fn parked_stanzas(metrics: &ServiceMetrics) -> u32 {
    metrics
        .parked_stanzas_lane(0)
        .map_or(0, |slot| slot.load(Ordering::Relaxed))
}

fn ids(prefix: &str, count: usize) -> Vec<String> {
    (0..count).map(|index| format!("{prefix}{index}")).collect()
}

async fn sequence(to: &str, recipient: u64, prefix: &str, count: usize) -> TestResult<Items> {
    let mut stanzas = Vec::with_capacity(count);
    for index in 0..count {
        stanzas.push((message(to, &format!("{prefix}{index}")).await?, recipient));
    }
    Ok(items(stanzas).await)
}

fn queued(metrics: &ServiceMetrics, lane: usize) -> u32 {
    metrics
        .lane(lane)
        .map_or(0, |slot| slot.load(Ordering::Relaxed))
}

#[test]
fn sources_on_one_lane_deliver_in_submission_order() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out.reserve(&[(LANE_0, 4)]).ok_or("reservation")?;
        let to = "alice@localhost/desk";
        fan_out.submit(
            &mut reservation,
            LANE_0,
            2,
            Box::new(messages(to, &["1", "2"]).await?),
        );
        fan_out.submit_unmetered(LANE_0, Box::new(messages(to, &["3"]).await?));
        fan_out.submit(
            &mut reservation,
            LANE_0,
            2,
            Box::new(messages(to, &["4", "5"]).await?),
        );
        fixture.sample("lonewolf_router_service_lane_queued_stanzas{lane=\"0\"} 4")?;
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            seen.len() == 5
        })
        .await;
        assert_eq!(seen, ["1", "2", "3", "4", "5"]);
        drop(reservation);
        assert_eq!(queued(&fixture.metrics(), 0), 0);
        fixture.sample("lonewolf_router_service_lane_queued_stanzas{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_queued_stanzas_limit 16384")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn two_lanes_preserve_per_recipient_order_under_interleaving() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(2)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let mut expected_alice = Vec::new();
        let mut expected_bob = Vec::new();
        for round in 0..4 {
            let a = [format!("a{round}x"), format!("a{round}y")];
            let b = [format!("b{round}x"), format!("b{round}y")];
            let a_refs: Vec<&str> = a.iter().map(String::as_str).collect();
            let b_refs: Vec<&str> = b.iter().map(String::as_str).collect();
            fan_out.submit_unmetered(
                LANE_0,
                Box::new(messages("alice@localhost/desk", &a_refs).await?),
            );
            fan_out.submit_unmetered(
                LANE_1,
                Box::new(messages("bob@localhost/desk", &b_refs).await?),
            );
            expected_alice.extend(a);
            expected_bob.extend(b);
        }
        let mut consumers = fixture.consumers();
        let mut lane_1 = consumers.pop().ok_or("lane 1")?;
        let mut lane_0 = consumers.pop().ok_or("lane 0")?;
        let mut seen_alice = Vec::new();
        let mut seen_bob = Vec::new();
        for lane in [1, 1, 1, 0, 1, 0, 0, 0, 1, 0, 0, 1, 1, 0] {
            let consumer = if lane == 0 { &mut lane_0 } else { &mut lane_1 };
            assert!(poll!(consumer.as_mut()).is_pending());
            seen_alice.extend(delivered(&alice)?);
            seen_bob.extend(delivered(&bob)?);
        }
        assert_eq!(seen_alice, expected_alice);
        assert_eq!(seen_bob, expected_bob);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn lane_admission_is_all_or_nothing() -> TestResult {
    run(async {
        let fixture = Fixture::new(2)?;
        let fan_out = fixture.fan_out()?;
        let metrics = fixture.metrics();
        let full = fan_out
            .reserve(&[(LANE_0, LANE_BUDGET_STANZAS)])
            .ok_or("full lane")?;
        assert_eq!(queued(&metrics, 0), LANE_BUDGET_STANZAS);
        assert!(fan_out.reserve(&[(LANE_1, 10), (LANE_0, 1)]).is_none());
        assert_eq!(
            (queued(&metrics, 0), queued(&metrics, 1)),
            (LANE_BUDGET_STANZAS, 0)
        );
        assert!(
            fan_out
                .reserve(&[(LANE_1, 10), (LaneId::new(9), 1)])
                .is_none()
        );
        assert!(
            fan_out
                .reserve(&[(LANE_1, LANE_BUDGET_STANZAS), (LANE_1, 1)])
                .is_none()
        );
        assert_eq!(queued(&metrics, 1), 0);
        assert_eq!(metrics.refusals(), 3);
        fixture.sample("lonewolf_router_service_lane_reservations_refused_total 3")?;
        let both = fan_out.reserve(&[]).ok_or("empty reservation")?;
        let split = fan_out
            .reserve(&[(LANE_1, 5), (LANE_1, 6)])
            .ok_or("duplicates")?;
        assert_eq!(queued(&metrics, 1), 11);
        drop((both, split));
        assert_eq!(queued(&metrics, 1), 0);
        drop(full);
        assert_eq!(queued(&metrics, 0), 0);
        fixture.sample("lonewolf_router_service_lane_queued_stanzas{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_queued_stanzas{lane=\"1\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
#[should_panic(expected = "holds less")]
fn submit_panics_when_the_reservation_holds_less_than_the_weight() {
    let result = run(async {
        let fixture = Fixture::new(1)?;
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out.reserve(&[(LANE_0, 1)]).ok_or("reservation")?;
        let source = Box::new(Items(VecDeque::new()));
        fan_out.submit(&mut reservation, LANE_0, 2, source);
        Ok(())
    });
    drop(result);
}

#[test]
fn unmetered_sources_bypass_a_full_lane() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let full = fan_out
            .reserve(&[(LANE_0, LANE_BUDGET_STANZAS)])
            .ok_or("full lane")?;
        assert!(fan_out.reserve(&[(LANE_0, 1)]).is_none());
        fan_out.submit_unmetered(
            LANE_0,
            Box::new(messages("alice@localhost/desk", &["leave"]).await?),
        );
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            !seen.is_empty()
        })
        .await;
        assert_eq!(seen, ["leave"]);
        assert_eq!(queued(&fixture.metrics(), 0), LANE_BUDGET_STANZAS);
        drop(full);
        assert_eq!(queued(&fixture.metrics(), 0), 0);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_mailbox_reports_overflow_with_the_recipient_number_and_spares_others() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let mut stanzas = Vec::new();
        for index in 0..48 {
            stanzas.push((
                message("alice@localhost/desk", &format!("m{index}")).await?,
                index,
            ));
        }
        stanzas.push((message("alice@localhost/desk", "late").await?, 99));
        stanzas.push((message("bob@localhost/desk", "other").await?, 7));
        fixture
            .fan_out()?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(delivered(&bob)?, ["other"]);
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        step(&clock, &mut consumers, PARK_TIMEOUT).await;
        assert_eq!(
            fixture.reports(),
            [Report {
                to: "alice@localhost/desk".into(),
                recipient: 99,
                cause: Undeliverable::Overflow,
            }]
        );
        assert_eq!(alice.take_queued().len(), 48);
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 0")?;
        fixture.sample("lonewolf_router_service_stanzas_failed_total 0")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn policy_filtered_stanza_is_not_a_failure() -> TestResult {
    run(async {
        let mut fixture = Fixture::blocking(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        fixture
            .block("alice@localhost", &format!("room@{DOMAIN}"))
            .await?;
        let to = "alice@localhost/desk";
        let allowed = parsed(&format!(
            "<message type='groupchat' id='allowed' from='other@{DOMAIN}/nick' to='{to}'/>"
        ))
        .await?;
        let stanzas = vec![
            (message(to, "blocked-message").await?, 1),
            (presence(to, "blocked-presence").await?, 2),
            (allowed, 3),
        ];
        fixture
            .fan_out()?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            !seen.is_empty()
        })
        .await;
        assert_eq!(seen, ["allowed"]);
        assert!(fixture.reports().is_empty());
        assert_eq!(fixture.metrics().failures(), 0);
        for cause in [
            Undeliverable::Overflow,
            Undeliverable::Gone,
            Undeliverable::Unroutable,
        ] {
            assert_eq!(fixture.metrics().undeliverables(cause), 0);
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_resource_reports_gone_even_when_it_blocked_the_sender() -> TestResult {
    run(async {
        for blocking in [true, false] {
            let mut fixture = if blocking {
                Fixture::blocking(1)?
            } else {
                Fixture::new(1)?
            };
            let other = fixture.register("alice@localhost", "other").await?;
            if blocking {
                fixture
                    .block("alice@localhost", &format!("room@{DOMAIN}"))
                    .await?;
            }
            let to = "alice@localhost/desk";
            let stanzas = vec![
                (message(to, "gone-message").await?, 1),
                (presence(to, "gone-presence").await?, 2),
                (error_message(to).await?, 3),
            ];
            fixture
                .fan_out()?
                .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
            let mut consumers = fixture.consumers();
            let service = Arc::clone(&fixture.service);
            pump(&mut consumers, || service.reports.lock().len() == 3).await;
            assert_eq!(
                fixture.reports(),
                [
                    Report {
                        to: to.into(),
                        recipient: 1,
                        cause: Undeliverable::Gone
                    },
                    Report {
                        to: to.into(),
                        recipient: 2,
                        cause: Undeliverable::Gone
                    },
                    Report {
                        to: to.into(),
                        recipient: 3,
                        cause: Undeliverable::Gone
                    },
                ]
            );
            assert!(other.take_queued().is_empty());
            let outcomes = fixture.handle.metrics();
            assert_eq!(outcomes.messages(MessageOutcome::Rejected), 1);
            assert_eq!(outcomes.messages(MessageOutcome::Discarded), 1);
            fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 3")?;
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

fn federating_hosts(directory: &std::path::Path) -> TestResult<Hosts> {
    use crate::config::{HostConfig, HostTlsConfig, HostTlsSource};
    use base64::Engine as _;
    let parameters =
        rcgen::CertificateParams::new(vec!["example.com".into(), "room.example.com".into()])?;
    let (certificate, key) = crate::hosts::test_support::material(parameters)?;
    let certificate_chain_path = directory.join("certificate.pem");
    let private_key_path = directory.join("key.pem");
    for (label, bytes, path) in [
        ("CERTIFICATE", certificate.as_ref(), &certificate_chain_path),
        ("PRIVATE KEY", key.secret_der(), &private_key_path),
    ] {
        std::fs::write(
            path,
            format!(
                "-----BEGIN {label}-----\n{}\n-----END {label}-----\n",
                base64::engine::general_purpose::STANDARD.encode(bytes)
            ),
        )?;
    }
    let host = HostConfig {
        tls: Some(HostTlsConfig {
            source: HostTlsSource::Files {
                certificate_chain_path,
                private_key_path,
            },
            client_auth: None,
        }),
        ..Default::default()
    };
    Ok(Hosts::new(
        &BTreeMap::from([("example.com".into(), host)]),
        Some("example.com"),
    )?)
}

async fn remote_message(from: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='groupchat' id='{id}' from='{from}' to='alice@remote.test/desk'/>"
    ))
    .await
}

#[test]
fn backoff_and_uncovered_domain_report_unroutable() -> TestResult {
    run(async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_hosts(directory.path())?;
        for state in [
            AdmissionState::Backoff(RemoteFailure::NotFound),
            AdmissionState::Backoff(RemoteFailure::Timeout),
        ] {
            let remote = RemoteFixture::with_hosts_and_pair(
                state,
                NonZeroUsize::MIN,
                hosts.clone(),
                ("room.example.com".into(), "remote.test".into()),
            )?;
            let mut setup = Setup::new(1);
            setup.hosts = Some(hosts.clone());
            setup.remote = Some(remote.remote());
            setup.services = vec![
                ("room.example.com".into(), None),
                ("uncovered.example.com".into(), None),
            ];
            let mut fixture = Fixture::assemble(setup)?;
            let covered = remote_message("room@room.example.com/nick", "covered").await?;
            let uncovered = remote_message("room@uncovered.example.com/nick", "uncovered").await?;
            let covered_lane = fixture
                .handle
                .fan_out("room.example.com")
                .ok_or("covered fan out")?;
            let uncovered_lane = fixture
                .handle
                .fan_out("uncovered.example.com")
                .ok_or("uncovered fan out")?;
            covered_lane.submit_unmetered(LANE_0, Box::new(items(vec![(covered, 1)]).await));
            uncovered_lane.submit_unmetered(LANE_0, Box::new(items(vec![(uncovered, 2)]).await));
            let mut consumers = fixture.consumers();
            let service = Arc::clone(&fixture.service);
            pump(&mut consumers, || service.reports.lock().len() == 2).await;
            let mut reports = fixture.reports();
            reports.sort_by_key(|report| report.recipient);
            assert_eq!(
                reports,
                [
                    Report {
                        to: "alice@remote.test/desk".into(),
                        recipient: 1,
                        cause: Undeliverable::Unroutable
                    },
                    Report {
                        to: "alice@remote.test/desk".into(),
                        recipient: 2,
                        cause: Undeliverable::Unroutable
                    },
                ]
            );
            fixture
                .sample("lonewolf_router_service_undeliverable_total{cause=\"unroutable\"} 2")?;
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn full_link_queue_parks_a_remote_recipient() -> TestResult {
    run(async {
        for drained in [true, false] {
            let clock = FrozenClock::start();
            let directory = tempfile::tempdir()?;
            let hosts = federating_hosts(directory.path())?;
            let remote = RemoteFixture::with_hosts_and_pair(
                AdmissionState::Link,
                NonZeroUsize::MIN,
                hosts.clone(),
                ("room.example.com".into(), "remote.test".into()),
            )?;
            let mut setup = Setup::new(1);
            setup.hosts = Some(hosts);
            setup.remote = Some(remote.remote());
            setup.services = vec![("room.example.com".into(), None)];
            let mut fixture = Fixture::assemble(setup)?;
            let stanzas = vec![
                (
                    remote_message("room@room.example.com/nick", "first").await?,
                    1,
                ),
                (
                    remote_message("room@room.example.com/nick", "second").await?,
                    2,
                ),
            ];
            fixture
                .handle
                .fan_out("room.example.com")
                .ok_or("fan out")?
                .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            let received = |remote: &RemoteFixture| -> TestResult<Option<String>> {
                remote
                    .receive()?
                    .map(|stanza| Ok(stanza.resolve()?.id()?.ok_or("missing id")?.to_owned()))
                    .transpose()
            };
            assert!(fixture.reports().is_empty());
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
            if drained {
                assert_eq!(received(&remote)?.as_deref(), Some("first"));
                step(&clock, &mut consumers, PARK_RETRY_MIN).await;
                assert_eq!(received(&remote)?.as_deref(), Some("second"));
                assert!(fixture.reports().is_empty());
                fixture
                    .sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
            } else {
                step(&clock, &mut consumers, PARK_TIMEOUT).await;
                assert_eq!(
                    fixture.reports(),
                    [Report {
                        to: "alice@remote.test/desk".into(),
                        recipient: 2,
                        cause: Undeliverable::Overflow
                    }]
                );
                assert_eq!(received(&remote)?.as_deref(), Some("first"));
                assert_eq!(received(&remote)?, None);
                fixture
                    .sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
                fixture.sample(
                    "lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 1",
                )?;
            }
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn component_destination_reports_unroutable() -> TestResult {
    run(async {
        let config: ComponentsConfig =
            toml::from_str("[domains.'muc.localhost']\nsecret = 'component-test-secret-0001'")?;
        let registry = ComponentRegistry::new(
            &config,
            credentials::load(&config)?,
            &ComponentLimits::default(),
            ComponentMetrics::new(1, config.domains.len()),
        );
        let mut setup = Setup::new(1);
        setup.services = vec![
            (DOMAIN.into(), None),
            ("muc.localhost".into(), Some(registry)),
        ];
        let mut fixture = Fixture::assemble(setup)?;
        let stanza = message("visitor@muc.localhost/nick", "component").await?;
        fixture
            .fan_out()?
            .submit_unmetered(LANE_0, Box::new(items(vec![(stanza, 5)]).await));
        let mut consumers = fixture.consumers();
        let service = Arc::clone(&fixture.service);
        pump(&mut consumers, || service.reports.lock().len() == 1).await;
        assert_eq!(
            fixture.reports(),
            [Report {
                to: "visitor@muc.localhost/nick".into(),
                recipient: 5,
                cause: Undeliverable::Unroutable,
            }]
        );
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn internal_failures_are_counted_and_not_reported() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let forged = parsed("<message type='groupchat' id='forged' from='room@elsewhere.test/nick' to='alice@localhost/desk'/>")
        .await?;
        let source = Items(VecDeque::from([
            Err(DeliveryError),
            Ok(Outgoing {
                stanza: forged,
                recipient: 3,
            }),
            Ok(Outgoing {
                stanza: message("alice@localhost/desk", "fine").await?,
                recipient: 4,
            }),
        ]));
        fixture
            .fan_out()?
            .submit_unmetered(LANE_0, Box::new(source));
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            !seen.is_empty()
        })
        .await;
        assert_eq!(seen, ["fine"]);
        assert!(fixture.reports().is_empty());
        assert_eq!(fixture.metrics().failures(), 2);
        fixture.sample("lonewolf_router_service_stanzas_failed_total 2")?;
        let fan_out = fixture.fan_out()?;
        let metrics = fixture.metrics();
        fixture.router.shutdown().await?;
        fan_out.submit_unmetered(
            LANE_0,
            Box::new(messages("alice@localhost/desk", &["stopped"]).await?),
        );
        pump(&mut consumers, || metrics.failures() == 3).await;
        assert!(alice.take_queued().is_empty());
        assert_eq!(metrics.undeliverables(Undeliverable::Gone), 0);
        Ok(())
    })
}

#[test]
fn policy_handler_failure_is_counted_and_not_reported() -> TestResult {
    run(async {
        let mut fixture = Fixture::assemble(Setup::new(1).failing_policy())?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let to = "alice@localhost/desk";
        let stanzas = vec![
            (message(to, "failed-message").await?, 1),
            (presence(to, "failed-presence").await?, 2),
        ];
        fixture
            .fan_out()?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        let metrics = fixture.metrics();
        pump(&mut consumers, || metrics.failures() == 2).await;
        assert!(alice.take_queued().is_empty());
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_stanzas_failed_total 2")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_panicking_source_is_counted_and_the_lane_keeps_consuming() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out.reserve(&[(LANE_0, 1)]).ok_or("reservation")?;
        fan_out.submit(&mut reservation, LANE_0, 1, Box::new(PanickingSource));
        fan_out.submit_unmetered(
            LANE_0,
            Box::new(messages("alice@localhost/desk", &["after"]).await?),
        );
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            !seen.is_empty()
        })
        .await;
        assert_eq!(seen, ["after"]);
        assert_eq!(fixture.metrics().drops(DropReason::Panic), 1);
        assert_eq!(fixture.metrics().failures(), 0);
        assert_eq!(queued(&fixture.metrics(), 0), 0);
        fixture.sample("lonewolf_router_service_sources_dropped_total{reason=\"panic\"} 1")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unmetered_submission_to_an_unknown_lane_is_counted_as_dropped() -> TestResult {
    run(async {
        let fixture = Fixture::new(1)?;
        fixture
            .fan_out()?
            .submit_unmetered(LaneId::new(7), Box::new(Items(VecDeque::new())));
        assert_eq!(fixture.metrics().drops(DropReason::UnknownLane), 1);
        assert_eq!(fixture.metrics().failures(), 0);
        fixture
            .sample("lonewolf_router_service_sources_dropped_total{reason=\"unknown_lane\"} 1")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unmetered_sources_are_capped_per_lane_and_slots_return_after_delivery() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let fan_out = fixture.fan_out()?;
        for _ in 0..UNMETERED_SOURCES_PER_LANE {
            fan_out.submit_unmetered(LANE_0, Box::new(Items(VecDeque::new())));
        }
        assert_eq!(fixture.metrics().drops(DropReason::UnmeteredLimit), 0);
        fixture
            .sample("lonewolf_router_service_lane_queued_unmetered_sources{lane=\"0\"} 65536")?;
        fixture.sample("lonewolf_router_service_lane_queued_unmetered_sources_limit 65536")?;
        let dropped = Arc::new(AtomicBool::new(false));
        fan_out.submit_unmetered(
            LANE_0,
            Box::new(Tracked {
                items: Items(VecDeque::new()),
                dropped: Arc::clone(&dropped),
            }),
        );
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(fixture.metrics().drops(DropReason::UnmeteredLimit), 1);
        assert_eq!(fixture.metrics().failures(), 0);
        fixture.sample(
            "lonewolf_router_service_sources_dropped_total{reason=\"unmetered_limit\"} 1",
        )?;
        let mut consumers = fixture.consumers();
        for _ in 0..=UNMETERED_SOURCES_PER_LANE {
            assert!(poll!(consumers[0].as_mut()).is_pending());
        }
        fixture.sample("lonewolf_router_service_lane_queued_unmetered_sources{lane=\"0\"} 0")?;
        fan_out.submit_unmetered(LANE_0, Box::new(Items(VecDeque::new())));
        assert_eq!(fixture.metrics().drops(DropReason::UnmeteredLimit), 1);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_metered_source_of_weight_zero_is_dropped() -> TestResult {
    run(async {
        let fixture = Fixture::new(1)?;
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out.reserve(&[(LANE_0, 0)]).ok_or("reservation")?;
        let dropped = Arc::new(AtomicBool::new(false));
        fan_out.submit(
            &mut reservation,
            LANE_0,
            0,
            Box::new(Tracked {
                items: messages("alice@localhost/desk", &["free"]).await?,
                dropped: Arc::clone(&dropped),
            }),
        );
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(fixture.metrics().drops(DropReason::Weight), 1);
        assert_eq!(fixture.metrics().failures(), 0);
        fixture.sample("lonewolf_router_service_sources_dropped_total{reason=\"weight\"} 1")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_metered_source_is_stopped_after_its_weight() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out.reserve(&[(LANE_0, 2)]).ok_or("reservation")?;
        fan_out.submit(
            &mut reservation,
            LANE_0,
            2,
            Box::new(messages("alice@localhost/desk", &["1", "2", "3", "4"]).await?),
        );
        let mut consumers = fixture.consumers();
        let metrics = fixture.metrics();
        pump(&mut consumers, || metrics.drops(DropReason::OverYield) == 1).await;
        assert_eq!(delivered(&alice)?, ["1", "2"]);
        assert_eq!(queued(&metrics, 0), 0);
        assert_eq!(metrics.failures(), 0);
        fixture.sample("lonewolf_router_service_sources_dropped_total{reason=\"over_yield\"} 1")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn consumer_yields_so_a_draining_recipient_keeps_up() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let received = Rc::new(std::cell::Cell::new(0_usize));
        let (stop, stopped) = oneshot::channel::<()>();
        let counter = Rc::clone(&received);
        let drain = compio::runtime::spawn(async move {
            let mut stopped = std::pin::pin!(stopped);
            loop {
                let next = std::pin::pin!(alice.recv());
                match futures_util::future::select(next, stopped.as_mut()).await {
                    futures_util::future::Either::Left((Some(_), _)) => {
                        counter.set(counter.get() + 1);
                    }
                    _ => return,
                }
            }
        });
        let fan_out = fixture.fan_out()?;
        for source in 0..6 {
            let ids: Vec<String> = (0..40).map(|index| format!("{source}-{index}")).collect();
            let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
            fan_out.submit_unmetered(
                LANE_0,
                Box::new(messages("alice@localhost/desk", &refs).await?),
            );
        }
        let consumers: Vec<_> = fixture.consumers();
        let tasks: Vec<_> = consumers.into_iter().map(compio::runtime::spawn).collect();
        for _ in 0..2000 {
            if received.get() == 240 {
                break;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(received.get(), 240);
        assert!(fixture.reports().is_empty());
        assert_eq!(fixture.metrics().undeliverables(Undeliverable::Overflow), 0);
        let _ = stop.send(());
        let _ = drain.await;
        drop(tasks);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn service_task_runs_until_done_and_respects_its_limit() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let _consumers = fixture.consumers();
        let route = fixture
            .handle
            .service(DOMAIN)
            .ok_or("service route")?
            .clone();
        let work = crate::delivery::WorkGroup::new().handle();
        let allocator = GlobalChunkAllocator;
        let stage = Stage {
            router: &fixture.handle,
            storage: &fixture.storage,
            allocator: &allocator,
            work: &work,
        };
        let request = parsed(&format!(
            "<message type='chat' id='r' from='alice@localhost/desk' to='room@{DOMAIN}'/>"
        ))
        .await?;
        let limit = 4096;
        for _ in 0..limit {
            dispatch(&stage, &route, request.clone())
                .await
                .map_err(|_| "dispatch")?;
        }
        assert_eq!(fixture.service.tasks.lock().len(), limit);
        fixture.sample("lonewolf_router_service_tasks 4096")?;
        fixture.sample("lonewolf_router_service_tasks_limit 4096")?;
        fixture.sample("lonewolf_router_detached_tasks 0")?;
        dispatch(&stage, &route, request.clone())
            .await
            .map_err(|_| "dispatch")?;
        assert_eq!(fixture.service.refused.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.service.returned.load(Ordering::SeqCst), 1);
        assert_eq!(fixture.service.tasks.lock().len(), limit);

        let released = fixture.service.tasks.lock().pop().ok_or("task")?;
        let finished = fixture.service.finished.lock().pop().ok_or("completion")?;
        let _ = released.send(());
        finished.await?;
        for _ in 0..100 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        fixture.sample("lonewolf_router_service_tasks 4095")?;
        dispatch(&stage, &route, request.clone())
            .await
            .map_err(|_| "dispatch")?;
        assert_eq!(fixture.service.refused.load(Ordering::SeqCst), 1);
        fixture.sample("lonewolf_router_service_tasks 4096")?;

        fixture.router.stop();
        for _ in 0..100 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        fixture.sample("lonewolf_router_service_tasks 0")?;
        dispatch(&stage, &route, request)
            .await
            .map_err(|_| "dispatch")?;
        assert_eq!(fixture.service.refused.load(Ordering::SeqCst), 2);
        assert_eq!(fixture.service.returned.load(Ordering::SeqCst), 2);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn shutdown_stops_consumers_before_the_deadline_and_drops_queued_sources() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(2)?;
        let dispatcher = CoreDispatcher::new(
            NonZeroUsize::new(2).ok_or("workers")?,
            NonZeroUsize::new(8).ok_or("capacity")?,
        )?;
        let (release, gate) = oneshot::channel();
        let (entered, running) = oneshot::channel();
        *fixture.service.gate.lock() = Some(gate);
        *fixture.service.entered.lock() = Some(entered);
        let fan_out = fixture.fan_out()?;
        let mut reservation = fan_out
            .reserve(&[(LANE_0, 3), (LANE_1, 2)])
            .ok_or("reservation")?;
        fan_out.submit(
            &mut reservation,
            LANE_0,
            1,
            Box::new(messages("alice@localhost/missing", &["blocked"]).await?),
        );
        let dropped = Arc::new(AtomicBool::new(false));
        fan_out.submit(
            &mut reservation,
            LANE_0,
            2,
            Box::new(Tracked {
                items: messages("alice@localhost/missing", &["queued"]).await?,
                dropped: Arc::clone(&dropped),
            }),
        );
        let idle_dropped = Arc::new(AtomicBool::new(false));
        fan_out.submit(
            &mut reservation,
            LANE_1,
            2,
            Box::new(Tracked {
                items: Items(VecDeque::new()),
                dropped: Arc::clone(&idle_dropped),
            }),
        );
        fixture
            .lanes
            .start(&dispatcher.handle(), &fixture.handle, &fixture.storage)
            .await?;
        running.await?;
        assert_eq!(queued(&fixture.metrics(), 0), 3);
        let deadline = Instant::now() + Duration::from_secs(30);
        fixture.lanes.stop(deadline);
        let started = Instant::now();
        fixture.lanes.join().await?;
        dispatcher.shutdown_at(deadline).await?;
        assert!(started.elapsed() < Duration::from_secs(10));
        assert!(dropped.load(Ordering::SeqCst));
        assert!(idle_dropped.load(Ordering::SeqCst));
        assert_eq!(queued(&fixture.metrics(), 0), 0);
        assert_eq!(queued(&fixture.metrics(), 1), 0);
        fan_out.submit_unmetered(LANE_0, Box::new(Items(VecDeque::new())));
        drop((release, reservation));
        fixture.sample("lonewolf_router_service_lane_queued_stanzas{lane=\"0\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn current_is_lane_zero_off_a_worker_and_the_worker_index_on_one() -> TestResult {
    run(async {
        let fixture = Fixture::new(2)?;
        let dispatcher = CoreDispatcher::new(
            NonZeroUsize::new(2).ok_or("workers")?,
            NonZeroUsize::new(8).ok_or("capacity")?,
        )?;
        let fan_out = fixture.fan_out()?;
        assert_eq!(fan_out.current(), LANE_0);
        assert_eq!(fan_out.lanes(), 2);
        let remote = Arc::clone(&fan_out);
        let lane = dispatcher
            .handle()
            .dispatch_at(1, move |_| async move { remote.current() })
            .await?
            .await?;
        assert_eq!(lane, LANE_1);
        dispatcher
            .shutdown_at(Instant::now() + Duration::from_secs(5))
            .await?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

const ALICE: &str = "alice@localhost/desk";

#[derive(Clone, Default)]
struct Watch {
    pulled: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

impl Watch {
    fn pulled(&self) -> usize {
        self.pulled.load(Ordering::SeqCst)
    }

    fn dropped(&self) -> bool {
        self.dropped.load(Ordering::SeqCst)
    }
}

struct Scripted {
    items: Items,
    declared: bool,
    best_effort: bool,
    panic_at: Option<usize>,
    calls: usize,
    watch: Watch,
}

impl Scripted {
    fn new(items: Items, declared: bool) -> (Self, Watch) {
        let watch = Watch::default();
        let source = Self {
            items,
            declared,
            best_effort: false,
            panic_at: None,
            calls: 0,
            watch: watch.clone(),
        };
        (source, watch)
    }

    fn flagged_best_effort(mut self) -> Self {
        self.best_effort = true;
        self
    }

    fn panicking_at(mut self, call: usize) -> Self {
        self.panic_at = Some(call);
        self
    }
}

impl StanzaSource<A> for Scripted {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.calls += 1;
        assert_ne!(self.panic_at, Some(self.calls), "held source failure");
        let next = self.items.next();
        if next.is_some() {
            self.watch.pulled.fetch_add(1, Ordering::SeqCst);
        }
        next
    }

    fn single_recipient(&self) -> bool {
        self.declared
    }

    fn best_effort(&self) -> bool {
        self.best_effort
    }
}

impl Drop for Scripted {
    fn drop(&mut self) {
        self.watch.dropped.store(true, Ordering::SeqCst);
    }
}

fn submit(fan_out: &Arc<dyn FanOut<A>>, source: impl StanzaSource<A> + 'static) {
    fan_out.submit_unmetered(LANE_0, Box::new(source));
}

async fn declared(fan_out: &Arc<dyn FanOut<A>>, items: Items) -> Watch {
    let (source, watch) = Scripted::new(items, true);
    submit(fan_out, source);
    watch
}

async fn take_one(registration: &Registration<A>) -> TestResult<Option<String>> {
    let next = std::pin::pin!(registration.recv());
    match poll!(next) {
        Poll::Ready(Some(entry)) => Ok(Some(
            entry
                .stanza
                .resolve()?
                .id()?
                .ok_or("missing id")?
                .to_owned(),
        )),
        _ => Ok(None),
    }
}

async fn room_items(room: &str, to: &str, recipient: u64, ids: &[&str]) -> TestResult<Items> {
    let mut stanzas = Vec::with_capacity(ids.len());
    for id in ids {
        stanzas.push((message_in(room, "nick", to, id).await?, recipient));
    }
    Ok(items(stanzas).await)
}

fn overflow_report(to: &str, recipient: u64) -> Report {
    Report {
        to: to.into(),
        recipient,
        cause: Undeliverable::Overflow,
    }
}

#[test]
fn parked_recipient_receives_its_backlog_in_order_after_draining() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        for ids in [&["h"][..], &["b1"], &["b2"], &["c1", "c2"], &["d1"]] {
            submit(&fan_out, messages(ALICE, ids).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 6")?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&alice)?, ["h", "b1", "b2", "c1", "c2", "d1"]);
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients_limit 256")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(fixture.metrics().undeliverables(Undeliverable::Overflow), 0);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn snapshot_larger_than_the_session_queue_is_delivered_completely() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        let (source, watch) = Scripted::new(sequence(ALICE, 0, "s", 200).await?, true);
        let mut reservation = fan_out.reserve(&[(LANE_0, 200)]).ok_or("reservation")?;
        fan_out.submit(&mut reservation, LANE_0, 200, Box::new(source));
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 49);
        assert_eq!(queued(&fixture.metrics(), 0), 0);
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 1")?;
        let mut seen = delivered(&alice)?;
        for _ in 0..6 {
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            seen.extend(delivered(&alice)?);
            assert!(watch.pulled() <= seen.len() + 1);
        }
        assert_eq!(seen, ids("s", 200));
        assert_eq!(watch.pulled(), 200);
        assert!(watch.dropped());
        drop(reservation);
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn mixed_shape_source_serves_others_while_its_recipient_is_parked() -> TestResult {
    run(async {
        for overflow in [false, true] {
            let clock = FrozenClock::start();
            let mut fixture = Fixture::new(1)?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            let bob = fixture.register("bob@localhost", "desk").await?;
            let carol = fixture.register("carol@localhost", "desk").await?;
            let first = if overflow { 114 } else { 54 };
            let mut stanzas = Vec::new();
            for index in 1..=first {
                stanzas.push((message(ALICE, &format!("j{index}")).await?, 1));
            }
            stanzas.push((message("bob@localhost/desk", "k").await?, 2));
            stanzas.push((message("carol@localhost/desk", "l").await?, 3));
            for index in first + 1..=first + 2 {
                stanzas.push((message(ALICE, &format!("j{index}")).await?, 1));
            }
            submit(&fixture.fan_out()?, items(stanzas).await);
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            assert_eq!(delivered(&bob)?, ["k"]);
            assert_eq!(delivered(&carol)?, ["l"]);
            let head: Vec<String> = (1..=48).map(|index| format!("j{index}")).collect();
            assert_eq!(delivered(&alice)?, head);
            if overflow {
                assert_eq!(fixture.reports(), [overflow_report(ALICE, 1)]);
                fixture.sample(
                    "lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 1",
                )?;
                fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
                step(&clock, &mut consumers, PARK_TIMEOUT).await;
                assert!(delivered(&alice)?.is_empty());
            } else {
                assert!(fixture.reports().is_empty());
                fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 8")?;
                step(&clock, &mut consumers, PARK_RETRY_MIN).await;
                let expected: Vec<String> = (49..=56).map(|index| format!("j{index}")).collect();
                assert_eq!(delivered(&alice)?, expected);
            }
            assert!(fixture.reports().is_empty());
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn declared_source_that_strays_is_stopped_and_counted() -> TestResult {
    run(async {
        for (parked, kind) in [
            (false, "to"),
            (true, "to"),
            (false, "number"),
            (true, "number"),
            (false, "room"),
            (true, "room"),
        ] {
            let clock = FrozenClock::start();
            let mut fixture = Fixture::new(1)?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            let bob = fixture.register("bob@localhost", "desk").await?;
            let fan_out = fixture.fan_out()?;
            let mut expected = Vec::new();
            if parked {
                submit(&fan_out, sequence(ALICE, 1, "fill", 48).await?);
                expected = ids("fill", 48);
            }
            let stray = match kind {
                "to" => (message("bob@localhost/desk", "k").await?, 1),
                "number" => (message(ALICE, "k").await?, 2),
                _ => {
                    let xml = format!(
                        "<message type='groupchat' id='k' from='other@{DOMAIN}/nick' to='{ALICE}'/>"
                    );
                    (parsed(&xml).await?, 1)
                }
            };
            let stanzas = vec![
                (message(ALICE, "j1").await?, 1),
                (message(ALICE, "j2").await?, 1),
                stray,
                (message(ALICE, "j3").await?, 1),
            ];
            let watch = declared(&fan_out, items(stanzas).await).await;
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            let mut seen = delivered(&alice)?;
            if parked {
                fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
                assert_eq!(watch.pulled(), 1);
                step(&clock, &mut consumers, PARK_RETRY_MIN).await;
                seen.extend(delivered(&alice)?);
            }
            expected.extend(["j1".to_owned(), "j2".to_owned()]);
            assert_eq!(seen, expected);
            assert!(delivered(&bob)?.is_empty());
            assert_eq!(watch.pulled(), 3);
            assert!(watch.dropped());
            fixture
                .sample("lonewolf_router_service_sources_dropped_total{reason=\"mismatch\"} 1")?;
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            assert!(fixture.reports().is_empty());
            assert_eq!(fixture.metrics().failures(), 0);
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn only_one_source_is_held_per_parked_recipient() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        let first = declared(&fan_out, sequence(ALICE, 5, "a", 3).await?).await;
        let second = declared(&fan_out, sequence(ALICE, 5, "b", 70).await?).await;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(first.pulled(), 1);
        assert!(first.dropped());
        assert_eq!(second.pulled(), 66);
        assert!(second.dropped());
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn parked_recipient_does_not_delay_others() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let carol = fixture.register("carol@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 1, "fill", 48).await?);
        let long = declared(&fan_out, sequence(ALICE, 1, "long", 100).await?).await;
        let mixed = items(vec![
            (message(ALICE, "a-mixed").await?, 1),
            (message("bob@localhost/desk", "b-mixed").await?, 2),
            (message("carol@localhost/desk", "c-mixed").await?, 3),
        ])
        .await;
        submit(&fan_out, mixed);
        submit(
            &fan_out,
            messages("bob@localhost/desk", &["b-later"]).await?,
        );
        submit(
            &fan_out,
            messages("carol@localhost/desk", &["c-later"]).await?,
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(delivered(&bob)?, ["b-mixed", "b-later"]);
        assert_eq!(delivered(&carol)?, ["c-mixed", "c-later"]);
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        assert_eq!(long.pulled(), 1);
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn every_stanza_passes_the_policy_check_exactly_once() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let counter = Arc::new(AtomicUsize::new(0));
        let mut fixture = Fixture::assemble(Setup::new(1).counting(&counter))?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        for id in ["h", "b1", "b2"] {
            submit(&fan_out, messages(ALICE, &[id]).await?);
        }
        let watch = declared(&fan_out, sequence(ALICE, 0, "s", 150).await?).await;
        let mut consumers = fixture.consumers();
        let metrics = fixture.metrics();
        pump(&mut consumers, || {
            parked_stanzas(&metrics) == 4 && watch.pulled() == 1
        })
        .await;
        assert_eq!(counter.load(Ordering::SeqCst), 49);
        let total = 48 + 3 + 150;
        let mut seen = delivered(&alice)?;
        pump(&mut consumers, || {
            clock.advance(PARK_RETRY_MIN);
            seen.extend(delivered(&alice).unwrap_or_default());
            seen.len() == total
        })
        .await;
        pump(&mut consumers, || parked_recipients(&metrics) == 0).await;
        assert_eq!(seen.len(), total);
        assert_eq!(watch.pulled(), 150);
        assert_eq!(counter.load(Ordering::SeqCst), total);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn parking_takes_no_order_ticket() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::blocking(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        fixture
            .block("alice@localhost", "nobody@elsewhere.test")
            .await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        submit(&fan_out, messages(ALICE, &["head"]).await?);
        submit(&fan_out, messages(ALICE, &["next"]).await?);
        let mut consumers = fixture.consumers();
        let metrics = fixture.metrics();
        pump(&mut consumers, || parked_stanzas(&metrics) == 2).await;
        let (_, mut global) = fixture
            .handle
            .order()
            .fix_all(async { Ok::<(), ()>(()) })
            .await
            .map_err(|()| "global ticket")?;
        assert!(poll!(std::pin::pin!(global.turn())).is_ready());
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        clock.advance(PARK_RETRY_MIN);
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            !seen.is_empty()
        })
        .await;
        settle(&mut consumers).await;
        seen.extend(delivered(&alice)?);
        assert_eq!(seen, ["head"]);
        assert_eq!(parked_recipients(&metrics), 1);
        drop(global);
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            seen.len() == 2
        })
        .await;
        assert_eq!(seen, ["head", "next"]);
        assert_eq!(parked_recipients(&metrics), 0);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn block_during_parking_filters_stanzas_not_yet_admitted() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::blocking(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        fixture
            .block("alice@localhost", "nobody@elsewhere.test")
            .await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        for (nick, id) in [("x", "h"), ("x", "b1"), ("x", "b2"), ("y", "c1")] {
            let stanza = message_in(DOMAIN, nick, ALICE, id).await?;
            submit(&fan_out, items(vec![(stanza, 0)]).await);
        }
        let mut consumers = fixture.consumers();
        let metrics = fixture.metrics();
        pump(&mut consumers, || parked_stanzas(&metrics) == 4).await;
        fixture
            .block_more("alice@localhost", &format!("room@{DOMAIN}/x"))
            .await?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        clock.advance(PARK_RETRY_MIN);
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&alice).unwrap_or_default());
            parked_recipients(&metrics) == 0
        })
        .await;
        assert_eq!(seen, ["h", "c1"]);
        fixture.sample("lonewolf_router_service_stanzas_failed_total 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn new_recipient_number_discards_the_old_backlog_without_a_report() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 1, "fill", 48).await?);
        let old = declared(&fan_out, sequence(ALICE, 1, "old", 5).await?).await;
        submit(
            &fan_out,
            items(vec![(message(ALICE, "buffered").await?, 1)]).await,
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert!(!old.dropped());
        submit(
            &fan_out,
            items(vec![(message(ALICE, "new").await?, 2)]).await,
        );
        settle(&mut consumers).await;
        assert!(old.dropped());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 1")?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&alice)?, ["new"]);
        for _ in 0..4 {
            step(&clock, &mut consumers, PARK_TIMEOUT).await;
        }
        assert!(delivered(&alice)?.is_empty());
        assert!(fixture.reports().is_empty());
        for cause in [
            Undeliverable::Overflow,
            Undeliverable::Gone,
            Undeliverable::Unroutable,
        ] {
            assert_eq!(fixture.metrics().undeliverables(cause), 0);
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn same_jid_in_two_rooms_is_parked_and_reported_per_room() -> TestResult {
    run(async {
        for given_up in [false, true] {
            let clock = FrozenClock::start();
            let mut fixture =
                Fixture::assemble(Setup::new(1).rooms(&["room1.localhost", "room2.localhost"]))?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            let one = fixture.fan_out_for("room1.localhost")?;
            let two = fixture.fan_out_for("room2.localhost")?;
            let fill: Vec<String> = ids("fill", 48);
            let fill_refs: Vec<&str> = fill.iter().map(String::as_str).collect();
            submit(
                &one,
                room_items("room1.localhost", ALICE, 7, &fill_refs).await?,
            );
            if given_up {
                let many: Vec<String> = ids("r1-", 66);
                let many_refs: Vec<&str> = many.iter().map(String::as_str).collect();
                submit(
                    &one,
                    room_items("room1.localhost", ALICE, 7, &many_refs).await?,
                );
                submit(
                    &two,
                    room_items("room2.localhost", ALICE, 7, &["r2a"]).await?,
                );
                submit(
                    &two,
                    room_items("room2.localhost", ALICE, 7, &["r2b"]).await?,
                );
            } else {
                submit(
                    &one,
                    room_items("room1.localhost", ALICE, 7, &["r1a"]).await?,
                );
                submit(
                    &one,
                    room_items("room1.localhost", ALICE, 7, &["r1b"]).await?,
                );
                submit(
                    &two,
                    room_items("room2.localhost", ALICE, 7, &["r2a"]).await?,
                );
                submit(
                    &two,
                    room_items("room2.localhost", ALICE, 7, &["r2b"]).await?,
                );
            }
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            if given_up {
                assert_eq!(fixture.reports(), [overflow_report(ALICE, 7)]);
                assert_eq!(fixture.froms(), ["room@room1.localhost/nick"]);
                fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
                assert_eq!(delivered(&alice)?, fill);
                step(&clock, &mut consumers, PARK_RETRY_MIN).await;
                assert_eq!(delivered(&alice)?, ["r2a", "r2b"]);
            } else {
                fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 2")?;
                submit(
                    &two,
                    room_items("room2.localhost", ALICE, 8, &["r2c"]).await?,
                );
                settle(&mut consumers).await;
                fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 2")?;
                assert_eq!(delivered(&alice)?, fill);
                step(&clock, &mut consumers, PARK_RETRY_MIN).await;
                assert_eq!(delivered(&alice)?, ["r1a", "r1b", "r2c"]);
                assert!(fixture.reports().is_empty());
            }
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            assert!(fixture.reports().is_empty());
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn parked_recipient_overflow_reports_once_and_spares_others() -> TestResult {
    run(async {
        for trigger in ["buffer", "timeout", "ceiling"] {
            let clock = FrozenClock::start();
            let mut fixture = Fixture::new(1)?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            let bob = fixture.register("bob@localhost", "desk").await?;
            let fan_out = fixture.fan_out()?;
            submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
            let held = match trigger {
                "buffer" => {
                    for index in 0..PARKED_STANZAS + 2 {
                        let id = format!("x{index}");
                        submit(&fan_out, items(vec![(message(ALICE, &id).await?, 5)]).await);
                    }
                    None
                }
                "timeout" => Some(declared(&fan_out, sequence(ALICE, 5, "x", 3).await?).await),
                _ => Some(declared(&fan_out, sequence(ALICE, 5, "x", 100).await?).await),
            };
            submit(&fan_out, messages("bob@localhost/desk", &["other"]).await?);
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            assert_eq!(delivered(&bob)?, ["other"]);
            match trigger {
                "buffer" => {}
                "timeout" => {
                    assert!(fixture.reports().is_empty());
                    let almost = PARK_TIMEOUT.saturating_sub(Duration::from_secs(1));
                    step(&clock, &mut consumers, almost).await;
                    assert!(fixture.reports().is_empty());
                    step(&clock, &mut consumers, Duration::from_secs(1)).await;
                }
                _ => {
                    for _ in 0..6 {
                        assert!(fixture.reports().is_empty());
                        assert!(take_one(&alice).await?.is_some());
                        step(&clock, &mut consumers, Duration::from_secs(10)).await;
                    }
                }
            }
            assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
            if let Some(held) = held {
                assert!(held.dropped());
            }
            for label in ["buffer", "timeout", "ceiling", "quota", "cap"] {
                let count = u32::from(label == trigger);
                fixture.sample(&format!(
                    "lonewolf_router_service_parked_overflows_total{{trigger=\"{label}\"}} {count}"
                ))?;
            }
            fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
            let _ = delivered(&alice)?;
            submit(
                &fan_out,
                items(vec![(message(ALICE, "late").await?, 5)]).await,
            );
            submit(&fan_out, messages("bob@localhost/desk", &["after"]).await?);
            settle(&mut consumers).await;
            step(&clock, &mut consumers, PARK_RETRY_MAX).await;
            assert_eq!(delivered(&bob)?, ["after"]);
            assert!(delivered(&alice)?.is_empty());
            assert!(fixture.reports().is_empty());
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn progress_postpones_the_timeout_but_not_the_ceiling() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        let held = declared(&fan_out, sequence(ALICE, 0, "x", 400).await?).await;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for elapsed in [10, 20, 30, 40, 50] {
            assert!(take_one(&alice).await?.is_some());
            step(&clock, &mut consumers, Duration::from_secs(10)).await;
            assert!(fixture.reports().is_empty(), "given up at {elapsed} s");
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        }
        assert!(!held.dropped());
        assert!(take_one(&alice).await?.is_some());
        step(&clock, &mut consumers, Duration::from_secs(10)).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 0)]);
        assert!(held.dropped());
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"ceiling\"} 1")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn run_of_items(metrics: &Arc<ServiceMetrics>, source: Items) -> TestResult<Run<A>> {
    if let Some(slot) = metrics.unmetered_lane(0) {
        slot.fetch_add(1, Ordering::Relaxed);
    }
    Ok(Run::new(
        Queued {
            source: Box::new(source),
            domain: Arc::from(DOMAIN),
            admission: Admission::Unmetered {
                _slot: UnmeteredSlot {
                    metrics: Arc::clone(metrics),
                    lane: 0,
                },
            },
        },
        metrics,
    )
    .ok_or("declaration panicked")?)
}

#[test]
fn retry_backoff_doubles_to_250_ms_and_resets_on_progress() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let metrics = fixture.metrics();
        let work = crate::delivery::WorkGroup::new().handle();
        let allocator = GlobalChunkAllocator;
        let stage = Stage {
            router: &fixture.handle,
            storage: &fixture.storage,
            allocator: &allocator,
            work: &work,
        };
        let ctx = Ctx {
            stage: &stage,
            metrics: &metrics,
            lane: 0,
        };
        let mut parking = Parking::new(Arc::clone(&metrics), 0, Limits::PRODUCTION);
        drive(
            &ctx,
            &mut parking,
            run_of_items(&metrics, sequence(ALICE, 0, "fill", 48).await?)?,
        )
        .await;
        for id in ["h", "b1", "b2"] {
            let source = messages(ALICE, &[id]).await?;
            drive(&ctx, &mut parking, run_of_items(&metrics, source)?).await;
        }
        assert_eq!(parking.next_due(), Some(clock.now() + PARK_RETRY_MIN));
        let mut gap = PARK_RETRY_MIN;
        for next in [10, 20, 40, 80, 160, 250, 250] {
            clock.advance(gap);
            retry(&ctx, &mut parking).await;
            gap = Duration::from_millis(next);
            assert_eq!(parking.next_due(), Some(clock.now() + gap));
        }
        clock.advance(gap - Duration::from_millis(1));
        let _ = delivered(&alice)?;
        retry(&ctx, &mut parking).await;
        assert!(delivered(&alice)?.is_empty());
        clock.advance(Duration::from_millis(1));
        retry(&ctx, &mut parking).await;
        assert_eq!(delivered(&alice)?, ["h", "b1", "b2"]);
        assert_eq!(parking.next_due(), None);

        drive(
            &ctx,
            &mut parking,
            run_of_items(&metrics, sequence(ALICE, 0, "fill", 48).await?)?,
        )
        .await;
        for id in ["h2", "b3", "b4"] {
            let source = messages(ALICE, &[id]).await?;
            drive(&ctx, &mut parking, run_of_items(&metrics, source)?).await;
        }
        clock.advance(PARK_RETRY_MIN);
        retry(&ctx, &mut parking).await;
        assert_eq!(parking.next_due(), Some(clock.now() + 2 * PARK_RETRY_MIN));
        clock.advance(2 * PARK_RETRY_MIN - Duration::from_millis(1));
        assert!(take_one(&alice).await?.is_some());
        retry(&ctx, &mut parking).await;
        clock.advance(Duration::from_millis(1));
        retry(&ctx, &mut parking).await;
        assert_eq!(parking.next_due(), Some(clock.now() + PARK_RETRY_MIN));
        assert!(fixture.reports().is_empty());
        drop(parking);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

const ROOMS: [&str; 5] = [
    "r1.localhost",
    "r2.localhost",
    "r3.localhost",
    "r4.localhost",
    "r5.localhost",
];

async fn full_recipient(
    fixture: &Fixture,
    fan_out: &Arc<dyn FanOut<A>>,
    user: &str,
) -> TestResult<Registration<A>> {
    let session = fixture
        .register(&format!("{user}@localhost"), "desk")
        .await?;
    let to = format!("{user}@localhost/desk");
    let fill = ids("fill", 48);
    let refs: Vec<&str> = fill.iter().map(String::as_str).collect();
    submit(fan_out, room_items(ROOMS[0], &to, 0, &refs).await?);
    Ok(session)
}

async fn park_from(fixture: &Fixture, room: &str, user: &str, recipient: u64) -> TestResult {
    let to = format!("{user}@localhost/desk");
    let source = room_items(room, &to, recipient, &["parked"]).await?;
    submit_in(&fixture.fan_out_for(room)?, source);
    Ok(())
}

fn submit_in(fan_out: &Arc<dyn FanOut<A>>, source: impl StanzaSource<A> + 'static) {
    submit(fan_out, source);
}

#[test]
fn lane_cap_evicts_over_quota_owners_first() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let limits = Limits {
            entries: 8,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "b1", "b2", "b3", "b4", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for (index, room) in ROOMS[..4].iter().enumerate() {
            park_from(&fixture, room, "alice", index as u64 + 1).await?;
        }
        for user in ["b1", "b2", "b3", "b4"] {
            park_from(&fixture, ROOMS[0], user, 9).await?;
        }
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 8")?;
        assert!(fixture.reports().is_empty());
        park_from(&fixture, ROOMS[0], "carol", 9).await?;
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 1)]);
        assert_eq!(fixture.froms(), ["room@r1.localhost/nick"]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 8")?;
        park_from(&fixture, ROOMS[4], "alice", 5).await?;
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
        assert_eq!(fixture.froms(), ["room@r5.localhost/nick"]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 2")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 2")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 8")?;
        for session in &sessions {
            let _ = session.take_queued();
        }
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_full_lane_of_owners_within_quota_refuses_a_newcomer() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let limits = Limits {
            entries: 4,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "bob", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for user in ["alice", "bob"] {
            for room in &ROOMS[..2] {
                park_from(&fixture, room, user, 1).await?;
            }
        }
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        assert!(fixture.reports().is_empty());
        park_from(&fixture, ROOMS[0], "carol", 1).await?;
        settle(&mut consumers).await;
        assert_eq!(
            fixture.reports(),
            [overflow_report("carol@localhost/desk", 1)]
        );
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn recipients_of_one_remote_domain_count_as_one_owner() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let directory = tempfile::tempdir()?;
        let hosts = federating_hosts(directory.path())?;
        let remote = RemoteFixture::with_hosts_and_pair(
            AdmissionState::Link,
            NonZeroUsize::MIN,
            hosts.clone(),
            ("room.example.com".into(), "remote.test".into()),
        )?;
        let mut setup = Setup::new(1).limits(Limits {
            entries: 4,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        });
        setup.hosts = Some(hosts);
        setup.remote = Some(remote.remote());
        setup.services = vec![("room.example.com".into(), None)];
        let mut fixture = Fixture::assemble(setup)?;
        let fan_out = fixture.fan_out_for("room.example.com")?;
        let mut sessions = Vec::new();
        for user in ["dave", "carol"] {
            sessions.push(
                fixture
                    .register(&format!("{user}@example.com"), "desk")
                    .await?,
            );
            let to = format!("{user}@example.com/desk");
            let mut stanzas = Vec::new();
            for index in 0..48 {
                let id = format!("fill{index}");
                stanzas.push((message_in("room.example.com", "nick", &to, &id).await?, 0));
            }
            submit(&fan_out, items(stanzas).await);
        }
        for user in ["u0", "u1", "u2", "u3"] {
            let to = format!("{user}@remote.test/d");
            let source = room_items("room.example.com", &to, 1, &["parked"]).await?;
            submit(&fan_out, source);
        }
        let source =
            room_items("room.example.com", "dave@example.com/desk", 1, &["parked"]).await?;
        submit(&fan_out, source);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        assert!(fixture.reports().is_empty());
        let source =
            room_items("room.example.com", "carol@example.com/desk", 1, &["parked"]).await?;
        submit(&fan_out, source);
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report("u1@remote.test/d", 1)]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        drop(remote);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn tombstone_limit_forgets_the_oldest_not_the_newest() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let limits = Limits {
            entries: 16,
            per_owner: 16,
            tombstones: 4,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).limits(limits))?;
        let fan_out = fixture.fan_out()?;
        let mut sessions = Vec::new();
        for index in 0..5_u64 {
            let user = format!("u{index}");
            sessions.push(
                fixture
                    .register(&format!("{user}@localhost"), "desk")
                    .await?,
            );
            let to = format!("{user}@localhost/desk");
            submit(&fan_out, sequence(&to, index, "fill", 48).await?);
            submit(
                &fan_out,
                items(vec![(message(&to, "parked").await?, index)]).await,
            );
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 5")?;
        step(&clock, &mut consumers, PARK_TIMEOUT).await;
        assert_eq!(fixture.reports().len(), 5);
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        for session in &sessions {
            let _ = session.take_queued();
        }
        for index in [0_u64, 4] {
            let to = format!("u{index}@localhost/desk");
            submit(
                &fan_out,
                items(vec![(message(&to, "late").await?, index)]).await,
            );
        }
        settle(&mut consumers).await;
        assert_eq!(delivered(&sessions[0])?, ["late"]);
        assert_eq!(delivered(&sessions[4])?, Vec::<String>::new());
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_parked_recipient_that_disconnects_is_reported_gone_once() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        submit(&fan_out, sequence(ALICE, 8, "x", 3).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        drop(alice);
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(
            fixture.reports(),
            [Report {
                to: ALICE.into(),
                recipient: 8,
                cause: Undeliverable::Gone
            }]
        );
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        step(&clock, &mut consumers, PARK_TIMEOUT).await;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_panicking_held_source_is_dropped_and_its_recipient_keeps_draining() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        let (source, watch) = Scripted::new(sequence(ALICE, 0, "x", 100).await?, true);
        submit(&fan_out, source.panicking_at(70));
        submit(&fan_out, messages(ALICE, &["behind"]).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&alice)?, ids("x", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        let mut rest: Vec<String> = (48..69).map(|index| format!("x{index}")).collect();
        rest.push("behind".into());
        assert_eq!(delivered(&alice)?, rest);
        assert!(watch.dropped());
        assert_eq!(fixture.metrics().drops(DropReason::Panic), 1);
        assert!(fixture.reports().is_empty());
        submit(&fan_out, messages("bob@localhost/desk", &["alive"]).await?);
        settle(&mut consumers).await;
        assert_eq!(delivered(&bob)?, ["alive"]);
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn shutdown_clears_the_parked_recipients_and_releases_their_sources() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let _alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        let held = declared(&fan_out, sequence(ALICE, 0, "x", 10).await?).await;
        submit(&fan_out, messages(ALICE, &["buffered"]).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 2")?;
        let metrics = fixture.metrics();
        let parked_bytes = || {
            metrics
                .parked_bytes_lane(0)
                .map_or(0, |slot| slot.load(Ordering::Relaxed))
        };
        assert!(parked_bytes() > 0);
        fixture.lanes.stop(Instant::now() + Duration::from_secs(5));
        for consumer in &mut consumers {
            assert!(poll!(consumer.as_mut()).is_ready());
        }
        assert!(held.dropped());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        assert_eq!(parked_bytes(), 0);
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_and_error_messages_park_and_drain_like_other_stanzas() -> TestResult {
    run(async {
        for error_first in [false, true] {
            let clock = FrozenClock::start();
            let mut fixture = Fixture::new(1)?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            let fan_out = fixture.fan_out()?;
            submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
            let presence = (presence(ALICE, "presence").await?, 0);
            let error = (error_message(ALICE).await?, 0);
            let (head, buffered, expected) = if error_first {
                (error, presence, ["error", "presence"])
            } else {
                (presence, error, ["presence", "error"])
            };
            submit(&fan_out, items(vec![head]).await);
            submit(&fan_out, items(vec![buffered]).await);
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 2")?;
            assert_eq!(delivered(&alice)?, ids("fill", 48));
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            assert_eq!(delivered(&alice)?, expected);
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            assert!(fixture.reports().is_empty());
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

async fn sized_message(room: &str, to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='groupchat' id='{id}' from='room@{room}/nick' to='{to}'><body>{}</body></message>",
        "x".repeat(600)
    ))
    .await
}

async fn sized(room: &str, to: &str, recipient: u64, ids: &[&str]) -> TestResult<Items> {
    let mut stanzas = Vec::with_capacity(ids.len());
    for id in ids {
        stanzas.push((sized_message(room, to, id).await?, recipient));
    }
    Ok(items(stanzas).await)
}

async fn unit(room: &str) -> TestResult<usize> {
    let stanza = sized_message(room, ALICE, "h00").await?;
    Ok(measure(&stanza))
}

fn bytes_sample(bytes: usize) -> String {
    format!("lonewolf_router_service_lane_parked_bytes{{lane=\"0\"}} {bytes}")
}

#[test]
fn parked_bytes_count_the_head_buffered_and_carried_stanzas() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 0, "fill", 48).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 0, &["h00"]).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 0, &["b00"]).await?);
        let source = sized(DOMAIN, ALICE, 0, &["c00", "c01", "c02"]).await?;
        let watch = declared(&fan_out, source).await;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 1);
        fixture.sample(&bytes_sample(3 * unit))?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 3")?;
        let parked_bytes = || {
            fixture
                .metrics()
                .parked_bytes_lane(0)
                .map_or(0, |slot| slot.load(Ordering::Relaxed))
        };
        assert!(parked_bytes() > 0);
        fixture.sample("lonewolf_router_service_lane_parked_bytes_limit 67108864")?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&alice)?, ["h00", "b00", "c00", "c01", "c02"]);
        fixture.sample(&bytes_sample(0))?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn entry_over_parked_bytes_gives_up_once() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let limits = Limits {
            entry_bytes: unit * 5 / 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).limits(limits))?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        for id in ["h00", "b01", "b02", "b03"] {
            submit(&fan_out, sized(DOMAIN, ALICE, 5, &[id]).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample(&bytes_sample(0))?;
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn lane_byte_cap_refuses_a_newcomer_and_evicts_an_over_quota_owner() -> TestResult {
    run(async {
        let unit = unit(ROOMS[0]).await?;
        for evict in [false, true] {
            let clock = FrozenClock::start();
            let limits = if evict {
                Limits {
                    lane_bytes: unit * 7 / 2,
                    owner_bytes: unit * 3 / 2,
                    ..Limits::PRODUCTION
                }
            } else {
                Limits {
                    lane_bytes: unit * 5 / 2,
                    ..Limits::PRODUCTION
                }
            };
            let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
            let fan_out = fixture.fan_out_for(ROOMS[0])?;
            let mut sessions = Vec::new();
            for user in ["alice", "bobby", "carol"] {
                sessions.push(full_recipient(&fixture, &fan_out, user).await?);
            }
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            let parked: &[(&str, usize)] = if evict {
                &[("alice", 0), ("alice", 1), ("bobby", 0)]
            } else {
                &[("alice", 0), ("bobby", 0)]
            };
            for (user, room) in parked {
                let to = format!("{user}@localhost/desk");
                let source = sized(ROOMS[*room], &to, 1, &["p00"]).await?;
                submit(&fixture.fan_out_for(ROOMS[*room])?, source);
            }
            settle(&mut consumers).await;
            let held = if evict { 3 } else { 2 };
            fixture.sample(&bytes_sample(held * unit))?;
            assert!(fixture.reports().is_empty());
            let source = sized(ROOMS[0], "carol@localhost/desk", 1, &["p00"]).await?;
            submit(&fan_out, source);
            settle(&mut consumers).await;
            if evict {
                assert_eq!(
                    fixture.reports(),
                    [overflow_report("alice@localhost/desk", 1)]
                );
                assert_eq!(fixture.froms(), ["room@r1.localhost/nick"]);
                fixture.sample(
                    "lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 1",
                )?;
                fixture.sample(&bytes_sample(3 * unit))?;
            } else {
                assert_eq!(
                    fixture.reports(),
                    [overflow_report("carol@localhost/desk", 1)]
                );
                fixture
                    .sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1")?;
                fixture.sample(&bytes_sample(2 * unit))?;
            }
            for session in &sessions {
                let _ = session.take_queued();
            }
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            fixture.sample(&bytes_sample(0))?;
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn a_different_number_clears_the_tombstone() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(
            &fan_out,
            items(vec![(message(ALICE, "parked").await?, 5)]).await,
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        step(&clock, &mut consumers, PARK_TIMEOUT).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
        let _ = delivered(&alice)?;
        for (id, recipient) in [("same", 5), ("new", 6), ("old", 5)] {
            submit(
                &fan_out,
                items(vec![(message(ALICE, id).await?, recipient)]).await,
            );
        }
        settle(&mut consumers).await;
        assert_eq!(delivered(&alice)?, ["new", "old"]);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn expired_tombstones_are_pruned_and_the_idle_path_returns() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let fixture = Fixture::new(1)?;
        let _alice = fixture.register("alice@localhost", "desk").await?;
        let metrics = fixture.metrics();
        let work = crate::delivery::WorkGroup::new().handle();
        let allocator = GlobalChunkAllocator;
        let stage = Stage {
            router: &fixture.handle,
            storage: &fixture.storage,
            allocator: &allocator,
            work: &work,
        };
        let ctx = Ctx {
            stage: &stage,
            metrics: &metrics,
            lane: 0,
        };
        let mut parking = Parking::new(Arc::clone(&metrics), 0, Limits::PRODUCTION);
        assert!(parking.is_idle());
        let fill = sequence(ALICE, 0, "fill", 48).await?;
        drive(&ctx, &mut parking, run_of_items(&metrics, fill)?).await;
        let parked = messages(ALICE, &["h"]).await?;
        drive(&ctx, &mut parking, run_of_items(&metrics, parked)?).await;
        assert!(!parking.is_idle());
        clock.advance(PARK_TIMEOUT);
        retry(&ctx, &mut parking).await;
        assert_eq!(fixture.reports().len(), 1);
        assert!(!parking.is_idle());
        clock.advance(PARK_TIMEOUT);
        retry(&ctx, &mut parking).await;
        assert!(parking.is_idle());
        drop(parking);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_declared_source_to_a_gone_recipient_reports_once_and_stops() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let _other = fixture.register("alice@localhost", "other").await?;
        let fan_out = fixture.fan_out()?;
        let to = "alice@localhost/desk";
        let watch = declared(&fan_out, sequence(to, 3, "g", 5).await?).await;
        submit(&fan_out, items(vec![(message(to, "same").await?, 3)]).await);
        submit(
            &fan_out,
            items(vec![(message(to, "newer").await?, 4)]).await,
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 1);
        assert!(watch.dropped());
        let gone = |recipient| Report {
            to: to.into(),
            recipient,
            cause: Undeliverable::Gone,
        };
        assert_eq!(fixture.reports(), [gone(3), gone(4)]);
        fixture.sample("lonewolf_router_service_sources_dropped_total{reason=\"lost\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 2")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

struct PanickingDeclaration(Items);

impl StanzaSource<A> for PanickingDeclaration {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.0.next()
    }

    fn single_recipient(&self) -> bool {
        panic!("declaration failure")
    }
}

#[test]
fn a_source_whose_declaration_panics_is_dropped() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(
            &fan_out,
            PanickingDeclaration(messages(ALICE, &["never"]).await?),
        );
        submit(&fan_out, messages(ALICE, &["after"]).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(delivered(&alice)?, ["after"]);
        assert_eq!(fixture.metrics().drops(DropReason::Panic), 1);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn eviction_prefers_the_entry_that_made_no_progress() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let limits = Limits {
            entries: 6,
            per_owner: 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "b1", "b2", "b3", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for (index, room) in ROOMS[..3].iter().enumerate() {
            let source = room_items(room, ALICE, index as u64 + 1, &["parked", "second"]).await?;
            submit(&fixture.fan_out_for(room)?, source);
        }
        for user in ["b1", "b2", "b3"] {
            park_from(&fixture, ROOMS[0], user, 9).await?;
        }
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 6")?;
        assert!(take_one(&sessions[0]).await?.is_some());
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert!(fixture.reports().is_empty());
        park_from(&fixture, ROOMS[0], "carol", 9).await?;
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 2)]);
        assert_eq!(fixture.froms(), ["room@r2.localhost/nick"]);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

async fn big_message(room: &str, to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='groupchat' id='{id}' from='room@{room}/nick' to='{to}'><body>{}</body></message>",
        "x".repeat(3800)
    ))
    .await
}

async fn park_sized(fixture: &Fixture, room: usize, user: &str) -> TestResult {
    let to = format!("{user}@localhost/desk");
    let source = sized(ROOMS[room], &to, 1, &["p00"]).await?;
    submit(&fixture.fan_out_for(ROOMS[room])?, source);
    Ok(())
}

#[test]
fn a_stalled_owner_loses_entries_before_another_owner_is_given_up() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(ROOMS[0]).await?;
        let limits = Limits {
            lane_bytes: unit * 9 / 2,
            owner_bytes: unit * 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let alice = full_recipient(&fixture, &fan_out, "alice").await?;
        let bobby = full_recipient(&fixture, &fan_out, "bobby").await?;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        park_sized(&fixture, 0, "alice").await?;
        for room in 0..3 {
            park_sized(&fixture, room, "bobby").await?;
        }
        settle(&mut consumers).await;
        fixture.sample(&bytes_sample(4 * unit))?;
        assert!(fixture.reports().is_empty());
        let more = sized(ROOMS[0], "alice@localhost/desk", 1, &["q00"]).await?;
        submit(&fan_out, more);
        settle(&mut consumers).await;
        assert_eq!(
            fixture.reports(),
            [overflow_report("bobby@localhost/desk", 1)]
        );
        assert_eq!(fixture.froms(), ["room@r1.localhost/nick"]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 1")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        fixture.sample(&bytes_sample(4 * unit))?;
        let _ = (alice.take_queued(), bobby.take_queued());
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&alice)?, ["p00", "q00"]);
        assert_eq!(delivered(&bobby)?, ["p00", "p00"]);
        fixture.sample(&bytes_sample(0))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_entry_given_up_at_the_lane_byte_cap_reports_once() -> TestResult {
    run(async {
        for held in [false, true] {
            let clock = FrozenClock::start();
            let unit = unit(ROOMS[0]).await?;
            let limits = Limits {
                lane_bytes: unit * 7 / 2,
                owner_bytes: unit * 2,
                ..Limits::PRODUCTION
            };
            let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
            let fan_out = fixture.fan_out_for(ROOMS[0])?;
            let mut sessions = Vec::new();
            for user in ["alice", "bobby", "carol"] {
                sessions.push(full_recipient(&fixture, &fan_out, user).await?);
            }
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            for user in ["alice", "bobby", "carol"] {
                park_sized(&fixture, 0, user).await?;
            }
            settle(&mut consumers).await;
            fixture.sample(&bytes_sample(3 * unit))?;
            let to = "alice@localhost/desk";
            let source = sized(ROOMS[0], to, 1, &["q00", "q01"]).await?;
            if held {
                let watch = declared(&fan_out, source).await;
                settle(&mut consumers).await;
                assert!(watch.dropped());
            } else {
                submit(&fan_out, source);
                settle(&mut consumers).await;
            }
            assert_eq!(fixture.reports(), [overflow_report(to, 1)]);
            fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1")?;
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 2")?;
            fixture.sample(&bytes_sample(2 * unit))?;
            submit(&fan_out, sized(ROOMS[0], to, 1, &["late"]).await?);
            settle(&mut consumers).await;
            assert!(fixture.reports().is_empty());
            for session in &sessions {
                let _ = session.take_queued();
            }
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            assert!(delivered(&sessions[0])?.is_empty());
            assert_eq!(delivered(&sessions[1])?, ["p00"]);
            fixture.sample(&bytes_sample(0))?;
            fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            assert!(fixture.reports().is_empty());
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn a_newcomer_is_refused_without_evicting_when_evicting_cannot_make_room() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let unit = unit(ROOMS[0]).await?;
        let big = measure(&big_message(ROOMS[0], ALICE, "b00").await?);
        assert!(big > unit && big <= unit * 5 / 2);
        let limits = Limits {
            lane_bytes: 4 * unit + (big - unit) / 2,
            owner_bytes: unit * 5 / 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "bobby", "dave"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        park_sized(&fixture, 0, "alice").await?;
        for room in 0..3 {
            park_sized(&fixture, room, "bobby").await?;
        }
        settle(&mut consumers).await;
        fixture.sample(&bytes_sample(4 * unit))?;
        let stanza = big_message(ROOMS[0], "dave@localhost/desk", "d00").await?;
        submit(&fan_out, items(vec![(stanza, 1)]).await);
        settle(&mut consumers).await;
        assert_eq!(
            fixture.reports(),
            [overflow_report("dave@localhost/desk", 1)]
        );
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        fixture.sample(&bytes_sample(4 * unit))?;
        drop(sessions);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_shared_arena_stanza_is_charged_for_the_arena() -> TestResult {
    use lonewolf_xmpp::stanza::{Element, MessageType, Stanza, StanzaNamespace, StanzaType};
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut stanzas = Vec::new();
    for index in 0..40 {
        let note = Element::builder_in("note", "urn:lonewolf:test:notes", &mut arena)?
            .attribute("text", "", &"x".repeat(200 + index))?
            .build()?;
        stanzas.push(
            Stanza::builder_in(
                StanzaType::Message(MessageType::Normal),
                StanzaNamespace::Client,
                &mut arena,
            )
            .child(note)?
            .build()?,
        );
    }
    let routed = RoutedStanza::from_parts_shared(stanzas, arena);
    let first = routed.first().ok_or("stanza")?;
    let written =
        crate::retention_fixtures::serialized_len(first, StanzaNamespace::Client, usize::MAX)
            .ok_or("unmeasurable")?;
    assert!(first.reserved_bytes() > 4 * written);
    assert_eq!(measure(first), first.reserved_bytes());
    Ok(())
}

#[test]
fn a_busy_stanza_pulled_from_a_held_source_is_checked_against_the_limits() -> TestResult {
    run(async {
        for lane in [false, true] {
            let clock = FrozenClock::start();
            let unit = unit(ROOMS[0]).await?;
            let limits = if lane {
                Limits {
                    lane_bytes: unit * 7 / 2,
                    owner_bytes: unit * 3,
                    ..Limits::PRODUCTION
                }
            } else {
                Limits {
                    entry_bytes: unit * 3,
                    ..Limits::PRODUCTION
                }
            };
            let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
            let fan_out = fixture.fan_out_for(ROOMS[0])?;
            let alice = full_recipient(&fixture, &fan_out, "alice").await?;
            let carol = full_recipient(&fixture, &fan_out, "carol").await?;
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            let to = "alice@localhost/desk";
            if lane {
                park_sized(&fixture, 0, "carol").await?;
            }
            let stanzas = vec![
                (sized_message(ROOMS[0], to, "c00").await?, 1),
                (big_message(ROOMS[0], to, "c01").await?, 1),
            ];
            let watch = declared(&fan_out, items(stanzas).await).await;
            submit(&fan_out, sized(ROOMS[0], to, 1, &["b01"]).await?);
            if !lane {
                submit(&fan_out, sized(ROOMS[0], to, 1, &["b02"]).await?);
            }
            settle(&mut consumers).await;
            assert_eq!(watch.pulled(), 1);
            assert!(fixture.reports().is_empty());
            assert!(take_one(&alice).await?.is_some());
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            assert_eq!(fixture.reports(), [overflow_report(to, 1)]);
            let trigger = if lane { "cap" } else { "buffer" };
            fixture.sample(&format!(
                "lonewolf_router_service_parked_overflows_total{{trigger=\"{trigger}\"}} 1"
            ))?;
            assert!(watch.dropped());
            let _ = carol.take_queued();
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn a_given_up_entry_releases_its_bytes_from_its_owner() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let fixture = Fixture::new(1)?;
        let limit = NonZeroUsize::new(2).ok_or("limit")?;
        let alice = account("alice@localhost")?;
        let desk = fixture.handle.register(&alice, Some("desk"), limit).await?;
        let phone = fixture
            .handle
            .register(&alice, Some("phone"), limit)
            .await?;
        let metrics = fixture.metrics();
        let work = crate::delivery::WorkGroup::new().handle();
        let allocator = GlobalChunkAllocator;
        let stage = Stage {
            router: &fixture.handle,
            storage: &fixture.storage,
            allocator: &allocator,
            work: &work,
        };
        let ctx = Ctx {
            stage: &stage,
            metrics: &metrics,
            lane: 0,
        };
        let limits = Limits {
            entry_bytes: unit,
            ..Limits::PRODUCTION
        };
        let mut parking = Parking::new(Arc::clone(&metrics), 0, limits);
        let phone_to = "alice@localhost/phone";
        for to in [ALICE, phone_to] {
            let fill = sequence(to, 0, "fill", 48).await?;
            drive(&ctx, &mut parking, run_of_items(&metrics, fill)?).await;
            let parked = sized(DOMAIN, to, 1, &["p00"]).await?;
            drive(&ctx, &mut parking, run_of_items(&metrics, parked)?).await;
        }
        assert_eq!(parking.owner_usage("alice@localhost"), Some((2, 2 * unit)));
        let more = sized(DOMAIN, ALICE, 1, &["q00"]).await?;
        drive(&ctx, &mut parking, run_of_items(&metrics, more)?).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 1)]);
        assert_eq!(parking.owner_usage("alice@localhost"), Some((1, unit)));
        fixture.sample(&bytes_sample(unit))?;
        drop(parking);
        drop((desk, phone));
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_owner_is_not_charged_for_entries_that_were_given_up() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(ROOMS[0]).await?;
        let limits = Limits {
            lane_bytes: unit * 13 / 2,
            owner_bytes: unit * 3,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let alice = full_recipient(&fixture, &fan_out, "alice").await?;
        let bobby = full_recipient(&fixture, &fan_out, "bobby").await?;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for room in 0..2 {
            park_sized(&fixture, room, "alice").await?;
        }
        for room in 0..4 {
            park_sized(&fixture, room, "bobby").await?;
        }
        settle(&mut consumers).await;
        fixture.sample(&bytes_sample(6 * unit))?;
        let renewed = sized(ROOMS[0], "alice@localhost/desk", 2, &["p01"]).await?;
        submit(&fan_out, renewed);
        settle(&mut consumers).await;
        assert!(fixture.reports().is_empty());
        fixture.sample(&bytes_sample(6 * unit))?;
        let more = sized(ROOMS[1], "alice@localhost/desk", 1, &["q00"]).await?;
        submit(&fixture.fan_out_for(ROOMS[1])?, more);
        settle(&mut consumers).await;
        assert_eq!(
            fixture.reports(),
            [overflow_report("bobby@localhost/desk", 1)]
        );
        assert_eq!(fixture.froms(), ["room@r1.localhost/nick"]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 1")?;
        fixture.sample(&bytes_sample(6 * unit))?;
        let _ = (alice.take_queued(), bobby.take_queued());
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        fixture.sample(&bytes_sample(0))?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

async fn dense_from_room(
    kind: &str,
    to: &str,
    id: &str,
    elements: usize,
) -> TestResult<RoutedStanza<A>> {
    let (element, type_attribute) = match kind {
        "message" => ("message", " type='groupchat'"),
        "unavailable" => ("presence", " type='unavailable'"),
        _ => ("presence", ""),
    };
    let parsed = crate::retention_fixtures::parse(
        &format!(
            "<{element} id='{id}' from='room@{DOMAIN}/nick' to='{to}'{type_attribute}><x xmlns='urn:test:x'>{}</x></{element}>",
            "<a/>".repeat(elements)
        ),
        GlobalChunkAllocator,
    )
    .await?;
    Ok(RoutedStanza::from_parsed(parsed))
}

async fn dense_items(kind: &str, count: usize) -> TestResult<Items> {
    let mut stanzas = Vec::with_capacity(count);
    for index in 0..count {
        stanzas.push((
            dense_from_room(kind, ALICE, &format!("d{index}"), 4000).await?,
            0,
        ));
    }
    Ok(items(stanzas).await)
}

#[test]
fn a_storage_refusal_parks_the_lane_stanza_and_the_recipient_keeps_its_session() -> TestResult {
    const ADMITTED: usize = 20;
    run(async {
        for kind in ["message", "presence", "unavailable"] {
            let clock = FrozenClock::start();
            let mut fixture = Fixture::assemble(Setup::new(1).mailbox(MailboxBudget::PRODUCTION))?;
            let alice = fixture.register("alice@localhost", "desk").await?;
            submit(&fixture.fan_out()?, dense_items(kind, ADMITTED + 1).await?);
            let mut consumers = fixture.consumers();
            settle(&mut consumers).await;
            let first = delivered(&alice)?;
            assert_eq!(first, ids("d", ADMITTED), "{kind}");
            assert!(alice.liveness().is_alive(), "{kind}");
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
            assert!(fixture.reports().is_empty(), "{kind}");
            let metrics = fixture.handle.metrics();
            assert_eq!(
                metrics.mailbox_rejections(MailboxOutcome::Dropped),
                0,
                "{kind}"
            );
            assert!(
                metrics.mailbox_rejections(MailboxOutcome::Refused) > 0,
                "{kind}"
            );
            step(&clock, &mut consumers, PARK_RETRY_MIN).await;
            assert_eq!(delivered(&alice)?, [format!("d{ADMITTED}")], "{kind}");
            fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
            assert!(fixture.reports().is_empty(), "{kind}");
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

async fn crowded_remote_message(
    from: &str,
    id: &str,
    declarations: usize,
) -> TestResult<RoutedStanza<A>> {
    let parsed = crate::retention_fixtures::parse_from(
        lonewolf_xmpp::stanza::StanzaNamespace::Client,
        COMPONENT_NAMESPACE_BINDINGS,
        &format!(
            "<message type='groupchat' id='{id}' from='{from}' to='alice@remote.test/desk'{}/>",
            crate::retention_fixtures::declarations(declarations)
        ),
        GlobalChunkAllocator,
    )
    .await?;
    Ok(RoutedStanza::from_parsed(parsed))
}

#[test]
fn a_relay_the_peer_would_reject_for_its_declarations_is_neither_parked_nor_reported() -> TestResult
{
    run(async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_hosts(directory.path())?;
        let remote = RemoteFixture::with_hosts_and_pair(
            AdmissionState::Link,
            NonZeroUsize::MIN,
            hosts.clone(),
            ("room.example.com".into(), "remote.test".into()),
        )?;
        let mut setup = Setup::new(1);
        setup.hosts = Some(hosts);
        setup.remote = Some(remote.remote());
        setup.services = vec![("room.example.com".into(), None)];
        let mut fixture = Fixture::assemble(setup)?;
        let stanzas = vec![
            (
                crowded_remote_message("room@room.example.com/nick", "crowded", 70).await?,
                1,
            ),
            (
                remote_message("room@room.example.com/nick", "plain").await?,
                2,
            ),
        ];
        fixture
            .handle
            .fan_out("room.example.com")
            .ok_or("fan out")?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        let received = remote
            .receive()?
            .map(|stanza| Ok::<_, Box<dyn Error>>(stanza.resolve()?.id()?.ok_or("id")?.to_owned()))
            .transpose()?;
        assert_eq!(received.as_deref(), Some("plain"));
        assert!(remote.receive()?.is_none());
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_stanzas_failed_total 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"unroutable\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_parked_stanza_is_charged_at_least_what_a_mailbox_or_a_link_charges() -> TestResult {
    use lonewolf_xmpp::stanza::{Element, MessageType, Stanza, StanzaNamespace, StanzaType};
    run(async {
        let mut stanzas = vec![dense_from_room("message", ALICE, "dense", 4000).await?];
        for split in [true, false] {
            let mut arena = Arena::try_new(ArenaConfig::default())?;
            let mut built = Vec::new();
            for index in 0..8 {
                let note = Element::builder_in("note", "urn:lonewolf:test:notes", &mut arena)?
                    .attribute("text", "", &"x".repeat(300 + index))?
                    .build()?;
                built.push(
                    Stanza::builder_in(
                        StanzaType::Message(MessageType::Normal),
                        StanzaNamespace::Client,
                        &mut arena,
                    )
                    .child(note)?
                    .build()?,
                );
            }
            stanzas.extend(if split {
                RoutedStanza::from_parts_shared(built, arena)
            } else {
                RoutedStanza::from_parts_independent(built, arena)
            });
        }
        for stanza in &stanzas {
            let charge = crate::xml_stream::retained_charge(stanza);
            let written = {
                let view = stanza.resolve()?;
                view.written_len_as(view.namespace(), usize::MAX)?
            };
            assert!(measure(stanza) >= charge, "{} < {charge}", measure(stanza));
            assert!(
                measure(stanza) >= written,
                "{} < {written}",
                measure(stanza)
            );
        }
        Ok(())
    })
}

#[test]
fn a_required_stanza_with_only_required_buffered_still_gives_up() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        for index in 0..=PARKED_STANZAS {
            let id = format!("x{index}");
            submit(&fan_out, items(vec![(message(ALICE, &id).await?, 5)]).await);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 65")?;
        assert!(fixture.reports().is_empty());

        submit(
            &fan_out,
            items(vec![(presence(ALICE, "required").await?, 5)]).await,
        );
        settle(&mut consumers).await;
        assert_eq!(fixture.reports(), [overflow_report(ALICE, 5)]);
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        for reason in ["buffer", "displaced", "quota"] {
            fixture.sample(&format!(
                "lonewolf_router_service_best_effort_dropped_total{{reason=\"{reason}\"}} 0"
            ))?;
        }
        assert_eq!(delivered(&alice)?, ids("fill", 48));

        submit(
            &fan_out,
            items(vec![(message(ALICE, "late").await?, 5)]).await,
        );
        settle(&mut consumers).await;
        step(&clock, &mut consumers, PARK_RETRY_MAX).await;
        assert!(
            delivered(&alice)?.is_empty(),
            "the tombstone drops later stanzas for the same visit"
        );
        assert!(fixture.reports().is_empty(), "the give-up reports once");
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn best_effort_source(items: Items) -> Scripted {
    Scripted::new(items, false).0.flagged_best_effort()
}

fn dropped_sample(reason: &str, count: u32) -> String {
    format!("lonewolf_router_service_best_effort_dropped_total{{reason=\"{reason}\"}} {count}")
}

async fn drain_parked(
    clock: &FrozenClock,
    consumers: &mut [Pin<Box<dyn Future<Output = ()>>>],
    registration: &Registration<A>,
) -> TestResult<Vec<String>> {
    let mut all = Vec::new();
    for _ in 0..4 {
        step(clock, consumers, PARK_RETRY_MAX).await;
        all.extend(delivered(registration)?);
    }
    Ok(all)
}

#[test]
fn a_best_effort_stanza_that_does_not_fit_is_dropped_and_the_entry_kept() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["h00"]).await?);
        let burst: Vec<String> = (0..=PARKED_STANZAS)
            .map(|index| format!("x{index:02}"))
            .collect();
        let refs: Vec<&str> = burst.iter().map(String::as_str).collect();
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &refs).await?),
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 65")?;
        fixture.sample(&bytes_sample(65 * unit))?;
        fixture.sample(&dropped_sample("buffer", 1))?;
        fixture.sample(&dropped_sample("displaced", 0))?;
        fixture.sample(&dropped_sample("quota", 0))?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 0")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(delivered(&alice)?, ids("fill", 48));

        let mut expected = vec!["h00".to_owned()];
        expected.extend(burst.iter().take(PARKED_STANZAS).cloned());
        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            expected
        );
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample(&bytes_sample(0))?;
        fixture.sample(&dropped_sample("buffer", 1))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_required_stanza_displaces_buffered_best_effort_stanzas_oldest_first() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        let burst: Vec<String> = (0..=PARKED_STANZAS)
            .map(|index| format!("x{index:02}"))
            .collect();
        let refs: Vec<&str> = burst.iter().map(String::as_str).collect();
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &refs).await?),
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 65")?;
        fixture.sample(&bytes_sample(65 * unit))?;
        fixture.sample(&dropped_sample("displaced", 0))?;

        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["r00"]).await?);
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("displaced", 1))?;
        fixture.sample(&dropped_sample("buffer", 0))?;
        fixture.sample(&dropped_sample("quota", 0))?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 65")?;
        fixture.sample(&bytes_sample(65 * unit))?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 0")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(delivered(&alice)?, ids("fill", 48));

        let mut expected = vec![burst[0].clone()];
        expected.extend(burst[2..].iter().cloned());
        expected.push("r00".to_owned());
        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            expected
        );
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample(&bytes_sample(0))?;
        fixture.sample(&dropped_sample("displaced", 1))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_best_effort_stanza_never_evicts_another_owner() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let limits = Limits {
            entries: 4,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "bob", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for user in ["alice", "bob"] {
            for room in &ROOMS[..2] {
                park_from(&fixture, room, user, 1).await?;
            }
        }
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;

        let source = room_items(ROOMS[0], "carol@localhost/desk", 1, &["late"]).await?;
        submit(&fan_out, best_effort_source(source));
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("quota", 1))?;
        fixture.sample(&dropped_sample("buffer", 0))?;
        fixture.sample(&dropped_sample("displaced", 0))?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
        assert!(fixture.reports().is_empty());

        for session in &sessions {
            let _ = session.take_queued();
        }
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        for session in &sessions[..2] {
            assert_eq!(delivered(session)?, ["parked", "parked"]);
        }
        assert!(delivered(&sessions[2])?.is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_best_effort_stanza_over_the_lane_byte_cap_is_dropped_in_place() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let limits = Limits {
            lane_bytes: unit * 5 / 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).limits(limits))?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["h00"]).await?);
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &["b00", "b01"]).await?),
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("quota", 1))?;
        fixture.sample(&dropped_sample("buffer", 0))?;
        fixture.sample(&bytes_sample(2 * unit))?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            ["h00", "b00"]
        );
        fixture.sample(&bytes_sample(0))?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_declared_source_is_never_best_effort() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(&fan_out, sequence(ALICE, 5, "h", 1).await?);
        let (source, watch) = Scripted::new(sequence(ALICE, 5, "c", 3).await?, true);
        submit(&fan_out, source.flagged_best_effort());
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 1, "the source is held, not drained");
        assert!(!watch.dropped());
        assert_eq!(delivered(&alice)?, ids("fill", 48));
        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            ["h0", "c0", "c1", "c2"]
        );
        for reason in ["buffer", "displaced", "quota"] {
            fixture.sample(&dropped_sample(reason, 0))?;
        }
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;

        let limits = Limits {
            entries: 4,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "bob", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for user in ["alice", "bob"] {
            for room in &ROOMS[..2] {
                park_from(&fixture, room, user, 1).await?;
            }
        }
        settle(&mut consumers).await;
        let source = room_items(ROOMS[0], "carol@localhost/desk", 1, &["late"]).await?;
        let (source, _) = Scripted::new(source, true);
        submit(&fan_out, source.flagged_best_effort());
        settle(&mut consumers).await;
        assert_eq!(
            fixture.reports(),
            [overflow_report("carol@localhost/desk", 1)]
        );
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1")?;
        for reason in ["buffer", "displaced", "quota"] {
            fixture.sample(&dropped_sample(reason, 0))?;
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

struct PanickingBestEffort {
    items: Items,
    declared: bool,
}

impl StanzaSource<A> for PanickingBestEffort {
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.items.next()
    }

    fn single_recipient(&self) -> bool {
        self.declared
    }

    fn best_effort(&self) -> bool {
        panic!("best-effort failure")
    }
}

#[test]
fn the_best_effort_flag_is_not_read_from_a_declared_source() -> TestResult {
    run(async {
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(
            &fan_out,
            PanickingBestEffort {
                items: messages(ALICE, &["declared"]).await?,
                declared: true,
            },
        );
        submit(
            &fan_out,
            PanickingBestEffort {
                items: messages(ALICE, &["undeclared"]).await?,
                declared: false,
            },
        );
        submit(&fan_out, messages(ALICE, &["after"]).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(delivered(&alice)?, ["declared", "after"]);
        assert_eq!(fixture.metrics().drops(DropReason::Panic), 1);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_best_effort_stanza_never_evicts_an_over_quota_entry_when_the_lane_is_full() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let limits = Limits {
            entries: 8,
            per_owner: 2,
            tombstones: 64,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "b1", "b2", "b3", "b4", "carol"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for (index, room) in ROOMS[..4].iter().enumerate() {
            park_from(&fixture, room, "alice", index as u64 + 1).await?;
        }
        for user in ["b1", "b2", "b3", "b4"] {
            park_from(&fixture, ROOMS[0], user, 9).await?;
        }
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 8")?;

        let source = room_items(ROOMS[0], "carol@localhost/desk", 9, &["late"]).await?;
        submit(&fan_out, best_effort_source(source));
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("quota", 1))?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 8")?;
        assert!(fixture.reports().is_empty());

        for session in &sessions {
            let _ = session.take_queued();
        }
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&sessions[0])?, ["parked"; 4]);
        for session in &sessions[1..5] {
            assert_eq!(delivered(session)?, ["parked"]);
        }
        assert!(delivered(&sessions[5])?.is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_best_effort_stanza_never_evicts_an_over_quota_owner_for_lane_bytes() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(ROOMS[0]).await?;
        let limits = Limits {
            lane_bytes: unit * 9 / 2,
            owner_bytes: unit * 2,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).rooms(&ROOMS).limits(limits))?;
        let fan_out = fixture.fan_out_for(ROOMS[0])?;
        let mut sessions = Vec::new();
        for user in ["alice", "bobby"] {
            sessions.push(full_recipient(&fixture, &fan_out, user).await?);
        }
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        for (user, room) in [("alice", 0), ("alice", 1), ("alice", 2), ("bobby", 0)] {
            let to = format!("{user}@localhost/desk");
            let source = sized(ROOMS[room], &to, 1, &["p00"]).await?;
            submit(&fixture.fan_out_for(ROOMS[room])?, source);
        }
        settle(&mut consumers).await;
        fixture.sample(&bytes_sample(4 * unit))?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;

        let source = sized(ROOMS[0], "bobby@localhost/desk", 1, &["b00"]).await?;
        submit(&fan_out, best_effort_source(source));
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("quota", 1))?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 4")?;
        fixture.sample(&bytes_sample(4 * unit))?;
        assert!(fixture.reports().is_empty());

        for session in &sessions {
            let _ = session.take_queued();
        }
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        assert_eq!(delivered(&sessions[0])?, ["p00"; 3]);
        assert_eq!(delivered(&sessions[1])?, ["p00"]);
        fixture.sample(&bytes_sample(0))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn counted_ids(prefix: &str, range: std::ops::Range<usize>) -> Vec<String> {
    range.map(|index| format!("{prefix}{index:02}")).collect()
}

async fn sized_ids(ids: &[String]) -> TestResult<Items> {
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    sized(DOMAIN, ALICE, 5, &refs).await
}

#[test]
fn shedding_skips_required_stanzas_and_a_held_source_and_stops_when_one_stanza_fits() -> TestResult
{
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["h00"]).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["r00"]).await?);
        let (held, watch) =
            Scripted::new(sized(DOMAIN, ALICE, 5, &["c00", "c01", "c02"]).await?, true);
        submit(&fan_out, held);
        let shed = counted_ids("a", 0..60);
        submit(&fan_out, best_effort_source(sized_ids(&shed).await?));
        submit(
            &fan_out,
            sized(DOMAIN, ALICE, 5, &["r01", "r02", "r03"]).await?,
        );
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 1);
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 66")?;
        fixture.sample(&bytes_sample(66 * unit))?;
        fixture.sample(&dropped_sample("displaced", 0))?;
        fixture.sample(&dropped_sample("buffer", 0))?;

        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["r04"]).await?);
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("displaced", 1))?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 66")?;
        fixture.sample(&bytes_sample(66 * unit))?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(delivered(&alice)?, ids("fill", 48));

        let mut expected = vec!["h00".to_owned(), "r00".to_owned()];
        expected.extend(["c00", "c01", "c02"].map(str::to_owned));
        expected.extend(shed[1..].iter().cloned());
        expected.extend(["r01", "r02", "r03", "r04"].map(str::to_owned));
        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            expected
        );
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample(&bytes_sample(0))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn shedding_for_bytes_drops_only_as_many_best_effort_stanzas_as_it_takes() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let unit = unit(DOMAIN).await?;
        let big = dense_from_room("message", ALICE, "big00", 200).await?;
        let big_bytes = measure(&big);
        assert!(big_bytes > 8 * unit);
        let limits = Limits {
            entry_bytes: 5 * unit + big_bytes,
            ..Limits::PRODUCTION
        };
        let mut fixture = Fixture::assemble(Setup::new(1).limits(limits))?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(ALICE, 5, "fill", 48).await?);
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["h00"]).await?);
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &["a00"]).await?),
        );
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["r00"]).await?);
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &["a01"]).await?),
        );
        let (held, watch) =
            Scripted::new(sized(DOMAIN, ALICE, 5, &["c00", "c01", "c02"]).await?, true);
        submit(&fan_out, held);
        submit(
            &fan_out,
            best_effort_source(sized(DOMAIN, ALICE, 5, &["a02", "a03"]).await?),
        );
        submit(&fan_out, sized(DOMAIN, ALICE, 5, &["r01"]).await?);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        assert_eq!(watch.pulled(), 1);
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 8")?;
        fixture.sample(&bytes_sample(8 * unit))?;
        fixture.sample(&dropped_sample("displaced", 0))?;

        submit(&fan_out, items(vec![(big, 5)]).await);
        settle(&mut consumers).await;
        fixture.sample(&dropped_sample("displaced", 3))?;
        fixture.sample(&dropped_sample("buffer", 0))?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 6")?;
        fixture.sample(&bytes_sample(5 * unit + big_bytes))?;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        fixture.sample("lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 0")?;
        assert!(fixture.reports().is_empty());
        assert_eq!(delivered(&alice)?, ids("fill", 48));

        assert_eq!(
            drain_parked(&clock, &mut consumers, &alice).await?,
            ["h00", "r00", "c00", "c01", "c02", "a03", "r01", "big00"]
        );
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.sample("lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0")?;
        fixture.sample(&bytes_sample(0))?;
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}

async fn addressed(from: &str, to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    parsed(&format!(
        "<message type='chat' id='{id}' from='{from}' to='{to}'/>"
    ))
    .await
}

#[test]
fn a_lane_stanza_to_a_bare_jid_fails_without_a_report() -> TestResult {
    run(async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_hosts(directory.path())?;
        let remote = RemoteFixture::with_hosts_and_pair(
            AdmissionState::Backoff(RemoteFailure::NotFound),
            NonZeroUsize::MIN,
            hosts.clone(),
            ("room.example.com".into(), "remote.test".into()),
        )?;
        let mut setup = Setup::new(1);
        setup.hosts = Some(hosts);
        setup.remote = Some(remote.remote());
        setup.services = vec![("room.example.com".into(), None)];
        let mut fixture = Fixture::assemble(setup)?;
        let bob = fixture.register("bob@example.com", "desk").await?;
        let from = "room@room.example.com/nick";
        let stanzas = vec![
            (addressed(from, "bob@example.com", "local-bare").await?, 1),
            (
                addressed(from, "alice@remote.test", "remote-bare").await?,
                2,
            ),
            (addressed(from, "bob@example.com/desk", "full").await?, 3),
        ];
        fixture
            .handle
            .fan_out("room.example.com")
            .ok_or("fan out")?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        let mut seen = Vec::new();
        pump(&mut consumers, || {
            seen.extend(delivered(&bob).unwrap_or_default());
            seen.iter().any(|id| id == "full")
        })
        .await;
        settle(&mut consumers).await;
        seen.extend(delivered(&bob)?);
        assert_eq!(seen, ["full"]);
        assert_eq!(fixture.reports(), []);
        assert_eq!(fixture.metrics().failures(), 2);
        fixture.sample("lonewolf_router_service_stanzas_failed_total 2")?;
        for cause in ["overflow", "gone", "unroutable"] {
            fixture.sample(&format!(
                "lonewolf_router_service_undeliverable_total{{cause=\"{cause}\"}} 0"
            ))?;
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn padded_message(to: &str, id: &str) -> TestResult<RoutedStanza<A>> {
    use lonewolf_xmpp::stanza::{Element, MessageType, Stanza, StanzaNamespace, StanzaType};
    let mut arena = Arena::try_new(ArenaConfig {
        max_reserved_bytes: NonZeroUsize::new(4 << 20).ok_or("zero arena limit")?,
        ..ArenaConfig::default()
    })?;
    let _ = Element::builder_in("padding", "urn:lonewolf:test:padding", &mut arena)?
        .attribute("fill", "", &"p".repeat(1 << 20))?
        .build()?;
    let from = Jid::parse_in(&format!("room@{DOMAIN}/nick"), &mut arena)?;
    let to = Jid::parse_in(to, &mut arena)?;
    let body = Element::builder_in("body", "jabber:client", &mut arena)?
        .text(&"x".repeat(200))?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some(id))?
    .from(Some(from))?
    .to(Some(to))?
    .child(body)?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

fn written(stanza: &RoutedStanza<A>) -> TestResult<String> {
    let mut xml = String::new();
    stanza.resolve()?.write_xml(&mut xml)?;
    Ok(xml)
}

#[test]
fn a_parked_lane_stanza_keeps_only_its_compacted_copy() -> TestResult {
    const BOB: &str = "bob@localhost/desk";
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let padded = padded_message(BOB, "padded")?;
        assert!(
            padded.reserved_bytes() >= 1 << 20,
            "the arena is mostly unused"
        );
        let expected = written(&padded)?;
        assert!(expected.len() < 1024, "{expected}");
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(BOB, 0, "fill", 48).await?);
        submit(&fan_out, items(vec![(padded, 0)]).await);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        let parked_bytes = fixture
            .metrics()
            .parked_bytes_lane(0)
            .map_or(0, |slot| slot.load(Ordering::Relaxed));
        assert!(
            parked_bytes > 0 && parked_bytes <= 16 * 1024,
            "parked bytes {parked_bytes}"
        );
        assert_eq!(delivered(&bob)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        let drained = bob.take_queued();
        assert_eq!(drained.len(), 1);
        assert_eq!(written(&drained[0].stanza)?, expected);
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_lane_stanza_buffered_behind_a_parked_head_keeps_only_its_compacted_copy() -> TestResult {
    const BOB: &str = "bob@localhost/desk";
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let first = padded_message(BOB, "first")?;
        let second = padded_message(BOB, "second")?;
        for stanza in [&first, &second] {
            assert!(
                stanza.reserved_bytes() >= 1 << 20,
                "the arena is mostly unused"
            );
        }
        let expected = [written(&first)?, written(&second)?];
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(BOB, 0, "fill", 48).await?);
        submit(&fan_out, items(vec![(first, 0), (second, 0)]).await);
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        let parked_bytes = fixture
            .metrics()
            .parked_bytes_lane(0)
            .map_or(0, |slot| slot.load(Ordering::Relaxed));
        assert!(
            parked_bytes > 0 && parked_bytes <= 2 * 16 * 1024,
            "parked bytes {parked_bytes}"
        );
        assert_eq!(delivered(&bob)?, ids("fill", 48));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        let drained: Vec<String> = bob
            .take_queued()
            .iter()
            .map(|entry| written(&entry.stanza))
            .collect::<TestResult<_>>()?;
        assert_eq!(drained, expected);
        assert!(fixture.reports().is_empty());
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0")?;
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_lane_iq_reply_to_a_bare_or_domain_jid_is_routed() -> TestResult {
    run(async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_hosts(directory.path())?;
        let remote = RemoteFixture::with_hosts_and_pair(
            AdmissionState::Link,
            NonZeroUsize::new(4).ok_or("zero capacity")?,
            hosts.clone(),
            ("room.example.com".into(), "remote.test".into()),
        )?;
        let mut setup = Setup::new(1);
        setup.hosts = Some(hosts);
        setup.remote = Some(remote.remote());
        setup.services = vec![("room.example.com".into(), None)];
        let mut fixture = Fixture::assemble(setup)?;
        let bob = fixture.register("bob@example.com", "desk").await?;
        let from = "room@room.example.com";
        let stanzas = vec![
            (
                parsed(&format!(
                    "<iq type='result' id='bare' from='{from}' to='alice@remote.test'/>"
                ))
                .await?,
                1,
            ),
            (
                parsed(&format!(
                    "<iq type='error' id='domain' from='{from}' to='remote.test'><error type='cancel'><item-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>"
                ))
                .await?,
                2,
            ),
            (
                parsed(&format!(
                    "<iq type='get' id='request' from='{from}' to='alice@remote.test'><ping xmlns='urn:xmpp:ping'/></iq>"
                ))
                .await?,
                3,
            ),
            (
                parsed(&format!(
                    "<presence id='presence' from='{from}' to='bob@example.com'/>"
                ))
                .await?,
                4,
            ),
        ];
        fixture
            .handle
            .fan_out("room.example.com")
            .ok_or("fan out")?
            .submit_unmetered(LANE_0, Box::new(items(stanzas).await));
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        let mut received = Vec::new();
        while let Some(stanza) = remote.receive()? {
            received.push(stanza.resolve()?.id()?.ok_or("missing id")?.to_owned());
        }
        assert_eq!(received, ["bare", "domain"]);
        assert_eq!(delivered(&bob)?, Vec::<String>::new());
        assert_eq!(fixture.reports(), []);
        fixture.sample("lonewolf_router_service_stanzas_failed_total 2")?;
        for cause in ["overflow", "gone", "unroutable"] {
            fixture.sample(&format!(
                "lonewolf_router_service_undeliverable_total{{cause=\"{cause}\"}} 0"
            ))?;
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_resumed_declared_source_stanza_keeps_only_its_compacted_copy() -> TestResult {
    const BOB: &str = "bob@localhost/desk";
    run(async {
        let clock = FrozenClock::start();
        let mut fixture = Fixture::new(1)?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let first = padded_message(BOB, "first")?;
        let second = padded_message(BOB, "second")?;
        for stanza in [&first, &second] {
            assert!(
                stanza.reserved_bytes() >= 1 << 20,
                "the arena is mostly unused"
            );
        }
        let expected = [written(&first)?, written(&second)?];
        let fan_out = fixture.fan_out()?;
        submit(&fan_out, sequence(BOB, 0, "fill", 48).await?);
        let _watch = declared(&fan_out, items(vec![(first, 0), (second, 0)]).await).await;
        let mut consumers = fixture.consumers();
        settle(&mut consumers).await;
        fixture.sample("lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 1")?;
        assert_eq!(take_one(&bob).await?.as_deref(), Some("fill0"));
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        let parked_bytes = fixture
            .metrics()
            .parked_bytes_lane(0)
            .map_or(0, |slot| slot.load(Ordering::Relaxed));
        assert!(
            parked_bytes > 0 && parked_bytes <= 16 * 1024,
            "parked bytes {parked_bytes}"
        );
        let mut expected_ids: Vec<String> = ids("fill", 48).into_iter().skip(1).collect();
        expected_ids.push("first".into());
        assert_eq!(delivered(&bob)?, expected_ids);
        step(&clock, &mut consumers, PARK_RETRY_MIN).await;
        let drained = bob.take_queued();
        assert_eq!(drained.len(), 1);
        assert_eq!(written(&drained[0].stanza)?, expected[1]);
        assert!(fixture.reports().is_empty());
        fixture.router.shutdown().await?;
        Ok(())
    })
}
