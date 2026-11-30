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
use lonewolf_extension::policy::{PolicyFuture, PolicyHandler, PolicyRequest};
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
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::StanzaErrorCondition;
use parking_lot::Mutex as PlMutex;
use prometheus_client::registry::Registry;

use super::*;
use crate::component::credentials;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::ComponentRegistry;
use crate::config::limits::default_max_directed_presence_recipients_per_resource;
use crate::config::{ComponentLimits, ComponentsConfig, Config};
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::metrics::{DropReason, MessageOutcome};
use crate::router::{Registration, Router, ServiceRoute};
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
    hosts: Option<Hosts>,
    remote: Option<crate::s2s::outbound::RemoteRouter<A>>,
    services: Vec<(String, Option<ComponentRegistry<A>>)>,
}

impl Setup {
    fn new(workers: usize) -> Self {
        Self {
            workers,
            blocking: false,
            failing_policy: false,
            hosts: None,
            remote: None,
            services: vec![(DOMAIN.into(), None)],
        }
    }

    fn blocking(mut self) -> Self {
        self.blocking = true;
        self
    }

    fn failing_policy(mut self) -> Self {
        self.failing_policy = true;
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
        let lanes = Lanes::new(
            workers,
            services.keys().map(String::as_str),
            &GlobalChunkAllocator,
        );
        let local = LocalRouter::with_options(
            GlobalChunkAllocator,
            default_max_directed_presence_recipients_per_resource(),
            workers,
        );
        let mut router = Router::new(hosts, local)
            .with_services(services)
            .with_lanes(lanes.hub());
        if let Some(remote) = setup.remote {
            router = router.with_remote(remote);
        }
        if setup.blocking || setup.failing_policy {
            let mut catalog = Extensions::default();
            catalog.register(Arc::new(Blocking))?;
            catalog.register(Arc::new(FailingPolicy))?;
            let enabled = if setup.failing_policy {
                "failing-policy"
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
        self.handle.fan_out(DOMAIN).ok_or("missing fan out".into())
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
        let mut fixture = Fixture::new(1)?;
        let alice = fixture.register("alice@localhost", "desk").await?;
        let bob = fixture.register("bob@localhost", "desk").await?;
        let mut stanzas = Vec::new();
        for index in 0..64 {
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
        let service = Arc::clone(&fixture.service);
        pump(&mut consumers, || {
            !service.reports.lock().is_empty() && !bob.take_queued().is_empty()
        })
        .await;
        assert_eq!(
            fixture.reports(),
            [Report {
                to: "alice@localhost/desk".into(),
                recipient: 99,
                cause: Undeliverable::Overflow,
            }]
        );
        assert_eq!(alice.take_queued().len(), 64);
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 1")?;
        fixture.sample("lonewolf_router_service_undeliverable_total{cause=\"gone\"} 0")?;
        fixture.sample("lonewolf_router_service_stanzas_failed_total 0")?;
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
fn full_link_queue_reports_overflow() -> TestResult {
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
        let service = Arc::clone(&fixture.service);
        pump(&mut consumers, || service.reports.lock().len() == 1).await;
        assert_eq!(
            fixture.reports(),
            [Report {
                to: "alice@remote.test/desk".into(),
                recipient: 2,
                cause: Undeliverable::Overflow
            }]
        );
        fixture.router.shutdown().await?;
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
