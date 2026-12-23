// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use futures_util::poll;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::{DeliveryHandle, HandlerError};
use lonewolf_extension::policy::{PolicyFuture, PolicyHandler, PolicyRequest};
use lonewolf_extension::service::{ServiceContext, ServiceHandler};
use lonewolf_extension::{Extension, ExtensionFuture, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::{IqType, StanzaErrorCondition};

use super::*;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::ComponentRegistry;
use crate::config::{ComponentLimits, ComponentsConfig};
use crate::delivery::{RouterDelivery, WorkGroup};
use crate::router::local::LocalRouter;
use crate::router::metrics::MessageOutcome;
use crate::router::{DeliveryScope, MailboxBudget, Registration, Router, ServiceRoute};
use crate::s2s::outbound::RemoteFailure;
use crate::s2s::outbound::bounce::bounce;
use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const TIMEOUT: Duration = Duration::from_secs(10);
const COMPONENT: &str = "irc.example.com";
const BOB: &str = "bob@example.com/desk";
const REMOTE: &str = "carol@remote.test/phone";
const OCCUPANT: &str = "room@irc.example.com/nick";

struct Silent;

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for Silent {
    fn route<'a>(
        &'a self,
        _: RoutedStanza<GlobalChunkAllocator>,
        _: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Ok(()) })
    }
}

struct FailingPolicy;

impl Extension<GlobalChunkAllocator, RedbStorage> for FailingPolicy {
    fn name(&self) -> &'static str {
        "failing-policy"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.policy(self);
        Ok(())
    }
}

impl PolicyHandler<RedbStorage> for FailingPolicy {
    fn check<'a>(&'a self, _: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        Box::pin(async { Err(StanzaErrorCondition::InternalServerError.into()) })
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    storage: RedbStorage,
    router: Router<GlobalChunkAllocator>,
    remote: RemoteFixture,
    components: ComponentRegistry<GlobalChunkAllocator>,
}

impl Fixture {
    fn new(extension: &str) -> TestResult<Self> {
        Self::with_remote(extension, AdmissionState::Link)
    }

    fn with_remote(extension: &str, state: AdmissionState) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let remote = RemoteFixture::new(state)?;
        let config: ComponentsConfig =
            toml::from_str("[domains.'irc.example.com']\nsecret = 'component-test-secret-0001'")?;
        let components = ComponentRegistry::new(
            &config,
            crate::component::credentials::load(&config)?,
            &ComponentLimits {
                max_queued_stanzas: NonZeroUsize::MIN,
                ..Default::default()
            },
            ComponentMetrics::new(1, 1),
        );
        let mut catalog = Extensions::default();
        catalog.register(Arc::new(Blocking))?;
        catalog.register(Arc::new(FailingPolicy))?;
        let router = Router::new(
            remote.hosts(),
            LocalRouter::new(GlobalChunkAllocator)
                .with_mailbox_budget(MailboxBudget::entries(1, 1)),
        )
        .with_remote(remote.remote())
        .with_services(BTreeMap::from([
            (
                COMPONENT.into(),
                ServiceRoute::component(Arc::from(COMPONENT), components.clone()),
            ),
            (
                "echo.example.com".into(),
                ServiceRoute::extension(Arc::from("echo.example.com"), Arc::new(Silent)),
            ),
        ]))
        .with_extensions(BTreeMap::from([(
            "example.com".into(),
            catalog.enable_host("example.com", [extension])?,
        )]));
        Ok(Self {
            _directory: directory,
            storage,
            router,
            remote,
            components,
        })
    }

    fn delivery(&self) -> RouterDelivery<GlobalChunkAllocator> {
        RouterDelivery::new(
            &self.router.handle(),
            &self.storage,
            &GlobalChunkAllocator,
            None,
        )
    }

    async fn bob(&self) -> TestResult<Registration<GlobalChunkAllocator>> {
        Ok(self
            .router
            .handle()
            .register(
                &account("bob@example.com")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?)
    }

    async fn headline(&self, to: &str) -> TestResult<Sent> {
        Ok(self.delivery().account_headline(headline(to).await?).await)
    }

    async fn older_ticket(&self, accounts: &[&str]) -> TestResult<Ticket> {
        let accounts = accounts
            .iter()
            .map(|jid| account(jid))
            .collect::<TestResult<Vec<_>>>()?;
        let ((), ticket) = self
            .router
            .handle()
            .order()
            .fix(accounts, async { Ok::<_, Infallible>(()) })
            .await?;
        Ok(ticket)
    }

    async fn finish(mut self) -> TestResult {
        self.remote.finish(Instant::now() + TIMEOUT).await?;
        self.router.shutdown().await?;
        Ok(())
    }
}

fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, test))?
}

fn account(jid: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    Ok(AccountKey::try_from(
        Jid::parse_in(jid, &mut arena)?.resolve(&arena)?,
    )?)
}

async fn parsed(xml: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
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

async fn headline(to: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    parsed(&format!(
        "<message type='headline' from='alice@example.com' to='{to}'/>"
    ))
    .await
}

async fn request(to: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    parsed(&format!(
        "<iq type='get' id='own' from='alice@example.com' to='{to}'><ping xmlns='urn:xmpp:ping'/></iq>"
    ))
    .await
}

fn assert_addressed(stanza: &RoutedStanza<GlobalChunkAllocator>, to: &str) -> TestResult<String> {
    let view = stanza.resolve()?;
    assert_eq!(view.from()?.ok_or("from")?.as_str(), "alice@example.com");
    assert_eq!(view.to()?.ok_or("to")?.as_str(), to);
    Ok(view.id()?.unwrap_or_default().into())
}

#[test]
fn headline_reports_each_routing_outcome() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        assert_eq!(fixture.headline(BOB).await?, Sent::Gone);
        let bob = fixture.bob().await?;
        assert_eq!(fixture.headline(BOB).await?, Sent::Delivered);
        assert_eq!(fixture.headline(BOB).await?, Sent::Busy);
        assert_eq!(bob.take_queued().len(), 1);

        assert_eq!(fixture.headline(REMOTE).await?, Sent::Delivered);
        assert_eq!(fixture.headline(REMOTE).await?, Sent::Busy);
        assert_addressed(&fixture.remote.receive()?.ok_or("remote")?, REMOTE)?;
        assert!(fixture.remote.receive()?.is_none());

        assert_eq!(fixture.headline(OCCUPANT).await?, Sent::Unroutable);
        let mut component = fixture.components.attach(COMPONENT).map_err(|_| "attach")?;
        assert_eq!(fixture.headline(OCCUPANT).await?, Sent::Delivered);
        assert_eq!(fixture.headline(OCCUPANT).await?, Sent::Busy);
        assert_addressed(&component.try_next().ok_or("component")?, OCCUPANT)?;
        assert!(component.try_next().is_none());

        for to in ["room@echo.example.com/nick", "example.com/resource"] {
            assert_eq!(fixture.headline(to).await?, Sent::Unroutable, "{to}");
        }
        drop((bob, component));
        fixture.finish().await
    })
}

#[test]
fn headline_counts_like_a_message_of_a_session() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let handle = fixture.router.handle();
        fixture.headline(BOB).await?;
        let bob = fixture.bob().await?;
        fixture.headline(BOB).await?;
        fixture.headline(REMOTE).await?;
        let messages = |outcome| handle.metrics().messages(outcome);
        assert_eq!(messages(MessageOutcome::Routed), 2);
        assert_eq!(
            messages(MessageOutcome::Rejected) + messages(MessageOutcome::Discarded),
            1
        );
        drop(bob);
        fixture.finish().await
    })
}

#[test]
fn headline_and_request_to_an_unreachable_server_fail_at_once() -> TestResult {
    run(async {
        let fixture =
            Fixture::with_remote("blocking", AdmissionState::Backoff(RemoteFailure::NotFound))?;
        let handle = fixture.router.handle();
        assert_eq!(fixture.headline(REMOTE).await?, Sent::Unroutable);
        let delivery = fixture.delivery();
        let mut asked = pin!(delivery.request_iq(request(REMOTE).await?, TIMEOUT));
        assert!(matches!(
            poll!(asked.as_mut()),
            std::task::Poll::Ready(Err(_))
        ));
        drop(handle);
        fixture.finish().await
    })
}

#[test]
fn a_failing_policy_sends_nothing() -> TestResult {
    run(async {
        let fixture = Fixture::new("failing-policy")?;
        let bob = fixture.bob().await?;
        let mut component = fixture.components.attach(COMPONENT).map_err(|_| "attach")?;
        for to in [BOB, REMOTE, OCCUPANT] {
            assert_eq!(fixture.headline(to).await?, Sent::Failed, "{to}");
        }
        for to in [REMOTE, OCCUPANT] {
            let asked = fixture
                .delivery()
                .request_iq(request(to).await?, TIMEOUT)
                .await;
            assert!(asked.is_err(), "{to}");
        }
        assert!(bob.take_queued().is_empty());
        assert!(fixture.remote.receive()?.is_none());
        assert!(component.try_next().is_none());
        drop((bob, component));
        fixture.finish().await
    })
}

#[test]
fn only_a_headline_message_is_sent_for_an_account() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let bob = fixture.bob().await?;
        for xml in [
            "<message from='alice@example.com' to='bob@example.com/desk'/>",
            "<message type='chat' from='alice@example.com' to='bob@example.com/desk'/>",
            "<message type='groupchat' from='alice@example.com' to='bob@example.com/desk'/>",
            "<presence from='alice@example.com' to='bob@example.com/desk'/>",
            "<iq type='result' id='r' from='alice@example.com' to='bob@example.com/desk'/>",
            "<message type='headline' to='bob@example.com/desk'/>",
            "<message type='headline' from='alice@example.com'/>",
            "<message type='headline' from='alice@example.com/desk' to='bob@example.com/desk'/>",
            "<message type='headline' from='example.com' to='bob@example.com/desk'/>",
            "<message type='headline' from='carol@remote.test' to='bob@example.com/desk'/>",
            "<message type='headline' from='room@irc.example.com' to='bob@example.com/desk'/>",
            "<message type='headline' from='alice@example.com' to='bob@example.com'/>",
            "<message type='headline' from='alice@example.com' to='remote.test'/>",
        ] {
            let sent = fixture
                .delivery()
                .account_headline(parsed(xml).await?)
                .await;
            assert_eq!(sent, Sent::Failed, "{xml}");
        }
        assert!(bob.take_queued().is_empty());
        assert!(fixture.remote.receive()?.is_none());
        drop(bob);
        fixture.finish().await
    })
}

#[test]
fn delivery_limited_to_federation_never_reaches_a_component() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let mut component = fixture.components.attach(COMPONENT).map_err(|_| "attach")?;
        let delivery = fixture.delivery().with_scope(DeliveryScope::FederationOnly);
        assert_eq!(
            delivery.account_headline(headline(OCCUPANT).await?).await,
            Sent::Unroutable
        );
        assert!(
            delivery
                .request_iq(request(OCCUPANT).await?, TIMEOUT)
                .await
                .is_err()
        );
        assert!(component.try_next().is_none());
        drop(component);
        fixture.finish().await
    })
}

#[test]
fn account_sends_do_not_wait_for_older_deliveries() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let bob = fixture.bob().await?;
        let older = fixture
            .older_ticket(&["alice@example.com", "bob@example.com"])
            .await?;
        assert_eq!(fixture.headline(BOB).await?, Sent::Delivered);
        assert_eq!(bob.take_queued().len(), 1);
        let delivery = fixture.delivery();
        let mut asked = pin!(delivery.request_iq(request(REMOTE).await?, TIMEOUT));
        let sent = loop {
            assert!(poll!(asked.as_mut()).is_pending());
            if let Some(sent) = fixture.remote.receive()? {
                break sent;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        };
        assert!(assert_addressed(&sent, REMOTE)?.starts_with("lw-iq-"));

        drop(older);
        let mut later = fixture.older_ticket(&["alice@example.com"]).await?;
        assert!(poll!(pin!(later.turn())).is_ready());
        drop((bob, later));
        fixture.finish().await
    })
}

#[test]
fn an_admitted_stanza_orders_later_changes_until_it_is_routed() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let handle = fixture.router.handle();
        let work = WorkGroup::new();
        let stage = Stage {
            router: &handle,
            storage: &fixture.storage,
            allocator: &GlobalChunkAllocator,
            work: &work.handle(),
        };
        let stanza = headline(BOB).await?;
        let Admission::Allowed(Some(admitted)) = admit(
            &stage,
            None,
            &account("alice@example.com")?,
            &stanza.resolve()?,
        )
        .await
        .map_err(|_| "admit")?
        else {
            return Err("headline was not admitted in order".into());
        };
        for party in ["alice@example.com", "bob@example.com"] {
            let mut later = fixture.older_ticket(&[party]).await?;
            assert!(poll!(pin!(later.turn())).is_pending(), "{party}");
        }
        drop(admitted);
        let mut later = fixture.older_ticket(&["alice@example.com"]).await?;
        assert!(poll!(pin!(later.turn())).is_ready());
        drop(later);
        fixture.finish().await
    })
}

#[test]
fn a_block_newer_than_the_handles_snapshot_still_applies() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let bob = fixture.bob().await?;
        let before = Arc::new(fixture.storage.begin_read().await?);
        let delivery = fixture.delivery().with_presence_snapshot(Some(before));
        assert_eq!(
            delivery.account_headline(headline(BOB).await?).await,
            Sent::Delivered
        );
        assert_eq!(bob.take_queued().len(), 1);

        let blocker = account("bob@example.com")?;
        let mut write = fixture.storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: blocker.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [1; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [2; 20],
                    [3; 20],
                ))),
            })
            .await?;
        write
            .change_blocklist(
                &blocker,
                BlockChange::Block(&[RosterJid::from(&account("alice@example.com")?)]),
            )
            .await?;
        write.commit().await?;
        assert_eq!(
            delivery.account_headline(headline(BOB).await?).await,
            Sent::Filtered
        );
        assert!(bob.take_queued().is_empty());
        drop((bob, delivery));
        fixture.finish().await
    })
}

#[test]
fn a_bounce_completes_the_request_it_answers() -> TestResult {
    run(async {
        let fixture = Fixture::new("blocking")?;
        let handle = fixture.router.handle();
        let delivery = fixture.delivery();
        let mut asked = pin!(delivery.request_iq(request(REMOTE).await?, TIMEOUT));
        let sent = loop {
            assert!(poll!(asked.as_mut()).is_pending());
            if let Some(sent) = fixture.remote.receive()? {
                break sent;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        };
        let unrelated = parsed(&format!(
            "<iq type='get' id='lw-iq-unknown' from='alice@example.com' to='{REMOTE}'><ping xmlns='urn:xmpp:ping'/></iq>"
        ))
        .await?;
        bounce(
            &handle,
            &unrelated,
            StanzaErrorCondition::RemoteServerTimeout,
        )
        .await;
        assert!(poll!(asked.as_mut()).is_pending());
        bounce(&handle, &sent, StanzaErrorCondition::RemoteServerTimeout).await;
        let reply = asked.await?;
        let view = reply.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Error));
        assert_eq!(view.from()?.ok_or("from")?.as_str(), REMOTE);
        drop(handle);
        fixture.finish().await
    })
}
