// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::component::credentials;
use crate::component::metrics::ComponentMetrics;
use crate::component::registry::{ComponentRegistry, NOT_CONNECTED_TEXT};
use crate::config::{ComponentLimits, ComponentsConfig, Config};
use crate::delivery::RouterDelivery;
use crate::hosts::Hosts;
use crate::retention_fixtures::{self, REMOTE_CHAT};
use crate::router::local::{LocalRouter, RetireCause};
use crate::router::metrics::MailboxOutcome;
use crate::router::presence_error_reply;
use crate::router::{
    Admitted, DeliveryScope, Destination, MailboxBudget, Registration, RoutedStanza, Router,
    RouterError, RouterHandle, ServiceRoute, StoredRelease,
};
use compio::runtime::Runtime;
use compio::time::timeout;
use lonewolf_extension::ExtensionFuture;
use lonewolf_extension::delivery::{BoundResource, DeliveryHandle, HandlerError, HostLookup};
use lonewolf_extension::delivery::{DeliveryError, SessionTag};
use lonewolf_extension::offline::Offline;
use lonewolf_extension::service::{ServiceContext, ServiceHandler};
use lonewolf_storage::RedbStorage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::offline::OfflineSequence;
use lonewolf_storage::roster::RosterJid;
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::CoreDispatcher;
use lonewolf_util::pool::{PoolConfig, PooledChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::StanzaErrorCondition;
use lonewolf_xmpp::stanza::{
    Element, IqType, PresenceType, Stanza, StanzaKind, StanzaNamespace, StanzaType,
};

type TestResult = Result<(), Box<dyn Error>>;
type TestRosterPush = Result<RoutedStanza<GlobalChunkAllocator>, RouterError>;
const PLAIN_ENTRIES: usize = 48;
const QUEUE_ENTRIES: usize = 64;
const COUNTED_MAILBOX: MailboxBudget = MailboxBudget::entries(PLAIN_ENTRIES, QUEUE_ENTRIES);
const TIMEOUT: Duration = Duration::from_secs(5);
const STANZA_BYTES: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
const CHAT_TO_ALICE: &str =
    "<message from='alice@remote.test/desk' to='alice@localhost/desk' type='chat' id='m'>";

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, test))?
}

struct TestService;

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for TestService {
    fn route<'a>(
        &'a self,
        _stanza: RoutedStanza<GlobalChunkAllocator>,
        _context: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn destination_classifies_each_address_shape() -> TestResult {
    run_test(async {
        let router = setup()?.with_services(BTreeMap::from([(
            "echo.localhost".into(),
            ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(TestService)),
        )]));
        let handle = router.handle();
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        for (address, expected) in [
            ("localhost", Destination::Server),
            ("localhost/x", Destination::ServerResource),
            ("alice@localhost", Destination::Account),
            ("alice@localhost/desk", Destination::Resource),
            ("echo.localhost", Destination::Service),
            ("room@echo.localhost/nick", Destination::Service),
            ("example.org", Destination::Remote),
            ("bob@example.org/x", Destination::Remote),
        ] {
            let jid = Jid::parse_in(address, &mut arena)?;
            assert_eq!(handle.destination(jid.resolve(&arena)?), expected);
        }
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn drain_services_waits_for_service_work() -> TestResult {
    run_test(async {
        let mut router = setup()?;
        let guard = router.handle().service_work().start();
        assert!(
            timeout(Duration::from_millis(50), router.drain_services())
                .await
                .is_err(),
            "the drain finished while service work was running"
        );
        drop(guard);
        router.drain_services().await;
        router.shutdown().await?;
        Ok(())
    })
}

const COMPONENT_DOMAIN: &str = "irc.example.test";
const COMPONENT_CONTACTS: [&str; 2] =
    [COMPONENT_DOMAIN, "irc-server.example.test@irc.example.test"];

struct ComponentRouting {
    router: Router<GlobalChunkAllocator>,
    registry: ComponentRegistry<GlobalChunkAllocator>,
    metrics: Arc<ComponentMetrics>,
}

impl ComponentRouting {
    fn new(capacity: NonZeroUsize) -> Result<Self, Box<dyn Error>> {
        let config: ComponentsConfig =
            toml::from_str("[domains.'irc.example.test']\nsecret = 'component-test-secret-0001'")?;
        let limits = ComponentLimits {
            max_queued_stanzas: capacity,
            ..ComponentLimits::default()
        };
        let metrics = ComponentMetrics::new(1, 1);
        let registry = ComponentRegistry::new(
            &config,
            credentials::load(&config)?,
            &limits,
            metrics.clone(),
        );
        let router = setup()?.with_services(BTreeMap::from([
            (
                COMPONENT_DOMAIN.into(),
                ServiceRoute::component(Arc::from(COMPONENT_DOMAIN), registry.clone()),
            ),
            (
                "echo.localhost".into(),
                ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(TestService)),
            ),
        ]));
        Ok(Self {
            router,
            registry,
            metrics,
        })
    }

    fn assert_rejections(&self, reason: &str, count: usize) -> TestResult {
        let mut root = prometheus_client::registry::Registry::default();
        self.metrics
            .register(root.sub_registry_with_prefix("lonewolf"));
        let mut samples = String::new();
        prometheus_client::encoding::text::encode(&mut samples, &root)?;
        let prefix =
            format!(r#"lonewolf_component_admission_rejections_total{{reason="{reason}"}} "#);
        let sample = samples.lines().find(|line| line.starts_with(&prefix));
        let expected = (count > 0).then(|| format!("{prefix}{count}"));
        assert_eq!(sample, expected.as_deref(), "{samples}");
        Ok(())
    }
}

#[test]
fn route_to_component_enqueues_unchanged_stanzas_for_domain_and_localpart_targets() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        for contact in COMPONENT_CONTACTS {
            handle.route_to_component(parse_stanza(&format!(
                "<presence from='alice@localhost' to='{contact}' type='subscribe' id='request'/>"
            )).await?)?;
            let queued = link.try_next().ok_or("queued subscription")?;
            let view = queued.resolve()?;
            assert_eq!(view.from()?.ok_or("sender")?.as_str(), "alice@localhost");
            assert_eq!(view.to()?.ok_or("recipient")?.as_str(), contact);
            assert_eq!(
                view.stanza_type(),
                StanzaType::Presence(PresenceType::Subscribe)
            );
            assert_eq!(view.id()?, Some("request"));
            assert!(link.try_next().is_none());
        }
        drop(link);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn route_to_component_rejects_extension_services_remote_domains_and_nonlocal_senders() -> TestResult
{
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        for (from, to) in [
            ("alice@localhost", "echo.localhost"),
            ("alice@localhost", "bot@echo.localhost"),
            ("alice@localhost", "remote.example.test"),
            ("alice@localhost", "bot@remote.example.test"),
            ("bob@remote.example.test", COMPONENT_CONTACTS[0]),
            ("bob@remote.example.test", COMPONENT_CONTACTS[1]),
        ] {
            let stanza = parse_stanza(&format!(
                "<presence from='{from}' to='{to}' type='subscribe'/>"
            ))
            .await?;
            assert_eq!(
                handle.route_to_component(stanza),
                Err(RouterError::InvalidTarget)
            );
        }
        assert!(link.try_next().is_none());
        fixture.assert_rejections("not_connected", 0)?;
        drop(link);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn component_bounce_answers_each_subscription_type_when_not_connected() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let mut attempts = 0;
        for contact in COMPONENT_CONTACTS {
            for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
                handle.route_to_component_or_bounce(parse_stanza(&format!(
                    "<presence from='alice@localhost' to='{contact}' type='{kind}' id='{kind}'/>"
                )).await?).await?;
                let entries = desk.take_queued();
                assert_eq!(entries.len(), 1);
                let error = entries[0].stanza.resolve()?;
                assert_eq!(error.from()?.ok_or("sender")?.as_str(), contact);
                assert_eq!(error.to()?.ok_or("recipient")?.as_str(), "alice@localhost");
                assert_eq!(error.id()?, Some(kind));
                assert_eq!(
                    error.stanza_type(),
                    StanzaType::Presence(PresenceType::Error)
                );
                let mut xml = String::new();
                error.write_xml(&mut xml)?;
                assert!(
                    xml.contains("<error type='wait'") || xml.contains(r#"<error type="wait""#),
                    "{xml}"
                );
                assert!(xml.contains("<remote-server-timeout"), "{xml}");
                assert!(xml.contains(NOT_CONNECTED_TEXT), "{xml}");
                attempts += 1;
                fixture.assert_rejections("not_connected", attempts)?;
            }
            for attribute in ["", " type='unavailable'", " type='probe'"] {
                handle
                    .route_to_component_or_bounce(
                        parse_stanza(&format!(
                            "<presence from='alice@localhost' to='{contact}'{attribute}/>"
                        ))
                        .await?,
                    )
                    .await?;
                assert!(desk.take_queued().is_empty());
                attempts += 1;
                fixture.assert_rejections("not_connected", attempts)?;
            }
        }
        drop(desk);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_error_reply_copies_only_serialized_parts() -> TestResult {
    run_test(retention_fixtures::assert_copies_only_serialized_parts(
        |padding| {
            format!(
                "<presence from='alice@localhost/desk' to='room@muc.localhost' type='subscribe' id='s'{padding}><status>hello</status></presence>"
            )
        },
        "hello",
        |allocator, source| {
            let condition = StanzaErrorCondition::RemoteServerTimeout;
            Ok(presence_error_reply(
                &source.resolve()?,
                allocator.clone(),
                condition,
                condition.default_text(),
            )?)
        },
    ))
}

#[test]
fn presence_error_reply_leaves_out_an_oversized_payload() -> TestResult {
    run_test(retention_fixtures::assert_leaves_out_an_oversized_payload(
        |text| {
            format!(
                "<presence from='alice@localhost/desk' to='room@muc.localhost' type='subscribe' id='s'><status>{text}</status></presence>"
            )
        },
        "<presence xmlns=\"jabber:client\" from=\"room@muc.localhost\" to=\"alice@localhost\" id=\"s\" type=\"error\"><error type=\"wait\"><remote-server-timeout xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">Not connected.</text></error></presence>",
        |source| {
            Ok(presence_error_reply(
                &source.resolve()?,
                GlobalChunkAllocator,
                StanzaErrorCondition::RemoteServerTimeout,
                lonewolf_xmpp::stanza::StanzaErrorText::Static("Not connected."),
            )?)
        },
    ))
}

#[test]
fn component_bounce_reports_resource_constraint_when_the_queue_is_full() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        for (index, contact) in COMPONENT_CONTACTS.into_iter().enumerate() {
            handle.route_to_component(
                parse_stanza(&format!(
                    "<presence from='alice@localhost' to='{contact}' type='probe' id='queued'/>"
                ))
                .await?,
            )?;
            handle.route_to_component_or_bounce(parse_stanza(&format!(
                "<presence from='alice@localhost' to='{contact}' type='subscribe' id='busy'/>"
            )).await?).await?;
            let entries = desk.take_queued();
            assert_eq!(entries.len(), 1);
            let error = entries[0].stanza.resolve()?;
            assert_eq!(error.from()?.ok_or("sender")?.as_str(), contact);
            assert_eq!(error.id()?, Some("busy"));
            assert_eq!(
                error.stanza_type(),
                StanzaType::Presence(PresenceType::Error)
            );
            let mut xml = String::new();
            error.write_xml(&mut xml)?;
            assert!(xml.contains("<resource-constraint"), "{xml}");
            let queued = link.try_next().ok_or("queued probe")?;
            assert_eq!(queued.resolve()?.id()?, Some("queued"));
            assert!(link.try_next().is_none());
            fixture.assert_rejections("queue_full", index + 1)?;
        }
        drop((link, desk));
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn stopped_component_registry_is_reported_as_offline() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, None);
        fixture.registry.stop();
        for (index, contact) in COMPONENT_CONTACTS.into_iter().enumerate() {
            let stanza = parse_stanza(&format!(
                "<presence from='alice@localhost' to='{contact}' type='subscribe'/>"
            ))
            .await?;
            assert_eq!(
                handle.route_to_component(stanza.clone()),
                Err(RouterError::Offline)
            );
            delivery.to_remote(stanza).await?;
            fixture.assert_rejections("stopped", (index + 1) * 2)?;
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn current_and_unavailable_presence_reach_component_contacts_without_federation() -> TestResult {
    run_test(async {
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let fixture = ComponentRouting::new(limit)?;
        let handle = fixture.router.handle();
        assert!(!handle.federation_enabled());
        let owner = account("alice@localhost")?;
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        for resource in [&desk, &phone] {
            resource
                .handle()
                .set_presence(
                    Some(0),
                    presence(resource.resource()).await?,
                    Some(unavailable_presence(resource.resource()).await?),
                )
                .await?;
        }
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        for contact in COMPONENT_CONTACTS {
            for kind in [PresenceType::Available, PresenceType::Unavailable] {
                match kind {
                    PresenceType::Available => {
                        handle
                            .route_current_presence(
                                &owner,
                                contact,
                                DeliveryScope::ComponentAware,
                                None,
                            )
                            .await?
                    }
                    _ => {
                        handle
                            .route_unavailable_presence(
                                &owner,
                                contact,
                                DeliveryScope::ComponentAware,
                                None,
                            )
                            .await?
                    }
                }
                let mut sources = Vec::new();
                while let Some(stanza) = link.try_next() {
                    let view = stanza.resolve()?;
                    assert_eq!(view.stanza_type(), StanzaType::Presence(kind));
                    assert_eq!(view.to()?.ok_or("recipient")?.as_str(), contact);
                    sources.push(view.from()?.ok_or("sender")?.as_str().to_owned());
                }
                sources.sort_unstable();
                assert_eq!(sources, ["alice@localhost/desk", "alice@localhost/phone"]);
            }
        }
        drop((desk, phone, link));
        fixture.router.shutdown().await?;
        Ok(())
    })
}

fn roster_jid(text: &str) -> Result<RosterJid, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let jid = Jid::parse_in(text, &mut arena)?;
    Ok(RosterJid::from(jid.resolve(&arena)?))
}

#[test]
fn broadcast_component_presence_reaches_only_component_subscribers() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN.saturating_add(1))?;
        let handle = fixture.router.handle();
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        let [gateway, server] = COMPONENT_CONTACTS;
        let subscribers = [
            roster_jid("bob@localhost")?,
            roster_jid(gateway)?,
            roster_jid("bob@remote.test")?,
            roster_jid(server)?,
        ];
        for (kind, attribute) in [
            (PresenceType::Available, ""),
            (PresenceType::Unavailable, "type='unavailable'"),
        ] {
            let source = parse_stanza(&format!("<presence from='alice@localhost/desk' id='notice' {attribute}><status>At the desk</status></presence>")).await?;
            handle.broadcast_component_presence(&source, &subscribers, None)?;
            for contact in [gateway, server] {
                let stanza = link.try_next().ok_or("component broadcast")?;
                let view = stanza.resolve()?;
                assert_eq!(view.stanza_type(), StanzaType::Presence(kind));
                assert_eq!(view.id()?, Some("notice"));
                assert_eq!(
                    view.from()?.ok_or("sender")?.as_str(),
                    "alice@localhost/desk"
                );
                assert_eq!(view.to()?.ok_or("recipient")?.as_str(), contact);
                assert_eq!(
                    view.child("status", "jabber:client")?
                        .ok_or("status")?
                        .text()?,
                    Some("At the desk")
                );
            }
            assert!(link.try_next().is_none());
        }
        for xml in [
            "<presence type='probe' from='alice@localhost/desk'/>",
            "<presence type='subscribe' from='alice@localhost/desk'/>",
            "<message from='alice@localhost/desk'><body>hello</body></message>",
        ] {
            let source = parse_stanza(xml).await?;
            assert_eq!(
                handle.broadcast_component_presence(&source, &subscribers, None),
                Err(RouterError::InvalidTarget)
            );
        }
        assert!(link.try_next().is_none());
        drop(link);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn broadcast_presence_skips_component_subscribers() -> TestResult {
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};

    run_test(async {
        let mut remote = RemoteFixture::new(AdmissionState::Link)?;
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let router = fixture.router.with_remote(remote.remote());
        let handle = router.handle();
        assert!(handle.federation_enabled());
        let mut link = fixture
            .registry
            .attach(COMPONENT_DOMAIN)
            .map_err(|_| "attach")?;
        let [gateway, server] = COMPONENT_CONTACTS;
        let subscribers = [roster_jid(gateway)?, roster_jid(server)?];
        let source = parse_stanza("<presence from='alice@localhost/desk'/>").await?;
        handle
            .broadcast_presence(&source, &subscribers, None, None)
            .await?;
        assert!(link.try_next().is_none());
        assert!(remote.receive()?.is_none());
        let mut root = prometheus_client::registry::Registry::default();
        remote
            .metrics()
            .register(root.sub_registry_with_prefix("lonewolf"));
        let mut samples = String::new();
        prometheus_client::encoding::text::encode(&mut samples, &root)?;
        assert!(
            !samples.lines().any(|sample| sample
                .starts_with("lonewolf_s2s_admission_rejections_total{reason=\"unsupported\"}")),
            "{samples}"
        );
        drop(link);
        remote.finish(Instant::now() + TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn relaying_a_stanza_with_too_many_declarations_to_a_peer_is_refused_before_the_link() -> TestResult
{
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};

    run_test(async {
        let mut remote = RemoteFixture::new(AdmissionState::Link)?;
        let router = Router::new(remote.hosts(), LocalRouter::new(GlobalChunkAllocator))
            .with_remote(remote.remote());
        let handle = router.handle();
        for (count, admitted) in [(62, false), (60, true)] {
            let declarations = retention_fixtures::declarations(count);
            let stanza = parse_stanza(&format!(
                "<message from='alice@example.com/desk' to='bob@remote.test/phone' type='chat'{declarations}><body>x</body></message>"
            ))
            .await?;
            let result = handle.route_remote(stanza);
            if admitted {
                assert!(result.is_ok(), "{count}");
                assert!(remote.receive()?.is_some(), "{count}");
            } else {
                assert_eq!(result, Err(RouterError::NamespaceLimit), "{count}");
                assert!(remote.receive()?.is_none(), "{count}");
            }
        }
        remote.finish(Instant::now() + TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn component_domain_lookup_distinguishes_components_from_services_and_hosts() -> TestResult {
    run_test(async {
        let fixture = ComponentRouting::new(NonZeroUsize::MIN)?;
        let handle = fixture.router.handle();
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, None);
        for (domain, expected) in [
            (COMPONENT_DOMAIN, true),
            ("echo.localhost", false),
            ("localhost", false),
            ("remote.example.test", false),
        ] {
            assert_eq!(handle.is_component_domain(domain), expected);
            assert_eq!(delivery.is_component_domain(domain), expected);
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn filtered_delivery_cannot_inherit_a_retired_session_admission() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let old = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        old.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let candidates = handle
            .message_targets(&owner, None, lonewolf_xmpp::stanza::MessageType::Chat)
            .await?;
        assert_eq!(candidates.len(), 1);
        let approved = [candidates[0].session];

        handle.retire_account(&owner).await?;
        old.wait_retired().await?;
        let replacement = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        replacement
            .handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        replacement.handle().tag(SessionTag::Carbons).await?;
        assert_eq!(old.full_jid(), replacement.full_jid());
        assert_ne!(approved[0], replacement.session_id());
        for (target, expected) in [
            ("alice@localhost", RouterError::NotFound),
            ("alice@localhost/desk", RouterError::Offline),
        ] {
            let stanza = parse_stanza(&format!("<message to='{target}' type='chat'/>")).await?;
            assert_eq!(
                handle
                    .route_addressed_message(stanza, None, Some(&approved))
                    .await,
                Err(expected)
            );
        }
        handle
            .copy_to_tagged_for(
                &owner,
                SessionTag::Carbons,
                &[],
                Some(&approved),
                None,
                Box::new(|_| panic!("copy builder ran without a checked session")),
            )
            .await?;
        assert!(old.take_queued().is_empty());
        assert!(replacement.take_queued().is_empty());
        drop((old, replacement));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn bare_chat_reports_the_highest_priority_session() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(3).ok_or("zero limit")?;
        let high = handle.register(&owner, Some("high"), limit).await?;
        let low = handle.register(&owner, Some("low"), limit).await?;
        let quiet = handle.register(&owner, Some("quiet"), limit).await?;
        for (registration, priority) in [(&high, 5), (&low, 1)] {
            registration
                .handle()
                .set_presence(
                    Some(priority),
                    presence(registration.resource()).await?,
                    None,
                )
                .await?;
        }
        for registration in [&high, &low, &quiet] {
            registration.take_queued();
        }
        let admitted = handle
            .route_message(
                parse_stanza("<message to='alice@localhost' type='chat' id='priority'/>").await?,
            )
            .await?;
        assert!(matches!(admitted, Admitted::One(_)));
        assert_eq!(admitted.as_slice(), [high.session_id()]);
        assert_eq!(
            receive_routed(&high).await?.resolve()?.id()?,
            Some("priority")
        );
        assert!(low.take_queued().is_empty());
        assert!(quiet.take_queued().is_empty());
        drop((high, low, quiet));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn bare_chat_ties_report_the_oldest_session() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let oldest = handle.register(&owner, Some("oldest"), limit).await?;
        let newest = handle.register(&owner, Some("newest"), limit).await?;
        assert!(oldest.session_id() < newest.session_id());
        for registration in [&oldest, &newest] {
            registration
                .handle()
                .set_presence(Some(1), presence(registration.resource()).await?, None)
                .await?;
        }
        oldest.take_queued();
        newest.take_queued();
        let admitted = handle
            .route_message(
                parse_stanza("<message to='alice@localhost' type='chat' id='tie'/>").await?,
            )
            .await?;
        assert!(matches!(admitted, Admitted::One(_)));
        assert_eq!(admitted.as_slice(), [oldest.session_id()]);
        assert_eq!(receive_routed(&oldest).await?.resolve()?.id()?, Some("tie"));
        assert!(newest.take_queued().is_empty());
        drop((oldest, newest));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_jid_messages_report_the_addressed_session() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        let admitted = handle
            .route_message(parse_stanza("<message to='alice@localhost/phone' id='full'/>").await?)
            .await?;
        assert!(matches!(admitted, Admitted::One(_)));
        assert_eq!(admitted.as_slice(), [phone.session_id()]);
        assert_eq!(receive_routed(&phone).await?.resolve()?.id()?, Some("full"));
        assert!(desk.take_queued().is_empty());
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn sparse_stanzas_are_copied_before_mailbox_delivery() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let desk = handle
            .register(&account("bob@localhost")?, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let sparse = retention_fixtures::redundant(REMOTE_CHAT, GlobalChunkAllocator).await?;
        handle.route_full(sparse.clone()).await?;
        let queued = receive_routed(&desk).await?;
        assert!(queued.reserved_bytes() <= sparse.reserved_bytes() / 4);
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn mailboxes_bound_the_storage_their_dense_stanzas_retain() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let desk = handle
            .register(&account("bob@localhost")?, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let dense = retention_fixtures::dense(REMOTE_CHAT, GlobalChunkAllocator).await?;
        let mut accepted = 0;
        let outcome = loop {
            match handle.route_full(dense.clone()).await {
                Ok(()) => accepted += 1,
                Err(error) => break error,
            }
            assert!(accepted < 64);
        };
        assert_eq!(outcome, RouterError::Busy);
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Refused),
            1
        );
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            0
        );
        assert!(accepted >= 1);
        let charge = crate::xml_stream::retained_charge(&dense);
        assert!(accepted * charge <= 4 * 1024 * 1024 + charge);
        drop(desk.take_queued());
        handle.route_full(dense).await?;
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn stored_session_presence_is_copied_into_a_right_sized_arena() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let sparse = retention_fixtures::redundant(
            "<presence from='alice@localhost/desk'>",
            GlobalChunkAllocator,
        )
        .await?;
        desk.handle()
            .set_presence(Some(0), sparse.clone(), None)
            .await?;
        let stored = handle.local.withdrawal_snapshot(&owner).await?;
        assert_eq!(stored.len(), 1);
        assert!(stored[0].reserved_bytes() <= sparse.reserved_bytes() / 4);
        let (mut before, mut after) = (String::new(), String::new());
        sparse.resolve()?.write_xml(&mut before)?;
        stored[0].resolve()?.write_xml(&mut after)?;
        assert_eq!(after, before);
        drop((stored, desk));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn storage_refusals_drop_presence_without_retiring_the_recipient() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::new(2).ok_or("limit")?)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let dense = retention_fixtures::dense(
            "<presence from='alice@localhost/phone' to='alice@localhost'>",
            GlobalChunkAllocator,
        )
        .await?;
        for _ in 0..4 {
            handle.route_presence(dense.clone()).await?;
        }
        assert!(desk.liveness().is_alive());
        let queued = desk.take_queued();
        assert!(!queued.is_empty() && queued.len() < 4, "{}", queued.len());
        assert!(handle.metrics().mailbox_rejections(MailboxOutcome::Dropped) > 0);
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Refused),
            0
        );
        drop((queued, desk));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_full_chat_reports_the_fallback_session() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let phone = handle
            .register(&owner, Some("phone"), NonZeroUsize::MIN)
            .await?;
        phone
            .handle()
            .set_presence(Some(0), presence("phone").await?, None)
            .await?;
        let admitted = handle
            .route_message(
                parse_stanza("<message to='alice@localhost/missing' type='chat' id='fallback'/>")
                    .await?,
            )
            .await?;
        assert!(matches!(admitted, Admitted::One(_)));
        assert_eq!(admitted.as_slice(), [phone.session_id()]);
        let delivered = receive_routed(&phone).await?;
        assert_eq!(delivered.resolve()?.id()?, Some("fallback"));
        assert_eq!(
            delivered.resolve()?.to()?.ok_or("missing target")?.as_str(),
            "alice@localhost/missing"
        );
        drop(phone);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn bare_headline_reports_every_eligible_session() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(4).ok_or("zero limit")?;
        let high = handle.register(&owner, Some("high"), limit).await?;
        let low = handle.register(&owner, Some("low"), limit).await?;
        let negative = handle.register(&owner, Some("negative"), limit).await?;
        let quiet = handle.register(&owner, Some("quiet"), limit).await?;
        for (registration, priority) in [(&high, 5), (&low, 0), (&negative, -1)] {
            registration
                .handle()
                .set_presence(
                    Some(priority),
                    presence(registration.resource()).await?,
                    None,
                )
                .await?;
        }
        for registration in [&high, &low, &negative, &quiet] {
            registration.take_queued();
        }
        let admitted = handle
            .route_message(
                parse_stanza("<message to='alice@localhost' type='headline' id='many'/>").await?,
            )
            .await?;
        assert!(matches!(admitted, Admitted::Many(_)));
        assert!(
            admitted.as_slice() == [high.session_id(), low.session_id()]
                || admitted.as_slice() == [low.session_id(), high.session_id()]
        );
        for registration in [&high, &low] {
            assert_eq!(
                receive_routed(registration).await?.resolve()?.id()?,
                Some("many")
            );
        }
        assert!(negative.take_queued().is_empty());
        assert!(quiet.take_queued().is_empty());
        low.handle()
            .set_presence(None, unavailable_presence("low").await?, None)
            .await?;
        for registration in [&high, &low, &negative, &quiet] {
            registration.take_queued();
        }
        let admitted = handle
            .route_message(
                parse_stanza("<message to='alice@localhost' type='headline' id='one'/>").await?,
            )
            .await?;
        assert!(matches!(admitted, Admitted::One(_)));
        assert_eq!(admitted.as_slice(), [high.session_id()]);
        assert_eq!(receive_routed(&high).await?.resolve()?.id()?, Some("one"));
        for registration in [&low, &negative, &quiet] {
            assert!(registration.take_queued().is_empty());
        }
        drop((high, low, negative, quiet));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_errors_keep_exact_and_available_audiences_and_presence_state() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(3).ok_or("zero limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        let tablet = handle.register(&alice, Some("tablet"), limit).await?;
        for (resource, priority) in [(&phone, -1), (&tablet, 5)] {
            resource
                .handle()
                .set_presence(
                    Some(priority),
                    identified_presence(resource.resource(), resource.resource()).await?,
                    Some(unavailable_presence(resource.resource()).await?),
                )
                .await?;
        }
        phone.take_queued();
        for resource in [&desk, &phone, &tablet] {
            directed_grant(resource, "bob@localhost/desk", true).await?;
        }
        let full = parse_stanza("<presence from='bob@localhost/desk' to='alice@localhost/desk' type='error' id='full'><priority>127</priority><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>").await?;
        handle.route_presence_error(full).await?;
        assert_eq!(receive_routed(&desk).await?.resolve()?.id()?, Some("full"));
        assert!(phone.take_queued().is_empty());
        assert!(tablet.take_queued().is_empty());
        let bare = parse_stanza("<presence from='bob@localhost/desk' to='alice@localhost' type='error' id='bare'><priority>127</priority><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>").await?;
        assert_eq!(
            handle.route_presence(bare.clone()).await,
            Err(RouterError::InvalidTarget)
        );
        handle.route_presence_error(bare).await?;
        assert!(desk.take_queued().is_empty());
        for resource in [&phone, &tablet] {
            assert_eq!(
                receive_routed(resource).await?.resolve()?.id()?,
                Some("bare")
            );
        }
        let snapshots = handle.local.presence_snapshot(&alice).await?;
        assert_eq!(snapshots.len(), 2);
        let mut ids = [
            snapshots[0].stanza.resolve()?.id()?,
            snapshots[1].stanza.resolve()?.id()?,
        ];
        ids.sort();
        assert_eq!(ids, [Some("phone"), Some("tablet")]);
        for resource in [&desk, &phone, &tablet] {
            assert!(has_grant(&handle, &alice, resource.resource(), "bob@localhost/desk").await?);
        }
        handle
            .route_message(stanza("alice@localhost").await?)
            .await?;
        receive_routed(&tablet).await?;
        assert!(phone.take_queued().is_empty());
        drop(tablet);
        assert_eq!(
            handle.route_message(stanza("alice@localhost").await?).await,
            Err(RouterError::Offline)
        );
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn addressed_presence_error_admits_the_selected_available_sessions() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let bob = account("bob@localhost")?;
        let limit = NonZeroUsize::new(4).ok_or("zero limit")?;
        let source = handle.register(&bob, Some("home"), limit).await?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        let tablet = handle.register(&alice, Some("tablet"), limit).await?;
        let quiet = handle.register(&alice, Some("quiet"), limit).await?;
        let selected = [
            desk.handle().session_id(),
            phone.handle().session_id(),
            quiet.handle().session_id(),
        ];
        drop(desk);
        let replacement = handle.register(&alice, Some("desk"), limit).await?;
        for resource in [&phone, &tablet, &replacement] {
            resource
                .handle()
                .set_presence(Some(-1), presence(resource.resource()).await?, None)
                .await?;
        }
        for resource in [&phone, &tablet, &replacement] {
            resource.take_queued();
        }
        let notice = parse_stanza(
            "<presence from='bob@localhost/home' to='alice@localhost' type='error' id='status'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>",
        ).await?;
        handle
            .local
            .deliver_presence_error_guarded(notice, Some(source.liveness()), Some(&selected))
            .await?;

        let queued = phone.take_queued();
        assert_eq!(queued.len(), 1);
        let view = queued[0].stanza.resolve()?;
        assert_eq!(
            view.stanza_type(),
            StanzaType::Presence(PresenceType::Error)
        );
        assert_eq!(view.id()?, Some("status"));
        assert_eq!(view.to()?.map(|to| to.as_str()), Some("alice@localhost"));
        for resource in [&tablet, &quiet, &replacement] {
            assert!(resource.take_queued().is_empty());
        }
        drop((source, phone, tablet, quiet, replacement));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_errors_use_bounded_mailboxes_and_never_retire_the_recipient() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let bob = handle
            .register(&account("bob@localhost")?, Some("desk"), NonZeroUsize::MIN)
            .await?;
        for _ in 0..PLAIN_ENTRIES {
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await?;
        }
        let full = parse_stanza(
            "<presence from='bob@localhost/desk' to='alice@localhost/desk' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>",
        )
        .await?;
        assert_eq!(
            handle.route_presence_error(full.clone()).await,
            Err(RouterError::Busy)
        );
        assert!(desk.liveness().is_alive());
        let bare =
            parse_stanza("<presence from='bob@localhost/desk' to='alice@localhost' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>")
                .await?;
        for _ in 0..4 {
            handle.route_presence_error(bare.clone()).await?;
        }
        assert!(desk.liveness().is_alive());
        assert_eq!(desk.take_queued().len(), PLAIN_ENTRIES);
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            4
        );
        handle.route_presence_error(full).await?;
        let delivered = receive_routed(&desk).await?;
        assert_eq!(
            delivered.resolve()?.stanza_type(),
            StanzaType::Presence(lonewolf_xmpp::stanza::PresenceType::Error)
        );
        assert!(bob.take_queued().is_empty());
        drop((desk, bob));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn subscription_presence_preserves_addresses_order_and_the_available_account_audience() -> TestResult
{
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(3).ok_or("zero limit")?;
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        let quiet = handle.register(&owner, Some("quiet"), limit).await?;
        for (resource, priority) in [(&desk, 1), (&phone, -1)] {
            resource
                .handle()
                .set_presence(Some(priority), presence(resource.resource()).await?, None)
                .await?;
        }
        let update = receive_routed(&desk).await?;
        assert_eq!(
            update.resolve()?.stanza_type(),
            StanzaType::Presence(lonewolf_xmpp::stanza::PresenceType::Available)
        );
        assert_eq!(
            update
                .resolve()?
                .from()?
                .ok_or("missing presence sender")?
                .as_str(),
            "alice@localhost/phone"
        );
        assert!(phone.take_queued().is_empty());
        let mut expected = Vec::new();
        for target in [
            "alice@localhost",
            "alice@localhost/desk",
            "alice@localhost/absent",
        ] {
            for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
                for n in 0..3 {
                    let stanza = parse_stanza(&format!("<presence type='{kind}' from='room@muc.localhost/member' to='{target}' id='{kind}-{n}'><x xmlns='urn:test:subscription'>{n}</x></presence>")).await?;
                    if target.contains('/') {
                        assert_eq!(
                            handle.route_presence(stanza.clone()).await,
                            Err(RouterError::InvalidTarget)
                        );
                    }
                    let mut xml = String::new();
                    stanza.resolve()?.write_xml(&mut xml)?;
                    expected.push(xml);
                    handle.route_subscription_presence(stanza).await?;
                }
            }
        }
        for resource in [&desk, &phone] {
            for expected in &expected {
                let mut actual = String::new();
                receive_routed(resource)
                    .await?
                    .resolve()?
                    .write_xml(&mut actual)?;
                assert_eq!(&actual, expected);
            }
            assert!(resource.take_queued().is_empty());
        }
        assert!(quiet.take_queued().is_empty());
        assert_eq!(handle.metrics().sessions(), 3);
        for outcome in crate::router::metrics::MessageOutcome::ALL {
            assert_eq!(handle.metrics().messages(outcome), 0);
        }
        drop((desk, phone, quiet));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn subscription_presence_validates_kinds_and_targets_without_relaxing_ordinary_presence()
-> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        for xml in [
            "<presence from='muc.localhost' to='alice@localhost/desk'/>",
            "<presence type='unavailable' from='muc.localhost' to='alice@localhost'/>",
            "<presence type='probe' from='muc.localhost' to='alice@localhost'/>",
            "<presence type='error' from='muc.localhost' to='alice@localhost'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>",
            "<message from='muc.localhost' to='alice@localhost'/>",
            "<iq type='get' id='not-presence' from='muc.localhost' to='alice@localhost'><query xmlns='urn:test'/></iq>",
            "<presence type='subscribe' from='muc.localhost'/>",
            "<presence type='subscribe' from='muc.localhost' to='localhost'/>",
            "<presence type='subscribe' from='muc.localhost' to='localhost/server'/>",
        ] {
            assert_eq!(
                handle
                    .route_subscription_presence(parse_stanza(xml).await?)
                    .await,
                Err(RouterError::InvalidTarget)
            );
        }
        for target in [
            "alice@remote.test",
            "alice@remote.test/desk",
            "remote.test",
            "room@muc.localhost",
        ] {
            let stanza = parse_stanza(&format!(
                "<presence type='subscribe' from='muc.localhost' to='{target}'/>"
            ))
            .await?;
            assert_eq!(
                handle.route_subscription_presence(stanza).await,
                Err(RouterError::RemoteUnsupported)
            );
        }
        let quiet = handle
            .register(
                &account("quiet@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        for target in [
            "absent@localhost",
            "absent@localhost/desk",
            "quiet@localhost",
            "quiet@localhost/desk",
        ] {
            for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
                let stanza = parse_stanza(&format!(
                    "<presence type='{kind}' from='muc.localhost' to='{target}'/>"
                ))
                .await?;
                assert_eq!(
                    handle.route_subscription_presence(stanza).await,
                    Err(RouterError::NotFound)
                );
            }
        }
        assert!(quiet.take_queued().is_empty());
        drop(quiet);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn subscription_presence_for_a_full_queue_is_dropped_and_still_reaches_healthy_siblings()
-> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let full = handle.register(&owner, Some("full"), limit).await?;
        let healthy = handle.register(&owner, Some("healthy"), limit).await?;
        for resource in [&full, &healthy] {
            resource
                .handle()
                .set_presence(Some(0), presence(resource.resource()).await?, None)
                .await?;
        }
        let update = receive_routed(&full).await?;
        assert_eq!(
            update.resolve()?.stanza_type(),
            StanzaType::Presence(lonewolf_xmpp::stanza::PresenceType::Available)
        );
        assert_eq!(
            update
                .resolve()?
                .from()?
                .ok_or("missing presence sender")?
                .as_str(),
            "alice@localhost/healthy"
        );
        assert!(healthy.take_queued().is_empty());
        for n in 0..PLAIN_ENTRIES {
            handle
                .route_full(
                    parse_stanza(&format!(
                        "<message to='alice@localhost/full' id='queued-{n}'/>"
                    ))
                    .await?,
                )
                .await?;
        }
        let subscription = parse_stanza("<presence type='subscribe' from='room@muc.localhost/member' to='alice@localhost/missing' id='fanout'><x xmlns='urn:test:subscription'>preserved</x></presence>").await?;
        let mut expected = String::new();
        subscription.resolve()?.write_xml(&mut expected)?;
        handle
            .route_subscription_presence(subscription.clone())
            .await?;
        assert!(full.liveness().is_alive());
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        let queued = full.take_queued();
        assert_eq!(queued.len(), PLAIN_ENTRIES);
        for (n, entry) in queued.into_iter().enumerate() {
            assert_eq!(
                entry.stanza.resolve()?.id()?,
                Some(format!("queued-{n}").as_str())
            );
        }
        let mut actual = String::new();
        receive_routed(&healthy)
            .await?
            .resolve()?
            .write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        assert_eq!(handle.metrics().sessions(), 2);
        for outcome in crate::router::metrics::MessageOutcome::ALL {
            assert_eq!(handle.metrics().messages(outcome), 0);
        }
        drop((full, healthy));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn absent_account_message_targets_distinguish_offline_from_missing_resources() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        for (to, kind, expected) in [
            ("alice@localhost", "normal", RouterError::Offline),
            ("alice@localhost", "chat", RouterError::Offline),
            ("alice@localhost", "headline", RouterError::Offline),
            ("alice@localhost/missing", "normal", RouterError::NotFound),
            ("alice@localhost/missing", "chat", RouterError::Offline),
            ("alice@localhost/missing", "headline", RouterError::NotFound),
            ("localhost", "normal", RouterError::NotFound),
        ] {
            let stanza = parse_stanza(&format!("<message to='{to}' type='{kind}'/>")).await?;
            assert_eq!(
                handle.route_message(stanza).await,
                Err(expected),
                "{to} {kind}"
            );
        }
        let error = parse_stanza("<message to='alice@localhost/missing' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>").await?;
        assert_eq!(
            handle.route_message(error).await,
            Err(RouterError::NotFound)
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unavailable_and_negative_siblings_keep_full_normal_targets_missing() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let resource = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        for priority in [None, Some(-1)] {
            resource
                .handle()
                .set_presence(
                    priority,
                    presence("desk").await?,
                    Some(unavailable_presence("desk").await?),
                )
                .await?;
            for (to, kind, expected) in [
                ("alice@localhost", "normal", RouterError::Offline),
                ("alice@localhost", "chat", RouterError::Offline),
                ("alice@localhost", "headline", RouterError::Offline),
                ("alice@localhost/missing", "normal", RouterError::NotFound),
                ("alice@localhost/missing", "chat", RouterError::Offline),
                ("alice@localhost/missing", "headline", RouterError::NotFound),
                (
                    "alice@localhost/missing",
                    "groupchat",
                    RouterError::NotFound,
                ),
            ] {
                let stanza = parse_stanza(&format!("<message to='{to}' type='{kind}'/>")).await?;
                assert_eq!(handle.route_message(stanza).await, Err(expected));
            }
            assert!(resource.take_queued().is_empty());
        }
        drop(resource);
        assert_eq!(
            handle.route_message(stanza("alice@localhost").await?).await,
            Err(RouterError::Offline)
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn missing_normal_resource_does_not_fall_back_to_an_eligible_sibling() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let resource = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        resource
            .handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        assert_eq!(
            handle
                .route_message(stanza("alice@localhost/missing").await?)
                .await,
            Err(RouterError::NotFound)
        );
        let chat = parse_stanza("<message to='alice@localhost/missing' type='chat'/>").await?;
        handle.route_message(chat).await?;
        assert_eq!(
            receive_routed(&resource)
                .await?
                .resolve()?
                .to()?
                .ok_or("missing target")?
                .as_str(),
            "alice@localhost/missing"
        );
        drop(resource);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn stored_message_release_follows_the_selected_bare_recipient() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("bob@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        for (resource, priority) in [(&phone, 1), (&desk, 0)] {
            resource
                .handle()
                .set_presence(
                    Some(priority),
                    parse_stanza(&format!(
                        "<presence from='bob@localhost/{}'/>",
                        resource.resource()
                    ))
                    .await?,
                    None,
                )
                .await?;
        }
        phone.take_queued();
        desk.take_queued();
        let sequence = OfflineSequence::new(7);
        handle
            .route_stored_message(
                stanza("bob@localhost").await?,
                StoredRelease {
                    handler: Arc::new(Offline::new(Default::default())),
                    sequence,
                },
            )
            .await?;
        let delivered = phone.recv().await.ok_or("missing stored delivery")?;
        assert_eq!(
            delivered.release.as_ref().map(|release| release.sequence),
            Some(sequence)
        );
        assert!(phone.take_queued().is_empty());
        assert!(desk.take_queued().is_empty());
        drop((phone, desk));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn chat_fallback_keeps_the_release_after_a_missing_full_target() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("bob@localhost")?;
        let phone = handle
            .register(&owner, Some("phone"), NonZeroUsize::MIN)
            .await?;
        phone
            .handle()
            .set_presence(
                Some(0),
                parse_stanza("<presence from='bob@localhost/phone'/>").await?,
                None,
            )
            .await?;
        let sequence = OfflineSequence::new(9);
        handle
            .route_stored_message(
                parse_stanza("<message to='bob@localhost/missing' type='chat'/>").await?,
                StoredRelease {
                    handler: Arc::new(Offline::new(Default::default())),
                    sequence,
                },
            )
            .await?;
        let delivered = phone.recv().await.ok_or("missing stored delivery")?;
        assert_eq!(
            delivered.release.as_ref().map(|release| release.sequence),
            Some(sequence)
        );
        assert_eq!(
            delivered
                .stanza
                .resolve()?
                .to()?
                .ok_or("missing target")?
                .as_str(),
            "bob@localhost/missing"
        );
        assert!(phone.take_queued().is_empty());
        drop(phone);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_eligible_mailboxes_remain_busy_instead_of_offline() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let resource = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        resource
            .handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        for _ in 0..PLAIN_ENTRIES {
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await?;
        }
        for kind in ["normal", "chat", "headline"] {
            let stanza =
                parse_stanza(&format!("<message to='alice@localhost' type='{kind}'/>")).await?;
            assert_eq!(handle.route_message(stanza).await, Err(RouterError::Busy));
        }
        assert_eq!(
            handle
                .route_message(stanza("alice@localhost/missing").await?)
                .await,
            Err(RouterError::NotFound)
        );
        drop(resource);
        router.shutdown().await?;
        Ok(())
    })
}

fn setup() -> Result<Router<GlobalChunkAllocator>, Box<dyn Error>> {
    setup_with_mailbox(MailboxBudget::PRODUCTION)
}

fn setup_with_mailbox(
    budget: MailboxBudget,
) -> Result<Router<GlobalChunkAllocator>, Box<dyn Error>> {
    let config = Config::default();
    let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
    Ok(Router::new(
        hosts,
        LocalRouter::new(GlobalChunkAllocator).with_mailbox_budget(budget),
    ))
}

fn account(value: &str) -> Result<AccountKey, Box<dyn Error>> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn fill_queue(
    handle: &RouterHandle<GlobalChunkAllocator>,
    target: &Registration<GlobalChunkAllocator>,
) -> TestResult {
    for _ in 0..PLAIN_ENTRIES {
        handle.route_full(stanza(&target.full_jid()).await?).await?;
    }
    target.handle().tag(SessionTag::Interested).await?;
    let account = target.account().clone();
    for n in PLAIN_ENTRIES..QUEUE_ENTRIES {
        let id = format!("fill-{n}");
        handle
            .route_to_tagged(&account, SessionTag::Interested, move |to| {
                roster_push(to, &id)
            })
            .await?;
    }
    Ok(())
}

async fn parse_stanza(xml: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' version='1.0'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: STANZA_BYTES,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(RoutedStanza::from_parsed(parsed)),
        _ => Err("expected a stanza".into()),
    }
}

async fn stanza(to: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    parse_stanza(&format!("<message to='{to}'><body>Hello</body></message>")).await
}

async fn presence(resource: &str) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    parse_stanza(&format!("<presence from='alice@localhost/{resource}'/>")).await
}

async fn identified_presence(
    resource: &str,
    id: &str,
) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    parse_stanza(&format!(
        "<presence from='alice@localhost/{resource}' id='{id}'/>"
    ))
    .await
}

async fn unavailable_presence(
    resource: &str,
) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    parse_stanza(&format!(
        "<presence from='alice@localhost/{resource}' type='unavailable'/>"
    ))
    .await
}

async fn receive_routed(
    registration: &Registration<GlobalChunkAllocator>,
) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    registration
        .recv()
        .await
        .map(|entry| entry.stanza)
        .ok_or_else(|| "closed resource mailbox".into())
}

fn roster_push(to: &str, id: &str) -> TestRosterPush {
    let mut arena = Arena::try_new(ArenaConfig::default()).map_err(|_| RouterError::Unavailable)?;
    let item = Element::builder_in("item", "jabber:iq:roster", &mut arena)
        .map_err(|_| RouterError::Unavailable)?
        .attribute("jid", "", "bob@localhost")
        .map_err(|_| RouterError::Unavailable)?
        .build()
        .map_err(|_| RouterError::Unavailable)?;
    let query = Element::builder_in("query", "jabber:iq:roster", &mut arena)
        .map_err(|_| RouterError::Unavailable)?
        .child(item)
        .map_err(|_| RouterError::Unavailable)?
        .build()
        .map_err(|_| RouterError::Unavailable)?;
    let to = Jid::parse_in(to, &mut arena).map_err(|_| RouterError::InvalidTarget)?;
    let stanza = Stanza::builder_in(
        StanzaType::Iq(IqType::Set),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some(id))
    .map_err(|_| RouterError::Unavailable)?
    .to(Some(to))
    .map_err(|_| RouterError::Unavailable)?
    .child(query)
    .map_err(|_| RouterError::Unavailable)?
    .build()
    .map_err(|_| RouterError::Unavailable)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

fn roster_pushes() -> impl FnMut(&str) -> TestRosterPush + Send {
    let mut next_id = 0;
    move |to| {
        let id = format!("push-{next_id}");
        next_id += 1;
        roster_push(to, &id)
    }
}

#[test]
fn registration_uses_one_account_shard_across_handles() -> TestResult {
    run_test(async {
        let router = setup()?;
        let alice = account("alice@localhost")?;
        let first = router.handle();
        let second = router.handle();
        let desk = first
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        assert_eq!(desk.full_jid(), "alice@localhost/desk");

        assert!(matches!(
            second
                .register(&alice, Some("phone"), NonZeroUsize::MIN)
                .await,
            Err(RouterError::ResourceLimit)
        ));

        let duplicate = second
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        assert_ne!(duplicate.resource(), "desk");
        assert!(duplicate.full_jid().starts_with("alice@localhost/"));

        assert!(matches!(
            first
                .register(&alice, None, NonZeroUsize::new(2).unwrap())
                .await,
            Err(RouterError::ResourceLimit)
        ));

        drop(desk);
        let reused = second
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        assert_eq!(reused.resource(), "desk");
        drop(duplicate);
        drop(reused);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn retiring_an_account_ends_every_session_and_frees_its_resources() -> TestResult {
    run_test(async {
        let router = setup()?;
        let alice = account("alice@localhost")?;
        let bob = account("bob@localhost")?;
        let handle = router.handle();
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::new(2).unwrap())
            .await?;
        let bob_desk = handle
            .register(&bob, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        desk.handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;

        handle.retire_account(&alice).await?;
        let retired = desk.wait_retired().await?;
        assert_eq!(retired.cause, RetireCause::AccountDeleted);
        assert!(retired.unavailable.is_some());
        let retired = phone.wait_retired().await?;
        assert_eq!(retired.cause, RetireCause::AccountDeleted);
        assert!(retired.unavailable.is_none());
        assert!(desk.recv().await.is_none());
        assert!(phone.recv().await.is_none());
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await,
            Err(RouterError::NotFound)
        ));
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 1);
        assert!(desk.end_presence().await?.unavailable.is_some());
        desk.finish_presence().await?;
        assert!(handle.local.withdrawal_snapshot(&alice).await?.is_empty());

        handle
            .route_full(stanza("bob@localhost/desk").await?)
            .await?;
        receive_routed(&bob_desk).await?;
        let replacement = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        assert_eq!(replacement.resource(), "desk");
        handle.retire_account(&alice).await?;
        handle.retire_account(&account("carol@localhost")?).await?;
        drop(replacement);
        drop(desk);
        drop(phone);
        drop(bob_desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn resource_validation_uses_router_allocator() -> TestResult {
    run_test(async {
        let pool = Arc::new(PooledChunkAllocator::try_new(PoolConfig {
            total_bytes: NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
            shards_per_bucket: NonZeroUsize::MIN,
        })?);
        let config = Config::default();
        let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
        let local = LocalRouter::new(Arc::clone(&pool));
        let router = Router::new(hosts, local);
        let before = pool.stats().buckets[0].allocation_count;
        let alice = account("alice@localhost")?;
        let registration = router
            .handle()
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        assert_eq!(registration.resource(), "desk");
        assert_eq!(pool.stats().buckets[0].allocation_count, before + 1);
        drop(registration);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn generated_resources_are_unique_random_identifiers() -> TestResult {
    run_test(async {
        let router = setup()?;
        let alice = account("alice@localhost")?;
        let handle = router.handle();
        let first = handle
            .register(&alice, None, NonZeroUsize::new(2).unwrap())
            .await?;
        let second = handle
            .register(&alice, None, NonZeroUsize::new(2).unwrap())
            .await?;
        assert_ne!(first.resource(), second.resource());
        for resource in [first.resource(), second.resource()] {
            assert_eq!(resource.len(), 35);
            assert!(resource.starts_with("lw-"));
            assert!(resource[3..].bytes().all(|byte| byte.is_ascii_hexdigit()));
        }
        drop(first);
        drop(second);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn concurrent_registration_on_different_workers_is_atomic() -> TestResult {
    run_test(async {
        let two = NonZeroUsize::MIN.saturating_add(1);
        let dispatcher = match CoreDispatcher::new(two, two) {
            Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
                CoreDispatcher::new(NonZeroUsize::MIN, two)?
            }
            result => result?,
        };
        let router = setup()?;
        let workers = dispatcher.handle();
        let alice = account("alice@localhost")?;
        let first_router = router.handle();
        let first_account = alice.clone();
        let first = workers
            .dispatch_at(0, move |_| async move {
                first_router
                    .register(&first_account, Some("desk"), NonZeroUsize::MIN)
                    .await
            })
            .await?;
        let second_router = router.handle();
        let second = workers
            .dispatch_at(workers.worker_count() - 1, move |_| async move {
                second_router
                    .register(&alice, Some("desk"), NonZeroUsize::MIN)
                    .await
            })
            .await?;
        let first = first.await?;
        let second = second.await?;
        assert_eq!(first.is_ok() as u8 + second.is_ok() as u8, 1);
        assert!(matches!(first, Ok(_) | Err(RouterError::ResourceLimit)));
        assert!(matches!(second, Ok(_) | Err(RouterError::ResourceLimit)));

        router.shutdown().await?;
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn exact_delivery_respects_mailbox_capacity_and_lease() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let registration = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        for _ in 0..PLAIN_ENTRIES {
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await?;
        }
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await,
            Err(RouterError::Busy)
        ));
        assert_eq!(
            receive_routed(&registration).await?.resolve()?.kind(),
            StanzaKind::Message
        );
        handle
            .route_full(stanza("alice@localhost/desk").await?)
            .await?;
        drop(registration);
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await,
            Err(RouterError::NotFound)
        ));

        router.shutdown().await?;
        Ok(())
    })
}

fn copy_stanzas(
    targets: &[&str],
) -> Result<Vec<RoutedStanza<GlobalChunkAllocator>>, DeliveryError> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut stanzas = Vec::with_capacity(targets.len());
    for target in targets {
        let to = Jid::parse_in(target, &mut arena)?;
        stanzas.push(
            Stanza::builder_in(
                StanzaType::Message(lonewolf_xmpp::stanza::MessageType::Chat),
                StanzaNamespace::Client,
                &mut arena,
            )
            .to(Some(to))?
            .id(Some(target))?
            .build()?,
        );
    }
    Ok(RoutedStanza::from_parts_shared(stanzas, arena))
}

#[test]
fn copies_reach_tagged_sessions_except_holders() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::MIN.saturating_add(3);
        let tablet = handle.register(&owner, Some("tablet"), limit).await?;
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        let quiet = handle.register(&owner, Some("quiet"), limit).await?;
        for registration in [&tablet, &desk, &phone] {
            registration.handle().tag(SessionTag::Carbons).await?;
        }
        let mut calls = 0;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[phone.session_id()],
                Box::new(|targets| {
                    calls += 1;
                    assert_eq!(targets, ["alice@localhost/desk", "alice@localhost/tablet"]);
                    copy_stanzas(targets)
                }),
            )
            .await?;
        assert_eq!(calls, 1);
        for registration in [&desk, &tablet] {
            let queued = registration.take_queued();
            assert_eq!(queued.len(), 1);
            let stanza = queued[0].stanza.resolve()?;
            assert_eq!(
                stanza.to()?.ok_or("missing target")?.as_str(),
                registration.full_jid()
            );
            assert_eq!(stanza.id()?, Some(registration.full_jid().as_str()));
            assert!(queued[0].release.is_none());
        }
        assert!(phone.take_queued().is_empty());
        assert!(quiet.take_queued().is_empty());
        drop((tablet, desk, phone, quiet));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_mailboxes_drop_copies_without_retiring_the_target() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        for registration in [&desk, &phone] {
            registration.handle().tag(SessionTag::Carbons).await?;
        }
        let fill = stanza("alice@localhost/desk").await?;
        for _ in 0..PLAIN_ENTRIES {
            handle.route_full(fill.clone()).await?;
        }
        handle
            .copy_to_tagged(&owner, SessionTag::Carbons, &[], Box::new(copy_stanzas))
            .await?;
        assert!(desk.liveness().is_alive());
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        assert_eq!(desk.take_queued().len(), PLAIN_ENTRIES);
        assert!(handle.resource_match(&owner, "desk").await?.is_some());
        let queued = phone.take_queued();
        assert_eq!(queued.len(), 1);
        assert_eq!(
            queued[0].stanza.resolve()?.id()?,
            Some("alice@localhost/phone")
        );
        assert!(phone.liveness().is_alive());
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[derive(Clone, Copy, Debug)]
enum DroppableKind {
    CarbonsCopy,
    PresenceError,
    Subscribe,
    Subscribed,
    Unsubscribe,
    Unsubscribed,
    TaggedSubscribe,
    Available,
    StrangerUnavailable,
    DirectedUnavailable,
    DirectedWithdrawal,
    GeneratedUnavailable,
}

impl DroppableKind {
    const ALL: [Self; 12] = [
        Self::CarbonsCopy,
        Self::PresenceError,
        Self::Subscribe,
        Self::Subscribed,
        Self::Unsubscribe,
        Self::Unsubscribed,
        Self::TaggedSubscribe,
        Self::Available,
        Self::StrangerUnavailable,
        Self::DirectedUnavailable,
        Self::DirectedWithdrawal,
        Self::GeneratedUnavailable,
    ];

    async fn send(
        self,
        handle: &RouterHandle<GlobalChunkAllocator>,
        owner: &AccountKey,
        sender: &Registration<GlobalChunkAllocator>,
    ) -> Result<(), Box<dyn Error>> {
        let notice = async |kind: &str| {
            parse_stanza(&format!(
                "<presence type='{kind}' from='carol@remote.test' to='alice@localhost'/>"
            ))
            .await
        };
        match self {
            Self::CarbonsCopy => {
                handle
                    .copy_to_tagged(owner, SessionTag::Carbons, &[], Box::new(copy_stanzas))
                    .await?;
            }
            Self::PresenceError => {
                let error = parse_stanza("<presence from='carol@remote.test/x' to='alice@localhost' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>").await?;
                handle.route_presence_error(error).await?;
            }
            Self::Subscribe => {
                handle
                    .route_subscription_presence(notice("subscribe").await?)
                    .await?
            }
            Self::Subscribed => {
                handle
                    .route_subscription_presence(notice("subscribed").await?)
                    .await?
            }
            Self::Unsubscribe => {
                handle
                    .route_subscription_presence(notice("unsubscribe").await?)
                    .await?
            }
            Self::Unsubscribed => {
                handle
                    .route_subscription_presence(notice("unsubscribed").await?)
                    .await?
            }
            Self::TaggedSubscribe => {
                handle
                    .route_presence_to_tagged(SessionTag::Interested, notice("subscribe").await?)
                    .await?;
            }
            Self::Available => {
                let available =
                    parse_stanza("<presence from='carol@remote.test/x' to='alice@localhost'/>")
                        .await?;
                handle.route_presence(available).await?;
            }
            Self::StrangerUnavailable => {
                let unavailable = parse_stanza("<presence from='carol@remote.test/x' to='alice@localhost' type='unavailable'/>").await?;
                handle.route_presence(unavailable).await?;
            }
            Self::DirectedUnavailable => {
                let unavailable = parse_stanza(
                    "<presence from='bob@localhost/desk' to='alice@localhost' type='unavailable'/>",
                )
                .await?;
                sender
                    .handle()
                    .directed_presence(unavailable, false)
                    .await?;
            }
            Self::DirectedWithdrawal => {
                let source =
                    parse_stanza("<presence from='bob@localhost/desk' type='unavailable'/>")
                        .await?;
                handle
                    .send_directed(&source, ["alice@localhost"], None)
                    .await?;
            }
            Self::GeneratedUnavailable => {
                let unavailable = parse_stanza(
                    "<presence from='bob@localhost/desk' to='alice@localhost' type='unavailable'/>",
                )
                .await?;
                handle
                    .route_generated_presence(None, unavailable, None, None)
                    .await?;
            }
        }
        Ok(())
    }
}

#[test]
fn droppable_kinds_never_retire_a_resource_and_leave_headroom_for_own_unavailable_presence()
-> TestResult {
    run_test(async {
        for kind in DroppableKind::ALL {
            for queued_before in [2, PLAIN_ENTRIES] {
                let router = setup_with_mailbox(COUNTED_MAILBOX)?;
                let handle = router.handle();
                let owner = account("alice@localhost")?;
                let limit = NonZeroUsize::new(2).ok_or("limit")?;
                let desk = handle.register(&owner, Some("desk"), limit).await?;
                desk.handle().tag(SessionTag::Carbons).await?;
                desk.handle().tag(SessionTag::Interested).await?;
                desk.handle()
                    .set_presence(Some(0), presence("desk").await?, None)
                    .await?;
                let sender = handle
                    .register(&account("bob@localhost")?, Some("desk"), limit)
                    .await?;
                for n in 0..queued_before {
                    handle
                        .route_full(
                            parse_stanza(&format!(
                                "<message to='alice@localhost/desk' id='legit-{n}'/>"
                            ))
                            .await?,
                        )
                        .await?;
                }
                for _ in 0..200 {
                    kind.send(&handle, &owner, &sender).await?;
                }
                assert!(desk.liveness().is_alive(), "{kind:?} {queued_before}");
                assert_eq!(handle.metrics().sessions(), 2, "{kind:?}");
                assert!(
                    handle.metrics().mailbox_rejections(MailboxOutcome::Dropped) > 0,
                    "{kind:?} {queued_before}"
                );
                assert_eq!(
                    handle.metrics().mailbox_rejections(MailboxOutcome::Refused),
                    0,
                    "{kind:?} {queued_before}"
                );
                let unavailable = parse_stanza("<presence from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>").await?;
                let own = handle.route_presence(unavailable).await;
                let queued = desk.take_queued();
                for (n, entry) in queued.iter().take(queued_before).enumerate() {
                    assert_eq!(
                        entry.stanza.resolve()?.id()?,
                        Some(format!("legit-{n}").as_str()),
                        "{kind:?} {queued_before}"
                    );
                }
                own?;
                assert_eq!(queued.len(), PLAIN_ENTRIES + 1, "{kind:?}");
                assert!(desk.liveness().is_alive());
                drop((desk, sender));
                router.shutdown().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn plain_messages_stop_at_the_entry_headroom_without_retiring_and_leave_room_for_own_unavailable_presence()
-> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        for _ in 0..PLAIN_ENTRIES {
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await?;
        }
        assert_eq!(
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await,
            Err(RouterError::Busy)
        );
        let chat = parse_stanza("<message type='chat' to='alice@localhost'/>").await?;
        assert_eq!(handle.route_message(chat).await, Err(RouterError::Busy));
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Refused),
            2
        );
        assert!(desk.liveness().is_alive());
        let unavailable = parse_stanza(
            "<presence from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>",
        )
        .await?;
        handle.route_presence(unavailable).await?;
        assert!(desk.liveness().is_alive());
        assert_eq!(desk.take_queued().len(), PLAIN_ENTRIES + 1);
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn own_unavailable_presence_retires_a_resource_whose_queue_is_full() -> TestResult {
    run_test(async {
        for route in ["own_directed", "own_withdrawal", "broadcast"] {
            let router = setup_with_mailbox(COUNTED_MAILBOX)?;
            let handle = router.handle();
            let alice = account("alice@localhost")?;
            let limit = NonZeroUsize::new(2).ok_or("limit")?;
            let desk = handle.register(&alice, Some("desk"), limit).await?;
            let phone = handle.register(&alice, Some("phone"), limit).await?;
            for resource in [&desk, &phone] {
                resource
                    .handle()
                    .set_presence(Some(0), presence(resource.resource()).await?, None)
                    .await?;
            }
            fill_queue(&handle, &phone).await?;
            match route {
                "own_withdrawal" => {
                    let source =
                        parse_stanza("<presence from='alice@localhost/desk' type='unavailable'/>")
                            .await?;
                    handle
                        .send_directed(&source, ["alice@localhost"], None)
                        .await?;
                }
                "own_directed" => {
                    let unavailable = parse_stanza("<presence from='alice@localhost/desk' to='alice@localhost' type='unavailable'/>").await?;
                    desk.handle().directed_presence(unavailable, false).await?;
                }
                _ => {
                    let source =
                        parse_stanza("<presence from='alice@localhost/desk' type='unavailable'/>")
                            .await?;
                    handle
                        .broadcast_presence(
                            &source,
                            &[lonewolf_storage::roster::RosterJid::from(&alice)],
                            None,
                            None,
                        )
                        .await?;
                }
            }
            assert_eq!(
                phone.wait_retired().await?.cause,
                RetireCause::MailboxOverflow,
                "{route}"
            );
            assert!(desk.liveness().is_alive(), "{route}");
            drop((desk, phone));
            router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn a_contacts_unavailable_presence_never_retires_a_resource() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let bob = account("bob@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        let contact = handle.register(&bob, Some("desk"), limit).await?;
        for resource in [&desk, &phone] {
            resource
                .handle()
                .set_presence(Some(0), presence(resource.resource()).await?, None)
                .await?;
        }
        contact
            .handle()
            .set_presence(
                Some(0),
                parse_stanza("<presence from='bob@localhost/desk'/>").await?,
                None,
            )
            .await?;
        fill_queue(&handle, &phone).await?;
        handle
            .route_unavailable_presence(
                &bob,
                "alice@localhost",
                DeliveryScope::ComponentAware,
                None,
            )
            .await?;
        assert!(phone.liveness().is_alive());
        assert!(handle.resource_match(&alice, "phone").await?.is_some());
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        assert_eq!(phone.take_queued().len(), QUEUE_ENTRIES);
        assert!(desk.take_queued().iter().any(|entry| {
            entry.stanza.resolve().is_ok_and(|view| {
                view.stanza_type() == StanzaType::Presence(PresenceType::Unavailable)
            })
        }));
        drop((desk, phone, contact));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn an_unavailable_presence_without_a_sender_never_retires_a_resource() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        for resource in [&desk, &phone] {
            resource
                .handle()
                .set_presence(Some(0), presence(resource.resource()).await?, None)
                .await?;
        }
        fill_queue(&handle, &phone).await?;
        let unavailable =
            parse_stanza("<presence to='alice@localhost' type='unavailable'/>").await?;
        handle.route_presence(unavailable).await?;
        assert!(phone.liveness().is_alive());
        assert!(handle.resource_match(&alice, "phone").await?.is_some());
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        assert_eq!(phone.take_queued().len(), QUEUE_ENTRIES);
        assert!(desk.take_queued().iter().any(|entry| {
            entry.stanza.resolve().is_ok_and(|view| {
                view.from().is_ok_and(|from| from.is_none())
                    && view.stanza_type() == StanzaType::Presence(PresenceType::Unavailable)
            })
        }));
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn state_bearing_deliveries_queue_above_the_budget_and_retire_past_the_hard_cap() -> TestResult {
    run_test(async {
        for tag in [SessionTag::Interested] {
            let router = setup()?;
            let handle = router.handle();
            let owner = account("alice@localhost")?;
            let desk = handle
                .register(&owner, Some("desk"), NonZeroUsize::MIN)
                .await?;
            desk.handle().tag(tag).await?;
            let dense = retention_fixtures::dense(CHAT_TO_ALICE, GlobalChunkAllocator).await?;
            let mut delivered = 0;
            for _ in 0..8 {
                let stanza = dense.clone();
                handle
                    .route_to_tagged(&owner, tag, move |_| Ok(stanza.clone()))
                    .await?;
                if !desk.liveness().is_alive() {
                    break;
                }
                delivered += 1;
                if delivered == 4 {
                    assert!(
                        handle
                            .metrics()
                            .mailbox_rejections(MailboxOutcome::OverBudget)
                            > 0,
                        "{tag:?}"
                    );
                }
            }
            assert!(delivered >= 4, "{tag:?} {delivered}");
            assert_eq!(
                desk.wait_retired().await?.cause,
                RetireCause::MailboxOverflow
            );
            assert_eq!(desk.take_queued().len(), delivered);
            assert_eq!(
                handle
                    .metrics()
                    .mailbox_rejections(MailboxOutcome::OverBudget) as usize,
                delivered - 3,
                "{tag:?}"
            );
            drop(desk);
            router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn subscription_presence_over_the_budget_is_dropped_without_retiring() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        let dense = retention_fixtures::dense(CHAT_TO_ALICE, GlobalChunkAllocator).await?;
        for _ in 0..3 {
            handle.route_full(dense.clone()).await?;
        }
        assert_eq!(handle.route_full(dense).await, Err(RouterError::Busy));
        handle
            .route_subscription_presence(
                retention_fixtures::dense(
                    "<presence from='carol@remote.test' to='alice@localhost' type='subscribe'>",
                    GlobalChunkAllocator,
                )
                .await?,
            )
            .await?;
        assert!(desk.liveness().is_alive());
        let queued = desk.take_queued();
        assert_eq!(queued.len(), 3);
        assert!(queued.iter().all(|entry| {
            entry.stanza.resolve().is_ok_and(|view| {
                view.stanza_type() != StanzaType::Presence(PresenceType::Subscribe)
            })
        }));
        assert_eq!(
            handle
                .metrics()
                .mailbox_rejections(MailboxOutcome::OverBudget),
            0
        );
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        drop((queued, desk));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn misaddressed_or_miscounted_copies_deliver_nothing() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        for registration in [&desk, &phone] {
            registration.handle().tag(SessionTag::Carbons).await?;
        }
        for targets in [
            vec!["alice@localhost/desk"],
            vec![
                "alice@localhost/desk",
                "alice@localhost/phone",
                "alice@localhost/extra",
            ],
            vec!["alice@localhost/phone", "alice@localhost/desk"],
            vec!["alice@localhost/desk", "bob@localhost/phone"],
            vec!["alice@localhost/desk", "alice@localhost"],
        ] {
            assert_eq!(
                handle
                    .copy_to_tagged(
                        &owner,
                        SessionTag::Carbons,
                        &[],
                        Box::new(|_| copy_stanzas(&targets)),
                    )
                    .await,
                Err(RouterError::InvalidTarget),
            );
            for registration in [&desk, &phone] {
                assert!(registration.take_queued().is_empty());
                assert!(registration.liveness().is_alive());
            }
        }
        let missing_target = parse_stanza("<message/>").await?;
        assert_eq!(
            handle
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| Ok(vec![
                        copy_stanzas(&["alice@localhost/desk"])?.remove(0),
                        missing_target
                    ])),
                )
                .await,
            Err(RouterError::InvalidTarget),
        );
        for registration in [&desk, &phone] {
            assert!(registration.take_queued().is_empty());
            assert!(registration.liveness().is_alive());
        }
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn empty_copy_builds_deliver_nothing() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle().tag(SessionTag::Carbons).await?;
        let mut calls = 0;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[],
                Box::new(|targets| {
                    calls += 1;
                    assert_eq!(targets, ["alice@localhost/desk"]);
                    Ok(Vec::new())
                }),
            )
            .await?;
        assert_eq!(calls, 1);
        assert!(desk.take_queued().is_empty());
        assert!(desk.liveness().is_alive());
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn accounts_without_tagged_sessions_do_not_call_the_builder() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let mut calls = 0;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[],
                Box::new(|_| {
                    calls += 1;
                    Err(DeliveryError)
                }),
            )
            .await?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[],
                Box::new(|_| {
                    calls += 1;
                    Err(DeliveryError)
                }),
            )
            .await?;
        desk.handle().tag(SessionTag::Carbons).await?;
        handle
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[desk.session_id()],
                Box::new(|_| {
                    calls += 1;
                    Err(DeliveryError)
                }),
            )
            .await?;
        assert_eq!(calls, 0);
        assert!(desk.take_queued().is_empty());
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn remote_accounts_are_rejected() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@example.org")?;
        let mut calls = 0;
        assert_eq!(
            handle
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| {
                        calls += 1;
                        Ok(Vec::new())
                    })
                )
                .await,
            Err(RouterError::RemoteUnsupported)
        );
        assert_eq!(calls, 0);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn copy_build_errors_leave_sessions_unchanged() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let desk = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle().tag(SessionTag::Carbons).await?;
        assert_eq!(
            handle
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| { Err(DeliveryError) })
                )
                .await,
            Err(RouterError::Unavailable)
        );
        assert!(desk.take_queued().is_empty());
        assert!(desk.liveness().is_alive());
        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn roster_push_reaches_only_interested_resources() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(3).ok_or("zero resource limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        let tablet = handle.register(&alice, Some("tablet"), limit).await?;
        desk.handle().tag(SessionTag::Interested).await?;
        tablet.handle().tag(SessionTag::Interested).await?;

        handle
            .route_to_tagged(&alice, SessionTag::Interested, roster_pushes())
            .await?;

        let desk_push = receive_routed(&desk).await?;
        let tablet_push = receive_routed(&tablet).await?;
        let desk_view = desk_push.resolve()?;
        let tablet_view = tablet_push.resolve()?;
        assert_eq!(
            desk_view.to()?.ok_or("missing desk target")?.as_str(),
            "alice@localhost/desk"
        );
        assert_eq!(
            tablet_view.to()?.ok_or("missing tablet target")?.as_str(),
            "alice@localhost/tablet"
        );
        assert_ne!(desk_view.id()?, tablet_view.id()?);

        handle
            .route_full(stanza("alice@localhost/phone").await?)
            .await?;
        assert_eq!(
            receive_routed(&phone).await?.resolve()?.kind(),
            StanzaKind::Message
        );

        drop(desk);
        drop(phone);
        drop(tablet);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn roster_push_retires_an_interested_resource_with_a_full_mailbox() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero resource limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        desk.handle().tag(SessionTag::Interested).await?;
        phone.handle().tag(SessionTag::Interested).await?;
        fill_queue(&handle, &phone).await?;

        handle
            .route_to_tagged(&alice, SessionTag::Interested, roster_pushes())
            .await?;

        assert_eq!(
            receive_routed(&desk).await?.resolve()?.kind(),
            StanzaKind::Iq
        );
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/phone").await?)
                .await,
            Err(RouterError::NotFound)
        ));
        for index in 0..QUEUE_ENTRIES {
            assert_eq!(
                receive_routed(&phone).await?.resolve()?.kind(),
                if index < PLAIN_ENTRIES {
                    StanzaKind::Message
                } else {
                    StanzaKind::Iq
                }
            );
        }
        assert_eq!(
            phone.wait_retired().await?.cause,
            RetireCause::MailboxOverflow
        );
        assert!(phone.recv().await.is_none());

        drop(desk);
        drop(phone);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn roster_push_build_failure_retires_every_interested_resource() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let limit = NonZeroUsize::new(3).ok_or("zero resource limit")?;

        for (username, fail_at) in [("alice", 0), ("bob", 1)] {
            let account = account(&format!("{username}@localhost"))?;
            let desk = handle.register(&account, Some("desk"), limit).await?;
            let phone = handle.register(&account, Some("phone"), limit).await?;
            let tablet = handle.register(&account, Some("tablet"), limit).await?;
            desk.handle().tag(SessionTag::Interested).await?;
            phone.handle().tag(SessionTag::Interested).await?;
            tablet.handle().tag(SessionTag::Interested).await?;

            let mut calls = 0;
            let result = handle
                .route_to_tagged(&account, SessionTag::Interested, move |to| {
                    if calls == fail_at {
                        return Err(RouterError::Unavailable);
                    }
                    calls += 1;
                    roster_push(to, "push")
                })
                .await;
            assert_eq!(result, Err(RouterError::Unavailable));

            for resource in ["desk", "phone", "tablet"] {
                let to = format!("{username}@localhost/{resource}");
                assert_eq!(
                    handle.route_full(stanza(&to).await?).await,
                    Err(RouterError::NotFound)
                );
            }
            for registration in [&desk, &phone, &tablet] {
                assert_eq!(
                    registration.wait_retired().await?.cause,
                    RetireCause::Evicted
                );
            }
            assert!(desk.recv().await.is_none());
            assert!(phone.recv().await.is_none());
            assert!(tablet.recv().await.is_none());
        }

        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn disconnected_interested_resource_is_removed_before_roster_push() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        desk.handle().tag(SessionTag::Interested).await?;
        drop(desk);

        let calls = Arc::new(AtomicUsize::new(0));
        handle
            .route_to_tagged(&alice, SessionTag::Interested, {
                let calls = Arc::clone(&calls);
                move |to| {
                    calls.fetch_add(1, Ordering::Relaxed);
                    roster_push(to, "push")
                }
            })
            .await?;
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await,
            Err(RouterError::NotFound)
        ));

        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn invalid_and_remote_destinations_are_not_routed_locally() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        assert!(matches!(
            handle.register(&alice, Some(""), NonZeroUsize::MIN).await,
            Err(RouterError::InvalidResource)
        ));

        assert!(matches!(
            handle.route_full(stanza("alice@localhost").await?).await,
            Err(RouterError::InvalidTarget)
        ));
        assert!(matches!(
            handle
                .route_full(stanza("alice@example.com/desk").await?)
                .await,
            Err(RouterError::RemoteUnsupported)
        ));

        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_eligibility_only_changes_when_a_resource_enters_nonnegative_priority() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        for (old, new, expected) in [
            (None, Some(0), true),
            (None, Some(-1), false),
            (Some(-1), Some(0), true),
            (Some(5), Some(3), false),
            (Some(0), None, false),
            (Some(0), Some(-1), false),
        ] {
            let registration = handle
                .register(&owner, Some("desk"), NonZeroUsize::MIN)
                .await?;
            if old.is_some() {
                registration
                    .handle()
                    .set_presence(old, presence("desk").await?, None)
                    .await?;
            }
            let change = registration
                .handle()
                .set_presence(new, presence("desk").await?, None)
                .await?;
            assert_eq!(
                change.availability.became_eligible(),
                expected,
                "{old:?} -> {new:?}"
            );
            drop(registration);
        }
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_presence_mailbox_retires_recipient_and_notifies_peers() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::new(2).unwrap())
            .await?;
        let became_available = desk
            .handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        assert!(became_available.availability.became_available());
        assert!(became_available.siblings.is_empty());
        let became_available = phone
            .handle()
            .set_presence(
                Some(0),
                presence("phone").await?,
                Some(unavailable_presence("phone").await?),
            )
            .await?;
        assert!(became_available.availability.became_available());
        assert_eq!(became_available.siblings.len(), 1);
        receive_routed(&desk).await?;

        fill_queue(&handle, &phone).await?;
        let updated = desk
            .handle()
            .set_presence(
                Some(1),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        assert!(!updated.availability.became_available());
        assert!(updated.siblings.is_empty());
        assert!(phone.liveness().is_alive());
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        handle
            .route_to_tagged(&alice, SessionTag::Interested, roster_pushes())
            .await?;
        let unavailable = receive_routed(&desk).await?;
        assert_eq!(
            unavailable
                .resolve()?
                .from()?
                .ok_or("missing sender")?
                .as_str(),
            "alice@localhost/phone"
        );
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/phone").await?)
                .await,
            Err(RouterError::NotFound)
        ));
        for _ in 0..QUEUE_ENTRIES {
            receive_routed(&phone).await?;
        }
        assert!(phone.recv().await.is_none());
        assert!(phone.wait_retired().await?.unavailable.is_some());
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 2);
        let unavailable = phone
            .end_presence()
            .await?
            .unavailable
            .ok_or("missing retired presence")?;
        assert_eq!(
            unavailable
                .resolve()?
                .from()?
                .ok_or("missing retired sender")?
                .as_str(),
            "alice@localhost/phone"
        );

        let replacement = handle
            .register(&alice, Some("phone"), NonZeroUsize::new(2).unwrap())
            .await?;
        assert_eq!(replacement.resource(), "phone");
        assert!(!phone.handle().replacement_is_available().await?);
        replacement
            .handle()
            .set_presence(
                Some(0),
                presence("phone").await?,
                Some(unavailable_presence("phone").await?),
            )
            .await?;
        assert!(phone.handle().replacement_is_available().await?);
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 2);
        phone.finish_presence().await?;
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 2);

        drop(desk);
        drop(phone);
        drop(replacement);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn withdrawal_sees_disconnecting_presence_until_terminal_delivery_finishes() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let bob_account = account("bob@localhost")?;
        let alice_desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let bob = handle
            .register(&bob_account, Some("phone"), NonZeroUsize::MIN)
            .await?;
        alice_desk
            .handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        bob.handle().set_presence(
            Some(0),
            parse_stanza("<presence from='bob@localhost/phone' to='bob@localhost'/>").await?,
            Some(
                parse_stanza(
                    "<presence from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>",
                )
                .await?,
            ),
        )
        .await?;

        assert!(alice_desk.end_presence().await?.unavailable.is_some());
        assert!(handle.local.presence_snapshot(&alice).await?.is_empty());
        handle
            .route_unavailable_presence(
                &alice,
                bob_account.as_str(),
                DeliveryScope::ComponentAware,
                None,
            )
            .await?;
        let unavailable = receive_routed(&bob).await?;
        let view = unavailable.resolve()?;
        assert_eq!(
            view.from()?.ok_or("missing sender")?.as_str(),
            "alice@localhost/desk"
        );
        assert_eq!(
            view.to()?.ok_or("missing target")?.as_str(),
            "bob@localhost"
        );
        alice_desk.finish_presence().await?;
        assert!(handle.local.withdrawal_snapshot(&alice).await?.is_empty());

        drop(alice_desk);
        drop(bob);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn presence_snapshot_follows_queued_peer_updates() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero resource limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;

        assert!(
            desk.handle()
                .set_presence(Some(0), presence("desk").await?, None)
                .await?
                .availability
                .became_available()
        );
        phone
            .handle()
            .set_presence(Some(0), identified_presence("phone", "old").await?, None)
            .await?;
        let away = desk
            .handle()
            .set_presence(None, unavailable_presence("desk").await?, None)
            .await?;
        assert!(away.availability.became_unavailable());
        assert_eq!(away.preceding.len(), 1);
        assert_eq!(away.preceding[0].stanza.resolve()?.id()?, Some("old"));
        phone
            .handle()
            .set_presence(Some(0), identified_presence("phone", "new").await?, None)
            .await?;
        let change = desk
            .handle()
            .set_presence(Some(0), presence("desk").await?, None)
            .await?;
        assert!(change.availability.became_available());

        assert!(change.preceding.is_empty());
        assert_eq!(change.siblings.len(), 1);
        assert_eq!(change.siblings[0].resolve()?.id()?, Some("new"));
        assert!(desk.take_queued().is_empty());

        drop(desk);
        drop(phone);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn full_unavailable_mailbox_retires_recipient() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::new(2).unwrap())
            .await?;
        let became_available = desk
            .handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        assert!(became_available.availability.became_available());
        let became_available = phone
            .handle()
            .set_presence(Some(0), presence("phone").await?, None)
            .await?;
        assert!(became_available.availability.became_available());
        assert_eq!(became_available.siblings.len(), 1);
        receive_routed(&desk).await?;
        fill_queue(&handle, &phone).await?;

        drop(desk);
        assert!(matches!(
            handle
                .route_full(stanza("alice@localhost/phone").await?)
                .await,
            Err(RouterError::NotFound)
        ));
        for _ in 0..QUEUE_ENTRIES {
            receive_routed(&phone).await?;
        }
        assert!(phone.recv().await.is_none());

        drop(phone);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_panic_while_holding_router_state_unwinds_instead_of_aborting() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = (router, handle, desk);
            panic!("deliberate");
        }));
        assert!(caught.is_err());
        Ok(())
    })
}

#[test]
fn a_panic_while_holding_only_a_registration_unwinds_instead_of_aborting() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        drop(handle);
        drop(router);
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _held = desk;
            panic!("deliberate");
        }));
        assert!(caught.is_err());
        Ok(())
    })
}

#[test]
fn dropping_an_evicted_registration_clears_its_retained_presence() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::new(2).unwrap())
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::new(2).unwrap())
            .await?;
        desk.handle()
            .set_presence(
                Some(0),
                presence("desk").await?,
                Some(unavailable_presence("desk").await?),
            )
            .await?;
        phone
            .handle()
            .set_presence(
                Some(0),
                presence("phone").await?,
                Some(unavailable_presence("phone").await?),
            )
            .await?;
        receive_routed(&desk).await?;
        fill_queue(&handle, &phone).await?;
        handle
            .route_to_tagged(&alice, SessionTag::Interested, roster_pushes())
            .await?;
        assert!(phone.wait_retired().await?.unavailable.is_some());
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 2);

        drop(phone);
        for _ in 0..100 {
            if handle.local.withdrawal_snapshot(&alice).await?.len() == 1 {
                break;
            }
            compio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(handle.local.withdrawal_snapshot(&alice).await?.len(), 1);

        drop(desk);
        router.shutdown().await?;
        Ok(())
    })
}

async fn directed_grant(
    source: &Registration<GlobalChunkAllocator>,
    to: &str,
    available: bool,
) -> Result<(), Box<dyn Error>> {
    let kind = if available { "" } else { " type='unavailable'" };
    source
        .handle()
        .directed_presence(
            parse_stanza(&format!(
                "<presence from='{}' to='{to}'{kind}/>",
                source.full_jid()
            ))
            .await?,
            available,
        )
        .await?;
    Ok(())
}

async fn has_grant(
    handle: &super::RouterHandle<GlobalChunkAllocator>,
    source: &AccountKey,
    resource: &str,
    observer: &str,
) -> Result<bool, Box<dyn Error>> {
    let mut arena = Arena::try_new(Default::default())?;
    let observer = Jid::parse_in(observer, &mut arena)?.resolve(&arena)?;
    Ok(handle
        .has_directed_grant(source, resource, observer)
        .await?)
}

#[test]
fn directed_grants_keep_exact_recipients_and_source_resources() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        directed_grant(&desk, "bob@localhost/desk", true).await?;
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);
        assert!(!has_grant(&handle, &alice, "desk", "bob@localhost/phone").await?);
        assert!(!has_grant(&handle, &alice, "desk", "bob@localhost").await?);
        assert!(!has_grant(&handle, &alice, "phone", "bob@localhost/desk").await?);
        directed_grant(&desk, "bob@localhost", true).await?;
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/phone").await?);
        directed_grant(&desk, "bob@localhost/desk", false).await?;
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);
        directed_grant(&desk, "bob@localhost", false).await?;
        assert!(!has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn incoming_unavailable_prunes_connected_only_grants_by_sender_scope() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        for source in [&desk, &phone] {
            for target in ["bob@localhost", "bob@localhost/desk", "bob@localhost/phone"] {
                directed_grant(source, target, true).await?;
            }
        }
        handle.route_directed_presence(parse_stanza("<presence from='bob@localhost/desk' to='alice@localhost/desk' type='unavailable'/>").await?, None).await?;
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);
        directed_grant(&desk, "bob@localhost", false).await?;
        assert!(!has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/phone").await?);
        assert!(has_grant(&handle, &alice, "phone", "bob@localhost/desk").await?);
        handle
            .route_directed_presence(
                parse_stanza(
                    "<presence from='bob@localhost' to='alice@localhost' type='unavailable'/>",
                )
                .await?,
                None,
            )
            .await?;
        for resource in ["desk", "phone"] {
            for observer in ["bob@localhost", "bob@localhost/desk", "bob@localhost/phone"] {
                assert!(!has_grant(&handle, &alice, resource, observer).await?);
            }
        }
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn retirement_transfers_grants_once_and_stale_handles_cannot_change_replacement() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let old = desk.handle();
        directed_grant(&desk, "bob@localhost/desk", true).await?;
        handle.retire_account(&alice).await?;
        let first = desk.wait_retired().await?;
        let second = first.clone();
        assert_eq!(first.cause, second.cause);
        let owned = old.end_presence().await?;
        assert_eq!(owned.directed.recipients.len(), 1);
        assert!(old.end_presence().await?.directed.recipients.is_empty());
        let replacement = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        directed_grant(&replacement, "carol@localhost/desk", true).await?;
        assert_eq!(old.directed_presence(parse_stanza("<presence from='alice@localhost/desk' to='carol@localhost/desk' type='unavailable'/>").await?, false).await, Err(RouterError::NotFound));
        old.finish_presence(owned.directed.source_token).await?;
        assert!(has_grant(&handle, &alice, "desk", "carol@localhost/desk").await?);
        drop((desk, replacement));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn guarded_presence_is_dropped_once_its_source_retires() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let desk = handle
            .register(
                &account("alice@localhost")?,
                Some("desk"),
                NonZeroUsize::MIN,
            )
            .await?;
        let bob = handle
            .register(&account("bob@localhost")?, Some("phone"), NonZeroUsize::MIN)
            .await?;
        bob.handle()
            .set_presence(
                Some(0),
                parse_stanza("<presence from='bob@localhost/phone'/>").await?,
                None,
            )
            .await?;
        bob.take_queued();
        let liveness = desk.liveness();
        handle
            .local
            .deliver_presence_guarded(
                parse_stanza("<presence from='alice@localhost/desk' to='bob@localhost'/>").await?,
                liveness.clone(),
            )
            .await?;
        assert_eq!(bob.take_queued().len(), 1);
        handle
            .local
            .deliver_full_guarded(
                parse_stanza("<presence from='alice@localhost/desk' to='bob@localhost/phone'/>")
                    .await?,
                liveness.clone(),
            )
            .await?;
        assert_eq!(bob.take_queued().len(), 1);

        drop(desk);
        assert!(!liveness.is_alive());
        assert_eq!(
            handle
                .local
                .deliver_presence_guarded(
                    parse_stanza("<presence from='alice@localhost/desk' to='bob@localhost'/>")
                        .await?,
                    liveness.clone(),
                )
                .await,
            Err(RouterError::NotFound)
        );
        assert!(bob.take_queued().is_empty());
        handle
            .local
            .deliver_full_guarded(
                parse_stanza("<presence from='alice@localhost/desk' to='bob@localhost/phone'/>")
                    .await?,
                liveness,
            )
            .await?;
        assert!(bob.take_queued().is_empty());
        drop(bob);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unavailable_probe_reply_prunes_the_requester_grant() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let bob_account = account("bob@localhost")?;
        let bob = handle
            .register(&bob_account, Some("desk"), NonZeroUsize::MIN)
            .await?;
        directed_grant(&bob, "alice@localhost", true).await?;
        assert!(has_grant(&handle, &bob_account, "desk", "alice@localhost").await?);
        let probe =
            parse_stanza("<presence from='bob@localhost/desk' to='alice@localhost' type='probe'/>")
                .await?;
        handle
            .probe_presence(&bob.handle(), &probe, true, None)
            .await?;
        let replies = bob.take_queued();
        assert_eq!(replies.len(), 1);
        assert_eq!(
            replies[0].stanza.resolve()?.stanza_type(),
            StanzaType::Presence(super::PresenceType::Unavailable)
        );
        assert!(!has_grant(&handle, &bob_account, "desk", "alice@localhost").await?);
        directed_grant(&bob, "alice@localhost", true).await?;
        let queued = parse_stanza(
            "<presence from='carol@localhost/desk' to='bob@localhost/desk' id='queued'/>",
        )
        .await?;
        let mut count = 0;
        loop {
            match handle.route_full(queued.clone()).await {
                Ok(()) => count += 1,
                Err(RouterError::Busy) => break,
                Err(error) => return Err(error.into()),
            }
        }
        assert!(count > 0);
        assert!(has_grant(&handle, &bob_account, "desk", "alice@localhost").await?);
        handle
            .probe_presence(&bob.handle(), &probe, true, None)
            .await?;
        assert!(!has_grant(&handle, &bob_account, "desk", "alice@localhost").await?);
        assert!(bob.liveness().is_alive());
        let replies = bob.take_queued();
        assert_eq!(replies.len(), count);
        for reply in replies {
            assert_eq!(reply.stanza.resolve()?.id()?, Some("queued"));
        }
        drop(bob);
        router.shutdown().await?;
        Ok(())
    })
}

async fn iq_request(
    from: &str,
    to: &str,
) -> Result<RoutedStanza<GlobalChunkAllocator>, Box<dyn Error>> {
    parse_stanza(&format!(
        "<iq type='get' from='{from}' to='{to}' id='request'><query xmlns='urn:test:iq'/></iq>"
    ))
    .await
}

#[test]
fn iq_requests_authorize_grants_by_bare_jid_and_same_accounts() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN.saturating_add(1))
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::MIN.saturating_add(1))
            .await?;
        let target = "alice@localhost/desk";
        handle
            .route_iq_request(iq_request("alice@localhost/phone", target).await?, false)
            .await?;
        assert_eq!(desk.take_queued().len(), 1);
        assert_eq!(
            handle
                .route_iq_request(iq_request("bob@localhost/desk", target).await?, false)
                .await,
            Err(RouterError::NotFound)
        );
        directed_grant(&phone, "bob@localhost/desk", true).await?;
        assert_eq!(
            handle
                .route_iq_request(iq_request("bob@localhost/desk", target).await?, false)
                .await,
            Err(RouterError::NotFound)
        );
        directed_grant(&desk, "bob@localhost/desk", true).await?;
        for from in ["bob@localhost/desk", "bob@localhost/phone", "bob@localhost"] {
            handle
                .route_iq_request(iq_request(from, target).await?, false)
                .await?;
            assert_eq!(desk.take_queued().len(), 1, "{from}");
        }
        assert_eq!(
            handle
                .route_iq_request(iq_request("carol@localhost/desk", target).await?, false)
                .await,
            Err(RouterError::NotFound)
        );
        directed_grant(&desk, "bob@localhost/desk", false).await?;
        for from in ["bob@localhost/desk", "bob@localhost/phone"] {
            assert_eq!(
                handle
                    .route_iq_request(iq_request(from, target).await?, false)
                    .await,
                Err(RouterError::NotFound),
                "{from}"
            );
        }
        directed_grant(&desk, "bob@localhost", true).await?;
        handle
            .route_iq_request(iq_request("bob@localhost/phone", target).await?, false)
            .await?;
        assert_eq!(desk.take_queued().len(), 1);
        directed_grant(&desk, "bob@localhost", false).await?;
        for priority in [None, Some(-1)] {
            desk.handle()
                .set_presence(
                    priority,
                    presence("desk").await?,
                    Some(unavailable_presence("desk").await?),
                )
                .await?;
            handle
                .route_iq_request(iq_request("bob@localhost/phone", target).await?, true)
                .await?;
            assert_eq!(desk.take_queued().len(), 1);
        }
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn iq_requests_do_not_fall_back_on_backpressure_or_reuse_replaced_grants() -> TestResult {
    run_test(async {
        let router = setup_with_mailbox(COUNTED_MAILBOX)?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN.saturating_add(1))
            .await?;
        let phone = handle
            .register(&alice, Some("phone"), NonZeroUsize::MIN.saturating_add(1))
            .await?;
        directed_grant(&desk, "bob@localhost/desk", true).await?;
        let request = iq_request("bob@localhost/desk", "alice@localhost/desk").await?;
        for _ in 0..PLAIN_ENTRIES {
            handle.route_iq_request(request.clone(), false).await?;
        }
        assert_eq!(
            handle.route_iq_request(request.clone(), false).await,
            Err(RouterError::Busy)
        );
        assert!(phone.take_queued().is_empty());
        assert_eq!(desk.take_queued().len(), PLAIN_ENTRIES);
        drop(desk);
        let replacement = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN.saturating_add(1))
            .await?;
        assert_eq!(
            handle.route_iq_request(request.clone(), false).await,
            Err(RouterError::NotFound)
        );
        assert!(replacement.take_queued().is_empty());
        directed_grant(&replacement, "bob@localhost/desk", true).await?;
        handle.route_iq_request(request.clone(), false).await?;
        assert_eq!(replacement.take_queued().len(), 1);
        handle.retire_account(&alice).await?;
        assert_eq!(
            handle.route_iq_request(request, true).await,
            Err(RouterError::NotFound)
        );
        drop((phone, replacement));
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn resource_match_observes_connected_tokens_without_availability_or_capacity_filters() -> TestResult
{
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        assert_eq!(handle.resource_match(&alice, "desk").await?, None);
        assert_eq!(
            handle
                .resource_match(&account("alice@example.com")?, "desk")
                .await,
            Err(RouterError::RemoteUnsupported)
        );
        let desk = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let observed = handle
            .resource_match(&alice, "desk")
            .await?
            .ok_or("missing resource")?;
        assert_eq!(handle.resource_match(&alice, "Desk").await?, None);
        for _ in 0..PLAIN_ENTRIES {
            handle
                .route_full(stanza("alice@localhost/desk").await?)
                .await?;
        }
        assert_eq!(handle.resource_match(&alice, "desk").await?, Some(observed));
        assert!(desk.liveness().is_alive());
        desk.take_queued();
        let before = handle
            .resource_match(&alice, "desk")
            .await?
            .ok_or("missing resource")?;
        handle.retire_account(&alice).await?;
        assert_eq!(handle.resource_match(&alice, "desk").await?, None);
        let replacement = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let after = handle
            .resource_match(&alice, "desk")
            .await?
            .ok_or("missing replacement")?;
        assert_ne!(before.token, after.token);
        drop(desk);
        assert_eq!(handle.resource_match(&alice, "desk").await?, Some(after));
        drop(replacement);
        assert_eq!(handle.resource_match(&alice, "desk").await?, None);
        router.shutdown().await?;
        assert_eq!(
            handle.resource_match(&alice, "desk").await,
            Err(RouterError::Stopped)
        );
        Ok(())
    })
}

#[test]
fn account_resources_reports_live_resources_and_rejects_remote_accounts() -> TestResult {
    run_test(async {
        let router = setup()?;
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        assert!(handle.account_resources(&alice).await?.is_empty());
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        assert_eq!(
            handle.account_resources(&alice).await?,
            [
                BoundResource {
                    resource: "desk".into(),
                    available: false
                },
                BoundResource {
                    resource: "phone".into(),
                    available: false
                },
            ]
        );
        assert_eq!(
            handle
                .account_resources(&account("alice@example.com")?)
                .await,
            Err(RouterError::RemoteUnsupported)
        );
        drop(desk);
        assert_eq!(
            handle.account_resources(&alice).await?,
            [BoundResource {
                resource: "phone".into(),
                available: false
            }]
        );
        drop(phone);
        router.shutdown().await?;
        assert_eq!(
            handle.account_resources(&alice).await,
            Err(RouterError::Stopped)
        );
        Ok(())
    })
}

async fn service_grant(
    source: &Registration<GlobalChunkAllocator>,
    to: &str,
    available: bool,
) -> TestResult {
    let mut arena = Arena::try_new(Default::default())?;
    let to = Jid::parse_in(to, &mut arena)?.resolve(&arena)?;
    source
        .handle()
        .record_service_presence(to, available)
        .await?;
    Ok(())
}

async fn blocked_grants(
    source: &Registration<GlobalChunkAllocator>,
) -> Result<Vec<String>, Box<dyn Error>> {
    Ok(source
        .handle()
        .blocked_withdrawals()
        .await?
        .iter()
        .map(|grant| grant.as_str().to_owned())
        .collect())
}

#[test]
fn block_withdrawals_move_matching_grants_to_the_session_and_survive_until_acknowledged()
-> TestResult {
    run_test(async {
        let router = setup()?.with_services(BTreeMap::from([(
            "echo.localhost".into(),
            ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(TestService)),
        )]));
        let handle = router.handle();
        let alice = account("alice@localhost")?;
        let limit = NonZeroUsize::new(2).ok_or("zero limit")?;
        let desk = handle.register(&alice, Some("desk"), limit).await?;
        let phone = handle.register(&alice, Some("phone"), limit).await?;
        service_grant(&desk, "room@echo.localhost/a", true).await?;
        service_grant(&desk, "other@echo.localhost/b", true).await?;
        service_grant(&phone, "room@echo.localhost/c", true).await?;
        directed_grant(&desk, "bob@localhost/desk", true).await?;
        assert!(!desk.has_blocked_withdrawals());

        handle
            .local
            .withdraw_directed_by_block(&alice, |address| address.starts_with("room@"))
            .await?;
        assert!(desk.has_blocked_withdrawals());
        assert!(phone.has_blocked_withdrawals());
        assert!(desk.block_wakes().recv().await.is_ok());
        desk.clear_blocked_wake();
        assert!(!desk.has_blocked_withdrawals());
        assert_eq!(blocked_grants(&desk).await?, ["room@echo.localhost/a"]);
        assert_eq!(blocked_grants(&phone).await?, ["room@echo.localhost/c"]);
        assert!(!has_grant(&handle, &alice, "desk", "room@echo.localhost/a").await?);
        assert!(has_grant(&handle, &alice, "desk", "other@echo.localhost/b").await?);
        assert!(has_grant(&handle, &alice, "desk", "bob@localhost/desk").await?);

        service_grant(&desk, "room@echo.localhost/a", true).await?;
        assert!(blocked_grants(&desk).await?.is_empty());

        handle
            .local
            .withdraw_directed_by_block(&alice, |address| address.starts_with("room@"))
            .await?;
        let pending = desk.handle().blocked_withdrawals().await?;
        assert_eq!(pending.len(), 1);
        desk.handle()
            .acknowledge_blocked_withdrawal(&pending[0])
            .await?;
        assert!(blocked_grants(&desk).await?.is_empty());

        service_grant(&desk, "room@echo.localhost/d", true).await?;
        handle
            .local
            .withdraw_directed_by_block(&alice, |address| address.starts_with("room@"))
            .await?;
        let mut owed: Vec<_> = desk
            .handle()
            .end_presence()
            .await?
            .directed
            .recipients
            .iter()
            .map(|grant| grant.as_str().to_owned())
            .collect();
        owed.sort();
        assert_eq!(
            owed,
            [
                "bob@localhost/desk",
                "other@echo.localhost/b",
                "room@echo.localhost/d"
            ]
        );
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    })
}
