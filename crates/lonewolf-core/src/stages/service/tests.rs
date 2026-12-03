// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use lonewolf_extension::ExtensionFuture;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::service::ServiceHandler;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

use super::*;
use crate::config::Config;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::Router;
use crate::router::local::LocalRouter;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct RejectingService;

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for RejectingService {
    fn route<'a>(
        &'a self,
        _stanza: RoutedStanza<GlobalChunkAllocator>,
        _context: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async {
            Err(HandlerError::described(
                StanzaErrorCondition::BadRequest,
                lonewolf_xmpp::stanza::StanzaErrorText::Static(
                    "The service requires a supported request format.",
                ),
            ))
        })
    }
}

struct Fixture {
    _directory: tempfile::TempDir,
    storage: RedbStorage,
    router: Router<GlobalChunkAllocator>,
    handle: RouterHandle<GlobalChunkAllocator>,
    work: WorkHandle,
}

impl Fixture {
    fn new() -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let hosts = Hosts::new(&config.hosts, None)?;
        let route = ServiceRoute {
            domain: Arc::from("echo.localhost"),
            handler: Arc::new(RejectingService),
        };
        let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator))
            .with_services(BTreeMap::from([("echo.localhost".into(), route)]));
        let handle = router.handle();
        Ok(Self {
            _directory: directory,
            storage,
            router,
            handle,
            work: WorkGroup::new().handle(),
        })
    }

    fn stage(&self) -> Stage<'_, GlobalChunkAllocator> {
        Stage {
            router: &self.handle,
            storage: &self.storage,
            allocator: &GlobalChunkAllocator,
            work: &self.work,
        }
    }

    fn outbound(&self) -> Outbound<'_, GlobalChunkAllocator> {
        Outbound {
            router: &self.handle,
            storage: &self.storage,
            allocator: &GlobalChunkAllocator,
            work: &self.work,
            domain: "echo.localhost",
        }
    }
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

#[test]
fn dispatch_replies_only_to_iq_requests_and_non_error_messages() -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let route = fixture.handle.service("echo.localhost").ok_or("missing service")?;
        for (xml, rejected) in [
            ("<iq type='get' id='get' from='alice@localhost/desk' to='echo.localhost'><query xmlns='urn:test'/></iq>", true),
            ("<iq type='set' id='set' from='alice@localhost/desk' to='echo.localhost'><query xmlns='urn:test'/></iq>", true),
            ("<iq type='result' id='result' from='alice@localhost/desk' to='echo.localhost'/>", false),
            ("<iq type='error' id='error' from='alice@localhost/desk' to='echo.localhost'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>", false),
            ("<message type='chat' from='alice@localhost/desk' to='echo.localhost'/>", true),
            ("<message type='error' from='alice@localhost/desk' to='echo.localhost'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>", false),
            ("<presence type='subscribe' from='alice@localhost/desk' to='echo.localhost'/>", false),
            ("<presence type='unavailable' from='alice@localhost/desk' to='echo.localhost'/>", false),
        ] {
            let outcome = dispatch(&fixture.stage(), route, parsed(xml).await?).await.map_err(|_| "dispatch failed")?;
            match outcome {
                ServiceOutcome::Rejected { condition, text, .. } => {
                    assert!(rejected, "unexpected error reply: {xml}");
                    assert_eq!(condition, StanzaErrorCondition::BadRequest);
                    assert_eq!(text, lonewolf_xmpp::stanza::StanzaErrorText::Static("The service requires a supported request format."));
                }
                ServiceOutcome::Handled => assert!(!rejected, "missing error reply: {xml}"),
            }
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn outbound_requires_the_service_sender_domain_and_a_supported_destination() -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let recipient =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let registration = fixture
            .handle
            .register(&recipient, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let outbound = fixture.outbound();
        for xml in [
            "<message to='alice@localhost/desk'/>",
            "<message from='alice@localhost/forged' to='alice@localhost/desk'/>",
            "<message from='echo.localhost.evil' to='alice@localhost/desk'/>",
            "<message from='echo.localhost'/>",
            "<message from='echo.localhost' to='localhost'/>",
            "<message from='echo.localhost' to='localhost/resource'/>",
            "<message from='echo.localhost' to='echo.localhost'/>",
            "<message from='echo.localhost' to='alice@example.org'/>",
            "<iq type='result' id='bare' from='echo.localhost' to='alice@localhost'/>",
        ] {
            assert!(
                outbound.route(parsed(xml).await?).await.is_err(),
                "accepted {xml}"
            );
        }
        assert!(registration.take_queued().is_empty());
        for from in ["echo.localhost", "room@echo.localhost/nick"] {
            let stanza = parsed(&format!(
                "<message type='chat' from='{from}' to='alice@localhost/desk'/>"
            ))
            .await?;
            outbound.route(stanza).await?;
            let delivery = registration.recv().await.ok_or("missing service message")?;
            assert_eq!(
                delivery
                    .stanza
                    .resolve()?
                    .from()?
                    .ok_or("missing sender")?
                    .as_str(),
                from
            );
        }
        drop(registration);
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

fn federating_service_hosts(directory: &std::path::Path) -> TestResult<Hosts> {
    use crate::config::{HostConfig, HostTlsConfig, HostTlsSource};
    use base64::Engine as _;
    let parameters = rcgen::CertificateParams::new(vec![
        "example.com".into(),
        "echo.example.com".into(),
        "covered.example.com".into(),
        "optout.test".into(),
    ])?;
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
    let mut optout = host.clone();
    optout.federation = false;
    Ok(Hosts::new(
        &BTreeMap::from([("example.com".into(), host), ("optout.test".into(), optout)]),
        Some("example.com"),
    )?)
}

#[test]
fn registered_service_federation_requires_the_global_gate_and_certificate_coverage() -> TestResult {
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
    let directory = tempfile::tempdir()?;
    let hosts = federating_service_hosts(directory.path())?;
    let remote = RemoteFixture::with_hosts_and_pair(
        AdmissionState::Link,
        NonZeroUsize::MIN,
        hosts.clone(),
        ("echo.example.com".into(), "remote.test".into()),
    )?;
    for enabled in [false, true] {
        let router = Router::new(hosts.clone(), LocalRouter::new(GlobalChunkAllocator))
            .with_services(
                ["echo.example.com", "uncovered.example.com"]
                    .into_iter()
                    .map(|domain| {
                        (
                            domain.into(),
                            ServiceRoute {
                                domain: Arc::from(domain),
                                handler: Arc::new(RejectingService) as _,
                            },
                        )
                    })
                    .collect(),
            );
        let router = if enabled {
            router.with_remote(remote.remote())
        } else {
            router
        };
        let handle = router.handle();
        assert_eq!(handle.federates_domain("example.com"), enabled);
        assert_eq!(handle.federates_domain("echo.example.com"), enabled);
        for domain in [
            "covered.example.com",
            "uncovered.example.com",
            "optout.test",
            "unknown.test",
        ] {
            assert!(!handle.federates_domain(domain), "{domain}");
        }
    }
    Ok(())
}

#[test]
fn service_remote_outbound_uses_real_admission_and_maps_each_failure() -> TestResult {
    use crate::s2s::outbound::{
        RemoteFailure,
        test_support::{AdmissionState, Fixture as RemoteFixture},
    };
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(5), async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_service_hosts(directory.path())?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        for initial in [AdmissionState::Link, AdmissionState::Backoff(RemoteFailure::NotFound), AdmissionState::Backoff(RemoteFailure::Timeout)] {
            let link = matches!(initial, AdmissionState::Link);
            let mut remote = RemoteFixture::with_hosts_and_pair(initial, NonZeroUsize::MIN, hosts.clone(), ("echo.example.com".into(), "remote.test".into()))?;
            let router = Router::new(hosts.clone(), LocalRouter::new(GlobalChunkAllocator)).with_remote(remote.remote()).with_services(BTreeMap::from([("echo.example.com".into(), ServiceRoute { domain: Arc::from("echo.example.com"), handler: Arc::new(RejectingService) })]));
            let handle = router.handle();
            let mut work = WorkGroup::new();
            let outbound = Outbound { router: &handle, storage: &storage, allocator: &GlobalChunkAllocator, work: &work.handle(), domain: "echo.example.com" };
            let xml = "<message type='chat' id='service-remote' from='room@echo.example.com/nick' to='alice@remote.test/desk'/>";
            assert_eq!(outbound.route(parsed(xml).await?).await.is_ok(), link);
            if link {
                assert!(outbound.route(parsed(xml).await?).await.is_err());
                let received = remote.receive()?.ok_or("service stanza not admitted")?;
                assert_eq!(received.resolve()?.from()?.ok_or("no sender")?.as_str(), "room@echo.example.com/nick");
                assert_eq!(received.resolve()?.id()?, Some("service-remote"));
            }
            let unsupported = Outbound { domain: "covered.example.com", ..outbound };
            assert!(unsupported.route(parsed("<message from='covered.example.com' to='alice@remote.test'/>").await?).await.is_err());
            let mut registry = prometheus_client::registry::Registry::default();
            remote.metrics().register(registry.sub_registry_with_prefix("lonewolf"));
            let mut metrics = String::new();
            prometheus_client::encoding::text::encode(&mut metrics, &registry)?;
            assert!(metrics.lines().any(|line| line == "lonewolf_s2s_admission_rejections_total{reason=\"unsupported\"} 1"), "{metrics}");
            remote.remote().stop();
            assert!(outbound.route(parsed(xml).await?).await.is_err());
            work.drain().await;
            remote.finish(std::time::Instant::now() + Duration::from_secs(5)).await?;
            router.shutdown().await?;
        }
        Ok(())
    }))?
}

#[test]
fn service_unavailable_presence_is_required_only_from_a_contact_the_recipient_subscribes_to()
-> TestResult {
    use crate::router::local::RetireCause;
    use crate::router::metrics::MailboxOutcome;
    use lonewolf_auth::scram::{
        SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
    };
    use lonewolf_extension::Extensions;
    use lonewolf_extension::roster::Roster;
    use lonewolf_storage::account::{AccountWrites, NewAccount};
    use lonewolf_storage::roster::{
        RosterItem, RosterJid, RosterSubscription, RosterWrites, SubscriptionState,
    };
    use lonewolf_storage::{Storage, WriteTransaction};

    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(10), async {
        for (sender, required) in [
            ("lobby@echo.localhost/nick", false),
            ("room@echo.localhost/nick", true),
        ] {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let config = Config::default();
            let mut catalog = Extensions::default();
            catalog.register(Arc::new(Roster::default()))?;
            let route = ServiceRoute {
                domain: Arc::from("echo.localhost"),
                handler: Arc::new(RejectingService),
            };
            let router = Router::new(
                Hosts::new(&config.hosts, None)?,
                LocalRouter::new(GlobalChunkAllocator),
            )
            .with_services(BTreeMap::from([("echo.localhost".into(), route)]))
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                catalog.enable_host("localhost", ["roster"])?,
            )]));
            let handle = router.handle();
            let mut arena = Arena::try_new(ArenaConfig::default())?;
            let owner =
                AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
            let contact = Jid::parse_in("room@echo.localhost", &mut arena)?;
            let mut write = storage.begin_write().await?;
            write
                .create_account(NewAccount {
                    key: owner.clone(),
                    credentials: ScramCredentials::new(ScramVerifier::Sha1(
                        ScramSha1Verifier::new(
                            [21; 16],
                            SCRAM_POLICY_ITERATIONS,
                            [22; 20],
                            [23; 20],
                        ),
                    )),
                })
                .await?;
            write
                .put_roster_item(
                    &owner,
                    &RosterItem {
                        jid: RosterJid::from(contact.resolve(&arena)?),
                        name: None,
                        groups: Vec::new(),
                        subscription: RosterSubscription {
                            state: SubscriptionState::To,
                            pending_out: false,
                            approved: false,
                        },
                    },
                    Default::default(),
                )
                .await?;
            write.commit().await?;
            let desk = handle
                .register(&owner, Some("desk"), NonZeroUsize::MIN)
                .await?;
            desk.handle()
                .set_presence(
                    Some(0),
                    parsed("<presence from='alice@localhost/desk'/>").await?,
                    None,
                )
                .await?;
            for _ in 0..48 {
                handle
                    .route_full(parsed("<message to='alice@localhost/desk'/>").await?)
                    .await?;
            }
            for _ in 48..64 {
                handle
                    .route_presence(
                        parsed("<presence type='unavailable' from='filler@elsewhere.test/x' to='alice@localhost'/>").await?,
                        crate::router::Delivery::Required,
                    )
                    .await?;
            }
            let work = WorkGroup::new().handle();
            let outbound = Outbound {
                router: &handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
                domain: "echo.localhost",
            };
            let unavailable = parsed(&format!(
                "<presence type='unavailable' from='{sender}' to='alice@localhost'/>"
            ))
            .await?;
            outbound.route(unavailable).await?;
            if required {
                assert_eq!(
                    desk.wait_retired().await?.cause,
                    RetireCause::MailboxOverflow
                );
                assert_eq!(
                    handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
                    0
                );
            } else {
                assert!(desk.liveness().is_alive());
                assert_eq!(desk.take_queued().len(), 64);
                assert_eq!(
                    handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
                    1
                );
            }
            drop(desk);
            router.shutdown().await?;
        }
        Ok(())
    }))?
}
