// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use compio::runtime::Runtime;
use lonewolf_extension::ExtensionFuture;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::message::{
    MessageHandler, PreparedMessage, StoreFuture, StoreOutcome, UndeliverableMessage,
};
use lonewolf_extension::service::{ServiceContext, ServiceHandler};
use lonewolf_extension::{Extension, Extensions, RegistrationError, Slots};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbStorage, RedbWrite, Storage};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::{MessageType, StanzaErrorCondition, StanzaNamespace};
use parking_lot::Mutex as PlMutex;

use super::{DeliveryOutcome, MissingRecipientPolicy, deliver};
use crate::config::Config;
use crate::delivery::{WorkGroup, WorkHandle};
use crate::hosts::Hosts;
use crate::retention_fixtures::charged_len;
use crate::router::local::LocalRouter;
use crate::router::metrics::MessageOutcome as MetricOutcome;
use crate::router::{RoutedStanza, Router, RouterHandle, ServiceRoute};
use crate::stages::Stage;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct Fixture {
    _directory: tempfile::TempDir,
    storage: RedbStorage,
    router: Router<GlobalChunkAllocator>,
    handle: RouterHandle<GlobalChunkAllocator>,
    allocator: GlobalChunkAllocator,
    work: WorkHandle,
}

impl Fixture {
    fn new() -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let hosts = Hosts::new(&config.hosts, None)?;
        let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator));
        let handle = router.handle();
        Ok(Self {
            _directory: directory,
            storage,
            router,
            handle,
            allocator: GlobalChunkAllocator,
            work: WorkGroup::new().handle(),
        })
    }

    fn stage(&self) -> Stage<'_, GlobalChunkAllocator> {
        Stage {
            router: &self.handle,
            storage: &self.storage,
            allocator: &self.allocator,
            work: &self.work,
        }
    }
}

fn account(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

fn assert_message_increment(
    router: &RouterHandle<GlobalChunkAllocator>,
    before: [u64; MetricOutcome::ALL.len()],
    outcome: MetricOutcome,
) {
    for (candidate, before) in MetricOutcome::ALL.into_iter().zip(before) {
        assert_eq!(
            router.metrics().messages(candidate),
            before + u64::from(candidate == outcome)
        );
    }
}

async fn parsed(xml: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let input = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let mut parser = XmppParser::new(
        input.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4096).ok_or("invalid stanza limit")?,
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

async fn blocking_message_fixture() -> TestResult<(Fixture, AccountKey, AccountKey)> {
    use lonewolf_auth::scram::{
        SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
    };
    use lonewolf_extension::blocking::{Blocking, NAME};
    use lonewolf_extension::offline::Offline;
    use lonewolf_storage::account::{AccountWrites, NewAccount};
    use lonewolf_storage::{Storage, WriteTransaction};

    let mut fixture = Fixture::new()?;
    let mut extensions = Extensions::default();
    extensions.register(Arc::new(Blocking))?;
    extensions.register(Arc::new(Offline::new(BTreeMap::new())))?;
    fixture.router = fixture.router.with_extensions(BTreeMap::from([(
        "localhost".into(),
        extensions.enable_host("localhost", [NAME, "offline"])?,
    )]));
    fixture.handle = fixture.router.handle();
    let source = account("alice@localhost")?;
    let recipient = account("bob@localhost")?;
    let mut write = fixture.storage.begin_write().await?;
    for key in [&source, &recipient] {
        write
            .create_account(NewAccount {
                key: key.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [21; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [22; 20],
                    [23; 20],
                ))),
            })
            .await?;
    }
    write.commit().await?;
    Ok((fixture, source, recipient))
}

#[test]
fn late_direct_binding_preserves_checked_chat_fallback() -> TestResult {
    use lonewolf_storage::Storage;
    use lonewolf_storage::offline::OfflineReads;

    use super::{DeliveryAdmission, MessageRecipients, concrete_recipients, deliver_addressed};

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        for sibling in [true, false] {
            let (fixture, source, recipient) = blocking_message_fixture().await?;
            let limit = NonZeroUsize::new(2).ok_or("resource limit")?;
            let desk = if sibling {
                let desk = fixture.handle.register(&recipient, Some("desk"), limit).await?;
                desk.handle()
                    .set_presence(Some(1), parsed("<presence from='bob@localhost/desk'/>").await?, None)
                    .await?;
                Some(desk)
            } else {
                None
            };
            let stanza = parsed(
                "<message from='alice@localhost/desk' to='bob@localhost/phone' type='chat' id='fallback'/>",
            ).await?;
            let (snapshot, mut ticket) = fixture.handle.order()
                .fix(vec![source.clone(), recipient.clone()], fixture.storage.begin_read())
                .await?;
            ticket.turn().await;
            let MessageRecipients::Allowed(Some(approved)) = concrete_recipients(
                &fixture.handle,
                &fixture.allocator,
                Some(&snapshot),
                Some(&source),
                Some(&recipient),
                &stanza,
            ).await.map_err(|_| "eligibility failed")? else {
                return Err("expected checked recipients".into());
            };
            assert_eq!(approved, desk.iter().map(|session| session.session_id()).collect::<Vec<_>>());

            let phone = fixture.handle.register(&recipient, Some("phone"), limit).await?;
            phone.handle()
                .set_presence(Some(5), parsed("<presence from='bob@localhost/phone'/>").await?, None)
                .await?;
            for registration in desk.iter().chain([&phone]) {
                for entry in registration.take_queued() {
                    assert!(matches!(entry.stanza.resolve()?.stanza_type(), lonewolf_xmpp::stanza::StanzaType::Presence(_)));
                }
            }
            let outcome = deliver_addressed(
                &fixture.stage(),
                stanza,
                MessageType::Chat,
                MissingRecipientPolicy::Reject,
                DeliveryAdmission {
                    source: Some(&source),
                    liveness: None,
                    ticket: Some(ticket),
                    recipients: Some(approved),
                },
            ).await.map_err(|_| "delivery failed")?;
            let count = fixture.storage.begin_read().await?.offline_count(&recipient).await?;
            if let Some(desk) = desk {
                let DeliveryOutcome::Routed { admitted, .. } = outcome else {
                    return Err("expected the checked sibling to receive the original".into());
                };
                assert_eq!(admitted.as_slice(), [desk.session_id()]);
                let delivered = desk.take_queued();
                assert_eq!(delivered.len(), 1);
                assert_eq!(delivered[0].stanza.resolve()?.id()?, Some("fallback"));
                assert!(delivered[0].release.is_none());
                assert!(phone.take_queued().is_empty());
                assert_eq!(count, 0);
            } else {
                let DeliveryOutcome::Stored { admitted, .. } = outcome else {
                    return Err("expected ordinary offline storage".into());
                };
                assert_eq!(count, 1);
                assert_eq!(admitted.as_slice(), [phone.session_id()]);
                let rerouted = phone.take_queued();
                assert_eq!(rerouted.len(), 1);
                assert_eq!(rerouted[0].stanza.resolve()?.id()?, Some("fallback"));
                assert!(rerouted[0].release.is_some());
            }
            drop(phone);
            fixture.router.shutdown().await?;
        }
        Ok(())
    }))?
}

#[test]
fn filtered_headline_reaches_each_approved_nonnegative_resource() -> TestResult {
    use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
    use lonewolf_storage::roster::RosterJid;
    use lonewolf_storage::{Storage, WriteTransaction};

    use super::{DeliveryAdmission, MessageRecipients, concrete_recipients, deliver_addressed};

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let (fixture, source, recipient) = blocking_message_fixture().await?;
        let limit = NonZeroUsize::new(3).ok_or("resource limit")?;
        let high = fixture
            .handle
            .register(&recipient, Some("high"), limit)
            .await?;
        let low = fixture
            .handle
            .register(&recipient, Some("low"), limit)
            .await?;
        let blocked = fixture
            .handle
            .register(&recipient, Some("blocked"), limit)
            .await?;
        for (session, priority) in [(&high, 5), (&low, 0), (&blocked, 9)] {
            session
                .handle()
                .set_presence(
                    Some(priority),
                    parsed(&format!(
                        "<presence from='bob@localhost/{}'/>",
                        session.resource()
                    ))
                    .await?,
                    None,
                )
                .await?;
        }
        for session in [&high, &low, &blocked] {
            session.take_queued();
        }
        let mut arena = Arena::try_new(Default::default())?;
        let jid = Jid::parse_in("bob@localhost/blocked", &mut arena)?;
        let mut write = fixture.storage.begin_write().await?;
        write
            .change_blocklist(
                &source,
                BlockChange::Block(&[RosterJid::from(jid.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        let stanza = parsed(
            "<message from='alice@localhost/desk' to='bob@localhost' type='headline' id='fanout'/>",
        )
        .await?;
        let (snapshot, mut ticket) = fixture
            .handle
            .order()
            .fix(
                vec![source.clone(), recipient.clone()],
                fixture.storage.begin_read(),
            )
            .await?;
        ticket.turn().await;
        let MessageRecipients::Allowed(Some(approved)) = concrete_recipients(
            &fixture.handle,
            &fixture.allocator,
            Some(&snapshot),
            Some(&source),
            Some(&recipient),
            &stanza,
        )
        .await
        .map_err(|_| "eligibility failed")?
        else {
            return Err("expected checked recipients".into());
        };
        let DeliveryOutcome::Routed { admitted, .. } = deliver_addressed(
            &fixture.stage(),
            stanza,
            MessageType::Headline,
            MissingRecipientPolicy::Reject,
            DeliveryAdmission {
                source: Some(&source),
                liveness: None,
                ticket: Some(ticket),
                recipients: Some(approved),
            },
        )
        .await
        .map_err(|_| "delivery failed")?
        else {
            return Err("expected a fan-out delivery".into());
        };
        let mut selected = admitted.as_slice().to_vec();
        selected.sort_unstable();
        assert_eq!(selected, [high.session_id(), low.session_id()]);
        for session in [&high, &low] {
            let delivered = session.take_queued();
            assert_eq!(delivered.len(), 1);
            assert_eq!(delivered[0].stanza.resolve()?.id()?, Some("fanout"));
        }
        assert!(blocked.take_queued().is_empty());
        drop((high, low, blocked));
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_routes_a_chat_message_to_a_bound_resource() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let recipient = account("bob@localhost")?;
        let registration = fixture
            .handle
            .register(&recipient, Some("phone"), NonZeroUsize::MIN)
            .await?;
        let stanza = parsed(
            "<message from='alice@localhost/laptop' to='bob@localhost/phone' type='chat' id='routed'><body>Hello</body></message>",
        )
        .await?;
        let mut expected = String::new();
        stanza.resolve()?.write_xml(&mut expected)?;

        let outcome = deliver(&fixture.stage(), stanza, MessageType::Chat, MissingRecipientPolicy::Discard).await;

        assert!(matches!(outcome, Ok(DeliveryOutcome::Routed { .. })));
        let delivered = registration.recv().await.ok_or("missing routed message")?;
        let mut actual = String::new();
        delivered.stanza.resolve()?.write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        drop(registration);
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_records_each_completed_outcome_once() -> TestResult {
    use crate::router::metrics::MessageOutcome;

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let recipient = account("bob@localhost")?;
        let registration = fixture
            .handle
            .register(&recipient, Some("phone"), NonZeroUsize::MIN)
            .await?;
        for (xml, kind, outcome) in [
            (
                "<message from='alice@localhost/laptop' to='bob@localhost/phone' type='chat'/>",
                MessageType::Chat,
                MessageOutcome::Routed,
            ),
            (
                "<message from='alice@localhost/laptop' to='bob@localhost' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>",
                MessageType::Error,
                MessageOutcome::Discarded,
            ),
            (
                "<message from='alice@localhost/laptop' to='bob@localhost' type='groupchat'/>",
                MessageType::Groupchat,
                MessageOutcome::Rejected,
            ),
            (
                "<message from='alice@localhost/laptop' type='chat'/>",
                MessageType::Chat,
                MessageOutcome::Failed,
            ),
        ] {
            let result = deliver(&fixture.stage(), parsed(xml).await?, kind, MissingRecipientPolicy::Discard).await;
            match outcome {
                MessageOutcome::Routed => assert!(matches!(result, Ok(DeliveryOutcome::Routed { .. }))),
                MessageOutcome::Discarded => {
                    assert!(matches!(result, Ok(DeliveryOutcome::Discarded)))
                }
                MessageOutcome::Rejected => {
                    assert!(matches!(result, Ok(DeliveryOutcome::Rejected { .. })))
                }
                MessageOutcome::Failed => assert!(result.is_err()),
                MessageOutcome::Stored => return Err("unexpected stored outcome".into()),
            }
            assert_eq!(fixture.handle.metrics().messages(outcome), 1);
        }
        assert_eq!(fixture.handle.metrics().messages(MessageOutcome::Stored), 0);
        drop(registration);
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_rejects_a_bare_groupchat_message() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let stanza =
            parsed("<message from='alice@localhost/laptop' to='bob@localhost' type='groupchat'/>")
                .await?;

        let outcome = deliver(
            &fixture.stage(),
            stanza,
            MessageType::Groupchat,
            MissingRecipientPolicy::Discard,
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(DeliveryOutcome::Rejected {
                condition: StanzaErrorCondition::ServiceUnavailable,
                ..
            })
        ));
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

struct UncalledService;

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for UncalledService {
    fn route<'a>(
        &'a self,
        _: RoutedStanza<GlobalChunkAllocator>,
        _: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { panic!("message stage must not call service handlers") })
    }
}

#[test]
fn deliver_keeps_service_fallback_errors_separate_from_remote_errors() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new()?;
        fixture.router = fixture.router.with_services(BTreeMap::from([(
            "echo.localhost".into(),
            ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(UncalledService)),
        )]));
        fixture.handle = fixture.router.handle();
        for target in ["room@echo.localhost", "room@echo.localhost/nick"] {
            for (kind, attribute) in [
                (MessageType::Chat, "chat"),
                (MessageType::Groupchat, "groupchat"),
            ] {
                let stanza = parsed(&format!(
                    "<message from='alice@localhost/laptop' to='{target}' type='{}'/>",
                    attribute
                ))
                .await?;
                assert!(matches!(
                    deliver(
                        &fixture.stage(),
                        stanza,
                        kind,
                        MissingRecipientPolicy::Discard
                    )
                    .await,
                    Ok(DeliveryOutcome::Rejected {
                        condition: StanzaErrorCondition::ServiceUnavailable,
                        ..
                    })
                ));
            }
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_rejects_remote_bare_and_full_groupchat_messages() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        for target in ["bob@remote.example", "bob@remote.example/phone"] {
            let stanza = parsed(&format!(
                "<message from='alice@localhost/laptop' to='{target}' type='groupchat'/>"
            ))
            .await?;
            let outcome = deliver(
                &fixture.stage(),
                stanza,
                MessageType::Groupchat,
                MissingRecipientPolicy::Discard,
            )
            .await;
            assert!(matches!(
                outcome,
                Ok(DeliveryOutcome::Rejected {
                    condition: StanzaErrorCondition::RemoteServerNotFound,
                    ..
                })
            ));
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_discards_remote_bare_and_full_error_messages() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        for target in ["bob@remote.example", "bob@remote.example/phone"] {
            let stanza = parsed(&format!("<message from='alice@localhost/laptop' to='{target}' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>" )).await?;
            assert!(matches!(deliver(&fixture.stage(), stanza, MessageType::Error, MissingRecipientPolicy::Discard).await, Ok(DeliveryOutcome::Discarded)));
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_discards_an_error_message_to_an_absent_account() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let stanza = parsed(
            "<message from='alice@localhost/laptop' to='absent@localhost/phone' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>",
        )
        .await?;

        let outcome = deliver(&fixture.stage(), stanza, MessageType::Error, MissingRecipientPolicy::Discard).await;

        assert!(matches!(outcome, Ok(DeliveryOutcome::Discarded)));
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_rejects_a_chat_message_without_an_offline_handler() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new()?;
        let recipient = account("bob@localhost")?;
        let registration = fixture
            .handle
            .register(&recipient, Some("phone"), NonZeroUsize::MIN)
            .await?;
        let stanza =
            parsed("<message from='alice@localhost/laptop' to='bob@localhost' type='chat'/>")
                .await?;

        let outcome = deliver(
            &fixture.stage(),
            stanza,
            MessageType::Chat,
            MissingRecipientPolicy::Discard,
        )
        .await;

        assert!(matches!(
            outcome,
            Ok(DeliveryOutcome::Rejected {
                condition: StanzaErrorCondition::ServiceUnavailable,
                ..
            })
        ));
        assert!(registration.take_queued().is_empty());
        drop(registration);
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn offline_message_policy_is_checked_in_the_final_writer() -> TestResult {
    use lonewolf_auth::scram::{
        SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
    };
    use lonewolf_extension::blocking::{Blocking, NAME};
    use lonewolf_extension::offline::Offline;
    use lonewolf_extension::policy::Verdict;
    use lonewolf_storage::account::{AccountWrites, NewAccount};
    use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
    use lonewolf_storage::offline::OfflineReads;
    use lonewolf_storage::roster::RosterJid;
    use lonewolf_storage::{Storage, WriteTransaction};

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new()?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Blocking))?;
        extensions.register(Arc::new(Offline::new(BTreeMap::new())))?;
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", [NAME, "offline"])?,
        )]));
        fixture.handle = fixture.router.handle();
        let sender = account("alice@localhost")?;
        let receiver = account("bob@localhost")?;
        let mut write = fixture.storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: receiver.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [21; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [22; 20],
                    [23; 20],
                ))),
            })
            .await?;
        write.commit().await?;
        let message =
            parsed("<message type='chat' from='alice@localhost/desk' to='bob@localhost'/>").await?;
        let rule = RosterJid::from(message.resolve()?.from()?.ok_or("sender")?);
        let mut preceding = fixture.storage.begin_write().await?;
        preceding
            .change_blocklist(&receiver, BlockChange::Block(&[rule]))
            .await?;
        {
            let stage = fixture.stage();
            let mut storing = std::pin::pin!(super::store(
                &stage,
                message,
                MissingRecipientPolicy::Discard,
                Some(&sender),
                None
            ));
            assert!(futures_util::poll!(&mut storing).is_pending());
            preceding.commit().await?;
            let outcome = storing.await.map_err(|_| "offline admission")?;
            assert!(matches!(
                outcome,
                DeliveryOutcome::Policy {
                    verdict: Verdict::Reject {
                        condition: StanzaErrorCondition::ServiceUnavailable,
                        application: None,
                        ..
                    },
                    ..
                }
            ));
        }
        assert_eq!(
            fixture
                .storage
                .begin_read()
                .await?
                .offline_count(&receiver)
                .await?,
            0
        );
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_discards_messages_when_offline_storage_reports_no_recipient() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new()?;
        let mut extensions = lonewolf_extension::Extensions::default();
        extensions.register(Arc::new(lonewolf_extension::offline::Offline::new(BTreeMap::new())))?;
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["offline"])?,
        )]));
        fixture.handle = fixture.router.handle();
        for (kind, attribute) in [(MessageType::Normal, "normal"), (MessageType::Chat, "chat")] {
            let stanza = parsed(&format!(
                "<message from='alice@localhost/laptop' to='unknown@localhost' type='{attribute}'><body>Hello</body></message>"
            )).await?;
            let before = MetricOutcome::ALL
                .map(|outcome| fixture.handle.metrics().messages(outcome));
            assert!(matches!(
                deliver(&fixture.stage(), stanza, kind, MissingRecipientPolicy::Discard).await,
                Ok(DeliveryOutcome::Discarded)
            ));
            assert_message_increment(&fixture.handle, before, MetricOutcome::Discarded);
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn deliver_rejects_messages_when_offline_storage_reports_no_recipient() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new()?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(lonewolf_extension::offline::Offline::new(
            BTreeMap::new(),
        )))?;
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["offline"])?,
        )]));
        fixture.handle = fixture.router.handle();
        for (kind, attribute) in [(MessageType::Normal, "normal"), (MessageType::Chat, "chat")] {
            let stanza = parsed(&format!(
                "<message from='alice@localhost/laptop' to='unknown@localhost' type='{attribute}'><body>Hello</body></message>"
            )).await?;
            let mut expected = String::new();
            stanza.resolve()?.write_xml(&mut expected)?;
            let before = MetricOutcome::ALL
                .map(|outcome| fixture.handle.metrics().messages(outcome));
            let outcome = deliver(
                &fixture.stage(),
                stanza,
                kind,
                MissingRecipientPolicy::Reject,
            )
            .await
            .map_err(|_| "missing-recipient delivery failed")?;
            let DeliveryOutcome::Rejected { stanza, condition, text } = outcome else {
                return Err("expected missing-recipient rejection".into());
            };
            assert_eq!(condition, StanzaErrorCondition::ServiceUnavailable);
            assert_eq!(text, condition.default_text());
            let mut actual = String::new();
            stanza.resolve()?.write_xml(&mut actual)?;
            assert_eq!(actual, expected);
            assert_message_increment(&fixture.handle, before, MetricOutcome::Rejected);
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

struct DiscardingOffline;

impl Extension<GlobalChunkAllocator, RedbStorage> for DiscardingOffline {
    fn name(&self) -> &'static str {
        "discarding-offline"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.offline(self)
    }
}

impl MessageHandler<GlobalChunkAllocator, RedbStorage> for DiscardingOffline {
    fn store<'a>(
        &'a self,
        _: UndeliverableMessage<'a, GlobalChunkAllocator>,
        _: &'a mut RedbWrite,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> StoreFuture<'a> {
        Box::pin(async { Ok(StoreOutcome::Discarded) })
    }
}

#[derive(Default)]
struct PreparingOffline {
    fail: bool,
    prepared: AtomicBool,
    stored: AtomicBool,
    stored_with_prepared: AtomicBool,
    prepared_in_wiped_scratch: AtomicBool,
    stored_in_wiped_scratch: AtomicBool,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for PreparingOffline {
    fn name(&self) -> &'static str {
        "preparing-offline"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.offline(self)
    }
}

impl MessageHandler<GlobalChunkAllocator, RedbStorage> for PreparingOffline {
    fn prepare(
        &self,
        _: &UndeliverableMessage<'_, GlobalChunkAllocator>,
        scratch: &mut Arena<GlobalChunkAllocator>,
    ) -> Result<Option<PreparedMessage>, HandlerError> {
        self.prepared_in_wiped_scratch
            .store(scratch.wipes_on_release(), Ordering::SeqCst);
        if self.fail {
            return Err(StanzaErrorCondition::ResourceConstraint.into());
        }
        self.prepared.store(true, Ordering::SeqCst);
        Ok(Some(PreparedMessage {
            stored_at: 1,
            xml: "<message/>".to_owned(),
        }))
    }

    fn store<'a>(
        &'a self,
        message: UndeliverableMessage<'a, GlobalChunkAllocator>,
        _: &'a mut RedbWrite,
        scratch: &'a mut Arena<GlobalChunkAllocator>,
    ) -> StoreFuture<'a> {
        self.stored_in_wiped_scratch
            .store(scratch.wipes_on_release(), Ordering::SeqCst);
        let seen = self.prepared.load(Ordering::SeqCst) && message.prepared.is_some();
        self.stored.store(true, Ordering::SeqCst);
        self.stored_with_prepared.store(seen, Ordering::SeqCst);
        Box::pin(async { Ok(StoreOutcome::Discarded) })
    }
}

async fn offline_chat(
    fail: bool,
) -> TestResult<(
    Fixture,
    Arc<PreparingOffline>,
    RoutedStanza<GlobalChunkAllocator>,
)> {
    let mut fixture = Fixture::new()?;
    let handler = Arc::new(PreparingOffline {
        fail,
        ..PreparingOffline::default()
    });
    let mut extensions = Extensions::default();
    extensions.register(handler.clone())?;
    fixture.router = fixture.router.with_extensions(BTreeMap::from([(
        "localhost".into(),
        extensions.enable_host("localhost", ["preparing-offline"])?,
    )]));
    fixture.handle = fixture.router.handle();
    let stanza = parsed(
        "<message from='alice@localhost/laptop' to='bob@localhost' type='chat'><body>Hello</body></message>",
    )
    .await?;
    Ok((fixture, handler, stanza))
}

#[test]
fn offline_records_are_prepared_before_the_handler_stores_them() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let (fixture, handler, stanza) = offline_chat(false).await?;
        assert!(matches!(
            deliver(
                &fixture.stage(),
                stanza,
                MessageType::Chat,
                MissingRecipientPolicy::Discard
            )
            .await,
            Ok(DeliveryOutcome::Discarded)
        ));
        assert!(handler.prepared.load(Ordering::SeqCst));
        assert!(handler.stored_with_prepared.load(Ordering::SeqCst));
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn offline_scratch_arenas_wipe_when_the_stanza_does() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        for wipe in [false, true] {
            let (fixture, handler, stanza) = offline_chat(false).await?;
            if wipe {
                stanza.wipe_on_release();
            }
            assert!(matches!(
                deliver(
                    &fixture.stage(),
                    stanza,
                    MessageType::Chat,
                    MissingRecipientPolicy::Discard
                )
                .await,
                Ok(DeliveryOutcome::Discarded)
            ));
            assert!(handler.stored.load(Ordering::SeqCst));
            assert_eq!(
                handler.prepared_in_wiped_scratch.load(Ordering::SeqCst),
                wipe
            );
            assert_eq!(handler.stored_in_wiped_scratch.load(Ordering::SeqCst), wipe);
            fixture.router.shutdown().await?;
        }
        Ok(())
    }))?
}

#[test]
fn failed_preparation_answers_the_sender_without_beginning_a_write_transaction() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let (fixture, handler, stanza) = offline_chat(true).await?;
        let held = fixture.storage.begin_write().await?;
        let outcome = deliver(
            &fixture.stage(),
            stanza,
            MessageType::Chat,
            MissingRecipientPolicy::Discard,
        )
        .await;
        assert!(matches!(
            outcome,
            Ok(DeliveryOutcome::Rejected {
                condition: StanzaErrorCondition::ResourceConstraint,
                ..
            })
        ));
        assert!(!handler.stored.load(Ordering::SeqCst));
        drop(held);
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn genuine_offline_discards_remain_silent_under_both_missing_recipient_policies() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let mut fixture = Fixture::new()?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(DiscardingOffline))?;
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["discarding-offline"])?,
        )]));
        fixture.handle = fixture.router.handle();
        for policy in [MissingRecipientPolicy::Discard, MissingRecipientPolicy::Reject] {
            for (kind, attribute) in [(MessageType::Normal, "normal"), (MessageType::Chat, "chat")] {
                let stanza = parsed(&format!(
                    "<message from='alice@localhost/laptop' to='bob@localhost' type='{attribute}'><body>Hello</body></message>"
                )).await?;
                let before = MetricOutcome::ALL
                    .map(|outcome| fixture.handle.metrics().messages(outcome));
                assert!(matches!(
                    deliver(&fixture.stage(), stanza, kind, policy).await,
                    Ok(DeliveryOutcome::Discarded)
                ));
                assert_message_increment(&fixture.handle, before, MetricOutcome::Discarded);
            }
        }
        fixture.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn evaluate_allows_without_policies() -> TestResult {
    Runtime::new()?.block_on(async {
        use crate::stages::policy::{Check, evaluate};
        use lonewolf_extension::policy::{Direction, Verdict};
        use lonewolf_xmpp::stanza::StanzaType;

        let fixture = Fixture::new()?;
        let sender = account("alice@localhost")?;
        let recipient = account("bob@other.localhost")?;
        let stanza = parsed(
            "<message from='alice@localhost/desktop' to='bob@other.localhost/phone' type='chat'/>",
        )
        .await?;
        let view = stanza.resolve()?;
        let checks = [
            Check {
                account: &sender,
                direction: Direction::Outbound,
                peer: view.to()?.ok_or("missing to")?,
            },
            Check {
                account: &recipient,
                direction: Direction::Inbound,
                peer: view.from()?.ok_or("missing from")?,
            },
        ];
        assert_eq!(
            evaluate(
                &fixture.stage(),
                StanzaType::Message(MessageType::Chat),
                &checks
            )
            .await
            .map_err(|_| "policy evaluation failed")?,
            Verdict::Allow
        );
        assert_eq!(
            evaluate(
                &fixture.stage(),
                StanzaType::Message(MessageType::Chat),
                &[]
            )
            .await
            .map_err(|_| "policy evaluation failed")?,
            Verdict::Allow
        );
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PolicyCall {
    extension: &'static str,
    account: String,
    direction: lonewolf_extension::policy::Direction,
    snapshot: usize,
    muc_user: bool,
}

struct RecordingPolicy {
    name: &'static str,
    verdict: lonewolf_extension::policy::Verdict,
    fail: bool,
    calls: std::sync::Arc<PlMutex<Vec<PolicyCall>>>,
}

impl lonewolf_extension::Extension<GlobalChunkAllocator, RedbStorage> for RecordingPolicy {
    fn name(&self) -> &'static str {
        self.name
    }

    fn register(
        self: std::sync::Arc<Self>,
        _: &str,
        slots: &mut lonewolf_extension::Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), lonewolf_extension::RegistrationError> {
        slots.policy(self);
        Ok(())
    }
}

impl lonewolf_extension::policy::PolicyHandler<RedbStorage> for RecordingPolicy {
    fn check<'a>(
        &'a self,
        request: lonewolf_extension::policy::PolicyRequest<'a>,
        transaction: &'a lonewolf_storage::RedbRead,
    ) -> lonewolf_extension::policy::PolicyFuture<'a> {
        Box::pin(async move {
            self.calls.lock().push(PolicyCall {
                extension: self.name,
                account: request.account.as_str().into(),
                direction: request.direction,
                snapshot: std::ptr::from_ref(transaction) as usize,
                muc_user: request.muc_user,
            });
            if self.fail {
                Err(lonewolf_extension::delivery::HandlerError::Internal {
                    condition: StanzaErrorCondition::InternalServerError,
                    failure: lonewolf_extension::delivery::Failure {
                        kind: lonewolf_extension::delivery::FailureKind::Delivery,
                        operation: "test_policy",
                    },
                })
            } else {
                Ok(self.verdict)
            }
        })
    }
}

#[test]
fn evaluate_keeps_registration_and_check_order_on_one_snapshot() -> TestResult {
    Runtime::new()?.block_on(async {
        use crate::stages::policy::{Check, evaluate};
        use lonewolf_extension::Extensions;
        use lonewolf_extension::policy::{Direction, Verdict};
        use lonewolf_xmpp::stanza::ApplicationCondition;
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let mut fixture = Fixture::new()?;
        let calls = Arc::new(PlMutex::new(Vec::new()));
        let first = Verdict::Reject {
            condition: StanzaErrorCondition::NotAcceptable,
            application: Some(ApplicationCondition {
                name: "blocked",
                namespace: "urn:test:policy",
                attribute: None,
            }),
            text: None,
        };
        let mut extensions = Extensions::default();
        for (name, verdict) in [
            ("z-first", first),
            (
                "a-second",
                Verdict::Reject {
                    condition: StanzaErrorCondition::ServiceUnavailable,
                    application: None,
                    text: None,
                },
            ),
        ] {
            extensions.register(Arc::new(RecordingPolicy {
                name,
                verdict,
                fail: false,
                calls: Arc::clone(&calls),
            }))?;
        }
        fixture.router = fixture.router.with_extensions(BTreeMap::from([
            (
                "localhost".into(),
                extensions.enable_host("localhost", ["z-first", "a-second"])?,
            ),
            (
                "other.localhost".into(),
                extensions.enable_host("other.localhost", ["a-second", "z-first"])?,
            ),
        ]));
        fixture.handle = fixture.router.handle();
        let sender = account("alice@localhost")?;
        let recipient = account("bob@other.localhost")?;
        let stanza = parsed(
            "<message from='alice@localhost/desktop' to='bob@other.localhost/phone' type='chat'/>",
        )
        .await?;
        let view = stanza.resolve()?;
        let checks = [
            Check {
                account: &sender,
                direction: Direction::Outbound,
                peer: view.to()?.ok_or("missing to")?,
            },
            Check {
                account: &recipient,
                direction: Direction::Inbound,
                peer: view.from()?.ok_or("missing from")?,
            },
        ];

        assert_eq!(
            evaluate(&fixture.stage(), view.stanza_type(), &checks)
                .await
                .map_err(|_| "policy failed")?,
            first
        );
        {
            let actual = calls.lock();
            assert_eq!(actual.len(), 4);
            let snapshot = actual[0].snapshot;
            assert_eq!(
                &*actual,
                &[
                    PolicyCall {
                        extension: "z-first",
                        account: "alice@localhost".into(),
                        direction: Direction::Outbound,
                        snapshot,
                        muc_user: false,
                    },
                    PolicyCall {
                        extension: "a-second",
                        account: "alice@localhost".into(),
                        direction: Direction::Outbound,
                        snapshot,
                        muc_user: false,
                    },
                    PolicyCall {
                        extension: "a-second",
                        account: "bob@other.localhost".into(),
                        direction: Direction::Inbound,
                        snapshot,
                        muc_user: false,
                    },
                    PolicyCall {
                        extension: "z-first",
                        account: "bob@other.localhost".into(),
                        direction: Direction::Inbound,
                        snapshot,
                        muc_user: false,
                    },
                ]
            );
        }
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn only_a_message_with_a_direct_muc_user_child_is_marked() -> TestResult {
    Runtime::new()?.block_on(async {
        use crate::stages::ingress::checks::{Snapshot, check_from};
        use lonewolf_extension::policy::Verdict;

        let mut fixture = Fixture::new()?;
        let calls = Arc::new(PlMutex::new(Vec::new()));
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(RecordingPolicy {
            name: "recorder",
            verdict: Verdict::Allow,
            fail: false,
            calls: Arc::clone(&calls),
        }))?;
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["recorder"])?,
        )]));
        fixture.handle = fixture.router.handle();
        let recipient = account("alice@localhost")?;
        let transaction = fixture.storage.begin_read().await?;
        let addresses = "from='room@rooms.example/nick' to='alice@localhost/desk'";
        let marker = "<x xmlns='http://jabber.org/protocol/muc#user'/>";
        for (xml, marked) in [
            (format!("<message type='chat' {addresses}>{marker}</message>"), true),
            (format!("<message {addresses}><x xmlns='jabber:x:conference'/><x xmlns='http://jabber.org/protocol/muc#user'><invite/></x></message>"), true),
            (format!("<message type='chat' {addresses}/>"), false),
            (format!("<message type='chat' {addresses}><forwarded xmlns='urn:xmpp:forward:0'>{marker}</forwarded></message>"), false),
            (format!("<message type='chat' {addresses}><x xmlns='http://jabber.org/protocol/muc'/></message>"), false),
            (format!("<iq type='get' id='q' {addresses}>{marker}</iq>"), false),
            (format!("<presence {addresses}>{marker}</presence>"), false),
        ] {
            let stanza = parsed(&xml).await?;
            for snapshot in [Snapshot::Fresh, Snapshot::Ordered(&transaction)] {
                check_from(
                    &fixture.handle,
                    &fixture.storage,
                    None,
                    Some(&recipient),
                    &stanza.resolve()?,
                    None,
                    snapshot,
                )
                .await
                .map_err(|_| "policy check failed")?;
                let call = calls.lock().pop().ok_or("the policy was not asked")?;
                assert_eq!(call.muc_user, marked, "{xml}");
            }
        }
        drop(transaction);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn evaluate_fails_closed_and_stops_handlers_and_checks_after_drop() -> TestResult {
    Runtime::new()?.block_on(async {
        use crate::stages::policy::{Check, evaluate};
        use lonewolf_extension::Extensions;
        use lonewolf_extension::policy::{Direction, Verdict};
        use lonewolf_xmpp::stanza::{IqType, StanzaType};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let mut fixture = Fixture::new()?;
        let calls = Arc::new(PlMutex::new(Vec::new()));
        let mut extensions = Extensions::default();
        for (name, verdict, fail) in [
            ("broken", Verdict::Allow, true),
            ("drop", Verdict::Drop, false),
            ("skipped", Verdict::Allow, false),
        ] {
            extensions.register(Arc::new(RecordingPolicy {
                name,
                verdict,
                fail,
                calls: Arc::clone(&calls),
            }))?;
        }
        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["broken", "drop", "skipped"])?,
        )]));
        fixture.handle = fixture.router.handle();
        let sender = account("alice@localhost")?;
        let recipient = account("bob@localhost")?;
        let stanza = parsed(
            "<message from='alice@localhost/desktop' to='bob@localhost/phone' type='chat'/>",
        )
        .await?;
        let view = stanza.resolve()?;
        let checks = [
            Check {
                account: &sender,
                direction: Direction::Outbound,
                peer: view.to()?.ok_or("missing to")?,
            },
            Check {
                account: &recipient,
                direction: Direction::Inbound,
                peer: view.from()?.ok_or("missing from")?,
            },
        ];
        assert_eq!(
            evaluate(&fixture.stage(), view.stanza_type(), &checks)
                .await
                .map_err(|_| "policy failed")?,
            Verdict::Drop
        );
        assert_eq!(
            calls
                .lock()
                .iter()
                .map(|call| call.extension)
                .collect::<Vec<_>>(),
            ["broken", "drop"]
        );

        fixture.router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["broken"])?,
        )]));
        fixture.handle = fixture.router.handle();
        assert_eq!(
            evaluate(&fixture.stage(), view.stanza_type(), &checks[..1])
                .await
                .map_err(|_| "policy failed")?,
            Verdict::Reject {
                condition: StanzaErrorCondition::InternalServerError,
                application: None,
                text: Some(StanzaErrorCondition::InternalServerError.default_text()),
            }
        );
        assert_eq!(
            evaluate(
                &fixture.stage(),
                StanzaType::Iq(IqType::Result),
                &checks[..1]
            )
            .await
            .map_err(|_| "policy failed")?,
            Verdict::Drop
        );
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[derive(Clone)]
struct UnavailableAllocator;

unsafe impl lonewolf_util::arena::ChunkAllocator for UnavailableAllocator {
    fn allocate(
        &self,
        _: std::alloc::Layout,
    ) -> Result<lonewolf_util::arena::Chunk, lonewolf_util::arena::AllocationError> {
        Err(lonewolf_util::arena::AllocationError::Exhausted)
    }

    unsafe fn deallocate(&self, _: lonewolf_util::arena::Chunk) {
        panic!("unavailable allocator has no live chunks");
    }
}

#[test]
fn filter_audience_without_policies_does_not_allocate_an_arena() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::presence::PresenceAudience;
        use lonewolf_storage::Storage;
        use lonewolf_storage::roster::{PendingPage, RosterJid};
        use lonewolf_xmpp::stanza::{PresenceType, StanzaType};

        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(UnavailableAllocator),
        );
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let subscriber = account("bob@localhost")?;
        let contact = account("carol@other.localhost")?;
        let pending_sender = RosterJid::from(&subscriber);
        let mut pending = PendingPage::new();
        pending.start_read();
        pending.push(pending_sender.clone(), b"");
        pending.finish_read(true);
        let mut audience = PresenceAudience {
            probes: vec![
                RosterJid::from(&subscriber),
                RosterJid::from(&account("bob@remote.test")?),
            ],
            subscribers: vec![RosterJid::from(&subscriber)],
            contacts: vec![contact.clone()],
            pending: Some(pending),
        };
        let mut arena = Arena::try_new(Default::default())?;
        let sender = Jid::parse_in("alice@localhost/res", &mut arena)?;
        let transaction = storage.begin_read().await?;
        crate::stages::policy::filter_audience(
            &handle,
            &transaction,
            &UnavailableAllocator,
            &owner,
            sender.resolve(&arena)?,
            StanzaType::Presence(PresenceType::Available),
            &mut audience,
        )
        .await
        .map_err(|_| "audience filtering attempted allocation")?;
        assert_eq!(audience.subscribers, [RosterJid::from(&subscriber)]);
        assert_eq!(
            audience.probes,
            [
                RosterJid::from(&subscriber),
                RosterJid::from(&account("bob@remote.test")?)
            ]
        );
        assert_eq!(audience.contacts, [contact]);
        let page = audience.pending.ok_or("missing pending page")?;
        assert_eq!(
            page.iter().collect::<Vec<_>>(),
            [(&pending_sender, b"".as_slice())]
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn filter_audience_blocks_probes_to_component_contacts_without_federation() -> TestResult {
    use crate::component::metrics::ComponentMetrics;
    use crate::component::{credentials, registry::ComponentRegistry};
    use crate::stages::policy::filter_audience;
    use lonewolf_extension::policy::{Direction, Verdict};
    use lonewolf_extension::presence::PresenceAudience;
    use lonewolf_storage::Storage;
    use lonewolf_storage::roster::RosterJid;
    use lonewolf_xmpp::stanza::{PresenceType, StanzaType};

    Runtime::new()?.block_on(async {
        let fixture = Fixture::new()?;
        let config: Config = toml::from_str(
            "[components.domains.'irc.example.test']\nsecret='component-test-secret-0001'",
        )?;
        let registry = ComponentRegistry::new(
            &config.components,
            credentials::load(&config.components)?,
            &config.limits.components,
            ComponentMetrics::new(1, 1),
        );
        let calls = Arc::new(PlMutex::new(Vec::new()));
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(RecordingPolicy {
            name: "block-presence",
            verdict: Verdict::Drop,
            fail: false,
            calls: Arc::clone(&calls),
        }))?;
        let router = fixture
            .router
            .with_services(BTreeMap::from([(
                "irc.example.test".into(),
                ServiceRoute::component(Arc::from("irc.example.test"), registry),
            )]))
            .with_extensions(BTreeMap::from([(
                "localhost".into(),
                extensions.enable_host("localhost", ["block-presence"])?,
            )]));
        let handle = router.handle();
        assert!(!handle.federation_enabled());
        let mut arena = Arena::try_new(Default::default())?;
        let gateway = Jid::parse_in("irc.example.test", &mut arena)?;
        let server = Jid::parse_in("irc-server.example.test@irc.example.test", &mut arena)?;
        let sender = Jid::parse_in("alice@localhost/desk", &mut arena)?;
        let local = RosterJid::from(&account("bob@localhost")?);
        let non_component_remote = RosterJid::from(&account("bob@remote.test")?);
        let mut audience = PresenceAudience {
            probes: vec![
                local.clone(),
                RosterJid::from(gateway.resolve(&arena)?),
                non_component_remote.clone(),
                RosterJid::from(server.resolve(&arena)?),
            ],
            subscribers: Vec::new(),
            pending: None,
            contacts: Vec::new(),
        };
        let owner = account("alice@localhost")?;
        let read = fixture.storage.begin_read().await?;
        filter_audience(
            &handle,
            &read,
            &GlobalChunkAllocator,
            &owner,
            sender.resolve(&arena)?,
            StanzaType::Presence(PresenceType::Available),
            &mut audience,
        )
        .await
        .map_err(|_| "audience filtering failed")?;
        assert_eq!(audience.probes, [local, non_component_remote]);
        let calls = std::mem::take(&mut *calls.lock());
        assert_eq!(calls.len(), 2);
        for call in calls {
            assert_eq!(call.account, owner.as_str());
            assert_eq!(call.direction, Direction::Outbound);
        }
        router.shutdown().await?;
        Ok(())
    })
}

struct RecordingArchive {
    selected: bool,
    outcome: lonewolf_extension::archive::ArchiveOutcome,
    calls: std::sync::atomic::AtomicUsize,
}

impl lonewolf_extension::Extension<GlobalChunkAllocator, RedbStorage> for RecordingArchive {
    fn name(&self) -> &'static str {
        "recording-archive"
    }

    fn register(
        self: std::sync::Arc<Self>,
        _: &str,
        slots: &mut lonewolf_extension::Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), lonewolf_extension::RegistrationError> {
        slots.archive(self)
    }
}

impl lonewolf_extension::archive::ArchiveHandler<GlobalChunkAllocator, RedbStorage>
    for RecordingArchive
{
    fn selects(
        &self,
        _: &lonewolf_extension::archive::ArchiveRequest<'_, GlobalChunkAllocator>,
    ) -> bool {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.selected
    }

    fn archive<'a>(
        &'a self,
        _: lonewolf_extension::archive::ArchiveRequest<'a, GlobalChunkAllocator>,
        _: &'a mut lonewolf_storage::RedbWrite,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> lonewolf_extension::archive::ArchiveFuture<'a> {
        self.calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Box::pin(async { Ok(self.outcome) })
    }
}

fn archive_fixture(
    selected: bool,
    outcome: lonewolf_extension::archive::ArchiveOutcome,
) -> TestResult<(Fixture, std::sync::Arc<RecordingArchive>)> {
    let mut fixture = Fixture::new()?;
    let handler = std::sync::Arc::new(RecordingArchive {
        selected,
        outcome,
        calls: std::sync::atomic::AtomicUsize::new(0),
    });
    let mut extensions = lonewolf_extension::Extensions::default();
    extensions.register(handler.clone())?;
    fixture.router = fixture
        .router
        .with_extensions(std::collections::BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["recording-archive"])?,
        )]));
    fixture.handle = fixture.router.handle();
    Ok((fixture, handler))
}

#[test]
fn stamping_adds_the_received_id_and_removes_spoofed_ones() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::archive::{ArchiveId, ArchiveOutcome};
        use crate::stages::archive::{ArchiveStep, archive};

        let (fixture, handler) = archive_fixture(true, ArchiveOutcome::Archived(ArchiveId::new(7)))?;
        let recipient = account("bob@localhost")?;
        let stanza = parsed("<message from='alice@localhost/res' to='bob@localhost' type='chat'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='spoof'/><stanza-id xmlns='urn:xmpp:sid:0' by='other@example.org' id='foreign'/></message>").await?;
        let ArchiveStep::Accepted(archived) = archive(&fixture.stage(), stanza, None, Some(&recipient)).await.map_err(|_| "archive failed")? else {
            return Err("archive rejected message".into());
        };
        assert_eq!(archived.sent, None);
        assert_eq!(archived.received, Some(ArchiveId::new(7)));
        let view = archived.stanza.resolve()?;
        let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
        assert_eq!(children.len(), 2);
        for (child, (id, by)) in children.iter().zip([("foreign", "other@example.org"), ("7", "bob@localhost")]) {
            assert_eq!(child.name(), "stanza-id");
            assert_eq!(child.namespace(), "urn:xmpp:sid:0");
            assert_eq!(child.attribute("id", "")?, Some(id));
            assert_eq!(child.attribute("by", "")?, Some(by));
        }
        assert_eq!(handler.calls.load(std::sync::atomic::Ordering::Relaxed), 2);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn error_messages_are_never_archived() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::archive::{ArchiveId, ArchiveOutcome};
        use crate::stages::archive::{ArchiveStep, archive};

        let (fixture, handler) = archive_fixture(true, ArchiveOutcome::Archived(ArchiveId::new(7)))?;
        let sender = account("alice@localhost")?;
        let recipient = account("bob@localhost")?;
        let stanza = parsed("<message from='alice@localhost/res' to='bob@localhost' type='error'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='original'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>").await?;
        let mut expected = String::new();
        stanza.resolve()?.write_xml(&mut expected)?;
        let ArchiveStep::Accepted(archived) = archive(&fixture.stage(), stanza, Some(&sender), Some(&recipient)).await.map_err(|_| "archive failed")? else {
            return Err("archive rejected error message".into());
        };
        assert_eq!(archived.sent, None);
        assert_eq!(archived.received, None);
        let mut actual = String::new();
        archived.stanza.resolve()?.write_xml(&mut actual)?;
        assert_eq!(actual, expected);
        assert_eq!(handler.calls.load(std::sync::atomic::Ordering::Relaxed), 0);
        fixture.router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn unselected_and_skipped_archives_remove_spoofed_ids_without_stamping() -> TestResult {
    Runtime::new()?.block_on(async {
        use lonewolf_extension::archive::ArchiveOutcome;
        use crate::stages::archive::{ArchiveStep, archive};

        for selected in [false, true] {
            let (fixture, handler) = archive_fixture(selected, ArchiveOutcome::Skipped)?;
            let recipient = account("bob@localhost")?;
            let stanza = parsed("<message from='alice@localhost/res' to='bob@localhost' type='chat'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='spoof'/><stanza-id xmlns='urn:xmpp:sid:0' by='other@example.org' id='foreign'/></message>").await?;
            let ArchiveStep::Accepted(archived) = archive(&fixture.stage(), stanza, None, Some(&recipient)).await.map_err(|_| "archive failed")? else {
                return Err("archive rejected message".into());
            };
            assert_eq!(archived.sent, None);
            assert_eq!(archived.received, None);
            let view = archived.stanza.resolve()?;
            let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].attribute("by", "")?, Some("other@example.org"));
            assert_eq!(handler.calls.load(std::sync::atomic::Ordering::Relaxed), if selected { 2 } else { 1 });
            fixture.router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn remote_message_admission_preserves_error_and_headline_rules() -> TestResult {
    use crate::router::Admitted;
    use crate::s2s::outbound::RemoteFailure;
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        for target in ["bob@remote.test", "bob@remote.test/phone"] {
            for kind in [MessageType::Chat, MessageType::Error, MessageType::Headline] {
                for mode in ["success", "busy", "unsupported", "not_found", "timeout", "stopped", "disabled"] {
                    let fixture = Fixture::new()?;
                    let initial = match mode {
                        "not_found" => AdmissionState::Backoff(RemoteFailure::NotFound),
                        "timeout" => AdmissionState::Backoff(RemoteFailure::Timeout),
                        _ => AdmissionState::Link,
                    };
                    let mut remote = RemoteFixture::new(initial)?;
                    let router = Router::new(remote.hosts(), LocalRouter::new(GlobalChunkAllocator));
                    let router = if mode == "disabled" { router } else { router.with_remote(remote.remote()) };
                    let handle = router.handle();
                    let stage = Stage { router: &handle, ..fixture.stage() };
                    let sender = if mode == "unsupported" { "alice@localhost/laptop" } else { "alice@example.com/laptop" };
                    let error = if kind == MessageType::Error { "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>" } else { "" };
                    let xml = format!("<message from='{sender}' to='{target}' type='{}' id='remote'><body>Hello</body>{error}</message>", lonewolf_xmpp::stanza::StanzaType::Message(kind).as_str().ok_or("message type")?);
                    let stanza = parsed(&xml).await?;
                    let mut expected = String::new();
                    stanza.resolve()?.write_xml(&mut expected)?;
                    let charged = charged_len(&stanza, StanzaNamespace::Server, usize::MAX).ok_or("charge")?;
                    let filler = parsed("<message from='alice@example.com/laptop' to='bob@remote.test' id='filler'/>").await?;
                    let filler_charge = charged_len(&filler, StanzaNamespace::Server, usize::MAX).ok_or("charge")?;
                    if mode == "busy" {
                        handle.route_remote(filler)?;
                        assert_eq!(remote.occupancy(), (1, filler_charge));
                    } else if mode == "stopped" {
                        remote.remote().stop();
                    }
                    let before = remote.occupancy();
                    if mode == "success" {
                        let release = crate::router::StoredRelease {
                            handler: Arc::new(lonewolf_extension::offline::Offline::new(Default::default())),
                            sequence: lonewolf_storage::offline::OfflineSequence::new(7),
                        };
                        assert_eq!(handle.route_stored_message(stanza.clone(), release).await, Err(crate::router::RouterError::InvalidTarget));
                        assert_eq!(remote.occupancy(), before);
                    }
                    let outcome = deliver(&stage, stanza, kind, MissingRecipientPolicy::Discard).await;
                    if mode == "success" {
                        assert!(matches!(outcome, Ok(DeliveryOutcome::Routed { admitted: Admitted::None, .. })), "{target} {kind:?} {mode}");
                        assert_eq!(remote.occupancy(), (1, charged));
                        let snapshot = remote.snapshot();
                        assert_eq!((snapshot.connecting, snapshot.ready, snapshot.queued_stanzas, snapshot.queued_bytes), (1, 0, 1, charged as u64));
                        let delivered = remote.receive()?.ok_or("missing remote message")?;
                        let mut actual = String::new();
                        delivered.resolve()?.write_xml(&mut actual)?;
                        assert_eq!(actual, expected);
                    } else if kind == MessageType::Error {
                        assert!(matches!(outcome, Ok(DeliveryOutcome::Discarded)), "{target} {kind:?} {mode}");
                        assert_eq!(remote.occupancy(), before);
                    } else if mode == "stopped" {
                        assert!(outcome.is_err());
                    } else {
                        let expected = match mode {
                            "busy" => StanzaErrorCondition::ResourceConstraint,
                            "timeout" => StanzaErrorCondition::RemoteServerTimeout,
                            _ => StanzaErrorCondition::RemoteServerNotFound,
                        };
                        assert!(matches!(outcome, Ok(DeliveryOutcome::Rejected { condition, .. }) if condition == expected), "{target} {kind:?} {mode}");
                        assert_eq!(remote.occupancy(), before);
                    }
                    if mode == "busy" {
                        assert_eq!(remote.receive()?.ok_or("missing filler")?.resolve()?.id()?, Some("filler"));
                    }
                    if !matches!(mode, "not_found" | "timeout") {
                        assert!(remote.receive()?.is_none());
                    } else {
                        assert_eq!(remote.snapshot().backoff, 1);
                    }
                    assert_eq!(remote.occupancy(), (0, 0));
                    remote.finish(std::time::Instant::now() + Duration::from_secs(5)).await?;
                    assert_eq!(remote.occupancy(), (0, 0));
                    router.shutdown().await?;
                    fixture.router.shutdown().await?;
                }
            }
        }
        Ok(())
    }))?
}

#[test]
fn filter_pending_keeps_the_cursor_and_drops_refused_senders() -> TestResult {
    use lonewolf_extension::policy::{
        Direction, PolicyFuture, PolicyHandler, PolicyRequest, Verdict,
    };
    use lonewolf_storage::Storage;
    use lonewolf_storage::roster::{PendingPage, RosterJid};
    use lonewolf_xmpp::stanza::{PresenceType, StanzaType};

    struct PendingPolicy;
    impl lonewolf_extension::Extension<GlobalChunkAllocator, RedbStorage> for PendingPolicy {
        fn name(&self) -> &'static str {
            "pending-test-policy"
        }

        fn register(
            self: Arc<Self>,
            _: &str,
            slots: &mut lonewolf_extension::Slots<'_, GlobalChunkAllocator, RedbStorage>,
        ) -> Result<(), lonewolf_extension::RegistrationError> {
            slots.policy(self);
            Ok(())
        }
    }
    impl PolicyHandler<RedbStorage> for PendingPolicy {
        fn check<'a>(
            &'a self,
            request: PolicyRequest<'a>,
            _: &'a lonewolf_storage::RedbRead,
        ) -> PolicyFuture<'a> {
            Box::pin(async move {
                assert_eq!(request.direction, Direction::Inbound);
                assert_eq!(request.account.as_str(), "alice@localhost");
                assert_eq!(request.kind, StanzaType::Presence(PresenceType::Available));
                Ok(match request.peer.as_str() {
                    "bob@localhost" => Verdict::Allow,
                    "spammer@localhost" => Verdict::Drop,
                    peer => panic!("unexpected policy check for {peer}"),
                })
            })
        }
    }

    Runtime::new()?.block_on(async {
        let fixture = Fixture::new()?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(PendingPolicy))?;
        let router = fixture.router.with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", ["pending-test-policy"])?,
        )]));
        let owner = account("alice@localhost")?;
        let allowed = RosterJid::from(&account("bob@localhost")?);
        let refused = RosterJid::from(&account("spammer@localhost")?);
        let owner_jid = RosterJid::from(&owner);
        let mut page = PendingPage::new();
        page.start_read();
        for sender in [&owner_jid, &allowed, &refused] {
            page.push(sender.clone(), sender.as_str().as_bytes());
        }
        page.finish_read(false);
        let bytes = page.byte_len();

        let transaction = fixture.storage.begin_read().await?;
        crate::stages::policy::filter_pending(
            &router.handle(),
            &transaction,
            &GlobalChunkAllocator,
            (&owner, None),
            StanzaType::Presence(PresenceType::Available),
            &mut page,
        )
        .await
        .map_err(|_| "pending policy filter failed")?;

        assert_eq!(
            page.iter().collect::<Vec<_>>(),
            [
                (&owner_jid, owner_jid.as_str().as_bytes()),
                (&allowed, allowed.as_str().as_bytes())
            ],
        );
        assert_eq!(page.resume_after(), Some(&refused));
        assert_eq!(page.read_len(), 3);
        assert_eq!(page.byte_len(), bytes);
        assert!(!page.is_complete());
        router.shutdown().await?;
        Ok(())
    })
}
