// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::poll;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::offline::{Offline, OfflineLimits};
use lonewolf_extension::service::ServiceHandler;
use lonewolf_extension::vcard::VCard;
use lonewolf_extension::{ExtensionFuture, Extensions};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::offline::OfflineReads;
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::vcard::{VCardQuota, VCardReads, VCardWrites};
use lonewolf_storage::{Storage, WriteTransaction};
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

use super::tests::{assert_sent, federating_service_hosts};
use super::*;
use crate::config::Config;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::{MailboxBudget, Registration, Router};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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

fn credentials() -> ScramCredentials {
    ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
        [21; 16],
        SCRAM_POLICY_ITERATIONS,
        [22; 20],
        [23; 20],
    )))
}

fn blocking_router() -> TestResult<Router<GlobalChunkAllocator>> {
    let config = Config::default();
    let mut catalog = Extensions::default();
    catalog.register(Arc::new(Blocking))?;
    Ok(Router::new(
        Hosts::new(&config.hosts, None)?,
        LocalRouter::new(GlobalChunkAllocator),
    )
    .with_services(BTreeMap::from([(
        "echo.localhost".into(),
        ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(Silent)),
    )]))
    .with_extensions(BTreeMap::from([(
        "localhost".into(),
        catalog.enable_host("localhost", ["blocking"])?,
    )])))
}

async fn alice_blocks_the_room(storage: &RedbStorage) -> TestResult<AccountKey> {
    let mut arena = lonewolf_util::arena::Arena::try_new(ArenaConfig::default())?;
    let owner =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let blocked = Jid::parse_in("room@echo.localhost", &mut arena)?;
    let mut write = storage.begin_write().await?;
    write
        .create_account(NewAccount {
            key: owner.clone(),
            credentials: credentials(),
        })
        .await?;
    write
        .change_blocklist(
            &owner,
            BlockChange::Block(&[RosterJid::from(blocked.resolve(&arena)?)]),
        )
        .await?;
    write.commit().await?;
    Ok(owner)
}

#[test]
fn handler_routing_keeps_reporting_success_for_a_missing_resource_of_a_blocker() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let router = blocking_router()?;
        let handle = router.handle();
        alice_blocks_the_room(&storage).await?;
        let work = WorkGroup::new().handle();
        let outbound = Outbound {
            router: &handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
            domain: "echo.localhost",
            component_reply: None,
        };
        for xml in [
            concat!(
                "<message type='error' from='room@echo.localhost/nick' to='alice@localhost/desk'>",
                "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>",
                "</message>"
            ),
            "<iq type='result' id='r' from='room@echo.localhost/nick' to='alice@localhost/desk'/>",
        ] {
            assert!(outbound.route(parsed(xml).await?).await.is_ok(), "{xml}");
        }
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_send_to_a_missing_resource_of_a_blocker_is_gone() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let router = blocking_router()?;
        let handle = router.handle();
        let alice = alice_blocks_the_room(&storage).await?;
        let other = handle
            .register(&alice, Some("other"), NonZeroUsize::MIN)
            .await?;
        let work = WorkGroup::new().handle();
        let sender = Outbound {
            router: &handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
            domain: "echo.localhost",
            component_reply: None,
        }
        .sender()
        .ok_or("outbound without a sender")?;
        for xml in [
            "<message type='groupchat' id='m' from='room@echo.localhost/nick' to='alice@localhost/desk'/>",
            "<presence id='p' from='room@echo.localhost/nick' to='alice@localhost/desk'/>",
            concat!(
                "<message type='error' id='e' from='room@echo.localhost/nick' to='alice@localhost/desk'>",
                "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>",
                "</message>"
            ),
        ] {
            assert_eq!(sender.send(parsed(xml).await?).await, Sent::Gone, "{xml}");
        }
        assert!(other.take_queued().is_empty());
        let metrics = handle.metrics();
        assert_eq!(metrics.service_stanzas(ServiceStanzaOutcome::Gone), 3);
        assert_eq!(metrics.messages(MessageOutcome::Rejected), 1);
        assert_eq!(metrics.messages(MessageOutcome::Discarded), 1);
        drop(other);
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn service_unavailable_presence_never_retires_a_resource() -> TestResult {
    use crate::router::metrics::MailboxOutcome;
    use lonewolf_extension::roster::Roster;
    use lonewolf_storage::roster::{
        RosterItem, RosterSubscription, RosterWrites, SubscriptionState,
    };

    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let mut catalog = Extensions::default();
        catalog.register(Arc::new(Roster::default()))?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator)
                .with_mailbox_budget(MailboxBudget::entries(48, 64)),
        )
        .with_services(BTreeMap::from([(
            "echo.localhost".into(),
            ServiceRoute::extension(Arc::from("echo.localhost"), Arc::new(Silent)),
        )]))
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            catalog.enable_host("localhost", ["roster"])?,
        )]));
        let handle = router.handle();
        let mut arena = lonewolf_util::arena::Arena::try_new(ArenaConfig::default())?;
        let owner = AccountKey::try_from(
            Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?,
        )?;
        let contact = Jid::parse_in("room@echo.localhost", &mut arena)?;
        let mut write = storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: credentials(),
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
                    parsed("<presence type='unavailable' from='alice@localhost/tablet' to='alice@localhost'/>").await?,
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
            component_reply: None,
        };
        let unavailable = parsed(
            "<presence type='unavailable' from='room@echo.localhost/nick' to='alice@localhost'/>",
        )
        .await?;
        outbound
            .route(unavailable)
            .await
            .map_err(|_| "service route failed")?;
        assert!(desk.liveness().is_alive());
        assert_eq!(desk.take_queued().len(), 64);
        assert_eq!(
            handle.metrics().mailbox_rejections(MailboxOutcome::Dropped),
            1
        );
        drop(desk);
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn drain_services_waits_for_a_send_in_flight() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let mut router = blocking_router()?;
        let handle = router.handle();
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let alice =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let registration = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let work = WorkGroup::new().handle();
        let sender = Outbound {
            router: &handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
            domain: "echo.localhost",
            component_reply: None,
        }
        .sender()
        .ok_or("outbound without a sender")?;
        let ((), global) = handle
            .order()
            .fix_all(async { Ok::<_, Infallible>(()) })
            .await?;
        let stanza =
            parsed("<presence from='room@echo.localhost/nick' to='alice@localhost/desk'/>").await?;
        let mut send = pin!(sender.send(stanza));
        assert!(
            compio::time::timeout(Duration::from_millis(50), send.as_mut())
                .await
                .is_err(),
            "the send finished before its order ticket's turn"
        );
        assert!(
            poll!(pin!(router.drain_services())).is_pending(),
            "the drain finished while a send was in flight"
        );
        drop(global);
        assert_eq!(send.await, Sent::Delivered);
        router.drain_services().await;
        assert_eq!(registration.take_queued().len(), 1);
        drop(registration);
        router.shutdown().await?;
        Ok(())
    }))?
}

const CONFERENCE: &str = "conference.localhost";
const ROOM_OCCUPANT: &str = "room@conference.localhost/nick";
const ALICE_CARD: &str =
    "<vCard xmlns='vcard-temp' xml:lang='' xml:space='default'><FN>Alice</FN></vCard>";
const VCARD_GET: &str = "<iq type='get' id='card' from='room@conference.localhost/nick' to='alice@localhost'><vCard xmlns='vcard-temp'/></iq>";

type SendOnce = (
    RoutedStanza<GlobalChunkAllocator>,
    async_channel::Sender<Sent>,
);

struct Recorder {
    answers: async_channel::Sender<RoutedStanza<GlobalChunkAllocator>>,
    send_once: Mutex<Option<SendOnce>>,
}

impl ServiceHandler<GlobalChunkAllocator, RedbStorage> for Recorder {
    fn route<'a>(
        &'a self,
        stanza: RoutedStanza<GlobalChunkAllocator>,
        context: ServiceContext<'a, GlobalChunkAllocator, RedbStorage>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let internal = || HandlerError::from(StanzaErrorCondition::InternalServerError);
            let send_once = self.send_once.lock().map_err(|_| internal())?.take();
            if let Some((request, sent)) = send_once {
                let sender = context.outbound.sender().ok_or_else(internal)?;
                sent.try_send(sender.send(request).await)
                    .map_err(|_| internal())?;
            }
            self.answers.try_send(stanza).map_err(|_| internal())?;
            Ok(())
        })
    }
}

struct Conference {
    _directory: tempfile::TempDir,
    storage: RedbStorage,
    router: Router<GlobalChunkAllocator>,
    handle: RouterHandle<GlobalChunkAllocator>,
    work: WorkHandle,
    alice: AccountKey,
    answers: async_channel::Receiver<RoutedStanza<GlobalChunkAllocator>>,
}

impl Conference {
    async fn new(send_once: Option<SendOnce>) -> TestResult<Self> {
        Self::with_enabled(send_once, &["vcard", "blocking"], OfflineLimits::default()).await
    }

    async fn with_offline() -> TestResult<Self> {
        Self::with_offline_limits(OfflineLimits::default()).await
    }

    async fn with_offline_limits(limits: OfflineLimits) -> TestResult<Self> {
        Self::with_enabled(None, &["vcard", "blocking", "offline"], limits).await
    }

    async fn with_enabled(
        send_once: Option<SendOnce>,
        enabled: &[&str],
        offline: OfflineLimits,
    ) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let mut catalog = Extensions::default();
        catalog.register(Arc::new(VCard::default()))?;
        catalog.register(Arc::new(Blocking))?;
        catalog.register(Arc::new(Offline::new(BTreeMap::from([(
            "localhost".into(),
            offline,
        )]))))?;
        let (record, answers) = async_channel::unbounded();
        let recorder = Recorder {
            answers: record,
            send_once: Mutex::new(send_once),
        };
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_services(BTreeMap::from([(
            CONFERENCE.into(),
            ServiceRoute::extension(Arc::from(CONFERENCE), Arc::new(recorder)),
        )]))
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            catalog.enable_host("localhost", enabled.iter().copied())?,
        )]));
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let alice =
            AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
        let mut write = storage.begin_write().await?;
        write
            .create_account(NewAccount {
                key: alice.clone(),
                credentials: credentials(),
            })
            .await?;
        write
            .replace_vcard(&alice, ALICE_CARD, VCardQuota::default())
            .await?;
        write.commit().await?;
        let handle = router.handle();
        Ok(Self {
            _directory: directory,
            storage,
            router,
            handle,
            work: WorkGroup::new().handle(),
            alice,
            answers,
        })
    }

    fn sender(&self) -> TestResult<Arc<dyn ServiceSender<GlobalChunkAllocator>>> {
        Ok(Outbound {
            router: &self.handle,
            storage: &self.storage,
            allocator: &GlobalChunkAllocator,
            work: &self.work,
            domain: CONFERENCE,
            component_reply: None,
        }
        .sender()
        .ok_or("outbound without a sender")?)
    }

    fn answer(&self) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
        Ok(self.answers.try_recv()?)
    }

    async fn available(
        &self,
        resource: &str,
        priority: i8,
    ) -> TestResult<Registration<GlobalChunkAllocator>> {
        let registration = self
            .handle
            .register(
                &self.alice,
                Some(resource),
                NonZeroUsize::new(2).ok_or("zero resource limit")?,
            )
            .await?;
        registration
            .handle()
            .set_presence(
                Some(priority),
                parsed(&format!("<presence from='alice@localhost/{resource}'/>")).await?,
                None,
            )
            .await?;
        registration.take_queued();
        Ok(registration)
    }

    async fn block_the_room(&self) -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let room = Jid::parse_in(ROOM, &mut arena)?;
        let mut write = self.storage.begin_write().await?;
        write
            .change_blocklist(
                &self.alice,
                BlockChange::Block(&[RosterJid::from(room.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        Ok(())
    }

    async fn stored_card(&self) -> TestResult<String> {
        let card = self
            .storage
            .begin_read()
            .await?
            .vcard(&self.alice)
            .await?
            .ok_or("alice has no vCard")?;
        Ok(card.xml.to_string())
    }
}

fn assert_answer(
    answer: &RoutedStanza<GlobalChunkAllocator>,
    kind: IqType,
    from: &str,
    id: &str,
) -> TestResult {
    let view = answer.resolve()?;
    assert_eq!(view.stanza_type(), StanzaType::Iq(kind));
    assert_eq!(view.from()?.ok_or("answer without from")?.as_str(), from);
    assert_eq!(
        view.to()?.ok_or("answer without to")?.as_str(),
        ROOM_OCCUPANT
    );
    assert_eq!(view.id()?, Some(id));
    Ok(())
}

fn assert_error_condition(
    answer: &RoutedStanza<GlobalChunkAllocator>,
    condition: &str,
) -> TestResult {
    let view = answer.resolve()?;
    let error = view
        .child("error", "jabber:client")?
        .ok_or("answer without error")?;
    assert!(
        error
            .child(condition, "urn:ietf:params:xml:ns:xmpp-stanzas")?
            .is_some(),
        "expected {condition}"
    );
    Ok(())
}

#[test]
fn a_service_iq_get_to_a_local_bare_jid_is_answered_to_the_service() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let sender = conference.sender()?;
        assert_eq!(sender.send(parsed(VCARD_GET).await?).await, Sent::Delivered);
        let answer = conference.answer()?;
        assert!(conference.answers.is_empty(), "more than one answer");
        assert_answer(&answer, IqType::Result, "alice@localhost", "card")?;
        let view = answer.resolve()?;
        let card = view
            .child("vCard", "vcard-temp")?
            .ok_or("answer without vCard")?;
        assert_eq!(
            card.child("FN", "vcard-temp")?
                .ok_or("vCard without FN")?
                .text()?,
            Some("Alice")
        );
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_iq_set_to_a_local_bare_jid_gets_the_iq_stage_error() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let sender = conference.sender()?;
        let set = concat!(
            "<iq type='set' id='replace' from='room@conference.localhost/nick' to='alice@localhost'>",
            "<vCard xmlns='vcard-temp'><FN>Mallory</FN></vCard></iq>"
        );
        assert_eq!(sender.send(parsed(set).await?).await, Sent::Delivered);
        let answer = conference.answer()?;
        assert!(conference.answers.is_empty(), "more than one answer");
        assert_answer(&answer, IqType::Error, "alice@localhost", "replace")?;
        assert_error_condition(&answer, "forbidden")?;
        assert_eq!(conference.stored_card().await?, ALICE_CARD);
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_iq_to_a_missing_local_account_is_answered_with_an_error_to_the_service() -> TestResult
{
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let sender = conference.sender()?;
        let get = "<iq type='get' id='missing' from='room@conference.localhost/nick' to='bob@localhost'><vCard xmlns='vcard-temp'/></iq>";
        assert_eq!(sender.send(parsed(get).await?).await, Sent::Delivered);
        let answer = conference.answer()?;
        assert!(conference.answers.is_empty(), "more than one answer");
        assert_answer(&answer, IqType::Error, "bob@localhost", "missing")?;
        assert_error_condition(&answer, "service-unavailable")?;
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_iq_get_to_a_local_blocker_gets_the_policy_error() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let room = Jid::parse_in(ROOM_OCCUPANT, &mut arena)?;
        let mut write = conference.storage.begin_write().await?;
        write
            .change_blocklist(
                &conference.alice,
                BlockChange::Block(&[RosterJid::from(room.resolve(&arena)?)]),
            )
            .await?;
        write.commit().await?;
        let sender = conference.sender()?;
        assert_eq!(sender.send(parsed(VCARD_GET).await?).await, Sent::Delivered);
        let answer = conference.answer()?;
        assert!(conference.answers.is_empty(), "more than one answer");
        assert_answer(&answer, IqType::Error, "alice@localhost", "card")?;
        assert_error_condition(&answer, "service-unavailable")?;
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_iq_request_to_a_domain_jid_is_still_failed() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let sender = conference.sender()?;
        for xml in [
            "<iq type='get' id='server' from='room@conference.localhost/nick' to='localhost'><vCard xmlns='vcard-temp'/></iq>",
            "<iq type='set' id='server' from='room@conference.localhost/nick' to='localhost'><vCard xmlns='vcard-temp'/></iq>",
            "<iq type='get' id='remote' from='room@conference.localhost/nick' to='remote.test'><vCard xmlns='vcard-temp'/></iq>",
        ] {
            assert_eq!(sender.send(parsed(xml).await?).await, Sent::Failed, "{xml}");
        }
        assert!(conference.answers.is_empty());
        assert_eq!(
            conference
                .handle
                .metrics()
                .service_stanzas(ServiceStanzaOutcome::Failed),
            3
        );
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

const ROOM: &str = "room@conference.localhost";
const SERVICE_UNAVAILABLE: &str = "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>";
const NORMAL_TO_ALICE: &str = "<message type='normal' id='invite' from='room@conference.localhost' to='alice@localhost'><x xmlns='http://jabber.org/protocol/muc#user'/></message>";

fn assert_from_the_room(stanza: &RoutedStanza<GlobalChunkAllocator>, id: &str) -> TestResult {
    let view = stanza.resolve()?;
    assert_eq!(view.stanza_type(), StanzaType::Message(MessageType::Normal));
    assert_eq!(view.id()?, Some(id));
    assert_eq!(view.from()?.ok_or("message without from")?.as_str(), ROOM);
    assert_eq!(
        view.to()?.ok_or("message without to")?.as_str(),
        "alice@localhost"
    );
    assert!(
        view.child("x", "http://jabber.org/protocol/muc#user")?
            .is_some(),
        "payload lost"
    );
    Ok(())
}

#[test]
fn a_service_normal_message_to_a_local_bare_jid_reaches_the_highest_priority_resource() -> TestResult
{
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let desk = conference.available("desk", 1).await?;
        let phone = conference.available("phone", 5).await?;
        desk.take_queued();
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Delivered,
            ServiceStanzaOutcome::Delivered,
        )
        .await?;
        let delivered = phone.take_queued();
        assert_eq!(delivered.len(), 1);
        assert_from_the_room(&delivered[0].stanza, "invite")?;
        assert!(desk.take_queued().is_empty(), "a lower priority got it");
        assert!(conference.answers.is_empty());
        drop((desk, phone, sender));
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_message_without_a_type_to_a_bare_jid_is_sent_as_normal() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let desk = conference.available("desk", 0).await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            "<message id='untyped' from='room@conference.localhost' to='alice@localhost'><x xmlns='http://jabber.org/protocol/muc#user'/></message>",
            Sent::Delivered,
            ServiceStanzaOutcome::Delivered,
        )
        .await?;
        let delivered = desk.take_queued();
        assert_eq!(delivered.len(), 1);
        assert_from_the_room(&delivered[0].stanza, "untyped")?;
        drop((desk, sender));
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_to_an_offline_account_is_stored_for_its_next_session() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::with_offline().await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Delivered,
            ServiceStanzaOutcome::Delivered,
        )
        .await?;
        let stored = conference
            .storage
            .begin_read()
            .await?
            .offline_messages(&conference.alice)
            .await?;
        assert_eq!(stored.len(), 1);
        let replayed = parsed(std::str::from_utf8(&stored[0].stanza)?).await?;
        assert_from_the_room(&replayed, "invite")?;
        assert!(conference.answers.is_empty());
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_beyond_the_offline_quota_is_failed() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::with_offline_limits(OfflineLimits {
            max_messages_per_account: NonZeroU32::MIN,
        })
        .await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Delivered,
            ServiceStanzaOutcome::Delivered,
        )
        .await?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Failed,
            ServiceStanzaOutcome::Failed,
        )
        .await?;
        let stored = conference
            .storage
            .begin_read()
            .await?
            .offline_count(&conference.alice)
            .await?;
        assert_eq!(stored, 1);
        assert!(conference.answers.is_empty());
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_to_a_missing_account_is_gone_without_an_error_to_the_service()
-> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::with_offline().await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            "<message type='normal' id='invite' from='room@conference.localhost' to='bob@localhost'><x xmlns='http://jabber.org/protocol/muc#user'/></message>",
            Sent::Gone,
            ServiceStanzaOutcome::Gone,
        )
        .await?;
        assert!(conference.answers.is_empty());
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_to_an_offline_account_without_offline_storage_is_gone() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::new(None).await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Gone,
            ServiceStanzaOutcome::Gone,
        )
        .await?;
        assert!(conference.answers.is_empty());
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_to_a_blocker_is_filtered_without_an_error_to_the_service() -> TestResult
{
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::with_offline().await?;
        conference.block_the_room().await?;
        let desk = conference.available("desk", 0).await?;
        let sender = conference.sender()?;
        assert_sent(
            &conference.handle,
            &*sender,
            NORMAL_TO_ALICE,
            Sent::Filtered,
            ServiceStanzaOutcome::Filtered,
        )
        .await?;
        assert!(desk.take_queued().is_empty());
        assert!(conference.answers.is_empty());
        drop((desk, sender));
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_presence_or_other_message_to_a_bare_or_domain_jid_is_still_failed() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let conference = Conference::with_offline().await?;
        let desk = conference.available("desk", 0).await?;
        let sender = conference.sender()?;
        let mut refused = Vec::new();
        for kind in ["chat", "groupchat", "headline"] {
            refused.push(format!(
                "<message type='{kind}' from='room@conference.localhost' to='alice@localhost'><body>hi</body></message>"
            ));
        }
        refused.push(format!(
            "<message type='error' from='room@conference.localhost' to='alice@localhost'>{SERVICE_UNAVAILABLE}</message>"
        ));
        for kind in [
            "",
            " type='unavailable'",
            " type='subscribe'",
            " type='subscribed'",
            " type='unsubscribe'",
            " type='unsubscribed'",
            " type='probe'",
        ] {
            refused.push(format!(
                "<presence{kind} from='room@conference.localhost/nick' to='alice@localhost'/>"
            ));
        }
        refused.push(format!(
            "<presence type='error' from='room@conference.localhost/nick' to='alice@localhost'>{SERVICE_UNAVAILABLE}</presence>"
        ));
        for domain in ["localhost", "remote.test"] {
            refused.push(format!(
                "<message type='normal' from='room@conference.localhost' to='{domain}'><body>hi</body></message>"
            ));
        }
        for xml in &refused {
            assert_sent(
                &conference.handle,
                &*sender,
                xml,
                Sent::Failed,
                ServiceStanzaOutcome::Failed,
            )
            .await?;
        }
        assert!(desk.take_queued().is_empty());
        assert!(conference.answers.is_empty());
        let stored = conference
            .storage
            .begin_read()
            .await?
            .offline_count(&conference.alice)
            .await?;
        assert_eq!(stored, 0);
        drop((desk, sender));
        conference.router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_iq_request_to_a_remote_bare_jid_is_routed_remotely() -> TestResult {
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_service_hosts(directory.path())?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let mut remote = RemoteFixture::with_hosts_and_pair(
            AdmissionState::Link,
            NonZeroUsize::MIN,
            hosts.clone(),
            ("echo.example.com".into(), "remote.test".into()),
        )?;
        let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator))
            .with_remote(remote.remote())
            .with_services(BTreeMap::from([(
                "echo.example.com".into(),
                ServiceRoute::extension(Arc::from("echo.example.com"), Arc::new(Silent)),
            )]));
        let handle = router.handle();
        let work = WorkGroup::new().handle();
        let sender = Outbound {
            router: &handle,
            storage: &storage,
            allocator: &GlobalChunkAllocator,
            work: &work,
            domain: "echo.example.com",
            component_reply: None,
        }
        .sender()
        .ok_or("outbound without a sender")?;
        let get = "<iq type='get' id='remote-card' from='room@echo.example.com/nick' to='alice@remote.test'><vCard xmlns='vcard-temp'/></iq>";
        assert_eq!(sender.send(parsed(get).await?).await, Sent::Delivered);
        let received = remote.receive()?.ok_or("request not routed remotely")?;
        let view = received.resolve()?;
        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Get));
        assert_eq!(view.to()?.ok_or("request without to")?.as_str(), "alice@remote.test");
        assert_eq!(view.id()?, Some("remote-card"));
        drop(sender);
        remote.remote().stop();
        remote
            .finish(std::time::Instant::now() + Duration::from_secs(5))
            .await?;
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn a_service_normal_message_to_a_remote_bare_jid_is_handed_to_federation() -> TestResult {
    use crate::s2s::outbound::RemoteFailure;
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let directory = tempfile::tempdir()?;
        let hosts = federating_service_hosts(directory.path())?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        for (initial, sent, outcome) in [
            (
                AdmissionState::Link,
                Sent::Delivered,
                ServiceStanzaOutcome::Delivered,
            ),
            (
                AdmissionState::Backoff(RemoteFailure::NotFound),
                Sent::Unroutable,
                ServiceStanzaOutcome::Unroutable,
            ),
        ] {
            let link = matches!(initial, AdmissionState::Link);
            let mut remote = RemoteFixture::with_hosts_and_pair(
                initial,
                NonZeroUsize::MIN,
                hosts.clone(),
                ("echo.example.com".into(), "remote.test".into()),
            )?;
            let router = Router::new(hosts.clone(), LocalRouter::new(GlobalChunkAllocator))
                .with_remote(remote.remote())
                .with_services(BTreeMap::from([(
                    "echo.example.com".into(),
                    ServiceRoute::extension(Arc::from("echo.example.com"), Arc::new(Silent)),
                )]));
            let handle = router.handle();
            let work = WorkGroup::new().handle();
            let sender = Outbound {
                router: &handle,
                storage: &storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
                domain: "echo.example.com",
                component_reply: None,
            }
            .sender()
            .ok_or("outbound without a sender")?;
            let xml = "<message type='normal' id='remote-invite' from='room@echo.example.com' to='alice@remote.test'><x xmlns='http://jabber.org/protocol/muc#user'/></message>";
            assert_sent(&handle, &*sender, xml, sent, outcome).await?;
            if link {
                let received = remote.receive()?.ok_or("message not routed remotely")?;
                let view = received.resolve()?;
                assert_eq!(
                    view.stanza_type(),
                    StanzaType::Message(MessageType::Normal)
                );
                assert_eq!(
                    view.to()?.ok_or("message without to")?.as_str(),
                    "alice@remote.test"
                );
                assert_eq!(view.id()?, Some("remote-invite"));
            }
            drop(sender);
            remote.remote().stop();
            remote
                .finish(std::time::Instant::now() + Duration::from_secs(5))
                .await?;
            router.shutdown().await?;
        }
        Ok(())
    }))?
}

#[test]
fn the_answer_reaches_a_handler_that_sends_again_without_deadlock() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(10), async {
        let (report, sent_again) = async_channel::unbounded();
        let conference = Conference::new(Some((parsed(VCARD_GET).await?, report))).await?;
        let sender = conference.sender()?;
        assert_eq!(sender.send(parsed(VCARD_GET).await?).await, Sent::Delivered);
        assert_eq!(sent_again.try_recv()?, Sent::Delivered);
        for _ in 0..2 {
            assert_answer(
                &conference.answer()?,
                IqType::Result,
                "alice@localhost",
                "card",
            )?;
        }
        assert!(conference.answers.is_empty(), "more than two answers");
        drop(sender);
        conference.router.shutdown().await?;
        Ok(())
    }))?
}
