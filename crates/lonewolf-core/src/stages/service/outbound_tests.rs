// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::error::Error;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::poll;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::HandlerError;
use lonewolf_extension::service::ServiceHandler;
use lonewolf_extension::{ExtensionFuture, Extensions};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{Storage, WriteTransaction};
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

use super::*;
use crate::config::Config;
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::local::LocalRouter;
use crate::router::{MailboxBudget, Router};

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
            BlockChange::Block(&[RosterJid::from(blocked.resolve(&arena)?)]),
        )
        .await?;
    write.commit().await?;
    Ok(owner)
}

#[test]
fn handler_routing_keeps_reporting_success_for_a_missing_resource_of_a_blocker() -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(10), async {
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
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(10), async {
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
fn service_unavailable_presence_is_required_only_from_a_contact_the_recipient_subscribes_to()
-> TestResult {
    use crate::router::local::RetireCause;
    use crate::router::metrics::MailboxOutcome;
    use lonewolf_extension::roster::Roster;
    use lonewolf_storage::roster::{
        RosterItem, RosterSubscription, RosterWrites, SubscriptionState,
    };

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
                        Delivery::Required,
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
            let unavailable = parsed(&format!(
                "<presence type='unavailable' from='{sender}' to='alice@localhost'/>"
            ))
            .await?;
            let _ = outbound.route(unavailable).await;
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

#[test]
fn drain_services_waits_for_a_send_in_flight() -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(Duration::from_secs(10), async {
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
