// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::FutureExt;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::blocking::Blocking;
use lonewolf_extension::delivery::{
    DeliveryError, DeliveryFuture, DeliveryHandle, HostLookup, SessionTag, StanzaFactory,
};
use lonewolf_extension::offline::Offline;
use lonewolf_extension::service::Sent;
use lonewolf_extension::{Effects, Extensions};
use lonewolf_storage::account::{AccountKey, AccountReads, AccountWrites, NewAccount};
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::offline::{OfflineReads, OfflineWrites};
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbStorage, RedbWrite, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::RoutedStanza;

use super::{
    EffectsDiagnostics, RouterDelivery, StoredDelivery, WorkGroup, commit_and_deliver,
    commit_and_store,
};
use crate::config::Config;
use crate::hosts::Hosts;
use crate::order::Order;
use crate::router::local::LocalRouter;
use crate::router::{Admitted, Router, RouterError};

pub(super) type TestResult<T = ()> = Result<T, Box<dyn Error>>;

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

#[test]
fn router_delivery_copies_preserve_holders_and_map_failures() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let config = Config::default();
        let hosts = Hosts::new(&config.hosts, None)?;
        let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator));
        let handle = router.handle();
        let owner = account("alice@localhost")?;
        let limit = NonZeroUsize::MIN.saturating_add(1);
        let desk = handle.register(&owner, Some("desk"), limit).await?;
        let phone = handle.register(&owner, Some("phone"), limit).await?;
        for registration in [&desk, &phone] {
            registration.handle().tag(SessionTag::Carbons).await?;
        }
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, Some(&desk));
        let copy = parsed("<message to='alice@localhost/phone' id='copy'/>").await?;
        delivery
            .copy_to_tagged(
                &owner,
                SessionTag::Carbons,
                &[desk.session_id()],
                Box::new(|targets| {
                    assert_eq!(targets, ["alice@localhost/phone"]);
                    Ok(vec![copy])
                }),
            )
            .await?;
        assert!(desk.take_queued().is_empty());
        let queued = phone.take_queued();
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].stanza.resolve()?.id()?, Some("copy"));
        assert!(
            delivery
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| Err(DeliveryError))
                )
                .await
                .is_err()
        );
        let invalid = parsed("<message to='bob@localhost/phone'/>").await?;
        assert!(
            delivery
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[desk.session_id()],
                    Box::new(|_| Ok(vec![invalid]))
                )
                .await
                .is_err()
        );
        let remote = account("alice@example.org")?;
        assert!(
            delivery
                .copy_to_tagged(
                    &remote,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| panic!("remote copy builder ran"))
                )
                .await
                .is_err()
        );
        assert!(
            NoDelivery
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| panic!("default copy builder ran"))
                )
                .await
                .is_err()
        );
        for registration in [&desk, &phone] {
            assert!(registration.take_queued().is_empty());
            assert!(registration.liveness().is_alive());
        }
        drop((desk, phone));
        router.shutdown().await?;
        assert!(
            delivery
                .copy_to_tagged(
                    &owner,
                    SessionTag::Carbons,
                    &[],
                    Box::new(|_| panic!("stopped copy builder ran"))
                )
                .await
                .is_err()
        );
        Ok(())
    }))?
}

#[test]
fn stored_messages_report_the_rerouted_session() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        for (reroute, preceding_source) in [(false, false), (true, false), (true, true)] {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let config = Config::default();
            let hosts = Hosts::new(&config.hosts, None)?;
            let router = Router::new(hosts, LocalRouter::new(GlobalChunkAllocator));
            let handle = router.handle();
            let owner = account("bob@localhost")?;
            let sender = account("alice@localhost")?;
            let mut transaction = storage.begin_write().await?;
            transaction
                .create_account(NewAccount {
                    key: owner.clone(),
                    credentials: ScramCredentials::new(ScramVerifier::Sha1(
                        ScramSha1Verifier::new(
                            [11; 16],
                            SCRAM_POLICY_ITERATIONS,
                            [12; 20],
                            [13; 20],
                        ),
                    )),
                })
                .await?;
            transaction.commit().await?;
            let registration = handle
                .register(&owner, Some("phone"), NonZeroUsize::MIN)
                .await?;
            let ((), ahead) = handle
                .order()
                .fix(
                    vec![if preceding_source {
                        sender.clone()
                    } else {
                        owner.clone()
                    }],
                    async { Ok::<_, DeliveryError>(()) },
                )
                .await?;
            let mut transaction = storage.begin_write().await?;
            let sequence = transaction
                .push_offline_message(&owner, 0, b"<message to='bob@localhost'/>")
                .await?;
            let pending = commit_and_store(
                WorkGroup::new().start(),
                handle.clone(),
                transaction,
                Arc::new(Offline::new(Default::default())),
                StoredDelivery {
                    source: Some(sender),
                    recipient: owner.clone(),
                    sequence,
                    stanza: parsed("<message to='bob@localhost' type='chat' id='reported'/>")
                        .await?,
                    policy: None,
                    ordered: None,
                },
            );
            let committed = storage.begin_write().await?;
            assert_eq!(committed.offline_count(&owner).await?, 1);
            drop(committed);
            assert!(registration.take_queued().is_empty());
            if reroute {
                registration
                    .handle()
                    .set_presence(
                        Some(0),
                        parsed("<presence from='bob@localhost/phone'/>").await?,
                        None,
                    )
                    .await?;
            }
            drop(ahead);
            let admitted = pending
                .finished()
                .await
                .ok_or("missing store completion")?
                .map_err(|_| "offline store failed")?
                .admitted;
            if reroute {
                assert!(matches!(admitted, Admitted::One(_)));
                assert_eq!(admitted.as_slice(), [registration.session_id()]);
                let delivered = registration
                    .recv()
                    .await
                    .ok_or("missing reported reroute")?;
                assert_eq!(delivered.stanza.resolve()?.id()?, Some("reported"));
                assert_eq!(
                    delivered.release.as_ref().map(|release| release.sequence),
                    Some(sequence)
                );
            } else {
                assert!(matches!(admitted, Admitted::None));
                assert_eq!(admitted.as_slice(), []);
            }
            assert!(registration.take_queued().is_empty());
            assert_eq!(storage.begin_read().await?.offline_count(&owner).await?, 1);
            drop(registration);
            router.shutdown().await?;
        }
        Ok(())
    }))?
}

#[test]
fn a_stored_message_reroutes_to_an_allowed_concrete_resource() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Blocking))?;
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", Some("blocking"))?,
        )]));
        let handle = router.handle();
        let source = account("alice@localhost")?;
        let recipient = account("bob@localhost")?;
        let mut transaction = storage.begin_write().await?;
        for key in [&source, &recipient] {
            transaction
                .create_account(NewAccount {
                    key: key.clone(),
                    credentials: ScramCredentials::new(ScramVerifier::Sha1(
                        ScramSha1Verifier::new(
                            [11; 16],
                            SCRAM_POLICY_ITERATIONS,
                            [12; 20],
                            [13; 20],
                        ),
                    )),
                })
                .await?;
        }
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let blocked = Jid::parse_in("bob@localhost/phone", &mut arena)?;
        transaction
            .change_blocklist(
                &source,
                BlockChange::Block(&[RosterJid::from(blocked.resolve(&arena)?)]),
            )
            .await?;
        transaction.commit().await?;
        let limit = NonZeroUsize::new(2).ok_or("invalid resource limit")?;
        let phone = handle.register(&recipient, Some("phone"), limit).await?;
        let desk = handle.register(&recipient, Some("desk"), limit).await?;
        let ((), ahead) = handle
            .order()
            .fix(vec![recipient.clone()], async {
                Ok::<_, DeliveryError>(())
            })
            .await?;
        let mut transaction = storage.begin_write().await?;
        let snapshot = storage.begin_read().await?;
        let sequence = transaction
            .push_offline_message(&recipient, 0, b"<message to='bob@localhost'/>")
            .await?;
        let pending = commit_and_store(
            WorkGroup::new().start(),
            handle,
            transaction,
            Arc::new(Offline::new(Default::default())),
            StoredDelivery {
                source: Some(source),
                recipient: recipient.clone(),
                sequence,
                stanza: parsed(
                    "<message from='alice@localhost/desk' to='bob@localhost' type='chat'/>",
                )
                .await?,
                policy: Some((GlobalChunkAllocator, snapshot)),
                ordered: None,
            },
        );
        let committed = storage.begin_write().await?;
        assert_eq!(committed.offline_count(&recipient).await?, 1);
        drop(committed);
        for (registration, resource, priority) in [(&phone, "phone", 5), (&desk, "desk", 1)] {
            registration
                .handle()
                .set_presence(
                    Some(priority),
                    parsed(&format!("<presence from='bob@localhost/{resource}'/>")).await?,
                    None,
                )
                .await?;
        }
        for registration in [&phone, &desk] {
            for entry in registration.take_queued() {
                assert!(matches!(
                    entry.stanza.resolve()?.stanza_type(),
                    lonewolf_xmpp::stanza::StanzaType::Presence(_)
                ));
            }
        }
        drop(ahead);
        let result = pending
            .finished()
            .await
            .ok_or("missing completion")?
            .map_err(|_| "store failed")?;
        assert_eq!(result.admitted.as_slice(), [desk.session_id()]);
        assert_eq!(
            result.copies.as_deref(),
            Some([desk.session_id()].as_slice())
        );
        assert!(phone.take_queued().is_empty());
        let copies = desk.take_queued();
        assert_eq!(copies.len(), 1);
        assert_eq!(
            copies[0].release.as_ref().map(|release| release.sequence),
            Some(sequence)
        );
        drop((desk, phone));
        router.shutdown().await?;
        Ok(())
    }))?
}

#[test]
fn stored_message_commits_and_reroutes_after_its_requester_drops_before_the_ticket_turns()
-> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let config = Config::default();
        let hosts = Hosts::new(&config.hosts, None)?;
        let local = LocalRouter::new(GlobalChunkAllocator);
        let router = Router::new(hosts, local);
        let handle = router.handle();
        let owner = account("bob@localhost")?;
        let mut transaction = storage.begin_write().await?;
        transaction
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [11; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [12; 20],
                    [13; 20],
                ))),
            })
            .await?;
        transaction.commit().await?;
        let registration = handle
            .register(&owner, Some("phone"), NonZeroUsize::MIN)
            .await?;
        let stanza = parsed("<message to='bob@localhost' type='chat' id='raced'/>").await?;
        assert_eq!(
            handle.route_message(stanza.clone()).await,
            Err(RouterError::Offline)
        );
        let ((), ahead) = handle
            .order()
            .fix(vec![owner.clone()], async { Ok::<_, DeliveryError>(()) })
            .await?;
        let mut transaction = storage.begin_write().await?;
        let sequence = transaction
            .push_offline_message(&owner, 0, b"<message to='bob@localhost'/>")
            .await?;
        let handler = Arc::new(Offline::new(Default::default()));
        let pending = commit_and_store(
            WorkGroup::new().start(),
            handle.clone(),
            transaction,
            handler,
            StoredDelivery {
                source: None,
                recipient: owner.clone(),
                sequence,
                stanza,
                policy: None,
                ordered: None,
            },
        );
        drop(pending);
        let committed = storage.begin_write().await?;
        assert_eq!(committed.offline_count(&owner).await?, 1);
        drop(committed);
        assert!(registration.take_queued().is_empty());
        registration
            .handle()
            .set_presence(
                Some(0),
                parsed("<presence from='bob@localhost/phone'/>").await?,
                Some(parsed("<presence from='bob@localhost/phone' type='unavailable'/>").await?),
            )
            .await?;
        drop(ahead);
        let delivered = registration.recv().await.ok_or("missing live reroute")?;
        assert_eq!(delivered.stanza.resolve()?.id()?, Some("raced"));
        assert_eq!(
            delivered.release.as_ref().map(|release| release.sequence),
            Some(sequence)
        );
        let committed = storage.begin_write().await?;
        assert_eq!(committed.offline_count(&owner).await?, 1);
        drop(committed);
        drop(registration);
        router.shutdown().await?;
        Ok(())
    }))?
}

pub(super) struct NoDelivery;

impl super::OrderedEffectsDelivery<GlobalChunkAllocator> for NoDelivery {}

impl HostLookup for NoDelivery {
    fn is_local_host(&self, _: &str) -> bool {
        true
    }
}

impl DeliveryHandle<GlobalChunkAllocator> for NoDelivery {
    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    }

    fn tag_session<'a>(&'a self, _: SessionTag) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn to_available<'a>(&'a self, _: RoutedStanza<GlobalChunkAllocator>) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn to_tagged<'a>(
        &'a self,
        _: SessionTag,
        _: RoutedStanza<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn push_to_tagged<'a>(
        &'a self,
        _: &'a AccountKey,
        _: SessionTag,
        _: StanzaFactory<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn retire_tagged<'a>(&'a self, _: &'a AccountKey, _: SessionTag) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn current_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }

    fn unavailable_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

pub(super) fn account(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

/// Returns a write transaction that creates `owner`.
pub(super) async fn creating(storage: &RedbStorage, owner: &AccountKey) -> TestResult<RedbWrite> {
    let mut transaction = storage.begin_write().await?;
    transaction
        .create_account(NewAccount {
            key: owner.clone(),
            credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                [11; 16],
                SCRAM_POLICY_ITERATIONS,
                [12; 20],
                [13; 20],
            ))),
        })
        .await?;
    Ok(transaction)
}

#[test]
fn a_change_committed_after_its_caller_is_gone_still_delivers_in_order() -> TestResult {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let order = Order::new();
        let alice = account("alice@example.com")?;
        let ((), ahead) = order
            .fix(vec![alice.clone()], async { Ok::<_, DeliveryError>(()) })
            .await?;
        let ran = Rc::new(Cell::new(false));
        let flag = Rc::clone(&ran);
        let effects = Effects::new(vec![alice.clone()], move |_| {
            Box::pin(async move {
                flag.set(true);
                Ok(())
            })
        });
        let mut work = WorkGroup::new();
        let committed = commit_and_deliver(
            work.start(),
            Arc::clone(&order),
            creating(&storage, &alice).await?,
            effects,
            NoDelivery,
            None,
            EffectsDiagnostics {
                identity: crate::delivery::EffectsIdentity::Account(alice.clone()),
                commit_operation: "iq_set_commit",
                delivery_operation: "iq_set_effects",
            },
        );
        drop(committed);
        let stored = compio::time::timeout(Duration::from_secs(5), storage.begin_write()).await??;
        assert!(stored.account(&alice).await?.is_some());
        drop(stored);
        assert!(!ran.get(), "effects ran before their turn");
        assert!(work.drain().now_or_never().is_none());

        drop(ahead);
        compio::time::timeout(Duration::from_secs(5), work.drain()).await?;
        assert!(ran.get(), "effects were lost with their caller");
        Ok(())
    })
}

#[test]
fn an_unchanged_transaction_stays_open_until_it_has_its_ticket() -> TestResult {
    Runtime::new()?.block_on(async {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
        let order = Order::new();
        let (release, held) = oneshot::channel::<()>();
        let mut other = Box::pin(order.fix(Vec::new(), held));
        assert!(other.as_mut().now_or_never().is_none());

        let mut work = WorkGroup::new();
        let pending = commit_and_deliver(
            work.start(),
            Arc::clone(&order),
            storage.begin_write().await?,
            Effects::none(),
            NoDelivery,
            None,
            EffectsDiagnostics {
                identity: crate::delivery::EffectsIdentity::Server("example.com".into()),
                commit_operation: "iq_set_commit",
                delivery_operation: "iq_set_effects",
            },
        );
        let mut next = Box::pin(storage.begin_write());
        assert!(
            compio::time::timeout(Duration::from_millis(100), next.as_mut())
                .await
                .is_err(),
            "another change could commit first"
        );

        release.send(()).map_err(|()| "the order was not held")?;
        other.await?;
        drop(compio::time::timeout(Duration::from_secs(5), next).await??);
        compio::time::timeout(Duration::from_secs(5), work.drain()).await?;
        assert!(matches!(pending.finished().await, Some(Ok(_))));
        Ok(())
    })
}

#[test]
fn work_admitted_before_spawn_is_drained_after_cancellation() {
    let mut group = WorkGroup::new();
    let work = group.start().run(std::future::pending::<()>());
    assert!(group.drain().now_or_never().is_none());
    drop(work);
    assert!(group.drain().now_or_never().is_some());

    let mut work = Box::pin(group.start().run(std::future::pending::<()>()));
    assert!(work.as_mut().now_or_never().is_none());
    assert!(group.drain().now_or_never().is_none());
    drop(work);
    assert!(group.drain().now_or_never().is_some());
}

#[test]
fn panicked_work_wakes_its_drain_and_preserves_the_panic() {
    use futures_util::task::{ArcWake, waker};
    use std::panic::AssertUnwindSafe;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    struct WakeCount(AtomicUsize);
    impl ArcWake for WakeCount {
        fn wake_by_ref(value: &Arc<Self>) {
            value.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let mut group = WorkGroup::new();
    let work = group.start().run(async { std::panic::panic_any(42_u32) });
    let count = Arc::new(WakeCount(AtomicUsize::new(0)));
    let waker = waker(Arc::clone(&count));
    let mut context = Context::from_waker(&waker);
    let mut drain = std::pin::pin!(group.drain());
    assert!(matches!(
        std::future::Future::poll(drain.as_mut(), &mut context),
        Poll::Pending
    ));
    let result = AssertUnwindSafe(work).catch_unwind().now_or_never();
    let Some(Err(payload)) = result else {
        panic!("work did not retain its panic")
    };
    assert_eq!(payload.downcast_ref::<u32>(), Some(&42));
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert!(matches!(
        std::future::Future::poll(drain.as_mut(), &mut context),
        Poll::Ready(())
    ));
}

#[test]
fn remote_delivery_requires_federation_and_default_delivery_refuses_it() -> TestResult {
    Runtime::new()?.block_on(async {
        let config = Config::default();
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        );
        let handle = router.handle();
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("state.redb"))?;
        let delivery = RouterDelivery::new(&handle, &storage, &GlobalChunkAllocator, None);
        let stanza =
            parsed("<message from='alice@localhost/desk' to='bob@remote.test' type='chat'/>")
                .await?;
        assert!(delivery.to_remote(stanza.clone()).await.is_err());
        assert!(NoDelivery.to_remote(stanza.clone()).await.is_err());
        assert_eq!(NoDelivery.account_headline(stanza).await, Sent::Failed);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn guarded_work_stores_the_work_future_once() {
    let work = async {
        let buffer = [0_u8; 4096];
        std::future::pending::<()>().await;
        buffer.len()
    };
    let work_size = std::mem::size_of_val(&work);
    let group = WorkGroup::new();
    let guarded = group.start().run(work);
    let overhead = std::mem::size_of_val(&guarded) - work_size;
    assert!(
        overhead < 64,
        "guarded work adds {overhead} bytes to a {work_size}-byte future"
    );
}
