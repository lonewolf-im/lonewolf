// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::delivery::failure_tests::hold_commit;
use crate::router::Destination;
use crate::stages::ingress::iq::{self, IqInput};
use crate::stages::ingress::message;
use crate::stages::service::route_from_service;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Traffic {
    Message,
    Request,
    Room,
    RemoteServer,
}

const TRAFFIC: [Traffic; 4] = [
    Traffic::Message,
    Traffic::Request,
    Traffic::Room,
    Traffic::RemoteServer,
];

impl Traffic {
    fn from(self) -> &'static str {
        match self {
            Self::Message | Self::Request => "alice@localhost/desk",
            Self::Room => "room@rooms.example/alice",
            Self::RemoteServer => "alice@remote.test/desk",
        }
    }

    fn rule(self) -> &'static str {
        match self {
            Self::Message | Self::Request => "alice@localhost",
            Self::Room => "room@rooms.example",
            Self::RemoteServer => "remote.test",
        }
    }
}

struct StanzaGate {
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

/// Holds the next message or request after it has its ticket and its view.
#[derive(Default)]
struct StanzaGates(PlMutex<Option<StanzaGate>>);

impl StanzaGates {
    fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, held) = oneshot::channel();
        let (free, release) = oneshot::channel();
        *self.0.lock() = Some(StanzaGate { entered, release });
        (held, free)
    }
}

impl Extension<GlobalChunkAllocator, RedbStorage> for StanzaGates {
    fn name(&self) -> &'static str {
        "stanza-gates"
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

impl PolicyHandler<RedbStorage> for StanzaGates {
    fn check<'a>(&'a self, request: PolicyRequest<'a>, _: &'a RedbRead) -> PolicyFuture<'a> {
        Box::pin(async move {
            if !matches!(request.kind, StanzaType::Presence(_)) {
                let gate = self.0.lock().take();
                if let Some(gate) = gate {
                    let _ = gate.entered.send(());
                    let _ = gate.release.await;
                }
            }
            Ok(Verdict::Allow)
        })
    }
}

struct Scene {
    fixture: Fixture,
    router: Router<GlobalChunkAllocator>,
    gates: Arc<StanzaGates>,
    alice: Registration<GlobalChunkAllocator>,
    bob: Registration<GlobalChunkAllocator>,
    carol: Registration<GlobalChunkAllocator>,
}

impl Scene {
    async fn new() -> TestResult<Self> {
        let fixture = Fixture::new(&[]).await?;
        let gates = Arc::new(StanzaGates::default());
        let mut extensions = Extensions::default();
        extensions.register(Arc::new(Blocking))?;
        extensions.register(Arc::new(Roster::default()))?;
        extensions.register(Arc::clone(&gates) as _)?;
        let names = [NAME, "roster", "stanza-gates"];
        let router = Router::new(
            Hosts::new(&Config::default().hosts, None)?,
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_extensions(BTreeMap::from([(
            "localhost".into(),
            extensions.enable_host("localhost", names)?,
        )]));
        let alice = test_account("alice@localhost")?;
        let carol = test_account("carol@localhost")?;
        let mut write = fixture.storage.begin_write().await?;
        for account in [&alice, &carol] {
            write
                .create_account(NewAccount {
                    key: account.clone(),
                    credentials: credentials(),
                })
                .await?;
        }
        let bob = fixture.registration.account();
        for (owner, contact, state) in [
            (bob, &alice, SubscriptionState::From),
            (&alice, bob, SubscriptionState::To),
        ] {
            let item = RosterItem {
                jid: RosterJid::from(contact),
                name: None,
                groups: Vec::new(),
                subscription: RosterSubscription {
                    state,
                    ..Default::default()
                },
            };
            write
                .put_roster_item(owner, &item, RosterQuota::default())
                .await?;
        }
        write.commit().await?;
        let handle = router.handle();
        let bob = handle
            .register(bob, Some("phone"), NonZeroUsize::MIN)
            .await?;
        let alice = handle
            .register(&alice, Some("desk"), NonZeroUsize::MIN)
            .await?;
        let carol = handle
            .register(&carol, Some("desk"), NonZeroUsize::MIN)
            .await?;
        for session in [&alice, &bob] {
            let from = session.full_jid();
            let available = routed_presence(&from, None, PresenceType::Available)?;
            let unavailable = routed_presence(&from, None, PresenceType::Unavailable)?;
            session
                .handle()
                .set_presence(Some(0), available, Some(unavailable))
                .await?;
        }
        Ok(Self {
            fixture,
            router,
            gates,
            alice,
            bob,
            carol,
        })
    }

    async fn change(
        &self,
        owner: &Registration<GlobalChunkAllocator>,
        command: &str,
        rule: &str,
    ) -> TestResult<IqPending<GlobalChunkAllocator>> {
        let stage = Stage {
            router: &self.router.handle(),
            storage: &self.fixture.storage,
            allocator: &GlobalChunkAllocator,
            work: &self.fixture.work.handle(),
        };
        let pending = pending_change(&stage, owner, command, &[rule]).await?;
        assert_committed_rule(
            &self.fixture.storage,
            owner.account(),
            rule,
            command == "block",
        )
        .await?;
        Ok(pending)
    }

    /// Returns after every change that was stored before the call had time to reach its turn.
    async fn unrelated_change(&self) -> TestResult {
        for command in ["block", "unblock"] {
            assert_successful_change(self.change(&self.carol, command, "peer.example").await?)
                .await?;
        }
        Ok(())
    }

    async fn send(&self, traffic: Traffic, id: &str) -> TestResult {
        let router = self.router.handle();
        let stage = Stage {
            router: &router,
            storage: &self.fixture.storage,
            allocator: &GlobalChunkAllocator,
            work: &self.fixture.work.handle(),
        };
        let (name, kind) = match traffic {
            Traffic::Request => ("iq", "get"),
            Traffic::Room => ("message", "groupchat"),
            Traffic::Message | Traffic::RemoteServer => ("message", "chat"),
        };
        let from = traffic.from();
        let xml = format!(
            "<{name} type='{kind}' id='{id}' from='{from}' to='bob@localhost/phone'><query xmlns='urn:test:peer'/></{name}>"
        );
        let stanza = RoutedStanza::from_parsed(parsed(&xml).await?);
        let session = Origin::Session(&self.alice);
        let server = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        match traffic {
            Traffic::Message => message::handle(&stage, &session, stanza, MessageType::Chat)
                .await
                .map(drop),
            Traffic::Request => iq::handle(
                &stage,
                &session,
                IqInput::Routed(stanza),
                Destination::Resource,
                IqType::Get,
            )
            .await
            .map(drop),
            Traffic::Room => {
                route_from_service(&stage, "rooms.example", stanza).await;
                Ok(())
            }
            Traffic::RemoteServer => message::handle(&stage, &server, stanza, MessageType::Chat)
                .await
                .map(drop),
        }
        .map_err(|_| format!("{traffic:?} {id} failed").into())
    }

    async fn finish(self) -> TestResult {
        drop((self.alice, self.bob, self.carol));
        self.router.shutdown().await?;
        self.fixture.finish().await
    }
}

fn ids(entries: &[MailboxEntry<GlobalChunkAllocator>]) -> TestResult<Vec<String>> {
    entries
        .iter()
        .map(|entry| {
            let id = entry.stanza.resolve()?.id()?.ok_or("missing id")?;
            Ok(id.to_owned())
        })
        .collect()
}

#[test]
fn a_stanza_on_its_way_arrives_before_the_block_is_confirmed_and_none_after() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(20), async {
        for traffic in TRAFFIC {
            let scene = Scene::new().await?;
            let (held, free) = scene.gates.arm();
            let block = async {
                held.await?;
                let block = scene.change(&scene.bob, "block", traffic.rule()).await?;
                let mut block = pin!(block.finished());
                scene.unrelated_change().await?;
                assert!(poll!(block.as_mut()).is_pending(), "{traffic:?}");
                free.send(()).map_err(|()| "the stanza is gone")?;
                let done = block.await.ok_or("the block was cancelled")?;
                TestResult::Ok(done.map_err(|_| "the block failed")?)
            };
            let (sent, block) = join(scene.send(traffic, "on-its-way"), block).await;
            sent?;
            let block = block?;
            assert!(matches!(block.answer.reply, Ok(None)));
            assert_eq!(ids(&block.queued)?, ["on-its-way"], "{traffic:?}");
            scene.send(traffic, "blocked").await?;
            assert!(scene.bob.take_queued().is_empty(), "{traffic:?}");
            let unblock = scene.change(&scene.bob, "unblock", traffic.rule()).await?;
            assert_successful_change(unblock).await?;
            scene.send(traffic, "unblocked").await?;
            assert_eq!(ids(&scene.bob.take_queued())?, ["unblocked"], "{traffic:?}");
            scene.finish().await?;
        }
        Ok(())
    }))?
}

#[test]
fn stanzas_do_not_wait_for_a_change_of_another_account() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(20), async {
        for traffic in TRAFFIC {
            let scene = Scene::new().await?;
            let router = scene.router.handle();
            let (stored, commit) = oneshot::channel::<()>();
            let mut change = pin!(
                router
                    .order()
                    .fix(vec![scene.carol.account().clone()], commit)
            );
            assert!(poll!(change.as_mut()).is_pending());
            scene.send(traffic, "first").await?;
            assert_eq!(ids(&scene.bob.take_queued())?, ["first"], "{traffic:?}");
            stored.send(()).map_err(|()| "the change is gone")?;
            drop(change.await?);
            scene.finish().await?;
        }
        Ok(())
    }))?
}

#[test]
fn stanzas_that_need_no_view_do_not_wait_for_a_change_of_another_account() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(&[]).await?;
        let router = fixture.router.handle();
        let limit = NonZeroUsize::new(2).ok_or("resource limit")?;
        let desk = router
            .register(fixture.registration.account(), Some("desk"), limit)
            .await?;
        let incoming = async_channel::bounded(1).1;
        let mut desk =
            fixture.bound_session(GlobalChunkAllocator, desk, router.clone(), incoming)?;
        let (_stored, commit) = oneshot::channel::<()>();
        let mut change = pin!(router.order().fix(Vec::new(), commit));
        assert!(poll!(change.as_mut()).is_pending());
        desk.handle_availability(parsed("<presence/>").await?, true)
            .await
            .map_err(|error| format!("{error:?}"))?;
        desk.registration.take_queued();
        let answer =
            "<iq type='result' id='answer' from='bob@localhost/phone' to='bob@localhost/desk'/>";
        let stage = Stage {
            router: &router,
            storage: &fixture.storage,
            allocator: &GlobalChunkAllocator,
            work: &fixture.work.handle(),
        };
        iq::handle(
            &stage,
            &Origin::Session(&fixture.registration),
            IqInput::Routed(RoutedStanza::from_parsed(parsed(answer).await?)),
            Destination::Resource,
            IqType::Result,
        )
        .await
        .map_err(|_| "the answer was not handled")?;
        assert_eq!(ids(&desk.registration.take_queued())?, ["answer"]);
        drop(desk);
        fixture.finish().await
    }))?
}

#[test]
fn stanzas_of_one_sender_keep_their_order_around_a_change_of_that_sender() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(20), async {
        for traffic in [Traffic::Message, Traffic::Request] {
            for changed in ["alice", "bob"] {
                let scene = Scene::new().await?;
                let owner = match changed {
                    "alice" => &scene.alice,
                    _ => &scene.bob,
                };
                let (held, free) = scene.gates.arm();
                let rest = async {
                    held.await?;
                    let change = scene.change(owner, "block", "peer.example").await?;
                    let mut second = pin!(scene.send(traffic, "second"));
                    assert!(poll!(second.as_mut()).is_pending());
                    scene.unrelated_change().await?;
                    assert!(poll!(second.as_mut()).is_pending());
                    free.send(()).map_err(|()| "the first stanza is gone")?;
                    let (second, change) = join(second, change.finished()).await;
                    second?;
                    let change = change.ok_or("the change was cancelled")?;
                    TestResult::Ok(change.map_err(|_| "the change failed")?)
                };
                let (first, change) = join(scene.send(traffic, "first"), rest).await;
                first?;
                let mut arrived = ids(&change?.queued)?;
                assert_eq!(arrived.len(), usize::from(changed == "bob"));
                arrived.extend(ids(&scene.bob.take_queued())?);
                assert_eq!(arrived, ["first", "second"], "{traffic:?} {changed}");
                scene.finish().await?;
            }
        }
        Ok(())
    }))?
}

#[test]
fn a_contact_that_is_removed_while_a_session_ends_sees_it_go_offline() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let scene = Scene::new().await?;
        let router = scene.router.handle();
        let storage = &scene.fixture.storage;
        let delivery =
            RouterDelivery::new(&router, storage, &GlobalChunkAllocator, Some(&scene.bob));
        let removal = routed_presence(
            "bob@localhost",
            Some("alice@localhost"),
            PresenceType::Unsubscribed,
        )?;
        let kind = PresenceRequestType::Unsubscribed;
        let mut write = storage.begin_write().await?;
        let effects = subscription_effects(&mut write, &removal, kind, &delivery).await?;
        let (write, stored) = hold_commit(write);
        let removal = commit_and_deliver(
            scene.fixture.work.start(),
            Arc::clone(router.order()),
            write,
            effects,
            delivery,
            None,
            EffectsDiagnostics {
                identity: EffectsIdentity::Account(scene.bob.account().clone()),
                commit_operation: "presence_subscription_commit",
                delivery_operation: "presence_subscription_effects",
            },
        );
        drop(storage.begin_write().await?);
        let view = storage.begin_read().await?;
        let context = PresenceContext {
            session: scene.bob.handle(),
            router: router.clone(),
            storage: storage.clone(),
            allocator: GlobalChunkAllocator,
            work: scene.fixture.work.handle(),
        };
        let fallback = routed_presence("bob@localhost/phone", None, PresenceType::Unavailable)?;
        let end = context.end(ResourcePresence::default(), fallback);
        let release = async { stored.send(()).map_err(|()| "the commit is gone") };
        let (ended, released) = join(end, release).await;
        ended.map_err(|error| format!("{error:?}"))?;
        released?;
        assert!(matches!(removal.finished().await, Some(Ok(_))));
        drop(view);
        let mut notices = 0;
        for entry in scene.alice.take_queued() {
            let stanza = entry.stanza.resolve()?;
            if stanza.stanza_type() == StanzaType::Presence(PresenceType::Unavailable) {
                notices += 1;
            }
        }
        assert_eq!(notices, 1);
        drop(router);
        scene.finish().await
    }))?
}
