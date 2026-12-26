// SPDX-License-Identifier: Apache-2.0

mod limits;
mod waiting;

use std::cell::{Cell, RefCell};
use std::error::Error;
use std::rc::Rc;
use std::thread;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_executor::{LocalPool, LocalSpawner, block_on};
use futures_util::task::LocalSpawnExt as _;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::roster::{RosterItem, RosterQuota, RosterSubscription, RosterWrites};
use lonewolf_storage::{RedbStorage, WriteTransaction};
use lonewolf_util::arena::GlobalChunkAllocator;
use parking_lot::Mutex;
use prometheus_client::registry::Registry;
use sha1::{Digest, Sha1};

use super::directory::Limits;
use super::*;
use crate::caps::tests::stanza;
use crate::delivery::{SessionTag, StanzaFactory};
use crate::pep::metrics::{PepCollector, PepMetrics};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type G = GlobalChunkAllocator;

const ALICE: &str = "alice@example.com";
const DESK: &str = "alice@example.com/desk";
const PHONE: &str = "alice@example.com/phone";
const CAROL: &str = "carol@example.com";
const BOB: &str = "bob@remote.example";
const BOB_DESK: &str = "bob@remote.example/desk";
const DAVE: &str = "dave@remote.example";
const CLIENT: &str = "https://client.example";

fn key(value: &str) -> AccountKey {
    let mut arena = Arena::<G>::try_new(Default::default()).unwrap();
    let jid = Jid::parse_in(value, &mut arena).unwrap();
    AccountKey::try_from(jid.resolve(&arena).unwrap()).unwrap()
}

/// The features of a client that wants `nodes`.
fn features(nodes: &[&str]) -> String {
    nodes
        .iter()
        .map(|node| format!("<feature var='{node}+notify'/>"))
        .collect()
}

/// The verification string of [`features`] for sorted `nodes`.
fn ver(nodes: &[&str]) -> String {
    let input: String = nodes.iter().map(|node| format!("{node}+notify<")).collect();
    STANDARD.encode(Sha1::digest(input))
}

fn capabilities(hash: &str, ver: &str) -> String {
    format!(
        "<c xmlns='{}' hash='{hash}' node='{CLIENT}' ver='{ver}'/>",
        caps::NAMESPACE
    )
}

fn sha1(nodes: &[&str]) -> String {
    capabilities("sha-1", &ver(nodes))
}

#[derive(Default)]
struct RecordingSink(Mutex<Vec<String>>);

impl RecordingSink {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock())
    }
}

impl<S: Storage> InterestSink<G, S> for RecordingSink {
    fn interest_added<'a>(
        &'a self,
        tracked: Tracked<'a>,
        nodes: &'a [&'a str],
        _: &'a S,
        _: &'a dyn DeliveryHandle<G>,
    ) -> DeliveryFuture<'a> {
        let nodes = nodes.join(" ");
        self.0.lock().push(match tracked {
            Tracked::Local { session } => format!("{session}: {nodes}"),
            Tracked::Remote { account, resource } => {
                format!("{} sees {resource}: {nodes}", account.as_str())
            }
        });
        Box::pin(async { Ok(()) })
    }
}

type Reply = Result<RoutedStanza<G>, DeliveryError>;

struct Asked {
    xml: String,
    reply: async_channel::Sender<Reply>,
}

/// A resource, and the signal that ends the read before its request is sent.
type Reading = (String, async_channel::Receiver<()>);

/// Runs detached work and holds every request until the test answers it.
#[derive(Clone)]
struct Wire {
    spawner: LocalSpawner,
    asked: Rc<RefCell<Vec<Asked>>>,
    full: Rc<Cell<bool>>,
    /// Like the lock that orders the deliveries of the whole server. Some requests hold it while they read.
    order: Rc<async_lock::Mutex<()>>,
    /// The request that holds that lock while it reads.
    reading: Rc<RefCell<Option<Reading>>>,
}

impl HostLookup for Wire {
    fn is_local_host(&self, domain: &str) -> bool {
        domain == "example.com"
    }
}

impl DeliveryHandle<G> for Wire {
    fn arena(&self) -> Result<Arena<G>, DeliveryError> {
        Ok(Arena::try_new(Default::default())?)
    }

    fn request_iq<'a>(
        &'a self,
        request: RoutedStanza<G>,
        timeout: Duration,
    ) -> crate::delivery::IqResponseFuture<'a, G> {
        assert_eq!(timeout, Duration::from_secs(20));
        let mut xml = String::new();
        request.resolve().unwrap().write_xml(&mut xml).unwrap();
        let (reply, replied) = async_channel::bounded(1);
        let mut reading = self.reading.borrow_mut();
        let reading = reading.take_if(|(resource, _)| xml.contains(&**resource));
        self.asked.borrow_mut().push(Asked { xml, reply });
        Box::pin(async move {
            if let Some((_, done)) = reading {
                let _order = self.order.lock().await;
                let _ = done.recv().await;
            }
            replied.recv().await.unwrap_or(Err(DeliveryError))
        })
    }

    fn detach(&self, work: Deliver<G>) -> Result<(), DeliveryError> {
        if self.full.get() {
            return Err(DeliveryError);
        }
        let wire = self.clone();
        self.spawner
            .spawn_local(async move { work(&wire).await.unwrap() })
            .map_err(|_| DeliveryError)
    }

    fn tag_session<'a>(&'a self, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn to_available<'a>(&'a self, _: RoutedStanza<G>) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn to_tagged<'a>(&'a self, _: SessionTag, _: RoutedStanza<G>) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn push_to_tagged<'a>(
        &'a self,
        _: &'a AccountKey,
        _: SessionTag,
        _: StanzaFactory<G>,
    ) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn retire_tagged<'a>(&'a self, _: &'a AccountKey, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn current_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }

    fn unavailable_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("unexpected delivery")
    }
}

struct Harness {
    storage: RedbStorage,
    metrics: Arc<PepMetrics>,
    directory: Arc<Directory>,
    sink: Arc<RecordingSink>,
    observer: Observer<G, RedbStorage>,
    pool: LocalPool,
    wire: Wire,
    _files: tempfile::TempDir,
}

impl Harness {
    fn new() -> TestResult<Self> {
        Self::with_limits(Limits::DEFAULT)
    }

    fn with_limits(limits: Limits) -> TestResult<Self> {
        let files = tempfile::tempdir()?;
        let storage = RedbStorage::open(files.path().join("pep.redb"))?;
        let metrics = Arc::<PepMetrics>::default();
        let directory = Arc::new(Directory::with_limits(Arc::clone(&metrics), limits));
        let sink = Arc::<RecordingSink>::default();
        let pool = LocalPool::new();
        let harness = Self {
            storage,
            observer: Observer::new(Arc::clone(&directory), sink.clone(), Arc::default()),
            metrics,
            directory,
            sink,
            wire: Wire {
                spawner: pool.spawner(),
                asked: Rc::default(),
                full: Rc::default(),
                order: Rc::new(async_lock::Mutex::new(())),
                reading: Rc::default(),
            },
            pool,
            _files: files,
        };
        for account in [ALICE, CAROL] {
            block_on(async {
                let mut transaction = harness.storage.begin_write().await?;
                transaction
                    .create_account(NewAccount {
                        key: key(account),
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
                TestResult::Ok(())
            })?;
        }
        harness.subscribe(ALICE, BOB, SubscriptionState::Both)?;
        Ok(harness)
    }

    fn subscribe(&self, account: &str, contact: &str, state: SubscriptionState) -> TestResult {
        let mut arena = Arena::<G>::try_new(Default::default())?;
        let jid = Jid::parse_in(contact, &mut arena)?;
        let item = RosterItem {
            jid: RosterJid::from(jid.resolve(&arena)?),
            name: None,
            groups: Vec::new(),
            subscription: RosterSubscription {
                state,
                ..RosterSubscription::default()
            },
        };
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            transaction
                .put_roster_item(&key(account), &item, RosterQuota::default())
                .await?;
            transaction.commit().await?;
            Ok(())
        })
    }

    /// Runs detached work until all of it waits for an answer.
    fn run(&mut self) {
        self.pool.run_until_stalled();
        while self.directory.in_flight() != self.wire.asked.borrow().len() {
            // A thread of the storage has yet to finish a read.
            thread::yield_now();
            self.pool.run_until_stalled();
        }
    }

    fn session(&mut self, session: &str, event: SessionEvent<'_, G>) -> TestResult {
        let mut arena = Arena::<G>::try_new(Default::default())?;
        let jid = Jid::parse_in(session, &mut arena)?;
        let change = SessionChange {
            session: jid.resolve(&arena)?,
            event,
        };
        block_on(
            self.observer
                .session_changed(change, &self.storage, &self.wire),
        )
        .map_err(|_| "failed session observer")?;
        self.run();
        Ok(())
    }

    fn local(
        &mut self,
        session: &str,
        transition: PresenceTransition,
        capabilities: &str,
    ) -> TestResult {
        let stanza = stanza(&format!("<presence>{capabilities}</presence>"));
        self.session(
            session,
            SessionEvent::Presence {
                transition,
                stanza: &stanza,
            },
        )
    }

    fn remote(
        &mut self,
        account: &str,
        from: &str,
        kind: ContactPresenceKind,
        capabilities: &str,
    ) -> TestResult {
        self.receive(account, from, kind, capabilities)?;
        self.run();
        Ok(())
    }

    /// Handles presence and leaves the detached work for later.
    fn receive(
        &self,
        account: &str,
        from: &str,
        kind: ContactPresenceKind,
        capabilities: &str,
    ) -> TestResult {
        let stanza = stanza(&format!(
            "<presence from='{from}' to='{account}'>{capabilities}</presence>"
        ));
        let account = key(account);
        let presence = ContactPresence {
            account: &account,
            kind,
            stanza: &stanza,
        };
        block_on(
            self.observer
                .contact_presence(presence, &self.storage, &self.wire),
        )
        .map_err(|_| "failed contact presence observer")?;
        Ok(())
    }

    /// Publishes an item that Bob and Dave may read.
    fn publish(&mut self, node: &str) -> TestResult {
        self.observer.start(&self.storage);
        let mut introduction = Introduction::default();
        for contact in [BOB, DAVE] {
            self.directory
                .introduce(ALICE, contact, node, &mut introduction);
        }
        block_on(self.observer.introduce(introduction, &self.wire))
            .map_err(|_| "failed introduction")?;
        self.run();
        Ok(())
    }

    fn requests(&self) -> Vec<String> {
        self.wire
            .asked
            .borrow()
            .iter()
            .map(|asked| asked.xml.clone())
            .collect()
    }

    fn answer(&mut self, reply: Reply) {
        let asked = self.wire.asked.borrow_mut().remove(0);
        asked.reply.try_send(reply).unwrap();
        self.run();
    }

    /// Takes the request to this resource.
    fn take_request(&self, resource: &str) -> Asked {
        let mut asked = self.wire.asked.borrow_mut();
        let place = asked.iter().position(|asked| asked.xml.contains(resource));
        asked.remove(place.unwrap())
    }

    /// Answers the oldest request with a result that lists `features`.
    fn answer_with(&mut self, features: &str) {
        self.answer(Ok(result(features)));
    }

    fn wanting(&self, node: &str) -> Vec<Arc<str>> {
        let mut found = Vec::new();
        for peer in [ALICE, BOB] {
            self.directory
                .wanting((ALICE, peer), node, None, &mut found);
        }
        found
    }

    fn sample(&self, series: &str) -> u64 {
        sample(&self.metrics, series)
    }
}

fn result(features: &str) -> RoutedStanza<G> {
    stanza(&format!(
        "<iq type='result' id='caps'><query xmlns='{INFO_NAMESPACE}'>{features}</query></iq>"
    ))
}

/// The value of a sample, which is zero when it is not exported.
fn sample(metrics: &Arc<PepMetrics>, series: &str) -> u64 {
    let mut registry = Registry::default();
    registry.register_collector(Box::new(PepCollector(Arc::clone(metrics))));
    let mut output = String::new();
    prometheus_client::encoding::text::encode(&mut output, &registry).unwrap();
    output
        .lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .map_or(0, |value| value.parse().unwrap())
}

fn queries(outcome: &str) -> String {
    format!("pep_capability_queries_total{{outcome=\"{outcome}\"}}")
}

const LOCAL: &str = "pep_tracked_resources{origin=\"local\"}";
const REMOTE: &str = "pep_tracked_resources{origin=\"remote\"}";
const CACHED: &str = "pep_capability_cache_entries";

fn request_xml(from: &str, to: &str, ver: &str) -> String {
    format!(
        "<iq xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" id=\"caps\" type=\"get\"><query xmlns=\"{INFO_NAMESPACE}\" node=\"{CLIENT}#{ver}\"/></iq>"
    )
}

#[test]
fn a_verified_answer_is_shared_with_every_resource_that_announces_it() -> TestResult {
    let mut test = Harness::new()?;
    test.local(DESK, PresenceTransition::Initial, &sha1(&["a", "b"]))?;
    assert_eq!(
        test.requests(),
        [request_xml("example.com", DESK, &ver(&["a", "b"]))]
    );
    test.local(PHONE, PresenceTransition::Initial, &sha1(&["a", "b"]))?;
    test.remote(
        ALICE,
        BOB_DESK,
        ContactPresenceKind::Available,
        &sha1(&["a", "b"]),
    )?;
    assert_eq!(test.requests().len(), 1);
    assert!(test.wanting("a").is_empty());

    test.answer_with(&features(&["b", "a"]));
    assert_eq!(test.wanting("a"), [DESK, PHONE, BOB_DESK].map(Arc::from));
    assert_eq!(test.wanting("b").len(), 3);
    assert!(test.wanting("a+notify").is_empty());
    assert_eq!(
        test.sink.take(),
        [
            format!("{DESK}: a b"),
            format!("{PHONE}: a b"),
            format!("{ALICE} sees {BOB_DESK}: a b"),
        ]
    );

    test.local(
        "carol@example.com/desk",
        PresenceTransition::Initial,
        &sha1(&["a", "b"]),
    )?;
    assert_eq!(test.sink.take(), ["carol@example.com/desk: a b"]);
    assert!(test.requests().is_empty());
    assert_eq!(test.sample(&queries("verified")), 1);
    assert_eq!(test.sample(CACHED), 1);
    assert_eq!(test.sample(LOCAL), 3);
    assert_eq!(test.sample(REMOTE), 1);
    Ok(())
}

#[test]
fn a_contact_is_asked_from_the_bare_address_of_the_account() -> TestResult {
    let mut test = Harness::new()?;
    test.remote(
        ALICE,
        BOB_DESK,
        ContactPresenceKind::Available,
        &sha1(&["a"]),
    )?;
    assert_eq!(
        test.requests(),
        [request_xml(ALICE, BOB_DESK, &ver(&["a"]))]
    );
    Ok(())
}

#[test]
fn an_answer_that_is_not_proven_is_not_shared_and_the_next_resource_is_asked() -> TestResult {
    let mut test = Harness::new()?;
    let announced = sha1(&["a"]);
    for resource in [DESK, PHONE] {
        test.local(resource, PresenceTransition::Initial, &announced)?;
    }
    test.remote(ALICE, BOB_DESK, ContactPresenceKind::Available, &announced)?;
    test.answer_with(&features(&["b"]));
    let asked = |test: &Harness, to: &str| {
        let requests = test.requests();
        assert_eq!(requests.len(), 1);
        assert!(
            requests[0].contains(&format!(" to=\"{to}\"")),
            "{requests:?}"
        );
    };
    asked(&test, PHONE);
    test.answer_with(&features(&["a", "a"]));
    asked(&test, BOB_DESK);
    test.answer(Ok(stanza("<iq type='error' id='caps'><error type='cancel'><item-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>")));
    assert!(test.requests().is_empty());
    assert_eq!(test.sample(CACHED), 0);

    test.local(DESK, PresenceTransition::Update, &announced)?;
    asked(&test, DESK);
    test.answer(Ok(stanza("<iq type='result' id='caps'/>")));
    test.local(DESK, PresenceTransition::Update, &announced)?;
    test.answer(Err(DeliveryError));
    assert!(test.wanting("a").is_empty());
    assert!(test.wanting("b").is_empty());
    assert!(test.sink.take().is_empty());
    assert_eq!(test.sample(CACHED), 0);
    assert_eq!(test.sample(&queries("mismatch")), 1);
    assert_eq!(test.sample(&queries("malformed")), 2);
    assert_eq!(test.sample(&queries("error")), 2);
    assert_eq!(test.sample(&queries("skipped")), 0);
    assert_eq!(test.sample(LOCAL), 2);
    Ok(())
}

#[test]
fn a_request_without_an_answer_timed_out_only_after_the_whole_wait() {
    assert_eq!(
        no_answer(Duration::from_millis(19_999)),
        QueryOutcome::Error
    );
    assert_eq!(no_answer(Duration::from_secs(20)), QueryOutcome::Timeout);
}

#[test]
fn an_answer_for_an_unsupported_hash_is_good_for_its_resource_only() -> TestResult {
    let mut test = Harness::new()?;
    let announced = capabilities("sha-256", &ver(&["a"]));
    for resource in [DESK, PHONE] {
        test.local(resource, PresenceTransition::Initial, &announced)?;
        test.local(resource, PresenceTransition::Update, &announced)?;
    }
    assert_eq!(test.requests().len(), 2);
    test.answer_with(&features(&["b"]));
    test.answer_with(&features(&["c"]));
    assert_eq!(test.wanting("b"), [Arc::from(DESK)]);
    assert_eq!(test.wanting("c"), [Arc::from(PHONE)]);
    test.local(DESK, PresenceTransition::Update, &announced)?;
    assert!(test.requests().is_empty());
    test.local(DESK, PresenceTransition::Update, &sha1(&["a"]))?;
    assert_eq!(test.requests().len(), 1);
    assert_eq!(test.sample(&queries("unsupported_hash")), 2);
    assert_eq!(test.sample(CACHED), 0);
    Ok(())
}

#[test]
fn an_unsupported_hash_shares_nothing_with_the_same_sha_1_text() -> TestResult {
    let mut test = Harness::new()?;
    test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
    let other = capabilities("sha-256", &ver(&["a"]));
    test.local(PHONE, PresenceTransition::Initial, &other)?;
    assert_eq!(test.requests().len(), 2);
    test.answer_with(&features(&["a"]));
    test.answer_with(&features(&["b"]));
    assert_eq!(test.wanting("a"), [Arc::from(DESK)]);
    assert_eq!(test.wanting("b"), [Arc::from(PHONE)]);

    test.local(PHONE, PresenceTransition::Initial, &other)?;
    assert_eq!(test.requests().len(), 1);
    Ok(())
}

#[test]
fn a_resource_without_usable_capabilities_is_available_without_interest() -> TestResult {
    let mut test = Harness::new()?;
    let legacy = format!(
        "<c xmlns='{}' node='{CLIENT}' ver='{}'/>",
        caps::NAMESPACE,
        ver(&["a"])
    );
    for useless in ["", &legacy] {
        test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
        if !test.requests().is_empty() {
            test.answer_with(&features(&["a"]));
        }
        assert_eq!(test.wanting("a").len(), 1);
        test.local(DESK, PresenceTransition::Update, useless)?;
        assert!(test.requests().is_empty());
        assert!(test.wanting("a").is_empty());
        assert!(test.directory.is_available(ALICE, DESK));
    }
    assert!(!test.directory.is_available(ALICE, PHONE));
    assert!(!test.directory.is_available(ALICE, ALICE));
    Ok(())
}

#[test]
fn only_nodes_that_were_not_wanted_before_are_reported() -> TestResult {
    let mut test = Harness::new()?;
    let learn = |test: &mut Harness, nodes: &[&str]| -> TestResult<Vec<String>> {
        test.local(DESK, PresenceTransition::Update, &sha1(nodes))?;
        if !test.requests().is_empty() {
            test.answer_with(&features(nodes));
        }
        Ok(test.sink.take())
    };
    assert_eq!(learn(&mut test, &["a", "b"])?, [format!("{DESK}: a b")]);
    assert!(learn(&mut test, &["a", "b"])?.is_empty());
    assert_eq!(
        learn(&mut test, &["b", "c", "d"])?,
        [format!("{DESK}: c d")]
    );
    assert_eq!(
        learn(&mut test, &["a", "aa", "c", "e"])?,
        [format!("{DESK}: a aa e")]
    );
    assert!(learn(&mut test, &["c"])?.is_empty());
    assert!(learn(&mut test, &[])?.is_empty());
    assert_eq!(learn(&mut test, &["a", "b"])?, [format!("{DESK}: a b")]);

    test.local(DESK, PresenceTransition::Initial, &sha1(&["a", "b"]))?;
    assert_eq!(test.sink.take(), [format!("{DESK}: a b")]);
    Ok(())
}

#[test]
fn a_node_is_wanted_only_by_its_whole_name() -> TestResult {
    let mut test = Harness::new()?;
    test.local(DESK, PresenceTransition::Initial, &sha1(&["ab", "cd"]))?;
    test.answer_with(&features(&["ab", "cd"]));
    for other in ["", "a", "b", "abc", "abcd"] {
        assert!(test.wanting(other).is_empty(), "{other}");
    }
    assert_eq!(test.wanting("cd").len(), 1);
    Ok(())
}

#[test]
fn the_earlier_interest_holds_until_the_new_capabilities_are_known() -> TestResult {
    let mut test = Harness::new()?;
    test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
    test.answer_with(&features(&["a"]));
    test.sink.take();
    test.local(DESK, PresenceTransition::Update, &sha1(&["a", "b"]))?;
    assert_eq!(test.wanting("a").len(), 1);
    test.answer_with(&features(&["other"]));
    assert!(test.wanting("a").is_empty());

    test.local(DESK, PresenceTransition::Update, &sha1(&["a", "b"]))?;
    test.answer_with(&features(&["a", "b"]));
    assert_eq!(test.sink.take(), [format!("{DESK}: a b")]);
    Ok(())
}

#[test]
fn a_resource_that_moved_on_takes_no_part_in_the_outcome() -> TestResult {
    let mut test = Harness::new()?;
    let old = sha1(&["a"]);
    for resource in [DESK, PHONE] {
        test.local(resource, PresenceTransition::Initial, &old)?;
    }
    test.remote(ALICE, BOB_DESK, ContactPresenceKind::Available, &old)?;
    test.local(PHONE, PresenceTransition::Unavailable, "")?;
    test.remote(ALICE, BOB_DESK, ContactPresenceKind::Available, "")?;
    test.local(DESK, PresenceTransition::Update, &sha1(&["b"]))?;
    assert_eq!(test.requests().len(), 2);

    test.answer_with(&features(&["a"]));
    assert!(test.wanting("a").is_empty());
    assert!(test.sink.take().is_empty());
    assert_eq!(test.sample(CACHED), 1);
    test.answer_with(&features(&["b"]));
    assert_eq!(test.wanting("b"), [Arc::from(DESK)]);
    Ok(())
}

#[test]
fn a_resource_that_moved_on_is_not_asked_for_its_earlier_capabilities() -> TestResult {
    let mut test = Harness::new()?;
    for resource in [DESK, PHONE] {
        test.local(resource, PresenceTransition::Initial, &sha1(&["a"]))?;
    }
    test.local(PHONE, PresenceTransition::Update, &sha1(&["b"]))?;
    test.answer(Err(DeliveryError));
    assert_eq!(
        test.requests(),
        [request_xml("example.com", PHONE, &ver(&["b"]))]
    );
    Ok(())
}

#[test]
fn a_session_is_tracked_until_it_is_unavailable_or_ends() -> TestResult {
    let mut test = Harness::new()?;
    test.session(DESK, SessionEvent::Bound)?;
    assert_eq!(test.sample(LOCAL), 0);
    for end in [
        |test: &mut Harness| test.local(DESK, PresenceTransition::Unavailable, ""),
        |test: &mut Harness| test.session(DESK, SessionEvent::Ended),
    ] {
        test.local(DESK, PresenceTransition::Initial, "")?;
        test.local(PHONE, PresenceTransition::Initial, "")?;
        assert_eq!(test.sample(LOCAL), 2);
        end(&mut test)?;
        assert!(!test.directory.is_available(ALICE, DESK));
        assert!(test.directory.is_available(ALICE, PHONE));
    }
    Ok(())
}

#[test]
fn only_contacts_that_may_see_the_account_are_asked() -> TestResult {
    let mut test = Harness::new()?;
    for (contact, state) in [
        ("from@remote.example", Some(SubscriptionState::From)),
        ("to@remote.example", Some(SubscriptionState::To)),
        ("none@remote.example", Some(SubscriptionState::None)),
        ("stranger@remote.example", None),
    ] {
        if let Some(state) = state {
            test.subscribe(ALICE, contact, state)?;
        }
        let resource = format!("{contact}/desk");
        test.remote(
            ALICE,
            &resource,
            ContactPresenceKind::Available,
            &sha1(&[contact]),
        )?;
        let tracked = matches!(state, Some(SubscriptionState::From | SubscriptionState::To));
        assert_eq!(
            test.directory.is_available(ALICE, &resource),
            tracked,
            "{contact}"
        );
        assert_eq!(test.requests().len(), 1, "{contact}");
    }
    test.remote(ALICE, BOB, ContactPresenceKind::Available, &sha1(&["a"]))?;
    test.remote(
        "ghost@example.com",
        BOB_DESK,
        ContactPresenceKind::Available,
        &sha1(&["a"]),
    )?;
    assert_eq!(test.requests().len(), 1);
    assert_eq!(test.sample(REMOTE), 2);
    Ok(())
}

#[test]
fn a_contact_that_may_not_see_the_account_yet_is_checked_with_each_presence() -> TestResult {
    let mut test = Harness::new()?;
    let announce = |test: &mut Harness| {
        test.remote(
            ALICE,
            BOB_DESK,
            ContactPresenceKind::Available,
            &sha1(&["a"]),
        )
    };
    for (state, tracked, requests) in [
        (SubscriptionState::To, 1, 0),
        (SubscriptionState::None, 0, 0),
        (SubscriptionState::To, 1, 0),
        (SubscriptionState::Both, 1, 1),
    ] {
        test.subscribe(ALICE, BOB, state)?;
        announce(&mut test)?;
        assert_eq!(test.sample(REMOTE), tracked, "{state:?}");
        assert_eq!(test.requests().len(), requests, "{state:?}");
    }
    test.answer_with("<feature var='a+notify'/>");
    assert_eq!(test.wanting("a"), [Arc::from(BOB_DESK)]);
    Ok(())
}

#[test]
fn the_roster_is_read_only_before_a_contact_resource_is_tracked() -> TestResult {
    let mut test = Harness::new()?;
    test.remote(ALICE, BOB_DESK, ContactPresenceKind::Available, "")?;
    test.subscribe(ALICE, BOB, SubscriptionState::None)?;
    test.remote(
        ALICE,
        BOB_DESK,
        ContactPresenceKind::Available,
        &sha1(&["a"]),
    )?;
    assert_eq!(test.requests().len(), 1);
    test.remote(
        ALICE,
        "bob@remote.example/phone",
        ContactPresenceKind::Available,
        "",
    )?;
    assert_eq!(test.sample(REMOTE), 1);
    Ok(())
}

#[test]
fn a_contact_leaves_with_one_resource_or_with_all() -> TestResult {
    let mut test = Harness::new()?;
    test.subscribe(CAROL, BOB, SubscriptionState::Both)?;
    let resources = ["bob@remote.example/a", "bob@remote.example/b/c"];
    for (kind, from, left) in [
        (ContactPresenceKind::Unavailable, resources[1], 1),
        (ContactPresenceKind::Error, resources[1], 1),
        (ContactPresenceKind::Unavailable, BOB, 0),
        (ContactPresenceKind::Error, BOB, 0),
        (ContactPresenceKind::Unavailable, "remote.example", 2),
        (ContactPresenceKind::Unavailable, "bob@remote.example/c", 2),
    ] {
        for account in [ALICE, CAROL] {
            for resource in resources {
                test.remote(account, resource, ContactPresenceKind::Available, "")?;
            }
        }
        test.remote(ALICE, from, kind, "")?;
        let tracked = |account: &str| {
            resources
                .iter()
                .filter(|resource| test.directory.is_available(account, resource))
                .count()
        };
        assert_eq!(tracked(ALICE), left, "{kind:?} {from}");
        assert_eq!(tracked(CAROL), 2);
        assert_eq!(test.sample(REMOTE), left as u64 + 2);
    }
    Ok(())
}

impl Harness {
    fn forget(&self, account: &str) -> TestResult {
        let account = key(account);
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            let before = Arc::new(self.storage.begin_read().await?);
            let effects = self
                .observer
                .forget_account(&mut transaction, &account, before, &self.wire)
                .await
                .map_err(|error| format!("{error:?}"))?;
            transaction.commit().await?;
            effects(&self.wire).await.map_err(|_| "failed effects")?;
            Ok(())
        })
    }
}

#[test]
fn a_deleted_account_is_forgotten_with_its_contacts() -> TestResult {
    let mut test = Harness::new()?;
    test.subscribe(CAROL, BOB, SubscriptionState::Both)?;
    for account in [ALICE, CAROL] {
        test.local(
            &format!("{account}/desk"),
            PresenceTransition::Initial,
            &sha1(&["a"]),
        )?;
        test.remote(
            account,
            BOB_DESK,
            ContactPresenceKind::Available,
            &sha1(&["a"]),
        )?;
    }
    test.forget(ALICE)?;
    assert_eq!(test.sample(LOCAL), 1);
    assert_eq!(test.sample(REMOTE), 1);
    test.answer_with(&features(&["a"]));
    assert!(test.wanting("a").is_empty());
    assert_eq!(
        test.sink.take(),
        [
            "carol@example.com/desk: a".to_owned(),
            format!("carol@example.com sees {BOB_DESK}: a"),
        ]
    );
    Ok(())
}

#[test]
fn work_that_the_server_refuses_leaves_no_request_behind() -> TestResult {
    let mut test = Harness::new()?;
    test.wire.full.set(true);
    test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
    assert_eq!(test.sample(&queries("skipped")), 1);
    test.wire.full.set(false);
    test.local(DESK, PresenceTransition::Update, &sha1(&["a"]))?;
    test.answer_with(&features(&["a"]));
    assert_eq!(test.wanting("a"), [Arc::from(DESK)]);
    Ok(())
}
