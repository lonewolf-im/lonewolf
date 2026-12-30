// SPDX-License-Identifier: Apache-2.0

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, ThreadId};
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_executor::block_on;
use futures_util::FutureExt;
use futures_util::future::{Either, select};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::pubsub::{NewPubsubItem, PubsubWrites};
use lonewolf_storage::roster::{RosterSubscription, RosterWrites};
use lonewolf_storage::{RedbStorage, WriteTransaction};
use lonewolf_util::arena::Arena;
use lonewolf_xmpp::jid::Jid;
use sha1::{Digest, Sha1};
use tempfile::TempDir;

use super::*;
use crate::Effects;
use crate::caps::tests::{parse_stanza, stanza};
use crate::delivery::{
    BoundResource, DeliveryFuture, HostLookup, IqResponseFuture, SessionLookup, SessionTag,
    StanzaFactory,
};
use crate::discovery::INFO_NAMESPACE;
use crate::iq::{IqRequestType, IqScope};
use crate::observer::{ContactPresence, ContactPresenceKind, SessionChange, SessionEvent};
use crate::pep::PepOptions;
use crate::pep::tests::{TestRegistry, commit_while, contact, enable, key};
use crate::presence::PresenceTransition;
use crate::pubsub::{
    ADDRESS_NAMESPACE, DELAY_NAMESPACE, EVENT_NAMESPACE, NAMESPACE, OWNER_NAMESPACE, PARSED_BYTES,
};
use crate::service::Sent;

mod last_items;
mod random_orders;
mod turns;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type G = GlobalChunkAllocator;

const DATABASE: &str = "pep.redb";
const ALICE: &str = "alice@example.com";
const DESK: &str = "alice@example.com/desk";
const PHONE: &str = "alice@example.com/phone";
const TABLET: &str = "alice@example.com/tablet";
const BOB: &str = "bob@remote.example";
const BOB_DESK: &str = "bob@remote.example/desk";
const CAROL: &str = "carol@example.com";
const CAROL_DESK: &str = "carol@example.com/desk";

/// Collects detached work until the test runs it.
#[derive(Default)]
pub(in crate::pep) struct Wire {
    /// The capabilities of each resource, for one request.
    answers: RefCell<HashMap<String, RoutedStanza<G>>>,
    /// If set, every request gets the nodes that it names itself as its answer, and is kept here.
    asked: RefCell<Option<Vec<String>>>,
    detached: RefCell<VecDeque<Deliver<G>>>,
    full: Cell<bool>,
    sent: RefCell<Vec<String>>,
    /// Who caused each message in `sent`, as the message tells its recipient.
    causes: RefCell<Vec<String>>,
    outcome: Cell<Option<Sent>>,
    /// Holds the next message until the test answers it.
    held: RefCell<Option<async_channel::Receiver<()>>>,
    /// The full JIDs that have a session.
    pub(in crate::pep) bound: RefCell<Vec<&'static str>>,
}

impl SessionLookup for Wire {
    fn resources<'a>(
        &'a self,
        account: &'a AccountKey,
    ) -> crate::ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>> {
        let bound = self.bound.borrow();
        let resources = bound.iter().filter_map(|jid| {
            let (bare, resource) = jid.split_once('/')?;
            (bare == account.as_str()).then(|| BoundResource {
                resource: resource.into(),
                available: false,
            })
        });
        let resources = resources.collect();
        Box::pin(async { Ok(resources) })
    }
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

    fn request_iq<'a>(&'a self, request: RoutedStanza<G>, _: Duration) -> IqResponseFuture<'a, G> {
        let view = request.resolve().unwrap();
        if let Some(asked) = &mut *self.asked.borrow_mut() {
            let query = view.child("query", INFO_NAMESPACE).unwrap().unwrap();
            let node = query.attribute("node", "").unwrap().unwrap();
            let (_, wants) = node.split_once('#').unwrap();
            asked.push(wants.to_owned());
            let answer = capabilities(wants.split('+'));
            return Box::pin(async move { Ok(parse_stanza(&answer).await) });
        }
        let to = view.to().unwrap().unwrap();
        let answer = self.answers.borrow_mut().remove(to.as_str());
        Box::pin(async move { answer.ok_or(DeliveryError) })
    }

    fn account_headline<'a>(
        &'a self,
        message: RoutedStanza<G>,
    ) -> crate::ExtensionFuture<'a, Sent> {
        Box::pin(async move {
            let held = self.held.borrow_mut().take();
            if let Some(held) = held {
                held.recv().await.unwrap();
            }
            let view = message.resolve().unwrap();
            let mut event = String::new();
            view.child("event", EVENT_NAMESPACE)
                .unwrap()
                .unwrap()
                .write_xml(&mut event)
                .unwrap();
            let event = event
                .strip_prefix(&format!("<event xmlns=\"{EVENT_NAMESPACE}\">"))
                .and_then(|event| event.strip_suffix("</event>"))
                .unwrap();
            let late = match view.child("delay", DELAY_NAMESPACE).unwrap() {
                Some(_) => " late",
                None => "",
            };
            let to = view.to().unwrap().unwrap();
            self.sent.borrow_mut().push(format!("{to}{late}: {event}"));
            let addresses = view.child("addresses", ADDRESS_NAMESPACE).unwrap();
            let address = addresses.and_then(|it| it.child("address", ADDRESS_NAMESPACE).unwrap());
            let cause = address.and_then(|it| it.attribute("jid", "").unwrap());
            self.causes.borrow_mut().push(cause.unwrap().to_owned());
            stop(Point::Sent).await;
            self.outcome.get().unwrap_or(Sent::Delivered)
        })
    }

    fn detach(&self, work: Deliver<G>) -> Result<(), DeliveryError> {
        if self.full.get() {
            return Err(DeliveryError);
        }
        self.detached.borrow_mut().push_back(work);
        Ok(())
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

pub(in crate::pep) struct Harness {
    pub(in crate::pep) storage: RedbStorage,
    pub(in crate::pep) registry: TestRegistry,
    pub(in crate::pep) wire: Rc<Wire>,
    /// Whether clients that want the same nodes share the answer of the first one.
    shared: Cell<bool>,
    _files: TempDir,
}

impl Harness {
    /// Alice and Carol have accounts and share presence with each other. Alice shares hers with Bob too.
    fn new() -> TestResult<Self> {
        Self::with(&["roster", "disco", "pep"], None)
    }

    pub(in crate::pep) fn with(extensions: &[&str], options: Option<&str>) -> TestResult<Self> {
        let harness = Self::open(TempDir::new()?, extensions, options)?;
        for account in [ALICE, CAROL] {
            harness.create_account(account)?;
        }
        harness.subscribe(ALICE, BOB, SubscriptionState::From, &["Friends"])?;
        harness.subscribe(ALICE, CAROL, SubscriptionState::Both, &[])?;
        harness.subscribe(CAROL, ALICE, SubscriptionState::Both, &[])?;
        Ok(harness)
    }

    fn open(files: TempDir, extensions: &[&str], options: Option<&str>) -> TestResult<Self> {
        let registry = enable(extensions, &[("example.com", options)])?
            .remove("example.com")
            .ok_or("missing host")?;
        let harness = Self {
            storage: RedbStorage::open(files.path().join(DATABASE))?,
            registry,
            wire: Rc::default(),
            shared: Cell::default(),
            _files: files,
        };
        for (_, observer) in harness.registry.session_observers() {
            observer.start(&harness.storage);
        }
        Ok(harness)
    }

    pub(in crate::pep) fn create_account(&self, account: &str) -> TestResult {
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            transaction
                .create_account(NewAccount {
                    key: key(account)?,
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
            Ok(())
        })
    }

    pub(in crate::pep) fn subscribe(
        &self,
        account: &str,
        jid: &str,
        state: SubscriptionState,
        groups: &[&str],
    ) -> TestResult {
        self.subscribe_all(account, &[jid], state, groups)
    }

    fn subscribe_all(
        &self,
        account: &str,
        jids: &[impl AsRef<str>],
        state: SubscriptionState,
        groups: &[&str],
    ) -> TestResult {
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            for jid in jids {
                let item = RosterItem {
                    jid: contact(jid.as_ref())?,
                    name: None,
                    groups: groups.iter().copied().map(Box::from).collect(),
                    subscription: RosterSubscription {
                        state,
                        ..RosterSubscription::default()
                    },
                };
                transaction
                    .put_roster_item(&key(account)?, &item, ANY_ROSTER)
                    .await?;
            }
            transaction.commit().await?;
            Ok(())
        })
    }

    pub(in crate::pep) fn presence(
        &self,
        session: &str,
        transition: PresenceTransition,
        wants: &[&str],
    ) -> TestResult {
        let presence = stanza(&self.announce(session, wants));
        let mut arena = Arena::<G>::try_new(Default::default())?;
        let session = Jid::parse_in(session, &mut arena)?;
        for (_, observer) in self.registry.session_observers() {
            let change = SessionChange {
                session: session.resolve(&arena)?,
                event: SessionEvent::Presence {
                    transition,
                    stanza: &presence,
                },
            };
            block_on(observer.session_changed(change, &self.storage, &*self.wire))?;
        }
        Ok(())
    }

    fn contact_presence(
        &self,
        account: &str,
        from: &str,
        kind: ContactPresenceKind,
        wants: &[&str],
    ) -> TestResult {
        let presence = stanza(&self.announce(from, wants).replacen(
            "<presence",
            &format!("<presence from='{from}'"),
            1,
        ));
        let account = key(account)?;
        for (_, observer) in self.registry.contact_presence_observers() {
            let presence = ContactPresence {
                account: &account,
                kind,
                stanza: &presence,
            };
            block_on(observer.contact_presence(presence, &self.storage, &*self.wire))?;
        }
        Ok(())
    }

    fn announce(&self, resource: &str, wants: &[&str]) -> String {
        self.wire.answers.borrow_mut().insert(
            resource.into(),
            stanza(&capabilities(wants.iter().copied())),
        );
        let (hash, ver) = if self.shared.get() {
            let features: String = wants.iter().map(|node| format!("{node}+notify<")).collect();
            ("sha-1", STANDARD.encode(Sha1::digest(features)))
        } else {
            // The server cannot verify this one, so it asks each resource.
            ("md5", wants.join("+"))
        };
        format!(
            "<presence><c xmlns='{}' hash='{hash}' node='https://client.example' ver='{ver}'/></presence>",
            crate::caps::NAMESPACE
        )
    }

    pub(in crate::pep) fn online(&self, session: &str, wants: &[&str]) -> TestResult<Vec<String>> {
        self.presence(session, PresenceTransition::Initial, wants)?;
        self.run()
    }

    pub(in crate::pep) fn contact_online(
        &self,
        from: &str,
        wants: &[&str],
    ) -> TestResult<Vec<String>> {
        self.contact_presence(ALICE, from, ContactPresenceKind::Available, wants)?;
        self.run()
    }

    pub(in crate::pep) fn set_in(
        &self,
        namespace: &str,
        sender: &str,
        actions: &str,
    ) -> TestResult<Result<Vec<AccountKey>, Refused>> {
        self.set_at(bare(sender), namespace, sender, actions)
    }

    fn set_at(
        &self,
        owner: &str,
        namespace: &str,
        sender: &str,
        actions: &str,
    ) -> TestResult<Result<Vec<AccountKey>, Refused>> {
        let effects = match self.commit_at(owner, namespace, sender, actions)? {
            Ok(effects) => effects,
            Err(refused) => return Ok(Err(refused)),
        };
        block_on((effects.deliver)(&*self.wire))?;
        Ok(Ok(effects.accounts))
    }

    /// Makes a request and leaves its effects to the caller.
    fn commit_at(
        &self,
        owner: &str,
        namespace: &str,
        sender: &str,
        actions: &str,
    ) -> TestResult<Result<Effects<G>, Refused>> {
        let kind = IqRequestType::Set;
        let handler = self
            .registry
            .iq()
            .find(IqScope::Account, kind, namespace, "pubsub")
            .ok_or("missing route")?;
        let reply = block_on(commit_while(
            handler.as_ref(),
            kind,
            [sender, owner],
            &format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>"),
            &self.storage,
            &*self.wire,
            async || Ok(()),
        ))?;
        Ok(reply
            .map(|(_, effects)| effects)
            .map_err(|error| Refused(error.condition().as_str())))
    }

    pub(in crate::pep) fn create_unreadable(&self, node: &str) -> TestResult {
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            let quota = PepOptions::default().profile().quota;
            transaction
                .create_pubsub_node(ALICE, node, b"unreadable", quota)
                .await?;
            transaction.commit().await?;
            Ok(())
        })
    }

    /// Deletes a node of Alice for the operator. Returns the accounts whose turn the effects took, or `None` for a
    /// missing node.
    pub(in crate::pep) fn take_down(&self, node: &str) -> TestResult<Option<Vec<AccountKey>>> {
        self.take_down_slowly(node, || Ok(()))
    }

    /// Does the same, with other work between the commit and the effects.
    fn take_down_slowly(
        &self,
        node: &str,
        meanwhile: impl FnOnce() -> TestResult,
    ) -> TestResult<Option<Vec<AccountKey>>> {
        let nodes = self.registry.account_nodes().ok_or("missing provider")?;
        let effects = block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            let effects = nodes
                .delete_node(
                    &key(ALICE)?,
                    node,
                    &mut transaction,
                    &*self.wire,
                    &*self.wire,
                )
                .await
                .map_err(|error| format!("{error:?}"))?;
            transaction.commit().await?;
            TestResult::Ok(effects)
        })?;
        let Some(effects) = effects else {
            return Ok(None);
        };
        meanwhile()?;
        block_on((effects.deliver)(&*self.wire))?;
        Ok(Some(effects.accounts))
    }

    pub(in crate::pep) fn publish(
        &self,
        node: &str,
        item: &str,
    ) -> TestResult<Result<Vec<AccountKey>, Refused>> {
        self.publish_as(DESK, node, item)
    }

    fn publish_as(
        &self,
        sender: &str,
        node: &str,
        item: &str,
    ) -> TestResult<Result<Vec<AccountKey>, Refused>> {
        self.set_in(
            NAMESPACE,
            sender,
            &format!(
                "<publish node='{node}'><item id='{item}'><a xmlns='urn:a'/></item></publish>"
            ),
        )
    }

    /// Subscribes an address of `jid` to a node of Alice.
    pub(in crate::pep) fn follow(&self, node: &str, jid: &str) -> TestResult {
        let subscribe = format!("<subscribe node='{node}' jid='{jid}'/>");
        self.set_at(ALICE, NAMESPACE, jid, &subscribe)??;
        Ok(())
    }

    fn clear_subscriber(&self, account: &str) -> TestResult {
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            transaction.clear_pubsub_subscriber(account).await?;
            transaction.commit().await?;
            Ok(())
        })
    }

    pub(in crate::pep) fn followers(&self, node: &str) -> TestResult<Vec<String>> {
        let rows = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(
                transaction
                    .pubsub_subscriptions_after(ALICE, node, None, NonZeroUsize::MAX)
                    .await?,
            )
        })?;
        Ok(rows.into_iter().map(|(jid, _)| jid).collect())
    }

    pub(in crate::pep) fn configure(&self, node: &str, fields: &[(&str, &str)]) -> TestResult {
        let fields: String = fields
            .iter()
            .map(|(name, value)| {
                format!("<field var='pubsub#{name}'><value>{value}</value></field>")
            })
            .collect();
        self.set_in(OWNER_NAMESPACE, DESK, &format!("<configure node='{node}'><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field>{fields}</x></configure>"))??;
        Ok(())
    }

    /// Runs all detached work and returns what it sent.
    pub(in crate::pep) fn run(&self) -> TestResult<Vec<String>> {
        while let Some(work) = self.next_work() {
            block_on(work(&*self.wire))?;
        }
        Ok(self.sent())
    }

    /// Makes the resource available and returns before it gets any last item.
    fn ask_first(&self, session: &str, wants: &[&str]) -> TestResult {
        self.presence(session, PresenceTransition::Initial, wants)?;
        let query = self.wire.detached.borrow_mut().pop_back();
        block_on(query.ok_or("missing request")?(&*self.wire))?;
        Ok(())
    }

    /// Runs `work`, with `meanwhile` while its first message is on its way.
    pub(in crate::pep) fn while_sending(
        &self,
        work: Deliver<G>,
        meanwhile: impl FnOnce() -> TestResult,
    ) -> TestResult {
        let (release, held) = async_channel::bounded(1);
        *self.wire.held.borrow_mut() = Some(held);
        let mut work = pin!(work(&*self.wire));
        while self.wire.held.borrow().is_some() {
            assert!(waits(work.as_mut()));
        }
        meanwhile()?;
        release.try_send(())?;
        Ok(block_on(work)?)
    }

    pub(in crate::pep) fn next_work(&self) -> Option<Deliver<G>> {
        self.wire.detached.borrow_mut().pop_front()
    }

    pub(in crate::pep) fn sent(&self) -> Vec<String> {
        self.wire.sent.take()
    }

    fn forget(&self, account: &str) -> TestResult<Vec<Deliver<G>>> {
        block_on(async {
            let before = Arc::new(self.storage.begin_read().await?);
            let mut transaction = self.storage.begin_write().await?;
            let account = key(account)?;
            let mut effects = Vec::new();
            for (name, handler) in self.registry.account_handlers() {
                if *name != crate::pep::NAME {
                    continue;
                }
                effects.push(
                    handler
                        .forget_account(
                            &mut transaction,
                            &account,
                            Arc::clone(&before),
                            &*self.wire,
                        )
                        .await
                        .map_err(|error| format!("{error:?}"))?,
                );
            }
            Ok(effects)
        })
    }

    pub(in crate::pep) fn sample(&self, name: &str) -> TestResult<u64> {
        let mut registry = prometheus_client::registry::Registry::default();
        for source in self.registry.collectors() {
            registry.register_collector(source.collector());
        }
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry)?;
        output
            .lines()
            .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
            .map_or(Ok(0), |value| Ok(value.parse()?))
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::pep) struct Refused(pub(in crate::pep) &'static str);

impl std::fmt::Display for Refused {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.0)
    }
}

impl Error for Refused {}

/// The answer of a client that wants these nodes.
fn capabilities<'a>(wants: impl Iterator<Item = &'a str>) -> String {
    let features: String = wants
        .map(|node| format!("<feature var='{node}+notify'/>"))
        .collect();
    format!("<iq type='result' id='caps'><query xmlns='{INFO_NAMESPACE}'>{features}</query></iq>")
}

fn item(to: &str, node: &str, item: &str) -> String {
    format!(
        "{to}: <items node=\"{node}\"><item id=\"{item}\"><a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\"/></item></items>"
    )
}

fn last_item(to: &str, node: &str, id: &str) -> String {
    item(&format!("{to} late"), node, id)
}

fn retraction(to: &str, node: &str, items: impl Iterator<Item = usize>) -> String {
    let items: String = items
        .map(|item| format!("<retract id=\"{item}\"/>"))
        .collect();
    format!("{to}: <items node=\"{node}\">{items}</items>")
}

/// Whether the work is not over yet, after giving storage a moment.
fn waits(work: Pin<&mut (impl Future + ?Sized)>) -> bool {
    std::thread::sleep(Duration::from_millis(1));
    work.poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
}

#[test]
fn an_account_with_too_many_waiting_changes_may_make_no_more_until_they_are_sent() -> TestResult {
    let test = Harness::new()?;
    assert!(test.online(PHONE, &["n"])?.is_empty());
    for id in 1..=32 {
        test.publish("n", &id.to_string())??;
    }
    assert_eq!(test.wire.detached.borrow().len(), 1);
    for (namespace, actions) in [
        (
            NAMESPACE,
            "<publish node='n'><item id='33'><a xmlns='urn:a'/></item></publish>",
        ),
        (NAMESPACE, "<create node='other'/>"),
        (OWNER_NAMESPACE, "<delete node='n'/>"),
    ] {
        assert_eq!(
            test.set_in(namespace, DESK, actions)?,
            Err(Refused("resource-constraint"))
        );
    }
    test.set_in(
        NAMESPACE,
        CAROL_DESK,
        "<publish node='other'><item><a xmlns='urn:a'/></item></publish>",
    )??;
    assert_eq!(
        test.sample("pep_requests_total{operation=\"publish\",outcome=\"limit\"}")?,
        1
    );

    let expected: Vec<_> = (1..=32)
        .map(|id| item(PHONE, "n", &id.to_string()))
        .collect();
    assert_eq!(test.run()?, expected);
    test.publish("n", "34")??;
    assert_eq!(test.run()?, [item(PHONE, "n", "34")]);
    Ok(())
}

#[test]
fn large_items_that_wait_take_the_places_of_several_small_ones() -> TestResult {
    let test = Harness::with(
        &["roster", "disco", "pep"],
        Some("max_item_bytes = 3000000"),
    )?;
    assert!(test.online(PHONE, &["n", "empty"])?.is_empty());
    let publish = |node: &str, id: usize, bytes: usize| {
        let payload = format!("<a xmlns='urn:a'>{}</a>", "t".repeat(bytes));
        let actions = format!("<publish node='{node}'><item id='{id}'>{payload}</item></publish>");
        test.set_in(NAMESPACE, DESK, &actions)
    };
    let refused = Err(Refused("resource-constraint"));
    let mut next = 0;
    for (bytes, places) in [
        (3 * MAX_BYTES_PER_PLACE + 1, 4),
        (MAX_BYTES_PER_PLACE, 2),
        (1, 1),
        (2_900_000, 32),
    ] {
        let ids: Vec<_> = (next..).take(32 / places).collect();
        for id in &ids {
            publish("n", *id, bytes)??;
        }
        next += ids.len();
        assert_eq!(publish("n", next, bytes)?, refused, "{bytes}");
        assert_eq!(publish("n", next, 1)?, refused, "{bytes}");
        assert_eq!(test.run()?.len(), ids.len());
    }

    test.set_in(NAMESPACE, DESK, "<create node='empty'/>")??;
    test.configure("empty", &[("deliver_payloads", "0")])?;
    for id in 0..32 {
        publish("empty", id, 3 * MAX_BYTES_PER_PLACE)??;
    }
    assert_eq!(publish("empty", 32, 1)?, refused);
    assert_eq!(test.run()?.len(), 32);
    Ok(())
}

#[test]
fn the_operator_deletes_a_node_of_an_account_with_too_many_waiting_changes() -> TestResult {
    let test = Harness::new()?;
    assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
    for id in 1..=32 {
        test.publish("n", &id.to_string())??;
    }
    assert_eq!(
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")?,
        Err(Refused("resource-constraint"))
    );
    assert_eq!(test.take_down("n")?, Some(vec![key(ALICE)?]));
    assert_eq!(test.take_down("n")?, None);
    assert_eq!(
        test.publish("n", "33")?,
        Err(Refused("resource-constraint"))
    );

    let deletion = format!("{BOB_DESK}: <delete node=\"n\"/>");
    assert_eq!(test.run()?, [deletion]);
    test.publish("n", "34")??;
    assert_eq!(test.run()?, [item(BOB_DESK, "n", "34")]);
    Ok(())
}

#[test]
fn a_node_that_the_operator_deletes_is_announced_like_one_that_the_owner_deletes() -> TestResult {
    type Delete = fn(&Harness) -> TestResult;
    let deletions: [Delete; 2] = [
        |test| {
            test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
            Ok(())
        },
        |test| {
            test.take_down("n")?.ok_or("missing node")?;
            Ok(())
        },
    ];
    for (settings, heard) in [
        (
            &[("access_model", "open")][..],
            &[PHONE, BOB_DESK, CAROL_DESK][..],
        ),
        (&[("access_model", "whitelist")], &[PHONE]),
        (
            &[
                ("access_model", "roster"),
                ("roster_groups_allowed", "Friends"),
            ],
            &[PHONE, BOB_DESK],
        ),
    ] {
        for delete in deletions {
            let test = Harness::new()?;
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.follow("n", CAROL_DESK)?;
            test.wire.bound.borrow_mut().push(CAROL_DESK);
            test.configure("n", settings)?;
            assert!(test.online(PHONE, &["n"])?.is_empty());
            assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
            delete(&test)?;
            let expected: Vec<_> = heard
                .iter()
                .map(|to| format!("{to}: <delete node=\"n\"/>"))
                .collect();
            assert_eq!(test.run()?, expected, "{settings:?}");
            assert!(test.followers("n")?.is_empty());
        }
    }
    Ok(())
}

#[test]
fn only_the_notifications_of_a_deletion_by_the_operator_are_counted() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    assert!(test.contact_online(BOB_DESK, &["n"])?.len() == 1);
    test.take_down("n")?.ok_or("missing node")?;
    test.run()?;
    assert_eq!(
        test.sample("pep_requests_total{operation=\"delete\",outcome=\"ok\"}")?,
        0
    );
    assert_eq!(
        test.sample("pep_notifications_total{kind=\"delete\",outcome=\"delivered\"}")?,
        1
    );
    Ok(())
}

#[test]
fn a_change_that_nobody_wants_to_hear_of_sends_nothing() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    assert!(test.online(PHONE, &["other"])?.is_empty());
    assert!(test.contact_online(BOB_DESK, &["n"])?.len() == 1);
    test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"])?;
    test.publish("n", "2")??;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn only_a_change_that_is_announced_takes_the_turn_of_its_account() -> TestResult {
    let test = Harness::new()?;
    assert_eq!(
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??,
        Vec::new()
    );
    assert_eq!(test.publish("n", "1")??, [key(ALICE)?]);
    let subscribe = format!("<subscribe node='n' jid='{BOB_DESK}'/>");
    assert_eq!(
        test.set_at(ALICE, NAMESPACE, BOB_DESK, &subscribe)??,
        Vec::new()
    );
    Ok(())
}

#[test]
fn a_waiting_notification_is_kept_from_a_contact_that_may_not_read_the_node_anymore() -> TestResult
{
    type Change = fn(&Harness) -> TestResult;
    let changes: [(Change, bool); 5] = [
        (|_| Ok(()), true),
        (
            |test| test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"]),
            false,
        ),
        (
            |test| test.subscribe(ALICE, BOB, SubscriptionState::From, &["Work"]),
            false,
        ),
        (
            |test| test.configure("n", &[("access_model", "whitelist")]),
            false,
        ),
        (
            |test| test.configure("n", &[("roster_groups_allowed", "Work")]),
            false,
        ),
    ];
    for (change, heard) in changes {
        let test = Harness::new()?;
        assert!(test.online(PHONE, &["n"])?.is_empty());
        assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure(
            "n",
            &[
                ("access_model", "roster"),
                ("roster_groups_allowed", "Friends"),
            ],
        )?;
        test.publish("n", "1")??;
        change(&test)?;
        let mut expected = vec![item(PHONE, "n", "1")];
        expected.extend(heard.then(|| item(BOB_DESK, "n", "1")));
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[test]
fn a_contact_hears_only_of_the_deletion_of_a_node_that_is_gone_or_was_created_again() -> TestResult
{
    let test = Harness::new()?;
    assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
    for recreated in [false, true] {
        test.publish("n", "1")??;
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        if recreated {
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.configure("n", &[("access_model", "whitelist")])?;
        }
        assert_eq!(
            test.run()?,
            [format!("{BOB_DESK}: <delete node=\"n\"/>")],
            "{recreated}"
        );
    }
    Ok(())
}

#[test]
fn a_contact_that_could_not_read_a_node_does_not_hear_of_its_deletion() -> TestResult {
    let test = Harness::new()?;
    assert!(test.online(PHONE, &["n"])?.is_empty());
    assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
    for settings in [
        &[("access_model", "whitelist")][..],
        &[
            ("access_model", "roster"),
            ("roster_groups_allowed", "Work"),
        ],
    ] {
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure("n", settings)?;
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        assert_eq!(test.run()?, [format!("{PHONE}: <delete node=\"n\"/>")]);
    }
    Ok(())
}

#[test]
fn a_waiting_deletion_is_kept_from_a_contact_whose_subscription_ended() -> TestResult {
    let test = Harness::new()?;
    assert!(test.online(PHONE, &["n"])?.is_empty());
    assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"])?;
    assert_eq!(test.run()?, [format!("{PHONE}: <delete node=\"n\"/>")]);
    Ok(())
}

#[test]
fn a_resource_gets_the_last_items_of_the_accounts_that_its_own_is_subscribed_to() -> TestResult {
    use SubscriptionState::{Both, From, None, To};

    for (state, reverse, expected) in [
        (To, From, 1),
        (Both, Both, 1),
        (From, To, 0),
        (None, None, 0),
        (To, None, 0),
    ] {
        let test = Harness::new()?;
        test.publish("n", "1")??;
        test.subscribe(CAROL, ALICE, state, &[])?;
        test.subscribe(ALICE, CAROL, reverse, &[])?;
        let sent = test.online(CAROL_DESK, &["n"])?;
        assert_eq!(sent.len(), expected, "{state:?} {reverse:?}");
        assert!(
            sent.iter()
                .all(|sent| *sent == last_item(CAROL_DESK, "n", "1"))
        );
    }
    Ok(())
}

#[test]
fn only_the_account_hears_of_a_node_whose_configuration_is_unreadable() -> TestResult {
    let test = Harness::new()?;
    test.publish("other", "1")??;
    assert_eq!(
        test.online(PHONE, &["n", "other"])?,
        [last_item(PHONE, "other", "1")]
    );
    assert_eq!(
        test.contact_online(BOB_DESK, &["n", "other"])?,
        [last_item(BOB_DESK, "other", "1")]
    );
    let deletion = [format!("{PHONE}: <delete node=\"n\"/>")];
    test.create_unreadable("n")?;
    test.set_in(OWNER_NAMESPACE, DESK, "<purge node='n'/>")??;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    assert_eq!(test.run()?, deletion);
    test.create_unreadable("n")?;
    test.take_down("n")?.ok_or("missing node")?;
    assert_eq!(test.run()?, deletion);
    Ok(())
}

#[test]
fn a_long_eviction_is_split_into_several_retractions() -> TestResult {
    let test = Harness::new()?;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.configure("n", &[("max_items", "100"), ("notify_retract", "true")])?;
    for id in 0..70 {
        test.publish("n", &id.to_string())??;
        test.run()?;
    }
    assert_eq!(test.online(PHONE, &["n"])?, [last_item(PHONE, "n", "69")]);
    test.configure("n", &[("max_items", "1")])?;
    assert_eq!(
        test.run()?,
        [
            retraction(PHONE, "n", 0..64),
            retraction(PHONE, "n", 64..69)
        ]
    );
    Ok(())
}

#[test]
fn an_item_is_parsed_once_for_everyone_who_hears_of_it() -> TestResult {
    let test = Harness::new()?;
    test.online(PHONE, &["n"])?;
    test.online(CAROL_DESK, &["n"])?;
    test.contact_online(BOB_DESK, &["n"])?;
    test.publish("n", "1")??;
    PARSED_BYTES.set(0);
    assert_eq!(test.run()?.len(), 3);
    let stored = r#"<a xmlns="urn:a" xml:lang="" xml:space="default"/>"#;
    assert_eq!(PARSED_BYTES.get(), stored.len());
    Ok(())
}

#[test]
fn an_account_that_is_being_deleted_sends_and_gets_nothing() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.online(PHONE, &["n"])?;
    test.online(CAROL_DESK, &["n"])?;
    test.contact_online(BOB_DESK, &["n"])?;

    let everyone = |id| [PHONE, BOB_DESK, CAROL_DESK].map(|to| item(to, "n", id));
    test.publish("n", "2")??;
    drop(test.forget(ALICE)?);
    assert_eq!(test.run()?, everyone("2"));

    test.publish("n", "3")??;
    let deletion = test.forget(CAROL)?;
    assert_eq!(test.run()?, everyone("3")[..2]);
    drop(deletion);

    test.publish("n", "4")??;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Unavailable, &[])?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
    let deletion = test.forget(ALICE)?;
    assert!(test.run()?.is_empty());
    drop(deletion);

    test.publish("n", "5")??;
    for effects in test.forget(ALICE)? {
        block_on(effects(&*test.wire))?;
    }
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn a_contact_on_another_server_gets_only_what_it_may_read_of_the_account() -> TestResult {
    let test = Harness::new()?;
    for node in ["closed", "open", "own"] {
        test.publish(node, "1")??;
    }
    test.configure("closed", &[("access_model", "whitelist")])?;
    test.set_in(
        NAMESPACE,
        CAROL_DESK,
        "<publish node='other'><item id='1'><a xmlns='urn:a'/></item></publish>",
    )??;
    assert_eq!(
        test.contact_online(BOB_DESK, &["closed", "open", "other"])?,
        [last_item(BOB_DESK, "open", "1")]
    );

    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Unavailable, &[])?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["open"])?;
    test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"])?;
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn an_account_never_waits_for_another_one() -> TestResult {
    let gates = Arc::new(Gates::default());
    let accounts = (0..100)
        .map(|index| key(&format!("user{index}@example.com")))
        .collect::<TestResult<Vec<_>>>()?;
    let turns: Vec<_> = accounts
        .iter()
        .map(|account| gates.enter(account).now_or_never())
        .collect();
    assert!(turns.iter().all(|turn| matches!(turn, Some(Some(_)))));
    assert!(gates.close(&key(ALICE)?).now_or_never().is_some());

    let mut waiting = Box::pin(gates.enter(&accounts[0]));
    assert!(waits(waiting.as_mut()));
    drop(turns);
    assert_eq!(gates.len(), 1);
    drop(waiting);
    assert_eq!(gates.len(), 0);
    Ok(())
}

#[test]
fn long_item_ids_are_retracted_in_messages_that_other_servers_accept() -> TestResult {
    let items: Vec<_> = (0..64)
        .map(|id| format!("{id:02}{}", "&".repeat(2_045)))
        .collect();
    let event = Event::Retracted {
        node: "&".repeat(255),
        items: items.clone(),
        notify: true,
    };
    let owner = format!("{}@example.com", "a".repeat(1_000));
    let resource = |jid: &str| format!("{jid}/{}", "&".repeat(1_023));
    let mut retracted = Vec::new();
    for (_, notice) in notices(&event) {
        let message = message(
            &key(&owner)?,
            &resource(BOB),
            &resource(&owner),
            &notice,
            &Wire::default(),
        )?;
        let mut xml = String::new();
        message.resolve()?.write_xml(&mut xml)?;
        assert!(xml.len() < 65_536, "{}", xml.len());
        let Notice::Retract { items, .. } = notice else {
            return Err("not a retraction".into());
        };
        retracted.extend_from_slice(items);
    }
    assert_eq!(retracted, items);
    Ok(())
}

#[test]
fn a_contact_that_was_approved_while_online_gets_the_next_item() -> TestResult {
    const EVE: &str = "eve@example.com";
    let wants = &["a", "closed", "never", "quiet"];
    for shared in [false, true] {
        let test = Harness::new()?;
        test.shared.set(shared);
        test.create_account(EVE)?;
        test.online(&format!("{EVE}/desk"), wants)?;
        for node in wants {
            test.publish(node, "1")??;
        }
        test.configure("closed", &[("access_model", "whitelist")])?;
        for node in ["never", "quiet"] {
            test.configure(node, &[("send_last_published_item", "never")])?;
        }
        test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
        test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, wants)?;
        test.publish("a", "2")??;
        test.subscribe(ALICE, BOB, SubscriptionState::Both, &[])?;
        test.publish("closed", "2")??;
        test.set_in(
            NAMESPACE,
            DESK,
            "<retract node='never' notify='true'><item id='1'/></retract>",
        )??;
        assert!(test.run()?.is_empty());

        test.publish("never", "2")??;
        assert_eq!(
            test.run()?,
            [
                last_item(BOB_DESK, "a", "2"),
                last_item(BOB_DESK, "never", "2")
            ],
            "{shared}"
        );
        test.publish("never", "3")??;
        assert_eq!(test.run()?, [item(BOB_DESK, "never", "3")]);
    }
    Ok(())
}

#[test]
fn a_subscribed_contact_that_was_approved_while_online_gets_the_next_item() -> TestResult {
    for shared in [false, true] {
        for setting in ["never", "on_sub_and_presence"] {
            for is_subscribed in [false, true] {
                let case = format!("{shared} {setting} {is_subscribed}");
                let test = Harness::new()?;
                test.shared.set(shared);
                test.publish("m", "1")??;
                test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
                test.configure("n", &[("send_last_published_item", setting)])?;
                test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
                test.contact_presence(
                    ALICE,
                    BOB_DESK,
                    ContactPresenceKind::Available,
                    &["m", "n"],
                )?;
                test.subscribe(ALICE, BOB, SubscriptionState::Both, &[])?;
                if is_subscribed {
                    test.follow("n", BOB_DESK)?;
                }
                assert!(test.run()?.is_empty());

                test.publish("n", "1")??;
                let mut expected = ["m", "n"]
                    .map(|node| last_item(BOB_DESK, node, "1"))
                    .to_vec();
                if is_subscribed {
                    expected.insert(0, item(BOB_DESK, "n", "1"));
                }
                assert_eq!(test.run()?, expected, "{case}");
                test.publish("n", "2")??;
                assert_eq!(test.run()?, [item(BOB_DESK, "n", "2")], "{case}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_resource_gets_an_item_while_it_is_asked_what_it_wants() -> TestResult {
    for resource in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_subscribed in [false, true] {
            let test = Harness::new()?;
            test.wire.bound.borrow_mut().push(resource);
            test.publish("n", "1")??;
            test.publish_as(CAROL_DESK, "n", "carol")??;
            test.run()?;
            if resource == BOB_DESK {
                test.contact_presence(ALICE, resource, ContactPresenceKind::Available, &["n"])?;
            } else {
                test.presence(resource, PresenceTransition::Initial, &["n"])?;
            }
            let request = test.next_work().ok_or("missing request")?;
            if is_subscribed {
                test.follow("n", resource)?;
                assert_eq!(test.run()?, [last_item(resource, "n", "1")]);
            }
            test.publish("n", "2")??;
            let mut sent = test.run()?;
            block_on(request(&*test.wire))?;
            sent.extend(test.run()?);
            let mut expected = vec![last_item(resource, "n", "2")];
            expected.extend(is_subscribed.then(|| item(resource, "n", "2")));
            if resource != BOB_DESK {
                expected.push(last_item(resource, "n", "carol"));
            }
            sent.sort();
            expected.sort();
            assert_eq!(sent, expected, "{is_subscribed}");
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Step {
    Unsubscribe,
    ChangeCapabilities,
    PublishAgain,
    Notify,
    Answer,
    CatchUp,
}

/// Every order of the steps in which the resource answers before it catches up.
fn orders(steps: &[Step]) -> Vec<Vec<Step>> {
    if steps.is_empty() {
        return vec![Vec::new()];
    }
    let mut orders = Vec::new();
    for (index, last) in steps.iter().enumerate() {
        let mut others = steps.to_vec();
        others.remove(index);
        if *last == Step::Answer && others.contains(&Step::CatchUp) {
            continue;
        }
        for mut order in self::orders(&others) {
            order.push(*last);
            orders.push(order);
        }
    }
    orders
}

/// The id of the item in a message, with a mark if it is the last item of the node and not a notification.
fn mark(message: &str) -> Option<String> {
    let (to, event) = message.split_once(": ")?;
    let id = event.split_once("item id=\"")?.1.get(..1)?;
    let kind = if to.ends_with(" late") { "last " } else { "" };
    Some(format!("{kind}{id}"))
}

/// The notifications of two items for a resource that hears of the node, at the latest, after the turn of the first.
fn notifications(hears_at_turn: bool, is_second_in_turn: bool) -> &'static [&'static str] {
    match (hears_at_turn, is_second_in_turn) {
        (true, _) => &["1", "2"],
        (false, false) => &["2"],
        (false, true) => &[],
    }
}

/// Publishes for a subscribed resource that still has to say that it wants the node. Returns the marks of the items that
/// it received.
/// Without an outcome, there is no room to send the notification. A refused last item counts as received.
fn deliver_in_order(
    (resource, is_held): (&'static str, bool),
    setting: &str,
    outcome: Option<Sent>,
    steps: &[Step],
) -> TestResult<Vec<String>> {
    let test = Harness::new()?;
    *test.wire.asked.borrow_mut() = Some(Vec::new());
    test.wire.bound.borrow_mut().push(resource);
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.configure("n", &[("send_last_published_item", setting)])?;
    let is_remote = resource == BOB_DESK;
    if is_held {
        test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
    }
    if is_remote {
        test.contact_presence(ALICE, resource, ContactPresenceKind::Available, &["n"])?;
        test.subscribe(ALICE, BOB, SubscriptionState::Both, &[])?;
    } else {
        test.presence(resource, PresenceTransition::Initial, &["n"])?;
    }
    let mut request = test.next_work();
    test.follow("n", resource)?;
    assert!(test.run()?.is_empty());

    test.wire.full.set(outcome.is_none());
    test.publish("n", "1")??;
    test.wire.full.set(false);
    let mut notify = test.next_work();
    request = request.or_else(|| test.next_work());
    let mut catch_up = None;
    let mut received = Vec::new();
    for step in steps {
        let work = match step {
            Step::Unsubscribe => {
                test.clear_subscriber(bare(resource))?;
                None
            }
            Step::ChangeCapabilities if is_remote => {
                let wants = &["m", "n"];
                test.contact_presence(ALICE, resource, ContactPresenceKind::Available, wants)?;
                None
            }
            Step::ChangeCapabilities => {
                test.presence(resource, PresenceTransition::Update, &["m", "n"])?;
                None
            }
            Step::PublishAgain => {
                test.publish("n", "2")??;
                None
            }
            Step::Notify => notify.take(),
            Step::Answer => request.take(),
            Step::CatchUp => catch_up.take(),
        };
        let Some(work) = work else {
            continue;
        };
        let is_refused = *step == Step::Notify && outcome != Some(Sent::Delivered);
        test.wire.outcome.set(outcome.filter(|_| is_refused));
        block_on(work(&*test.wire))?;
        test.wire.outcome.set(None);
        if *step == Step::Answer {
            catch_up = test.wire.detached.borrow_mut().pop_back();
        }
        let mut sent = test.sent();
        sent.retain(|message| !is_refused || message.contains(" late: "));
        received.extend(sent);
    }
    received.extend(test.run()?);
    Ok(received
        .iter()
        .filter_map(|message| mark(message))
        .collect())
}

/// What the resource gets of one item, sorted: a notification if it hears of the node at its turn, and the last item.
fn messages_of_an_item(
    (_, is_held): (&str, bool),
    setting: &str,
    outcome: Option<Sent>,
    steps: &[Step],
) -> Vec<&'static str> {
    let is_before_notify = |step| {
        let mut before = steps.iter().take_while(|other| **other != Step::Notify);
        before.any(|other| *other == step)
    };
    let is_known_to_ask = !is_held && is_before_notify(Step::Answer);
    let hears = is_known_to_ask || !is_before_notify(Step::Unsubscribe);
    let is_notified = hears && outcome == Some(Sent::Delivered);
    // The turn asks a contact that was approved while online, which then gets the item whatever the node says.
    let is_asked_late = is_held && !is_before_notify(Step::ChangeCapabilities);
    let gets_last = is_asked_late || setting != "never";
    let messages = [is_notified.then_some("1"), gets_last.then_some("last 1")];
    messages.into_iter().flatten().collect()
}

#[test]
fn a_resource_that_hears_of_the_node_at_the_turn_gets_the_item_in_every_order_of_events()
-> TestResult {
    use Step::{Answer, CatchUp, Notify, Unsubscribe};

    let resources = [
        (PHONE, false),
        (CAROL_DESK, false),
        (BOB_DESK, false),
        (BOB_DESK, true),
    ];
    let subscribed = orders(&[Notify, Answer, CatchUp]);
    let unsubscribed = orders(&[Notify, Answer, CatchUp, Unsubscribe]);
    for resource in resources {
        for setting in ["never", "on_sub_and_presence"] {
            for outcome in [Some(Sent::Delivered), Some(Sent::Busy), None] {
                for steps in subscribed.iter().chain(&unsubscribed) {
                    if outcome.is_none() && resource.1 {
                        continue;
                    }
                    let mut received = deliver_in_order(resource, setting, outcome, steps)?;
                    received.sort_unstable();
                    assert_eq!(
                        received,
                        messages_of_an_item(resource, setting, outcome, steps),
                        "{resource:?} {setting} {outcome:?} {steps:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn a_resource_that_announces_other_capabilities_gets_the_item_in_every_order_of_events()
-> TestResult {
    use Step::{Answer, CatchUp, ChangeCapabilities, Notify, Unsubscribe};

    let subscribed = orders(&[Notify, CatchUp, ChangeCapabilities]);
    let unsubscribed = orders(&[Notify, CatchUp, ChangeCapabilities, Unsubscribe]);
    for resource in [(PHONE, false), (BOB_DESK, false), (BOB_DESK, true)] {
        for setting in ["never", "on_sub_and_presence"] {
            for outcome in [Sent::Delivered, Sent::Busy] {
                for steps in subscribed.iter().chain(&unsubscribed) {
                    let steps = [&[Answer], &**steps].concat();
                    let mut received = deliver_in_order(resource, setting, Some(outcome), &steps)?;
                    received.sort_unstable();
                    assert_eq!(
                        received,
                        messages_of_an_item(resource, setting, Some(outcome), &steps),
                        "{resource:?} {setting} {outcome:?} {steps:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
fn a_last_item_does_not_replace_the_item_in_a_notification() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "0")??;
    test.configure("n", &[("notify_retract", "true")])?;
    test.run()?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
    let request = test.next_work().ok_or("missing request")?;
    test.follow("n", BOB_DESK)?;
    assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "0")]);

    test.publish("n", "1")??;
    let notify = test.next_work().ok_or("missing notification")?;
    block_on(request(&*test.wire))?;
    assert_eq!(test.run()?, [""; 0]);
    block_on(notify(&*test.wire))?;
    let expected = [
        item(BOB_DESK, "n", "1"),
        retraction(BOB_DESK, "n", 0..1),
        last_item(BOB_DESK, "n", "1"),
    ];
    assert_eq!(test.sent(), expected);
    Ok(())
}

#[test]
fn a_subscribed_resource_that_is_asked_again_gets_the_last_item_too() -> TestResult {
    let test = Harness::new()?;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    let appear = || test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"]);
    appear()?;
    test.wire.answers.borrow_mut().clear();
    let request = test.next_work().ok_or("missing request")?;
    test.follow("n", BOB_DESK)?;
    assert!(test.run()?.is_empty());
    test.publish("n", "1")??;
    assert_eq!(test.run()?, [item(BOB_DESK, "n", "1")]);
    block_on(request(&*test.wire))?;
    appear()?;
    assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "1")]);
    Ok(())
}

#[test]
fn a_resource_without_a_subscription_is_not_promised_an_item() -> TestResult {
    for resource in [PHONE, BOB_DESK] {
        let test = Harness::new()?;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure("n", &[("send_last_published_item", "never")])?;
        if resource == BOB_DESK {
            test.contact_presence(ALICE, resource, ContactPresenceKind::Available, &["n"])?;
        } else {
            test.presence(resource, PresenceTransition::Initial, &["n"])?;
        }
        let request = test.next_work().ok_or("missing request")?;
        test.publish("n", "1")??;
        assert!(test.run()?.is_empty());
        block_on(request(&*test.wire))?;
        assert!(test.run()?.is_empty());
        test.publish("n", "2")??;
        assert_eq!(test.run()?, [item(resource, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_resource_ends_with_the_later_item_in_every_order_of_events() -> TestResult {
    use Step::{Answer, CatchUp, Notify, PublishAgain, Unsubscribe};

    let subscribed = orders(&[Notify, Answer, CatchUp, PublishAgain]);
    let unsubscribed = orders(&[Notify, Answer, CatchUp, PublishAgain, Unsubscribe]);
    for is_held in [false, true] {
        for outcome in [Sent::Delivered, Sent::Busy] {
            for steps in subscribed.iter().chain(&unsubscribed) {
                let resource = (BOB_DESK, is_held);
                let setting = "on_sub_and_presence";
                let received = deliver_in_order(resource, setting, Some(outcome), steps)?;
                let case = format!("{is_held} {outcome:?} {steps:?} {received:?}");
                let place = |step| steps.iter().position(|other| *other == step);
                let last_item_goes_out = place(CatchUp).max(place(Notify));
                let is_caught_up = !is_held && last_item_goes_out < place(PublishAgain);
                let is_second_in_turn = place(PublishAgain) < place(Notify);
                let is_known_to_ask = !is_held && place(Answer) < place(Notify);
                let is_subscribed = place(Unsubscribe).is_none_or(|end| Some(end) > place(Notify));
                let hears = is_known_to_ask || is_subscribed;
                let is_refused = outcome == Sent::Busy;

                let (last, notified): (Vec<_>, Vec<_>) =
                    received.iter().partition(|mark| mark.starts_with("last "));
                let expected = notifications(hears && !is_refused, is_second_in_turn);
                assert_eq!(notified, expected, "{case}");
                assert_eq!(
                    last,
                    [if is_caught_up { "last 1" } else { "last 2" }],
                    "{case}"
                );
                assert!(
                    received.last().is_some_and(|mark| mark.ends_with('2')),
                    "{case}"
                );
            }
        }
    }
    Ok(())
}

#[test]
fn a_subscribed_resource_that_changes_its_capabilities_before_it_answers_gets_the_last_item_too()
-> TestResult {
    let test = Harness::new()?;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
    let request = test.next_work();
    test.follow("n", BOB_DESK)?;
    test.run()?;
    test.publish("n", "1")??;
    assert_eq!(test.run()?, [item(BOB_DESK, "n", "1")]);
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["m", "n"])?;
    drop(request);
    assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "1")]);
    Ok(())
}

#[test]
fn a_subscription_that_brought_no_new_item_does_not_replace_the_last_one() -> TestResult {
    let test = Harness::new()?;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.configure("n", &[("max_items", "2")])?;
    for id in ["1", "2"] {
        test.publish("n", id)??;
    }
    test.run()?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
    let request = test.next_work().ok_or("missing request")?;
    test.follow("n", BOB_DESK)?;
    assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "2")]);
    let retract = "<retract node='n' notify='true'><item id='2'/></retract>";
    test.set_in(NAMESPACE, DESK, retract)??;
    assert_eq!(test.run()?, [retraction(BOB_DESK, "n", 2..3)]);
    block_on(request(&*test.wire))?;
    assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "1")]);
    Ok(())
}

#[test]
fn a_resource_gets_the_last_item_when_a_later_one_missed_it() -> TestResult {
    for (answers_before, wants, fails) in [
        (false, "n", false),
        (true, "other", false),
        (true, "n", true),
    ] {
        let test = Harness::new()?;
        let appear = |wants| {
            test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &[wants])
        };
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        appear(wants)?;
        if fails {
            test.wire.answers.borrow_mut().clear();
        }
        let mut request = test.next_work();
        test.follow("n", BOB_DESK)?;
        assert!(test.run()?.is_empty());
        test.publish("n", "1")??;
        assert_eq!(test.run()?, [item(BOB_DESK, "n", "1")]);

        if answers_before {
            block_on(request.take().ok_or("missing request")?(&*test.wire))?;
        }
        test.clear_subscriber(BOB)?;
        test.publish("n", "2")??;
        assert!(test.run()?.is_empty());
        match request {
            Some(request) => block_on(request(&*test.wire))?,
            None => appear("n")?,
        }
        assert_eq!(test.run()?, [last_item(BOB_DESK, "n", "2")], "{wants}");
    }
    Ok(())
}

#[test]
fn a_contact_that_was_approved_while_online_is_checked_again_before_the_item() -> TestResult {
    for access in ["whitelist", "presence"] {
        let test = Harness::new()?;
        test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
        test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
        test.subscribe(ALICE, BOB, SubscriptionState::Both, &[])?;
        test.publish("n", "1")??;
        test.configure("n", &[("access_model", access)])?;
        if access == "presence" {
            test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
        }
        assert!(test.run()?.is_empty(), "{access}");
    }
    Ok(())
}

#[test]
fn an_account_on_a_host_without_the_service_shows_nothing_that_it_still_stores() -> TestResult {
    const DAVE: &str = "dave@other.example";
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.create_account(DAVE)?;
    test.subscribe(DAVE, ALICE, SubscriptionState::Both, &[])?;
    test.subscribe(ALICE, DAVE, SubscriptionState::Both, &[])?;
    block_on(async {
        let mut transaction = test.storage.begin_write().await?;
        let quota = PepOptions::default().profile().quota;
        let node = transaction.pubsub_node(ALICE, "n").await?;
        let record = node.ok_or("missing node")?.record;
        transaction
            .create_pubsub_node(DAVE, "n", &record, quota)
            .await?;
        let item = transaction.pubsub_last_item(ALICE, "n").await?;
        let payload = item.ok_or("missing item")?.payload;
        let item = NewPubsubItem {
            id: "2",
            publisher: "dave@other.example/desk",
            published_at: 0,
            payload: &payload,
        };
        transaction
            .put_pubsub_item(DAVE, "n", item, NonZeroUsize::MIN, quota)
            .await?;
        transaction.commit().await?;
        TestResult::Ok(())
    })?;
    assert_eq!(test.online(PHONE, &["n"])?, [last_item(PHONE, "n", "1")]);
    Ok(())
}

#[test]
fn an_account_that_lists_itself_as_a_contact_is_served_once() -> TestResult {
    let test = Harness::new()?;
    test.subscribe(ALICE, ALICE, SubscriptionState::Both, &[])?;
    test.publish("n", "1")??;
    assert_eq!(test.online(PHONE, &["n"])?, [last_item(PHONE, "n", "1")]);
    test.publish("n", "2")??;
    assert_eq!(test.run()?, [item(PHONE, "n", "2")]);
    Ok(())
}

#[test]
fn an_account_closes_after_the_one_that_sends_for_it_is_done() -> TestResult {
    let gates = Arc::<Gates>::default();
    let account = key(ALICE)?;
    let turn = block_on(gates.enter(&account)).ok_or("closed")?;
    let mut close = pin!(gates.close(&account));
    assert!(waits(close.as_mut()));
    drop(turn);
    let closed = block_on(close);
    assert!(block_on(gates.enter(&account)).is_none());
    drop(closed);
    assert!(block_on(gates.enter(&account)).is_some());
    assert_eq!(gates.len(), 0);
    Ok(())
}

#[test]
fn a_new_item_waits_for_a_last_item_that_is_on_its_way() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.run()?;
    test.presence(PHONE, PresenceTransition::Initial, &["n"])?;
    let query = test.next_work().ok_or("missing request")?;
    block_on(query(&*test.wire))?;
    let walk = test.next_work().ok_or("missing catch-up")?;
    let (release, held) = async_channel::bounded(1);
    *test.wire.held.borrow_mut() = Some(held);
    let mut walk = pin!(walk(&*test.wire));
    while test.wire.held.borrow().is_some() {
        assert!(waits(walk.as_mut()));
    }

    test.publish("n", "2")??;
    let work = test.next_work().ok_or("missing fan-out")?;
    let mut work = pin!(work(&*test.wire));
    assert!((0..100).all(|_| waits(work.as_mut())));
    assert!(test.sent().is_empty());
    release.try_send(())?;
    block_on(async {
        match select(walk, work).await {
            Either::Left((walked, work)) => walked.and(work.await),
            Either::Right((worked, walk)) => worked.and(walk.await),
        }
    })?;
    assert_eq!(
        test.sent(),
        [last_item(PHONE, "n", "1"), item(PHONE, "n", "2")]
    );
    Ok(())
}

#[test]
fn an_item_that_is_published_while_the_last_items_go_out_is_not_lost() -> TestResult {
    for resource in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_notified in [false, true] {
            let test = Harness::new()?;
            test.wire.bound.borrow_mut().push(resource);
            test.publish("a", "1")??;
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.run()?;
            if resource == BOB_DESK {
                let wants = &["a", "n"];
                test.contact_presence(ALICE, resource, ContactPresenceKind::Available, wants)?;
            } else {
                test.presence(resource, PresenceTransition::Initial, &["a", "n"])?;
            }
            let request = test.next_work().ok_or("missing request")?;
            test.follow("n", resource)?;
            assert!(test.run()?.is_empty());
            test.publish("n", "1")??;
            let mut received = if is_notified { test.run()? } else { Vec::new() };
            block_on(request(&*test.wire))?;
            let walk = test.wire.detached.borrow_mut().pop_back();
            test.while_sending(walk.ok_or("missing catch-up")?, || {
                test.publish("n", "2")??;
                Ok(())
            })?;
            received.extend(test.run()?);
            received.retain(|message| message.contains("node=\"n\""));
            let expected = [
                item(resource, "n", "1"),
                item(resource, "n", "2"),
                last_item(resource, "n", "2"),
            ];
            assert_eq!(received, expected, "{resource} {is_notified}");
        }
    }
    Ok(())
}

#[test]
fn a_resource_that_comes_back_before_its_turn_is_served_once() -> TestResult {
    let test = Harness::new()?;
    test.publish("a", "1")??;
    test.publish("b", "1")??;
    test.contact_online(BOB_DESK, &["a", "b"])?;
    let come_back = |wants: &[&str]| -> TestResult {
        test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Unavailable, &[])?;
        test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, wants)?;
        let query = test.next_work().ok_or("missing request")?;
        block_on(query(&*test.wire))?;
        Ok(())
    };
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Unavailable, &[])?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["a"])?;
    let query = test.next_work().ok_or("missing request")?;
    block_on(query(&*test.wire))?;
    let walk = test.next_work().ok_or("missing catch-up")?;
    for wants in [&["a"][..], &["a", "b"], &["b"]] {
        come_back(wants)?;
        assert!(test.wire.detached.borrow().is_empty());
    }
    block_on(walk(&*test.wire))?;
    assert_eq!(test.sent(), [last_item(BOB_DESK, "b", "1")]);
    Ok(())
}

#[test]
fn a_resource_that_leaves_before_its_turn_gets_nothing() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.presence(PHONE, PresenceTransition::Initial, &["n"])?;
    let query = test.next_work().ok_or("missing request")?;
    block_on(query(&*test.wire))?;
    test.presence(PHONE, PresenceTransition::Unavailable, &[])?;
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn many_accounts_that_come_online_together_share_a_few_walkers() -> TestResult {
    let test = Harness::new()?;
    let sessions: Vec<_> = (0..20)
        .map(|number| format!("user{number}@example.com/desk"))
        .collect();
    for session in &sessions {
        test.create_account(bare(session))?;
        test.set_in(
            NAMESPACE,
            session,
            "<publish node='n'><item id='1'><a xmlns='urn:a'/></item></publish>",
        )??;
        let work = test.wire.detached.borrow_mut().pop_back();
        block_on(work.ok_or("missing notification")?(&*test.wire))?;
        test.presence(session, PresenceTransition::Initial, &["n"])?;
        let query = test
            .wire
            .detached
            .borrow_mut()
            .pop_back()
            .ok_or("missing request")?;
        block_on(query(&*test.wire))?;
    }
    assert_eq!(test.wire.detached.borrow().len(), 16);
    let expected: Vec<_> = sessions
        .iter()
        .map(|session| last_item(session, "n", "1"))
        .collect();
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn accounts_that_share_a_walker_take_turns() -> TestResult {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.run()?;
    for session in [PHONE, TABLET, CAROL_DESK] {
        test.ask_first(session, &["n"])?;
    }
    let walk = test.next_work().ok_or("missing catch-up")?;
    block_on(walk(&*test.wire))?;
    assert_eq!(
        test.sent(),
        [PHONE, CAROL_DESK, TABLET].map(|to| last_item(to, "n", "1"))
    );
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn a_resource_with_many_contacts_leaves_turns_to_others() -> TestResult {
    const ZED: &str = "zed@example.com";
    let test = Harness::new()?;
    test.create_account(ZED)?;
    test.subscribe(ZED, ALICE, SubscriptionState::Both, &[])?;
    for index in 0..300 {
        let contact = format!("d{index:03}@example.com");
        test.subscribe(ALICE, &contact, SubscriptionState::Both, &[])?;
    }
    test.subscribe(ALICE, ZED, SubscriptionState::Both, &[])?;
    test.publish("m", "alice")??;
    test.publish_as(CAROL_DESK, "k", "carol")??;
    test.publish_as("zed@example.com/desk", "n", "zed")??;
    test.run()?;
    test.ask_first(PHONE, &["n"])?;
    test.ask_first(CAROL_DESK, &["k"])?;

    let walk = test.next_work().ok_or("missing catch-up")?;
    let (release, held) = async_channel::bounded(1);
    *test.wire.held.borrow_mut() = Some(held);
    let mut walk = pin!(walk(&*test.wire));
    while test.wire.held.borrow().is_some() {
        assert!(waits(walk.as_mut()));
    }
    test.ask_first(PHONE, &["m", "n"])?;
    release.try_send(())?;
    block_on(walk)?;
    assert_eq!(
        test.run()?,
        [
            last_item(CAROL_DESK, "k", "carol"),
            last_item(PHONE, "n", "zed"),
            last_item(PHONE, "m", "alice"),
            last_item(PHONE, "n", "zed"),
        ]
    );
    Ok(())
}

#[test]
fn a_resource_with_many_nodes_leaves_turns_to_others() -> TestResult {
    let test = Harness::new()?;
    test.shared.set(true);
    let nodes: Vec<_> = (0..64).map(|node| format!("n{node:02}")).collect();
    let nodes: Vec<_> = nodes.iter().map(String::as_str).collect();
    for contact in ["x@example.com", "y@example.com"] {
        test.create_account(contact)?;
        test.subscribe(contact, ALICE, SubscriptionState::Both, &[])?;
        test.subscribe(ALICE, contact, SubscriptionState::Both, &[])?;
    }
    test.publish_as("y@example.com/desk", "n00", "1")??;
    test.publish_as(CAROL_DESK, "k", "1")??;
    test.run()?;
    test.ask_first(PHONE, &nodes)?;
    test.ask_first(CAROL_DESK, &["k"])?;
    assert_eq!(
        test.run()?,
        [
            last_item(CAROL_DESK, "k", "1"),
            last_item(PHONE, "n00", "1")
        ]
    );
    Ok(())
}

/// Counts how often work wakes itself, as it does to leave others a turn.
struct Turns {
    worker: ThreadId,
    taken: AtomicUsize,
}

impl Wake for Turns {
    fn wake(self: Arc<Self>) {
        if thread::current().id() == self.worker {
            self.taken.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn turns_left_by<T>(work: impl Future<Output = T>) -> (T, usize) {
    let turns = Arc::new(Turns {
        worker: thread::current().id(),
        taken: AtomicUsize::default(),
    });
    let waker = Waker::from(Arc::clone(&turns));
    let mut context = Context::from_waker(&waker);
    let mut work = pin!(work);
    loop {
        if let Poll::Ready(result) = work.as_mut().poll(&mut context) {
            return (result, turns.taken.load(Ordering::Relaxed));
        }
        thread::yield_now();
    }
}

/// How often a change of a node with this access model pauses with 0, 200, 400 and 600 more contacts.
fn pauses(access_model: &str) -> TestResult<[usize; 4]> {
    let test = Harness::new()?;
    test.publish("n", "0")??;
    test.configure(
        "n",
        &[
            ("access_model", access_model),
            ("roster_groups_allowed", "Family"),
        ],
    )?;
    test.run()?;
    let ((), one_pause) = turns_left_by(yield_to_input());
    let mut pauses = [0; 4];
    for (step, pauses) in pauses.iter_mut().enumerate() {
        test.publish("n", "1")??;
        let work = test.next_work().ok_or("missing notification")?;
        let (result, turns) = turns_left_by(work(&*test.wire));
        result?;
        // Rounds down the few turns that belong to no pause.
        *pauses = turns / one_pause;
        let contacts: Vec<_> = (0..200)
            .map(|index| format!("d{step}{index:03}@example.com"))
            .collect();
        test.subscribe_all(ALICE, &contacts, SubscriptionState::Both, &["Work"])?;
    }
    Ok(pauses)
}

#[test]
fn a_change_pauses_only_while_it_compares_the_groups_of_many_contacts() -> TestResult {
    assert_eq!(pauses("roster")?, [0, 1, 3, 4]);
    for access_model in ["presence", "open", "whitelist"] {
        assert_eq!(pauses(access_model)?, [0; 4], "{access_model}");
    }
    Ok(())
}

#[test]
fn an_account_with_too_many_waiting_resources_serves_those_that_stay() -> TestResult {
    const LIMIT: usize = 2_048;
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.run()?;
    let sessions: Vec<_> = (0..=LIMIT + 1)
        .map(|number| format!("{ALICE}/{number}"))
        .collect();
    let (waiting, late) = sessions.split_at(LIMIT);
    for session in waiting {
        test.ask_first(session, &["n"])?;
    }
    test.ask_first(&late[0], &["n"])?;
    test.presence(&waiting[0], PresenceTransition::Unavailable, &[])?;
    test.ask_first(&late[1], &["n"])?;
    let expected: Vec<_> = waiting[1..]
        .iter()
        .chain(&late[1..])
        .map(|session| last_item(session, "n", "1"))
        .collect();
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn work_that_finds_no_room_does_not_block_the_account() -> TestResult {
    for next in [TABLET, CAROL_DESK] {
        let test = Harness::new()?;
        test.publish("n", "1")??;
        test.run()?;
        test.presence(PHONE, PresenceTransition::Initial, &["n"])?;
        let query = test.next_work().ok_or("missing request")?;
        test.wire.full.set(true);
        block_on(query(&*test.wire))?;
        test.publish("n", "2")??;
        test.wire.full.set(false);
        assert!(test.run()?.is_empty());

        test.publish("n", "3")??;
        assert_eq!(test.run()?, [item(PHONE, "n", "3")]);
        assert_eq!(
            test.online(next, &["n"])?,
            [last_item(PHONE, "n", "3"), last_item(next, "n", "3")]
        );
    }
    Ok(())
}

#[test]
fn each_notification_is_counted_by_kind_and_outcome() -> TestResult {
    let test = Harness::new()?;
    test.online(PHONE, &["n"])?;
    for (index, (sent, outcome)) in [
        (Sent::Delivered, "delivered"),
        (Sent::Filtered, "filtered"),
        (Sent::Gone, "gone"),
        (Sent::Busy, "busy"),
        (Sent::Unroutable, "unroutable"),
        (Sent::Failed, "failed"),
    ]
    .into_iter()
    .enumerate()
    {
        test.wire.outcome.set(Some(sent));
        for (namespace, actions) in [
            (
                NAMESPACE,
                format!("<publish node='n'><item id='{index}'><a xmlns='urn:a'/></item></publish>"),
            ),
            (
                NAMESPACE,
                format!("<retract node='n' notify='true'><item id='{index}'/></retract>"),
            ),
            (
                NAMESPACE,
                format!("<publish node='n'><item id='{index}'><a xmlns='urn:a'/></item></publish>"),
            ),
        ] {
            test.set_in(namespace, DESK, &actions)??;
        }
        assert_eq!(test.run()?.len(), 3);
        assert_eq!(test.online(PHONE, &["n"])?.len(), 1);
        for actions in ["<purge node='n'/>", "<delete node='n'/>"] {
            test.set_in(OWNER_NAMESPACE, DESK, actions)??;
        }
        assert_eq!(test.run()?.len(), 2);
        for (kind, count) in [
            ("item", 2),
            ("last_item", 1),
            ("retract", 1),
            ("purge", 1),
            ("delete", 1),
        ] {
            assert_eq!(
                test.sample(&format!(
                    "pep_notifications_total{{kind=\"{kind}\",outcome=\"{outcome}\"}}"
                ))?,
                count,
                "{kind} {outcome}"
            );
        }
    }
    Ok(())
}

#[test]
fn a_subscribed_full_jid_hears_of_every_change_once() -> TestResult {
    let test = Harness::new()?;
    *test.wire.bound.borrow_mut() = vec![DESK, PHONE, CAROL_DESK];
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    for jid in [PHONE, BOB, BOB_DESK, CAROL, CAROL_DESK] {
        test.follow("n", jid)?;
    }
    assert!(test.run()?.is_empty());
    let everyone = [PHONE, BOB_DESK, CAROL_DESK];

    test.publish("n", "1")??;
    assert_eq!(test.run()?, everyone.map(|to| item(to, "n", "1")));
    for session in [PHONE, CAROL_DESK] {
        test.online(session, &["n"])?;
    }
    test.contact_online(BOB_DESK, &["n"])?;
    test.publish("n", "2")??;
    assert_eq!(test.run()?, everyone.map(|to| item(to, "n", "2")));

    test.set_in(OWNER_NAMESPACE, DESK, "<purge node='n'/>")??;
    assert_eq!(
        test.run()?,
        everyone.map(|to| format!("{to}: <purge node=\"n\"/>"))
    );
    assert_eq!(test.followers("n")?.len(), 5);
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    assert_eq!(
        test.run()?,
        everyone.map(|to| format!("{to}: <delete node=\"n\"/>"))
    );
    assert!(test.followers("n")?.is_empty());
    Ok(())
}

#[test]
fn a_new_subscription_gets_the_last_item_when_the_node_says_so() -> TestResult {
    for (setting, value, heard) in [
        ("send_last_published_item", "on_sub_and_presence", true),
        ("send_last_published_item", "on_sub", true),
        ("send_last_published_item", "never", false),
        ("deliver_notifications", "false", false),
    ] {
        let test = Harness::new()?;
        *test.wire.bound.borrow_mut() = vec![DESK, PHONE, CAROL_DESK];
        test.publish("n", "1")??;
        test.configure("n", &[(setting, value)])?;
        test.run()?;
        for jid in [PHONE, BOB_DESK, CAROL_DESK] {
            test.follow("n", jid)?;
            let expected: Vec<_> = heard
                .then(|| last_item(jid, "n", "1"))
                .into_iter()
                .collect();
            assert_eq!(test.run()?, expected, "{setting} {value} {jid}");
            test.follow("n", jid)?;
            assert!(test.run()?.is_empty());
        }
        test.follow("n", CAROL)?;
        assert!(test.run()?.is_empty());
    }
    Ok(())
}

#[test]
fn a_new_subscription_is_checked_again_before_the_last_item() -> TestResult {
    type Change = fn(&Harness) -> TestResult;
    let changes: [(Change, bool); 5] = [
        (|_| Ok(()), true),
        (
            |test| test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"]),
            false,
        ),
        (
            |test| test.configure("n", &[("access_model", "whitelist")]),
            false,
        ),
        (
            |test| {
                let unsubscribe = format!("<unsubscribe node='n' jid='{BOB_DESK}'/>");
                test.set_at(ALICE, NAMESPACE, BOB_DESK, &unsubscribe)??;
                Ok(())
            },
            false,
        ),
        (
            |test| {
                test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
                test.publish("n", "2")??;
                Ok(())
            },
            false,
        ),
    ];
    for (index, (change, heard)) in changes.into_iter().enumerate() {
        let test = Harness::new()?;
        test.publish("n", "1")??;
        test.run()?;
        test.follow("n", BOB_DESK)?;
        let greeting = test.next_work().ok_or("missing last item")?;
        change(&test)?;
        block_on(greeting(&*test.wire))?;
        let expected: Vec<_> = heard
            .then(|| last_item(BOB_DESK, "n", "1"))
            .into_iter()
            .collect();
        assert_eq!(test.sent(), expected, "{index}");
    }
    Ok(())
}

#[test]
fn a_subscription_that_can_get_nothing_anymore_ends_with_the_next_change() -> TestResult {
    type Change = fn(&Harness) -> TestResult;
    let changes: [(Change, &[&str]); 5] = [
        (|_| Ok(()), &[BOB_DESK, CAROL, CAROL_DESK]),
        (
            |test| test.subscribe(ALICE, BOB, SubscriptionState::To, &["Friends"]),
            &[CAROL, CAROL_DESK],
        ),
        (
            |test| test.configure("n", &[("access_model", "roster")]),
            &[BOB_DESK],
        ),
        (
            |test| test.configure("n", &[("access_model", "whitelist")]),
            &[],
        ),
        (
            |test| {
                test.wire
                    .bound
                    .borrow_mut()
                    .retain(|jid| *jid != CAROL_DESK);
                Ok(())
            },
            &[BOB_DESK, CAROL],
        ),
    ];
    for (index, (change, left)) in changes.into_iter().enumerate() {
        let test = Harness::new()?;
        *test.wire.bound.borrow_mut() = vec![DESK, CAROL_DESK];
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure("n", &[("roster_groups_allowed", "Friends")])?;
        for jid in [BOB_DESK, CAROL, CAROL_DESK] {
            test.follow("n", jid)?;
        }
        test.run()?;
        assert_eq!(test.followers("n")?.len(), 3);
        change(&test)?;
        test.publish("n", "1")??;
        assert_eq!(test.followers("n")?, left, "{index}");
        let expected: Vec<_> = left
            .iter()
            .filter(|jid| jid.contains('/'))
            .map(|jid| item(jid, "n", "1"))
            .collect();
        assert_eq!(test.run()?, expected, "{index}");
    }
    Ok(())
}

#[test]
fn a_change_that_is_not_announced_ends_the_subscriptions_too() -> TestResult {
    type Change = fn(&Harness) -> TestResult;
    let changes: [Change; 5] = [
        |test| test.configure("n", &[("access_model", "whitelist")]),
        |test| {
            test.subscribe(ALICE, BOB, SubscriptionState::None, &[])?;
            test.set_in(
                NAMESPACE,
                DESK,
                "<retract node='n'><item id='1'/></retract>",
            )??;
            Ok(())
        },
        |test| {
            test.configure("n", &[("deliver_notifications", "false")])?;
            test.subscribe(ALICE, BOB, SubscriptionState::None, &[])?;
            test.publish("n", "2")??;
            Ok(())
        },
        |test| {
            test.configure("n", &[("deliver_notifications", "false")])?;
            test.subscribe(ALICE, BOB, SubscriptionState::None, &[])?;
            test.set_in(OWNER_NAMESPACE, DESK, "<purge node='n'/>")??;
            Ok(())
        },
        |test| {
            test.configure("n", &[("deliver_notifications", "false")])?;
            test.wire.bound.borrow_mut().clear();
            test.subscribe(ALICE, BOB, SubscriptionState::None, &[])?;
            test.publish("n", "2")??;
            Ok(())
        },
    ];
    for (index, change) in changes.into_iter().enumerate() {
        let test = Harness::new()?;
        test.wire.bound.borrow_mut().push(PHONE);
        test.publish("n", "1")??;
        for jid in [BOB_DESK, PHONE] {
            test.follow("n", jid)?;
        }
        test.run()?;
        change(&test)?;
        let left: &[&str] = if index == 4 { &[] } else { &[PHONE] };
        assert_eq!(test.followers("n")?, left, "{index}");
        assert!(test.run()?.is_empty(), "{index}");
    }
    Ok(())
}

#[test]
fn a_waiting_notification_is_kept_from_a_subscriber_that_is_no_contact_anymore() -> TestResult {
    let test = Harness::new()?;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.follow("n", BOB_DESK)?;
    test.run()?;
    test.publish("n", "1")??;
    test.subscribe(ALICE, BOB, SubscriptionState::None, &[])?;
    assert!(test.run()?.is_empty());
    Ok(())
}

#[test]
fn a_waiting_notification_is_kept_from_a_resource_whose_subscription_ended() -> TestResult {
    let test = Harness::new()?;
    *test.wire.bound.borrow_mut() = vec![CAROL_DESK, PHONE];
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    for jid in [CAROL_DESK, PHONE, BOB_DESK] {
        test.follow("n", jid)?;
    }
    test.run()?;
    test.publish("n", "1")??;
    test.clear_subscriber(CAROL)?;
    test.clear_subscriber(ALICE)?;
    assert_eq!(test.run()?, [item(BOB_DESK, "n", "1")]);

    test.follow("n", CAROL_DESK)?;
    test.run()?;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    let deleted = |to: &str| format!("{to}: <delete node=\"n\"/>");
    assert_eq!(test.run()?, [BOB_DESK, CAROL_DESK].map(deleted));
    Ok(())
}

#[test]
fn a_contact_with_made_up_resources_leaves_room_for_the_others() -> TestResult {
    const LIMIT: usize = 2_048;
    const EVE_DESK: &str = "eve@remote.example/desk";
    let test = Harness::new()?;
    test.publish("n", "1")??;
    test.run()?;
    test.subscribe(ALICE, bare(EVE_DESK), SubscriptionState::From, &[])?;
    test.follow("n", EVE_DESK)?;
    for resource in 0..=LIMIT {
        test.follow("n", &format!("{BOB}/{resource}"))?;
    }
    test.ask_first(PHONE, &["n"])?;
    let last = (LIMIT - 3..=LIMIT).map(|resource| format!("{BOB}/{resource}"));
    let expected: Vec<_> = [EVE_DESK.to_owned()]
        .into_iter()
        .chain(last)
        .chain([PHONE.to_owned()])
        .map(|to| last_item(&to, "n", "1"))
        .collect();
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn contacts_with_many_subscriptions_leave_room_for_the_own_clients_of_the_account() -> TestResult {
    const CONTACTS: usize = 128;
    const RESOURCES: usize = 16;
    const WAITING: usize = 512;
    let test = Harness::new()?;
    let node = |contact: usize| format!("n{}", contact % 4);
    for index in 0..4 {
        test.publish(&node(index), "1")??;
    }
    test.run()?;
    for contact in 0..CONTACTS {
        let jid = format!("u{contact}@remote.example");
        test.subscribe(ALICE, &jid, SubscriptionState::From, &[])?;
        for resource in 0..RESOURCES {
            test.follow(&node(contact), &format!("{jid}/{resource}"))?;
        }
    }
    test.ask_first(PHONE, &["n0"])?;
    let contacts = CONTACTS - WAITING / RESOURCES..CONTACTS;
    let expected: Vec<_> = contacts
        .flat_map(|contact| {
            (RESOURCES - 4..RESOURCES).map(move |resource| {
                let jid = format!("u{contact}@remote.example/{resource}");
                last_item(&jid, &node(contact), "1")
            })
        })
        .chain([last_item(PHONE, "n0", "1")])
        .collect();
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn every_subscribed_client_of_this_server_gets_the_last_item() -> TestResult {
    let test = Harness::new()?;
    let nodes = ["0", "1", "2", "3", "4"];
    for node in nodes {
        test.publish(node, "1")??;
    }
    test.run()?;
    let mut expected = Vec::new();
    for node in nodes {
        for resource in 0..4 {
            let jid = format!("{CAROL}/{node}{resource}");
            test.follow(node, &jid)?;
            expected.push(last_item(&jid, node, "1"));
        }
    }
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn a_client_that_subscribes_to_many_nodes_waits_for_as_many_as_it_could_want() -> TestResult {
    let short: Vec<_> = (0..70).map(|index| format!("n{index}")).collect();
    let long: Vec<_> = (0..20).map(|index| format!("{index:0255}")).collect();
    for (nodes, waiting) in [(short, 64), (long, 16)] {
        let test = Harness::new()?;
        for node in &nodes {
            test.publish(node, "1")??;
            test.run()?;
        }
        for node in nodes.iter().chain(nodes.last()) {
            test.follow(node, BOB_DESK)?;
        }
        let expected: Vec<_> = nodes[nodes.len() - waiting..]
            .iter()
            .map(|node| last_item(BOB_DESK, node, "1"))
            .collect();
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Return {
    Leave,
    Appear,
    PublishAgain,
    Notify,
    Answer,
    CatchUp,
}

impl Return {
    /// Every order in which the client leaves, comes back, answers and catches up one after the other.
    fn orders() -> Vec<Vec<Self>> {
        let mut orders = vec![vec![Self::Leave, Self::Appear, Self::Answer, Self::CatchUp]];
        for step in [Self::PublishAgain, Self::Notify] {
            let longer = orders.iter().flat_map(|order| {
                (0..=order.len()).map(move |place| {
                    let mut order = order.clone();
                    order.insert(place, step);
                    order
                })
            });
            orders = longer.collect();
        }
        orders
    }
}

/// Makes a client available or unavailable to Alice, whichever server it uses.
fn appear(
    test: &Harness,
    client: &str,
    transition: PresenceTransition,
    wants: &[&str],
) -> TestResult {
    if bare(client) != BOB {
        return test.presence(client, transition, wants);
    }
    let kind = match transition {
        PresenceTransition::Unavailable => ContactPresenceKind::Unavailable,
        _ => ContactPresenceKind::Available,
    };
    test.contact_presence(ALICE, client, kind, wants)
}

/// Publishes for a client that then leaves and comes back. Returns the ids that it received.
fn come_back_in_order(
    client: &'static str,
    (wants, is_subscribed): (&[&str], bool),
    setting: &str,
    steps: &[Return],
) -> TestResult<Vec<String>> {
    let test = Harness::new()?;
    test.wire.bound.borrow_mut().push(client);
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.configure("n", &[("send_last_published_item", setting)])?;
    appear(&test, client, PresenceTransition::Initial, wants)?;
    if is_subscribed {
        test.follow("n", client)?;
    }
    assert!(test.run()?.is_empty());

    test.publish("n", "1")??;
    let mut notify = test.next_work();
    let (mut request, mut catch_up) = (None, None);
    let newest = || test.wire.detached.borrow_mut().pop_back();
    for step in steps {
        let work = match step {
            Return::Leave => {
                appear(&test, client, PresenceTransition::Unavailable, &[])?;
                None
            }
            Return::Appear => {
                appear(&test, client, PresenceTransition::Initial, wants)?;
                request = newest();
                None
            }
            Return::PublishAgain => {
                test.publish("n", "2")??;
                None
            }
            Return::Notify => notify.take(),
            Return::Answer => request.take(),
            Return::CatchUp => catch_up.take(),
        };
        if let Some(work) = work {
            block_on(work(&*test.wire))?;
        }
        if *step == Return::Answer {
            catch_up = newest();
        }
    }
    Ok(test
        .run()?
        .iter()
        .filter_map(|message| mark(message))
        .collect())
}

#[test]
fn a_client_that_comes_back_never_ends_up_with_an_older_item_in_any_order_of_events() -> TestResult
{
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_subscribed in [false, true] {
            for setting in ["never", "on_sub", "on_sub_and_presence"] {
                for steps in Return::orders() {
                    let interest = (&["n"][..], is_subscribed);
                    let received = come_back_in_order(client, interest, setting, &steps)?;
                    let case = format!("{client} {is_subscribed} {setting} {steps:?} {received:?}");
                    let place = |step| steps.iter().position(|other| *other == step);
                    let turn = place(Return::Notify);
                    let is_away = place(Return::Leave) < turn && turn < place(Return::Answer);
                    let is_second_in_turn = place(Return::PublishAgain) < turn;
                    let (last, notified): (Vec<_>, Vec<_>) =
                        received.iter().partition(|mark| mark.starts_with("last "));
                    let expected = notifications(is_subscribed || !is_away, is_second_in_turn);
                    assert_eq!(notified, expected, "{case}");
                    let sends_last = setting == "on_sub_and_presence";
                    assert_eq!(last.len(), usize::from(sends_last), "{case}");
                    let ends_newest = received.last().is_none_or(|mark| mark.ends_with('2'));
                    assert!(ends_newest, "{case}");
                }
            }
        }
    }
    Ok(())
}

#[test]
fn a_client_that_only_subscribed_gets_every_waiting_item_after_it_comes_back() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for setting in ["never", "on_sub_and_presence"] {
            for steps in Return::orders() {
                let interest = (&["other"][..], true);
                let received = come_back_in_order(client, interest, setting, &steps)?;
                assert_eq!(received, ["1", "2"], "{client} {setting} {steps:?}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_waiting_change_does_not_undo_the_last_item_of_a_client_that_came_back() -> TestResult {
    for (namespace, change, notice) in [
        (
            NAMESPACE,
            "<retract node='n' notify='true'><item id='1'/></retract>",
            "<items node=\"n\"><retract id=\"1\"/></items>",
        ),
        (OWNER_NAMESPACE, "<purge node='n'/>", "<purge node=\"n\"/>"),
        (
            OWNER_NAMESPACE,
            "<delete node='n'/>",
            "<delete node=\"n\"/>",
        ),
    ] {
        for client in [PHONE, CAROL_DESK, BOB_DESK] {
            for is_published_again in [false, true] {
                let test = Harness::new()?;
                test.publish("n", "1")??;
                appear(&test, client, PresenceTransition::Initial, &["n"])?;
                assert_eq!(test.run()?, [last_item(client, "n", "1")]);
                test.set_in(namespace, DESK, change)??;
                let notify = test.next_work().ok_or("missing notification")?;
                appear(&test, client, PresenceTransition::Unavailable, &[])?;
                appear(&test, client, PresenceTransition::Initial, &["n"])?;
                if is_published_again {
                    test.publish("n", "1")??;
                }
                assert_eq!(test.run()?, [""; 0]);
                block_on(notify(&*test.wire))?;
                let mut expected = vec![format!("{client}: {notice}")];
                if is_published_again {
                    expected.push(item(client, "n", "1"));
                    expected.push(last_item(client, "n", "1"));
                }
                assert_eq!(test.sent(), expected);
            }
        }
    }
    Ok(())
}

#[test]
fn a_refused_notification_does_not_hold_back_the_last_item() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        let test = Harness::new()?;
        appear(&test, client, PresenceTransition::Initial, &["n"])?;
        test.run()?;
        test.publish("n", "1")??;
        let notify = test.next_work().ok_or("missing notification")?;
        appear(&test, client, PresenceTransition::Unavailable, &[])?;
        appear(&test, client, PresenceTransition::Initial, &["n"])?;
        assert_eq!(test.run()?, [""; 0]);
        test.wire.outcome.set(Some(Sent::Busy));
        block_on(notify(&*test.wire))?;
        let expected = [item(client, "n", "1"), last_item(client, "n", "1")];
        assert_eq!(test.sent(), expected);
    }
    Ok(())
}

#[test]
fn a_last_item_does_not_hold_back_the_waiting_items_of_another_node() -> TestResult {
    let test = Harness::new()?;
    test.publish("m", "1")??;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.configure("n", &[("send_last_published_item", "never")])?;
    let wants = &["m", "n"];
    let late = [last_item(BOB_DESK, "m", "1")];
    assert_eq!(test.contact_online(BOB_DESK, wants)?, late);
    test.publish("n", "1")??;
    let notify = test.next_work().ok_or("missing notification")?;
    appear(&test, BOB_DESK, PresenceTransition::Unavailable, &[])?;
    assert_eq!(test.contact_online(BOB_DESK, wants)?, late);
    block_on(notify(&*test.wire))?;
    assert_eq!(test.sent(), [item(BOB_DESK, "n", "1")]);
    Ok(())
}

#[test]
fn a_client_that_stays_online_gets_every_waiting_item_before_the_last_one() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for wants_first in [false, true] {
            let test = Harness::new()?;
            test.wire.bound.borrow_mut().push(client);
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.configure("n", &[("max_items", "2")])?;
            let wants: &[_] = if wants_first { &["n"] } else { &["other"] };
            appear(&test, client, PresenceTransition::Initial, wants)?;
            if !wants_first {
                test.follow("n", client)?;
            }
            assert!(test.run()?.is_empty());
            test.publish("n", "1")??;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notifications")?;
            if wants_first {
                test.follow("n", client)?;
            } else {
                appear(&test, client, PresenceTransition::Update, &["n", "other"])?;
            }
            assert_eq!(test.run()?, [""; 0]);
            block_on(notify(&*test.wire))?;
            let expected = [
                item(client, "n", "1"),
                item(client, "n", "2"),
                last_item(client, "n", "2"),
            ];
            assert_eq!(test.sent(), expected);
        }
    }
    Ok(())
}

#[test]
fn a_client_that_the_server_stopped_tracking_gets_what_waits_if_it_comes_back() -> TestResult {
    for comes_back in [false, true] {
        let test = Harness::new()?;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure("n", &[("send_last_published_item", "never")])?;
        assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
        test.publish("n", "1")??;
        let notify = test.next_work().ok_or("missing notification")?;
        for index in 0..8 {
            let other = format!("{BOB}/{index}");
            assert!(test.contact_online(&other, &["other"])?.is_empty());
        }
        if comes_back {
            assert!(test.contact_online(BOB_DESK, &["n"])?.is_empty());
        }
        block_on(notify(&*test.wire))?;
        let expected = comes_back.then(|| item(BOB_DESK, "n", "1"));
        assert_eq!(test.sent(), Vec::from_iter(expected));
    }
    Ok(())
}

#[test]
fn a_client_that_comes_back_and_subscribes_again_ends_with_the_newest_item() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        let test = Harness::new()?;
        test.wire.bound.borrow_mut().push(client);
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        appear(&test, client, PresenceTransition::Initial, &["other"])?;
        test.follow("n", client)?;
        assert!(test.run()?.is_empty());
        test.publish("n", "1")??;
        let notify = test.next_work().ok_or("missing notification")?;
        appear(&test, client, PresenceTransition::Unavailable, &[])?;
        test.clear_subscriber(bare(client))?;
        test.publish("n", "2")??;
        appear(&test, client, PresenceTransition::Initial, &["other"])?;
        test.follow("n", client)?;
        assert_eq!(test.run()?, [""; 0]);
        block_on(notify(&*test.wire))?;
        let expected = [
            item(client, "n", "1"),
            item(client, "n", "2"),
            last_item(client, "n", "2"),
        ];
        assert_eq!(test.sent(), expected);
    }
    Ok(())
}

#[test]
fn an_item_that_was_not_announced_reaches_a_subscribed_client_as_the_last_one() -> TestResult {
    let set =
        |test: &Harness, delivers| test.configure("n", &[("deliver_notifications", delivers)]);
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for (newest, setting, is_sent) in [
            ("1", "on_sub_and_presence", true),
            ("2", "on_sub_and_presence", true),
            ("2", "on_sub", false),
            ("2", "never", false),
        ] {
            let test = Harness::new()?;
            test.wire.bound.borrow_mut().push(client);
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.configure("n", &[("send_last_published_item", setting)])?;
            appear(&test, client, PresenceTransition::Initial, &["n"])?;
            let request = test.next_work().ok_or("missing request")?;
            test.follow("n", client)?;
            assert!(test.run()?.is_empty());
            test.publish("n", "1")??;
            assert_eq!(test.run()?, [item(client, "n", "1")]);
            set(&test, "false")?;
            test.publish("n", newest)??;
            set(&test, "true")?;
            block_on(request(&*test.wire))?;
            let expected = is_sent.then(|| last_item(client, "n", newest));
            assert_eq!(test.run()?, Vec::from_iter(expected), "{client} {setting}");
        }
    }
    Ok(())
}

#[test]
fn an_item_of_an_earlier_node_does_not_hold_back_the_last_one_of_a_node_with_its_name() -> TestResult
{
    let test = Harness::new()?;
    test.wire.bound.borrow_mut().push(PHONE);
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.presence(PHONE, PresenceTransition::Initial, &["n"])?;
    let request = test.next_work().ok_or("missing request")?;
    test.follow("n", PHONE)?;
    assert!(test.run()?.is_empty());
    test.publish("n", "1")??;
    assert_eq!(test.run()?, [item(PHONE, "n", "1")]);
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    let deletion = format!("{PHONE}: <delete node=\"n\"/>");
    assert_eq!(test.run()?, [deletion]);
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    block_on(async {
        let mut transaction = test.storage.begin_write().await?;
        let quota = PepOptions::default().profile().quota;
        let item = NewPubsubItem {
            id: "2",
            publisher: DESK,
            published_at: 0,
            payload: r#"<a xmlns="urn:a" xml:lang="" xml:space="default"/>"#,
        };
        transaction
            .put_pubsub_item(ALICE, "n", item, NonZeroUsize::MIN, quota)
            .await?;
        transaction.commit().await?;
        TestResult::Ok(())
    })?;
    block_on(request(&*test.wire))?;
    assert_eq!(test.run()?, [last_item(PHONE, "n", "2")]);
    Ok(())
}

const PURGE: (&str, &str) = (OWNER_NAMESPACE, "<purge node='n'/>");
const RETRACT: (&str, &str) = (
    NAMESPACE,
    "<retract node='n' notify='true'><item id='1'/></retract>",
);

fn purge(to: &str) -> String {
    format!("{to}: <purge node=\"n\"/>")
}

fn deletion(to: &str) -> String {
    format!("{to}: <delete node=\"n\"/>")
}

/// A node with one item, whose contacts can read it, and clients that ask for it or only subscribed to it.
fn followed_node(clients: &[&'static str], is_subscribed: bool) -> TestResult<Harness> {
    let test = Harness::new()?;
    test.publish("n", "1")??;
    let wants = if is_subscribed { "other" } else { "n" };
    for client in clients {
        test.wire.bound.borrow_mut().push(client);
        appear(&test, client, PresenceTransition::Initial, &[wants])?;
        if is_subscribed {
            test.follow("n", client)?;
        }
    }
    test.run()?;
    Ok(test)
}

#[test]
fn a_change_without_an_item_is_announced_also_when_the_node_is_deleted_right_after_it() -> TestResult
{
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_subscribed in [false, true] {
            for ((namespace, change), notice) in [
                (PURGE, purge(client)),
                (RETRACT, retraction(client, "n", 1..2)),
            ] {
                let expected = [notice, deletion(client)];

                let test = followed_node(&[client], is_subscribed)?;
                test.set_in(namespace, DESK, change)??;
                test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
                assert_eq!(test.run()?, expected, "at once {is_subscribed}");

                let test = followed_node(&[client], is_subscribed)?;
                test.set_in(namespace, DESK, change)??;
                let mut sent = Vec::new();
                test.take_down_slowly("n", || {
                    sent = test.run()?;
                    Ok(())
                })?;
                sent.extend(test.run()?);
                assert_eq!(sent, expected, "between {is_subscribed}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_contact_that_could_not_read_a_node_until_its_deletion_does_not_hear_of_an_earlier_change()
-> TestResult {
    type Change = fn(&Harness) -> TestResult;
    let close: Change = |test| test.configure("n", &[("access_model", "whitelist")]);
    let end: Change = |test| test.subscribe(ALICE, BOB, SubscriptionState::To, &[]);
    let move_out: Change = |test| test.subscribe(ALICE, BOB, SubscriptionState::Both, &["Work"]);
    for (loss, is_after) in [(close, false), (end, false), (move_out, false), (end, true)] {
        for is_subscribed in [false, true] {
            for (namespace, change) in [PURGE, RETRACT] {
                let test = Harness::new()?;
                test.subscribe(ALICE, BOB, SubscriptionState::Both, &["Friends"])?;
                test.publish("n", "1")??;
                let settings = [
                    ("access_model", "roster"),
                    ("roster_groups_allowed", "Friends"),
                ];
                test.configure("n", &settings)?;
                let wants = if is_subscribed { "other" } else { "n" };
                test.contact_online(BOB_DESK, &[wants])?;
                if is_subscribed {
                    test.follow("n", BOB_DESK)?;
                    test.run()?;
                }
                test.set_in(namespace, DESK, change)??;
                if !is_after {
                    loss(&test)?;
                }
                test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
                if is_after {
                    loss(&test)?;
                }
                assert_eq!(test.run()?, [""; 0], "{is_after} {is_subscribed} {change}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_client_that_ended_its_subscription_before_a_deletion_does_not_hear_of_an_earlier_change()
-> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        let test = followed_node(&[client], true)?;
        test.set_in(PURGE.0, DESK, PURGE.1)??;
        test.clear_subscriber(bare(client))?;
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        assert_eq!(test.run()?, [""; 0]);
    }
    Ok(())
}

#[test]
fn a_change_from_before_a_deletion_is_checked_against_the_deleted_node() -> TestResult {
    for could_read in [false, true] {
        let test = followed_node(&[BOB_DESK], false)?;
        test.set_in(PURGE.0, DESK, PURGE.1)??;
        if !could_read {
            test.configure("n", &[("access_model", "whitelist")])?;
        }
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        if could_read {
            test.configure("n", &[("access_model", "whitelist")])?;
        }
        let expected = [purge(BOB_DESK), deletion(BOB_DESK)];
        let expected = if could_read { &expected[..] } else { &[] };
        assert_eq!(test.run()?, expected);

        test.configure("n", &[("access_model", "presence")])?;
        test.set_in(PURGE.0, DESK, PURGE.1)??;
        assert_eq!(test.run()?, [purge(BOB_DESK)]);
    }
    Ok(())
}

#[test]
fn a_deletion_that_failed_does_not_decide_who_hears_of_a_change() -> TestResult {
    for is_closed in [false, true] {
        let test = followed_node(&[BOB_DESK], false)?;
        test.set_in(PURGE.0, DESK, PURGE.1)??;
        let nodes = test.registry.account_nodes().ok_or("missing provider")?;
        block_on(async {
            let mut transaction = test.storage.begin_write().await?;
            let wire = &*test.wire;
            let alice = key(ALICE)?;
            let deletion = nodes.delete_node(&alice, "n", &mut transaction, wire, wire);
            let effects = deletion.await.map_err(|error| format!("{error:?}"))?;
            assert!(effects.is_some());
            TestResult::Ok(())
        })?;
        if is_closed {
            test.configure("n", &[("access_model", "whitelist")])?;
        }
        let expected = (!is_closed).then(|| purge(BOB_DESK));
        assert_eq!(test.run()?, Vec::from_iter(expected));
    }
    Ok(())
}

#[test]
fn a_change_is_checked_against_the_first_of_two_deletions_that_follow_it() -> TestResult {
    let test = followed_node(&[BOB_DESK], false)?;
    test.set_in(PURGE.0, DESK, PURGE.1)??;
    test.configure("n", &[("access_model", "whitelist")])?;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    assert_eq!(test.run()?, [deletion(BOB_DESK)]);
    Ok(())
}

#[test]
fn the_deletion_of_another_node_does_not_decide_who_hears_of_a_change() -> TestResult {
    let test = followed_node(&[BOB_DESK], false)?;
    test.set_in(NAMESPACE, DESK, "<create node='m'/>")??;
    test.configure("m", &[("access_model", "whitelist")])?;
    for change in [PURGE.1, "<delete node='m'/>", PURGE.1, "<delete node='n'/>"] {
        test.set_in(OWNER_NAMESPACE, DESK, change)??;
    }
    let expected = [purge(BOB_DESK), purge(BOB_DESK), deletion(BOB_DESK)];
    assert_eq!(test.run()?, expected);
    Ok(())
}

#[test]
fn a_last_item_leaves_out_none_of_the_waiting_items_of_a_subscribed_client() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for asks_first in [false, true] {
            let test = Harness::new()?;
            test.wire.bound.borrow_mut().push(client);
            test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
            test.configure("n", &[("max_items", "2")])?;
            appear(&test, client, PresenceTransition::Initial, &["n"])?;
            let request = test.next_work().ok_or("missing request")?;
            test.follow("n", client)?;
            assert!(test.run()?.is_empty());
            test.publish("n", "1")??;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notifications")?;
            let [first, second] = ["1", "2"].map(|id| item(client, "n", id));
            let last = last_item(client, "n", "2");
            if asks_first {
                block_on(request(&*test.wire))?;
                assert_eq!(test.run()?, [""; 0]);
                block_on(notify(&*test.wire))?;
                assert_eq!(test.sent(), [first, second, last]);
            } else {
                block_on(notify(&*test.wire))?;
                assert_eq!(test.sent(), [first, second]);
                block_on(request(&*test.wire))?;
                assert_eq!(test.run()?, [last]);
            }
        }
    }
    Ok(())
}

fn unfollow(test: &Harness, node: &str, jid: &str) -> TestResult {
    let unsubscribe = format!("<unsubscribe node='{node}' jid='{jid}'/>");
    test.set_at(ALICE, NAMESPACE, jid, &unsubscribe)??;
    Ok(())
}

#[test]
fn a_client_that_subscribes_again_gets_what_waits_and_then_the_newest_item() -> TestResult {
    type Ending = fn(&Harness, &str) -> TestResult;
    let unsubscribe: Ending = |test, client| unfollow(test, "n", client);
    let displace: Ending = |test, client| {
        (0..4).try_for_each(|index| {
            let other = format!("{}/{index}", bare(client));
            let subscribe = format!("<subscribe node='n' jid='{other}'/>");
            test.set_at(ALICE, NAMESPACE, client, &subscribe)??;
            Ok(())
        })
    };
    let clear: Ending = |test, client| test.clear_subscriber(bare(client));
    let delete: Ending = |test, _| {
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        Ok(())
    };
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_online in [false, true] {
            for (place, ending) in [unsubscribe, displace, clear, delete]
                .into_iter()
                .enumerate()
            {
                let is_deleted = place == 3;
                for (change, notice) in [
                    (None, None),
                    (Some(PURGE), Some("<purge node=\"n\"/>")),
                    (
                        Some(RETRACT),
                        Some("<items node=\"n\"><retract id=\"1\"/></items>"),
                    ),
                ] {
                    let test = Harness::new()?;
                    test.wire.bound.borrow_mut().push(client);
                    test.publish("n", "1")??;
                    test.run()?;
                    if is_online {
                        appear(&test, client, PresenceTransition::Initial, &["other"])?;
                    }
                    test.follow("n", client)?;
                    assert_eq!(test.run()?, [last_item(client, "n", "1")]);
                    match change {
                        Some((namespace, change)) => {
                            test.set_in(namespace, DESK, change)??;
                        }
                        None => {
                            test.publish("n", "1")??;
                        }
                    }
                    let notify = test.next_work().ok_or("missing notification")?;
                    ending(&test, client)?;
                    test.publish("n", "2")??;
                    test.follow("n", client)?;
                    assert_eq!(test.run()?, [""; 0]);
                    block_on(notify(&*test.wire))?;
                    let mut sent = test.sent();
                    sent.retain(|sent| sent.starts_with(client));
                    let waits = match notice {
                        Some(notice) => Some(format!("{client}: {notice}")),
                        None => (!is_deleted).then(|| item(client, "n", "1")),
                    };
                    let deletion = is_deleted.then(|| format!("{client}: <delete node=\"n\"/>"));
                    let mut expected = Vec::from_iter(waits);
                    expected.extend(deletion);
                    expected.push(item(client, "n", "2"));
                    expected.push(last_item(client, "n", "2"));
                    let case = format!("{client} {is_online} {place} {change:?}");
                    assert_eq!(sent, expected, "{case}");
                }
            }
        }
    }
    Ok(())
}

#[test]
fn a_client_that_subscribes_again_during_a_notification_ends_with_the_newest_item() -> TestResult {
    for is_sent_to_another in [false, true] {
        let test = Harness::new()?;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        if is_sent_to_another {
            test.online(PHONE, &["n"])?;
        }
        test.follow("n", BOB_DESK)?;
        assert!(test.run()?.is_empty());
        test.publish("n", "1")??;
        let notify = test.next_work().ok_or("missing notification")?;
        let mut greeting = None;
        test.while_sending(notify, || {
            unfollow(&test, "n", BOB_DESK)?;
            test.publish("n", "2")??;
            test.follow("n", BOB_DESK)?;
            let newest = test.wire.detached.borrow_mut().pop_back();
            let work = greeting.insert(newest.ok_or("missing last item")?(&*test.wire));
            assert!(waits(Pin::new(work)));
            Ok(())
        })?;
        block_on(greeting.ok_or("missing last item")?)?;
        let mut sent = test.run()?;
        sent.retain(|sent| sent.starts_with(BOB));
        let [first, second] = ["1", "2"].map(|id| item(BOB_DESK, "n", id));
        assert_eq!(sent, [first, second, last_item(BOB_DESK, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_client_that_subscribes_again_and_asks_for_the_node_ends_up_with_the_newest_item() -> TestResult
{
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        let test = followed_node(&[client], false)?;
        test.follow("n", client)?;
        test.run()?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notifications")?;
        unfollow(&test, "n", client)?;
        test.publish("n", "3")??;
        test.follow("n", client)?;
        assert_eq!(test.run()?, [""; 0]);
        block_on(notify(&*test.wire))?;
        let expected = [
            item(client, "n", "2"),
            item(client, "n", "3"),
            last_item(client, "n", "3"),
        ];
        assert_eq!(test.sent(), expected);
    }
    Ok(())
}

#[test]
fn a_client_that_stays_subscribed_gets_every_waiting_item_whatever_it_requests() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        let test = followed_node(&[client], true)?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notifications")?;
        test.follow("n", client)?;
        let unsubscribe = format!("<unsubscribe node='n' jid='{}'/>", bare(client));
        let refused = test.set_at(ALICE, NAMESPACE, client, &unsubscribe)?;
        assert!(refused.is_err());
        test.publish("n", "3")??;
        test.follow("n", client)?;
        assert!(test.run()?.is_empty());
        block_on(notify(&*test.wire))?;
        assert_eq!(test.sent(), ["2", "3"].map(|id| item(client, "n", id)));
    }
    Ok(())
}

#[test]
fn a_contact_gets_only_the_items_of_the_node_that_is_there_now() -> TestResult {
    const DELETE: (&str, &str) = (OWNER_NAMESPACE, "<delete node='n'/>");
    const CREATE: (&str, &str) = (NAMESPACE, "<create node='n'/>");
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_created_by_publish in [false, true] {
            for change in [None, Some(PURGE), Some(RETRACT)] {
                let test = followed_node(&[client], false)?;
                let mut expected = Vec::new();
                for id in ["1", "2", "3"] {
                    test.publish("n", id)??;
                    if client == PHONE || id == "3" {
                        expected.push(item(client, "n", id));
                    }
                    if id == "3" {
                        continue;
                    }
                    if let Some((namespace, change)) = change {
                        test.set_in(
                            namespace,
                            DESK,
                            &change.replace("id='1'", &format!("id='{id}'")),
                        )??;
                        let id = id.parse()?;
                        expected.push(match namespace {
                            OWNER_NAMESPACE => purge(client),
                            _ => retraction(client, "n", id..id + 1),
                        });
                    }
                    test.set_in(DELETE.0, DESK, DELETE.1)??;
                    expected.push(deletion(client));
                    if !is_created_by_publish {
                        test.set_in(CREATE.0, DESK, CREATE.1)??;
                    }
                }
                assert_eq!(test.run()?, expected, "{is_created_by_publish} {change:?}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_contact_gets_an_item_while_a_deletion_of_its_node_is_not_committed() -> TestResult {
    for client in [CAROL_DESK, BOB_DESK] {
        let test = followed_node(&[client], false)?;
        test.publish("n", "2")??;
        let nodes = test.registry.account_nodes().ok_or("missing provider")?;
        let (alice, wire) = (key(ALICE)?, &*test.wire);
        let mut transaction = block_on(test.storage.begin_write())?;
        let deletion = nodes.delete_node(&alice, "n", &mut transaction, wire, wire);
        let effects = block_on(deletion).map_err(|error| format!("{error:?}"))?;
        assert!(effects.is_some());
        assert_eq!(test.run()?, [item(client, "n", "2")]);
        drop((effects, transaction));
        test.publish("n", "3")??;
        assert_eq!(test.run()?, [item(client, "n", "3")]);
    }
    Ok(())
}

#[test]
fn the_clients_of_the_owner_that_ask_for_a_node_get_its_items_also_after_it_is_gone() -> TestResult
{
    let test = followed_node(&[TABLET], true)?;
    assert_eq!(test.online(PHONE, &["n"])?, [last_item(PHONE, "n", "1")]);
    test.publish("n", "2")??;
    test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
    test.publish("n", "3")??;
    let mut sent = test.run()?;
    sent.retain(|sent| sent.starts_with(PHONE));
    let items = ["2", "3"].map(|id| item(PHONE, "n", id));
    assert_eq!(sent, [items[0].clone(), deletion(PHONE), items[1].clone()]);
    Ok(())
}
