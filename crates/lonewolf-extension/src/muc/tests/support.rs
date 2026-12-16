// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_executor::block_on;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::muc::{MucRoomReads, MucRoomWrites};
use lonewolf_storage::{RedbStorage, Storage, StorageError, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::{Element, RoutedStanza, Stanza, StanzaNamespace, StanzaType};
use parking_lot::{Condvar, Mutex as PlMutex};
use tempfile::TempDir;

use crate::account::AccountHandler;
use crate::delivery::{
    DeliveryError, DeliveryFuture, DeliveryHandle, HandlerError, HostLookup, SessionTag,
    StanzaFactory,
};
use crate::muc::Muc;
use crate::muc::room::{QueueBudgets, RecordOwner, Registry};
use crate::service::{Sent, ServiceContext, ServiceHandler, ServiceOutbound, ServiceSender};
use crate::{Deliver, ExtensionFuture};
use crate::{HostOptions, OptionsError};

pub(crate) type G = GlobalChunkAllocator;
pub(crate) type Task = Pin<Box<dyn Future<Output = ()>>>;

pub(crate) const SERVICE: &str = "conference.localhost";
const MAX_POLL_ROUNDS: usize = 100_000;
const STALL_TIMEOUT: Duration = Duration::from_secs(10);

/// One stanza a room sent, with the outcome the sender returned for it.
#[derive(Clone, Debug)]
pub(crate) struct Out {
    pub(crate) to: String,
    pub(crate) from: String,
    pub(crate) xml: String,
    pub(crate) sent: Sent,
}

pub(crate) fn describe<A: ChunkAllocator>(stanza: &RoutedStanza<A>) -> (String, String, String) {
    let view = stanza.resolve().unwrap();
    let mut xml = String::new();
    view.write_xml(&mut xml).unwrap();
    let address = |jid: Option<lonewolf_xmpp::jid::JidRef<'_>>| {
        jid.map(|jid| jid.as_str().to_owned()).unwrap_or_default()
    };
    (
        address(view.to().unwrap()),
        address(view.from().unwrap()),
        xml,
    )
}

/// Records each stanza in send order and returns the outcome scripted for its recipient, `Delivered` by default.
/// Its wall clock stands at the Unix epoch until a test sets it, and its monotonic clock moves only when a test advances it.
pub(crate) struct RecordingSender {
    sent: PlMutex<Vec<(RoutedStanza<G>, Sent)>>,
    outcomes: PlMutex<HashMap<String, Sent>>,
    hold: PlMutex<Option<String>>,
    holding: AtomicBool,
    wall_seconds: AtomicU64,
    origin: Instant,
    elapsed: PlMutex<Duration>,
}

impl Default for RecordingSender {
    fn default() -> Self {
        Self {
            sent: PlMutex::default(),
            outcomes: PlMutex::default(),
            hold: PlMutex::default(),
            holding: AtomicBool::default(),
            wall_seconds: AtomicU64::default(),
            origin: Instant::now(),
            elapsed: PlMutex::default(),
        }
    }
}

impl RecordingSender {
    pub(crate) fn set_wall(&self, since_epoch: Duration) {
        self.wall_seconds
            .store(since_epoch.as_secs(), Ordering::Relaxed);
    }

    pub(crate) fn advance(&self, by: Duration) {
        *self.elapsed.lock() += by;
    }

    pub(crate) fn script(&self, to: &str, sent: Sent) {
        self.outcomes.lock().insert(to.to_owned(), sent);
    }

    /// Keeps the next send to `to` pending until `release` is called.
    pub(crate) fn hold(&self, to: &str) {
        *self.hold.lock() = Some(to.to_owned());
    }

    pub(crate) fn release(&self) {
        self.holding.store(false, Ordering::Relaxed);
    }

    pub(crate) fn take(&self) -> Vec<Out> {
        std::mem::take(&mut *self.sent.lock())
            .into_iter()
            .map(|(stanza, sent)| {
                let (to, from, xml) = describe(&stanza);
                Out {
                    to,
                    from,
                    xml,
                    sent,
                }
            })
            .collect()
    }

    pub(crate) fn take_stanzas(&self) -> Vec<RoutedStanza<G>> {
        std::mem::take(&mut *self.sent.lock())
            .into_iter()
            .map(|(stanza, _)| stanza)
            .collect()
    }

    pub(crate) fn clear(&self) {
        self.sent.lock().clear();
    }

    fn sent(&self) -> usize {
        self.sent.lock().len()
    }

    fn has_sent_to(&self, to: &str) -> bool {
        self.sent
            .lock()
            .iter()
            .any(|(stanza, _)| describe(stanza).0 == to)
    }
}

impl ServiceSender<G> for RecordingSender {
    fn arena(&self) -> Result<Arena<G>, DeliveryError> {
        Ok(Arena::try_new(ArenaConfig::default())?)
    }

    fn send<'a>(&'a self, stanza: RoutedStanza<G>) -> ExtensionFuture<'a, Sent> {
        let view = stanza.resolve().unwrap();
        let to = view.to().unwrap().map_or("", |to| to.as_str());
        let sent = self
            .outcomes
            .lock()
            .get(to)
            .copied()
            .unwrap_or(Sent::Delivered);
        let held = {
            let mut hold = self.hold.lock();
            let held = hold.as_deref() == Some(to);
            if held {
                *hold = None;
                self.holding.store(true, Ordering::Relaxed);
            }
            held
        };
        self.sent.lock().push((stanza, sent));
        Box::pin(poll_fn(move |_| {
            if held && self.holding.load(Ordering::Relaxed) {
                Poll::Pending
            } else {
                Poll::Ready(sent)
            }
        }))
    }

    fn wall_now(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(self.wall_seconds.load(Ordering::Relaxed))
    }

    fn now(&self) -> Instant {
        self.origin + *self.elapsed.lock()
    }

    /// Resolves on the first poll after a test advanced the clock to `deadline`.
    fn sleep_until(&self, deadline: Instant) -> ExtensionFuture<'_, ()> {
        Box::pin(poll_fn(move |_| {
            if self.now() >= deadline {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        }))
    }
}

#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Polls each task until none of them asks to run again, which a held send never does.
pub(crate) fn run_until_stalled(tasks: &RefCell<Vec<Task>>) {
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(Arc::clone(&woken));
    let mut context = Context::from_waker(&waker);
    for _ in 0..MAX_POLL_ROUNDS {
        woken.0.store(false, Ordering::Relaxed);
        tasks
            .borrow_mut()
            .retain_mut(|task| task.as_mut().poll(&mut context).is_pending());
        if !woken.0.load(Ordering::Relaxed) {
            return;
        }
    }
    panic!("room actors still run after {MAX_POLL_ROUNDS} rounds");
}

/// Records wakes from any thread, such as a storage thread that finished a write.
#[derive(Default)]
struct Signal {
    woken: PlMutex<bool>,
    condvar: Condvar,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.woken.lock() = true;
        self.condvar.notify_all();
    }
}

/// Polls each task, and waits for the next wake whenever none is pending, until `done`, which may poll with the given
/// context, holds.
fn run_until(tasks: &RefCell<Vec<Task>>, mut done: impl FnMut(&mut Context<'_>) -> bool) {
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(Arc::clone(&signal));
    let mut context = Context::from_waker(&waker);
    let deadline = Instant::now() + STALL_TIMEOUT;
    loop {
        *signal.woken.lock() = false;
        tasks
            .borrow_mut()
            .retain_mut(|task| task.as_mut().poll(&mut context).is_pending());
        if done(&mut context) {
            return;
        }
        let mut woken = signal.woken.lock();
        while !*woken {
            let waited = signal.condvar.wait_until(&mut woken, deadline);
            assert!(!waited.timed_out(), "room actors stalled");
        }
    }
}

pub(crate) struct El {
    name: &'static str,
    namespace: &'static str,
    attributes: Vec<(&'static str, String)>,
    namespaced: Vec<(&'static str, String, String)>,
    text: Option<String>,
    children: Vec<El>,
}

pub(crate) fn el(name: &'static str, namespace: &'static str) -> El {
    El {
        name,
        namespace,
        attributes: Vec::new(),
        namespaced: Vec::new(),
        text: None,
        children: Vec::new(),
    }
}

impl El {
    pub(crate) fn attr(mut self, name: &'static str, value: &str) -> Self {
        self.attributes.push((name, value.to_owned()));
        self
    }

    pub(crate) fn attr_in(mut self, name: &'static str, namespace: &str, value: &str) -> Self {
        self.namespaced
            .push((name, namespace.to_owned(), value.to_owned()));
        self
    }

    pub(crate) fn text(mut self, text: &str) -> Self {
        self.text = Some(text.to_owned());
        self
    }

    pub(crate) fn child(mut self, child: El) -> Self {
        self.children.push(child);
        self
    }

    fn build<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Element {
        let children = self
            .children
            .iter()
            .map(|child| child.build(arena))
            .collect::<Vec<_>>();
        let mut builder = Element::builder_in(self.name, self.namespace, arena).unwrap();
        for (name, value) in &self.attributes {
            builder = builder.attribute(name, "", value).unwrap();
        }
        for (name, namespace, value) in &self.namespaced {
            builder = builder.attribute(name, namespace, value).unwrap();
        }
        if let Some(text) = &self.text {
            builder = builder.text(text).unwrap();
        }
        for child in children {
            builder = builder.child(child).unwrap();
        }
        builder.build().unwrap()
    }
}

/// Puts `declarations + 1` namespace declarations in scope: one per attribute and the element's own.
pub(crate) fn crowded(declarations: usize) -> El {
    (0..declarations).fold(el("crowd", "urn:lonewolf:test:crowd"), |element, index| {
        element.attr_in("a", &format!("urn:lonewolf:test:{index}"), "v")
    })
}

pub(crate) fn stanza(
    stanza_type: StanzaType,
    from: &str,
    to: &str,
    id: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    stanza_in(stanza_type, from, to, id, None, children)
}

pub(crate) fn stanza_in(
    stanza_type: StanzaType,
    from: &str,
    to: &str,
    id: Option<&str>,
    lang: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    stanza_scoped(
        stanza_type,
        StanzaNamespace::Client,
        from,
        to,
        id,
        lang,
        children,
    )
}

pub(crate) fn stanza_scoped(
    stanza_type: StanzaType,
    namespace: StanzaNamespace,
    from: &str,
    to: &str,
    id: Option<&str>,
    lang: Option<&str>,
    children: &[El],
) -> RoutedStanza<G> {
    let arena: Arena<G> = Arena::try_new(ArenaConfig {
        max_reserved_bytes: (64 << 20).try_into().unwrap(),
        ..ArenaConfig::default()
    })
    .unwrap();
    stanza_built_in(arena, stanza_type, namespace, from, to, id, lang, children)
}

#[expect(
    clippy::too_many_arguments,
    reason = "A test stanza takes every part of a stanza and the arena to build it in."
)]
pub(crate) fn stanza_built_in<A: ChunkAllocator>(
    mut arena: Arena<A>,
    stanza_type: StanzaType,
    namespace: StanzaNamespace,
    from: &str,
    to: &str,
    id: Option<&str>,
    lang: Option<&str>,
    children: &[El],
) -> RoutedStanza<A> {
    let from = Jid::parse_in(from, &mut arena).unwrap();
    let to = Jid::parse_in(to, &mut arena).unwrap();
    let children = children
        .iter()
        .map(|child| child.build(&mut arena))
        .collect::<Vec<_>>();
    let mut builder = Stanza::builder_in(stanza_type, namespace, &mut arena)
        .id(id)
        .unwrap()
        .lang(lang)
        .unwrap()
        .from(Some(from))
        .unwrap()
        .to(Some(to))
        .unwrap();
    for child in children {
        builder = builder.child(child).unwrap();
    }
    let stanza = builder.build().unwrap();
    RoutedStanza::from_parts(stanza, arena)
}

/// The stanza `xml` as it arrives on a stream whose default namespace is `namespace`.
pub(crate) fn from_stream(namespace: &str, xml: &str) -> RoutedStanza<G> {
    block_on(async {
        let input = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='{namespace}'>{xml}"
        );
        let config = ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4_096).unwrap(),
            arena: ArenaConfig::default(),
        };
        let mut parser = XmppParser::new(input.as_bytes(), config, GlobalChunkAllocator);
        assert!(matches!(
            parser.next_event().await.unwrap(),
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await.unwrap() else {
            panic!("expected a stanza");
        };
        RoutedStanza::from_parsed(parsed)
    })
}

pub(crate) struct TestOutbound {
    pub(crate) sender: Arc<RecordingSender>,
    tasks: RefCell<Vec<Task>>,
    pub(crate) routed: RefCell<Vec<RoutedStanza<G>>>,
    pub(crate) detaching: RefCell<bool>,
}

impl HostLookup for TestOutbound {
    fn is_local_host(&self, domain: &str) -> bool {
        matches!(domain, "localhost" | "other.localhost")
    }

    fn is_component_domain(&self, domain: &str) -> bool {
        domain == "component.localhost"
    }
}

impl ServiceOutbound<G> for TestOutbound {
    fn arena(&self) -> Result<Arena<G>, DeliveryError> {
        Ok(Arena::try_new(ArenaConfig::default())?)
    }

    fn route<'a>(&'a self, stanza: RoutedStanza<G>) -> DeliveryFuture<'a> {
        self.routed.borrow_mut().push(stanza);
        Box::pin(async { Ok(()) })
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<G>>> {
        Some(Arc::clone(&self.sender) as Arc<dyn ServiceSender<G>>)
    }

    fn detach(&self, task: Task) -> Result<(), Task> {
        if !*self.detaching.borrow() {
            return Err(task);
        }
        self.tasks.borrow_mut().push(task);
        Ok(())
    }
}

pub(crate) struct Harness {
    pub(crate) muc: Muc<G>,
    pub(crate) outbound: TestOutbound,
    pub(crate) storage: RedbStorage,
    _directory: TempDir,
}

fn muc(options: Option<&str>, budgets: QueueBudgets) -> Muc<G> {
    let table = options.map(|options| toml::from_str::<toml::Table>(options).unwrap());
    muc_for(
        &[HostOptions {
            domain: "localhost",
            options: table.as_ref(),
        }],
        budgets,
    )
}

fn muc_for(hosts: &[HostOptions<'_>], budgets: QueueBudgets) -> Muc<G> {
    Muc::<G>::from_hosts_with_budgets(hosts, budgets)
        .map_err(|error: OptionsError| error.reason)
        .unwrap()
}

/// A delivery handle that the conference service must never use.
struct NoDelivery;

impl HostLookup for NoDelivery {
    fn is_local_host(&self, domain: &str) -> bool {
        matches!(domain, "localhost" | "other.localhost")
    }
}

impl DeliveryHandle<G> for NoDelivery {
    fn arena(&self) -> Result<Arena<G>, DeliveryError> {
        panic!("the conference service built a stanza through core")
    }

    fn tag_session<'a>(&'a self, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("the conference service tagged a session")
    }

    fn to_available<'a>(&'a self, _: RoutedStanza<G>) -> DeliveryFuture<'a> {
        panic!("the conference service delivered through core")
    }

    fn to_tagged<'a>(&'a self, _: SessionTag, _: RoutedStanza<G>) -> DeliveryFuture<'a> {
        panic!("the conference service delivered through core")
    }

    fn push_to_tagged<'a>(
        &'a self,
        _: &'a AccountKey,
        _: SessionTag,
        _: StanzaFactory<G>,
    ) -> DeliveryFuture<'a> {
        panic!("the conference service delivered through core")
    }

    fn retire_tagged<'a>(&'a self, _: &'a AccountKey, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("the conference service retired a session")
    }

    fn current_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("the conference service sent presence through core")
    }

    fn unavailable_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("the conference service sent presence through core")
    }
}

/// The destroy notice an occupant gets from its own occupant JID, with `reason` if any and no alternate venue.
pub(crate) fn assert_destroy_notice(out: &Out, to: &str, from: &str, reason: Option<&str>) {
    assert_eq!((out.to.as_str(), out.from.as_str()), (to, from), "{out:?}");
    let destroy = reason.map_or_else(
        || "<destroy/>".to_owned(),
        |reason| format!("<destroy><reason>{reason}</reason></destroy>"),
    );
    for part in [
        "type=\"unavailable\"",
        "affiliation=\"none\"",
        "role=\"none\"",
        &destroy,
        "<status code=\"110\"/>",
    ] {
        assert!(out.xml.contains(part), "{part} missing: {}", out.xml);
    }
    assert_eq!(
        out.xml.matches("<reason").count(),
        usize::from(reason.is_some()),
        "{}",
        out.xml
    );
}

pub(crate) fn record_owner(jid: &str, nick: Option<&str>) -> RecordOwner {
    RecordOwner {
        jid: jid.into(),
        nick: nick.map(Into::into),
    }
}

/// A record that names `owner` and keeps every setting at its default.
pub(crate) fn record(owner: &str) -> Vec<u8> {
    let mut record = vec![1];
    record.extend_from_slice(&u16::try_from(owner.len()).unwrap().to_be_bytes());
    record.extend_from_slice(owner.as_bytes());
    record
}

fn account(bare: &str) -> AccountKey {
    let mut arena = Arena::<G>::try_new(ArenaConfig::default()).unwrap();
    let jid = Jid::parse_in(bare, &mut arena).unwrap();
    AccountKey::try_from(jid.resolve(&arena).unwrap()).unwrap()
}

fn test_outbound() -> TestOutbound {
    TestOutbound {
        sender: Arc::default(),
        tasks: RefCell::new(Vec::new()),
        routed: RefCell::new(Vec::new()),
        detaching: RefCell::new(true),
    }
}

impl Harness {
    pub(crate) fn new(options: Option<&str>) -> Self {
        Self::with_budgets(options, QueueBudgets::PRODUCTION)
    }

    pub(crate) fn with_budgets(options: Option<&str>, budgets: QueueBudgets) -> Self {
        Self::with_muc(muc(options, budgets))
    }

    /// A service for each of `hosts`, with default options.
    pub(crate) fn with_hosts(hosts: &[&str]) -> Self {
        let hosts: Vec<HostOptions<'_>> = hosts
            .iter()
            .map(|domain| HostOptions {
                domain,
                options: None,
            })
            .collect();
        Self::with_muc(muc_for(&hosts, QueueBudgets::PRODUCTION))
    }

    fn with_muc(muc: Muc<G>) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let storage = RedbStorage::open(directory.path().join("lonewolf.dat")).unwrap();
        Self {
            muc,
            outbound: test_outbound(),
            storage,
            _directory: directory,
        }
    }

    /// Opens the write transaction that an account deletion holds.
    pub(crate) fn begin_write(&self) -> <RedbStorage as Storage>::Write {
        block_on(self.storage.begin_write()).unwrap()
    }

    /// Runs the service's part of deleting `bare` inside `write`, with the snapshot that the writer started from.
    pub(crate) fn forget(
        &self,
        write: &mut <RedbStorage as Storage>::Write,
        bare: &str,
    ) -> Result<Deliver<G>, HandlerError> {
        let account = account(bare);
        block_on(async {
            let before = Arc::new(self.storage.begin_read().await.unwrap());
            <Muc<G> as AccountHandler<G, RedbStorage>>::forget_account(
                &self.muc,
                write,
                &account,
                before,
                &NoDelivery,
            )
            .await
        })
    }

    /// Runs what an account deletion delivers after its commit.
    pub(crate) fn deliver(&self, deliver: Deliver<G>) {
        block_on(deliver(&NoDelivery)).unwrap();
    }

    /// Deletes `bare` as core does: forgets it in one write transaction, commits, then delivers.
    pub(crate) fn delete_account(&self, bare: &str) {
        let mut write = self.begin_write();
        let deliver = self.forget(&mut write, bare).unwrap();
        block_on(write.commit()).unwrap();
        self.deliver(deliver);
    }

    /// A new service with `options` on the same storage, which runs the startup hook as a restarted server does.
    pub(crate) fn restarted(self, options: Option<&str>) -> Result<Self, StorageError> {
        let restarted = Self {
            muc: muc(options, QueueBudgets::PRODUCTION),
            outbound: test_outbound(),
            ..self
        };
        restarted.start()?;
        Ok(restarted)
    }

    pub(crate) fn start(&self) -> Result<(), StorageError> {
        self.start_domain(SERVICE)
    }

    pub(crate) fn start_domain(&self, domain: &str) -> Result<(), StorageError> {
        block_on(<Muc<G> as ServiceHandler<G, RedbStorage>>::start(
            &self.muc,
            domain,
            &self.storage,
        ))
    }

    pub(crate) fn store_record(&self, service: &str, room: &str, record: &[u8]) {
        block_on(async {
            let mut write = self.storage.begin_write().await.unwrap();
            write.put_muc_room(service, room, record).await.unwrap();
            write.commit().await.unwrap();
        });
    }

    /// Stores `rows`, each an address and a value, under `room` of `service` in one write transaction.
    pub(crate) fn store_rows(&self, service: &str, room: &str, rows: &[(&str, &[u8])]) {
        block_on(async {
            let mut write = self.storage.begin_write().await.unwrap();
            for (jid, value) in rows {
                write
                    .put_muc_affiliation(service, room, jid, value)
                    .await
                    .unwrap();
            }
            write.commit().await.unwrap();
        });
    }

    /// Every stored entry of `room` of `service` with its value.
    pub(crate) fn stored_rows(&self, service: &str, room: &str) -> Vec<(String, Vec<u8>)> {
        block_on(async {
            let read = self.storage.begin_read().await.unwrap();
            read.muc_affiliations_after(service, room, None, NonZeroUsize::MAX)
                .await
                .unwrap()
                .into_iter()
                .map(|stored| (stored.jid.into(), stored.value.into()))
                .collect()
        })
    }

    /// Every stored room of `service` with its record.
    pub(crate) fn stored(&self, service: &str) -> Vec<(String, Vec<u8>)> {
        block_on(async {
            let read = self.storage.begin_read().await.unwrap();
            read.muc_rooms_after(service, None, 1_000.try_into().unwrap())
                .await
                .unwrap()
                .into_iter()
                .map(|stored| (stored.room.into(), stored.record.into()))
                .collect()
        })
    }

    fn context<'a>(&'a self, domain: &'a str) -> ServiceContext<'a, G, RedbStorage> {
        ServiceContext {
            domain,
            storage: &self.storage,
            outbound: &self.outbound,
        }
    }

    pub(crate) fn send(&self, stanza: RoutedStanza<G>) -> Result<(), HandlerError> {
        self.send_in(SERVICE, stanza)
    }

    pub(crate) fn send_in(
        &self,
        domain: &str,
        stanza: RoutedStanza<G>,
    ) -> Result<(), HandlerError> {
        block_on(<Muc<G> as ServiceHandler<G, RedbStorage>>::route(
            &self.muc,
            stanza,
            self.context(domain),
        ))
    }

    /// Lets every room actor handle the commands queued so far.
    pub(crate) fn poll(&self) {
        run_until_stalled(&self.outbound.tasks);
    }

    /// Polls the actors, waiting for storage writes, until one sent a stanza to `to`; then returns every stanza they
    /// sent, in send order, whatever its outcome.
    pub(crate) fn sends_until_one_to(&self, to: &str) -> Vec<Out> {
        let sender = &self.outbound.sender;
        run_until(&self.outbound.tasks, |_| sender.has_sent_to(to));
        self.sends()
    }

    /// Polls the actors, waiting for storage writes, until they sent `count` stanzas; then returns every stanza they
    /// sent, in send order.
    pub(crate) fn sends_until(&self, count: usize) -> Vec<Out> {
        let sender = &self.outbound.sender;
        run_until(&self.outbound.tasks, |_| sender.sent() >= count);
        self.sends()
    }

    /// Polls `future` with the actors, waiting for storage writes, until it completes.
    pub(crate) fn alongside<F: Future + Unpin>(&self, mut future: F) -> F::Output {
        let mut output = None;
        run_until(&self.outbound.tasks, |context| {
            if let Poll::Ready(ready) = Pin::new(&mut future).poll(context) {
                output = Some(ready);
            }
            output.is_some()
        });
        output.unwrap()
    }

    pub(crate) fn queued_bytes(&self, room: &str) -> Option<usize> {
        self.registry().queued_bytes(room)
    }

    pub(crate) fn service_queued_bytes(&self) -> usize {
        self.registry().service_queued_bytes()
    }

    pub(crate) fn visits_held(&self, account: &str, domain: &str) -> (usize, usize) {
        self.registry().visits_held(account, domain)
    }

    pub(crate) fn visits_issued(&self) -> u64 {
        self.registry().visits_issued()
    }

    pub(crate) fn registry(&self) -> &Registry<G> {
        self.registry_of(SERVICE)
    }

    pub(crate) fn registry_of(&self, domain: &str) -> &Registry<G> {
        self.muc.service(domain).unwrap().1
    }

    pub(crate) fn live_rooms(&self) -> usize {
        self.outbound.tasks.borrow().len()
    }

    /// Polls the actors, then returns every stanza they sent, in send order, whatever its outcome.
    pub(crate) fn sends(&self) -> Vec<Out> {
        self.poll();
        self.outbound.sender.take()
    }

    /// Polls the actors, then returns the stanzas they sent that were delivered, in send order.
    pub(crate) fn delivered(&self) -> Vec<Out> {
        let mut sent = self.sends();
        sent.retain(|out| out.sent == Sent::Delivered);
        sent
    }

    pub(crate) fn routed(&self) -> Vec<String> {
        self.outbound
            .routed
            .borrow_mut()
            .drain(..)
            .map(|stanza| describe(&stanza).2)
            .collect()
    }
}
