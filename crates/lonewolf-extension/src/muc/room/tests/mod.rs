// SPDX-License-Identifier: Apache-2.0

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::task::{Context, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use async_channel::{Receiver, TryRecvError};
use futures_executor::block_on;
use lonewolf_storage::muc::MucRoomError;
use lonewolf_storage::{StorageError, StorageErrorKind};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{
    Element, IqType, MessageType, RoutedStanza, Stanza, StanzaNamespace, StanzaType,
};
use parking_lot::Mutex as PlMutex;

use super::RoomRecord;
use super::actor::YIELD_EVERY;
use affiliations::affiliate;

use super::budget::{COMMAND_BYTES, Charge, QueueBytes};
use super::config::{AllowPm, Invalid, MAX_ROOM_SECRET_BYTES};
use super::forgotten::Forgotten;
use super::history::MAX_HISTORY_BYTES;
use super::operator;
use super::registry::{Ended, Entry, Refusal, Refused, Registry};
use super::remembered::RememberedRoles;
use super::senders::InvitationSenders;
use super::store::StoreError;
use super::visitors::Visitors;
use super::{
    Affiliation, Change, Changes, Command, CommandKind, Event, Forward, ForwardId, HistoryCopy,
    HistoryRequest, InfoTarget, Lapse, Listing, MaxUsers, NO_VISIT, OWNER_HEADROOM, Occupant,
    Outcome, Outgoing, Output, OwnerRequest, PagePosition, PageRequest, PendingIqs, Phase,
    Publicised, QueueBudgets, RELIABLE_HEADROOM, ROOM_MAILBOX, RefusedItem, Render, Reply, Request,
    RequestKind, Role, RoleItem, Room, RoomConfig, RoomSecret, RoomStore, RoomWrite, Source,
    StoredAffiliation, StoredLists, Subject, Submission, Target, VisitNumbers, VoiceRequest, Whois,
    bare_jid,
};
use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, DeliveryFuture, HostLookup};
use crate::muc::Limits;
use crate::muc::metrics::MucMetrics;
use crate::muc::nick::prepare;
use crate::muc::tests::support::{RecordingSender, record_owner};
use crate::service::{RoomDestruction, ServiceOutbound, ServiceSender};

type A = GlobalChunkAllocator;
type Task = Pin<Box<dyn Future<Output = ()>>>;

const ALICE: &str = "alice@localhost/desk";
const ALICE_PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/desk";
const CAROL: &str = "carol@localhost/desk";
const ROOM: &str = "room";
const DOMAIN: &str = "conference.localhost";

fn limits(max_rooms: usize, max_occupants: usize) -> Limits {
    Limits {
        max_history_messages: 20,
        max_rooms: NonZeroUsize::new(max_rooms).unwrap(),
        max_occupants_per_room: NonZeroUsize::new(max_occupants).unwrap(),
        max_message_bytes: NonZeroUsize::new(8_192).unwrap(),
        max_affiliations_per_room: NonZeroUsize::new(1_024).unwrap(),
    }
}

const KEPT: &str = "<presence/>";
const AWAY: &str = "<away/>";

fn command(real: &str, kind: CommandKind<A>) -> Command<A> {
    Command {
        request: None,
        real: real.into(),
        kind,
        charge: None,
    }
}

fn join(real: &str, nick: &str) -> Command<A> {
    join_with(real, nick, KEPT)
}

fn join_with(real: &str, nick: &str, presence: &str) -> Command<A> {
    join_ranked(real, nick, presence, 0)
}

fn join_ranked(real: &str, nick: &str, presence: &str, priority: i8) -> Command<A> {
    let kind = CommandKind::Join {
        history: HistoryRequest::default(),
        nick: nick.into(),
        presence: presence.into(),
        priority,
        remote: is_remote(real),
        password: None,
    };
    command(real, kind)
}

fn join_giving(real: &str, nick: &str, password: &str) -> Command<A> {
    let kind = CommandKind::Join {
        history: HistoryRequest::default(),
        nick: nick.into(),
        presence: KEPT.into(),
        priority: 0,
        remote: is_remote(real),
        password: RoomSecret::new(password),
    };
    command(real, kind)
}

/// As the service decides it for a sender, with `localhost` as the only host.
fn is_remote(real: &str) -> bool {
    domain_of(real) != "localhost"
}

fn presence(real: &str, nick: &str) -> Command<A> {
    update(real, nick, KEPT)
}

fn update(real: &str, nick: &str, presence: &str) -> Command<A> {
    update_ranked(real, nick, presence, 0)
}

fn update_ranked(real: &str, nick: &str, presence: &str, priority: i8) -> Command<A> {
    let kind = CommandKind::Presence {
        nick: nick.into(),
        presence: presence.into(),
        priority,
        usable: prepare(nick).is_some(),
    };
    command(real, kind)
}

fn leave(real: &str) -> Command<A> {
    command(real, CommandKind::Leave { status: None })
}

fn owner(real: &str, request: OwnerRequest) -> Command<A> {
    command(real, CommandKind::Owner(request))
}

fn submit(real: &str, submission: Submission) -> Command<A> {
    owner(real, OwnerRequest::Submit(Some(submission)))
}

fn unlock(real: &str) -> Command<A> {
    submit(real, Submission::default())
}

fn capacity(size: usize) -> Submission {
    Submission {
        maxusers: Some(MaxUsers::Size(size)),
        ..Submission::default()
    }
}

fn protect(secret: &str) -> Submission {
    Submission {
        password_protected: Some(true),
        secret: RoomSecret::new(secret),
        ..Submission::default()
    }
}

fn whois(whois: Whois) -> Submission {
    Submission {
        whois: Some(whois),
        ..Submission::default()
    }
}

fn subject_changes() -> Submission {
    Submission {
        changesubject: Some(true),
        ..Submission::default()
    }
}

fn moderation(moderated: bool) -> Submission {
    Submission {
        moderated: Some(moderated),
        ..Submission::default()
    }
}

fn info(real: &str, target: InfoTarget) -> Command<A> {
    command(real, CommandKind::Info(target))
}

fn undeliverable(real: &str, visit: u64) -> Command<A> {
    command(real, CommandKind::Undeliverable { visit })
}

fn bounced(real: &str) -> Command<A> {
    command(real, CommandKind::Bounced)
}

fn groupchat() -> RoutedStanza<A> {
    let mut arena: Arena<A> = Arena::try_new(ArenaConfig::default()).unwrap();
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .build()
    .unwrap();
    RoutedStanza::from_parts(stanza, arena)
}

fn chat(real: &str) -> Command<A> {
    let kind = CommandKind::Groupchat {
        history: None,
        message: groupchat(),
    };
    command(real, kind)
}

fn forward(real: &str, nick: &str) -> Command<A> {
    forward_as(real, nick, 0)
}

fn forward_as(real: &str, nick: &str, id: u128) -> Command<A> {
    ping_as(real, nick, id, false)
}

fn self_ping(real: &str, nick: &str) -> Command<A> {
    ping_as(real, nick, 0, true)
}

fn ping_as(real: &str, nick: &str, id: u128, answerable: bool) -> Command<A> {
    let mut arena: Arena<A> = Arena::try_new(ArenaConfig::default()).unwrap();
    let ping = Element::builder_in("ping", "urn:xmpp:ping", &mut arena)
        .unwrap()
        .build()
        .unwrap();
    let stanza = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("ping1"))
    .unwrap()
    .child(ping)
    .unwrap()
    .build()
    .unwrap();
    let forward = Forward {
        nick: nick.into(),
        id: ForwardId::new(id),
        bare: false,
        ping: answerable,
        request: RoutedStanza::from_parts(stanza, arena),
    };
    command(real, CommandKind::Forward(forward))
}

fn role_item(nick: &str, role: Option<Role>) -> RoleItem {
    RoleItem {
        nick: nick.into(),
        role,
        reason: None,
    }
}

fn roles(real: &str, items: &[(&str, Option<Role>)]) -> Command<A> {
    let items = items
        .iter()
        .map(|(nick, role)| role_item(nick, *role))
        .collect();
    command(real, CommandKind::Roles(items))
}

fn private(real: &str, nick: &str) -> Command<A> {
    let kind = CommandKind::Private {
        nick: nick.into(),
        message: groupchat(),
    };
    command(real, kind)
}

fn change_subject(real: &str, subject: &str) -> Command<A> {
    let kind = CommandKind::Subject {
        remote: is_remote(real),
        subject: subject.into(),
        message: groupchat(),
    };
    command(real, kind)
}

struct Held {
    #[expect(
        dead_code,
        reason = "A source keeps its output alive while the actor sends it."
    )]
    output: Arc<Output<A>>,
    stanzas: usize,
}

impl Source<A> for Held {
    fn next(&mut self, _gone: &HashSet<u64>) -> Option<Result<Outgoing<A>, DeliveryError>> {
        self.stanzas = self.stanzas.checked_sub(1)?;
        Some(Ok(Outgoing {
            stanza: groupchat(),
            recipient: ALICE.into(),
            visit: NO_VISIT,
        }))
    }
}

#[derive(Default)]
struct RecordingRender {
    captured: PlMutex<Vec<Arc<Output<A>>>>,
    hook: PlMutex<Option<Box<dyn FnOnce() + Send>>>,
    stanzas: AtomicUsize,
}

impl RecordingRender {
    fn take(&self) -> Vec<Arc<Output<A>>> {
        std::mem::take(&mut *self.captured.lock())
    }
}

impl Render<A> for RecordingRender {
    fn sources(
        &self,
        _room: &Arc<str>,
        _sender: &Arc<dyn ServiceSender<A>>,
        output: Output<A>,
        into: &mut Vec<Box<dyn Source<A>>>,
    ) {
        let output = Arc::new(output);
        self.captured.lock().push(Arc::clone(&output));
        into.push(Box::new(Held {
            output,
            stanzas: self.stanzas.load(Ordering::Relaxed),
        }));
        let hook = self.hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

struct TestOutbound {
    sender: Option<Arc<RecordingSender>>,
    tasks: RefCell<Vec<Task>>,
    detached: Cell<usize>,
    accepting: Cell<bool>,
}

impl TestOutbound {
    fn new(sender: Option<Arc<RecordingSender>>) -> Self {
        Self {
            sender,
            tasks: RefCell::new(Vec::new()),
            detached: Cell::new(0),
            accepting: Cell::new(true),
        }
    }

    fn poll(&self) {
        let mut context = Context::from_waker(Waker::noop());
        self.tasks
            .borrow_mut()
            .retain_mut(|task| task.as_mut().poll(&mut context).is_pending());
    }

    fn live(&self) -> usize {
        self.tasks.borrow().len()
    }

    fn kill(&self) {
        self.tasks.borrow_mut().clear();
    }
}

impl HostLookup for TestOutbound {
    fn is_local_host(&self, domain: &str) -> bool {
        domain == "localhost"
    }
}

impl ServiceOutbound<A> for TestOutbound {
    fn arena(&self) -> Result<Arena<A>, DeliveryError> {
        Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    }

    fn route<'a>(&'a self, _stanza: RoutedStanza<A>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<A>>> {
        self.sender
            .clone()
            .map(|sender| sender as Arc<dyn ServiceSender<A>>)
    }

    fn detach(&self, task: Task) -> Result<(), Task> {
        if !self.accepting.get() {
            return Err(task);
        }
        self.detached.set(self.detached.get() + 1);
        self.tasks.borrow_mut().push(task);
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Stored {
    /// A record, with the entries the same write changes.
    Put(Box<str>, RoomRecord, Option<StoredLists>),
    Affiliations(Box<str>, Vec<StoredAffiliation>, Vec<Arc<str>>),
    DeleteAffiliation(Box<str>, Box<str>),
    Delete(Box<str>),
}

/// Keeps every write in order and fails each one while `failing` is set. `observe` runs on every write. A write of list
/// entries waits until the sender of `gate` is dropped.
#[derive(Default)]
struct FakeStore {
    writes: PlMutex<Vec<Stored>>,
    failing: AtomicBool,
    observe: PlMutex<Option<Box<dyn Fn() + Send>>>,
    gate: PlMutex<Option<Receiver<()>>>,
}

impl FakeStore {
    fn record(&self, write: Stored) -> Result<(), MucRoomError> {
        if let Some(observe) = &*self.observe.lock() {
            observe();
        }
        if self.failing.load(Ordering::Relaxed) {
            return Err(MucRoomError::Storage(StorageError::new(
                StorageErrorKind::Unavailable,
            )));
        }
        self.writes.lock().push(write);
        Ok(())
    }

    fn take(&self) -> Vec<Stored> {
        std::mem::take(&mut *self.writes.lock())
    }
}

impl RoomStore for FakeStore {
    fn write<'a>(
        &'a self,
        room: &'a str,
        change: RoomWrite,
    ) -> ExtensionFuture<'a, Result<(), StoreError>> {
        let (write, gate) = match change {
            RoomWrite::Put { record, lists } => {
                let record = RoomRecord::decode(&record).unwrap();
                (Stored::Put(room.into(), record, lists), None)
            }
            RoomWrite::Affiliations { put, delete } => (
                Stored::Affiliations(room.into(), put, delete),
                self.gate.lock().clone(),
            ),
            RoomWrite::Delete => (Stored::Delete(room.into()), None),
        };
        Box::pin(async move {
            if let Some(gate) = gate {
                gate.recv().await.ok();
            }
            Ok(self.record(write)?)
        })
    }

    fn delete_affiliation<'a>(
        &'a self,
        room: &'a str,
        jid: &'a str,
    ) -> ExtensionFuture<'a, Result<bool, MucRoomError>> {
        let write = Stored::DeleteAffiliation(room.into(), jid.into());
        Box::pin(async move { self.record(write).map(|()| true) })
    }

    fn delete<'a>(&'a self, room: &'a str) -> ExtensionFuture<'a, Result<bool, MucRoomError>> {
        Box::pin(async move { self.record(Stored::Delete(room.into())).map(|()| true) })
    }
}

fn unused_store(_: &Arc<str>) -> Arc<dyn RoomStore> {
    Arc::new(FakeStore::default())
}

struct World {
    sender: Arc<RecordingSender>,
    render: Arc<RecordingRender>,
    outbound: TestOutbound,
    registry: Arc<Registry<A>>,
    store: Arc<FakeStore>,
    metrics: Arc<MucMetrics>,
}

impl World {
    fn new(max_rooms: usize, max_occupants: usize) -> Self {
        Self::with_budgets(max_rooms, max_occupants, QueueBudgets::PRODUCTION)
    }

    fn with_budgets(max_rooms: usize, max_occupants: usize, budgets: QueueBudgets) -> Self {
        let sender = Arc::new(RecordingSender::default());
        let render = Arc::new(RecordingRender::default());
        let metrics = Arc::<MucMetrics>::default();
        let registry = Arc::new(Registry::new(
            "conference.localhost".into(),
            limits(max_rooms, max_occupants),
            Arc::clone(&render) as Arc<dyn Render<A>>,
            budgets,
            Arc::clone(&metrics),
        ));
        Self {
            outbound: TestOutbound::new(Some(Arc::clone(&sender))),
            sender,
            render,
            registry,
            store: Arc::default(),
            metrics,
        }
    }

    fn send_to(&self, room: &str, command: Command<A>) -> Result<(), Refused<A>> {
        let store = |_: &Arc<str>| Arc::clone(&self.store) as Arc<dyn RoomStore>;
        self.registry.enqueue(room, command, &self.outbound, &store)
    }

    fn send(&self, command: Command<A>) -> Result<(), Refused<A>> {
        self.send_to(ROOM, command)
    }

    fn step(&self) {
        for _ in 0..16 {
            self.outbound.poll();
        }
    }

    fn outputs(&self) -> Vec<Arc<Output<A>>> {
        self.render.take()
    }
}

struct Rig {
    room: Room,
    limits: Limits,
    wall: SystemTime,
    now: Instant,
    numbers: Arc<VisitNumbers>,
    visitors: Arc<Visitors>,
    senders: InvitationSenders,
    pending: Arc<PlMutex<PendingIqs>>,
    listing: Arc<Listing>,
    metrics: Arc<MucMetrics>,
}

impl Rig {
    fn new() -> Self {
        Self::with(256)
    }

    fn with(max_occupants: usize) -> Self {
        Self::with_visitors(max_occupants, usize::MAX, usize::MAX)
    }

    fn with_visitors(max_occupants: usize, per_account: usize, per_domain: usize) -> Self {
        let metrics = Arc::<MucMetrics>::default();
        let numbers = Arc::new(VisitNumbers::default());
        let visitors = Arc::new(Visitors::new(per_account, per_domain, Arc::clone(&metrics)));
        let pending = Arc::<PlMutex<PendingIqs>>::default();
        let listing = Arc::<Listing>::default();
        Self {
            room: Room::new(
                ROOM,
                Arc::clone(&numbers),
                Arc::clone(&visitors),
                Arc::clone(&pending),
                Arc::clone(&listing),
                Arc::clone(&metrics),
            ),
            limits: limits(16, max_occupants),
            wall: UNIX_EPOCH,
            now: Instant::now(),
            numbers,
            visitors,
            senders: InvitationSenders::default(),
            pending,
            listing,
            metrics,
        }
    }

    fn apply(&mut self, command: Command<A>) -> Outcome<A> {
        let granted = self
            .room
            .take_invitations(&command, &self.limits, &self.senders, self.now);
        self.room
            .apply(command, &self.limits, granted, self.wall, self.now)
    }

    /// Does what the actor and the registry do to a persistent room without visits: moves its state out, then starts
    /// a room from it. Returns whether the room slept.
    fn sleep_and_wake(&mut self) -> bool {
        let Some(dormant) = self.room.take_dormant(self.now) else {
            return false;
        };
        assert_eq!(self.room.phase, Phase::Absent);
        self.room = Room::new(
            ROOM,
            Arc::clone(&self.numbers),
            Arc::clone(&self.visitors),
            Arc::clone(&self.pending),
            Arc::clone(&self.listing),
            Arc::clone(&self.metrics),
        );
        self.room.wake(dormant);
        true
    }

    fn reply(&mut self, command: Command<A>) -> Option<Reply> {
        self.apply(command).output.reply
    }

    fn open_room(&mut self) {
        self.apply(join(ALICE, "alice"));
        self.apply(unlock(ALICE));
    }

    fn snapshot(&self) -> Snapshot {
        let mut visits: Vec<_> = self
            .room
            .visits
            .iter()
            .map(|(real, visit)| (real.clone(), VisitRow::of(visit)))
            .collect();
        visits.sort_by_key(|(real, _)| real.clone());
        Snapshot {
            phase: self.room.phase,
            affiliations: self.room.kept.affiliations.entries(),
            visits,
            members: self.room.members.to_vec(),
            targets: self.room.targets.to_vec(),
            issued: self.numbers.issued(),
        }
    }
}

#[derive(Debug, PartialEq)]
struct VisitRow {
    number: u64,
    nick: Arc<str>,
}

impl VisitRow {
    fn of(visit: &super::Visit) -> Self {
        Self {
            number: visit.number,
            nick: Arc::clone(&visit.nick),
        }
    }
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    phase: Phase,
    affiliations: Vec<(Box<str>, Affiliation)>,
    visits: Vec<(Box<str>, VisitRow)>,
    members: Vec<super::Member>,
    targets: Vec<Target>,
    issued: u64,
}

fn assert_invariants(room: &Room) {
    assert_eq!(
        room.phase != Phase::Absent,
        !room.visits.is_empty() || room.kept.config.persistent,
        "I2: phase, visits and persistence disagree"
    );
    assert_eq!(
        room.kept.affiliations.is_empty(),
        room.phase == Phase::Absent,
        "affiliations outlive the room"
    );
    room.kept.affiliations.assert_consistent();
    for (real, visit) in &room.visits {
        let holder = room.kept.affiliations.reserved_by(&visit.nick);
        assert!(
            holder.is_none_or(|holder| holder == bare_jid(real)),
            "{real} visits under a nickname that {holder:?} reserved"
        );
    }
    if room.phase == Phase::Locked {
        for real in room.visits.keys() {
            assert!(
                room.kept.affiliations.own(bare_jid(real)).is_some(),
                "I4: {real} visits a locked room without owning it"
            );
        }
    }
    let held: HashSet<&str> = room.visits.values().map(|visit| &*visit.nick).collect();
    assert_eq!(room.nicks.len(), held.len(), "I5: nick count");
    for (real, visit) in &room.visits {
        let shown = room
            .nicks
            .get(&visit.nick)
            .and_then(|shown| room.members.iter().find(|member| *member.real == **shown));
        let Some(shown) = shown else {
            panic!("I5: the nick of {real} names no session");
        };
        assert!(shown.shown, "I5: the nick of {real} names a hidden session");
        assert_eq!(
            shown.nick, visit.nick,
            "I5: the nick of {real} names another"
        );
        let member = room.members.iter().find(|member| *member.real == **real);
        let Some(member) = member else {
            panic!("visit {real} has no member");
        };
        assert_eq!(member.nick, visit.nick, "member {real} names another nick");
        assert_eq!(
            (bare_jid(&member.real), member.affiliation, member.role),
            (bare_jid(&shown.real), shown.affiliation, shown.role),
            "the sessions of {} share the user, the affiliation and the role",
            visit.nick
        );
        assert_eq!(
            member.shown,
            member.real == shown.real,
            "one session shows {}",
            visit.nick
        );
        assert!(
            room.visits[&*shown.real].priority >= visit.priority,
            "the shown session of {} has the highest priority",
            visit.nick
        );
        let listed = room
            .targets
            .iter()
            .filter(|target| target.visit == visit.number)
            .count();
        assert_eq!(listed, 1, "visit {real} must be one target");
    }
    assert_eq!(room.members.len(), room.visits.len());
    assert_eq!(room.targets.len(), room.visits.len());
    for (member, target) in room.members.iter().zip(room.targets.iter()) {
        assert_eq!(
            member.real, target.real,
            "members and targets are in join order"
        );
        assert_eq!(
            target.sees_jids,
            room.kept.config.whois.reveals_to(member.role),
            "{} sees real JIDs by its role",
            member.real
        );
    }
    let listed = room.listing.read(|rooms| {
        rooms
            .after(None)
            .find(|(id, _)| *id == &*room.id)
            .map(|(_, name)| name.map(str::to_owned))
    });
    let expected = room
        .is_listed()
        .then(|| Some(room.kept.config.name.to_string()).filter(|name| !name.is_empty()));
    assert_eq!(listed, expected, "listed exactly while open and public");
}

fn joined(output: &Output<A>) -> (&Occupant, bool, &Arc<Vec<super::Member>>, &super::Targets) {
    let Some(Event::Joined {
        joiner,
        created,
        view,
        targets,
    }) = &output.event
    else {
        panic!("expected a join event");
    };
    (joiner, *created, &view.members, targets)
}

fn nicks(members: &[super::Member]) -> Vec<&str> {
    members.iter().map(|member| &*member.nick).collect()
}

fn reals(targets: &[Target]) -> Vec<&str> {
    targets.iter().map(|target| &*target.real).collect()
}

#[test]
fn racing_creates_yield_one_owner() {
    for order in [
        [(ALICE, "alice"), (BOB, "bob")],
        [(BOB, "bob"), (ALICE, "alice")],
    ] {
        let mut rig = Rig::new();
        let first = rig.apply(join(order[0].0, order[0].1));
        let second = rig.apply(join(order[1].0, order[1].1));

        let (joiner, created, _, _) = joined(&first.output);
        assert!(created, "the first join creates the room");
        assert_eq!(joiner.member.affiliation, Some(Affiliation::Owner));
        assert_eq!(second.output.reply, Some(Reply::ItemNotFound));
        assert!(second.output.event.is_none());
        assert_eq!(
            rig.room.kept.affiliations.entries(),
            [(bare_jid(order[0].0).into(), Affiliation::Owner)]
        );
        assert_eq!(rig.room.visits.len(), 1);
    }

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let second = rig.apply(join(ALICE_PHONE, "phone"));
    let (joiner, created, _, _) = joined(&second.output);
    assert!(!created, "the owner's second resource does not create");
    assert_eq!(joiner.member.role, Role::Moderator);
    assert_eq!(rig.room.kept.affiliations.entries().len(), 1);
}

thread_local! {
    static THREAD_TASKS: RefCell<Vec<Task>> = const { RefCell::new(Vec::new()) };
}

struct ThreadedOutbound {
    sender: Arc<RecordingSender>,
    detached: AtomicUsize,
}

impl HostLookup for ThreadedOutbound {
    fn is_local_host(&self, _domain: &str) -> bool {
        true
    }
}

impl ServiceOutbound<A> for ThreadedOutbound {
    fn arena(&self) -> Result<Arena<A>, DeliveryError> {
        Err(DeliveryError)
    }

    fn route<'a>(&'a self, _stanza: RoutedStanza<A>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<A>>> {
        Some(Arc::clone(&self.sender) as Arc<dyn ServiceSender<A>>)
    }

    fn detach(&self, task: Task) -> Result<(), Task> {
        self.detached.fetch_add(1, Ordering::SeqCst);
        THREAD_TASKS.with(|tasks| tasks.borrow_mut().push(task));
        Ok(())
    }
}

fn poll_thread_tasks() {
    let mut context = Context::from_waker(Waker::noop());
    THREAD_TASKS.with(|tasks| {
        tasks
            .borrow_mut()
            .retain_mut(|task| task.as_mut().poll(&mut context).is_pending());
    });
}

#[test]
fn racing_creates_yield_one_owner_across_threads() {
    for round in 0..64 {
        let outbound = ThreadedOutbound {
            sender: Arc::default(),
            detached: AtomicUsize::new(0),
        };
        let render = Arc::new(RecordingRender::default());
        let registry: Registry<A> = Registry::new(
            "conference.localhost".into(),
            limits(8, 8),
            Arc::clone(&render) as Arc<dyn Render<A>>,
            QueueBudgets::PRODUCTION,
            Arc::default(),
        );
        let (started, queued, checked) = (Barrier::new(2), Barrier::new(3), Barrier::new(3));
        let room = format!("room{round}");
        std::thread::scope(|scope| {
            for (real, nick) in [(ALICE, "alice"), (BOB, "bob")] {
                let (registry, outbound, room) = (&registry, &outbound, &room);
                let (started, queued, checked) = (&started, &queued, &checked);
                scope.spawn(move || {
                    let command = join(real, nick);
                    started.wait();
                    assert!(
                        registry
                            .enqueue(room, command, outbound, &unused_store)
                            .is_ok()
                    );
                    queued.wait();
                    checked.wait();
                    poll_thread_tasks();
                });
            }
            queued.wait();
            assert_eq!(registry.entries(), 1);
            assert_eq!(registry.rooms(), 1);
            assert_eq!(registry.queued(&room), Some(2));
            assert_eq!(outbound.detached.load(Ordering::SeqCst), 1);
            checked.wait();
        });

        let outputs = render.take();
        let created = outputs
            .iter()
            .filter(|output| matches!(output.event, Some(Event::Joined { created: true, .. })))
            .count();
        let refused = outputs
            .iter()
            .filter(|output| output.reply == Some(Reply::ItemNotFound))
            .count();
        assert_eq!(
            (outputs.len(), created, refused),
            (2, 1, 1),
            "one creation and one locked-room refusal"
        );
    }
}

#[test]
fn locked_room_admits_only_its_owner() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::ItemNotFound));
    assert_eq!(rig.room.visits.len(), 1);

    let phone = rig.apply(join(ALICE_PHONE, "phone"));
    let (joiner, created, _, _) = joined(&phone.output);
    assert!(!created);
    assert_eq!(joiner.member.role, Role::Moderator);
    assert_eq!(rig.room.phase, Phase::Locked);
    assert_eq!(rig.room.visits.len(), 2);
}

#[test]
fn unlock_requires_owner_affiliation() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(unlock(BOB)), Some(Reply::ItemNotFound));
    assert_eq!(rig.room.phase, Phase::Locked);

    let unlocked = rig.apply(unlock(ALICE));
    assert_eq!(unlocked.output.reply, Some(Reply::Done));
    assert_eq!(unlocked.change, Change::Unlocked);
    assert_eq!(rig.room.phase, Phase::Open);
    assert_eq!(rig.reply(unlock(BOB)), Some(Reply::Forbidden));
    assert_eq!(
        rig.reply(owner(BOB, OwnerRequest::Get)),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(owner(BOB, OwnerRequest::Cancel)),
        Some(Reply::Forbidden)
    );
    assert_eq!(rig.room.phase, Phase::Open);
}

#[test]
fn owner_configures_without_a_visit() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(leave(ALICE));
    assert_eq!(
        rig.reply(owner(ALICE, OwnerRequest::Get)),
        Some(Reply::Configuration {
            config: RoomConfig::default(),
            limits: rig.limits,
        })
    );

    let changed = rig.apply(submit(ALICE, subject_changes()));
    assert_eq!(changed.output.reply, Some(Reply::Done));
    assert_eq!(changed.change, Change::Configured);
    let Some(Event::Configured { targets, .. }) = &changed.output.event else {
        panic!("expected a configuration notice");
    };
    assert_eq!(reals(targets), [BOB]);
    assert!(rig.room.kept.config.changesubject);
    assert!(!rig.room.visits.contains_key(ALICE));
}

#[test]
fn valid_submission_unlocks_a_reserved_room_with_an_empty_result() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let unlocked = rig.apply(submit(
        ALICE,
        Submission {
            changesubject: Some(true),
            allowpm: Some(AllowPm::Moderators),
            maxusers: Some(MaxUsers::Size(10)),
            maxhistoryfetch: Some(5),
            ..Submission::default()
        },
    ));
    assert_eq!(unlocked.output.reply, Some(Reply::Done));
    assert_eq!(unlocked.change, Change::Unlocked);
    let Some(Event::Configured { targets, .. }) = &unlocked.output.event else {
        panic!("an unlocking change notifies like any other");
    };
    assert_eq!(reals(targets), [ALICE]);
    assert_eq!(rig.room.phase, Phase::Open);
    assert_eq!(
        rig.room.kept.config,
        RoomConfig {
            changesubject: true,
            maxhistoryfetch: Some(5),
            allowpm: AllowPm::Moderators,
            maxusers: NonZeroUsize::new(10),
            ..RoomConfig::default()
        }
    );
    assert!(was_admitted(&rig.apply(join(BOB, "bob"))));
}

#[test]
fn invalid_submission_changes_nothing_and_keeps_the_room_locked() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let before = rig.snapshot();
    for request in [
        OwnerRequest::Submit(Some(Submission {
            maxusers: Some(MaxUsers::Size(15)),
            ..subject_changes()
        })),
        OwnerRequest::Submit(None),
    ] {
        let refused = rig.apply(owner(ALICE, request));
        assert_eq!(refused.output.reply, Some(Reply::NotAcceptable));
        assert_eq!(refused.change, Change::None);
        assert!(refused.output.event.is_none());
        assert_eq!(rig.snapshot(), before);
        assert_eq!(rig.room.kept.config, RoomConfig::default());
    }
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::ItemNotFound));

    rig.apply(submit(ALICE, subject_changes()));
    let refused = rig.apply(submit(
        ALICE,
        Submission {
            changesubject: Some(false),
            maxhistoryfetch: Some(21),
            ..Submission::default()
        },
    ));
    assert_eq!(refused.output.reply, Some(Reply::NotAcceptable));
    assert!(refused.output.event.is_none());
    assert!(rig.room.kept.config.changesubject);
}

#[test]
fn omitted_fields_keep_their_values() {
    let limits = limits(16, 256);
    let config = RoomConfig {
        changesubject: true,
        maxhistoryfetch: Some(3),
        allowpm: AllowPm::Moderators,
        maxusers: NonZeroUsize::new(50),
        ..RoomConfig::default()
    };
    let cases = [
        (Submission::default(), config.clone()),
        (
            Submission {
                changesubject: Some(false),
                ..Submission::default()
            },
            RoomConfig {
                changesubject: false,
                ..config.clone()
            },
        ),
        (
            Submission {
                allowpm: Some(AllowPm::Nobody),
                ..Submission::default()
            },
            RoomConfig {
                allowpm: AllowPm::Nobody,
                ..config.clone()
            },
        ),
        (
            Submission {
                allowinvites: Some(true),
                ..Submission::default()
            },
            RoomConfig {
                allowinvites: true,
                ..config.clone()
            },
        ),
        (
            Submission {
                maxusers: Some(MaxUsers::Ceiling),
                ..Submission::default()
            },
            RoomConfig {
                maxusers: None,
                ..config.clone()
            },
        ),
        (
            Submission {
                maxhistoryfetch: Some(0),
                ..Submission::default()
            },
            RoomConfig {
                maxhistoryfetch: Some(0),
                ..config.clone()
            },
        ),
    ];
    for (submission, expected) in cases {
        let (next, changes) = config.apply(&submission, &limits, true).unwrap();
        assert_eq!(next, expected, "{submission:?}");
        assert_eq!(changes.other, next != config, "{submission:?}");
    }
}

#[test]
fn values_above_operator_limits_are_invalid_not_clamped() {
    let limits = limits(16, 100);
    let config = RoomConfig::default();
    for submission in [
        capacity(200),
        capacity(1_000),
        capacity(0),
        capacity(99),
        Submission {
            maxhistoryfetch: Some(21),
            ..Submission::default()
        },
        Submission {
            maxhistoryfetch: Some(usize::MAX),
            ..Submission::default()
        },
    ] {
        assert_eq!(
            config.apply(&submission, &limits, true),
            Err(Invalid),
            "{submission:?}"
        );
    }

    let (at_limits, changes) = config
        .apply(
            &Submission {
                maxhistoryfetch: Some(20),
                ..capacity(100)
            },
            &limits,
            true,
        )
        .unwrap();
    assert_eq!(at_limits.maxusers, NonZeroUsize::new(100));
    assert_eq!(at_limits.maxhistoryfetch, None, "the service limit itself");
    assert!(changes.other);
    let fetch = Submission {
        maxhistoryfetch: Some(20),
        ..Submission::default()
    };
    let (unchanged, changes) = config.apply(&fetch, &limits, true).unwrap();
    assert_eq!(unchanged, config);
    assert!(!changes.other, "the form shows the service limit as 20");
}

#[test]
fn configuration_change_removes_nobody() {
    let mut rig = Rig::new();
    rig.open_room();
    let guests: Vec<String> = (0..12)
        .map(|index| format!("guest{index}@localhost/desk"))
        .collect();
    for (index, guest) in guests.iter().enumerate() {
        assert!(was_admitted(&rig.apply(join(guest, &format!("g{index}")))));
    }
    let before = rig.snapshot();

    let changed = rig.apply(submit(ALICE, capacity(10)));
    assert_eq!(changed.output.reply, Some(Reply::Done));
    assert!(matches!(
        changed.output.event,
        Some(Event::Configured { .. })
    ));
    assert_eq!(rig.snapshot(), before);
    assert_eq!(rig.room.visits.len(), 13);
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::RoomFull));
}

#[test]
fn owner_set_capacity_refuses_later_joins_with_owner_headroom() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(ALICE, capacity(10)));
    for index in 1..10 {
        let guest = format!("guest{index}@localhost/desk");
        assert!(was_admitted(&rig.apply(join(&guest, &format!("g{index}")))));
    }
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::RoomFull));
    for index in 0..OWNER_HEADROOM {
        let session = format!("alice@localhost/extra{index}");
        assert!(was_admitted(
            &rig.apply(join(&session, &format!("a{index}")))
        ));
    }
    assert_eq!(
        rig.reply(join("alice@localhost/last", "last")),
        Some(Reply::RoomFull)
    );
    assert_eq!(rig.room.visits.len(), 10 + OWNER_HEADROOM);

    let above = RoomConfig {
        maxusers: NonZeroUsize::new(500),
        ..RoomConfig::default()
    };
    assert_eq!(above.capacity(NonZeroUsize::new(256).unwrap()), 256);
}

#[test]
fn non_owner_form_request_and_submission_are_forbidden_or_item_not_found() {
    let requests = [
        OwnerRequest::Get,
        OwnerRequest::Submit(Some(Submission::default())),
        OwnerRequest::Submit(Some(subject_changes())),
        OwnerRequest::Submit(None),
        OwnerRequest::Cancel,
    ];
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let before = rig.snapshot();
    for request in requests.clone() {
        assert_eq!(rig.reply(owner(BOB, request)), Some(Reply::ItemNotFound));
        assert_eq!(rig.snapshot(), before);
    }

    rig.apply(unlock(ALICE));
    rig.apply(join(BOB, "bob"));
    let before = rig.snapshot();
    for real in [BOB, CAROL] {
        for request in requests.clone() {
            let outcome = rig.apply(owner(real, request));
            assert_eq!(outcome.output.reply, Some(Reply::Forbidden));
            assert!(outcome.output.event.is_none());
            assert_eq!(rig.snapshot(), before);
            assert_eq!(rig.room.kept.config, RoomConfig::default());
        }
    }
}

#[test]
fn room_secret_holds_at_most_its_bound_and_matches_only_itself() {
    let longest = "a".repeat(MAX_ROOM_SECRET_BYTES);
    let secret = RoomSecret::new(&longest).unwrap();
    assert!(RoomSecret::new(&format!("{longest}a")).is_none());
    assert!(secret.matches(&RoomSecret::new(&longest).unwrap()));
    for other in ["", "a", &format!("{}b", &longest[1..])] {
        assert!(
            !secret.matches(&RoomSecret::new(other).unwrap()),
            "{other:?}"
        );
    }
    let empty = RoomSecret::default();
    assert!(empty.matches(&RoomSecret::new("").unwrap()));
    assert!(!empty.matches(&RoomSecret::new("a").unwrap()));
}

#[test]
fn password_protected_room_admits_only_the_right_password() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(ALICE, protect("cauldronburn")));
    let before = rig.snapshot();
    for refused in [
        join(BOB, "bob"),
        join_giving(BOB, "bob", ""),
        join_giving(BOB, "bob", "Cauldronburn"),
        join_giving(BOB, "bob", "cauldronburnt"),
    ] {
        let outcome = rig.apply(refused);
        assert_eq!(outcome.output.reply, Some(Reply::NotAuthorized));
        assert!(outcome.output.event.is_none());
        assert_eq!(rig.snapshot(), before);
    }
    assert!(was_admitted(&rig.apply(join_giving(
        BOB,
        "bob",
        "cauldronburn"
    ))));
}

#[test]
fn password_check_precedes_nick_conflict_and_capacity() {
    let mut rig = Rig::with(1);
    rig.open_room();
    rig.apply(submit(ALICE, protect("cauldronburn")));
    let before = rig.snapshot();
    for refused in [
        join(BOB, "alice"),
        join_giving(BOB, "alice", "wrong"),
        join(BOB, "bob"),
    ] {
        assert_eq!(rig.reply(refused), Some(Reply::NotAuthorized));
        assert_eq!(rig.snapshot(), before);
    }
    assert_eq!(
        rig.reply(join_giving(BOB, "alice", "cauldronburn")),
        Some(Reply::Conflict)
    );
    assert_eq!(
        rig.reply(join_giving(BOB, "bob", "cauldronburn")),
        Some(Reply::RoomFull)
    );
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn owners_need_the_password_too() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(ALICE, protect("cauldronburn")));
    assert_eq!(
        rig.reply(join(ALICE_PHONE, "phone")),
        Some(Reply::NotAuthorized)
    );
    assert_eq!(
        rig.reply(join_giving(ALICE_PHONE, "phone", "wrong")),
        Some(Reply::NotAuthorized)
    );
    assert!(was_admitted(&rig.apply(join_giving(
        ALICE_PHONE,
        "phone",
        "cauldronburn"
    ))));
}

#[test]
fn resync_and_nick_change_do_not_ask_for_the_password() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let protected = rig.apply(submit(ALICE, protect("cauldronburn")));
    assert!(protected.output.event.is_some());
    assert!(
        rig.room.visits.contains_key(BOB),
        "a new password applies to later joins only"
    );

    let resynced = rig.apply(join(BOB, "bob"));
    assert!(matches!(
        resynced.output.event,
        Some(Event::Resynced { .. })
    ));
    assert_eq!(rig.apply(join(BOB, "hag")).change, Change::Renamed);
    assert_eq!(rig.apply(presence(BOB, "witch")).change, Change::Renamed);
    assert_eq!(rig.reply(join(CAROL, "carol")), Some(Reply::NotAuthorized));
}

#[test]
fn protection_without_a_password_is_not_acceptable() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let before = rig.snapshot();
    for refused in [
        Submission {
            password_protected: Some(true),
            ..Submission::default()
        },
        protect(""),
    ] {
        assert_eq!(
            rig.reply(submit(ALICE, refused)),
            Some(Reply::NotAcceptable)
        );
        assert_eq!(rig.snapshot(), before, "the room stays locked");
        assert_eq!(rig.room.kept.config, RoomConfig::default());
    }

    rig.apply(submit(ALICE, protect("cauldronburn")));
    let cleared = Submission {
        secret: RoomSecret::new(""),
        ..Submission::default()
    };
    assert_eq!(
        rig.reply(submit(ALICE, cleared)),
        Some(Reply::NotAcceptable)
    );
    assert_eq!(rig.room.kept.config.secret.as_str(), "cauldronburn");
}

#[test]
fn protection_with_a_stored_password_is_accepted() {
    let mut rig = Rig::new();
    rig.open_room();
    let stored = Submission {
        secret: RoomSecret::new("cauldronburn"),
        ..Submission::default()
    };
    assert_eq!(rig.reply(submit(ALICE, stored)), Some(Reply::Done));
    assert!(
        was_admitted(&rig.apply(join(BOB, "bob"))),
        "a password alone protects nothing"
    );

    let protected = Submission {
        password_protected: Some(true),
        ..Submission::default()
    };
    assert_eq!(rig.reply(submit(ALICE, protected)), Some(Reply::Done));
    assert_eq!(rig.reply(join(CAROL, "carol")), Some(Reply::NotAuthorized));
    assert!(was_admitted(&rig.apply(join_giving(
        CAROL,
        "carol",
        "cauldronburn"
    ))));
}

#[test]
fn whois_change_rewrites_the_targets_of_later_events_only() {
    let sees = |targets: &[Target]| {
        targets
            .iter()
            .map(|target| target.sees_jids)
            .collect::<Vec<_>>()
    };
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let earlier = rig.apply(update(BOB, "bob", AWAY));
    let Some(Event::Updated(Publicised { targets: kept, .. })) = &earlier.output.event else {
        panic!("expected a presence update");
    };

    let changed = rig.apply(submit(ALICE, whois(Whois::Anyone)));
    assert_eq!(changed.change, Change::Configured);
    let Some(Event::Configured {
        changes, targets, ..
    }) = &changed.output.event
    else {
        panic!("expected a configuration notice");
    };
    assert_eq!(
        *changes,
        Changes {
            other: false,
            whois: Some(Whois::Anyone),
            closed: false,
        }
    );
    assert_eq!(
        sees(targets),
        [true, false],
        "the change's own event shows real JIDs as before it"
    );
    assert_eq!(sees(&rig.room.targets), [true, true]);
    assert_eq!(sees(kept), [true, false], "an earlier event keeps its view");
    rig.apply(join(CAROL, "carol"));
    assert_eq!(sees(&rig.room.targets), [true, true, true]);

    rig.apply(submit(ALICE, whois(Whois::Moderators)));
    assert_eq!(sees(&rig.room.targets), [true, false, false]);
    assert_invariants(&rig.room);
    let unchanged = rig.apply(submit(ALICE, whois(Whois::Moderators)));
    assert_eq!(unchanged.change, Change::None);
    assert!(unchanged.output.event.is_none());
}

#[test]
fn lowering_maxhistoryfetch_drops_the_oldest_kept_messages() {
    let mut rig = Rig::new();
    rig.open_room();
    for xml in ["<one/>", "<two/>", "<three/>"] {
        rig.apply(kept(ALICE, xml));
    }
    rig.apply(submit(
        ALICE,
        Submission {
            maxhistoryfetch: Some(1),
            ..Submission::default()
        },
    ));
    assert_eq!(kept_in(&rig.room), ["<three/>"]);

    rig.apply(submit(
        ALICE,
        Submission {
            maxhistoryfetch: Some(20),
            ..Submission::default()
        },
    ));
    assert_eq!(
        kept_in(&rig.room),
        ["<three/>"],
        "raising it again brings nothing back"
    );
}

#[test]
fn cancel_resets_a_locked_room_and_is_a_no_op_when_open() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(ALICE_PHONE, "phone"));

    let cancelled = rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(cancelled.output.reply, Some(Reply::Done));
    assert_eq!(cancelled.change, Change::Cancelled);
    let Some(Event::Destroyed {
        members,
        targets,
        alternate: None,
        reason: None,
    }) = &cancelled.output.event
    else {
        panic!("expected a cancellation event");
    };
    assert_eq!(nicks(members), ["alice", "phone"]);
    assert_eq!(reals(targets), [ALICE, ALICE_PHONE]);
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.visits.is_empty() && rig.room.kept.affiliations.is_empty());
    assert_invariants(&rig.room);

    let mut rig = Rig::new();
    rig.open_room();
    let before = rig.snapshot();
    let cancelled = rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(cancelled.output.reply, Some(Reply::Done));
    assert!(cancelled.output.event.is_none());
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn join_and_unlock_in_either_order() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::ItemNotFound));
    rig.apply(unlock(ALICE));
    assert_eq!(rig.room.visits.len(), 1);

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(unlock(ALICE));
    let bob = rig.apply(join(BOB, "bob"));
    let (joiner, created, _, _) = joined(&bob.output);
    assert!(!created);
    assert_eq!(joiner.member.role, Role::Participant);
    assert_eq!(rig.room.visits.len(), 2);
}

#[test]
fn leave_and_unlock_in_either_order() {
    let build = || {
        let mut rig = Rig::new();
        rig.apply(join(ALICE, "alice"));
        rig.apply(join(ALICE_PHONE, "phone"));
        rig
    };
    let mut leave_first = build();
    leave_first.apply(leave(ALICE_PHONE));
    assert_eq!(leave_first.reply(unlock(ALICE)), Some(Reply::Done));

    let mut unlock_first = build();
    assert_eq!(unlock_first.reply(unlock(ALICE)), Some(Reply::Done));
    unlock_first.apply(leave(ALICE_PHONE));

    assert_eq!(leave_first.room.phase, Phase::Open);
    assert_eq!(leave_first.snapshot(), unlock_first.snapshot());
}

#[test]
fn last_leave_and_join_in_either_order() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(leave(ALICE));
    let bob = rig.apply(join(BOB, "bob"));
    let (joiner, created, members, _) = joined(&bob.output);
    assert!(created, "a join after the last leave creates a new room");
    assert!(members.is_empty());
    assert_eq!(joiner.member.affiliation, Some(Affiliation::Owner));
    assert_eq!(rig.room.phase, Phase::Locked);

    let mut rig = Rig::new();
    rig.open_room();
    let bob = rig.apply(join(BOB, "bob"));
    assert!(!joined(&bob.output).1);
    rig.apply(leave(ALICE));
    assert_eq!(rig.room.phase, Phase::Open);
    assert_eq!(rig.room.visits.len(), 1);
    assert!(rig.room.kept.affiliations.own("alice@localhost").is_some());
    assert_invariants(&rig.room);
}

#[test]
fn cancel_and_join_in_either_order() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(owner(ALICE, OwnerRequest::Cancel));
    let bob = rig.apply(join(BOB, "bob"));
    assert!(joined(&bob.output).1, "the join after a cancel creates");
    assert_eq!(
        rig.room.kept.affiliations.entries(),
        [("bob@localhost".into(), Affiliation::Owner)]
    );

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::ItemNotFound));
    rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.kept.affiliations.is_empty());
}

#[test]
fn room_is_destroyed_after_last_leave() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.live(), 1);

    world.send(leave(ALICE)).unwrap();
    world.step();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert_eq!(world.outbound.live(), 0, "the actor ended");
}

#[test]
fn creator_leaving_before_unlock_resets_the_room_and_next_join_creates_anew() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(leave(ALICE)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), 3);
    assert!(matches!(outputs[1].event, Some(Event::Departed { .. })));
    let (joiner, created, members, _) = joined(&outputs[2]);
    assert!(created);
    assert!(members.is_empty());
    assert_eq!(joiner.member.affiliation, Some(Affiliation::Owner));
    assert_eq!(&*joiner.member.real, BOB);
    assert_eq!(
        world.outbound.detached.get(),
        1,
        "one actor served both rooms"
    );
}

#[test]
fn actor_exits_only_with_no_visits_and_an_empty_mailbox() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!(world.outbound.live(), 1, "a visit keeps the actor");

    world.send(leave(ALICE)).unwrap();
    world.send(presence(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(
        outputs.last().and_then(|output| output.reply.clone()),
        Some(Reply::NotJoined),
        "the command queued behind the last leave is still served"
    );
    assert_eq!(world.outbound.live(), 0);
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn join_queued_behind_the_last_leave_recreates_the_room() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(leave(ALICE)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();

    let outputs = world.outputs();
    let (joiner, created, _, _) = joined(&outputs[3]);
    assert!(created);
    assert_eq!(&*joiner.member.real, BOB);
    assert_eq!(world.outbound.detached.get(), 1);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.live(), 1);
}

#[test]
fn join_after_actor_exit_starts_a_new_actor() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    assert_eq!(world.outbound.detached.get(), 2);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    let outputs = world.outputs();
    let (_, created, _, _) = joined(&outputs[2]);
    assert!(created);
}

#[test]
fn dead_actor_entry_is_replaced() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outbound.kill();
    assert_eq!(
        world.registry.rooms(),
        0,
        "the dead actor released its slot"
    );
    assert_eq!(world.registry.entries(), 1);

    let Err(absent) = world.send(chat(ALICE)) else {
        panic!("a dead room accepted a groupchat command");
    };
    assert_eq!(absent.refusal, Refusal::Absent);
    assert_eq!(world.registry.entries(), 0, "the dead entry was removed");

    world.send(join(ALICE, "alice")).unwrap();
    world.outbound.kill();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    assert_eq!(world.outbound.detached.get(), 3);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.live(), 1);
    let outputs = world.outputs();
    let last = outputs.last().unwrap();
    assert_eq!(&*joined(last).0.member.real, BOB);
    assert!(joined(last).1, "the replacement actor created the room");
}

fn fill_mailbox(world: &World) {
    world.send(join(ALICE, "alice")).unwrap();
    for _ in 1..ROOM_MAILBOX {
        world.send(leave(BOB)).unwrap();
    }
    assert_eq!(world.registry.queued(ROOM), Some(ROOM_MAILBOX));
}

#[test]
fn full_mailbox_refuses_and_changes_nothing() {
    let world = World::new(64, 8);
    fill_mailbox(&world);

    let Err(refused) = world.send(join(BOB, "bob")) else {
        panic!("a full mailbox accepted a command");
    };
    assert_eq!(refused.refusal, Refusal::Full);
    assert!(matches!(refused.command.kind, CommandKind::Join { .. }));
    assert_eq!(world.registry.queued(ROOM), Some(ROOM_MAILBOX));
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.detached.get(), 1);

    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1, "only the first join produced output");
    assert_eq!(world.registry.queued(ROOM), Some(0));
}

#[test]
fn leave_waits_for_mailbox_space() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(BOB)));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }

    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    assert!(deliver.as_mut().poll(&mut context).is_pending());
    assert_eq!(
        world.registry.queued(ROOM),
        Some(ROOM_MAILBOX + RELIABLE_HEADROOM)
    );
    assert!(
        world.registry.is_unlocked(ROOM),
        "no registry lock is held while waiting"
    );

    world.step();
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    assert_eq!(world.registry.queued(ROOM), Some(1));
    world.step();
    assert_eq!(world.registry.entries(), 0);
    let outputs = world.outputs();
    assert!(matches!(
        outputs.last().and_then(|output| output.event.as_ref()),
        Some(Event::Departed { .. })
    ));
}

#[test]
fn reliable_send_completes_while_refusable_commands_are_refused() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());

    for command in [join(BOB, "bob"), presence(ALICE, "alice"), chat(ALICE)] {
        let Err(refused) = world.send(command) else {
            panic!("a full mailbox accepted a refusable command");
        };
        assert_eq!(refused.refusal, Refusal::Full);
    }
    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    assert!(
        deliver.as_mut().poll(&mut context).is_ready(),
        "the leave used the headroom"
    );
    assert_eq!(world.registry.queued(ROOM), Some(ROOM_MAILBOX + 1));
    let Err(refused) = world.send(join(BOB, "bob")) else {
        panic!("a refusable command took the headroom");
    };
    assert_eq!(refused.refusal, Refusal::Full);

    world.step();
    let outputs = world.outputs();
    assert!(matches!(
        outputs.last().and_then(|output| output.event.as_ref()),
        Some(Event::Departed { .. })
    ));
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn owner_index_tracks_rooms_per_creator_and_keeps_the_quota() {
    let world = World::new(32, 8);
    world.send_to("a", join(ALICE, "alice")).unwrap();
    world.send_to("b", join(ALICE_PHONE, "alice")).unwrap();
    let Err(refused) = world.send_to("c", join(ALICE, "alice")) else {
        panic!("a creator exceeded its quota of two rooms");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    world.send_to("c", join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    assert_eq!(
        world.registry.held_by("alice@localhost"),
        ["a".into(), "b".into()]
    );
    assert_eq!(world.registry.held_by("bob@localhost"), ["c".into()]);

    world.send_to("a", leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.held_by("alice@localhost"), ["b".into()]);
    world.send_to("d", join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!(
        world.registry.held_by("alice@localhost"),
        ["b".into(), "d".into()]
    );
    assert_eq!(world.registry.rooms(), 3);
}

/// A room whose actor is idle, with its mailbox then filled to the last place that a reliable send may take.
fn room_with_a_full_mailbox(world: &World) {
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    for _ in 0..ROOM_MAILBOX {
        world.send(leave(BOB)).unwrap();
    }
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(BOB)));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    assert_eq!(
        world.registry.queued(ROOM),
        Some(ROOM_MAILBOX + RELIABLE_HEADROOM)
    );
}

#[test]
fn pass_reaches_a_room_whose_mailbox_is_full() {
    let world = World::new(64, 8);
    room_with_a_full_mailbox(&world);

    world.registry.forget("alice@localhost");
    assert_eq!(
        world.registry.queued(ROOM),
        Some(ROOM_MAILBOX + RELIABLE_HEADROOM),
        "the pass queued nothing"
    );

    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1, "only the destruction has output");
    assert!(outputs[0].reply.is_none());
    assert!(matches!(
        &outputs[0].event,
        Some(Event::Destroyed { members, alternate: None, reason: None, .. }) if members.len() == 1
    ));
    assert_eq!(world.registry.entries(), 0);
    assert_eq!(world.registry.creator_rooms("alice@localhost"), 0);
}

#[test]
fn failed_record_delete_changes_nothing() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    let forgotten = Arc::<Forgotten>::default();
    world.store.failing.store(true, Ordering::Relaxed);

    let failed = block_on(operator::destroy(
        &world.registry,
        &*world.store,
        &forgotten,
        DOMAIN,
        ROOM,
        Some("ops"),
    ));
    assert!(failed.is_err());
    world.step();
    assert!(world.outputs().is_empty(), "nobody was told");
    assert!(!forgotten.is_fenced(DOMAIN, ROOM));
    assert_eq!(world.registry.held_by("alice@localhost"), [ROOM.into()]);
    world.send(info(CAROL, InfoTarget::Room)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert!(matches!(outputs[0].reply, Some(Reply::RoomInfo(_))));
    world.store.failing.store(false, Ordering::Relaxed);
    world.send(submit(ALICE, named("Heath"))).unwrap();
    world.step();
    world.outputs();
    assert!(matches!(&world.store.take()[..], [Stored::Put(..)]));

    let RoomDestruction::Ending(mut ending) = block_on(operator::destroy(
        &world.registry,
        &*world.store,
        &forgotten,
        DOMAIN,
        ROOM,
        Some("ops"),
    ))
    .unwrap() else {
        panic!("the running room is not ending");
    };
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    assert!(matches!(
        &outputs[0].event,
        Some(Event::Destroyed { members, alternate: None, reason: Some(reason), .. })
            if members.len() == 2 && &**reason == "ops"
    ));
    let mut context = Context::from_waker(Waker::noop());
    assert_eq!(
        ending.as_mut().poll(&mut context),
        std::task::Poll::Ready(Some(true))
    );
}

#[test]
fn operator_condemnation_of_an_absent_room_answers_false() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    world.render.stanzas.store(1, Ordering::Relaxed);
    world.sender.hold("");
    world.send(destroy(ALICE, None, None)).unwrap();
    world.step();
    assert_eq!(
        world.outputs().len(),
        1,
        "the owner's destroy is being sent"
    );

    let Ended::Condemned(receiver) = world.registry.end(ROOM, None) else {
        panic!("the owner's destroy already retired the actor");
    };
    world.sender.release();
    world.step();

    assert_eq!(receiver.try_recv(), Ok(false));
    assert!(world.outputs().is_empty(), "nothing more was sent");
    assert_eq!(world.sender.take().len(), 1);
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn operator_condemnation_of_a_stopped_actor_answers_nothing() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    let Ended::Condemned(receiver) = world.registry.end(ROOM, None) else {
        panic!("the room is not running");
    };

    world.outbound.kill();

    assert_eq!(receiver.try_recv(), Err(TryRecvError::Closed));
    assert!(matches!(world.registry.end(ROOM, None), Ended::Nothing));
}

#[test]
fn operator_is_answered_only_after_the_notices_are_sent() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    world.render.stanzas.store(1, Ordering::Relaxed);
    world.sender.hold("");

    let Ended::Condemned(receiver) = world.registry.end(ROOM, None) else {
        panic!("the room is not running");
    };
    world.step();
    assert_eq!(world.sender.take().len(), 1, "the notice is being sent");
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

    world.sender.release();
    world.step();
    assert_eq!(receiver.try_recv(), Ok(true));
}

#[test]
fn room_fences_nest_until_the_last_one_drops() {
    let forgotten = Arc::<Forgotten>::default();
    let first = forgotten.fence_room(DOMAIN, ROOM);
    let second = forgotten.fence_room(DOMAIN, ROOM);
    assert!(!forgotten.is_fenced(DOMAIN, "other"));
    assert!(!forgotten.is_fenced("conference.other.localhost", ROOM));

    drop(first);
    assert!(forgotten.is_fenced(DOMAIN, ROOM));
    drop(second);
    assert!(!forgotten.is_fenced(DOMAIN, ROOM));
}

#[test]
fn reused_room_id_with_another_owner_is_not_destroyed() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.send(destroy(ALICE, None, None)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.send(unlock(BOB)).unwrap();
    world.step();
    world.outputs();
    assert_eq!(
        world.outbound.detached.get(),
        1,
        "one actor held both rooms"
    );
    assert!(world.registry.held_by("alice@localhost").is_empty());
    assert_eq!(world.registry.held_by("bob@localhost"), [ROOM.into()]);

    world.registry.forget("alice@localhost");
    world.registry.condemn(ROOM, "alice@localhost");
    world.send(info(CAROL, InfoTarget::Room)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    assert!(matches!(outputs[0].reply, Some(Reply::RoomInfo(_))));
    world.send(owner(BOB, OwnerRequest::Get)).unwrap();
    world.step();
    assert!(matches!(
        world.outputs()[0].reply,
        Some(Reply::Configuration { .. })
    ));
}

#[test]
fn recreating_join_moves_the_room_to_its_new_creator() {
    let world = World::new(16, 8);
    world.send_to("a", join(ALICE, "alice")).unwrap();
    world.step();
    world.send_to("a", destroy(ALICE, None, None)).unwrap();
    world.send_to("a", join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    assert_eq!(
        world.outbound.detached.get(),
        1,
        "one actor held both rooms"
    );
    assert!(world.registry.held_by("alice@localhost").is_empty());
    assert_eq!(world.registry.held_by("bob@localhost"), ["a".into()]);

    world.send_to("b", join(ALICE, "alice")).unwrap();
    world.step();
    let Err(refused) = world.send_to("c", join(BOB, "bob")) else {
        panic!("the recreated room was not counted against its new creator");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert_eq!(world.registry.rooms(), 2);
}

#[test]
fn recreating_join_beyond_the_joiners_quota_is_refused() {
    let world = World::new(16, 8);
    world.send_to("b", join(BOB, "bob")).unwrap();
    world.send_to("a", join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    world.send_to("a", destroy(ALICE, None, None)).unwrap();
    world.send_to("a", join(BOB, "bob")).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), 2);
    assert_eq!(outputs[1].reply, Some(Reply::ResourceConstraint));
    assert!(outputs[1].event.is_none());
    assert_eq!(world.registry.entries(), 1, "the absent room ended");
    assert!(world.registry.held_by("alice@localhost").is_empty());
    assert_eq!(world.registry.held_by("bob@localhost"), ["b".into()]);

    world.send_to("a", join(CAROL, "carol")).unwrap();
    world.step();
    assert_eq!(world.registry.held_by("carol@localhost"), ["a".into()]);
}

#[test]
fn forced_destroy_proceeds_when_the_record_delete_fails() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    assert_eq!(world.store.take().len(), 1);
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    *world.store.observe.lock() = Some(Box::new(move || {
        counted.fetch_add(1, Ordering::Relaxed);
    }));
    world.store.failing.store(true, Ordering::Relaxed);

    world.registry.forget("alice@localhost");
    world.step();

    assert_eq!(attempts.load(Ordering::Relaxed), 1, "the delete was tried");
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    assert!(outputs[0].reply.is_none());
    assert!(matches!(
        &outputs[0].event,
        Some(Event::Destroyed { members, alternate: None, reason: None, .. }) if members.len() == 2
    ));
    assert_eq!(world.registry.entries(), 0);
    assert_eq!(world.registry.rooms(), 0);
    assert_eq!(world.outbound.live(), 0);
}

#[test]
fn leave_for_an_absent_room_needs_nothing() {
    let world = World::new(64, 8);
    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    let mut context = Context::from_waker(Waker::noop());
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn owner_affiliation_survives_a_visit_and_role_does_not() {
    let mut rig = Rig::new();
    rig.open_room();
    let bob = rig.apply(join(BOB, "bob"));
    let (bob_joiner, _, _, _) = joined(&bob.output);
    assert_eq!(bob_joiner.member.role, Role::Participant);
    assert_eq!(bob_joiner.member.affiliation, None);
    let first_visit = rig.room.visits[ALICE].number;

    rig.apply(leave(ALICE));
    assert!(
        !rig.room.visits.contains_key(ALICE),
        "the visit and its role are gone"
    );
    assert_eq!(
        rig.room.kept.affiliations.own("alice@localhost"),
        Some(Affiliation::Owner)
    );

    let again = rig.apply(join(ALICE, "alice"));
    let (joiner, created, _, _) = joined(&again.output);
    assert!(!created);
    assert!(joiner.visit > first_visit, "the rejoin is a new visit");
    assert_eq!(joiner.member.affiliation, Some(Affiliation::Owner));
    assert_eq!(joiner.member.role, Role::Moderator);
    let member = rig.room.members.iter().find(|m| &*m.real == ALICE).unwrap();
    assert_eq!(member.role, Role::Moderator);
    assert!(rig.room.kept.affiliations.own("bob@localhost").is_none());
}

#[test]
fn nick_conflict_and_same_jid_resync_are_distinguished() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(CAROL, "carol"));
    assert_eq!(rig.reply(join(BOB, "alice")), Some(Reply::Conflict));
    assert_eq!(rig.reply(join(ALICE, "carol")), Some(Reply::Conflict));
    let before = rig.snapshot();

    let resync = rig.apply(join(ALICE, "alice"));
    assert_eq!(resync.change, Change::None);
    assert!(resync.output.reply.is_none());
    let Some(Event::Resynced {
        joiner,
        view,
        update,
    }) = &resync.output.event
    else {
        panic!("expected a resync");
    };
    assert_eq!(&*joiner.member.real, ALICE);
    assert_eq!(joiner.visit, rig.room.visits[ALICE].number);
    assert_eq!(nicks(&view.members), ["alice", "carol"]);
    assert!(update.is_none(), "an unchanged presence tells nobody");
    assert_eq!(rig.snapshot(), before, "a resync changes nothing");

    assert_eq!(rig.reply(presence(ALICE, "carol")), Some(Reply::Conflict));
    assert_eq!(rig.reply(presence(ALICE, " ")), Some(Reply::JidMalformed));
    assert_eq!(rig.reply(presence(BOB, "bob")), Some(Reply::NotJoined));
    assert_eq!(rig.snapshot(), before, "a refused change changes nothing");
}

#[test]
fn resync_with_a_different_presence_replaces_it_and_targets_every_occupant() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let visit = rig.room.visits[BOB].number;

    let resync = rig.apply(join_with(BOB, "bob", AWAY));
    assert_eq!(resync.change, Change::Updated);
    let Some(Event::Resynced {
        joiner,
        view,
        update: Some(Publicised { targets, .. }),
    }) = &resync.output.event
    else {
        panic!("expected a resync with an update");
    };
    assert_eq!((&*joiner.member.presence, joiner.visit), (AWAY, visit));
    let kept: Vec<&str> = view
        .members
        .iter()
        .map(|member| &*member.presence)
        .collect();
    assert_eq!(kept, [KEPT, AWAY], "the welcome shows the new presence");
    assert_eq!(reals(targets), [ALICE, BOB]);
    assert_invariants(&rig.room);
}

#[test]
fn availability_change_replaces_the_kept_presence() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let before = rig.snapshot();

    let updated = rig.apply(update(BOB, "bob", AWAY));
    assert_eq!(updated.change, Change::Updated);
    assert!(updated.output.reply.is_none());
    let Some(Event::Updated(Publicised {
        shown: Some(occupant),
        targets,
        ..
    })) = &updated.output.event
    else {
        panic!("expected an availability broadcast");
    };
    assert_eq!(&*occupant.member.presence, AWAY);
    assert_eq!(occupant.visit, rig.room.visits[BOB].number);
    assert_eq!(reals(targets), [ALICE, BOB], "the sender is told too");

    let mut expected = before;
    expected.members[1].presence = AWAY.into();
    assert_eq!(rig.snapshot(), expected, "only the kept presence changed");
}

#[test]
fn nick_change_keeps_role_affiliation_visit_and_hold() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join_from(WITCH, "witch", true));
    assert_eq!(held(&rig, WITCH), (1, 1));
    let issued = rig.numbers.issued();
    let cases = [
        (WITCH, "witch", "oldhag", Role::Participant, None),
        (
            ALICE,
            "alice",
            "crone",
            Role::Moderator,
            Some(Affiliation::Owner),
        ),
    ];
    for (real, was, now, role, affiliation) in cases {
        let visit = rig.room.visits[real].number;
        let hold = held(&rig, real);

        let renamed = rig.apply(update(real, now, AWAY));
        assert_eq!(renamed.change, Change::Renamed);
        assert!(renamed.output.reply.is_none());
        let Some(Event::Renamed {
            old,
            occupant,
            targets,
            welcome,
        }) = &renamed.output.event
        else {
            panic!("expected a rename");
        };
        assert_eq!((&**old, &*occupant.member.nick), (was, now));
        assert_eq!(&*occupant.member.presence, AWAY);
        assert_eq!(occupant.visit, visit);
        assert_eq!(
            (occupant.member.role, occupant.member.affiliation),
            (role, affiliation)
        );
        assert_eq!(reals(targets), [ALICE, WITCH]);
        assert!(welcome.is_none());
        assert_eq!(rig.room.visits[real].number, visit);
        assert_eq!(held(&rig, real), hold);
        assert!(!rig.room.nicks.contains_key(was));
        assert_invariants(&rig.room);
    }
    assert_eq!(rig.numbers.issued(), issued, "no visit number was issued");
}

#[test]
fn join_under_another_nick_renames_and_carries_the_welcome() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let visit = rig.room.visits[BOB].number;

    let renamed = rig.apply(join_with(BOB, "oldhag", AWAY));
    assert_eq!(renamed.change, Change::Renamed);
    let Some(Event::Renamed {
        old,
        occupant,
        welcome: Some(view),
        ..
    }) = &renamed.output.event
    else {
        panic!("expected a rename with a welcome");
    };
    assert_eq!((&**old, occupant.visit), ("bob", visit));
    assert_eq!(nicks(&view.members), ["alice", "oldhag"]);
    assert_eq!(&*view.members[1].presence, AWAY);

    assert_eq!(rig.reply(join(BOB, "alice")), Some(Reply::Conflict));
    assert_eq!(rig.room.visits[BOB].nick.as_ref(), "oldhag");
    assert_invariants(&rig.room);
}

#[test]
fn room_and_occupant_limits_reject() {
    let mut rig = Rig::with(2);
    rig.open_room();
    assert!(rig.reply(join(BOB, "bob")).is_none());
    let before = rig.snapshot();
    assert_eq!(rig.reply(join(CAROL, "carol")), Some(Reply::RoomFull));
    assert_eq!(rig.snapshot(), before, "a refused join changes nothing");

    for index in 0..OWNER_HEADROOM {
        let phone = format!("alice@localhost/r{index}");
        let outcome = rig.apply(join(&phone, &format!("r{index}")));
        assert!(
            outcome.output.reply.is_none() && outcome.output.event.is_some(),
            "owner resource {index} fits in the headroom"
        );
    }
    assert_eq!(rig.room.visits.len(), 2 + OWNER_HEADROOM);
    assert_eq!(
        rig.reply(join("alice@localhost/extra", "extra")),
        Some(Reply::RoomFull)
    );
    assert_eq!(rig.reply(join(CAROL, "carol")), Some(Reply::RoomFull));
    assert_invariants(&rig.room);

    let world = World::new(1, 8);
    world.send_to("one", join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send_to("two", join(BOB, "bob")) else {
        panic!("the room limit admitted a second room");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.detached.get(), 1);

    world.send_to("one", unlock(ALICE)).unwrap();
    world.send_to("one", join(CAROL, "carol")).unwrap();
    world.step();
    world.send_to("one", leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.rooms(), 1, "the room still has an occupant");

    world.send_to("one", leave(CAROL)).unwrap();
    world.step();
    assert_eq!(world.registry.rooms(), 0);
    world.send_to("two", join(BOB, "bob")).unwrap();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
}

#[test]
fn detach_rejection_refuses_creation_and_releases_the_slot() {
    let world = World::new(1, 8);
    world.outbound.accepting.set(false);
    let Err(refused) = world.send(join(ALICE, "alice")) else {
        panic!("a rejected task still created a room");
    };
    assert_eq!(refused.refusal, Refusal::Unavailable);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));

    world.outbound.accepting.set(true);
    world.send(join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.rooms(), 1);

    let unbound = TestOutbound::new(None);
    let Err(refused) = world
        .registry
        .enqueue("other", join(BOB, "bob"), &unbound, &unused_store)
    else {
        panic!("a service without a sender created a room");
    };
    assert_eq!(refused.refusal, Refusal::Unavailable);
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn refused_admission_changes_nothing() {
    let mut rig = Rig::with_visitors(256, 0, 0);
    let refused = rig.apply(join(ALICE, "alice"));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(refused.change, Change::None);
    assert!(refused.output.event.is_none());
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.kept.affiliations.is_empty());
    assert_eq!(rig.numbers.issued(), 0, "no visit number was consumed");

    let mut rig = Rig::with_visitors(256, 1, 1);
    let kept = rig.apply(join(ALICE, "alice"));
    assert!(kept.output.event.is_some());
    let before = rig.snapshot();
    let refused = rig.apply(join(ALICE_PHONE, "phone"));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert!(refused.output.event.is_none());
    assert_eq!(rig.snapshot(), before);
    let resync = rig.apply(join(ALICE, "alice"));
    assert!(matches!(resync.output.event, Some(Event::Resynced { .. })));
}

#[test]
fn refused_creation_in_the_actor_releases_the_room_slot() {
    const WITCH: &str = "witch@remote.example/broom";
    const HAG: &str = "hag@remote.example/cauldron";
    const IMP: &str = "imp@remote.example/pit";
    let world = World::new(16, 2);
    for (room, owner, nick, guest) in [("one", ALICE, "alice", WITCH), ("two", BOB, "bob", HAG)] {
        world.send_to(room, join(owner, nick)).unwrap();
        world.send_to(room, unlock(owner)).unwrap();
        world
            .send_to(room, join_from(guest, "guest", true))
            .unwrap();
    }
    world.step();
    assert!(
        world
            .outputs()
            .iter()
            .all(|output| output.reply != Some(Reply::ResourceConstraint))
    );
    assert_eq!(world.registry.rooms(), 2);

    world.send_to("three", join_from(IMP, "imp", true)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::ResourceConstraint));
    assert_eq!((world.registry.entries(), world.registry.rooms()), (2, 2));
    assert_eq!(world.outbound.live(), 2);
}

#[test]
fn event_recipient_sets_match_membership_at_that_event() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world.send(chat(ALICE)).unwrap();
    world.send(leave(BOB)).unwrap();
    world.send(chat(CAROL)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 7);

    let (_, created, members, targets) = joined(&outputs[0]);
    assert!(created && members.is_empty());
    assert!(targets.is_empty());

    let (_, _, members, targets) = joined(&outputs[2]);
    assert_eq!(nicks(members), ["alice"]);
    assert_eq!(reals(targets), [ALICE]);

    let (_, _, members, targets) = joined(&outputs[3]);
    assert_eq!(nicks(members), ["alice", "bob"]);
    assert_eq!(reals(targets), [ALICE, BOB]);

    let Some(Event::Message {
        targets,
        nick,
        message,
    }) = &outputs[4].event
    else {
        panic!("expected a message event");
    };
    assert_eq!(
        message.message.resolve().unwrap().stanza_type(),
        StanzaType::Message(MessageType::Groupchat)
    );
    assert_eq!(&**nick, "alice");
    assert_eq!(reals(targets), [ALICE, BOB, CAROL]);

    let Some(Event::Departed {
        leaver,
        targets,
        notify_leaver,
        ..
    }) = &outputs[5].event
    else {
        panic!("expected a departure");
    };
    assert!(*notify_leaver);
    assert_eq!(&*leaver.member.real, BOB);
    assert_eq!(
        reals(targets),
        [ALICE, CAROL],
        "the leaver is not in its own audience"
    );

    let Some(Event::Message { targets, .. }) = &outputs[6].event else {
        panic!("expected a message event");
    };
    assert_eq!(reals(targets), [ALICE, CAROL]);
}

#[test]
fn undeliverable_visit_is_removed_and_stale_number_is_ignored() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let stale = rig.room.visits[BOB].number;
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    let current = rig.room.visits[BOB].number;
    assert_ne!(stale, current);
    let before = rig.snapshot();

    for number in [stale, current + 1_000] {
        let ignored = rig.apply(undeliverable(BOB, number));
        assert_eq!(ignored.change, Change::None);
        assert!(ignored.output.event.is_none() && ignored.output.reply.is_none());
    }
    assert!(
        rig.apply(undeliverable(CAROL, current))
            .output
            .event
            .is_none()
    );
    assert_eq!(rig.snapshot(), before);

    let removed = rig.apply(undeliverable(BOB, current));
    assert_eq!(removed.change, Change::Removed);
    let Some(Event::Departed {
        leaver,
        notify_leaver,
        targets,
        ..
    }) = &removed.output.event
    else {
        panic!("expected a departure");
    };
    assert!(!notify_leaver, "an undeliverable visit is not told");
    assert_eq!(&*leaver.member.real, BOB);
    assert_eq!(reals(targets), [ALICE]);
    assert!(!rig.room.visits.contains_key(BOB));
    assert_invariants(&rig.room);
}

#[test]
fn absent_phase_answers_like_a_missing_entry() {
    let cases = || -> Vec<(Command<A>, Option<Reply>)> {
        vec![
            (presence(ALICE, "alice"), Some(Reply::NotJoined)),
            (leave(ALICE), None),
            (owner(ALICE, OwnerRequest::Get), Some(Reply::ItemNotFound)),
            (unlock(ALICE), Some(Reply::ItemNotFound)),
            (
                owner(ALICE, OwnerRequest::Submit(None)),
                Some(Reply::ItemNotFound),
            ),
            (
                owner(ALICE, OwnerRequest::Cancel),
                Some(Reply::ItemNotFound),
            ),
            (chat(ALICE), Some(Reply::ItemNotFound)),
            (private(ALICE, "alice"), Some(Reply::ItemNotFound)),
            (info(ALICE, InfoTarget::Room), Some(Reply::ItemNotFound)),
            (forward(ALICE, "alice"), Some(Reply::ItemNotFound)),
            (undeliverable(ALICE, 0), None),
            (bounced(ALICE), None),
        ]
    };
    let world = World::new(64, 8);
    for ((command, expected), (missing, _)) in cases().into_iter().zip(cases()) {
        assert_eq!(missing.kind.missing_reply(), expected);
        let mut rig = Rig::new();
        let before = rig.snapshot();
        let outcome = rig.apply(command);
        assert_eq!(outcome.output.reply, expected);
        assert!(outcome.output.event.is_none());
        assert_eq!(rig.snapshot(), before);
        assert_eq!(rig.room.phase, Phase::Absent);

        let Err(refused) = world.send(missing) else {
            panic!("a missing room accepted a non-creating command");
        };
        assert_eq!(refused.refusal, Refusal::Absent);
    }
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert_eq!(world.outbound.detached.get(), 0);
}

#[test]
fn info_is_answered_by_phase_and_requester() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(info(BOB, InfoTarget::Room)),
        Some(Reply::ItemNotFound)
    );
    assert_eq!(
        rig.reply(info(ALICE, InfoTarget::Room)),
        Some(Reply::RoomInfo(RoomConfig::default().info(1)))
    );
    rig.apply(unlock(ALICE));
    assert_eq!(
        rig.reply(info(BOB, InfoTarget::Room)),
        Some(Reply::RoomInfo(RoomConfig::default().info(1)))
    );
    assert_eq!(
        rig.reply(info(BOB, InfoTarget::RoomItems)),
        Some(Reply::RoomItems)
    );
}

#[test]
fn forward_checks_phase_then_occupancy_then_the_nick() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(forward(ALICE, "alice")),
        Some(Reply::ItemNotFound)
    );
    rig.apply(unlock(ALICE));
    rig.apply(join(BOB, "bob"));
    assert_eq!(rig.reply(forward(CAROL, "bob")), Some(Reply::BadRequest));
    assert_eq!(rig.reply(forward(CAROL, "ghost")), Some(Reply::BadRequest));
    assert_eq!(
        rig.reply(forward(ALICE, "ghost")),
        Some(Reply::ItemNotFound)
    );
    assert!(rig.pending.lock().requesters().is_empty());

    let forwarded = rig.apply(forward(ALICE, "bob"));
    let Some(Event::Forward { from_nick, to, .. }) = &forwarded.output.event else {
        panic!("expected a forwarded request");
    };
    assert_eq!((&**from_nick, &*to.real), ("alice", BOB));
    assert_eq!(rig.pending.lock().requesters(), [ALICE]);
}

#[test]
fn an_ended_visit_fails_requests_to_it_and_forgets_its_own() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(forward_as(ALICE, "bob", 1));
    rig.apply(forward_as(BOB, "carol", 2));
    rig.apply(forward_as(CAROL, "alice", 3));
    rig.apply(forward_as(BOB, "bob", 4));

    let left = rig.apply(leave(BOB));
    let Some(lapsed) = left.output.lapsed else {
        panic!("expected lapsed requests");
    };
    assert_eq!(lapsed.cause, Lapse::Withdrawn);
    let requesters: Vec<&str> = lapsed
        .entries
        .iter()
        .map(|entry| &*entry.requester)
        .collect();
    assert_eq!(requesters, [ALICE]);
    assert_eq!(rig.pending.lock().requesters(), [CAROL]);

    rig.apply(leave(CAROL));
    rig.apply(leave(ALICE));
    assert!(rig.room.is_vacant());
    assert!(rig.pending.lock().requesters().is_empty());
}

#[test]
fn groupchat_needs_an_open_room_and_a_visit() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(chat(ALICE)), Some(Reply::ItemNotFound));
    rig.apply(unlock(ALICE));
    assert_eq!(rig.reply(chat(BOB)), Some(Reply::NotAcceptable));

    let message = rig.apply(chat(ALICE));
    assert!(message.output.reply.is_none());
    assert!(matches!(message.output.event, Some(Event::Message { .. })));
}

#[test]
fn leave_without_a_visit_is_ignored_and_status_is_passed_on() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let before = rig.snapshot();
    let ignored = rig.apply(leave(CAROL));
    assert!(ignored.output.event.is_none() && ignored.output.reply.is_none());
    assert_eq!(rig.snapshot(), before);

    let left = rig.apply(command(
        BOB,
        CommandKind::Leave {
            status: Some("gone".into()),
        },
    ));
    assert_eq!(left.change, Change::Left);
    let Some(Event::Departed { status, .. }) = &left.output.event else {
        panic!("expected a departure");
    };
    assert_eq!(status.as_deref(), Some("gone"));
}

#[test]
fn visit_numbers_are_never_reused_across_actors() {
    let world = World::new(64, 8);
    let mut numbers = Vec::new();
    for room in ["one", "two", "one", "two"] {
        world.send_to(room, join(ALICE, "alice")).unwrap();
        world.step();
        numbers.push(joined(&world.outputs()[0]).0.visit);
        world.send_to(room, leave(ALICE)).unwrap();
        world.step();
        world.outputs();
    }
    assert!(
        numbers.windows(2).all(|pair| pair[0] < pair[1]),
        "numbers {numbers:?} must be strictly increasing"
    );
    assert_eq!(world.outbound.detached.get(), 4);
}

#[test]
fn i1_one_entry_and_one_actor_per_room_id() {
    let world = World::new(64, 8);
    for (real, nick) in [(ALICE, "alice"), (BOB, "bob"), (CAROL, "carol")] {
        world.send(join(real, nick)).unwrap();
    }
    assert_eq!(world.registry.entries(), 1);
    assert_eq!(world.registry.queued(ROOM), Some(3));
    assert_eq!(world.outbound.detached.get(), 1);
    world.step();
    assert_eq!(world.outbound.live(), 1);

    world.send_to("other", join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.entries(), 2);
    assert_eq!(world.outbound.detached.get(), 2);
}

#[test]
fn i2_phase_is_not_absent_exactly_when_visits_exist_or_the_room_is_persistent() {
    walk(|room, _| {
        assert_eq!(
            room.phase != Phase::Absent,
            !room.visits.is_empty() || room.kept.config.persistent
        );
    });
}

#[test]
fn i3_owner_affiliation_is_written_by_the_creating_join_or_restored_from_a_record() {
    let mut previous: Vec<(Box<str>, Affiliation)> = Vec::new();
    let mut rig = Rig::new();
    let mut rng = Lcg(7);
    for _ in 0..2_000 {
        let outcome = rig.apply(random_command(&mut rng));
        let slept = rig.sleep_and_wake();
        assert_eq!(
            slept,
            rig.room.kept.config.persistent && rig.room.is_vacant(),
            "only a persistent room without visits sleeps"
        );
        let current = rig.room.kept.affiliations.entries();
        if current != previous {
            let reset = current.is_empty();
            assert!(
                outcome.change == Change::Created || reset,
                "affiliations changed on {:?}",
                outcome.change
            );
            if outcome.change == Change::Created {
                assert_eq!(current.len(), 1);
                let (bare, _) = &current[0];
                let (joiner, created, _, _) = joined(&outcome.output);
                assert!(created);
                assert_eq!(&**bare, bare_jid(&joiner.member.real));
            }
        }
        previous = current;
    }
}

#[test]
fn i4_locked_room_visits_belong_to_the_owner() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(ALICE_PHONE, "phone"));
    rig.apply(join(CAROL, "carol"));
    assert_eq!(rig.room.phase, Phase::Locked);
    assert_eq!(rig.room.visits.len(), 2);
    assert!(
        rig.room
            .visits
            .keys()
            .all(|real| bare_jid(real) == "alice@localhost")
    );
    assert_invariants(&rig.room);
}

#[test]
fn i5_nicks_and_visits_are_in_bijection() {
    walk(|room, _| assert_invariants(room));
}

#[test]
fn i6_apply_and_delivery_share_one_actor_step() {
    let world = World::new(64, 8);
    world.render.stanzas.store(2, Ordering::Relaxed);
    for command in [join(ALICE, "alice"), unlock(ALICE), join(BOB, "bob")] {
        world.send(command).unwrap();
        world.outbound.poll();
        assert_eq!(world.registry.queued(ROOM), Some(0));
        assert_eq!(
            world.sender.take().len(),
            2,
            "the command's stanzas were sent in the poll that applied it"
        );
    }
    assert_eq!(world.outbound.live(), 1);
}

#[test]
fn actor_yields_to_the_runtime_after_a_batch_of_sends() {
    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    for _ in 0..YIELD_EVERY {
        world.send(chat(ALICE)).unwrap();
    }
    world.outbound.poll();
    assert_eq!(
        world.registry.queued(ROOM),
        Some(0),
        "commands without stanzas never yield"
    );

    world
        .render
        .stanzas
        .store(YIELD_EVERY + 1, Ordering::Relaxed);
    world.send(chat(ALICE)).unwrap();
    world.send(chat(ALICE)).unwrap();
    world.outbound.poll();
    assert_eq!(world.sender.take().len(), YIELD_EVERY);
    assert_eq!(world.registry.queued(ROOM), Some(1));
    world.outbound.poll();
    assert_eq!(
        world.sender.take().len(),
        YIELD_EVERY,
        "the rest of the first output, then the second until the next yield"
    );
    world.outbound.poll();
    assert_eq!(world.sender.take().len(), 2);
    assert_eq!(world.registry.queued(ROOM), Some(0));
}

#[test]
fn i7_no_lock_is_held_while_waiting_and_exit_follows_an_empty_mailbox() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(BOB)));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    assert!(deliver.as_mut().poll(&mut context).is_pending());
    assert!(world.registry.is_unlocked(ROOM));
    world.step();
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    world.step();
    assert_eq!(world.registry.entries(), 0);
    world.outputs();

    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    let registry = Arc::clone(&world.registry);
    let late_join = join(BOB, "bob");
    *world.render.hook.lock() = Some(Box::new(move || {
        let outbound = TestOutbound::new(None);
        assert!(
            registry
                .enqueue(ROOM, late_join, &outbound, &unused_store)
                .is_ok()
        );
    }));
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert_eq!(
        world.outbound.live(),
        1,
        "a join queued after the last leave was applied keeps the actor"
    );
    assert_eq!(world.outbound.detached.get(), 1);
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 3);
    assert!(joined(&outputs[2]).1);

    let world = World::new(64, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(leave(ALICE)).unwrap();
    let barrier = Barrier::new(2);
    let late_join = join(BOB, "bob");
    std::thread::scope(|scope| {
        let (registry, barrier) = (&world.registry, &barrier);
        scope.spawn(move || {
            let shard = registry.lock(ROOM);
            barrier.wait();
            let Some(Entry::Running(mailbox)) = shard.get(ROOM) else {
                panic!("the room has no running actor");
            };
            assert!(mailbox.sender.try_send(late_join).is_ok());
        });
        barrier.wait();
        world.step();
    });
    assert_eq!(
        world.outbound.live(),
        1,
        "the actor waited for the lock and saw the join queued under it"
    );
    assert_eq!(world.registry.entries(), 1);
    world.step();
    assert_eq!(world.outputs().len(), 3);
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn creator_quota_refuses_one_creator_and_admits_another() {
    let world = World::new(16, 8);
    world.send_to("one", join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send_to("two", join(ALICE_PHONE, "phone")) else {
        panic!("a creator exceeded its room quota");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.detached.get(), 1);
    world.send_to("two", join(BOB, "bob")).unwrap();

    let first = "x@remote.example/a";
    let second = "y@remote.example/b";
    world.send_to("three", join(first, "x")).unwrap();
    let Err(refused) = world.send_to("four", join(second, "y")) else {
        panic!("a remote domain exceeded its room quota through another account");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    world
        .send_to("five", join("z@other.example/c", "z"))
        .unwrap();
    assert_eq!(world.registry.rooms(), 4);
}

#[test]
fn creator_quota_is_released_on_room_exit() {
    let world = World::new(16, 8);
    world.send_to("one", join(ALICE, "alice")).unwrap();
    world.step();
    assert!(world.send_to("two", join(ALICE, "alice")).is_err());
    world.send_to("one", leave(ALICE)).unwrap();
    world.step();
    world.send_to("two", join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn creator_quota_is_released_on_actor_death() {
    let world = World::new(16, 8);
    world.send_to("one", join(ALICE, "alice")).unwrap();
    world.step();
    assert!(world.send_to("two", join(ALICE, "alice")).is_err());
    world.outbound.kill();
    world.send_to("two", join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.rooms(), 1);
}

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % bound
    }
}

fn random_command(rng: &mut Lcg) -> Command<A> {
    const JIDS: [&str; 6] = [
        ALICE,
        ALICE_PHONE,
        BOB,
        CAROL,
        "carol@localhost/phone",
        "dave@localhost/desk",
    ];
    const NICKS: [&str; 4] = ["a", "b", "c", "d"];
    const PAYLOADS: [(&str, i8); 3] = [(KEPT, 0), (AWAY, 0), ("<priority>1</priority>", 1)];
    let real = JIDS[rng.below(6) as usize];
    let nick = NICKS[rng.below(4) as usize];
    let (payload, priority) = PAYLOADS[rng.below(3) as usize];
    match rng.below(14) {
        0..=3 => join_ranked(real, nick, payload, priority),
        4 | 5 => leave(real),
        6 | 7 => update_ranked(real, nick, payload, priority),
        12 => roles(real, &[(nick, None)]),
        8 => update(real, " ", payload),
        11 => private(real, nick),
        9 => owner(
            real,
            [
                OwnerRequest::Get,
                OwnerRequest::Submit(Some(Submission::default())),
                OwnerRequest::Submit(None),
                OwnerRequest::Cancel,
                OwnerRequest::Submit(Some(public(true))),
                OwnerRequest::Submit(Some(Submission {
                    name: Some("A Dark Cave".into()),
                    ..public(false)
                })),
                OwnerRequest::Destroy {
                    alternate: None,
                    reason: None,
                },
                OwnerRequest::Submit(Some(persistence(true))),
                OwnerRequest::Submit(Some(persistence(false))),
                OwnerRequest::Destroy {
                    alternate: None,
                    reason: None,
                },
            ][rng.below(10) as usize]
                .clone(),
        ),
        10 => undeliverable(real, rng.below(40)),
        _ => chat(real),
    }
}

fn walk(check: impl Fn(&Room, &Outcome<A>)) {
    let mut rig = Rig::with(3);
    let mut rng = Lcg(7);
    let mut last_issued = 0;
    let (mut updates, mut renames, mut renaming_joins, mut moves) = (0, 0, 0, 0);
    let (mut listed, mut destroyed, mut slept) = (0, 0, 0);
    for _ in 0..4_000 {
        let outcome = rig.apply(random_command(&mut rng));
        check(&rig.room, &outcome);
        assert_invariants(&rig.room);
        if rig.sleep_and_wake() {
            slept += 1;
            assert_invariants(&rig.room);
        }
        listed += usize::from(rig.room.is_listed());
        destroyed += usize::from(outcome.change == Change::Destroyed);
        let issued = rig.numbers.issued();
        assert!(issued >= last_issued);
        last_issued = issued;
        match (outcome.change, &outcome.output.event) {
            (Change::Updated, _) => updates += 1,
            (Change::Renamed, Some(Event::Renamed { welcome, .. })) => {
                renames += 1;
                renaming_joins += usize::from(welcome.is_some());
            }
            (Change::Renamed, Some(Event::Moved { .. })) => moves += 1,
            _ => {}
        }
    }
    assert!(
        moves > 20,
        "the walk must move sessions between occupants: {moves}"
    );
    assert!(last_issued > 50, "the walk must exercise many joins");
    assert!(
        updates > 50 && renames > 50 && renaming_joins > 20,
        "the walk must exercise presence and nick changes: {updates} {renames} {renaming_joins}"
    );
    assert!(
        listed > 50 && destroyed > 10,
        "the walk must list and destroy rooms: {listed} {destroyed}"
    );
    assert!(
        slept > 10,
        "the walk must keep empty persistent rooms: {slept}"
    );
}

#[test]
fn reply_carries_the_senders_visit_number_from_before_the_command() {
    let mut rig = Rig::new();
    let alice = rig.apply(join(ALICE, "alice"));
    assert_eq!(alice.output.visit, None, "a join starts the visit");
    let alice_visit = rig.room.visits[ALICE].number;

    let refused = rig.apply(presence(ALICE, " "));
    assert_eq!(refused.output.reply, Some(Reply::JidMalformed));
    assert_eq!(refused.output.visit, Some(alice_visit));

    let stranger = rig.apply(presence(BOB, "bob"));
    assert_eq!(stranger.output.reply, Some(Reply::NotJoined));
    assert_eq!(stranger.output.visit, None);

    let cancelled = rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(cancelled.output.reply, Some(Reply::Done));
    assert_eq!(cancelled.output.visit, Some(alice_visit));
    assert!(rig.room.visits.is_empty());
}

#[test]
fn only_the_last_leave_from_a_locked_room_flags_destruction() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(ALICE_PHONE, "phone"));
    let destroyed = |outcome: &Outcome<A>| match &outcome.output.event {
        Some(Event::Departed { destroyed, .. }) => *destroyed,
        _ => panic!("expected a departure"),
    };
    assert!(!destroyed(&rig.apply(leave(ALICE_PHONE))));
    assert!(destroyed(&rig.apply(leave(ALICE))));

    rig.apply(join(ALICE, "alice"));
    rig.apply(unlock(ALICE));
    assert!(!destroyed(&rig.apply(leave(ALICE))));
}

const WITCH: &str = "witch@remote.example/broom";
const HAG: &str = "hag@remote.example/cauldron";
const IMP: &str = "imp@remote.example/pit";
const HECATE: &str = "hecate@other.example/torch";

fn join_from(real: &str, nick: &str, remote: bool) -> Command<A> {
    let kind = CommandKind::Join {
        history: HistoryRequest::default(),
        nick: nick.into(),
        presence: "<presence/>".into(),
        priority: 0,
        remote,
        password: None,
    };
    command(real, kind)
}

fn was_admitted(outcome: &Outcome<A>) -> bool {
    matches!(outcome.output.event, Some(Event::Joined { .. }))
}

fn account_of(real: &str) -> &str {
    bare_jid(real)
}

fn domain_of(real: &str) -> &str {
    account_of(real)
        .split_once('@')
        .map_or(account_of(real), |(_, domain)| domain)
}

fn held(rig: &Rig, real: &str) -> (usize, usize) {
    rig.visitors.held(account_of(real), domain_of(real))
}

fn budgets(room: usize, service: usize) -> QueueBudgets {
    QueueBudgets { room, service }
}

fn pair() -> (Arc<QueueBytes>, Arc<QueueBytes>) {
    (Arc::default(), Arc::default())
}

#[test]
fn charge_is_released_once_on_drop() {
    let (room, service) = pair();
    let charge = Charge::try_new(60, &room, &service, budgets(100, 100)).unwrap();
    assert_eq!((room.get(), service.get()), (60, 60));
    drop(charge);
    assert_eq!((room.get(), service.get()), (0, 0));
}

#[test]
fn a_charge_over_either_budget_is_refused_and_changes_nothing() {
    let (room, service) = pair();
    let first = Charge::try_new(60, &room, &service, budgets(100, 100)).unwrap();
    let other_room = Arc::<QueueBytes>::default();

    assert!(Charge::try_new(50, &other_room, &service, budgets(100, 100)).is_none());
    assert_eq!(
        (other_room.get(), service.get()),
        (0, 60),
        "a refused domain charge returns the room charge"
    );
    assert!(Charge::try_new(50, &room, &service, budgets(100, 1_000)).is_none());
    assert_eq!((room.get(), service.get()), (60, 60));
    assert!(Charge::try_new(40, &room, &service, budgets(100, 100)).is_some());
    drop(first);
    assert_eq!((room.get(), service.get()), (0, 0));
}

#[test]
fn a_forced_charge_may_pass_its_budget_and_blocks_later_charges() {
    let (room, service) = pair();
    let forced = Charge::forced(150, &room, &service);
    assert_eq!((room.get(), service.get()), (150, 150));
    assert!(Charge::try_new(1, &room, &service, budgets(100, 1_000)).is_none());
    drop(forced);
    assert_eq!((room.get(), service.get()), (0, 0));
    assert!(Charge::try_new(100, &room, &service, budgets(100, 100)).is_some());
}

#[test]
fn a_command_costs_its_fixed_bytes_its_request_and_its_strings() {
    let request = Request {
        id: Some("id1".into()),
        kind: RequestKind::Presence { echo_muc: false },
        nick: Some("nick".into()),
        real: ALICE.into(),
        lang: Some("en".into()),
    };
    let leave = Command {
        request: Some(request),
        ..command(
            ALICE,
            CommandKind::Leave {
                status: Some("bye".into()),
            },
        )
    };
    assert_eq!(
        leave.queued_bytes(),
        COMMAND_BYTES + 3 + 4 + ALICE.len() + 2 + ALICE.len() + 3
    );

    let report = undeliverable(ALICE, 7);
    assert_eq!(report.queued_bytes(), COMMAND_BYTES + ALICE.len());

    let report = bounced(ALICE);
    assert_eq!(report.queued_bytes(), COMMAND_BYTES + ALICE.len());

    let kick = command(
        ALICE,
        CommandKind::Roles(vec![
            RoleItem {
                reason: Some("cullion".into()),
                ..role_item("pistol", None)
            },
            role_item("nym", Some(Role::Visitor)),
        ]),
    );
    let item = size_of::<RoleItem>();
    assert_eq!(
        kick.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + item + 6 + 7 + item + 3
    );

    let list = |position| {
        let kind = CommandKind::RoleList {
            role: Role::Participant,
            page: PageRequest {
                paged: true,
                max: 2,
                position,
                budget: 9_000,
            },
        };
        command(ALICE, kind)
    };
    for (position, uid) in [
        (PagePosition::After("Guildenstern".into()), 12),
        (PagePosition::Before("Polo".into()), 4),
        (PagePosition::Index(3), 0),
        (PagePosition::End, 0),
    ] {
        assert_eq!(
            list(position).queued_bytes(),
            COMMAND_BYTES + ALICE.len() + uid
        );
    }

    let groupchat = chat(ALICE);
    let CommandKind::Groupchat { message, .. } = &groupchat.kind else {
        unreachable!();
    };
    let reserved = message.reserved_bytes();
    assert_eq!(
        groupchat.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + reserved
    );

    let subject = change_subject(ALICE, "<retained/>");
    assert_eq!(
        subject.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "<retained/>".len() + reserved
    );

    let kept = kept(ALICE, "<retained/>");
    assert_eq!(
        kept.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + reserved + "<retained/>".len()
    );

    let private = private(ALICE, "bob");
    assert_eq!(
        private.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "bob".len() + reserved
    );

    let join = join_giving(ALICE, "bob", "cauldronburn");
    assert_eq!(
        join.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "bob".len() + KEPT.len() + "cauldronburn".len()
    );

    let configure = submit(ALICE, protect("cauldronburn"));
    assert_eq!(
        configure.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "cauldronburn".len()
    );

    let describe = submit(
        ALICE,
        Submission {
            name: Some("A Dark Cave".into()),
            description: Some("Witches".into()),
            lang: Some("en".into()),
            ..protect("cauldronburn")
        },
    );
    assert_eq!(
        describe.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "A Dark CaveWitchesencauldronburn".len()
    );

    let destroy = destroy(
        ALICE,
        Some("coven@chat.shakespeare.lit"),
        Some("Macbeth doth come."),
    );
    assert_eq!(
        destroy.queued_bytes(),
        COMMAND_BYTES
            + ALICE.len()
            + "coven@chat.shakespeare.lit".len()
            + "Macbeth doth come.".len()
    );
}

#[test]
fn a_refusal_after_the_room_charge_returns_it() {
    let first = join(ALICE, "alice").queued_bytes();
    let second = join(BOB, "bob").queued_bytes();
    let world = World::with_budgets(8, 8, budgets(1 << 20, first + second));
    world.send_to("one", join(ALICE, "alice")).unwrap();
    world.send_to("two", join(BOB, "bob")).unwrap();
    assert_eq!(world.registry.service_queued_bytes(), first + second);

    let Err(refused) = world.send_to("one", presence(ALICE, "alice")) else {
        panic!("a full conference domain accepted a command");
    };
    assert_eq!(refused.refusal, Refusal::Full);
    assert!(refused.command.charge.is_none());
    assert_eq!(world.registry.queued_bytes("one"), Some(first));
    assert_eq!(world.registry.queued_bytes("two"), Some(second));
    assert_eq!(world.registry.service_queued_bytes(), first + second);
    assert_eq!(world.registry.queued("one"), Some(1));
}

#[test]
fn a_creating_join_over_the_domain_budget_creates_nothing() {
    let world = World::with_budgets(8, 8, budgets(1 << 20, 1));
    let Err(refused) = world.send(join(ALICE, "alice")) else {
        panic!("a full conference domain created a room");
    };
    assert_eq!(refused.refusal, Refusal::Full);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert_eq!(world.outbound.detached.get(), 0);
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn the_creating_join_is_charged_to_its_room() {
    let world = World::new(8, 8);
    let cost = join(ALICE, "alice").queued_bytes();
    world.send(join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(cost));
    assert_eq!(world.registry.service_queued_bytes(), cost);
    world.step();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn leaves_are_charged_when_the_room_budget_is_full() {
    let cost = join(ALICE, "alice").queued_bytes();
    let world = World::with_budgets(8, 8, budgets(cost, 1 << 20));
    world.send(join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send(presence(ALICE, "alice")) else {
        panic!("a full room accepted a refusable command");
    };
    assert_eq!(refused.refusal, Refusal::Full);

    let mut context = Context::from_waker(Waker::noop());
    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    assert!(
        world.registry.queued_bytes(ROOM).unwrap() > cost,
        "a reliable command is charged beyond the budget"
    );
    world.step();
    assert_eq!(world.registry.entries(), 0);
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn a_closed_mailbox_releases_a_delivered_command() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.outbound.kill();

    let mut context = Context::from_waker(Waker::noop());
    let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(ALICE)));
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn census_skips_a_room_whose_actor_died() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!(world.registry.census(None, NonZeroUsize::MIN).len(), 1);

    world.outbound.kill();
    assert_eq!(world.registry.census(None, NonZeroUsize::MIN), []);
}

#[test]
fn a_cancelled_deliver_returns_its_charge() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, leave(BOB)));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    let (room, service) = (
        world.registry.queued_bytes(ROOM).unwrap(),
        world.registry.service_queued_bytes(),
    );

    let command = leave(ALICE);
    let cost = command.queued_bytes();
    let mut deliver = Box::pin(world.registry.deliver(ROOM, command));
    assert!(deliver.as_mut().poll(&mut context).is_pending());
    assert_eq!(world.registry.queued_bytes(ROOM), Some(room + cost));
    assert_eq!(world.registry.service_queued_bytes(), service + cost);

    drop(deliver);
    assert_eq!(world.registry.queued_bytes(ROOM), Some(room));
    assert_eq!(world.registry.service_queued_bytes(), service);
}

#[test]
fn a_dead_actor_releases_what_its_mailbox_still_holds() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    for _ in 0..3 {
        world.send(presence(ALICE, "alice")).unwrap();
    }
    assert!(world.registry.service_queued_bytes() > 0);

    world.outbound.kill();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn a_groupchat_stays_charged_until_its_output_drops() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(chat(ALICE)).unwrap();
    world.step();
    assert!(
        world.registry.service_queued_bytes() > 0,
        "the rendered output keeps the payload charged"
    );
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);
    assert!(world.registry.service_queued_bytes() > 0);

    world.outputs();
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn every_charge_returns_after_every_room_is_destroyed() {
    let world = World::new(8, 8);
    for (room, real, nick) in [
        ("a", ALICE, "alice"),
        ("b", BOB, "bob"),
        ("c", CAROL, "carol"),
    ] {
        world.send_to(room, join(real, nick)).unwrap();
        world.send_to(room, unlock(real)).unwrap();
        world.send_to(room, chat(real)).unwrap();
        world.send_to(room, presence(real, nick)).unwrap();
        world.send_to(room, info(real, InfoTarget::Room)).unwrap();
    }
    for room in ["a", "b"] {
        let leaver = if room == "a" { ALICE } else { BOB };
        let mut context = Context::from_waker(Waker::noop());
        let mut deliver = Box::pin(world.registry.deliver(room, leave(leaver)));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    world.send_to("c", leave(CAROL)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);
    world.outputs();
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn an_account_at_its_visit_cap_is_refused_and_keeps_its_visits() {
    let mut rig = Rig::with_visitors(256, 2, 100);
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(ALICE_PHONE, "phone"));
    let before = rig.snapshot();

    let refused = rig.apply(join("alice@localhost/tablet", "tablet"));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(
        rig.snapshot(),
        before,
        "visits and visit numbers are unchanged"
    );
    assert_eq!(held(&rig, ALICE), (2, 0));
    assert_invariants(&rig.room);

    let other = rig.apply(join("bob@localhost/desk", "bob"));
    assert_eq!(
        other.output.reply,
        Some(Reply::ItemNotFound),
        "a locked room"
    );
    assert_eq!(held(&rig, BOB), (0, 0));
}

#[test]
fn a_remote_domain_at_its_visit_cap_is_refused() {
    let mut rig = Rig::with_visitors(256, 100, 2);
    rig.open_room();
    assert!(was_admitted(&rig.apply(join_from(WITCH, "witch", true))));
    assert!(was_admitted(&rig.apply(join_from(HAG, "hag", true))));
    let before = rig.snapshot();

    let refused = rig.apply(join_from(IMP, "imp", true));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(rig.snapshot(), before);
    assert_eq!(held(&rig, IMP), (0, 2));

    assert!(was_admitted(&rig.apply(join_from(HECATE, "hecate", true))));
    assert_eq!(held(&rig, HECATE), (1, 1));
    assert_invariants(&rig.room);
}

#[test]
fn local_accounts_are_not_counted_per_domain() {
    let mut rig = Rig::with_visitors(256, 100, 2);
    rig.open_room();
    for (real, nick) in [
        (BOB, "bob"),
        (CAROL, "carol"),
        ("dave@localhost/desk", "dave"),
    ] {
        assert!(
            was_admitted(&rig.apply(join_from(real, nick, false))),
            "{real}"
        );
    }
    assert_eq!(held(&rig, BOB), (1, 0));
    assert_eq!(rig.visitors.held("localhost", "localhost"), (0, 0));
    assert_invariants(&rig.room);
}

#[test]
fn a_visit_cap_slot_returns_when_the_visit_ends() {
    let mut rig = Rig::with_visitors(256, 1, 1);
    rig.open_room();
    let outcome = rig.apply(join_from(WITCH, "witch", true));
    assert_eq!(held(&rig, WITCH), (1, 1));
    rig.apply(leave(WITCH));
    assert_eq!(held(&rig, WITCH), (0, 0));
    assert_invariants(&rig.room);

    let outcome_again = rig.apply(join_from(WITCH, "witch", true));
    assert!(was_admitted(&outcome_again));
    let visit = joined(&outcome_again.output).0.visit;
    assert_ne!(visit, joined(&outcome.output).0.visit);
    rig.apply(undeliverable(WITCH, visit));
    assert_eq!(held(&rig, WITCH), (0, 0));
    assert!(was_admitted(&rig.apply(join_from(WITCH, "witch", true))));
    assert_invariants(&rig.room);
}

#[test]
fn cancelling_a_locked_room_returns_its_visit_cap_slots() {
    let mut rig = Rig::with_visitors(256, 4, 4);
    rig.apply(join_from(WITCH, "witch", true));
    rig.apply(join_from("witch@remote.example/second", "second", true));
    assert_eq!(held(&rig, WITCH), (2, 2));

    let cancelled = rig.apply(owner(WITCH, OwnerRequest::Cancel));
    assert_eq!(cancelled.change, Change::Cancelled);
    assert_eq!(held(&rig, WITCH), (0, 0));
    assert!(rig.visitors.is_empty());
    assert_invariants(&rig.room);
}

#[test]
fn dropping_a_room_returns_its_visit_cap_slots() {
    let mut rig = Rig::with_visitors(256, 4, 4);
    rig.open_room();
    rig.apply(join_from(WITCH, "witch", true));
    rig.apply(join_from(BOB, "bob", false));
    assert_eq!(held(&rig, WITCH), (1, 1));

    let Rig { room, visitors, .. } = rig;
    drop(room);
    assert!(visitors.is_empty());
}

#[test]
fn a_resync_is_not_refused_at_the_cap() {
    let mut rig = Rig::with_visitors(256, 1, 1);
    rig.open_room();
    assert!(was_admitted(&rig.apply(join_from(WITCH, "witch", true))));
    assert_eq!(held(&rig, WITCH), (1, 1));

    let resync = rig.apply(join_from(WITCH, "witch", true));
    assert!(matches!(resync.output.event, Some(Event::Resynced { .. })));
    assert_eq!(resync.output.reply, None);
    assert_eq!(held(&rig, WITCH), (1, 1));

    let refused = rig.apply(join_from(HAG, "hag", true));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_invariants(&rig.room);
}

#[test]
fn a_killed_actor_returns_its_visit_cap_slots() {
    let world = World::new(8, 8);
    world.send(join_from(WITCH, "witch", true)).unwrap();
    world.step();
    let held = || {
        world
            .registry
            .visits_held("witch@remote.example", "remote.example")
    };
    assert_eq!(held(), (1, 1));

    world.outbound.kill();
    assert_eq!(held(), (0, 0));
}

#[test]
fn visitor_holds_are_all_or_nothing_and_leave_no_entry_at_zero() {
    let visitors = Arc::new(Visitors::new(2, 1, Arc::default()));
    let witch = visitors.acquire(&Arc::from(WITCH), true).unwrap();
    assert!(visitors.acquire(&Arc::from(HAG), true).is_none());
    assert_eq!(
        visitors.held("hag@remote.example", "remote.example"),
        (0, 1)
    );

    let second = visitors
        .acquire(&Arc::from("witch@remote.example/second"), false)
        .unwrap();
    assert!(
        visitors
            .acquire(&Arc::from("witch@remote.example/third"), false)
            .is_none()
    );
    assert_eq!(
        visitors.held("witch@remote.example", "remote.example"),
        (2, 1),
        "a refused account leaves the domain count alone"
    );
    drop(witch);
    drop(second);
    assert!(visitors.is_empty());
}

#[test]
fn a_server_jid_counts_once_toward_its_domain() {
    let visitors = Arc::new(Visitors::new(4, 4, Arc::default()));
    let hold = visitors
        .acquire(&Arc::from("remote.example/relay"), true)
        .unwrap();
    assert_eq!(visitors.held("remote.example", "remote.example"), (1, 1));
    drop(hold);
    assert!(visitors.is_empty());
}

#[test]
fn participant_may_change_the_subject_when_changesubject_is_set() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let refused = rig.apply(change_subject(BOB, "<first/>"));
    assert_eq!(refused.output.reply, Some(Reply::Forbidden));
    assert!(refused.output.event.is_none());
    assert!(rig.room.kept.subject.is_none());

    rig.room.kept.config.changesubject = true;
    rig.wall = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    let changed = rig.apply(change_subject(BOB, "<first/>"));
    assert_eq!(changed.change, Change::Subject);
    assert!(changed.output.reply.is_none());
    let Some(Event::Message { nick, targets, .. }) = &changed.output.event else {
        panic!("expected the reflection");
    };
    assert_eq!(&**nick, "bob");
    assert_eq!(reals(targets), [ALICE, BOB], "the changer is reflected too");
    let expected = Subject {
        xml: "<first/>".into(),
        nick: "bob".into(),
        stamp: rig.wall,
    };
    assert_eq!(rig.room.kept.subject.as_deref(), Some(&expected));
}

#[test]
fn stored_subject_keeps_the_changers_nick_and_time_after_a_rename_and_a_leave() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let changed_at = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    rig.wall = changed_at;
    rig.apply(change_subject(ALICE, "<first/>"));
    rig.wall = changed_at + Duration::from_secs(60);
    rig.apply(presence(ALICE, "hecate"));
    rig.apply(leave(ALICE));

    let carol = rig.apply(join(CAROL, "carol"));
    let Some(Event::Joined { view, .. }) = &carol.output.event else {
        panic!("expected a join");
    };
    let subject = view.subject.as_ref().expect("the stored subject");
    assert_eq!(
        (&*subject.xml, &*subject.nick, subject.stamp),
        ("<first/>", "alice", changed_at)
    );
}

#[test]
fn subject_and_settings_end_with_the_room() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.room.kept.config.changesubject = true;
    rig.apply(change_subject(ALICE, "<first/>"));
    rig.apply(leave(ALICE));
    assert_eq!(rig.room.phase, Phase::Absent);

    let created = rig.apply(join(BOB, "bob"));
    let Some(Event::Joined { view, .. }) = &created.output.event else {
        panic!("expected a join");
    };
    assert!(view.subject.is_none());
    assert!(rig.room.kept.subject.is_none());
    assert!(!rig.room.kept.config.changesubject);
}

#[test]
fn every_welcome_carries_the_stored_subject() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(change_subject(ALICE, "<first/>"));
    let stored = rig.room.kept.subject.clone();
    assert!(stored.is_some());

    let resync = rig.apply(join(BOB, "bob"));
    let Some(Event::Resynced { view, .. }) = &resync.output.event else {
        panic!("expected a resync");
    };
    assert_eq!(view.subject, stored);
    let renamed = rig.apply(join(BOB, "oldhag"));
    let Some(Event::Renamed {
        welcome: Some(view),
        ..
    }) = &renamed.output.event
    else {
        panic!("expected a rename with a welcome");
    };
    assert_eq!(view.subject, stored);
    let renamed = rig.apply(presence(BOB, "bob"));
    let Some(Event::Renamed { welcome: None, .. }) = &renamed.output.event else {
        panic!("a nick change without a join sends no welcome");
    };
}

const COPY_CHARS: usize = 100;

fn kept(real: &str, xml: &str) -> Command<A> {
    carrying(real, xml, None)
}

fn carrying(real: &str, xml: &str, carried: Option<SystemTime>) -> Command<A> {
    let kind = CommandKind::Groupchat {
        message: groupchat(),
        history: Some(HistoryCopy {
            xml: xml.into(),
            chars: COPY_CHARS,
            carried,
        }),
    };
    command(real, kind)
}

fn join_asking(real: &str, nick: &str, history: HistoryRequest) -> Command<A> {
    let kind = CommandKind::Join {
        nick: nick.into(),
        presence: KEPT.into(),
        priority: 0,
        remote: is_remote(real),
        history,
        password: None,
    };
    command(real, kind)
}

fn history_of(outcome: &Outcome<A>) -> Vec<&str> {
    let Some(
        Event::Joined { view, .. }
        | Event::Resynced { view, .. }
        | Event::Renamed {
            welcome: Some(view),
            ..
        },
    ) = &outcome.output.event
    else {
        panic!("expected a join, a resync or a rename with a welcome");
    };
    view.history.iter().map(|entry| &*entry.xml).collect()
}

fn kept_in(room: &Room) -> Vec<&str> {
    room.kept
        .history
        .entries()
        .map(|entry| &*entry.xml)
        .collect()
}

#[test]
fn history_respects_maxstanzas_seconds_and_since() {
    let mut rig = Rig::new();
    rig.open_room();
    let start = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    for (offset, xml) in [(0, "<m1/>"), (10, "<m2/>"), (20, "<m3/>"), (30, "<m4/>")] {
        rig.wall = start + Duration::from_secs(offset);
        rig.apply(kept(ALICE, xml));
    }
    rig.wall = start + Duration::from_secs(40);
    let since = |offset| Some(start + Duration::from_secs(offset));
    let all = HistoryRequest::default();

    for (request, expected) in [
        (all, &["<m1/>", "<m2/>", "<m3/>", "<m4/>"][..]),
        (
            HistoryRequest {
                maxstanzas: Some(2),
                ..all
            },
            &["<m3/>", "<m4/>"],
        ),
        (
            HistoryRequest {
                seconds: Some(20),
                ..all
            },
            &["<m3/>", "<m4/>"],
        ),
        (
            HistoryRequest {
                seconds: Some(19),
                ..all
            },
            &["<m4/>"],
        ),
        (
            HistoryRequest {
                since: since(10),
                ..all
            },
            &["<m2/>", "<m3/>", "<m4/>"],
        ),
        (
            HistoryRequest {
                since: since(11),
                ..all
            },
            &["<m3/>", "<m4/>"],
        ),
        (
            HistoryRequest {
                maxstanzas: Some(3),
                seconds: Some(25),
                since: since(5),
                maxchars: None,
            },
            &["<m3/>", "<m4/>"],
        ),
        (
            HistoryRequest {
                maxstanzas: Some(1),
                seconds: Some(25),
                since: since(5),
                maxchars: None,
            },
            &["<m4/>"],
        ),
    ] {
        let joined = rig.apply(join_asking(BOB, "bob", request));
        assert_eq!(history_of(&joined), expected, "{request:?}");
        rig.apply(leave(BOB));
    }
}

#[test]
fn maxchars_zero_sends_no_history() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(kept(ALICE, "<m1/>"));
    let nothing = HistoryRequest {
        maxchars: Some(0),
        ..HistoryRequest::default()
    };
    assert!(history_of(&rig.apply(join_asking(BOB, "bob", nothing))).is_empty());
    assert_eq!(history_of(&rig.apply(join(BOB, "bob"))), ["<m1/>"]);
}

#[test]
fn history_is_bounded_by_count_and_bytes() {
    let mut rig = Rig::new();
    rig.limits.max_history_messages = 3;
    rig.open_room();
    for xml in ["<m1/>", "<m2/>", "<m3/>", "<m4/>", "<m5/>"] {
        rig.apply(kept(ALICE, xml));
    }
    assert_eq!(kept_in(&rig.room), ["<m3/>", "<m4/>", "<m5/>"]);

    let large = |name: &str| format!("<{name}>{}</{name}>", "x".repeat(30_000));
    for name in ["a", "b", "c"] {
        rig.apply(kept(ALICE, &large(name)));
    }
    assert_eq!(kept_in(&rig.room), [large("b"), large("c")]);
    let held: usize = rig
        .room
        .kept
        .history
        .entries()
        .map(|entry| entry.xml.len() + entry.nick.len())
        .sum();
    assert_eq!(rig.room.kept.history.bytes(), held);
    assert!(held <= MAX_HISTORY_BYTES);
}

#[test]
fn an_entry_larger_than_the_room_keeps_leaves_history_alone() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(kept(ALICE, "<m1/>"));
    rig.apply(kept(ALICE, &"x".repeat(MAX_HISTORY_BYTES)));
    assert_eq!(kept_in(&rig.room), ["<m1/>"]);
}

#[test]
fn room_limit_caps_what_a_join_may_request() {
    let mut rig = Rig::new();
    rig.open_room();
    for xml in ["<m1/>", "<m2/>", "<m3/>", "<m4/>"] {
        rig.apply(kept(ALICE, xml));
    }
    rig.room.kept.config.maxhistoryfetch = Some(2);
    let ten = HistoryRequest {
        maxstanzas: Some(10),
        ..HistoryRequest::default()
    };
    assert_eq!(
        history_of(&rig.apply(join_asking(BOB, "bob", ten))),
        ["<m3/>", "<m4/>"]
    );
    rig.limits.max_history_messages = 1;
    assert_eq!(history_of(&rig.apply(join(BOB, "bob"))), ["<m4/>"]);
}

#[test]
fn resync_honors_history_like_a_first_join() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(kept(ALICE, "<m1/>"));
    rig.apply(kept(ALICE, "<m2/>"));
    let one = HistoryRequest {
        maxstanzas: Some(1),
        ..HistoryRequest::default()
    };

    assert_eq!(
        history_of(&rig.apply(join_asking(BOB, "bob", one))),
        ["<m2/>"]
    );
    assert_eq!(history_of(&rig.apply(join(BOB, "bob"))), ["<m1/>", "<m2/>"]);
    assert_eq!(
        history_of(&rig.apply(join_asking(BOB, "hag", one))),
        ["<m2/>"]
    );
    let renamed = rig.apply(presence(BOB, "bob"));
    assert!(
        matches!(
            renamed.output.event,
            Some(Event::Renamed { welcome: None, .. })
        ),
        "a nick change without a join sends no welcome"
    );
}

#[test]
fn history_keeps_the_senders_nick_and_the_time_of_the_reflection() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "a&b"));
    rig.apply(unlock(ALICE));
    let reflected_at = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    rig.wall = reflected_at;
    rig.apply(kept(ALICE, "<m1/>"));
    rig.wall = reflected_at + Duration::from_secs(60);
    rig.apply(presence(ALICE, "hecate"));

    let entry = rig.room.kept.history.entries().next().unwrap();
    assert_eq!(
        (&*entry.nick, entry.stamp, entry.chars),
        ("a&b", reflected_at, COPY_CHARS + "/a&amp;b".len())
    );
}

#[test]
fn only_an_owner_carries_an_earlier_time_into_history() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Admin)));
    let now = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    let second = Duration::from_secs(1);
    rig.wall = now;

    for (real, carried, expected) in [
        (ALICE, now - second, now - second),
        (ALICE, UNIX_EPOCH - second, UNIX_EPOCH - second),
        (ALICE, now, now),
        (ALICE, now + second, now),
        (BOB, now - second, now),
    ] {
        rig.apply(carrying(real, "<m/>", Some(carried)));
        let entry = rig.room.kept.history.entries().last().unwrap();
        assert_eq!(entry.stamp, expected, "{real} carries {carried:?}");
    }

    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Owner)));
    rig.apply(affiliate(BOB, "alice@localhost", Some(Affiliation::Admin)));
    for (real, expected) in [(BOB, now - second), (ALICE, now)] {
        rig.apply(carrying(real, "<m/>", Some(now - second)));
        let entry = rig.room.kept.history.entries().last().unwrap();
        assert_eq!(entry.stamp, expected, "{real} after the owners changed");
    }
}

#[test]
fn a_carried_time_keeps_its_place_and_hides_no_message_around_it() {
    let mut rig = Rig::new();
    rig.open_room();
    let start = UNIX_EPOCH + Duration::from_secs(1_796_638_830);
    let long_ago = start - Duration::from_secs(1_000);
    rig.wall = start;
    rig.apply(kept(ALICE, "<m1/>"));
    rig.apply(carrying(ALICE, "<old1/>", Some(long_ago)));
    rig.apply(kept(ALICE, "<m2/>"));
    rig.apply(carrying(ALICE, "<old2/>", Some(long_ago)));
    let all = HistoryRequest::default();

    for (request, expected) in [
        (all, &["<m1/>", "<old1/>", "<m2/>", "<old2/>"][..]),
        (
            HistoryRequest {
                since: Some(start),
                ..all
            },
            &["<m1/>", "<m2/>"],
        ),
        (
            HistoryRequest {
                seconds: Some(999),
                ..all
            },
            &["<m1/>", "<m2/>"],
        ),
        (
            HistoryRequest {
                since: Some(long_ago),
                ..all
            },
            &["<m1/>", "<old1/>", "<m2/>", "<old2/>"],
        ),
        (
            HistoryRequest {
                since: Some(start),
                maxstanzas: Some(1),
                ..all
            },
            &["<m2/>"],
        ),
    ] {
        let joined = rig.apply(join_asking(BOB, "bob", request));
        assert_eq!(history_of(&joined), expected, "{request:?}");
        rig.apply(leave(BOB));
    }
}

#[test]
fn refused_messages_are_never_kept() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(kept(ALICE, "<locked/>")),
        Some(Reply::ItemNotFound)
    );
    rig.apply(unlock(ALICE));
    assert_eq!(
        rig.reply(kept(CAROL, "<stranger/>")),
        Some(Reply::NotAcceptable)
    );
    rig.apply(change_subject(ALICE, "<subject/>"));
    assert!(kept_in(&rig.room).is_empty());
}

#[test]
fn history_ends_with_the_room() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(kept(ALICE, "<m1/>"));
    rig.apply(leave(ALICE));
    assert_eq!(rig.room.phase, Phase::Absent);

    assert!(history_of(&rig.apply(join(BOB, "bob"))).is_empty());
    assert!(kept_in(&rig.room).is_empty());
}

#[test]
fn message_reflected_before_a_join_is_history_and_after_it_is_live() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(kept(ALICE, "<before/>"));
    assert_eq!(history_of(&rig.apply(join(BOB, "bob"))), ["<before/>"]);

    let after = rig.apply(kept(ALICE, "<after/>"));
    let Some(Event::Message { targets, .. }) = &after.output.event else {
        panic!("expected a reflection");
    };
    assert_eq!(reals(targets), [ALICE, BOB]);
}

#[test]
fn private_message_reaches_only_the_visit_that_holds_the_nick() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    let bob = rig.room.visits[BOB].number;
    let before = rig.snapshot();

    let sent = rig.apply(private(CAROL, "bob"));
    assert_eq!(sent.change, Change::None);
    assert!(sent.output.reply.is_none());
    let Some(Event::Private { from_nick, to, .. }) = &sent.output.event else {
        panic!("expected a private message");
    };
    assert_eq!(
        (&**from_nick, reals(to), to[0].visit, to[0].sees_jids),
        ("carol", vec![BOB], bob, false)
    );
    assert_eq!(rig.snapshot(), before, "a private message changes no state");

    rig.apply(presence(BOB, "hecate"));
    assert_eq!(rig.reply(private(CAROL, "bob")), Some(Reply::ItemNotFound));
    let renamed = rig.apply(private(CAROL, "hecate"));
    let Some(Event::Private { to, .. }) = &renamed.output.event else {
        panic!("expected a private message to the new nick");
    };
    assert_eq!((reals(to), to[0].visit), (vec![BOB], bob));
}

#[test]
fn private_message_from_a_non_occupant_is_not_acceptable() {
    let mut rig = Rig::new();
    rig.open_room();
    for allowpm in [AllowPm::Anyone, AllowPm::Nobody] {
        rig.room.kept.config.allowpm = allowpm;
        for nick in ["alice", "nobody"] {
            let refused = rig.apply(private(CAROL, nick));
            assert_eq!(
                refused.output.reply,
                Some(Reply::NotOccupant),
                "{allowpm:?} to {nick}"
            );
            assert!(refused.output.event.is_none());
        }
    }
}

#[test]
fn private_message_to_an_unknown_nick_is_item_not_found() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(ALICE_PHONE, "phone"));
    assert_eq!(
        rig.reply(private(ALICE, "phone")),
        Some(Reply::ItemNotFound),
        "a locked room delivers nothing"
    );
    rig.apply(unlock(ALICE));
    rig.room.kept.config.allowpm = AllowPm::Nobody;
    let refused = rig.apply(private(ALICE, "nobody"));
    assert_eq!(refused.output.reply, Some(Reply::ItemNotFound));
    assert!(refused.output.event.is_none());
}

#[test]
fn allowpm_controls_who_may_send() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let roles: Vec<Role> = rig.room.members.iter().map(|member| member.role).collect();
    assert_eq!(roles, [Role::Moderator, Role::Participant]);
    for (allowpm, moderator, participant) in [
        (AllowPm::Anyone, true, true),
        (AllowPm::Participants, true, true),
        (AllowPm::Moderators, true, false),
        (AllowPm::Nobody, false, false),
    ] {
        rig.room.kept.config.allowpm = allowpm;
        for (real, nick, allowed) in [(ALICE, "bob", moderator), (BOB, "alice", participant)] {
            let outcome = rig.apply(private(real, nick));
            let refusal = (!allowed).then_some(Reply::Forbidden);
            assert_eq!(outcome.output.reply, refusal, "{allowpm:?} from {real}");
            assert_eq!(
                matches!(outcome.output.event, Some(Event::Private { .. })),
                allowed,
                "{allowpm:?} from {real}"
            );
        }
    }
}

#[test]
fn a_visit_enters_with_the_default_role_of_its_affiliation_and_the_room_type() {
    for (affiliation, moderated, role) in [
        (Some(Affiliation::Owner), false, Role::Moderator),
        (Some(Affiliation::Owner), true, Role::Moderator),
        (None, false, Role::Participant),
        (None, true, Role::Visitor),
    ] {
        assert_eq!(
            super::default_role(affiliation, moderated),
            role,
            "{affiliation:?} in a moderated room: {moderated}"
        );
    }

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, moderation(true)));
    for (real, nick, role) in [
        (BOB, "bob", Role::Visitor),
        (ALICE_PHONE, "phone", Role::Moderator),
    ] {
        let entered = rig.apply(join(real, nick));
        assert_eq!(joined(&entered.output).0.member.role, role, "{real}");
    }
    rig.apply(submit(ALICE, moderation(false)));
    let entered = rig.apply(join(CAROL, "carol"));
    assert_eq!(joined(&entered.output).0.member.role, Role::Participant);
}

#[test]
fn a_visitor_message_is_forbidden_reflected_to_nobody_and_not_kept() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, moderation(true)));
    rig.apply(join(BOB, "bob"));
    rig.apply(kept(ALICE, "<first/>"));

    let refused = rig.apply(kept(BOB, "<refused/>"));
    assert_eq!(refused.output.reply, Some(Reply::Forbidden));
    assert!(refused.output.event.is_none());
    assert_eq!(refused.change, Change::None);
    assert_eq!(kept_in(&rig.room), ["<first/>"]);
    assert_eq!(
        rig.reply(kept(CAROL, "<outside/>")),
        Some(Reply::NotAcceptable),
        "a sender outside the room is refused as before"
    );
}

#[test]
fn switching_moderation_changes_no_role() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let before = rig.snapshot();
    let changed = rig.apply(submit(ALICE, moderation(true)));
    assert_eq!(changed.change, Change::Configured);
    let Some(Event::Configured {
        changes, targets, ..
    }) = &changed.output.event
    else {
        panic!("expected a configuration notice");
    };
    assert_eq!(
        *changes,
        Changes {
            other: true,
            whois: None,
            closed: false,
        }
    );
    assert_eq!(reals(targets), [ALICE, BOB]);
    assert_eq!(rig.snapshot(), before, "the participant keeps its role");
    let message = rig.apply(chat(BOB));
    assert!(
        matches!(message.output.event, Some(Event::Message { .. })),
        "and its voice"
    );

    rig.apply(join(CAROL, "carol"));
    assert_eq!(rig.reply(chat(CAROL)), Some(Reply::Forbidden));
    let before = rig.snapshot();
    rig.apply(submit(ALICE, moderation(false)));
    assert_eq!(rig.snapshot(), before, "the visitor keeps its role");
    let message = rig.apply(chat(CAROL));
    assert!(message.output.reply.is_none());
    assert!(
        matches!(message.output.event, Some(Event::Message { .. })),
        "a visitor has voice in an unmoderated room"
    );
}

#[test]
fn only_a_moderator_or_an_occupant_with_voice_changes_the_subject() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(
        ALICE,
        Submission {
            moderated: Some(true),
            ..subject_changes()
        },
    ));
    rig.apply(join(BOB, "bob"));
    let refused = rig.apply(change_subject(BOB, "<first/>"));
    assert_eq!(refused.output.reply, Some(Reply::Forbidden));
    assert!(refused.output.event.is_none());
    assert!(rig.room.kept.subject.is_none());
    let changed = rig.apply(change_subject(ALICE, "<first/>"));
    assert_eq!(changed.change, Change::Subject);

    rig.apply(submit(ALICE, moderation(false)));
    let changed = rig.apply(change_subject(BOB, "<second/>"));
    assert_eq!(changed.change, Change::Subject);
    rig.apply(submit(
        ALICE,
        Submission {
            changesubject: Some(false),
            ..Submission::default()
        },
    ));
    assert_eq!(
        rig.reply(change_subject(BOB, "<third/>")),
        Some(Reply::Forbidden)
    );
}

#[test]
fn allowpm_participants_admits_only_occupants_with_voice() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(
        ALICE,
        Submission {
            allowpm: Some(AllowPm::Participants),
            ..moderation(true)
        },
    ));
    rig.apply(join(BOB, "bob"));
    let refused = rig.apply(private(BOB, "alice"));
    assert_eq!(refused.output.reply, Some(Reply::Forbidden));
    assert!(refused.output.event.is_none());
    let sent = rig.apply(private(ALICE, "bob"));
    assert!(matches!(sent.output.event, Some(Event::Private { .. })));

    rig.apply(submit(ALICE, moderation(false)));
    let sent = rig.apply(private(BOB, "alice"));
    assert!(sent.output.reply.is_none());
    assert!(matches!(sent.output.event, Some(Event::Private { .. })));

    rig.apply(submit(
        ALICE,
        Submission {
            allowpm: Some(AllowPm::Anyone),
            ..moderation(true)
        },
    ));
    let sent = rig.apply(private(BOB, "alice"));
    assert!(
        matches!(sent.output.event, Some(Event::Private { .. })),
        "anyone includes visitors"
    );
}

#[test]
fn whois_change_reveals_real_jids_by_the_role_of_each_visit() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, moderation(true)));
    rig.apply(join(BOB, "bob"));
    rig.apply(submit(ALICE, moderation(false)));
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(ALICE_PHONE, "phone"));
    let seeing = |rig: &Rig| -> Vec<bool> {
        rig.room
            .targets
            .iter()
            .map(|target| target.sees_jids)
            .collect()
    };
    assert_eq!(seeing(&rig), [true, false, false, true]);

    rig.apply(submit(ALICE, whois(Whois::Anyone)));
    assert_eq!(seeing(&rig), [true, true, true, true]);
    rig.apply(submit(ALICE, whois(Whois::Moderators)));
    assert_eq!(seeing(&rig), [true, false, false, true]);
}

fn destroy(real: &str, alternate: Option<&str>, reason: Option<&str>) -> Command<A> {
    owner(
        real,
        OwnerRequest::Destroy {
            alternate: alternate.map(Box::from),
            reason: reason.map(Box::from),
        },
    )
}

fn listed_in(listing: &super::Listing) -> Vec<(String, Option<String>)> {
    listing.read(|rooms| {
        rooms
            .after(None)
            .map(|(room, name)| (room.to_owned(), name.map(str::to_owned)))
            .collect()
    })
}

fn listed(rig: &Rig) -> Vec<(String, Option<String>)> {
    listed_in(&rig.listing)
}

fn row(name: Option<&str>) -> Vec<(String, Option<String>)> {
    vec![(ROOM.to_owned(), name.map(str::to_owned))]
}

fn public(public: bool) -> Submission {
    Submission {
        public: Some(public),
        ..Submission::default()
    }
}

fn persistence(persistent: bool) -> Submission {
    Submission {
        persistent: Some(persistent),
        ..Submission::default()
    }
}

fn named(name: &str) -> Submission {
    Submission {
        name: Some(name.into()),
        ..Submission::default()
    }
}

#[test]
fn hidden_and_locked_rooms_are_never_listed() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(owner(ALICE, OwnerRequest::Submit(None))),
        Some(Reply::NotAcceptable)
    );
    assert!(listed(&rig).is_empty(), "a locked room is never listed");
    rig.apply(unlock(ALICE));
    assert!(listed(&rig).is_empty(), "a new room is hidden");

    rig.apply(submit(ALICE, public(true)));
    assert_eq!(listed(&rig), row(None));
    rig.apply(submit(ALICE, named("A Dark Cave")));
    assert_eq!(listed(&rig), row(Some("A Dark Cave")));
    rig.apply(submit(ALICE, named("")));
    assert_eq!(listed(&rig), row(None));
    rig.apply(submit(ALICE, public(false)));
    assert!(listed(&rig).is_empty(), "a room that turns hidden");
    rig.apply(submit(
        ALICE,
        Submission {
            name: Some("A Dark Cave".into()),
            ..public(true)
        },
    ));
    assert_eq!(listed(&rig), row(Some("A Dark Cave")));

    rig.apply(destroy(ALICE, None, None));
    assert!(listed(&rig).is_empty(), "a destroyed room");
    rig.apply(join(ALICE, "alice"));
    assert!(listed(&rig).is_empty(), "a recreated room starts hidden");
    rig.apply(submit(ALICE, public(true)));
    assert_eq!(listed(&rig), row(None));
    rig.apply(leave(ALICE));
    assert!(listed(&rig).is_empty(), "a room whose last occupant left");
}

#[test]
fn a_killed_actor_unlists_its_room() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, public(true))).unwrap();
    world.step();
    assert_eq!(listed_in(world.registry.listing()), row(None));

    world.outbound.kill();
    assert!(listed_in(world.registry.listing()).is_empty());
}

#[test]
fn destroy_by_a_non_owner_is_forbidden_or_item_not_found() {
    let mut rig = Rig::new();
    assert_eq!(
        rig.reply(destroy(BOB, None, None)),
        Some(Reply::ItemNotFound),
        "an absent room"
    );
    rig.apply(join(ALICE, "alice"));
    let before = rig.snapshot();
    assert_eq!(
        rig.reply(destroy(BOB, Some("coven@chat.shakespeare.lit"), None)),
        Some(Reply::ItemNotFound),
        "a locked room"
    );
    assert_eq!(rig.snapshot(), before);

    rig.apply(unlock(ALICE));
    rig.apply(join(BOB, "bob"));
    let before = rig.snapshot();
    let refused = rig.apply(destroy(BOB, None, Some("Macbeth doth come.")));
    assert_eq!(refused.output.reply, Some(Reply::Forbidden), "an open room");
    assert!(refused.output.event.is_none());
    assert_eq!(rig.snapshot(), before);
    assert_invariants(&rig.room);
}

#[test]
fn owner_destroys_without_a_visit() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(leave(ALICE));
    assert!(!rig.room.visits.contains_key(ALICE));

    let destroyed = rig.apply(destroy(
        ALICE,
        Some("coven@chat.shakespeare.lit"),
        Some("Macbeth doth come."),
    ));
    assert_eq!(destroyed.change, Change::Destroyed);
    assert_eq!(destroyed.output.reply, Some(Reply::Done));
    let Some(Event::Destroyed {
        members,
        targets,
        alternate,
        reason,
    }) = &destroyed.output.event
    else {
        panic!("expected a destruction event");
    };
    assert_eq!(nicks(members), ["bob", "carol"]);
    assert_eq!(reals(targets), [BOB, CAROL]);
    assert_eq!(alternate.as_deref(), Some("coven@chat.shakespeare.lit"));
    assert_eq!(reason.as_deref(), Some("Macbeth doth come."));
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.kept.affiliations.is_empty());
    assert_eq!(rig.room.kept.config, RoomConfig::default());
    assert_invariants(&rig.room);

    rig.apply(join(ALICE, "alice"));
    let destroyed = rig.apply(destroy(ALICE, None, None));
    assert_eq!(destroyed.output.reply, Some(Reply::Done), "a locked room");
    assert!(rig.room.is_vacant());
}

#[test]
fn destroy_drops_forwarded_requests_without_answers() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(forward_as(BOB, "alice", 1));
    rig.apply(forward_as(ALICE, "bob", 2));
    assert_eq!(rig.pending.lock().requesters(), [BOB, ALICE]);

    let destroyed = rig.apply(destroy(ALICE, None, None));
    assert!(destroyed.output.lapsed.is_none());
    assert!(rig.pending.lock().requesters().is_empty());
    assert_eq!(rig.room.next_deadline(), None);
}

mod affiliations;
mod closing;
mod invitations;
mod members_only;
mod metrics;
mod nicknames;
mod owners;
mod persistence;
mod registration;
mod registration_requests;
mod senders;
mod shared;
mod writers;

type Rows<'a> = Vec<(&'a str, Role)>;

fn rows<'a>(occupants: impl Iterator<Item = &'a Occupant>) -> Rows<'a> {
    occupants
        .map(|occupant| (&*occupant.member.nick, occupant.member.role))
        .collect()
}

fn moderated(outcome: &Outcome<A>) -> (Rows<'_>, Rows<'_>, Option<&str>) {
    let Some(Event::Moderated {
        kicked,
        regraded,
        actor,
        ..
    }) = &outcome.output.event
    else {
        panic!("expected a role change");
    };
    (
        rows(kicked.iter().map(|kicked| &kicked.occupant)),
        rows(regraded.iter().map(|regraded| &regraded.occupant)),
        actor.as_deref(),
    )
}

fn room_with_bob_and_carol() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig
}

#[test]
fn role_set_with_a_refused_item_changes_nothing() {
    let mut rig = room_with_bob_and_carol();
    let before = rig.snapshot();
    let refused = rig.apply(roles(
        ALICE,
        &[
            ("bob", Some(Role::Visitor)),
            ("alice", Some(Role::Participant)),
        ],
    ));
    assert_eq!(refused.output.reply, Some(Reply::NotAllowed));
    assert_eq!(
        refused.output.refused,
        Some(RefusedItem::Role(role_item(
            "alice",
            Some(Role::Participant)
        )))
    );
    assert!(refused.output.event.is_none());
    assert_eq!(refused.change, Change::None);
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn each_item_sees_the_room_as_the_earlier_items_leave_it() {
    let mut rig = room_with_bob_and_carol();
    let promoted_then_kicked = rig.apply(roles(
        ALICE,
        &[("bob", Some(Role::Moderator)), ("bob", None)],
    ));
    assert_eq!(promoted_then_kicked.output.reply, Some(Reply::Done));
    assert_eq!(promoted_then_kicked.change, Change::Moderated);
    assert_eq!(
        moderated(&promoted_then_kicked),
        (vec![("bob", Role::Moderator)], Vec::new(), Some("alice"))
    );

    let kicked_twice = rig.apply(roles(
        ALICE,
        &[("carol", None), ("carol", Some(Role::Visitor))],
    ));
    assert_eq!(kicked_twice.output.reply, Some(Reply::ItemNotFound));
    assert_eq!(
        kicked_twice.output.refused,
        Some(RefusedItem::Role(role_item("carol", Some(Role::Visitor))))
    );
    assert!(rig.room.nicks.contains_key("carol"));

    let changed_twice = rig.apply(roles(
        ALICE,
        &[
            ("carol", Some(Role::Visitor)),
            ("carol", Some(Role::Moderator)),
        ],
    ));
    assert_eq!(
        moderated(&changed_twice),
        (Vec::new(), vec![("carol", Role::Moderator)], Some("alice"))
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_role_already_held_changes_nothing_and_succeeds() {
    let mut rig = room_with_bob_and_carol();
    let unchanged = rig.apply(roles(
        ALICE,
        &[
            ("bob", Some(Role::Participant)),
            ("alice", Some(Role::Moderator)),
        ],
    ));
    assert_eq!(unchanged.output.reply, Some(Reply::Done));
    assert!(unchanged.output.event.is_none());
    assert_eq!(unchanged.change, Change::None);
}

#[test]
fn nobody_kicks_its_own_visit() {
    let bob_phone = "bob@localhost/phone";
    let mut rig = room_with_bob_and_carol();
    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    rig.apply(join(bob_phone, "phone"));
    assert_eq!(
        rig.reply(roles(BOB, &[("bob", None)])),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(roles(bob_phone, &[("phone", None)])),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(roles(ALICE, &[("alice", None)])),
        Some(Reply::NotAllowed)
    );
    assert_eq!(rig.room.occupants(), 4);
}

#[test]
fn owner_outside_the_room_changes_moderator_status_only() {
    let mut rig = room_with_bob_and_carol();
    rig.apply(leave(ALICE));
    for command in [
        roles(ALICE, &[("bob", None)]),
        roles(ALICE, &[("bob", Some(Role::Visitor))]),
    ] {
        assert_eq!(rig.reply(command), Some(Reply::Forbidden));
    }
    let granted = rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    assert_eq!(
        moderated(&granted),
        (Vec::new(), vec![("bob", Role::Moderator)], None)
    );
    assert_eq!(
        rig.reply(roles(CAROL, &[("bob", Some(Role::Participant))])),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(roles(ALICE, &[("bob", Some(Role::Participant))])),
        Some(Reply::Done)
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_kick_ends_the_forwarded_requests_that_wait_on_the_kicked_visit() {
    let mut rig = room_with_bob_and_carol();
    rig.apply(forward_as(CAROL, "bob", 1));
    rig.apply(forward_as(BOB, "carol", 2));
    rig.apply(forward_as(ALICE, "carol", 3));

    let kicked = rig.apply(roles(ALICE, &[("bob", None)]));
    let Some(lapsed) = kicked.output.lapsed else {
        panic!("expected lapsed requests");
    };
    assert_eq!(lapsed.cause, Lapse::Withdrawn);
    let requesters: Vec<&str> = lapsed
        .entries
        .iter()
        .map(|entry| &*entry.requester)
        .collect();
    assert_eq!(requesters, [CAROL]);
    assert_eq!(rig.pending.lock().requesters(), [ALICE]);
    assert_invariants(&rig.room);
}

#[test]
fn real_addresses_follow_the_role_each_visit_holds() {
    let sees = |rig: &Rig| {
        rig.room
            .targets
            .iter()
            .map(|target| target.sees_jids)
            .collect::<Vec<_>>()
    };
    let mut rig = room_with_bob_and_carol();
    assert_eq!(sees(&rig), [true, false, false]);
    let granted = rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    assert_eq!(sees(&rig), [true, true, false]);
    let Some(Event::Moderated { targets, .. }) = &granted.output.event else {
        panic!("expected a role change");
    };
    assert_eq!(
        targets
            .iter()
            .map(|target| target.sees_jids)
            .collect::<Vec<_>>(),
        [true, true, false],
        "the new moderator sees real JIDs from its own update on"
    );

    rig.apply(submit(ALICE, whois(Whois::Anyone)));
    rig.apply(submit(ALICE, whois(Whois::Moderators)));
    assert_eq!(sees(&rig), [true, true, false]);
    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    assert_eq!(sees(&rig), [true, false, false]);
    assert_invariants(&rig.room);
}

fn ask_voice(real: &str) -> Command<A> {
    command(real, CommandKind::Voice(VoiceRequest::Ask))
}

fn decide_voice(real: &str, nick: &str, jid: &str, allow: bool) -> Command<A> {
    let request = VoiceRequest::Decide {
        nick: nick.into(),
        jid: jid.into(),
        allow,
    };
    command(real, CommandKind::Voice(request))
}

fn moderated_room_with_bob() -> Rig {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, moderation(true)));
    rig.apply(join(BOB, "bob"));
    rig
}

/// The visitor and the moderators of a forwarded voice request, None when nothing is forwarded.
fn asked(outcome: &Outcome<A>) -> Option<(&str, &str, Vec<&str>)> {
    let Some(Event::VoiceAsked {
        nick,
        real,
        moderators,
    }) = &outcome.output.event
    else {
        return None;
    };
    Some((&**nick, &**real, reals(moderators)))
}

fn role_of(room: &Room, real: &str) -> Option<Role> {
    room.members
        .iter()
        .find(|member| &*member.real == real)
        .map(|member| member.role)
}

#[test]
fn a_voice_request_reaches_every_moderator_once_per_interval() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(ALICE_PHONE, "phone"));

    let first = rig.apply(ask_voice(BOB));
    assert_eq!(first.output.reply, None);
    assert_eq!(asked(&first), Some(("bob", BOB, vec![ALICE, ALICE_PHONE])));

    rig.now += Duration::from_secs(59);
    let early = rig.apply(ask_voice(BOB));
    assert_eq!(early.output.reply, Some(Reply::ResourceConstraint));
    assert!(early.output.event.is_none());
    assert_eq!(
        asked(&rig.apply(ask_voice(CAROL))).map(|(nick, ..)| nick),
        Some("carol"),
        "each visit has its own interval"
    );

    rig.now += Duration::from_secs(1);
    let again = rig.apply(ask_voice(BOB));
    assert_eq!(again.output.reply, None);
    assert_eq!(asked(&again), Some(("bob", BOB, vec![ALICE, ALICE_PHONE])));
}

#[test]
fn a_voice_request_that_cannot_be_forwarded_gets_no_answer() {
    let mut rig = moderated_room_with_bob();
    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    let from_participant = rig.apply(ask_voice(BOB));
    assert!(from_participant.output.is_empty());

    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    assert!(rig.apply(ask_voice(BOB)).output.is_empty(), "unmoderated");

    let mut rig = moderated_room_with_bob();
    rig.apply(leave(ALICE));
    let unheard = rig.apply(ask_voice(BOB));
    assert!(unheard.output.is_empty(), "no moderator is in the room");
    rig.apply(join(ALICE, "alice"));
    assert!(
        asked(&rig.apply(ask_voice(BOB))).is_some(),
        "an unforwarded request starts no interval"
    );
}

#[test]
fn a_voice_request_outside_an_open_room_or_its_visits_is_refused() {
    let mut rig = Rig::new();
    assert_eq!(rig.reply(ask_voice(BOB)), Some(Reply::ItemNotFound));
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(ask_voice(ALICE)), Some(Reply::ItemNotFound));
    rig.apply(unlock(ALICE));
    assert_eq!(rig.reply(ask_voice(BOB)), Some(Reply::NotAcceptable));
}

#[test]
fn a_voice_decision_grants_voice_only_to_the_visitor_it_names() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    let before = rig.snapshot();
    for (from, nick, jid, allow, reply) in [
        (BOB, "carol", CAROL, true, Some(Reply::Forbidden)),
        (
            "dave@localhost/desk",
            "bob",
            BOB,
            true,
            Some(Reply::Forbidden),
        ),
        (ALICE, "bob", BOB, false, None),
        (ALICE, "bob", CAROL, true, Some(Reply::ItemNotFound)),
        (
            ALICE,
            "bob",
            "bob@localhost/other",
            true,
            Some(Reply::ItemNotFound),
        ),
        (ALICE, "nobody", BOB, true, Some(Reply::ItemNotFound)),
        (ALICE, "alice", ALICE, true, Some(Reply::ItemNotFound)),
    ] {
        let outcome = rig.apply(decide_voice(from, nick, jid, allow));
        assert_eq!(outcome.output.reply, reply, "{from} on {nick} as {jid}");
        assert!(outcome.output.event.is_none(), "{from} on {nick} as {jid}");
    }
    assert_eq!(rig.snapshot(), before);

    let granted = rig.apply(decide_voice(ALICE, "bob", BOB, true));
    assert_eq!(granted.output.reply, None);
    assert_eq!(granted.change, Change::Moderated);
    assert_eq!(
        moderated(&granted),
        (Vec::new(), vec![("bob", Role::Participant)], Some("alice"))
    );
    let Some(Event::Moderated {
        regraded, targets, ..
    }) = &granted.output.event
    else {
        unreachable!();
    };
    assert_eq!(regraded[0].reason, None);
    assert_eq!(reals(targets), [ALICE, BOB, CAROL]);
    assert_eq!(
        rig.reply(decide_voice(ALICE, "bob", BOB, true)),
        Some(Reply::ItemNotFound),
        "the occupant is no longer a visitor"
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_session_outside_the_room_cannot_decide_with_the_role_of_its_users_other_session() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(ALICE_PHONE, "phone"));
    rig.apply(leave(ALICE));
    let before = rig.snapshot();
    assert_eq!(
        rig.reply(decide_voice(ALICE, "bob", BOB, true)),
        Some(Reply::Forbidden)
    );
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn voice_decisions_outlive_the_visit_in_a_moderated_room() {
    let mut rig = moderated_room_with_bob();
    rig.apply(decide_voice(ALICE, "bob", BOB, true));
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));
    rig.apply(join("bob@localhost/laptop", "laptop"));
    assert_eq!(
        role_of(&rig.room, "bob@localhost/laptop"),
        Some(Role::Participant),
        "the role belongs to the bare JID"
    );

    rig.apply(roles(ALICE, &[("bob", None)]));
    rig.apply(join(BOB, "bob"));
    assert_eq!(
        role_of(&rig.room, BOB),
        Some(Role::Participant),
        "a kick changes no remembered role"
    );

    rig.apply(roles(ALICE, &[("bob", Some(Role::Visitor))]));
    assert!(
        rig.room.kept.remembered.held().is_empty(),
        "the default is not kept"
    );
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Visitor));

    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    assert!(
        rig.room.kept.remembered.held().is_empty(),
        "moderator status lasts one visit"
    );
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Visitor));
}

#[test]
fn a_role_set_again_is_remembered_only_from_a_sender_who_could_give_it() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, moderation(false)));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(submit(ALICE, moderation(true)));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));

    rig.apply(leave(ALICE));
    let outside = rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    assert_eq!(outside.output.reply, Some(Reply::Done));
    assert!(
        rig.room.kept.remembered.held().is_empty(),
        "an owner outside the room cannot give voice"
    );

    rig.apply(join(ALICE, "alice"));
    let kept = rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    assert_eq!(kept.output.reply, Some(Reply::Done));
    assert!(kept.output.event.is_none(), "no presence changes");
    assert_eq!(
        rig.room.kept.remembered.held(),
        [("bob@localhost", Role::Participant)]
    );
    for (real, nick, role) in [
        (BOB, "bob", Role::Participant),
        (CAROL, "carol", Role::Visitor),
    ] {
        rig.apply(leave(real));
        rig.apply(join(real, nick));
        assert_eq!(role_of(&rig.room, real), Some(role), "{real}");
    }
}

#[test]
fn account_deletion_wakes_a_running_room_to_forget_only_that_accounts_role() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, moderation(true))).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world
        .send(roles(
            ALICE,
            &[
                ("bob", Some(Role::Participant)),
                ("carol", Some(Role::Participant)),
            ],
        ))
        .unwrap();
    world.send(leave(BOB)).unwrap();
    world.send(leave(CAROL)).unwrap();
    world.step();
    world.outputs();

    world.registry.forget("bob@localhost");
    assert_eq!(world.registry.queued(ROOM), Some(1));
    world.step();
    assert_eq!(world.registry.queued(ROOM), Some(0));
    assert!(
        world.outputs().iter().all(|output| output.event.is_none()),
        "the room of another owner goes on"
    );

    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world.step();
    let roles: Vec<Role> = world
        .outputs()
        .iter()
        .map(|output| joined(output).0.member.role)
        .collect();
    assert_eq!(roles, [Role::Visitor, Role::Participant]);
}

#[test]
fn unmoderated_rooms_remember_no_role_and_forget_on_the_change() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    assert_eq!(
        rig.room.kept.remembered.held(),
        [("bob@localhost", Role::Participant)]
    );
    rig.apply(submit(ALICE, moderation(false)));
    assert!(rig.room.kept.remembered.held().is_empty());

    rig.apply(roles(ALICE, &[("carol", Some(Role::Participant))]));
    assert!(rig.room.kept.remembered.held().is_empty());
    rig.apply(submit(ALICE, moderation(true)));
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Visitor));
}

#[test]
fn remembered_roles_end_with_the_room() {
    let mut rig = moderated_room_with_bob();
    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    rig.apply(leave(BOB));
    rig.apply(leave(ALICE));
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.kept.remembered.held().is_empty());
}

#[test]
fn an_owner_always_enters_as_moderator() {
    let mut rig = moderated_room_with_bob();
    rig.room.kept.remembered.set(
        "alice@localhost",
        Role::Visitor,
        Role::Participant,
        rig.limits.max_affiliations_per_room.get(),
    );
    rig.apply(join(ALICE_PHONE, "phone"));
    assert_eq!(role_of(&rig.room, ALICE_PHONE), Some(Role::Moderator));
}

#[test]
fn remembered_roles_drop_the_oldest_entry_at_either_limit() {
    let mut remembered = RememberedRoles::default();
    let set = |remembered: &mut RememberedRoles, bare: &str| {
        remembered.set(bare, Role::Participant, Role::Visitor, 2);
    };
    set(&mut remembered, "a@localhost");
    set(&mut remembered, "b@localhost");
    set(&mut remembered, "a@localhost");
    set(&mut remembered, "c@localhost");
    assert_eq!(
        remembered.held(),
        [
            ("a@localhost", Role::Participant),
            ("c@localhost", Role::Participant)
        ],
        "a role set again is the newest"
    );

    let long = format!("{}@localhost", "l".repeat(110));
    set(&mut remembered, &long);
    assert_eq!(remembered.held(), [(long.as_str(), Role::Participant)]);
    assert_eq!(remembered.bytes(), long.len());
    let longest = format!("{}@localhost", "l".repeat(120));
    set(&mut remembered, &longest);
    assert_eq!(
        remembered.held(),
        [(long.as_str(), Role::Participant)],
        "an address over 128 bytes is not kept and drops nothing"
    );
    assert_eq!(remembered.bytes(), long.len());

    remembered.set("a@localhost", Role::Visitor, Role::Participant, 2);
    assert_eq!(remembered.get("a@localhost"), Some(Role::Visitor));
    remembered.set("a@localhost", Role::Participant, Role::Participant, 2);
    assert_eq!(
        remembered.get("a@localhost"),
        None,
        "the default is dropped"
    );
    remembered.set("a@localhost", Role::Visitor, Role::Participant, 0);
    assert!(remembered.held().is_empty());
}

#[test]
fn the_queued_bytes_of_a_voice_decision_include_its_nick_and_jid() {
    assert_eq!(ask_voice(BOB).queued_bytes(), COMMAND_BYTES + BOB.len());
    assert_eq!(
        decide_voice(ALICE, "bob", BOB, true).queued_bytes(),
        COMMAND_BYTES + ALICE.len() + "bob".len() + BOB.len()
    );
}
