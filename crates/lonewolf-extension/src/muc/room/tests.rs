// SPDX-License-Identifier: Apache-2.0

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::task::{Context, Waker};

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{MessageType, RoutedStanza, Stanza, StanzaNamespace, StanzaType};
use parking_lot::Mutex as PlMutex;

use super::actor::YIELD_EVERY;
use super::budget::{COMMAND_BYTES, Charge, QueueBytes};
use super::registry::{Refusal, Refused, Registry};
use super::visitors::Visitors;
use super::{
    Affiliation, Change, Command, CommandKind, Event, InfoTarget, OWNER_HEADROOM, Occupant,
    Outcome, Output, OwnerRequest, Phase, QueueBudgets, RELIABLE_HEADROOM, ROOM_MAILBOX, Render,
    Reply, Request, RequestKind, Role, Room, Sourced, Target, VisitNumbers, bare_jid,
};
use crate::delivery::{DeliveryError, DeliveryFuture, HostLookup};
use crate::muc::Limits;
use crate::service::tests::RecordingFanOut;
use crate::service::{FanOut, LaneId, Reservation, ServiceOutbound, StanzaSource};

type A = GlobalChunkAllocator;
type Task = Pin<Box<dyn Future<Output = ()>>>;

const ALICE: &str = "alice@localhost/desk";
const ALICE_PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/desk";
const CAROL: &str = "carol@localhost/desk";
const ROOM: &str = "room";

fn limits(max_rooms: usize, max_occupants: usize) -> Limits {
    Limits {
        max_rooms: NonZeroUsize::new(max_rooms).unwrap(),
        max_occupants_per_room: NonZeroUsize::new(max_occupants).unwrap(),
        max_message_bytes: NonZeroUsize::new(8_192).unwrap(),
    }
}

fn lane(index: u16) -> LaneId {
    LaneId::new(index)
}

fn join(real: &str, nick: &str) -> CommandKind<A> {
    CommandKind::Join {
        real: real.into(),
        nick: nick.into(),
        presence: "<presence/>".into(),
        remote: false,
    }
}

fn presence(real: &str, nick: &str) -> CommandKind<A> {
    CommandKind::Presence {
        real: real.into(),
        nick: nick.into(),
    }
}

fn leave(real: &str) -> CommandKind<A> {
    CommandKind::Leave {
        real: real.into(),
        status: None,
    }
}

fn owner(real: &str, request: OwnerRequest) -> CommandKind<A> {
    CommandKind::Owner {
        real: real.into(),
        request,
    }
}

fn unlock(real: &str) -> CommandKind<A> {
    owner(real, OwnerRequest::SubmitEmpty)
}

fn info(real: &str, target: InfoTarget) -> CommandKind<A> {
    CommandKind::Info {
        real: real.into(),
        target,
    }
}

fn undeliverable(real: &str, visit: u64) -> CommandKind<A> {
    CommandKind::Undeliverable {
        real: real.into(),
        visit,
    }
}

fn chat(real: &str) -> CommandKind<A> {
    let mut arena: Arena<A> = Arena::try_new(ArenaConfig::default()).unwrap();
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .build()
    .unwrap();
    CommandKind::Groupchat {
        real: real.into(),
        message: RoutedStanza::from_parts(stanza, arena),
    }
}

struct Held(
    #[expect(dead_code, reason = "Queued sources keep their output alive.")] Arc<Output<A>>,
);

impl StanzaSource<A> for Held {
    fn next(&mut self) -> Option<Result<crate::service::Outgoing<A>, DeliveryError>> {
        None
    }
}

#[derive(Default)]
struct RecordingRender {
    captured: PlMutex<Vec<Arc<Output<A>>>>,
    hook: PlMutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl RecordingRender {
    fn take(&self) -> Vec<Arc<Output<A>>> {
        std::mem::take(&mut *self.captured.lock())
    }
}

fn per_lane(targets: &super::Targets, weight: bool) -> Vec<(LaneId, Option<u32>)> {
    targets
        .iter()
        .enumerate()
        .filter(|(_, list)| !list.is_empty())
        .map(|(index, list)| {
            (
                lane(u16::try_from(index).unwrap()),
                weight.then(|| u32::try_from(list.len()).unwrap()),
            )
        })
        .collect()
}

impl Render<A> for RecordingRender {
    fn sources(
        &self,
        _room: &Arc<str>,
        _fan_out: &Arc<dyn FanOut<A>>,
        output: Output<A>,
        into: &mut Vec<Sourced<A>>,
    ) {
        let mut plan: Vec<(LaneId, Option<u32>)> = Vec::new();
        if output.reply.is_some() {
            plan.push((output.origin, Some(1)));
        }
        match &output.event {
            Some(Event::Joined {
                joiner,
                members,
                targets,
                ..
            }) => {
                plan.push((joiner.lane, Some(u32::try_from(members.len() + 2).unwrap())));
                plan.extend(per_lane(targets, true));
            }
            Some(Event::Resynced { joiner, members }) => {
                plan.push((joiner.lane, Some(u32::try_from(members.len() + 1).unwrap())));
            }
            Some(Event::Departed {
                leaver,
                notify_leaver,
                targets,
                ..
            }) => {
                if *notify_leaver {
                    plan.push((leaver.lane, None));
                }
                plan.extend(per_lane(targets, false));
            }
            Some(Event::Cancelled { targets, .. }) => plan.extend(per_lane(targets, false)),
            Some(Event::Message { targets, .. }) => plan.extend(per_lane(targets, true)),
            None => {}
        }
        let output = Arc::new(output);
        self.captured.lock().push(Arc::clone(&output));
        into.extend(plan.into_iter().map(|(lane, weight)| Sourced {
            lane,
            weight,
            source: Box::new(Held(Arc::clone(&output))),
        }));
        let hook = self.hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }
}

struct TestOutbound {
    fan_out: Option<Arc<RecordingFanOut>>,
    tasks: RefCell<Vec<Task>>,
    detached: Cell<usize>,
    accepting: Cell<bool>,
}

impl TestOutbound {
    fn new(fan_out: Option<Arc<RecordingFanOut>>) -> Self {
        Self {
            fan_out,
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

    fn fan_out(&self) -> Option<Arc<dyn FanOut<A>>> {
        self.fan_out
            .clone()
            .map(|fan_out| fan_out as Arc<dyn FanOut<A>>)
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

struct World {
    fan_out: Arc<RecordingFanOut>,
    render: Arc<RecordingRender>,
    outbound: TestOutbound,
    registry: Arc<Registry<A>>,
}

impl World {
    fn new(max_rooms: usize, max_occupants: usize) -> Self {
        Self::with_budgets(max_rooms, max_occupants, QueueBudgets::PRODUCTION)
    }

    fn with_budgets(max_rooms: usize, max_occupants: usize, budgets: QueueBudgets) -> Self {
        let fan_out = Arc::new(RecordingFanOut::new(2, 1_000_000));
        let render = Arc::new(RecordingRender::default());
        let registry = Arc::new(Registry::new(
            "conference.localhost".into(),
            limits(max_rooms, max_occupants),
            Arc::clone(&render) as Arc<dyn Render<A>>,
            budgets,
        ));
        Self {
            outbound: TestOutbound::new(Some(Arc::clone(&fan_out))),
            fan_out,
            render,
            registry,
        }
    }

    fn command(&self, origin: u16, kind: CommandKind<A>) -> Command<A> {
        let origin = lane(origin);
        Command {
            origin,
            reply: self.fan_out.reserve(&[(origin, 1)]).unwrap(),
            request: None,
            kind,
            charge: None,
        }
    }

    fn send_to(&self, room: &str, origin: u16, kind: CommandKind<A>) -> Result<(), Refused<A>> {
        self.registry
            .enqueue(room, self.command(origin, kind), &self.outbound)
    }

    fn send(&self, origin: u16, kind: CommandKind<A>) -> Result<(), Refused<A>> {
        self.send_to(ROOM, origin, kind)
    }

    fn step(&self) {
        for _ in 0..16 {
            self.outbound.poll();
        }
    }

    fn outputs(&self) -> Vec<Arc<Output<A>>> {
        self.render.take()
    }

    fn release_lanes(&self) {
        for index in 0..2 {
            drop(self.fan_out.take_submissions(lane(index)));
        }
    }
}

struct Rig {
    fan_out: Arc<RecordingFanOut>,
    room: Room,
    limits: Limits,
    numbers: Arc<VisitNumbers>,
    visitors: Arc<Visitors>,
}

impl Rig {
    fn new() -> Self {
        Self::with(2, 1_000_000, 256)
    }

    fn with(lanes: usize, budget: u32, max_occupants: usize) -> Self {
        Self::with_visitors(
            lanes,
            budget,
            max_occupants,
            Visitors::new(usize::MAX, usize::MAX),
        )
    }

    fn with_visitors(lanes: usize, budget: u32, max_occupants: usize, visitors: Visitors) -> Self {
        let numbers = Arc::new(VisitNumbers::default());
        let visitors = Arc::new(visitors);
        Self {
            fan_out: Arc::new(RecordingFanOut::new(lanes, budget)),
            room: Room::new(lanes, Arc::clone(&numbers), Arc::clone(&visitors)),
            limits: limits(16, max_occupants),
            numbers,
            visitors,
        }
    }

    fn apply_on(&mut self, origin: u16, kind: CommandKind<A>) -> Outcome<A> {
        let origin = lane(origin);
        let reply = Reservation::new(&[(origin, 1)], Arc::new(|_, _| {}));
        let command = Command {
            origin,
            reply,
            request: None,
            kind,
            charge: None,
        };
        self.room
            .apply(command, self.fan_out.as_ref(), &self.limits)
    }

    fn apply(&mut self, kind: CommandKind<A>) -> Outcome<A> {
        self.apply_on(0, kind)
    }

    fn reply(&mut self, kind: CommandKind<A>) -> Option<Reply> {
        self.apply(kind).output.reply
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
            affiliations: self.room.affiliations.clone().into_iter().collect(),
            visits,
            members: self.room.members.to_vec(),
            targets: self.room.targets.iter().map(|list| list.to_vec()).collect(),
            issued: self.numbers.issued(),
        }
    }
}

#[derive(Debug, PartialEq)]
struct VisitRow {
    number: u64,
    nick: Arc<str>,
    lane: LaneId,
}

impl VisitRow {
    fn of(visit: &super::Visit) -> Self {
        Self {
            number: visit.number,
            nick: Arc::clone(&visit.nick),
            lane: visit.lane,
        }
    }
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    phase: Phase,
    affiliations: Vec<(Box<str>, Affiliation)>,
    visits: Vec<(Box<str>, VisitRow)>,
    members: Vec<super::Member>,
    targets: Vec<Vec<Target>>,
    issued: u64,
}

fn assert_invariants(room: &Room) {
    assert_eq!(
        room.phase != Phase::Absent,
        !room.visits.is_empty(),
        "I2: phase and visits disagree"
    );
    assert_eq!(
        room.affiliations.is_empty(),
        room.phase == Phase::Absent,
        "affiliations outlive the room"
    );
    if room.phase == Phase::Locked {
        for real in room.visits.keys() {
            assert!(
                room.affiliations.contains_key(bare_jid(real)),
                "I4: {real} visits a locked room without owning it"
            );
        }
    }
    assert_eq!(room.nicks.len(), room.visits.len(), "I5: nick count");
    for (real, visit) in &room.visits {
        assert_eq!(
            room.nicks.get(&visit.nick).map(|real| &**real),
            Some(&**real),
            "I5: nick does not map back to its visit"
        );
        let listed = room.targets[usize::from(visit.lane.get())]
            .iter()
            .filter(|target| target.visit == visit.number)
            .count();
        assert_eq!(listed, 1, "visit {real} must be one target on its lane");
    }
    assert_eq!(room.members.len(), room.visits.len());
    let targets: usize = room.targets.iter().map(|list| list.len()).sum();
    assert_eq!(targets, room.visits.len());
}

fn joined(output: &Output<A>) -> (&Occupant, bool, &Arc<Vec<super::Member>>, &super::Targets) {
    let Some(Event::Joined {
        joiner,
        created,
        members,
        targets,
    }) = &output.event
    else {
        panic!("expected a join event");
    };
    (joiner, *created, members, targets)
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
        let owners: Vec<_> = rig.room.affiliations.keys().map(|bare| &**bare).collect();
        assert_eq!(owners, [bare_jid(order[0].0)]);
        assert_eq!(rig.room.visits.len(), 1);
    }

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let second = rig.apply(join(ALICE_PHONE, "phone"));
    let (joiner, created, _, _) = joined(&second.output);
    assert!(!created, "the owner's second resource does not create");
    assert_eq!(joiner.member.role, Role::Moderator);
    assert_eq!(rig.room.affiliations.len(), 1);
}

thread_local! {
    static THREAD_TASKS: RefCell<Vec<Task>> = const { RefCell::new(Vec::new()) };
}

struct ThreadedOutbound {
    fan_out: Arc<RecordingFanOut>,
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

    fn fan_out(&self) -> Option<Arc<dyn FanOut<A>>> {
        Some(Arc::clone(&self.fan_out) as Arc<dyn FanOut<A>>)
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
        let fan_out = Arc::new(RecordingFanOut::new(2, 1_000_000));
        let outbound = ThreadedOutbound {
            fan_out: Arc::clone(&fan_out),
            detached: AtomicUsize::new(0),
        };
        let render = Arc::new(RecordingRender::default());
        let registry: Registry<A> = Registry::new(
            "conference.localhost".into(),
            limits(8, 8),
            Arc::clone(&render) as Arc<dyn Render<A>>,
            QueueBudgets::PRODUCTION,
        );
        let (started, queued, checked) = (Barrier::new(2), Barrier::new(3), Barrier::new(3));
        let room = format!("room{round}");
        std::thread::scope(|scope| {
            for (real, nick) in [(ALICE, "alice"), (BOB, "bob")] {
                let (registry, outbound, room, fan_out) = (&registry, &outbound, &room, &fan_out);
                let (started, queued, checked) = (&started, &queued, &checked);
                scope.spawn(move || {
                    let command = Command {
                        origin: lane(0),
                        reply: fan_out.reserve(&[(lane(0), 1)]).unwrap(),
                        request: None,
                        kind: join(real, nick),
                        charge: None,
                    };
                    started.wait();
                    assert!(registry.enqueue(room, command, outbound).is_ok());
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
fn owner_may_request_the_configuration_without_a_visit() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(leave(ALICE));
    assert_eq!(
        rig.reply(owner(ALICE, OwnerRequest::Get)),
        Some(Reply::Configuration)
    );
}

#[test]
fn submit_with_fields_keeps_the_room_locked() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let before = rig.snapshot();
    let refused = rig.apply(owner(ALICE, OwnerRequest::SubmitFields));
    assert_eq!(refused.output.reply, Some(Reply::NotAcceptable));
    assert_eq!(refused.change, Change::None);
    assert_eq!(rig.room.phase, Phase::Locked);
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn cancel_resets_a_locked_room_and_is_a_no_op_when_open() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(ALICE_PHONE, "phone"));

    let cancelled = rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(cancelled.output.reply, Some(Reply::Done));
    assert_eq!(cancelled.change, Change::Cancelled);
    assert!(
        cancelled.hold.is_some(),
        "the reply draws on the reply slot"
    );
    let Some(Event::Cancelled { members, targets }) = &cancelled.output.event else {
        panic!("expected a cancellation event");
    };
    assert_eq!(nicks(members), ["alice", "phone"]);
    assert_eq!(reals(&targets[0]), [ALICE, ALICE_PHONE]);
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.visits.is_empty() && rig.room.affiliations.is_empty());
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
    assert!(rig.room.affiliations.contains_key("alice@localhost"));
    assert_invariants(&rig.room);
}

#[test]
fn cancel_and_join_in_either_order() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(owner(ALICE, OwnerRequest::Cancel));
    let bob = rig.apply(join(BOB, "bob"));
    assert!(joined(&bob.output).1, "the join after a cancel creates");
    let owners: Vec<_> = rig.room.affiliations.keys().map(|bare| &**bare).collect();
    assert_eq!(owners, ["bob@localhost"]);

    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::ItemNotFound));
    rig.apply(owner(ALICE, OwnerRequest::Cancel));
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.affiliations.is_empty());
}

#[test]
fn room_is_destroyed_after_last_leave() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.live(), 1);

    world.send(0, leave(ALICE)).unwrap();
    world.step();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert_eq!(world.outbound.live(), 0, "the actor ended");
}

#[test]
fn creator_leaving_before_unlock_resets_the_room_and_next_join_creates_anew() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, leave(ALICE)).unwrap();
    world.send(1, join(BOB, "bob")).unwrap();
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
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!(world.outbound.live(), 1, "a visit keeps the actor");

    world.send(0, leave(ALICE)).unwrap();
    world.send(0, presence(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(
        outputs.last().and_then(|output| output.reply),
        Some(Reply::NotJoined),
        "the command queued behind the last leave is still served"
    );
    assert_eq!(world.outbound.live(), 0);
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn join_queued_behind_the_last_leave_recreates_the_room() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, unlock(ALICE)).unwrap();
    world.send(0, leave(ALICE)).unwrap();
    world.send(1, join(BOB, "bob")).unwrap();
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
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();
    world.send(0, leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);

    world.send(1, join(BOB, "bob")).unwrap();
    world.step();
    assert_eq!(world.outbound.detached.get(), 2);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    let outputs = world.outputs();
    let (joiner, created, _, _) = joined(&outputs[2]);
    assert!(created);
    assert_eq!(joiner.lane, lane(1));
}

#[test]
fn dead_actor_entry_is_replaced() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();
    world.outbound.kill();
    assert_eq!(
        world.registry.rooms(),
        0,
        "the dead actor released its slot"
    );
    assert_eq!(world.registry.entries(), 1);

    let Err(absent) = world.send(0, chat(ALICE)) else {
        panic!("a dead room accepted a groupchat command");
    };
    assert_eq!(absent.refusal, Refusal::Absent);
    assert_eq!(world.registry.entries(), 0, "the dead entry was removed");

    world.send(0, join(ALICE, "alice")).unwrap();
    world.outbound.kill();
    world.send(1, join(BOB, "bob")).unwrap();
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
    world.send(0, join(ALICE, "alice")).unwrap();
    for _ in 1..ROOM_MAILBOX {
        world.send(0, presence(ALICE, "alice")).unwrap();
    }
    assert_eq!(world.registry.queued(ROOM), Some(ROOM_MAILBOX));
}

#[test]
fn full_mailbox_refuses_and_changes_nothing() {
    let world = World::new(64, 8);
    fill_mailbox(&world);

    let Err(refused) = world.send(0, join(BOB, "bob")) else {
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
        let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(BOB))));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }

    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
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

    for kind in [join(BOB, "bob"), presence(ALICE, "alice"), chat(ALICE)] {
        let Err(refused) = world.send(0, kind) else {
            panic!("a full mailbox accepted a refusable command");
        };
        assert_eq!(refused.refusal, Refusal::Full);
    }
    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
    assert!(
        deliver.as_mut().poll(&mut context).is_ready(),
        "the leave used the headroom"
    );
    assert_eq!(world.registry.queued(ROOM), Some(ROOM_MAILBOX + 1));
    let Err(refused) = world.send(0, join(BOB, "bob")) else {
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
fn leave_for_an_absent_room_needs_nothing() {
    let world = World::new(64, 8);
    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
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
        rig.room.affiliations.get("alice@localhost"),
        Some(&Affiliation::Owner)
    );

    let again = rig.apply(join(ALICE, "alice"));
    let (joiner, created, _, _) = joined(&again.output);
    assert!(!created);
    assert!(joiner.visit > first_visit, "the rejoin is a new visit");
    assert_eq!(joiner.member.affiliation, Some(Affiliation::Owner));
    assert_eq!(joiner.member.role, Role::Moderator);
    let member = rig.room.members.iter().find(|m| &*m.real == ALICE).unwrap();
    assert_eq!(member.role, Role::Moderator);
    assert!(!rig.room.affiliations.contains_key("bob@localhost"));
}

#[test]
fn nick_conflict_and_same_jid_resync_are_distinguished() {
    let mut rig = Rig::new();
    rig.open_room();
    assert_eq!(rig.reply(join(BOB, "alice")), Some(Reply::Conflict));
    assert_eq!(rig.reply(join(ALICE_PHONE, "alice")), Some(Reply::Conflict));
    assert_eq!(rig.reply(join(ALICE, "other")), Some(Reply::NotAcceptable));
    let before = rig.snapshot();

    let resync = rig.apply(join(ALICE, "alice"));
    assert_eq!(resync.change, Change::None);
    assert!(resync.output.reply.is_none());
    let Some(Event::Resynced { joiner, members }) = &resync.output.event else {
        panic!("expected a resync");
    };
    assert_eq!(&*joiner.member.real, ALICE);
    assert_eq!(joiner.visit, rig.room.visits[ALICE].number);
    assert_eq!(nicks(members), ["alice"]);
    assert_eq!(rig.snapshot(), before, "a resync changes nothing");

    assert_eq!(rig.reply(presence(ALICE, "alice")), None);
    assert_eq!(
        rig.reply(presence(ALICE, "other")),
        Some(Reply::NotAcceptable)
    );
    assert_eq!(rig.reply(presence(BOB, "bob")), Some(Reply::NotJoined));
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn room_and_occupant_limits_reject() {
    let mut rig = Rig::with(2, 1_000_000, 2);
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
    world.send_to("one", 0, join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send_to("two", 0, join(BOB, "bob")) else {
        panic!("the room limit admitted a second room");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.detached.get(), 1);

    world.send_to("one", 0, unlock(ALICE)).unwrap();
    world.send_to("one", 0, join(CAROL, "carol")).unwrap();
    world.step();
    world.send_to("one", 0, leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.rooms(), 1, "the room still has an occupant");

    world.send_to("one", 0, leave(CAROL)).unwrap();
    world.step();
    assert_eq!(world.registry.rooms(), 0);
    world.send_to("two", 0, join(BOB, "bob")).unwrap();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
}

#[test]
fn detach_rejection_refuses_creation_and_releases_the_slot() {
    let world = World::new(1, 8);
    world.outbound.accepting.set(false);
    let Err(refused) = world.send(0, join(ALICE, "alice")) else {
        panic!("a rejected task still created a room");
    };
    assert_eq!(refused.refusal, Refusal::Unavailable);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));

    world.outbound.accepting.set(true);
    world.send(0, join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.rooms(), 1);

    let unbound = TestOutbound::new(None);
    let Err(refused) =
        world
            .registry
            .enqueue("other", world.command(0, join(BOB, "bob")), &unbound)
    else {
        panic!("a service without fan-out created a room");
    };
    assert_eq!(refused.refusal, Refusal::Unavailable);
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn refused_admission_changes_nothing() {
    let mut rig = Rig::with(1, 1, 256);
    let refused = rig.apply(join(ALICE, "alice"));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(refused.change, Change::None);
    assert!(refused.output.event.is_none());
    assert_eq!(rig.room.phase, Phase::Absent);
    assert!(rig.room.affiliations.is_empty());
    assert_eq!(rig.numbers.issued(), 0, "no visit number was consumed");

    let mut rig = Rig::with(1, 3, 256);
    let kept = rig.apply(join(ALICE, "alice"));
    assert!(kept.output.event.is_some());
    let before = rig.snapshot();
    for kind in [join(ALICE_PHONE, "phone"), join(ALICE, "alice")] {
        let refused = rig.apply(kind);
        assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
        assert!(refused.output.event.is_none());
        assert_eq!(rig.snapshot(), before);
    }
    drop(kept);
    let resync = rig.apply(join(ALICE, "alice"));
    assert!(matches!(resync.output.event, Some(Event::Resynced { .. })));
}

#[test]
fn refused_creation_in_the_actor_releases_the_room_slot() {
    let world = World::new(2, 8);
    let hog = world.fan_out.reserve(&[(lane(0), 999_999)]).unwrap();
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::ResourceConstraint));
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert_eq!(world.outbound.live(), 0);
    drop(hog);
}

#[test]
fn event_recipient_sets_match_membership_at_that_event() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, unlock(ALICE)).unwrap();
    world.send(1, join(BOB, "bob")).unwrap();
    world.send(0, join(CAROL, "carol")).unwrap();
    world.send(0, chat(ALICE)).unwrap();
    world.send(1, leave(BOB)).unwrap();
    world.send(0, chat(CAROL)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 7);

    let (_, created, members, targets) = joined(&outputs[0]);
    assert!(created && members.is_empty());
    assert!(targets.iter().all(|list| list.is_empty()));

    let (_, _, members, targets) = joined(&outputs[2]);
    assert_eq!(nicks(members), ["alice"]);
    assert_eq!(reals(&targets[0]), [ALICE]);
    assert!(targets[1].is_empty());

    let (_, _, members, targets) = joined(&outputs[3]);
    assert_eq!(nicks(members), ["alice", "bob"]);
    assert_eq!(reals(&targets[0]), [ALICE]);
    assert_eq!(reals(&targets[1]), [BOB]);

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
    assert_eq!(reals(&targets[0]), [ALICE, CAROL]);
    assert_eq!(reals(&targets[1]), [BOB]);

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
    assert_eq!(reals(&targets[0]), [ALICE, CAROL]);
    assert!(
        targets[1].is_empty(),
        "the leaver is not in its own audience"
    );

    let Some(Event::Message { targets, .. }) = &outputs[6].event else {
        panic!("expected a message event");
    };
    assert_eq!(reals(&targets[0]), [ALICE, CAROL]);
    assert!(targets[1].is_empty());
}

#[test]
fn submissions_use_the_reserved_weight_and_unmetered_leaves() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, unlock(ALICE)).unwrap();
    world.send(1, join(BOB, "bob")).unwrap();
    world.send(0, leave(BOB)).unwrap();
    world.step();

    let first: Vec<_> = world
        .fan_out
        .take_submissions(lane(0))
        .iter()
        .map(|submission| submission.weight)
        .collect();
    let second: Vec<_> = world
        .fan_out
        .take_submissions(lane(1))
        .iter()
        .map(|submission| submission.weight)
        .collect();
    assert_eq!(
        first,
        [Some(2), Some(1), Some(1), None],
        "alice's welcome, the unlock reply, bob's presence to alice, then bob's leave to alice"
    );
    assert_eq!(second, [Some(3), None]);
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
    assert_eq!(reals(&targets[0]), [ALICE]);
    assert!(removed.hold.is_none(), "removals are unmetered");
    assert!(!rig.room.visits.contains_key(BOB));
    assert_invariants(&rig.room);
}

#[test]
fn absent_phase_answers_like_a_missing_entry() {
    let cases = || -> Vec<(CommandKind<A>, Option<Reply>)> {
        vec![
            (presence(ALICE, "alice"), Some(Reply::NotJoined)),
            (leave(ALICE), None),
            (owner(ALICE, OwnerRequest::Get), Some(Reply::ItemNotFound)),
            (
                owner(ALICE, OwnerRequest::SubmitEmpty),
                Some(Reply::ItemNotFound),
            ),
            (
                owner(ALICE, OwnerRequest::SubmitFields),
                Some(Reply::ItemNotFound),
            ),
            (
                owner(ALICE, OwnerRequest::Cancel),
                Some(Reply::ItemNotFound),
            ),
            (chat(ALICE), Some(Reply::ItemNotFound)),
            (info(ALICE, InfoTarget::Room), Some(Reply::ItemNotFound)),
            (info(ALICE, InfoTarget::Occupant), Some(Reply::ItemNotFound)),
            (undeliverable(ALICE, 0), None),
        ]
    };
    let world = World::new(64, 8);
    for ((kind, expected), (missing, _)) in cases().into_iter().zip(cases()) {
        assert_eq!(missing.missing_reply(), expected);
        let mut rig = Rig::new();
        let before = rig.snapshot();
        let outcome = rig.apply(kind);
        assert_eq!(outcome.output.reply, expected);
        assert!(outcome.output.event.is_none());
        assert_eq!(rig.snapshot(), before);
        assert_eq!(rig.room.phase, Phase::Absent);

        let Err(refused) = world.send(0, missing) else {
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
        Some(Reply::RoomInfo)
    );
    rig.apply(unlock(ALICE));
    assert_eq!(
        rig.reply(info(BOB, InfoTarget::Room)),
        Some(Reply::RoomInfo)
    );
    assert_eq!(
        rig.reply(info(BOB, InfoTarget::Occupant)),
        Some(Reply::BadRequest)
    );
    assert_eq!(
        rig.reply(info(ALICE, InfoTarget::Occupant)),
        Some(Reply::Unsupported)
    );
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
    assert!(message.hold.is_some());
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

    let left = rig.apply(CommandKind::Leave {
        real: BOB.into(),
        status: Some("gone".into()),
    });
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
        world.send_to(room, 0, join(ALICE, "alice")).unwrap();
        world.step();
        numbers.push(joined(&world.outputs()[0]).0.visit);
        world.send_to(room, 0, leave(ALICE)).unwrap();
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
        world.send(0, join(real, nick)).unwrap();
    }
    assert_eq!(world.registry.entries(), 1);
    assert_eq!(world.registry.queued(ROOM), Some(3));
    assert_eq!(world.outbound.detached.get(), 1);
    world.step();
    assert_eq!(world.outbound.live(), 1);

    world.send_to("other", 0, join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.entries(), 2);
    assert_eq!(world.outbound.detached.get(), 2);
}

#[test]
fn i2_phase_is_not_absent_exactly_when_visits_exist() {
    walk(|room, _| {
        assert_eq!(room.phase != Phase::Absent, !room.visits.is_empty());
    });
}

#[test]
fn i3_owner_affiliation_is_written_by_the_creating_join_only() {
    let mut previous: Vec<(Box<str>, Affiliation)> = Vec::new();
    let mut rig = Rig::new();
    let mut rng = Lcg(7);
    for _ in 0..2_000 {
        let outcome = rig.apply_on(0, random_command(&mut rng));
        let current: Vec<_> = rig
            .room
            .affiliations
            .iter()
            .map(|(bare, affiliation)| (bare.clone(), *affiliation))
            .collect();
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
fn i6_apply_and_submission_share_one_actor_step() {
    let world = World::new(64, 8);
    let submissions = || -> usize {
        (0..2)
            .map(|index| world.fan_out.take_submissions(lane(index)).len())
            .sum()
    };
    for (kind, expected) in [
        (join(ALICE, "alice"), 1),
        (unlock(ALICE), 1),
        (join(BOB, "bob"), 2),
    ] {
        world.send(0, kind).unwrap();
        world.outbound.poll();
        assert_eq!(world.registry.queued(ROOM), Some(0));
        assert_eq!(
            submissions(),
            expected,
            "the command's sources were submitted in the poll that applied it"
        );
    }
    assert_eq!(world.outbound.live(), 1);
}

#[test]
fn actor_yields_to_the_runtime_after_a_batch_of_commands() {
    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, unlock(ALICE)).unwrap();
    for _ in 2..=YIELD_EVERY {
        world.send(0, chat(ALICE)).unwrap();
    }

    world.outbound.poll();
    assert_eq!(world.registry.queued(ROOM), Some(1));
    assert_eq!(
        world.fan_out.take_submissions(lane(0)).len(),
        YIELD_EVERY,
        "every command applied before the yield was submitted"
    );
    world.outbound.poll();
    assert_eq!(world.registry.queued(ROOM), Some(0));
    assert_eq!(world.fan_out.take_submissions(lane(0)).len(), 1);
}

#[test]
fn i7_no_lock_is_held_while_waiting_and_exit_follows_an_empty_mailbox() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(BOB))));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
    assert!(deliver.as_mut().poll(&mut context).is_pending());
    assert!(world.registry.is_unlocked(ROOM));
    world.step();
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    world.step();
    assert_eq!(world.registry.entries(), 0);
    world.outputs();

    let world = World::new(64, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.step();
    let registry = Arc::clone(&world.registry);
    let late_join = world.command(1, join(BOB, "bob"));
    *world.render.hook.lock() = Some(Box::new(move || {
        let outbound = TestOutbound::new(None);
        assert!(registry.enqueue(ROOM, late_join, &outbound).is_ok());
    }));
    world.send(0, leave(ALICE)).unwrap();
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
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, leave(ALICE)).unwrap();
    let barrier = Barrier::new(2);
    let late_join = world.command(1, join(BOB, "bob"));
    std::thread::scope(|scope| {
        let (registry, barrier) = (&world.registry, &barrier);
        scope.spawn(move || {
            let shard = registry.lock(ROOM);
            barrier.wait();
            let mailbox = shard.get(ROOM).unwrap();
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
    world.send_to("one", 0, join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send_to("two", 0, join(ALICE_PHONE, "phone")) else {
        panic!("a creator exceeded its room quota");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (1, 1));
    assert_eq!(world.outbound.detached.get(), 1);
    world.send_to("two", 0, join(BOB, "bob")).unwrap();

    let first = "x@remote.example/a";
    let second = "y@remote.example/b";
    world.send_to("three", 0, join(first, "x")).unwrap();
    let Err(refused) = world.send_to("four", 0, join(second, "y")) else {
        panic!("a remote domain exceeded its room quota through another account");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    world
        .send_to("five", 0, join("z@other.example/c", "z"))
        .unwrap();
    assert_eq!(world.registry.rooms(), 4);
}

#[test]
fn creator_quota_is_released_on_room_exit() {
    let world = World::new(16, 8);
    world.send_to("one", 0, join(ALICE, "alice")).unwrap();
    world.step();
    assert!(world.send_to("two", 0, join(ALICE, "alice")).is_err());
    world.send_to("one", 0, leave(ALICE)).unwrap();
    world.step();
    world.send_to("two", 0, join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn creator_quota_is_released_on_actor_death() {
    let world = World::new(16, 8);
    world.send_to("one", 0, join(ALICE, "alice")).unwrap();
    world.step();
    assert!(world.send_to("two", 0, join(ALICE, "alice")).is_err());
    world.outbound.kill();
    world.send_to("two", 0, join(ALICE, "alice")).unwrap();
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

fn random_command(rng: &mut Lcg) -> CommandKind<A> {
    const JIDS: [&str; 6] = [
        ALICE,
        ALICE_PHONE,
        BOB,
        CAROL,
        "carol@localhost/phone",
        "dave@localhost/desk",
    ];
    const NICKS: [&str; 4] = ["a", "b", "c", "d"];
    let real = JIDS[rng.below(6) as usize];
    let nick = NICKS[rng.below(4) as usize];
    match rng.below(10) {
        0..=3 => join(real, nick),
        4 | 5 => leave(real),
        6 => presence(real, nick),
        7 => owner(
            real,
            [
                OwnerRequest::Get,
                OwnerRequest::SubmitEmpty,
                OwnerRequest::SubmitFields,
                OwnerRequest::Cancel,
            ][rng.below(4) as usize],
        ),
        8 => undeliverable(real, rng.below(40)),
        _ => chat(real),
    }
}

fn walk(check: impl Fn(&Room, &Outcome<A>)) {
    let mut rig = Rig::with(3, 1_000_000, 3);
    let mut rng = Lcg(42);
    let mut last_issued = 0;
    for _ in 0..4_000 {
        let origin = u16::try_from(rng.below(3)).unwrap();
        let outcome = rig.apply_on(origin, random_command(&mut rng));
        check(&rig.room, &outcome);
        assert_invariants(&rig.room);
        let issued = rig.numbers.issued();
        assert!(issued >= last_issued);
        last_issued = issued;
    }
    assert!(last_issued > 50, "the walk must exercise many joins");
}

#[test]
fn reply_carries_the_senders_visit_number_from_before_the_command() {
    let mut rig = Rig::new();
    let alice = rig.apply(join(ALICE, "alice"));
    assert_eq!(alice.output.visit, None, "a join starts the visit");
    let alice_visit = rig.room.visits[ALICE].number;

    let refused = rig.apply(presence(ALICE, "other"));
    assert_eq!(refused.output.reply, Some(Reply::NotAcceptable));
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
    rig.apply(owner(ALICE, OwnerRequest::SubmitEmpty));
    assert!(!destroyed(&rig.apply(leave(ALICE))));
}

const WITCH: &str = "witch@remote.example/broom";
const HAG: &str = "hag@remote.example/cauldron";
const IMP: &str = "imp@remote.example/pit";
const HECATE: &str = "hecate@other.example/torch";

fn join_from(real: &str, nick: &str, remote: bool) -> CommandKind<A> {
    CommandKind::Join {
        real: real.into(),
        nick: nick.into(),
        presence: "<presence/>".into(),
        remote,
    }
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
    let origin = lane(0);
    let reply = Reservation::new(&[(origin, 1)], Arc::new(|_, _| {}));
    let request = Request {
        id: Some("id1".into()),
        kind: RequestKind::Presence { echo_muc: false },
        nick: Some("nick".into()),
        real: ALICE.into(),
        lang: Some("en".into()),
    };
    let leave = Command {
        origin,
        reply,
        request: Some(request),
        kind: CommandKind::Leave {
            real: ALICE.into(),
            status: Some("bye".into()),
        },
        charge: None,
    };
    assert_eq!(
        leave.queued_bytes(),
        COMMAND_BYTES + 3 + 4 + ALICE.len() + 2 + ALICE.len() + 3
    );

    let report = Command {
        request: None,
        kind: undeliverable(ALICE, 7),
        ..leave
    };
    assert_eq!(report.queued_bytes(), COMMAND_BYTES + ALICE.len());

    let CommandKind::Groupchat { message, .. } = chat(ALICE) else {
        unreachable!();
    };
    let reserved = message.reserved_bytes();
    let groupchat = Command {
        kind: CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
        ..report
    };
    assert_eq!(
        groupchat.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + reserved
    );
}

#[test]
fn a_refusal_after_the_room_charge_returns_it() {
    let probe = World::new(8, 8);
    let first = probe.command(0, join(ALICE, "alice")).queued_bytes();
    let second = probe.command(0, join(BOB, "bob")).queued_bytes();
    let world = World::with_budgets(8, 8, budgets(1 << 20, first + second));
    world.send_to("one", 0, join(ALICE, "alice")).unwrap();
    world.send_to("two", 0, join(BOB, "bob")).unwrap();
    assert_eq!(world.registry.service_queued_bytes(), first + second);

    let Err(refused) = world.send_to("one", 0, presence(ALICE, "alice")) else {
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
    let Err(refused) = world.send(0, join(ALICE, "alice")) else {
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
    let cost = world.command(0, join(ALICE, "alice")).queued_bytes();
    world.send(0, join(ALICE, "alice")).unwrap();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(cost));
    assert_eq!(world.registry.service_queued_bytes(), cost);
    world.step();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn leaves_are_charged_when_the_room_budget_is_full() {
    let probe = World::new(8, 8);
    let cost = probe.command(0, join(ALICE, "alice")).queued_bytes();
    let world = World::with_budgets(8, 8, budgets(cost, 1 << 20));
    world.send(0, join(ALICE, "alice")).unwrap();
    let Err(refused) = world.send(0, presence(ALICE, "alice")) else {
        panic!("a full room accepted a refusable command");
    };
    assert_eq!(refused.refusal, Refusal::Full);

    let mut context = Context::from_waker(Waker::noop());
    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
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
    world.send(0, join(ALICE, "alice")).unwrap();
    world.outbound.kill();

    let mut context = Context::from_waker(Waker::noop());
    let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(ALICE))));
    assert!(deliver.as_mut().poll(&mut context).is_ready());
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn a_cancelled_deliver_returns_its_charge() {
    let world = World::new(64, 8);
    fill_mailbox(&world);
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let mut deliver = Box::pin(world.registry.deliver(ROOM, world.command(0, leave(BOB))));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    let (room, service) = (
        world.registry.queued_bytes(ROOM).unwrap(),
        world.registry.service_queued_bytes(),
    );

    let command = world.command(0, leave(ALICE));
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
    world.send(0, join(ALICE, "alice")).unwrap();
    for _ in 0..3 {
        world.send(0, presence(ALICE, "alice")).unwrap();
    }
    assert!(world.registry.service_queued_bytes() > 0);

    world.outbound.kill();
    assert_eq!(world.registry.queued_bytes(ROOM), Some(0));
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn a_groupchat_stays_charged_until_its_output_drops() {
    let world = World::new(8, 8);
    world.send(0, join(ALICE, "alice")).unwrap();
    world.send(0, unlock(ALICE)).unwrap();
    world.send(0, chat(ALICE)).unwrap();
    world.step();
    assert!(
        world.registry.service_queued_bytes() > 0,
        "the rendered output keeps the payload charged"
    );
    world.send(0, leave(ALICE)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);
    assert!(world.registry.service_queued_bytes() > 0);

    world.outputs();
    assert!(
        world.registry.service_queued_bytes() > 0,
        "the lanes still hold the payload"
    );
    world.release_lanes();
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
        world.send_to(room, 0, join(real, nick)).unwrap();
        world.send_to(room, 0, unlock(real)).unwrap();
        world.send_to(room, 0, chat(real)).unwrap();
        world.send_to(room, 0, presence(real, nick)).unwrap();
        world
            .send_to(room, 0, info(real, InfoTarget::Room))
            .unwrap();
    }
    for room in ["a", "b"] {
        let leaver = if room == "a" { ALICE } else { BOB };
        let mut context = Context::from_waker(Waker::noop());
        let mut deliver = Box::pin(
            world
                .registry
                .deliver(room, world.command(0, leave(leaver))),
        );
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    world.send_to("c", 0, leave(CAROL)).unwrap();
    world.step();
    assert_eq!(world.registry.entries(), 0);
    world.outputs();
    world.release_lanes();
    assert_eq!(world.registry.service_queued_bytes(), 0);
}

#[test]
fn an_account_at_its_visit_cap_is_refused_and_keeps_its_visits() {
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(2, 100));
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
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(100, 2));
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
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(100, 2));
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
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(1, 1));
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
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(4, 4));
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
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(4, 4));
    rig.open_room();
    rig.apply(join_from(WITCH, "witch", true));
    rig.apply(join_from(BOB, "bob", false));
    assert_eq!(held(&rig, WITCH), (1, 1));

    let Rig { room, visitors, .. } = rig;
    drop(room);
    assert!(visitors.is_empty());
}

#[test]
fn a_join_refused_for_lane_space_returns_its_visit_hold() {
    let mut rig = Rig::with_visitors(1, 1, 256, Visitors::new(4, 4));
    let refused = rig.apply(join_from(WITCH, "witch", true));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(held(&rig, WITCH), (0, 0));
    assert!(rig.room.is_vacant());
}

#[test]
fn a_resync_is_not_refused_at_the_cap() {
    let mut rig = Rig::with_visitors(2, 1_000_000, 256, Visitors::new(1, 1));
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
    world.send(0, join_from(WITCH, "witch", true)).unwrap();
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
    let visitors = Arc::new(Visitors::new(2, 1));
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
    let visitors = Arc::new(Visitors::new(4, 4));
    let hold = visitors
        .acquire(&Arc::from("remote.example/relay"), true)
        .unwrap();
    assert_eq!(visitors.held("remote.example", "remote.example"), (1, 1));
    drop(hold);
    assert!(visitors.is_empty());
}
