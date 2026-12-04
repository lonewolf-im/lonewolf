// SPDX-License-Identifier: Apache-2.0

mod actor;
mod budget;
mod registry;
#[cfg(test)]
mod tests;
mod visitors;

pub(super) use budget::{Charge, Payload, QueueBudgets};
pub(super) use registry::{Refusal, Refused, Registry};
use visitors::VisitorHold;
pub(super) use visitors::Visitors;

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::RoutedStanza;

use budget::COMMAND_BYTES;

use super::Limits;
use crate::service::{FanOut, LaneId, Reservation, StanzaSource};

pub(super) const ROOM_MAILBOX: usize = 256;
pub(super) const RELIABLE_HEADROOM: usize = 32;
pub(super) const OWNER_HEADROOM: usize = 4;
pub(super) const MAX_REQUEST_ID_BYTES: usize = 1_024;
/// Never issued as a visit number.
pub(super) const NO_VISIT: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Phase {
    Absent,
    Locked,
    Open,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Affiliation {
    Owner,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Role {
    Moderator,
    Participant,
}

/// Issues visit numbers that never repeat within one conference service.
#[derive(Default)]
pub(super) struct VisitNumbers(AtomicU64);

impl VisitNumbers {
    fn next(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }

    #[cfg(test)]
    fn issued(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

struct Visit {
    number: u64,
    nick: Arc<str>,
    #[cfg_attr(not(test), expect(dead_code, reason = "Only tests read it."))]
    role: Role,
    lane: LaneId,
    /// Releases the visitor slot, so every path that removes a visit returns it.
    _hold: VisitorHold,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Member {
    pub(super) nick: Arc<str>,
    pub(super) real: Arc<str>,
    pub(super) affiliation: Option<Affiliation>,
    pub(super) role: Role,
    pub(super) presence: Arc<str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Target {
    pub(super) real: Arc<str>,
    pub(super) visit: u64,
    pub(super) sees_jids: bool,
}

/// Broadcast recipients, one list per lane.
pub(super) type Targets = Box<[Arc<Vec<Target>>]>;

/// State of one room. Owned by one actor, so it needs no lock.
pub(super) struct Room {
    phase: Phase,
    affiliations: BTreeMap<Box<str>, Affiliation>,
    visits: HashMap<Box<str>, Visit>,
    nicks: HashMap<Arc<str>, Box<str>>,
    members: Arc<Vec<Member>>,
    targets: Targets,
    numbers: Arc<VisitNumbers>,
    visitors: Arc<Visitors>,
    scratch: Vec<(LaneId, u32)>,
}

/// What the renderer needs to answer the stanza behind a command. Holds no stanza and no arena.
pub(super) struct Request {
    pub(super) id: Option<Box<str>>,
    pub(super) kind: RequestKind,
    /// The addressed nick when `to` is an occupant JID.
    pub(super) nick: Option<Arc<str>>,
    pub(super) real: Arc<str>,
    /// The language of a leave, which its status text is written in.
    pub(super) lang: Option<Box<str>>,
}

impl fmt::Debug for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Request")
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RequestKind {
    Presence { echo_muc: bool },
    Iq,
    Message,
}

pub(super) struct Command<A: ChunkAllocator> {
    pub(super) origin: LaneId,
    /// One stanza on the origin lane, so the actor can always answer without waiting.
    pub(super) reply: Reservation,
    /// None only for an undeliverable report.
    pub(super) request: Option<Request>,
    pub(super) kind: CommandKind<A>,
    /// Set by the registry once the command is queued.
    pub(super) charge: Option<Charge>,
}

/// `real` is the sender's normalized full JID.
pub(super) enum CommandKind<A: ChunkAllocator> {
    /// A presence carrying the `muc` element.
    Join {
        real: Arc<str>,
        nick: Arc<str>,
        presence: Arc<str>,
        /// The sender's domain is not a host this server serves.
        remote: bool,
    },
    /// An available presence without the `muc` element.
    Presence {
        real: Arc<str>,
        nick: Arc<str>,
    },
    Leave {
        real: Arc<str>,
        status: Option<Arc<str>>,
    },
    Owner {
        real: Arc<str>,
        request: OwnerRequest,
    },
    Groupchat {
        real: Arc<str>,
        message: RoutedStanza<A>,
    },
    Info {
        real: Arc<str>,
        target: InfoTarget,
    },
    Undeliverable {
        real: Arc<str>,
        visit: u64,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum OwnerRequest {
    Get,
    SubmitEmpty,
    SubmitFields,
    Cancel,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum InfoTarget {
    Room,
    RoomItems,
    Occupant,
}

impl<A: ChunkAllocator> Command<A> {
    /// The bytes this command keeps queued: a fixed cost, its strings and any stanza it holds.
    pub(super) fn queued_bytes(&self) -> usize {
        let request = self.request.as_ref().map_or(0, |request| {
            len(request.id.as_deref())
                + len(request.nick.as_deref())
                + request.real.len()
                + len(request.lang.as_deref())
        });
        let kind = match &self.kind {
            CommandKind::Join {
                real,
                nick,
                presence,
                ..
            } => real.len() + nick.len() + presence.len(),
            CommandKind::Presence { real, nick } => real.len() + nick.len(),
            CommandKind::Leave { real, status } => real.len() + len(status.as_deref()),
            CommandKind::Groupchat { real, message } => real.len() + message.reserved_bytes(),
            CommandKind::Owner { real, .. }
            | CommandKind::Info { real, .. }
            | CommandKind::Undeliverable { real, .. } => real.len(),
        };
        COMMAND_BYTES + request + kind
    }
}

fn len(text: Option<&str>) -> usize {
    text.map_or(0, str::len)
}

impl<A: ChunkAllocator> CommandKind<A> {
    /// The sender's normalized full JID.
    pub(super) fn real(&self) -> &str {
        match self {
            Self::Join { real, .. }
            | Self::Presence { real, .. }
            | Self::Leave { real, .. }
            | Self::Owner { real, .. }
            | Self::Groupchat { real, .. }
            | Self::Info { real, .. }
            | Self::Undeliverable { real, .. } => real,
        }
    }

    /// The answer for a room that has no registry entry or is in phase `Absent`.
    /// None when the command needs no answer or creates the room.
    pub(super) fn missing_reply(&self) -> Option<Reply> {
        match self {
            Self::Presence { .. } => Some(Reply::NotJoined),
            Self::Owner { .. } | Self::Groupchat { .. } | Self::Info { .. } => {
                Some(Reply::ItemNotFound)
            }
            Self::Join { .. } | Self::Leave { .. } | Self::Undeliverable { .. } => None,
        }
    }
}

/// One stanza to the sender, named by its cause. The renderer picks the stanza type and error class.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Reply {
    /// Unavailable presence from the occupant JID with status 110, 307 and 333.
    NotJoined,
    ItemNotFound,
    Conflict,
    NotAcceptable,
    Forbidden,
    BadRequest,
    /// The room is at `max_occupants_per_room`.
    RoomFull,
    /// Lane admission failed.
    ResourceConstraint,
    /// An occupant-addressed request from an occupant.
    Unsupported,
    /// An empty IQ result.
    Done,
    /// An IQ result with an empty configuration query.
    Configuration,
    /// A `disco#info` result for the room.
    RoomInfo,
    /// An empty `disco#items` result for the room.
    RoomItems,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Change {
    None,
    Created,
    Joined,
    Left,
    Removed,
    Unlocked,
    Cancelled,
}

/// One visit, as the event sees it.
#[derive(Clone, Debug)]
pub(super) struct Occupant {
    pub(super) member: Member,
    pub(super) visit: u64,
    pub(super) lane: LaneId,
}

/// What the room tells its occupants. Membership lists are the ones the event applies to.
pub(super) enum Event<A: ChunkAllocator> {
    /// To the joiner, on its lane: the presence of every row in `members`, the joiner's own and the subject.
    /// To each of `targets`: the joiner's presence.
    /// `members` and `targets` do not contain the joiner.
    Joined {
        joiner: Occupant,
        created: bool,
        members: Arc<Vec<Member>>,
        targets: Targets,
    },
    /// To the joiner only. `members` still contains the joiner's row, which is skipped.
    Resynced {
        joiner: Occupant,
        members: Arc<Vec<Member>>,
    },
    /// To the leaver when `notify_leaver`, and to each of `targets`, which no longer holds the leaver.
    /// `destroyed` is set when this leave emptied a locked room, which the leaver is told with the destroy form.
    Departed {
        leaver: Occupant,
        status: Option<Arc<str>>,
        notify_leaver: bool,
        destroyed: bool,
        targets: Targets,
    },
    /// To every visit in `targets`, from its own row in `members`.
    Cancelled {
        members: Arc<Vec<Member>>,
        targets: Targets,
    },
    /// To every visit in `targets`, the sender included.
    Message {
        nick: Arc<str>,
        message: Arc<Payload<A>>,
        targets: Targets,
    },
}

/// What one command asks the renderer to deliver.
pub(super) struct Output<A: ChunkAllocator> {
    pub(super) origin: LaneId,
    pub(super) reply: Option<Reply>,
    /// Moved from the command unchanged.
    pub(super) request: Option<Request>,
    /// The sender's visit number before the command ran.
    pub(super) visit: Option<u64>,
    pub(super) event: Option<Event<A>>,
}

pub(super) struct Outcome<A: ChunkAllocator> {
    pub(super) change: Change,
    pub(super) occupants: usize,
    /// Weight taken for the output: the event's lanes for a metered event, the reply slot otherwise.
    pub(super) hold: Option<Reservation>,
    pub(super) output: Output<A>,
}

pub(super) struct Sourced<A: ChunkAllocator> {
    pub(super) lane: LaneId,
    /// None submits the source unmetered.
    pub(super) weight: Option<u32>,
    pub(super) source: Box<dyn StanzaSource<A>>,
}

pub(super) trait Render<A: ChunkAllocator>: Send + Sync {
    /// Turns one output into sources: at most one undeclared source per lane, plus, on the joiner's lane,
    /// the joiner's source, which declares `StanzaSource::single_recipient`.
    /// A reply declares it too, unless the sender holds no visit.
    /// A metered source weighs the stanzas it yields and draws on the outcome's hold.
    /// `room` is the room's bare JID.
    fn sources(
        &self,
        room: &Arc<str>,
        fan_out: &Arc<dyn FanOut<A>>,
        output: Output<A>,
        into: &mut Vec<Sourced<A>>,
    );
}

struct Ctx<'a, A: ChunkAllocator> {
    origin: LaneId,
    slot: Reservation,
    fan_out: &'a dyn FanOut<A>,
    limits: &'a Limits,
}

impl<A: ChunkAllocator> Ctx<'_, A> {
    fn answer(self, reply: Reply) -> Outcome<A> {
        Outcome {
            change: Change::None,
            occupants: 0,
            hold: Some(self.slot),
            output: Output {
                origin: self.origin,
                reply: Some(reply),
                request: None,
                visit: None,
                event: None,
            },
        }
    }

    fn quiet(self) -> Outcome<A> {
        Outcome {
            change: Change::None,
            occupants: 0,
            hold: None,
            output: Output {
                origin: self.origin,
                reply: None,
                request: None,
                visit: None,
                event: None,
            },
        }
    }

    fn changed(self, change: Change, reply: Reply) -> Outcome<A> {
        Outcome {
            change,
            ..self.answer(reply)
        }
    }

    fn unmetered(self, change: Change, event: Event<A>) -> Outcome<A> {
        Outcome {
            change,
            occupants: 0,
            hold: None,
            output: Output {
                origin: self.origin,
                reply: None,
                request: None,
                visit: None,
                event: Some(event),
            },
        }
    }

    fn metered(self, change: Change, hold: Reservation, event: Event<A>) -> Outcome<A> {
        Outcome {
            hold: Some(hold),
            ..self.unmetered(change, event)
        }
    }
}

fn bare_jid(full: &str) -> &str {
    full.split_once('/').map_or(full, |(bare, _)| bare)
}

/// The domain of a full or bare JID.
pub(super) fn domain_of(full: &str) -> &str {
    let bare = bare_jid(full);
    bare.split_once('@').map_or(bare, |(_, domain)| domain)
}

pub(super) fn weight(count: usize) -> u32 {
    u32::try_from(count).unwrap_or(u32::MAX)
}

pub(super) fn lane_at(index: usize) -> LaneId {
    LaneId::new(u16::try_from(index).unwrap_or(u16::MAX))
}

impl Room {
    pub(super) fn new(lanes: usize, numbers: Arc<VisitNumbers>, visitors: Arc<Visitors>) -> Self {
        let lanes = lanes.min(usize::from(u16::MAX) + 1);
        Self {
            phase: Phase::Absent,
            affiliations: BTreeMap::new(),
            visits: HashMap::new(),
            nicks: HashMap::new(),
            members: Arc::default(),
            targets: (0..lanes).map(|_| Arc::default()).collect(),
            numbers,
            visitors,
            scratch: Vec::new(),
        }
    }

    pub(super) fn is_vacant(&self) -> bool {
        self.visits.is_empty()
    }

    /// Applies one command and reserves lane weight before it mutates.
    /// A refused admission leaves the room and the visit numbers unchanged.
    pub(super) fn apply<A: ChunkAllocator>(
        &mut self,
        command: Command<A>,
        fan_out: &dyn FanOut<A>,
        limits: &Limits,
    ) -> Outcome<A> {
        let Command {
            origin,
            reply,
            request,
            kind,
            charge,
        } = command;
        let visit = self.visits.get(kind.real()).map(|visit| visit.number);
        let ctx = Ctx {
            origin,
            slot: reply,
            fan_out,
            limits,
        };
        let mut outcome = if self.phase == Phase::Absent
            && !matches!(kind, CommandKind::Join { .. })
        {
            match kind.missing_reply() {
                Some(reply) => ctx.answer(reply),
                None => ctx.quiet(),
            }
        } else {
            match kind {
                CommandKind::Join {
                    real,
                    nick,
                    presence,
                    remote,
                } => self.join(ctx, real, nick, presence, remote),
                CommandKind::Presence { real, nick } => self.presence(ctx, &real, &nick),
                CommandKind::Leave { real, status } => self.leave(ctx, &real, status),
                CommandKind::Owner { real, request } => self.owner(ctx, &real, request),
                CommandKind::Groupchat { real, message } => {
                    self.groupchat(ctx, &real, message, charge)
                }
                CommandKind::Info { real, target } => self.info(ctx, &real, target),
                CommandKind::Undeliverable { real, visit } => self.undeliverable(ctx, &real, visit),
            }
        };
        outcome.occupants = self.visits.len();
        outcome.output.request = request;
        outcome.output.visit = visit;
        outcome
    }

    fn is_owner(&self, bare: &str) -> bool {
        self.affiliations.get(bare) == Some(&Affiliation::Owner)
    }

    fn join<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: Arc<str>,
        nick: Arc<str>,
        presence: Arc<str>,
        remote: bool,
    ) -> Outcome<A> {
        if self.phase == Phase::Absent {
            return self.admit(ctx, real, nick, presence, true, remote);
        }
        let owner = self.is_owner(bare_jid(&real));
        if self.phase == Phase::Locked && !owner {
            return ctx.answer(Reply::ItemNotFound);
        }
        if let Some(visit) = self.visits.get(&*real) {
            return if visit.nick == nick {
                self.resync(ctx, &real)
            } else {
                ctx.answer(Reply::NotAcceptable)
            };
        }
        if self.nicks.contains_key(&*nick) {
            return ctx.answer(Reply::Conflict);
        }
        let headroom = if owner { OWNER_HEADROOM } else { 0 };
        if self.visits.len() >= ctx.limits.max_occupants_per_room.get() + headroom {
            return ctx.answer(Reply::RoomFull);
        }
        self.admit(ctx, real, nick, presence, false, remote)
    }

    fn admit<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: Arc<str>,
        nick: Arc<str>,
        presence: Arc<str>,
        created: bool,
        remote: bool,
    ) -> Outcome<A> {
        let Some(visit_hold) = self.visitors.acquire(&real, remote) else {
            return ctx.answer(Reply::ResourceConstraint);
        };
        let welcome = (ctx.origin, weight(self.members.len() + 2));
        let Some(hold) = self.reserve(ctx.fan_out, welcome, true) else {
            return ctx.answer(Reply::ResourceConstraint);
        };
        let members = Arc::clone(&self.members);
        let targets = self.targets.clone();
        if created {
            self.phase = Phase::Locked;
            self.affiliations
                .insert(bare_jid(&real).into(), Affiliation::Owner);
        }
        let joiner = self.add_visit(ctx.origin, real, nick, presence, visit_hold);
        let change = if created {
            Change::Created
        } else {
            Change::Joined
        };
        ctx.metered(
            change,
            hold,
            Event::Joined {
                joiner,
                created,
                members,
                targets,
            },
        )
    }

    fn resync<A: ChunkAllocator>(&mut self, ctx: Ctx<'_, A>, real: &str) -> Outcome<A> {
        let Some(visit) = self.visits.get(real) else {
            return ctx.quiet();
        };
        let (number, lane) = (visit.number, visit.lane);
        let Some(member) = self.members.iter().find(|member| &*member.real == real) else {
            return ctx.quiet();
        };
        let joiner = Occupant {
            member: member.clone(),
            visit: number,
            lane,
        };
        let welcome = (lane, weight(self.members.len() + 1));
        let Some(hold) = self.reserve(ctx.fan_out, welcome, false) else {
            return ctx.answer(Reply::ResourceConstraint);
        };
        let members = Arc::clone(&self.members);
        ctx.metered(Change::None, hold, Event::Resynced { joiner, members })
    }

    fn reserve<A: ChunkAllocator>(
        &mut self,
        fan_out: &dyn FanOut<A>,
        welcome: (LaneId, u32),
        broadcast: bool,
    ) -> Option<Reservation> {
        self.scratch.clear();
        if broadcast {
            for (index, targets) in self.targets.iter().enumerate() {
                if !targets.is_empty() {
                    self.scratch.push((lane_at(index), weight(targets.len())));
                }
            }
        }
        if welcome.1 > 0 {
            self.scratch.push(welcome);
        }
        fan_out.reserve(&self.scratch)
    }

    fn add_visit(
        &mut self,
        lane: LaneId,
        real: Arc<str>,
        nick: Arc<str>,
        presence: Arc<str>,
        hold: VisitorHold,
    ) -> Occupant {
        let affiliation = self.affiliations.get(bare_jid(&real)).copied();
        let role = if affiliation.is_some() {
            Role::Moderator
        } else {
            Role::Participant
        };
        let number = self.numbers.next();
        self.visits.insert(
            (&*real).into(),
            Visit {
                number,
                nick: Arc::clone(&nick),
                role,
                lane,
                _hold: hold,
            },
        );
        self.nicks.insert(Arc::clone(&nick), (&*real).into());
        let member = Member {
            nick,
            real: Arc::clone(&real),
            affiliation,
            role,
            presence,
        };
        Arc::make_mut(&mut self.members).push(member.clone());
        if let Some(targets) = self.targets.get_mut(usize::from(lane.get())) {
            Arc::make_mut(targets).push(Target {
                real,
                visit: number,
                sees_jids: role == Role::Moderator,
            });
        }
        Occupant {
            member,
            visit: number,
            lane,
        }
    }

    fn remove_visit(&mut self, real: &str) -> Option<Occupant> {
        let visit = self.visits.remove(real)?;
        self.nicks.remove(&*visit.nick);
        let members = Arc::make_mut(&mut self.members);
        let position = members.iter().position(|member| &*member.real == real)?;
        let member = members.remove(position);
        if let Some(targets) = self.targets.get_mut(usize::from(visit.lane.get())) {
            let targets = Arc::make_mut(targets);
            if let Some(position) = targets.iter().position(|t| t.visit == visit.number) {
                targets.remove(position);
            }
        }
        if self.visits.is_empty() {
            self.reset();
        }
        Some(Occupant {
            member,
            visit: visit.number,
            lane: visit.lane,
        })
    }

    fn reset(&mut self) {
        self.phase = Phase::Absent;
        self.affiliations.clear();
    }

    fn presence<A: ChunkAllocator>(&self, ctx: Ctx<'_, A>, real: &str, nick: &str) -> Outcome<A> {
        match self.visits.get(real) {
            Some(visit) if &*visit.nick == nick => ctx.quiet(),
            Some(_) => ctx.answer(Reply::NotAcceptable),
            None => ctx.answer(Reply::NotJoined),
        }
    }

    fn leave<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: &str,
        status: Option<Arc<str>>,
    ) -> Outcome<A> {
        let destroyed = self.phase == Phase::Locked && self.visits.len() == 1;
        match self.remove_visit(real) {
            Some(leaver) => {
                let event = self.departed(leaver, status, true, destroyed);
                ctx.unmetered(Change::Left, event)
            }
            None => ctx.quiet(),
        }
    }

    fn undeliverable<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: &str,
        number: u64,
    ) -> Outcome<A> {
        if self
            .visits
            .get(real)
            .is_none_or(|visit| visit.number != number)
        {
            return ctx.quiet();
        }
        let destroyed = self.phase == Phase::Locked && self.visits.len() == 1;
        match self.remove_visit(real) {
            Some(leaver) => {
                let event = self.departed(leaver, None, false, destroyed);
                ctx.unmetered(Change::Removed, event)
            }
            None => ctx.quiet(),
        }
    }

    fn departed<A: ChunkAllocator>(
        &self,
        leaver: Occupant,
        status: Option<Arc<str>>,
        notify_leaver: bool,
        destroyed: bool,
    ) -> Event<A> {
        Event::Departed {
            leaver,
            status,
            notify_leaver,
            destroyed,
            targets: self.targets.clone(),
        }
    }

    fn owner<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: &str,
        request: OwnerRequest,
    ) -> Outcome<A> {
        if !self.is_owner(bare_jid(real)) {
            return ctx.answer(if self.phase == Phase::Open {
                Reply::Forbidden
            } else {
                Reply::ItemNotFound
            });
        }
        match request {
            OwnerRequest::Get => ctx.answer(Reply::Configuration),
            OwnerRequest::SubmitFields => ctx.answer(Reply::NotAcceptable),
            OwnerRequest::SubmitEmpty => {
                let unlocked = self.phase == Phase::Locked;
                self.phase = Phase::Open;
                let change = if unlocked {
                    Change::Unlocked
                } else {
                    Change::None
                };
                ctx.changed(change, Reply::Done)
            }
            OwnerRequest::Cancel if self.phase == Phase::Locked => self.cancel(ctx),
            OwnerRequest::Cancel => ctx.answer(Reply::Done),
        }
    }

    fn cancel<A: ChunkAllocator>(&mut self, ctx: Ctx<'_, A>) -> Outcome<A> {
        let members = std::mem::take(&mut self.members);
        let empty = self.targets.iter().map(|_| Arc::default()).collect();
        let targets = std::mem::replace(&mut self.targets, empty);
        self.visits.clear();
        self.nicks.clear();
        self.reset();
        let outcome = ctx.changed(Change::Cancelled, Reply::Done);
        Outcome {
            output: Output {
                event: Some(Event::Cancelled { members, targets }),
                ..outcome.output
            },
            ..outcome
        }
    }

    fn groupchat<A: ChunkAllocator>(
        &mut self,
        ctx: Ctx<'_, A>,
        real: &str,
        message: RoutedStanza<A>,
        charge: Option<Charge>,
    ) -> Outcome<A> {
        if self.phase != Phase::Open {
            return ctx.answer(Reply::ItemNotFound);
        }
        let Some(nick) = self.visits.get(real).map(|visit| Arc::clone(&visit.nick)) else {
            return ctx.answer(Reply::NotAcceptable);
        };
        let Some(hold) = self.reserve(ctx.fan_out, (ctx.origin, 0), true) else {
            return ctx.answer(Reply::ResourceConstraint);
        };
        let targets = self.targets.clone();
        ctx.metered(
            Change::None,
            hold,
            Event::Message {
                nick,
                message: Arc::new(Payload::new(message, charge)),
                targets,
            },
        )
    }

    fn info<A: ChunkAllocator>(
        &self,
        ctx: Ctx<'_, A>,
        real: &str,
        target: InfoTarget,
    ) -> Outcome<A> {
        if self.phase == Phase::Locked && !self.is_owner(bare_jid(real)) {
            return ctx.answer(Reply::ItemNotFound);
        }
        ctx.answer(match target {
            InfoTarget::Room => Reply::RoomInfo,
            InfoTarget::RoomItems => Reply::RoomItems,
            InfoTarget::Occupant if self.visits.contains_key(real) => Reply::Unsupported,
            InfoTarget::Occupant => Reply::BadRequest,
        })
    }
}
