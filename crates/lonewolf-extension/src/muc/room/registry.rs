// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Instant;

use async_channel::{Receiver, Sender, TrySendError};
use lonewolf_util::arena::ChunkAllocator;
use parking_lot::{Mutex as PlMutex, MutexGuard as PlMutexGuard};

use super::actor::{self, Actor};
use super::budget::{Charge, QueueBudgets, QueueBytes};
use super::facts::Facts;
use super::forgotten::Condemned;
use super::senders::InvitationSenders;
use super::visitors::{MAX_VISITS_PER_ACCOUNT, VISITS_PER_DOMAIN_DIVISOR, Visitors};
use super::{
    Command, CommandKind, DormantRoom, Listing, PendingIq, PendingIqs, RELIABLE_HEADROOM,
    ROOM_MAILBOX, Render, Room, RoomRecord, RoomStore, StoredAffiliation, VisitNumbers, bare_jid,
    domain_of,
};
use crate::muc::Limits;
use crate::muc::metrics::MucMetrics;
use crate::service::{RoomFacts, ServiceOutbound, ServiceSender};

const SHARDS: usize = 16;
const ROOMS_PER_CREATOR_DIVISOR: usize = 16;

pub(in crate::muc) struct Mailbox<A: ChunkAllocator> {
    pub(super) sender: Sender<Command<A>>,
    bytes: Arc<QueueBytes>,
    pending: Arc<PlMutex<PendingIqs>>,
    condemned: Arc<Condemned>,
    facts: Arc<Facts>,
}

/// A persistent room without visits and without an actor, which keeps its room slot.
pub(in crate::muc) struct Dormant {
    room: DormantRoom,
    slot: Slot,
}

pub(in crate::muc) enum Entry<A: ChunkAllocator> {
    Running(Mailbox<A>),
    Dormant(Box<Dormant>),
}

pub(in crate::muc) type Shard<A> = HashMap<Box<str>, Entry<A>>;

/// Makes the store of an actor that starts, from the registry's conference domain.
pub(in crate::muc) type StoreSource<'a> = &'a dyn Fn(&Arc<str>) -> Arc<dyn RoomStore>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Refusal {
    /// No room has this ID and the command does not create one.
    Absent,
    /// The room mailbox is full.
    Full,
    /// The service holds `max_rooms` rooms, or the creator holds its share of them.
    Exhausted,
    /// No sender is available or the actor could not start.
    Unavailable,
}

pub(in crate::muc) struct Refused<A: ChunkAllocator> {
    pub(in crate::muc) refusal: Refusal,
    pub(in crate::muc) command: Box<Command<A>>,
}

/// What ending a room for the operator did.
pub(in crate::muc) enum Ended {
    /// No room holds the ID.
    Nothing,
    /// A dormant room was removed, with its room slot and creator place.
    Removed,
    /// The room's actor ends it before its next command. The receiver yields whether a room was ended.
    Condemned(Receiver<bool>),
}

impl<A: ChunkAllocator> fmt::Debug for Refused<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Refused")
            .field("refusal", &self.refusal)
            .finish_non_exhaustive()
    }
}

struct Shared<A: ChunkAllocator> {
    domain: Arc<str>,
    limits: Limits,
    hasher: RandomState,
    shards: Box<[PlMutex<Shard<A>>]>,
    rooms: Arc<Rooms>,
    numbers: Arc<VisitNumbers>,
    visitors: Arc<Visitors>,
    invitation_senders: Arc<InvitationSenders>,
    budgets: QueueBudgets,
    service_bytes: Arc<QueueBytes>,
    render: Arc<dyn Render<A>>,
    listing: Arc<Listing>,
    metrics: Arc<MucMetrics>,
    /// Set once the server stops. Read under a shard lock, so a room that starts before is always closed.
    closing: AtomicBool,
}

impl<A: ChunkAllocator> Shared<A> {
    fn slot(&self, room: &str) -> &PlMutex<Shard<A>> {
        &self.shards[self.hasher.hash_one(room) as usize % self.shards.len()]
    }

    fn shard(&self, room: &str) -> PlMutexGuard<'_, Shard<A>> {
        self.slot(room).lock()
    }
}

/// Finds or creates the actor of each room on one conference domain.
pub(in crate::muc) struct Registry<A: ChunkAllocator> {
    shared: Arc<Shared<A>>,
}

impl<A: ChunkAllocator> Clone for Registry<A> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<A: ChunkAllocator> Registry<A> {
    pub(in crate::muc) fn new(
        domain: Arc<str>,
        limits: Limits,
        render: Arc<dyn Render<A>>,
        budgets: QueueBudgets,
        metrics: Arc<MucMetrics>,
    ) -> Self {
        let per_domain = (limits
            .max_rooms
            .get()
            .saturating_mul(limits.max_occupants_per_room.get())
            / VISITS_PER_DOMAIN_DIVISOR)
            .max(1);
        Self {
            shared: Arc::new(Shared {
                domain,
                limits,
                hasher: RandomState::new(),
                shards: (0..SHARDS).map(|_| PlMutex::default()).collect(),
                rooms: Arc::new(Rooms::new(Arc::clone(&metrics))),
                numbers: Arc::default(),
                visitors: Arc::new(Visitors::new(
                    MAX_VISITS_PER_ACCOUNT,
                    per_domain,
                    Arc::clone(&metrics),
                )),
                invitation_senders: Arc::default(),
                budgets,
                service_bytes: Arc::default(),
                render,
                listing: Arc::default(),
                metrics,
                closing: AtomicBool::new(false),
            }),
        }
    }

    pub(in crate::muc) fn domain(&self) -> &Arc<str> {
        &self.shared.domain
    }

    /// The open public rooms of this conference domain.
    pub(in crate::muc) fn listing(&self) -> &Listing {
        &self.shared.listing
    }

    #[cfg(test)]
    pub(in crate::muc) fn rooms(&self) -> usize {
        self.shared.rooms.held.load(Ordering::Relaxed)
    }

    /// Enqueues a refusable command without waiting. Only a join creates the room, and any command starts the actor
    /// of a dormant room. Refuses every command once the service closes.
    pub(in crate::muc) fn enqueue(
        &self,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
        store: StoreSource<'_>,
    ) -> Result<(), Refused<A>> {
        let mut shard = self.shared.shard(room);
        if self.shared.closing.load(Ordering::Relaxed) {
            return Err(refused(Refusal::Unavailable, command));
        }
        let command = match shard.get(room) {
            None => command,
            Some(Entry::Dormant(_)) => {
                let Some(Entry::Dormant(dormant)) = shard.remove(room) else {
                    return Err(refused(Refusal::Unavailable, command));
                };
                return self.wake(&mut shard, room, dormant, command, outbound, store);
            }
            Some(Entry::Running(mailbox)) if mailbox.sender.is_closed() => {
                shard.remove(room);
                command
            }
            Some(Entry::Running(mailbox)) if mailbox.sender.len() >= ROOM_MAILBOX => {
                return Err(refused(Refusal::Full, command));
            }
            Some(Entry::Running(mailbox)) => {
                let Some(charge) = Charge::try_new(
                    command.queued_bytes(),
                    &mailbox.bytes,
                    &self.shared.service_bytes,
                    self.shared.budgets,
                ) else {
                    return Err(refused(Refusal::Full, command));
                };
                let command = Command {
                    charge: Some(charge),
                    ..command
                };
                match mailbox.sender.try_send(command) {
                    Ok(()) => return Ok(()),
                    Err(TrySendError::Full(command)) => {
                        return Err(refused(Refusal::Full, uncharged(command)));
                    }
                    Err(TrySendError::Closed(command)) => {
                        shard.remove(room);
                        uncharged(command)
                    }
                }
            }
        };
        if !matches!(command.kind, CommandKind::Join { .. }) {
            return Err(refused(Refusal::Absent, command));
        }
        self.create(&mut shard, room, command, outbound, store)
    }

    /// Waits for mailbox space outside the shard lock. An absent, closed or dormant room needs nothing.
    pub(in crate::muc) async fn deliver(&self, room: &str, command: Command<A>) {
        let target = match self.shared.shard(room).get(room) {
            Some(Entry::Running(mailbox)) => {
                Some((mailbox.sender.clone(), Arc::clone(&mailbox.bytes)))
            }
            Some(Entry::Dormant(_)) | None => None,
        };
        if let Some((sender, bytes)) = target {
            let charge = Charge::forced(command.queued_bytes(), &bytes, &self.shared.service_bytes);
            let command = Command {
                charge: Some(charge),
                ..command
            };
            sender.send(command).await.ok();
        }
    }

    /// Ends every room on this domain whose only owner is `account`, the bare JID of a deleted local account, and
    /// removes the account's affiliations and remembered roles from every other room, moving a room it holds to the
    /// room's first remaining owner without a quota check, without waiting. Holds one shard lock at a time. Changes a
    /// dormant room at once, without starting its actor. Marks a running room so that its actor acts before its next
    /// command, and queues a command unless the mailbox is full, because a full mailbox already holds a next command.
    /// Also forgets the account's invitation budget, which a command that the account left queued can start again.
    pub(in crate::muc) fn forget(&self, account: &str) {
        for shard in &self.shared.shards {
            shard.lock().retain(|room, entry| match entry {
                Entry::Running(mailbox) => {
                    if !mailbox.sender.is_closed() {
                        mailbox.condemned.push(account);
                        self.wake_condemned(mailbox);
                    }
                    true
                }
                Entry::Dormant(dormant) if dormant.room.is_owned_only_by(account) => {
                    if dormant.room.listed_name().is_some() {
                        self.shared.listing.remove(room);
                    }
                    tracing::info!(
                        service_domain = &*self.shared.domain,
                        room = &**room,
                        outcome = "destroyed",
                        "room of a deleted account ended"
                    );
                    false
                }
                Entry::Dormant(dormant) => {
                    dormant.room.forget(account);
                    dormant.slot.move_to(dormant.room.holder());
                    true
                }
            });
        }
        self.shared.invitation_senders.forget(account);
    }

    /// Ends `room` for the operator without waiting: removes a dormant room at once, and condemns a running room so that
    /// its actor ends whichever room it then holds, with `reason`, before its next command.
    pub(in crate::muc) fn end(&self, room: &str, reason: Option<&str>) -> Ended {
        let mut shard = self.shared.shard(room);
        match shard.get(room) {
            Some(Entry::Running(mailbox)) if !mailbox.sender.is_closed() => {
                let receiver = mailbox.condemned.push_operator(reason.map(Box::from));
                self.wake_condemned(mailbox);
                Ended::Condemned(receiver)
            }
            Some(Entry::Dormant(dormant)) => {
                if dormant.room.listed_name().is_some() {
                    self.shared.listing.remove(room);
                }
                shard.remove(room);
                Ended::Removed
            }
            Some(Entry::Running(_)) | None => Ended::Nothing,
        }
    }

    /// Refuses every later command and tells each running room to close, without waiting and without waking a dormant
    /// room. Each receiver fails once its room has closed.
    pub(in crate::muc) fn close(&self) -> Vec<Receiver<()>> {
        self.shared.closing.store(true, Ordering::Relaxed);
        let mut closing = Vec::new();
        for shard in &self.shared.shards {
            for entry in shard.lock().values() {
                if let Entry::Running(mailbox) = entry
                    && !mailbox.sender.is_closed()
                {
                    closing.push(mailbox.condemned.push_close());
                    self.wake_condemned(mailbox);
                }
            }
        }
        closing
    }

    /// Queues a command unless the mailbox is full, because a full mailbox already holds a next command.
    fn wake_condemned(&self, mailbox: &Mailbox<A>) {
        let command = Command {
            request: None,
            kind: CommandKind::Wake,
            charge: None,
        };
        let charge = Charge::forced(
            command.queued_bytes(),
            &mailbox.bytes,
            &self.shared.service_bytes,
        );
        let command = Command {
            charge: Some(charge),
            ..command
        };
        mailbox.sender.try_send(command).ok();
    }

    /// The rooms whose IDs sort after `after` in byte order, sorted, at most `limit`, without waking or waiting for any
    /// actor. Holds one shard lock at a time.
    pub(in crate::muc) fn census(
        &self,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> Vec<(Box<str>, RoomFacts)> {
        let mut page = BinaryHeap::new();
        for shard in &self.shared.shards {
            let shard = shard.lock();
            for (room, entry) in shard.iter() {
                if after.is_some_and(|after| **room <= *after) {
                    continue;
                }
                if page.len() == limit.get()
                    && page
                        .peek()
                        .is_some_and(|last: &Censused| *last.room < **room)
                {
                    continue;
                }
                let facts = match entry {
                    Entry::Running(mailbox) if !mailbox.sender.is_closed() => mailbox.facts.get(),
                    Entry::Running(_) => None,
                    Entry::Dormant(dormant) => Some(dormant.room.facts()),
                };
                let Some(facts) = facts else {
                    continue;
                };
                page.push(Censused {
                    room: room.clone(),
                    facts,
                });
                if page.len() > limit.get() {
                    page.pop();
                }
            }
        }
        page.into_sorted_vec()
            .into_iter()
            .map(|censused| (censused.room, censused.facts))
            .collect()
    }

    /// Removes the forwarded request of `room` that `from` answers to `nick` with `id`.
    /// Never holds the shard lock and the table lock together.
    pub(in crate::muc) fn claim(
        &self,
        room: &str,
        id: &str,
        nick: &str,
        from: &str,
    ) -> Option<PendingIq> {
        let pending = match self.shared.shard(room).get(room)? {
            Entry::Running(mailbox) => Arc::clone(&mailbox.pending),
            Entry::Dormant(_) => return None,
        };
        pending.lock().claim(id, nick, from)
    }

    /// Adds a stored room with its stored `lists` as a dormant entry, counted under its stored holder beyond `max_rooms`
    /// and the creator quota, and lists it when it is public. A room ID that already has an entry keeps it.
    pub(in crate::muc) fn restore(
        &self,
        room: &str,
        record: RoomRecord,
        lists: Vec<StoredAffiliation>,
    ) {
        let mut shard = self.shared.shard(room);
        if shard.contains_key(room) {
            return;
        }
        let dormant = DormantRoom::restored(record, lists);
        if let Some(name) = dormant.listed_name() {
            self.shared.listing.set(room, name);
        }
        let slot = Rooms::hold(&self.shared.rooms, dormant.holder().into(), room.into());
        shard.insert(
            room.into(),
            Entry::Dormant(Box::new(Dormant {
                room: dormant,
                slot,
            })),
        );
    }

    fn create(
        &self,
        shard: &mut Shard<A>,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
        store: StoreSource<'_>,
    ) -> Result<(), Refused<A>> {
        let Some(outgoing) = outbound.sender() else {
            return Err(refused(Refusal::Unavailable, command));
        };
        let CommandKind::Join { real, .. } = &command.kind else {
            return Err(refused(Refusal::Absent, command));
        };
        let creator = creator_key(real, outbound);
        let bytes = Arc::<QueueBytes>::default();
        let Some(charge) = Charge::try_new(
            command.queued_bytes(),
            &bytes,
            &self.shared.service_bytes,
            self.shared.budgets,
        ) else {
            return Err(refused(Refusal::Full, command));
        };
        let max_rooms = self.shared.limits.max_rooms.get();
        let quota = creator_quota(&self.shared.limits);
        let Some(slot) = Rooms::acquire(&self.shared.rooms, creator, room, max_rooms, quota) else {
            return Err(refused(Refusal::Exhausted, command));
        };
        let pending = Arc::<PlMutex<PendingIqs>>::default();
        let state = Room::new(
            room,
            Arc::clone(&self.shared.numbers),
            Arc::clone(&self.shared.visitors),
            Arc::clone(&pending),
            Arc::clone(&self.shared.listing),
            Arc::clone(&self.shared.metrics),
        );
        let start = Start {
            state,
            slot,
            store: store(&self.shared.domain),
            outgoing,
            bytes,
            pending,
            charge,
        };
        self.launch(shard, room, start, command, outbound)
            .map_err(|failed| failed.refused)
    }

    /// Starts the actor of a dormant room and queues `command` as its first. A refused room stays dormant.
    fn wake(
        &self,
        shard: &mut Shard<A>,
        room: &str,
        dormant: Box<Dormant>,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
        store: StoreSource<'_>,
    ) -> Result<(), Refused<A>> {
        let Some(outgoing) = outbound.sender() else {
            shard.insert(room.into(), Entry::Dormant(dormant));
            return Err(refused(Refusal::Unavailable, command));
        };
        let bytes = Arc::<QueueBytes>::default();
        let Some(charge) = Charge::try_new(
            command.queued_bytes(),
            &bytes,
            &self.shared.service_bytes,
            self.shared.budgets,
        ) else {
            shard.insert(room.into(), Entry::Dormant(dormant));
            return Err(refused(Refusal::Full, command));
        };
        let Dormant { room: kept, slot } = *dormant;
        let pending = Arc::<PlMutex<PendingIqs>>::default();
        let state = Room::woken(
            room,
            kept,
            Arc::clone(&self.shared.numbers),
            Arc::clone(&self.shared.visitors),
            Arc::clone(&pending),
            Arc::clone(&self.shared.listing),
            Arc::clone(&self.shared.metrics),
        );
        let start = Start {
            state,
            slot,
            store: store(&self.shared.domain),
            outgoing,
            bytes,
            pending,
            charge,
        };
        self.launch(shard, room, start, command, outbound)
            .map_err(|failed| {
                if let Some(mut actor) = failed.actor
                    && let Some(dormant) = dormant_of(
                        &mut actor.room,
                        &mut actor.retirement.slot,
                        actor.sender.now(),
                    )
                {
                    shard.insert(room.into(), Entry::Dormant(dormant));
                }
                failed.refused
            })
    }

    /// Detaches the actor and queues `command` as its first. An actor that the runtime refuses never runs and is
    /// returned, so a woken room can go back to sleep.
    fn launch(
        &self,
        shard: &mut Shard<A>,
        room: &str,
        start: Start<A>,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
    ) -> Result<(), Unlaunched<A>> {
        let Start {
            state,
            slot,
            store,
            outgoing,
            bytes,
            pending,
            charge,
        } = start;
        let (sender, mailbox) = async_channel::bounded(ROOM_MAILBOX + RELIABLE_HEADROOM);
        let condemned = Arc::<Condemned>::default();
        let facts = Arc::<Facts>::default();
        facts.publish(&state);
        let actor = Actor {
            domain: Arc::clone(&self.shared.domain),
            room_jid: format!("{room}@{}", self.shared.domain).into(),
            mailbox,
            room: state,
            sender: outgoing,
            store,
            limits: self.shared.limits,
            invitation_senders: Arc::clone(&self.shared.invitation_senders),
            render: Arc::clone(&self.shared.render),
            metrics: Arc::clone(&self.shared.metrics),
            retirement: Retirement {
                shared: Arc::downgrade(&self.shared),
                room: room.into(),
                slot,
            },
            condemned: Arc::clone(&condemned),
            facts: Arc::clone(&facts),
            buffer: Vec::new(),
            lost: Vec::new(),
            gone: HashSet::new(),
            unyielded: 0,
        };
        let handle = Rc::new(Cell::new(Some(actor)));
        let task = {
            let handle = Rc::clone(&handle);
            async move {
                if let Some(actor) = handle.take() {
                    actor::run(actor).await;
                }
            }
        };
        if let Err(task) = outbound.detach(Box::pin(task)) {
            drop(task);
            return Err(Unlaunched {
                refused: refused(Refusal::Unavailable, command),
                actor: handle.take().map(Box::new),
            });
        }
        let command = Command {
            charge: Some(charge),
            ..command
        };
        match sender.try_send(command) {
            Ok(()) => {
                shard.insert(
                    room.into(),
                    Entry::Running(Mailbox {
                        sender,
                        bytes,
                        pending,
                        condemned,
                        facts,
                    }),
                );
                Ok(())
            }
            Err(error) => Err(Unlaunched {
                refused: refused(Refusal::Full, uncharged(error.into_inner())),
                actor: None,
            }),
        }
    }

    #[cfg(test)]
    pub(in crate::muc) fn entries(&self) -> usize {
        self.shared
            .shards
            .iter()
            .map(|shard| shard.lock().len())
            .sum()
    }

    #[cfg(test)]
    pub(in crate::muc) fn queued(&self, room: &str) -> Option<usize> {
        match self.shared.shard(room).get(room)? {
            Entry::Running(mailbox) => Some(mailbox.sender.len()),
            Entry::Dormant(_) => None,
        }
    }

    #[cfg(test)]
    pub(in crate::muc) fn queued_bytes(&self, room: &str) -> Option<usize> {
        match self.shared.shard(room).get(room)? {
            Entry::Running(mailbox) => Some(mailbox.bytes.get()),
            Entry::Dormant(_) => None,
        }
    }

    #[cfg(test)]
    pub(in crate::muc) fn is_dormant(&self, room: &str) -> bool {
        matches!(self.shared.shard(room).get(room), Some(Entry::Dormant(_)))
    }

    #[cfg(test)]
    pub(in crate::muc) fn dormant_writers(&self, room: &str) -> Vec<Box<str>> {
        match self.shared.shard(room).get(room) {
            Some(Entry::Dormant(dormant)) => dormant
                .room
                .writers
                .held()
                .into_iter()
                .map(Box::from)
                .collect(),
            _ => Vec::new(),
        }
    }

    #[cfg(test)]
    pub(in crate::muc) fn creator_rooms(&self, creator: &str) -> usize {
        self.shared.rooms.held_by(creator).len()
    }

    #[cfg(test)]
    pub(in crate::muc) fn held_by(&self, creator: &str) -> Vec<Box<str>> {
        let mut rooms = self.shared.rooms.held_by(creator);
        rooms.sort();
        rooms
    }

    /// Marks the running `room` as a pass does, without queueing a command.
    #[cfg(test)]
    pub(in crate::muc) fn condemn(&self, room: &str, account: &str) {
        if let Some(Entry::Running(mailbox)) = self.shared.shard(room).get(room) {
            mailbox.condemned.push(account);
        }
    }

    #[cfg(test)]
    pub(in crate::muc) fn visits_issued(&self) -> u64 {
        self.shared.numbers.issued()
    }

    #[cfg(test)]
    pub(in crate::muc) fn visits_held(&self, account: &str, domain: &str) -> (usize, usize) {
        self.shared.visitors.held(account, domain)
    }

    /// The local accounts and the remote domains that have an invitation budget here, sorted.
    #[cfg(test)]
    pub(in crate::muc) fn invitation_senders(&self) -> (Vec<Box<str>>, Vec<Box<str>>) {
        self.shared.invitation_senders.held()
    }

    #[cfg(test)]
    pub(in crate::muc) fn service_queued_bytes(&self) -> usize {
        self.shared.service_bytes.get()
    }

    #[cfg(test)]
    pub(in crate::muc) fn lock(&self, room: &str) -> PlMutexGuard<'_, Shard<A>> {
        self.shared.shard(room)
    }

    #[cfg(test)]
    pub(in crate::muc) fn is_unlocked(&self, room: &str) -> bool {
        self.shared.slot(room).try_lock().is_some()
    }
}

/// A room of a census page, ordered by ID alone.
struct Censused {
    room: Box<str>,
    facts: RoomFacts,
}

impl PartialEq for Censused {
    fn eq(&self, other: &Self) -> bool {
        self.room == other.room
    }
}

impl Eq for Censused {}

impl PartialOrd for Censused {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for Censused {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.room.cmp(&other.room)
    }
}

/// A start that the runtime or the mailbox refused, with the actor when it never ran.
struct Unlaunched<A: ChunkAllocator> {
    refused: Refused<A>,
    actor: Option<Box<Actor<A>>>,
}

/// What a new actor starts with.
struct Start<A: ChunkAllocator> {
    state: Room,
    slot: Slot,
    store: Arc<dyn RoomStore>,
    outgoing: Arc<dyn ServiceSender<A>>,
    bytes: Arc<QueueBytes>,
    pending: Arc<PlMutex<PendingIqs>>,
    charge: Charge,
}

/// What a persistent room without visits keeps at `now`, with its slot. None for any other room, which keeps its slot.
fn dormant_of(room: &mut Room, slot: &mut Slot, now: Instant) -> Option<Box<Dormant>> {
    let room = room.take_dormant(now)?;
    Some(Box::new(Dormant {
        room,
        slot: slot.take(),
    }))
}

/// Releases the charge of a command that did not enter a mailbox.
fn uncharged<A: ChunkAllocator>(command: Command<A>) -> Command<A> {
    Command {
        charge: None,
        ..command
    }
}

fn refused<A: ChunkAllocator>(refusal: Refusal, command: Command<A>) -> Refused<A> {
    Refused {
        refusal,
        command: Box::new(command),
    }
}

/// Rooms in use, in total and per creator, with the IDs of the rooms each creator holds.
struct Rooms {
    held: AtomicUsize,
    per_creator: PlMutex<HashMap<Box<str>, HashSet<Box<str>>>>,
    metrics: Arc<MucMetrics>,
}

impl Rooms {
    fn new(metrics: Arc<MucMetrics>) -> Self {
        Self {
            held: AtomicUsize::new(0),
            per_creator: PlMutex::default(),
            metrics,
        }
    }

    fn acquire(
        rooms: &Arc<Self>,
        creator: Box<str>,
        room: &str,
        max: usize,
        quota: usize,
    ) -> Option<Slot> {
        let mut creators = rooms.per_creator.lock();
        if creators.get(&creator).map_or(0, HashSet::len) >= quota {
            return None;
        }
        rooms
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                (held < max).then_some(held + 1)
            })
            .ok()?;
        rooms.metrics.room_opened();
        let room: Box<str> = room.into();
        creators
            .entry(creator.clone())
            .or_default()
            .insert(room.clone());
        Some(Slot(Some(Held {
            rooms: Arc::clone(rooms),
            creator,
            room,
        })))
    }

    /// Counts a room against the service and `creator` without checking either limit.
    fn hold(rooms: &Arc<Self>, creator: Box<str>, room: Box<str>) -> Slot {
        let mut creators = rooms.per_creator.lock();
        rooms.held.fetch_add(1, Ordering::Relaxed);
        rooms.metrics.room_opened();
        creators
            .entry(creator.clone())
            .or_default()
            .insert(room.clone());
        Slot(Some(Held {
            rooms: Arc::clone(rooms),
            creator,
            room,
        }))
    }

    /// The IDs of the rooms counted under `creator`. One of them may by now be absent, waiting for its actor to end.
    #[cfg(test)]
    fn held_by(&self, creator: &str) -> Vec<Box<str>> {
        self.per_creator
            .lock()
            .get(creator)
            .map(|rooms| rooms.iter().cloned().collect())
            .unwrap_or_default()
    }
}

/// The most rooms that one creator key holds at once.
pub(super) fn creator_quota(limits: &Limits) -> usize {
    (limits.max_rooms.get() / ROOMS_PER_CREATOR_DIVISOR).max(1)
}

fn unindex(creators: &mut HashMap<Box<str>, HashSet<Box<str>>>, creator: &str, room: &str) {
    if let Some(rooms) = creators.get_mut(creator) {
        rooms.remove(room);
        if rooms.is_empty() {
            creators.remove(creator);
        }
    }
}

/// Keys a creating join by the sender's bare JID for a local host, and by its domain otherwise,
/// so one remote server cannot hold a service's rooms through throwaway accounts.
fn creator_key<A: ChunkAllocator>(real: &str, outbound: &dyn ServiceOutbound<A>) -> Box<str> {
    creator_key_of(real, !outbound.is_local_host(domain_of(real))).into()
}

pub(super) fn creator_key_of(real: &str, remote: bool) -> &str {
    if remote {
        domain_of(real)
    } else {
        bare_jid(real)
    }
}

struct Held {
    rooms: Arc<Rooms>,
    creator: Box<str>,
    room: Box<str>,
}

/// One room counted against the service and its creator, released at most once.
struct Slot(Option<Held>);

impl Slot {
    fn take(&mut self) -> Self {
        Self(self.0.take())
    }

    /// Counts the room under `creator` instead, unless `creator` already holds `quota` rooms.
    fn rekey(&mut self, creator: &str, quota: usize) -> bool {
        self.shift(creator, Some(quota))
    }

    /// Counts the room under `creator` whatever `creator` already holds.
    fn move_to(&mut self, creator: &str) {
        self.shift(creator, None);
    }

    fn shift(&mut self, creator: &str, quota: Option<usize>) -> bool {
        let Some(held) = &mut self.0 else {
            return true;
        };
        if *held.creator == *creator {
            return true;
        }
        let mut creators = held.rooms.per_creator.lock();
        if quota.is_some_and(|quota| creators.get(creator).map_or(0, HashSet::len) >= quota) {
            return false;
        }
        unindex(&mut creators, &held.creator, &held.room);
        creators
            .entry(creator.into())
            .or_default()
            .insert(held.room.clone());
        drop(creators);
        held.creator = creator.into();
        true
    }

    fn release(&mut self) {
        let Some(held) = self.0.take() else {
            return;
        };
        let mut creators = held.rooms.per_creator.lock();
        held.rooms.held.fetch_sub(1, Ordering::Relaxed);
        held.rooms.metrics.room_closed();
        unindex(&mut creators, &held.creator, &held.room);
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.release();
    }
}

/// How an actor leaves the registry.
pub(in crate::muc) struct Retirement<A: ChunkAllocator> {
    shared: Weak<Shared<A>>,
    room: Box<str>,
    slot: Slot,
}

impl<A: ChunkAllocator> Retirement<A> {
    /// Counts the room under `creator`, the creator of a join that recreates it in this actor, unless that would
    /// take `creator` past `quota`.
    pub(in crate::muc) fn rekey(&mut self, creator: &str, quota: usize) -> bool {
        self.slot.rekey(creator, quota)
    }

    /// Counts the room under `creator`, the room's new holder, whatever `creator` already holds.
    pub(in crate::muc) fn move_to(&mut self, creator: &str) {
        self.slot.move_to(creator);
    }

    /// Under the shard lock that senders use, and only while the mailbox is empty, replaces the entry of a persistent
    /// room with a dormant one that keeps the room slot, and otherwise removes the entry and releases the slot.
    /// Returns whether the actor must end.
    pub(in crate::muc) fn retire(
        &mut self,
        mailbox: &Receiver<Command<A>>,
        state: &mut Room,
        now: Instant,
    ) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return true;
        };
        let mut shard = shared.shard(&self.room);
        if !mailbox.is_empty() {
            return false;
        }
        mailbox.close();
        match dormant_of(state, &mut self.slot, now) {
            Some(dormant) => match shard.get_mut(&*self.room) {
                Some(entry) => *entry = Entry::Dormant(dormant),
                None => {
                    shard.insert(self.room.clone(), Entry::Dormant(dormant));
                }
            },
            None => {
                shard.remove(&*self.room);
                self.slot.release();
            }
        }
        true
    }
}
