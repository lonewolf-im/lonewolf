// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use async_channel::{Receiver, Sender, TrySendError};
use lonewolf_util::arena::ChunkAllocator;
use parking_lot::{Mutex as PlMutex, MutexGuard as PlMutexGuard};

use super::actor::{self, Actor};
use super::budget::{Charge, QueueBudgets, QueueBytes};
use super::visitors::{MAX_VISITS_PER_ACCOUNT, VISITS_PER_DOMAIN_DIVISOR, Visitors};
use super::{
    Command, CommandKind, Listing, PendingIq, PendingIqs, RELIABLE_HEADROOM, ROOM_MAILBOX, Render,
    Room, VisitNumbers, bare_jid, domain_of,
};
use crate::muc::Limits;
use crate::service::ServiceOutbound;

const SHARDS: usize = 16;
const ROOMS_PER_CREATOR_DIVISOR: usize = 16;

pub(in crate::muc) struct Mailbox<A: ChunkAllocator> {
    pub(super) sender: Sender<Command<A>>,
    bytes: Arc<QueueBytes>,
    pending: Arc<PlMutex<PendingIqs>>,
}

pub(in crate::muc) type Shard<A> = HashMap<Box<str>, Mailbox<A>>;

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
    budgets: QueueBudgets,
    service_bytes: Arc<QueueBytes>,
    render: Arc<dyn Render<A>>,
    listing: Arc<Listing>,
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

impl<A: ChunkAllocator> Registry<A> {
    pub(in crate::muc) fn new(
        domain: Arc<str>,
        limits: Limits,
        render: Arc<dyn Render<A>>,
        budgets: QueueBudgets,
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
                rooms: Arc::default(),
                numbers: Arc::default(),
                visitors: Arc::new(Visitors::new(MAX_VISITS_PER_ACCOUNT, per_domain)),
                budgets,
                service_bytes: Arc::default(),
                render,
                listing: Arc::default(),
            }),
        }
    }

    /// The open public rooms of this conference domain.
    pub(in crate::muc) fn listing(&self) -> &Listing {
        &self.shared.listing
    }

    #[cfg(test)]
    pub(in crate::muc) fn rooms(&self) -> usize {
        self.shared.rooms.held.load(Ordering::Relaxed)
    }

    /// Enqueues a refusable command without waiting. Only a join creates the room.
    pub(in crate::muc) fn enqueue(
        &self,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
    ) -> Result<(), Refused<A>> {
        let mut shard = self.shared.shard(room);
        let command = match shard.get(room) {
            None => command,
            Some(mailbox) if mailbox.sender.is_closed() => {
                shard.remove(room);
                command
            }
            Some(mailbox) if mailbox.sender.len() >= ROOM_MAILBOX => {
                return Err(refused(Refusal::Full, command));
            }
            Some(mailbox) => {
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
        self.create(&mut shard, room, command, outbound)
    }

    /// Waits for mailbox space outside the shard lock. An absent or closed room needs nothing.
    pub(in crate::muc) async fn deliver(&self, room: &str, command: Command<A>) {
        let target = self
            .shared
            .shard(room)
            .get(room)
            .map(|mailbox| (mailbox.sender.clone(), Arc::clone(&mailbox.bytes)));
        if let Some((sender, bytes)) = target {
            let charge = Charge::forced(command.queued_bytes(), &bytes, &self.shared.service_bytes);
            let command = Command {
                charge: Some(charge),
                ..command
            };
            sender.send(command).await.ok();
        }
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
        let pending = Arc::clone(&self.shared.shard(room).get(room)?.pending);
        pending.lock().claim(id, nick, from)
    }

    fn create(
        &self,
        shard: &mut Shard<A>,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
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
        let quota = (max_rooms / ROOMS_PER_CREATOR_DIVISOR).max(1);
        let Some(slot) = Rooms::acquire(&self.shared.rooms, creator, max_rooms, quota) else {
            return Err(refused(Refusal::Exhausted, command));
        };
        let (sender, mailbox) = async_channel::bounded(ROOM_MAILBOX + RELIABLE_HEADROOM);
        let pending = Arc::<PlMutex<PendingIqs>>::default();
        let actor = Actor {
            domain: Arc::clone(&self.shared.domain),
            room_jid: format!("{room}@{}", self.shared.domain).into(),
            mailbox,
            room: Room::new(
                room,
                Arc::clone(&self.shared.numbers),
                Arc::clone(&self.shared.visitors),
                Arc::clone(&pending),
                Arc::clone(&self.shared.listing),
            ),
            sender: outgoing,
            limits: self.shared.limits,
            render: Arc::clone(&self.shared.render),
            retirement: Retirement {
                shared: Arc::downgrade(&self.shared),
                room: room.into(),
                slot,
            },
            buffer: Vec::new(),
            lost: Vec::new(),
            gone: HashSet::new(),
            unyielded: 0,
        };
        if outbound.detach(Box::pin(actor::run(actor))).is_err() {
            return Err(refused(Refusal::Unavailable, command));
        }
        let command = Command {
            charge: Some(charge),
            ..command
        };
        match sender.try_send(command) {
            Ok(()) => {
                shard.insert(
                    room.into(),
                    Mailbox {
                        sender,
                        bytes,
                        pending,
                    },
                );
                Ok(())
            }
            Err(error) => Err(refused(Refusal::Full, uncharged(error.into_inner()))),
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
        self.shared.shard(room).get(room).map(|m| m.sender.len())
    }

    #[cfg(test)]
    pub(in crate::muc) fn queued_bytes(&self, room: &str) -> Option<usize> {
        self.shared.shard(room).get(room).map(|m| m.bytes.get())
    }

    #[cfg(test)]
    pub(in crate::muc) fn visits_issued(&self) -> u64 {
        self.shared.numbers.issued()
    }

    #[cfg(test)]
    pub(in crate::muc) fn visits_held(&self, account: &str, domain: &str) -> (usize, usize) {
        self.shared.visitors.held(account, domain)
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

/// Rooms in use, in total and per creator.
#[derive(Default)]
struct Rooms {
    held: AtomicUsize,
    per_creator: PlMutex<HashMap<Box<str>, usize>>,
}

impl Rooms {
    fn acquire(rooms: &Arc<Self>, creator: Box<str>, max: usize, quota: usize) -> Option<Slot> {
        let mut creators = rooms.per_creator.lock();
        let held = creators.get(&creator).copied().unwrap_or(0);
        if held >= quota {
            return None;
        }
        rooms
            .held
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                (held < max).then_some(held + 1)
            })
            .ok()?;
        creators.insert(creator.clone(), held + 1);
        Some(Slot(Some((Arc::clone(rooms), creator))))
    }
}

/// Keys a creating join by the sender's bare JID for a local host, and by its domain otherwise,
/// so one remote server cannot hold a service's rooms through throwaway accounts.
fn creator_key<A: ChunkAllocator>(real: &str, outbound: &dyn ServiceOutbound<A>) -> Box<str> {
    let domain = domain_of(real);
    if outbound.is_local_host(domain) {
        bare_jid(real).into()
    } else {
        domain.into()
    }
}

/// One room counted against the service and its creator, released at most once.
struct Slot(Option<(Arc<Rooms>, Box<str>)>);

impl Slot {
    fn release(&mut self) {
        let Some((rooms, creator)) = self.0.take() else {
            return;
        };
        let mut creators = rooms.per_creator.lock();
        rooms.held.fetch_sub(1, Ordering::Relaxed);
        if let Some(held) = creators.get_mut(&creator) {
            *held -= 1;
            if *held == 0 {
                creators.remove(&creator);
            }
        }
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
    /// Removes the entry and releases the room slot under the shard lock that senders use,
    /// but only while the mailbox is empty. Returns whether the actor must end.
    pub(in crate::muc) fn retire(&mut self, mailbox: &Receiver<Command<A>>) -> bool {
        let Some(shared) = self.shared.upgrade() else {
            return true;
        };
        let mut shard = shared.shard(&self.room);
        if !mailbox.is_empty() {
            return false;
        }
        shard.remove(&*self.room);
        mailbox.close();
        self.slot.release();
        true
    }
}
