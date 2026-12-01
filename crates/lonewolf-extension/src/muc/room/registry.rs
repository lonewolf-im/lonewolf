// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use async_channel::{Receiver, Sender, TrySendError};
use lonewolf_util::arena::ChunkAllocator;
use parking_lot::{Mutex as PlMutex, MutexGuard as PlMutexGuard};

use super::actor::{self, Actor};
use super::{Command, CommandKind, ROOM_MAILBOX, Render, Room, VisitNumbers};
use crate::muc::Limits;
use crate::service::ServiceOutbound;

const SHARDS: usize = 16;

pub(super) type Shard<A> = HashMap<Box<str>, Sender<Command<A>>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Refusal {
    /// No room has this ID and the command does not create one.
    Absent,
    /// The room mailbox is full.
    Full,
    /// The service already holds `max_rooms` rooms.
    Exhausted,
    /// No fan-out is bound or the actor could not start.
    Unavailable,
}

pub(super) struct Refused<A: ChunkAllocator> {
    pub(super) refusal: Refusal,
    pub(super) command: Box<Command<A>>,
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
    rooms: Arc<AtomicUsize>,
    numbers: Arc<VisitNumbers>,
    render: Arc<dyn Render<A>>,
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
pub(super) struct Registry<A: ChunkAllocator> {
    shared: Arc<Shared<A>>,
}

impl<A: ChunkAllocator> Registry<A> {
    pub(super) fn new(domain: Arc<str>, limits: Limits, render: Arc<dyn Render<A>>) -> Self {
        Self {
            shared: Arc::new(Shared {
                domain,
                limits,
                hasher: RandomState::new(),
                shards: (0..SHARDS).map(|_| PlMutex::default()).collect(),
                rooms: Arc::default(),
                numbers: Arc::default(),
                render,
            }),
        }
    }

    pub(super) fn rooms(&self) -> usize {
        self.shared.rooms.load(Ordering::Relaxed)
    }

    /// Enqueues a refusable command without waiting. Only a join creates the room.
    pub(super) fn enqueue(
        &self,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
    ) -> Result<(), Refused<A>> {
        let mut shard = self.shared.shard(room);
        let command = match shard.get(room) {
            None => command,
            Some(sender) => match sender.try_send(command) {
                Ok(()) => return Ok(()),
                Err(TrySendError::Full(command)) => return Err(refused(Refusal::Full, command)),
                Err(TrySendError::Closed(command)) => {
                    shard.remove(room);
                    command
                }
            },
        };
        if !matches!(command.kind, CommandKind::Join { .. }) {
            return Err(refused(Refusal::Absent, command));
        }
        self.create(&mut shard, room, command, outbound)
    }

    /// Waits for mailbox space outside the shard lock. An absent or closed room needs nothing.
    pub(super) async fn deliver(&self, room: &str, command: Command<A>) {
        let sender = self.shared.shard(room).get(room).cloned();
        if let Some(sender) = sender {
            sender.send(command).await.ok();
        }
    }

    fn create(
        &self,
        shard: &mut Shard<A>,
        room: &str,
        command: Command<A>,
        outbound: &dyn ServiceOutbound<A>,
    ) -> Result<(), Refused<A>> {
        let Some(fan_out) = outbound.fan_out() else {
            return Err(refused(Refusal::Unavailable, command));
        };
        let Some(slot) = Slot::acquire(&self.shared.rooms, self.shared.limits.max_rooms.get())
        else {
            return Err(refused(Refusal::Exhausted, command));
        };
        let (sender, mailbox) = async_channel::bounded(ROOM_MAILBOX);
        let actor = Actor {
            domain: Arc::clone(&self.shared.domain),
            mailbox,
            room: Room::new(fan_out.lanes(), Arc::clone(&self.shared.numbers)),
            fan_out,
            limits: self.shared.limits,
            render: Arc::clone(&self.shared.render),
            retirement: Retirement {
                shared: Arc::downgrade(&self.shared),
                room: room.into(),
                slot,
            },
        };
        if outbound.detach(Box::pin(actor::run(actor))).is_err() {
            return Err(refused(Refusal::Unavailable, command));
        }
        match sender.try_send(command) {
            Ok(()) => {
                shard.insert(room.into(), sender);
                Ok(())
            }
            Err(error) => Err(refused(Refusal::Full, error.into_inner())),
        }
    }

    #[cfg(test)]
    pub(super) fn entries(&self) -> usize {
        self.shared
            .shards
            .iter()
            .map(|shard| shard.lock().len())
            .sum()
    }

    #[cfg(test)]
    pub(super) fn queued(&self, room: &str) -> Option<usize> {
        self.shared.shard(room).get(room).map(Sender::len)
    }

    #[cfg(test)]
    pub(super) fn lock(&self, room: &str) -> PlMutexGuard<'_, Shard<A>> {
        self.shared.shard(room)
    }

    #[cfg(test)]
    pub(super) fn is_unlocked(&self, room: &str) -> bool {
        self.shared.slot(room).try_lock().is_some()
    }
}

fn refused<A: ChunkAllocator>(refusal: Refusal, command: Command<A>) -> Refused<A> {
    Refused {
        refusal,
        command: Box::new(command),
    }
}

/// One room counted against `max_rooms`, released at most once.
struct Slot(Option<Arc<AtomicUsize>>);

impl Slot {
    fn acquire(rooms: &Arc<AtomicUsize>, max: usize) -> Option<Self> {
        rooms
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                (held < max).then_some(held + 1)
            })
            .ok()
            .map(|_| Self(Some(Arc::clone(rooms))))
    }

    fn release(&mut self) {
        if let Some(rooms) = self.0.take() {
            rooms.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.release();
    }
}

/// How an actor leaves the registry.
pub(super) struct Retirement<A: ChunkAllocator> {
    shared: Weak<Shared<A>>,
    room: Box<str>,
    slot: Slot,
}

impl<A: ChunkAllocator> Retirement<A> {
    /// Removes the entry and releases the room slot under the shard lock that senders use,
    /// but only while the mailbox is empty. Returns whether the actor must end.
    pub(super) fn retire(&mut self, mailbox: &Receiver<Command<A>>) -> bool {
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
