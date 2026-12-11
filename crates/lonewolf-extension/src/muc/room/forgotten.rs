// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_channel::{Receiver, Sender};
use parking_lot::Mutex as PlMutex;

/// Fence counts by conference domain, then room ID.
type Fences = HashMap<Box<str>, HashMap<Box<str>, usize>>;

/// Owners whose account deletion is in progress, and rooms whose operator destroy is in progress.
/// No room record of a listed owner or of a fenced room is written.
#[derive(Default)]
pub(in crate::muc) struct Forgotten {
    owners: PlMutex<HashSet<Box<str>>>,
    rooms: PlMutex<Fences>,
}

impl Forgotten {
    /// Lists `owner` until the returned guard drops.
    pub(in crate::muc) fn insert(self: &Arc<Self>, owner: &str) -> ForgetGuard {
        self.owners.lock().insert(owner.into());
        ForgetGuard {
            forgotten: Arc::clone(self),
            owner: owner.into(),
        }
    }

    pub(in crate::muc) fn contains(&self, owner: &str) -> bool {
        self.owners.lock().contains(owner)
    }

    /// Fences `room` of `domain` until the returned fence drops. Fences of one room nest.
    pub(in crate::muc) fn fence_room(self: &Arc<Self>, domain: &str, room: &str) -> RoomFence {
        let fence = RoomFence {
            forgotten: Arc::clone(self),
            domain: domain.into(),
            room: room.into(),
        };
        *self
            .rooms
            .lock()
            .entry(fence.domain.clone())
            .or_default()
            .entry(fence.room.clone())
            .or_default() += 1;
        fence
    }

    pub(in crate::muc) fn is_fenced(&self, domain: &str, room: &str) -> bool {
        self.rooms
            .lock()
            .get(domain)
            .is_some_and(|rooms| rooms.contains_key(room))
    }
}

pub(in crate::muc) struct ForgetGuard {
    forgotten: Arc<Forgotten>,
    owner: Box<str>,
}

impl ForgetGuard {
    pub(in crate::muc) fn owner(&self) -> &str {
        &self.owner
    }
}

impl Drop for ForgetGuard {
    fn drop(&mut self) {
        self.forgotten.owners.lock().remove(&*self.owner);
    }
}

pub(in crate::muc) struct RoomFence {
    forgotten: Arc<Forgotten>,
    domain: Box<str>,
    room: Box<str>,
}

impl Drop for RoomFence {
    fn drop(&mut self) {
        let mut domains = self.forgotten.rooms.lock();
        let Some(rooms) = domains.get_mut(&*self.domain) else {
            return;
        };
        if let Some(count) = rooms.get_mut(&*self.room) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                rooms.remove(&*self.room);
            }
        }
        if rooms.is_empty() {
            domains.remove(&*self.domain);
        }
    }
}

/// What a running room's actor handles before its next command.
#[derive(Default)]
pub(in crate::muc) struct Condemnations {
    /// Owners of deleted accounts, whose room the actor destroys.
    pub(in crate::muc) owners: Vec<Box<str>>,
    /// Deleted accounts, whose remembered roles the actor forgets.
    pub(in crate::muc) accounts: Vec<Box<str>>,
    /// Operator destroys, in arrival order, which end whatever room the actor holds.
    pub(in crate::muc) operators: Vec<Verdict>,
}

pub(in crate::muc) struct Verdict {
    pub(in crate::muc) reason: Option<Box<str>>,
    /// Takes whether a room was ended.
    pub(in crate::muc) done: Sender<bool>,
}

/// The condemnations of one running room. None once its actor stopped.
pub(in crate::muc) struct Condemned(PlMutex<Option<Condemnations>>);

impl Default for Condemned {
    fn default() -> Self {
        Self(PlMutex::new(Some(Condemnations::default())))
    }
}

impl Condemned {
    pub(in crate::muc) fn push(&self, owner: &str) {
        if let Some(condemnations) = &mut *self.0.lock() {
            condemnations.owners.push(owner.into());
        }
    }

    pub(in crate::muc) fn push_account(&self, account: &str) {
        if let Some(condemnations) = &mut *self.0.lock() {
            condemnations.accounts.push(account.into());
        }
    }

    /// The receiver yields whether the actor ended a room, and fails once the actor stopped without answering.
    pub(in crate::muc) fn push_operator(&self, reason: Option<Box<str>>) -> Receiver<bool> {
        let (done, receiver) = async_channel::bounded(1);
        if let Some(condemnations) = &mut *self.0.lock() {
            condemnations.operators.push(Verdict { reason, done });
        }
        receiver
    }

    pub(in crate::muc) fn take(&self) -> Condemnations {
        self.0
            .lock()
            .as_mut()
            .map(std::mem::take)
            .unwrap_or_default()
    }

    /// Drops every unanswered verdict, and every later one at once, so that no operator waits on a stopped actor.
    pub(in crate::muc) fn close(&self) {
        *self.0.lock() = None;
    }
}
