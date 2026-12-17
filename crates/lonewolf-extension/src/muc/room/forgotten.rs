// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_channel::{Receiver, Sender};
use parking_lot::Mutex as PlMutex;

/// Fence counts by conference domain, then room ID.
type Fences = HashMap<Box<str>, HashMap<Box<str>, usize>>;

/// Accounts whose deletion is in progress, and rooms whose operator destroy is in progress.
/// No room record or stored entry that names a listed account, and nothing of a fenced room, is written.
#[derive(Default)]
pub(in crate::muc) struct Forgotten {
    accounts: PlMutex<HashSet<Box<str>>>,
    rooms: PlMutex<Fences>,
}

impl Forgotten {
    /// Lists `account` until the returned guard drops.
    pub(in crate::muc) fn insert(self: &Arc<Self>, account: &str) -> ForgetGuard {
        self.accounts.lock().insert(account.into());
        ForgetGuard {
            forgotten: Arc::clone(self),
            account: account.into(),
        }
    }

    pub(in crate::muc) fn contains_any<'a>(&self, jids: impl IntoIterator<Item = &'a str>) -> bool {
        let accounts = self.accounts.lock();
        !accounts.is_empty() && jids.into_iter().any(|jid| accounts.contains(jid))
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
    account: Box<str>,
}

impl ForgetGuard {
    pub(in crate::muc) fn account(&self) -> &str {
        &self.account
    }
}

impl Drop for ForgetGuard {
    fn drop(&mut self) {
        self.forgotten.accounts.lock().remove(&*self.account);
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
    /// Deleted local accounts by bare JID. The actor ends a room that one of them owns, and otherwise removes their
    /// affiliations and remembered roles.
    pub(in crate::muc) accounts: Vec<Box<str>>,
    /// Operator destroys, in arrival order, which end whatever room the actor holds.
    pub(in crate::muc) operators: Vec<Verdict>,
    /// Requests to close the room because the server stops. Each one drops once the room has closed.
    pub(in crate::muc) closing: Vec<Sender<()>>,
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
    pub(in crate::muc) fn push(&self, account: &str) {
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

    /// The receiver fails once the actor closed the room or stopped.
    pub(in crate::muc) fn push_close(&self) -> Receiver<()> {
        let (closed, receiver) = async_channel::bounded(1);
        if let Some(condemnations) = &mut *self.0.lock() {
            condemnations.closing.push(closed);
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

    /// Drops every unanswered verdict and close request, and every later one at once, so that nobody waits on a stopped
    /// actor.
    pub(in crate::muc) fn close(&self) {
        *self.0.lock() = None;
    }
}
