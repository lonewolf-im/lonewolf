// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::stanza::RoutedStanza;

/// What each command costs beyond the strings and the stanza it carries.
pub(super) const COMMAND_BYTES: usize = 256;

/// The bytes of queued room work that one room and one conference domain may hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct QueueBudgets {
    pub(in crate::muc) room: usize,
    pub(in crate::muc) service: usize,
}

impl QueueBudgets {
    pub(in crate::muc) const PRODUCTION: Self = Self {
        room: 1 << 20,
        service: 64 << 20,
    };
}

/// Bytes charged against one budget.
#[derive(Debug, Default)]
pub(in crate::muc) struct QueueBytes(AtomicUsize);

impl QueueBytes {
    fn try_charge(&self, bytes: usize, budget: usize) -> bool {
        self.0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |held| {
                held.checked_add(bytes).filter(|total| *total <= budget)
            })
            .is_ok()
    }

    fn charge(&self, bytes: usize) {
        self.0.fetch_add(bytes, Ordering::Relaxed);
    }

    fn release(&self, bytes: usize) {
        self.0.fetch_sub(bytes, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn get(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

/// Bytes held against a room and its conference domain, returned when dropped.
#[derive(Debug)]
pub(in crate::muc) struct Charge {
    bytes: usize,
    room: Arc<QueueBytes>,
    service: Arc<QueueBytes>,
}

impl Charge {
    /// Charges the room and then the domain, or neither.
    pub(super) fn try_new(
        bytes: usize,
        room: &Arc<QueueBytes>,
        service: &Arc<QueueBytes>,
        budgets: QueueBudgets,
    ) -> Option<Self> {
        if !room.try_charge(bytes, budgets.room) {
            return None;
        }
        if !service.try_charge(bytes, budgets.service) {
            room.release(bytes);
            return None;
        }
        Some(Self {
            bytes,
            room: Arc::clone(room),
            service: Arc::clone(service),
        })
    }

    /// Charges without checking a budget, for work that must never be refused.
    pub(super) fn forced(bytes: usize, room: &Arc<QueueBytes>, service: &Arc<QueueBytes>) -> Self {
        room.charge(bytes);
        service.charge(bytes);
        Self {
            bytes,
            room: Arc::clone(room),
            service: Arc::clone(service),
        }
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.room.release(self.bytes);
        self.service.release(self.bytes);
    }
}

/// A groupchat that its broadcast holds, so its charge lasts until every occupant was sent a copy.
pub(in crate::muc) struct Payload<A: ChunkAllocator> {
    pub(in crate::muc) message: RoutedStanza<A>,
    #[expect(dead_code, reason = "Held for its drop.")]
    charge: Option<Charge>,
}

impl<A: ChunkAllocator> Payload<A> {
    pub(super) fn new(message: RoutedStanza<A>, charge: Option<Charge>) -> Self {
        Self { message, charge }
    }
}
