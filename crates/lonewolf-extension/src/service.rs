// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use lonewolf_storage::Storage;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::RoutedStanza;

use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, DeliveryFuture, HandlerError, HostLookup};

pub struct ServiceContext<'a, A: ChunkAllocator, S: Storage> {
    pub domain: &'a str,
    pub storage: &'a S,
    pub outbound: &'a dyn ServiceOutbound<A>,
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LaneId(u16);

impl LaneId {
    pub const fn new(index: u16) -> Self {
        Self(index)
    }

    pub const fn get(self) -> u16 {
        self.0
    }
}

pub struct Outgoing<A: ChunkAllocator> {
    pub stanza: RoutedStanza<A>,
    /// Echoed in an undeliverable report. It must not repeat for the same service domain and recipient JID,
    /// because the lane may treat a repeated number as the same visit.
    pub recipient: u64,
}

pub trait StanzaSource<A: ChunkAllocator>: Send {
    /// Yields stanzas in delivery order, each from the service domain to one recipient.
    /// The lane drops a presence, message or IQ request that is not addressed to a full JID and counts it as failed.
    /// An IQ result or error may be addressed to the requester's bare or domain JID.
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>>;

    /// Declares that every stanza has the same `to`, bare `from` and `recipient` as the first.
    /// While that recipient is parked the lane may then hold the source without building its stanzas.
    /// The lane stops a declared source at the first stanza that differs.
    fn single_recipient(&self) -> bool {
        false
    }

    /// Allows the lane to drop this source's stanzas for a recipient that cannot keep up,
    /// instead of giving the recipient up. It is ignored for a source that declares `single_recipient`.
    fn best_effort(&self) -> bool {
        false
    }
}

/// Bound to one service domain.
pub trait FanOut<A: ChunkAllocator>: Send + Sync {
    fn lanes(&self) -> usize;

    /// The lane of the worker running the caller.
    fn current(&self) -> LaneId;

    /// Build each lane stanza in its own arena: parking charges a stanza for the whole arena it keeps alive.
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Reserves `weight` stanzas on every listed lane, or none. Never waits.
    /// Duplicate lanes add up, and an unknown lane refuses the reservation.
    /// An empty list succeeds with nothing held.
    fn reserve(&self, lanes: &[(LaneId, u32)]) -> Option<Reservation>;

    /// Moves `weight` from the reservation to the source.
    /// Panics if the reservation holds less than `weight` on `lane`.
    /// A source of weight 0 is dropped, and the lane stops a source that yields more than `weight` stanzas.
    fn submit(
        &self,
        reservation: &mut Reservation,
        lane: LaneId,
        weight: u32,
        source: Box<dyn StanzaSource<A>>,
    );

    /// For events that shrink state. The lane drops the source when too many unmetered sources are queued.
    /// A queued source should build its stanzas in `next` and hold only shared, reference-counted state.
    fn submit_unmetered(&self, lane: LaneId, source: Box<dyn StanzaSource<A>>);
}

/// Returns the weight it still holds when dropped.
pub struct Reservation {
    held: Held,
    release: Arc<dyn Fn(LaneId, u32) + Send + Sync>,
}

enum Held {
    One(LaneId, u32),
    Many(Box<[(LaneId, u32)]>),
}

impl Reservation {
    /// Lists each lane at most once. Drop passes each lane's remaining weight to `release`.
    pub fn new(held: &[(LaneId, u32)], release: Arc<dyn Fn(LaneId, u32) + Send + Sync>) -> Self {
        let held = match held {
            [(lane, weight)] => Held::One(*lane, *weight),
            lanes => Held::Many(lanes.into()),
        };
        Self { held, release }
    }

    /// Moves `weight` held on `lane` into a new reservation, or returns None and changes nothing.
    pub fn split(&mut self, lane: LaneId, weight: u32) -> Option<Reservation> {
        let held = self.held_mut(lane)?;
        if *held < weight {
            return None;
        }
        *held -= weight;
        Some(Reservation {
            held: Held::One(lane, weight),
            release: Arc::clone(&self.release),
        })
    }

    fn held_mut(&mut self, lane: LaneId) -> Option<&mut u32> {
        match &mut self.held {
            Held::One(held_lane, held) => (*held_lane == lane).then_some(held),
            Held::Many(lanes) => lanes
                .iter_mut()
                .find(|(held_lane, _)| *held_lane == lane)
                .map(|(_, held)| held),
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        match &self.held {
            Held::One(lane, weight) => (self.release)(*lane, *weight),
            Held::Many(lanes) => {
                for &(lane, weight) in lanes.iter() {
                    (self.release)(lane, weight);
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Undeliverable {
    /// Stanzas to the recipient were dropped because its queue was full.
    /// Other senders' traffic can cause this, so it says nothing about the recipient's membership.
    Overflow,
    Gone,
    Unroutable,
}

pub struct UndeliverableReport<'a> {
    pub from: JidRef<'a>,
    pub to: JidRef<'a>,
    pub recipient: u64,
    pub cause: Undeliverable,
}

/// What happened to one stanza a service sent.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Sent {
    /// Queued for the recipient, or for the recipient's server.
    Delivered,
    /// The recipient's policy dropped it.
    Filtered,
    /// The recipient's queue, or the queue to its server, is full. The stanza is dropped.
    /// Other senders' traffic can cause this, so it says nothing about the recipient's membership.
    Busy,
    /// The recipient's session does not exist.
    Gone,
    /// The recipient's server cannot be reached, or a service may not send to this address.
    Unroutable,
    /// The stanza was not valid for a service to send, or the server is stopping or failed internally.
    Failed,
}

/// Sends stanzas from one service domain. It may outlive the handler call that returned it.
///
/// A handler must not keep a sender in state that lives as long as the handler, because the sender keeps the router alive.
/// Move it into a task passed to [`ServiceOutbound::detach`].
pub trait ServiceSender<A: ChunkAllocator>: Send + Sync {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Sends one stanza from the service domain and never waits for the recipient.
    /// A presence, message or IQ request must be addressed to a full JID. An IQ result or error may be addressed to a bare or domain JID.
    fn send<'a>(&'a self, stanza: RoutedStanza<A>) -> ExtensionFuture<'a, Sent>;
}

pub trait ServiceOutbound<A: ChunkAllocator>: HostLookup {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Requires a sender in the service domain. Local messages follow client delivery rules.
    /// A component IQ request permits one result or error with the same ID and reversed addresses.
    /// The reply prefers the requesting connection, and queue rejection consumes the attempt.
    fn route<'a>(&'a self, stanza: RoutedStanza<A>) -> DeliveryFuture<'a>;

    fn fan_out(&self) -> Option<Arc<dyn FanOut<A>>> {
        None
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<A>>> {
        None
    }

    /// Runs on the calling worker until the future ends or the server stops; a rejected task is returned.
    fn detach(
        &self,
        task: Pin<Box<dyn Future<Output = ()>>>,
    ) -> Result<(), Pin<Box<dyn Future<Output = ()>>>> {
        Err(task)
    }
}

pub trait ServiceHandler<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Receives an authenticated sender and must not block the calling worker.
    /// Errors answer IQ requests and messages other than errors.
    fn route<'a>(
        &'a self,
        stanza: RoutedStanza<A>,
        context: ServiceContext<'a, A, S>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>>;

    /// Reports that stanzas to a recipient were not delivered.
    /// A handler must not end the recipient's membership on `Overflow`, which other senders' traffic can cause.
    /// `Gone` and `Unroutable` describe the recipient itself.
    fn undeliverable<'a>(
        &'a self,
        context: ServiceContext<'a, A, S>,
        report: UndeliverableReport<'a>,
    ) -> ExtensionFuture<'a, ()> {
        let _ = (context, report);
        Box::pin(async {})
    }
}

#[cfg(test)]
pub(crate) mod tests;
