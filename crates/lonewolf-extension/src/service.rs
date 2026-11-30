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
    /// Opaque to the lane; echoed in an undeliverable report.
    pub recipient: u64,
}

pub trait StanzaSource<A: ChunkAllocator>: Send {
    /// Yields stanzas in delivery order, each from the service domain to one full JID.
    fn next(&mut self) -> Option<Result<Outgoing<A>, DeliveryError>>;
}

/// Bound to one service domain.
pub trait FanOut<A: ChunkAllocator>: Send + Sync {
    fn lanes(&self) -> usize;

    /// The lane of the worker running the caller.
    fn current(&self) -> LaneId;

    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Reserves `weight` stanzas on every listed lane, or none. Never waits.
    fn reserve(&self, lanes: &[(LaneId, u32)]) -> Option<Reservation>;

    /// Moves `weight` from the reservation to the source.
    fn submit(
        &self,
        reservation: &mut Reservation,
        lane: LaneId,
        weight: u32,
        source: Box<dyn StanzaSource<A>>,
    );

    /// For events that shrink state.
    fn submit_unmetered(&self, lane: LaneId, source: Box<dyn StanzaSource<A>>);
}

/// Returns the weight it still holds when dropped.
pub struct Reservation {
    held: Vec<(LaneId, u32)>,
    release: Box<dyn FnMut(LaneId, u32) + Send>,
}

impl Reservation {
    /// Lists each lane at most once. Drop passes each lane's remaining weight to `release`.
    pub fn new(held: Vec<(LaneId, u32)>, release: Box<dyn FnMut(LaneId, u32) + Send>) -> Self {
        Self { held, release }
    }

    /// Moves `weight` held on `lane` out of the reservation, or returns false and changes nothing.
    pub fn take(&mut self, lane: LaneId, weight: u32) -> bool {
        match self
            .held
            .iter_mut()
            .find(|(held_lane, _)| *held_lane == lane)
        {
            Some((_, held)) if *held >= weight => {
                *held -= weight;
                true
            }
            _ => false,
        }
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        for &(lane, weight) in &self.held {
            (self.release)(lane, weight);
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Undeliverable {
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

pub trait ServiceOutbound<A: ChunkAllocator>: HostLookup {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Requires a sender in the service domain. Local messages follow client delivery rules.
    /// A component IQ request permits one result or error with the same ID and reversed addresses.
    /// The reply prefers the requesting connection, and queue rejection consumes the attempt.
    fn route<'a>(&'a self, stanza: RoutedStanza<A>) -> DeliveryFuture<'a>;

    fn fan_out(&self) -> Option<Arc<dyn FanOut<A>>> {
        None
    }

    /// Runs on the calling worker until the future ends or the server stops.
    fn detach(&self, task: Pin<Box<dyn Future<Output = ()>>>) -> Result<(), DeliveryError> {
        drop(task);
        Err(DeliveryError)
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
