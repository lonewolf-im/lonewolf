// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use lonewolf_storage::{Storage, StorageError};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::RoutedStanza;
use prometheus_client::collector::Collector;

use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, DeliveryFuture, HandlerError, HostLookup};

pub struct ServiceContext<'a, A: ChunkAllocator, S: Storage> {
    pub domain: &'a str,
    pub storage: &'a S,
    pub outbound: &'a dyn ServiceOutbound<A>,
}

/// What happened to one stanza that a service sent, or to one headline sent for an account.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Sent {
    /// Queued for the recipient or for the recipient's server, stored for an offline account, or answered for a local
    /// account.
    Delivered,
    /// A policy of the recipient, or of the account it was sent for, dropped it.
    Filtered,
    /// The recipient's queue, or the queue to its server, is full. The stanza is dropped.
    /// Other senders' traffic can cause this, so it says nothing about the recipient's membership.
    Busy,
    /// The recipient's session does not exist. For a message to a bare JID, the account does not exist or has no
    /// offline storage.
    Gone,
    /// The recipient's server cannot be reached, or the stanza may not be sent to this address.
    Unroutable,
    /// The stanza was not valid for this kind of send, the recipient's offline storage refused it, or the server is
    /// stopping or failed internally.
    Failed,
}

/// Sends stanzas from one service domain. It may outlive the handler call that returned it.
///
/// A handler must not keep a sender in state that lives as long as the handler, because the sender keeps the router alive.
/// Move it into a task passed to [`ServiceOutbound::detach`].
pub trait ServiceSender<A: ChunkAllocator>: Send + Sync {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Sends one stanza from the service domain and never waits for the recipient.
    /// A presence, message or IQ request must be addressed to a full JID, except that an IQ request, or a message of type `normal`, may be addressed to an account's bare JID.
    /// The account's server answers such an IQ request to the sending service address.
    /// Such a message follows client delivery rules, and an error it causes is not returned to the service.
    /// An IQ result or error may be addressed to a bare or domain JID.
    /// For a local account, the service's handler receives the answer before this returns, so that handler call must not wait for the caller.
    fn send<'a>(&'a self, stanza: RoutedStanza<A>) -> ExtensionFuture<'a, Sent>;

    /// The current wall-clock time, for what a service stamps. A service reads it here so that tests control it.
    fn wall_now(&self) -> SystemTime;

    /// The current monotonic time, for what a service times. A service reads it here so that tests control it.
    fn now(&self) -> Instant;

    /// Resolves once [`Self::now`] reaches `deadline`.
    fn sleep_until(&self, deadline: Instant) -> ExtensionFuture<'_, ()>;
}

pub trait ServiceOutbound<A: ChunkAllocator>: HostLookup {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Requires a sender in the service domain. Local messages follow client delivery rules.
    /// A component IQ request permits one result or error with the same ID and reversed addresses.
    /// The reply prefers the requesting connection, and queue rejection consumes the attempt.
    fn route<'a>(&'a self, stanza: RoutedStanza<A>) -> DeliveryFuture<'a>;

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

/// One room of a service, as an operator sees it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServiceRoom {
    /// The room ID: the prepared localpart of the room's address.
    pub room: Box<str>,
    pub state: ServiceRoomState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServiceRoomState {
    /// Held by the running service, with or without occupants.
    Live(RoomFacts),
    /// A readable stored record that the running service does not hold.
    Stored(RoomFacts),
    /// A stored record that cannot be read.
    Undecodable,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RoomFacts {
    /// The owners' bare JIDs in byte order, at least one.
    pub owners: Box<[Box<str>]>,
    pub persistent: bool,
    pub public: bool,
    pub occupants: usize,
}

/// What an operator's destroy did.
pub enum RoomDestruction {
    /// Neither a stored record nor a room existed.
    Absent,
    /// The record is deleted, or a room without occupants is removed.
    Destroyed,
    /// The record, if any, is deleted and the room's actor will end the room. Resolves to Some(true) once something
    /// was destroyed, Some(false) when there was nothing to destroy, and None when the actor stopped without answering.
    Ending(ExtensionFuture<'static, Option<bool>>),
}

pub trait ServiceHandler<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Runs once for each service domain the handler serves, before the server accepts any connection.
    /// An error stops the server from starting.
    fn start<'a>(
        &'a self,
        _domain: &'a str,
        _storage: &'a S,
    ) -> ExtensionFuture<'a, Result<(), StorageError>> {
        Box::pin(async { Ok(()) })
    }

    /// Receives an authenticated sender and must not block the calling worker.
    /// Errors answer IQ requests and messages other than errors.
    fn route<'a>(
        &'a self,
        stanza: RoutedStanza<A>,
        context: ServiceContext<'a, A, S>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>>;

    /// The address that answers presence sent to `to`, when it is another resource of the same bare address. The session
    /// of a local sender keeps its directed presence under it.
    fn answering_address(&self, _to: JidRef<'_>) -> Option<String> {
        None
    }

    /// One page of the rooms of `domain` whose IDs sort after `after`, in byte order of the ID, at most `limit`.
    /// None when the handler holds no rooms on `domain`.
    fn rooms<'a>(
        &'a self,
        _domain: &'a str,
        _storage: &'a S,
        _after: Option<&'a str>,
        _limit: NonZeroUsize,
    ) -> Option<ExtensionFuture<'a, Result<Vec<ServiceRoom>, StorageError>>> {
        None
    }

    /// Destroys `room` of `domain` for the operator and tells its occupants `reason`, which is at most 1,024 bytes of
    /// XML character data. Deleting the stored record is the commit point: on an error nothing changed.
    /// Run the returned future to completion, because dropped after the commit it leaves the room in place. Only the
    /// wait in [`RoomDestruction::Ending`] may be bounded.
    /// None when the handler holds no rooms on `domain`.
    fn destroy_room<'a>(
        &'a self,
        _domain: &'a str,
        _storage: &'a S,
        _room: &'a str,
        _reason: Option<&'a str>,
    ) -> Option<ExtensionFuture<'a, Result<RoomDestruction, StorageError>>> {
        None
    }

    /// The metrics of every domain the handler serves. Each handler's collector is registered once, however many
    /// domains share the handler.
    fn collector(&self) -> Option<Box<dyn Collector>> {
        None
    }

    /// Asks the service to say goodbye when the server is told to stop, once for each handler however many domains
    /// share it. Stanzas still flow meanwhile. The server waits a bounded time and then stops anyway.
    fn close(&self) -> ExtensionFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }
}

#[cfg(test)]
mod tests;
