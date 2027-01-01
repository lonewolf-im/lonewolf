// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::RoutedStanza;

use crate::archive::ArchiveId;
use crate::delivery::{DeliveryFuture, DeliveryHandle, SessionId};
use crate::presence::PresenceTransition;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MessageRole {
    Sent,
    Received,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MessageOutcome {
    /// A local session mailbox admitted the message.
    Routed,
    /// The offline fallback stored the message.
    Stored,
    /// A service accepted the message.
    Forwarded,
    /// The sender received an error.
    Rejected,
    /// The message was discarded without a reply.
    Discarded,
}

pub struct MessageEvent<'a, A: ChunkAllocator> {
    pub account: &'a AccountKey,
    pub role: MessageRole,
    /// The message as routed, including its stanza ID.
    pub stanza: &'a RoutedStanza<A>,
    pub outcome: MessageOutcome,
    /// This account's archive entry for the message.
    pub archived: Option<ArchiveId>,
    /// Sessions of `account` that already have the message: its sender and routed recipients.
    pub holders: &'a [SessionId],
    /// The error queued for the local sender when the outcome is `Rejected`.
    pub rejection: Option<&'a RoutedStanza<A>>,
}

impl<A: ChunkAllocator> Copy for MessageEvent<'_, A> {}

impl<A: ChunkAllocator> Clone for MessageEvent<'_, A> {
    fn clone(&self) -> Self {
        *self
    }
}

pub trait MessageObserver<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Runs after the outcome is known and cannot change the message.
    /// Read transactions must end before a delivery starts.
    /// An archived message can hold its accounts' place in the order while this runs, so never await an IQ request here.
    fn observe<'a>(
        &'a self,
        event: MessageEvent<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a>;
}

pub enum SessionEvent<'a, A: ChunkAllocator> {
    /// The resource is bound and can receive stanzas.
    Bound,
    Presence {
        transition: PresenceTransition,
        stanza: &'a RoutedStanza<A>,
    },
    Ended,
}

impl<A: ChunkAllocator> Copy for SessionEvent<'_, A> {}

impl<A: ChunkAllocator> Clone for SessionEvent<'_, A> {
    fn clone(&self) -> Self {
        *self
    }
}

pub struct SessionChange<'a, A: ChunkAllocator> {
    /// The resource's full JID.
    pub session: JidRef<'a>,
    pub event: SessionEvent<'a, A>,
}

impl<A: ChunkAllocator> Copy for SessionChange<'_, A> {}

impl<A: ChunkAllocator> Clone for SessionChange<'_, A> {
    fn clone(&self) -> Self {
        *self
    }
}

pub trait SessionObserver<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Runs before the server accepts connections, once for each host.
    fn start(&self, _storage: &S) {}

    /// Runs after the change and cannot change the session.
    fn session_changed<'a>(
        &'a self,
        change: SessionChange<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ContactPresenceKind {
    Available,
    Unavailable,
    Error,
}

pub struct ContactPresence<'a, A: ChunkAllocator> {
    /// The local account the presence is addressed to. It may not exist.
    pub account: &'a AccountKey,
    pub kind: ContactPresenceKind,
    /// `from` is the sender on another server or component; it may be bare or full.
    pub stanza: &'a RoutedStanza<A>,
}

impl<A: ChunkAllocator> Copy for ContactPresence<'_, A> {}

impl<A: ChunkAllocator> Clone for ContactPresence<'_, A> {
    fn clone(&self) -> Self {
        *self
    }
}

pub trait ContactPresenceObserver<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Runs after the presence was admitted for `account` and cannot change its delivery.
    /// A sender on another server may share no subscription with the account. A component's presence is reported only
    /// when [`crate::presence::PresenceHandler::accepts_presence`] accepts it and the account is subscribed to the sender.
    /// The sender's stream waits for this call: read storage at most once, and detach any other work.
    fn contact_presence<'a>(
        &'a self,
        presence: ContactPresence<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a>;
}
