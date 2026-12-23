// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::fmt;
use std::time::Duration;

use lonewolf_storage::StorageErrorKind;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaError, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::stanza::{
    ApplicationCondition, BuildError, RoutedStanza, Stanza, StanzaError, StanzaErrorCondition,
    WriteError,
};

use crate::blocking::BlockingPresenceChange;
use crate::service::Sent;
use crate::{Deliver, ExtensionFuture};

/// Identifies one bound session among its account's sessions; a rebound resource gets a new value.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SessionId(u64);

impl SessionId {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// A marker a handler attaches to a bound resource to select it for later deliveries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SessionTag {
    /// The resource requested the roster and receives roster pushes.
    Interested,
    /// The resource enabled Message Carbons and receives forwarded copies.
    Carbons,
    /// The resource fetched its account's blocklist and receives blocklist pushes.
    Blocklist,
}

impl SessionTag {
    const fn bit(self) -> u8 {
        1 << (self as u8)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SessionTags(u8);

impl SessionTags {
    pub const fn insert(&mut self, tag: SessionTag) {
        self.0 |= tag.bit();
    }

    pub const fn remove(&mut self, tag: SessionTag) {
        self.0 &= !tag.bit();
    }

    pub const fn contains(self, tag: SessionTag) -> bool {
        self.0 & tag.bit() != 0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TagChange {
    Insert(SessionTag),
    Remove(SessionTag),
}

/// The server could not perform a delivery, so the client stream is closed instead of answered.
#[derive(Debug)]
pub struct DeliveryError;

impl fmt::Display for DeliveryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("stanza delivery failed")
    }
}

impl Error for DeliveryError {}

impl From<ArenaError> for DeliveryError {
    fn from(_: ArenaError) -> Self {
        Self
    }
}

impl From<BuildError> for DeliveryError {
    fn from(_: BuildError) -> Self {
        Self
    }
}

impl From<HandleError> for DeliveryError {
    fn from(_: HandleError) -> Self {
        Self
    }
}

impl From<JidError> for DeliveryError {
    fn from(_: JidError) -> Self {
        Self
    }
}

impl From<WriteError> for DeliveryError {
    fn from(_: WriteError) -> Self {
        Self
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailureKind {
    Storage(StorageErrorKind),
    Delivery,
}

impl FailureKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Storage(StorageErrorKind::Unavailable) => "storage_unavailable",
            Self::Storage(StorageErrorKind::CorruptData) => "storage_corrupt_data",
            Self::Storage(StorageErrorKind::UnsupportedVersion) => "storage_unsupported_version",
            Self::Storage(StorageErrorKind::CommitUnknown) => "storage_commit_unknown",
            Self::Storage(StorageErrorKind::Other) => "storage_other",
            Self::Delivery => "delivery",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Failure {
    pub kind: FailureKind,
    pub operation: &'static str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HandlerError {
    Stanza(StanzaErrorCondition),
    Described {
        condition: StanzaErrorCondition,
        text: lonewolf_xmpp::stanza::StanzaErrorText,
    },
    Application {
        condition: StanzaErrorCondition,
        application: &'static ApplicationCondition,
        text: lonewolf_xmpp::stanza::StanzaErrorText,
    },
    Internal {
        condition: StanzaErrorCondition,
        failure: Failure,
    },
}

impl HandlerError {
    pub const fn described(
        condition: StanzaErrorCondition,
        text: lonewolf_xmpp::stanza::StanzaErrorText,
    ) -> Self {
        Self::Described { condition, text }
    }

    pub const fn text(&self) -> lonewolf_xmpp::stanza::StanzaErrorText {
        match self {
            Self::Described { text, .. } | Self::Application { text, .. } => *text,
            Self::Stanza(_) | Self::Internal { .. } => self.condition().default_text(),
        }
    }

    pub const fn condition(&self) -> StanzaErrorCondition {
        match self {
            Self::Stanza(condition)
            | Self::Described { condition, .. }
            | Self::Application { condition, .. }
            | Self::Internal { condition, .. } => *condition,
        }
    }

    pub const fn application(&self) -> Option<ApplicationCondition> {
        match self {
            Self::Application { application, .. } => Some(**application),
            Self::Stanza(_) | Self::Described { .. } | Self::Internal { .. } => None,
        }
    }

    /// What the requester is told.
    pub const fn stanza_error(&self) -> StanzaError {
        StanzaError::described(self.condition(), self.application(), self.text())
    }

    pub const fn failure(&self) -> Option<Failure> {
        match self {
            Self::Stanza(_) | Self::Described { .. } | Self::Application { .. } => None,
            Self::Internal { failure, .. } => Some(*failure),
        }
    }
}

impl From<StanzaErrorCondition> for HandlerError {
    fn from(condition: StanzaErrorCondition) -> Self {
        Self::Stanza(condition)
    }
}

pub type DeliveryFuture<'a> = ExtensionFuture<'a, Result<(), DeliveryError>>;
pub type IqResponseFuture<'a, A> = ExtensionFuture<'a, Result<RoutedStanza<A>, DeliveryError>>;

/// Builds the stanza for one recipient resource, addressed to the supplied full JID.
pub type StanzaFactory<A> =
    Box<dyn FnMut(Jid, &mut Arena<A>) -> Result<Stanza, DeliveryError> + Send>;

/// Builds one stanza per full JID, in order, or no stanzas to deliver nothing.
pub type CopyFactory<'a, A> =
    Box<dyn FnOnce(&[&str]) -> Result<Vec<RoutedStanza<A>>, DeliveryError> + 'a>;

pub trait HostLookup {
    fn is_local_host(&self, domain: &str) -> bool;

    /// Whether this local domain exchanges stanzas with non-local domains.
    fn federates(&self, _local_domain: &str) -> bool {
        false
    }

    /// Reports registered external component domains so roster contacts can route without federation.
    fn is_component_domain(&self, _domain: &str) -> bool {
        false
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BoundResource {
    pub resource: Box<str>,
    /// The resource has sent available presence and has not withdrawn it.
    pub available: bool,
}

pub trait SessionLookup {
    /// Lists the live resources bound to a local account, sorted by resource.
    fn resources<'a>(
        &'a self,
        account: &'a AccountKey,
    ) -> ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>>;
}

/// Every method runs on the connection worker of the request being handled.
pub trait DeliveryHandle<A: ChunkAllocator>: HostLookup {
    fn arena(&self) -> Result<Arena<A>, DeliveryError>;

    /// Sends an IQ get or set and waits for the result or error that the asked address sends back.
    /// It goes either from a served domain to a bound resource, or from a local account's bare JID to a full JID at
    /// another server or component. The account's policies apply to the second kind.
    /// Never await the session whose stanza is being handled: it reads its next stanza only after the current one.
    /// Ask for an account in detached work: the reply waits for the deliveries ordered before it for that account.
    fn request_iq<'a>(
        &'a self,
        request: RoutedStanza<A>,
        timeout: Duration,
    ) -> IqResponseFuture<'a, A> {
        let _ = (request, timeout);
        Box::pin(async { Err(DeliveryError) })
    }

    /// Sends a `headline` message from a local account's bare JID to a full JID and never waits for the recipient.
    /// Both parties' policies apply. Nothing is stored, copied or archived, and a missing resource gets no fallback.
    /// It is safe inside [`crate::Effects`] ordered for either party.
    fn account_headline<'a>(&'a self, stanza: RoutedStanza<A>) -> ExtensionFuture<'a, Sent> {
        let _ = stanza;
        Box::pin(async { Sent::Failed })
    }

    /// Runs work independently on this worker with its own delivery handle; shutdown cancels it.
    /// That handle sees current storage only, so it does not apply the rules of an account that was deleted.
    fn detach(&self, work: Deliver<A>) -> Result<(), DeliveryError> {
        let _ = work;
        Err(DeliveryError)
    }

    fn tag_session<'a>(&'a self, tag: SessionTag) -> DeliveryFuture<'a>;

    /// Delivers a presence to the available resources of its bare `to` JID.
    /// An offline target is not an error.
    fn to_available<'a>(&'a self, stanza: RoutedStanza<A>) -> DeliveryFuture<'a>;

    /// Routes from a local host to a non-local domain, including a registered component.
    /// Remote failures and rejected component subscriptions bounce to the sender.
    fn to_remote<'a>(&'a self, _stanza: RoutedStanza<A>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }

    /// Delivers a presence to the resources of its bare `to` JID that carry `tag`.
    fn to_tagged<'a>(&'a self, tag: SessionTag, stanza: RoutedStanza<A>) -> DeliveryFuture<'a>;

    /// Builds and delivers one stanza per resource of `account` that carries `tag`.
    fn push_to_tagged<'a>(
        &'a self,
        account: &'a AccountKey,
        tag: SessionTag,
        build: StanzaFactory<A>,
    ) -> DeliveryFuture<'a>;

    /// Delivers copies to tagged sessions except `holders`, with `build` outside router locks.
    /// Changed sessions are skipped; full mailboxes drop the copy and keep their session.
    fn copy_to_tagged<'a>(
        &'a self,
        account: &'a AccountKey,
        tag: SessionTag,
        holders: &'a [SessionId],
        build: CopyFactory<'a, A>,
    ) -> DeliveryFuture<'a> {
        let _ = (account, tag, holders, build);
        Box::pin(async { Err(DeliveryError) })
    }

    /// Evicts tagged resources whose committed roster state cannot be sent safely.
    fn retire_tagged<'a>(&'a self, account: &'a AccountKey, tag: SessionTag) -> DeliveryFuture<'a>;

    /// Sends current presence from each available resource to a bare JID, which may be domain-only.
    fn current_presence<'a>(&'a self, from: &'a AccountKey, to: &'a str) -> DeliveryFuture<'a>;

    /// Sends unavailable presence to a bare JID, which may be domain-only.
    /// Includes each available resource and each retiring resource with a pending withdrawal.
    fn unavailable_presence<'a>(&'a self, from: &'a AccountKey, to: &'a str) -> DeliveryFuture<'a>;

    /// Applies the visibility changes from a committed blocklist edit.
    fn blocking_presence<'a>(&'a self, _change: &'a BlockingPresenceChange) -> DeliveryFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests {
    use super::{SessionTag, SessionTags};

    #[test]
    fn session_tags_insert_and_remove_each_tag_independently() {
        let all = [
            SessionTag::Interested,
            SessionTag::Carbons,
            SessionTag::Blocklist,
        ];
        for tag in all {
            let mut tags = SessionTags::default();
            tags.remove(tag);
            assert_eq!(tags, SessionTags::default());
            for candidate in all {
                tags.insert(candidate);
            }
            assert!(all.into_iter().all(|candidate| tags.contains(candidate)));
            tags.remove(tag);
            tags.remove(tag);
            for candidate in all {
                assert_eq!(tags.contains(candidate), candidate != tag);
            }
        }
    }
}
