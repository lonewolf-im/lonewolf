// SPDX-License-Identifier: Apache-2.0

//! Stanza trees retain their data in one arena. Builders leave payload schema validation to protocol handlers.

use std::fmt;
use std::io;

use futures_util::io::{AsyncWrite, AsyncWriteExt};
use lonewolf_util::arena::{Arena, ArenaError, ArenaRead, ChunkAllocator, Handle, HandleError};

use crate::jid::{Jid, JidError, JidRef};

pub mod data_form;
mod element;
mod error;
pub mod forwarding;
pub(crate) mod incoming;
pub(crate) mod namespace;
mod routed;
pub mod rsm;
mod storage;
pub(crate) mod xml;

pub use element::{AttributeRef, Element, ElementBuilder, ElementRef, NodeRef};
pub use error::{StanzaError, StanzaErrorClass, StanzaErrorText, error_element_in};
pub use incoming::{RejectedStanza, StanzaRejection};
pub use routed::{CopyError, RoutedStanza};
pub use xml::{escape, escaped_attribute_chars, escaped_len, is_xml_text};

use element::{Attribute, AttributesBuilder, ElementFrame};
use namespace::{ContextView, NamespaceContext, NamespaceCopies, Rescope, Scope};
use storage::{SliceBuilder, StoredSlice};

pub const CLIENT_NAMESPACE: &str = "jabber:client";
pub const SERVER_NAMESPACE: &str = "jabber:server";
pub const COMPONENT_ACCEPT_NAMESPACE: &str = "jabber:component:accept";
pub const STREAM_NAMESPACE: &str = "http://etherx.jabber.org/streams";
pub const STANZA_ERROR_NAMESPACE: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
pub const XML_NAMESPACE: &str = xml::XML_NAMESPACE;

/// Includes the root element. Bounds recursive copying and writing.
pub const MAX_ELEMENT_DEPTH: usize = 128;
/// Counts each subtree occurrence, including text nodes and the root.
pub const MAX_ELEMENT_NODES: usize = 65_536;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StanzaNamespace {
    Client,
    Server,
    ComponentAccept,
}

impl StanzaNamespace {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Client => CLIENT_NAMESPACE,
            Self::Server => SERVER_NAMESPACE,
            Self::ComponentAccept => COMPONENT_ACCEPT_NAMESPACE,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StanzaKind {
    Message,
    Presence,
    Iq,
}

impl StanzaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Presence => "presence",
            Self::Iq => "iq",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MessageType {
    Normal,
    Chat,
    Groupchat,
    Headline,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PresenceType {
    Available,
    Unavailable,
    Subscribe,
    Subscribed,
    Unsubscribe,
    Unsubscribed,
    Probe,
    Error,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IqType {
    Get,
    Set,
    Result,
    Error,
}

/// An application-specific child of a stanza error, without content.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ApplicationCondition {
    pub name: &'static str,
    pub namespace: &'static str,
    /// The name and value of its only attribute.
    pub attribute: Option<(&'static str, &'static str)>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StanzaErrorCondition {
    BadRequest,
    Conflict,
    FeatureNotImplemented,
    Forbidden,
    InternalServerError,
    ItemNotFound,
    JidMalformed,
    NotAcceptable,
    NotAllowed,
    NotAuthorized,
    /// Uses `wait` because the client can retry after the policy allows it.
    PolicyViolation,
    RegistrationRequired,
    RemoteServerNotFound,
    RemoteServerTimeout,
    ResourceConstraint,
    ServiceUnavailable,
    /// Uses `cancel`, as XEP-0060 does.
    UnexpectedRequest,
}

impl StanzaErrorCondition {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BadRequest => "bad-request",
            Self::Conflict => "conflict",
            Self::FeatureNotImplemented => "feature-not-implemented",
            Self::Forbidden => "forbidden",
            Self::InternalServerError => "internal-server-error",
            Self::ItemNotFound => "item-not-found",
            Self::JidMalformed => "jid-malformed",
            Self::NotAcceptable => "not-acceptable",
            Self::NotAllowed => "not-allowed",
            Self::NotAuthorized => "not-authorized",
            Self::PolicyViolation => "policy-violation",
            Self::RegistrationRequired => "registration-required",
            Self::RemoteServerNotFound => "remote-server-not-found",
            Self::RemoteServerTimeout => "remote-server-timeout",
            Self::ResourceConstraint => "resource-constraint",
            Self::ServiceUnavailable => "service-unavailable",
            Self::UnexpectedRequest => "unexpected-request",
        }
    }

    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "bad-request" => Self::BadRequest,
            "conflict" => Self::Conflict,
            "feature-not-implemented" => Self::FeatureNotImplemented,
            "forbidden" => Self::Forbidden,
            "internal-server-error" => Self::InternalServerError,
            "item-not-found" => Self::ItemNotFound,
            "jid-malformed" => Self::JidMalformed,
            "not-acceptable" => Self::NotAcceptable,
            "not-allowed" => Self::NotAllowed,
            "not-authorized" => Self::NotAuthorized,
            "policy-violation" => Self::PolicyViolation,
            "registration-required" => Self::RegistrationRequired,
            "remote-server-not-found" => Self::RemoteServerNotFound,
            "remote-server-timeout" => Self::RemoteServerTimeout,
            "resource-constraint" => Self::ResourceConstraint,
            "service-unavailable" => Self::ServiceUnavailable,
            "unexpected-request" => Self::UnexpectedRequest,
            _ => return None,
        })
    }

    pub const fn error_type(self) -> &'static str {
        self.error_class().as_str()
    }

    const fn error_class(self) -> StanzaErrorClass {
        match self {
            Self::BadRequest | Self::JidMalformed | Self::NotAcceptable => StanzaErrorClass::Modify,
            Self::Conflict
            | Self::FeatureNotImplemented
            | Self::ItemNotFound
            | Self::NotAllowed
            | Self::RemoteServerNotFound
            | Self::ServiceUnavailable
            | Self::InternalServerError
            | Self::UnexpectedRequest => StanzaErrorClass::Cancel,
            Self::Forbidden | Self::NotAuthorized | Self::RegistrationRequired => {
                StanzaErrorClass::Auth
            }
            Self::PolicyViolation | Self::RemoteServerTimeout | Self::ResourceConstraint => {
                StanzaErrorClass::Wait
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StanzaType {
    Message(MessageType),
    Presence(PresenceType),
    Iq(IqType),
}

impl StanzaType {
    pub fn kind(self) -> StanzaKind {
        match self {
            Self::Message(_) => StanzaKind::Message,
            Self::Presence(_) => StanzaKind::Presence,
            Self::Iq(_) => StanzaKind::Iq,
        }
    }

    /// Default message and available presence types omit the XML attribute.
    pub fn as_str(self) -> Option<&'static str> {
        match self {
            Self::Message(MessageType::Normal) | Self::Presence(PresenceType::Available) => None,
            Self::Message(MessageType::Chat) => Some("chat"),
            Self::Message(MessageType::Groupchat) => Some("groupchat"),
            Self::Message(MessageType::Headline) => Some("headline"),
            Self::Message(MessageType::Error)
            | Self::Presence(PresenceType::Error)
            | Self::Iq(IqType::Error) => Some("error"),
            Self::Presence(PresenceType::Unavailable) => Some("unavailable"),
            Self::Presence(PresenceType::Subscribe) => Some("subscribe"),
            Self::Presence(PresenceType::Subscribed) => Some("subscribed"),
            Self::Presence(PresenceType::Unsubscribe) => Some("unsubscribe"),
            Self::Presence(PresenceType::Unsubscribed) => Some("unsubscribed"),
            Self::Presence(PresenceType::Probe) => Some("probe"),
            Self::Iq(IqType::Get) => Some("get"),
            Self::Iq(IqType::Set) => Some("set"),
            Self::Iq(IqType::Result) => Some("result"),
        }
    }

    pub fn is_error(self) -> bool {
        matches!(
            self,
            Self::Message(MessageType::Error)
                | Self::Presence(PresenceType::Error)
                | Self::Iq(IqType::Error)
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BuildError {
    Allocation(ArenaError),
    Access(HandleError),
    Jid(JidError),
    InvalidName,
    InvalidNamespace,
    InvalidText,
    DuplicateAttribute,
    ReservedAttribute,
    MissingIqId,
    InvalidIqPayload,
    InvalidErrorPayload,
    MissingServerAddresses,
    NotIqRequest,
    InvalidErrorSource,
    TreeLimitExceeded,
}

impl BuildError {
    /// Reports a stanza that exceeds its own limits, not a shortage of the memory that all stanzas share.
    pub fn exceeds_stanza_limit(&self) -> bool {
        matches!(
            self,
            Self::TreeLimitExceeded
                | Self::Allocation(ArenaError::ArenaLimitExceeded)
                | Self::Jid(JidError::AllocationFailed(ArenaError::ArenaLimitExceeded))
        )
    }
}

/// The size of a serialized stanza.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WrittenExtent {
    pub len: usize,
    pub declarations: usize,
}

/// Counts written bytes and fails once the count passes `limit`.
struct Counter {
    len: usize,
    limit: usize,
}

impl fmt::Write for Counter {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.len = self
            .len
            .checked_add(value.len())
            .filter(|len| *len <= self.limit)
            .ok_or(fmt::Error)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteError {
    Access(HandleError),
    Output(fmt::Error),
}

#[derive(Debug)]
pub enum AsyncWriteError {
    Access(HandleError),
    Output(io::Error),
}

#[derive(Clone, Copy)]
struct Header {
    stanza_type: StanzaType,
    original_message_type: Option<Handle<str>>,
    namespace: StanzaNamespace,
    from: Option<Jid>,
    to: Option<Jid>,
    id: Option<Handle<str>>,
    lang: Option<Handle<str>>,
}

#[derive(Clone, Copy)]
struct StanzaData {
    header: Header,
    namespaces: NamespaceContext,
    attributes: StoredSlice<Attribute>,
    children: StoredSlice<Element>,
}

/// Holds an immutable stanza without retaining its arena.
#[derive(Clone, Copy)]
pub struct Stanza {
    data: Handle<StanzaData>,
}

/// Borrows a stanza for no longer than the arena borrow, even after freezing.
///
/// ```compile_fail
/// use lonewolf_util::arena::{Arena, ArenaConfig};
/// use lonewolf_xmpp::stanza::{
///     PresenceType, Stanza, StanzaNamespace, StanzaType,
/// };
/// let view = {
///     let mut arena = Arena::try_new(ArenaConfig::default()).unwrap();
///     let stanza = Stanza::builder_in(
///         StanzaType::Presence(PresenceType::Available),
///         StanzaNamespace::Client,
///         &mut arena,
///     ).build().unwrap();
///     stanza.resolve(&arena).unwrap()
/// };
/// println!("{:?}", view.kind());
/// ```
pub struct StanzaRef<'a, R: ArenaRead> {
    arena: &'a R,
    data: &'a StanzaData,
}

/// Keeps retained storage in the caller's arena, including after failed builds.
///
/// Removing or replacing content does not reclaim its arena allocations.
pub struct StanzaBuilder<'a, A: ChunkAllocator> {
    arena: &'a mut Arena<A>,
    header: Header,
    namespaces: NamespaceContext,
    attributes: AttributesBuilder,
    children: SliceBuilder<Element>,
}

impl Stanza {
    pub fn builder_in<A: ChunkAllocator>(
        stanza_type: StanzaType,
        namespace: StanzaNamespace,
        arena: &mut Arena<A>,
    ) -> StanzaBuilder<'_, A> {
        StanzaBuilder {
            arena,
            header: Header {
                stanza_type,
                original_message_type: None,
                namespace,
                from: None,
                to: None,
                id: None,
                lang: None,
            },
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        }
    }

    /// Borrows from the arena that owns this stanza.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for a different arena.
    pub fn resolve<'a, R: ArenaRead>(&self, arena: &'a R) -> Result<StanzaRef<'a, R>, HandleError> {
        Ok(StanzaRef {
            arena,
            data: arena.get(self.data)?,
        })
    }

    /// Re-scopes like [`StanzaRef::rescope_in`] inside the arena that owns this stanza.
    ///
    /// Returns the same validation errors, [`BuildError::Access`] for another arena,
    /// or [`BuildError::Allocation`] if allocation fails.
    pub fn rescope_derive_in<A: ChunkAllocator>(
        &self,
        namespace: StanzaNamespace,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        let data = *arena.get(self.data)?;
        if data.header.namespace == namespace {
            return Ok(*self);
        }
        let from = data.header.namespace.as_str();
        let to = arena.try_alloc_str(namespace.as_str())?;
        let mut copies = NamespaceCopies::default();
        let namespaces = data
            .namespaces
            .rescope_shared_in(from, to, arena, &mut copies)?;
        let mut children = SliceBuilder::from_slice(data.children);
        for index in 0..data.children.get(arena)?.len() {
            let child = data.children.get(arena)?[index];
            if child.resolve(arena)?.namespace() == from {
                let rescoped = child.rescope_shared_in(from, to, arena, &mut copies)?;
                children.set(index, rescoped, arena)?;
            }
        }
        StanzaBuilder {
            arena,
            header: Header {
                namespace,
                ..data.header
            },
            namespaces,
            attributes: AttributesBuilder::from_slice(data.attributes),
            children,
        }
        .build()
    }

    /// Shares unchanged storage. Edits do not alter the source stanza.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] unless `arena` owns the source.
    pub fn derive_in<'a, A: ChunkAllocator>(
        &self,
        arena: &'a mut Arena<A>,
    ) -> Result<StanzaBuilder<'a, A>, HandleError> {
        let data = *arena.get(self.data)?;
        Ok(StanzaBuilder {
            arena,
            header: data.header,
            namespaces: data.namespaces,
            attributes: AttributesBuilder::from_slice(data.attributes),
            children: SliceBuilder::from_slice(data.children),
        })
    }

    /// Builds an IQ result with the request ID and reversed addresses.
    ///
    /// Preserves the namespace and language but drops children and extension
    /// attributes. All retained data stays in the source arena.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::NotIqRequest`] unless the source is an IQ request,
    /// or [`BuildError::Access`] if `arena` does not own the source.
    pub fn reply_in<'a, A: ChunkAllocator>(
        &self,
        arena: &'a mut Arena<A>,
    ) -> Result<StanzaBuilder<'a, A>, BuildError> {
        let mut header = arena.get(self.data)?.header;
        if !matches!(
            header.stanza_type,
            StanzaType::Iq(IqType::Get | IqType::Set)
        ) {
            return Err(BuildError::NotIqRequest);
        }
        header.stanza_type = StanzaType::Iq(IqType::Result);
        header.original_message_type = None;
        std::mem::swap(&mut header.from, &mut header.to);
        Ok(StanzaBuilder {
            arena,
            header,
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        })
    }

    /// Keeps the payload and ID, swaps addresses, and drops extension attributes.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidErrorSource`] for an IQ response or an error stanza.
    pub fn error_reply_in<'a, A: ChunkAllocator>(
        &self,
        arena: &'a mut Arena<A>,
        error: StanzaError,
    ) -> Result<StanzaBuilder<'a, A>, BuildError> {
        let mut header = arena.get(self.data)?.header;
        header.stanza_type = error_reply_type(header.stanza_type)?;
        header.original_message_type = None;
        let StanzaData {
            children,
            namespaces,
            ..
        } = *arena.get(self.data)?;
        let error = error::error_element_in(header.namespace, error, arena)?;
        std::mem::swap(&mut header.from, &mut header.to);
        StanzaBuilder {
            arena,
            header,
            namespaces,
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::from_slice(children),
        }
        .child(error)
    }

    /// Builds an error reply to this stanza for `to` in `arena`, which owns both.
    ///
    /// A reply that exceeds the limits of a stanza there gets an arena of its own and leaves out the payload.
    ///
    /// # Errors
    ///
    /// Returns the errors of [`StanzaRef::error_reply`], or [`BuildError::Access`] if `arena` does not own the source.
    pub fn into_error_reply<A: ChunkAllocator + Clone>(
        self,
        mut arena: Arena<A>,
        allocator: &A,
        to: Option<Jid>,
        error: StanzaError,
    ) -> Result<(Stanza, Arena<A>), BuildError> {
        let reply = self
            .error_reply_in(&mut arena, error)
            .and_then(|reply| reply.to(to)?.build());
        match reply {
            Err(excess) if excess.exceeds_stanza_limit() => {
                let to = to.map(|to| to.resolve(&arena)).transpose()?;
                self.resolve(&arena)?
                    .error_reply_without_payload(allocator, to, error)
            }
            reply => Ok((reply?, arena)),
        }
    }
}

fn error_reply_type(stanza_type: StanzaType) -> Result<StanzaType, BuildError> {
    match stanza_type {
        StanzaType::Iq(IqType::Get | IqType::Set) => Ok(StanzaType::Iq(IqType::Error)),
        StanzaType::Message(_) if !stanza_type.is_error() => {
            Ok(StanzaType::Message(MessageType::Error))
        }
        StanzaType::Presence(_) if !stanza_type.is_error() => {
            Ok(StanzaType::Presence(PresenceType::Error))
        }
        _ => Err(BuildError::InvalidErrorSource),
    }
}

impl<'a, R: ArenaRead> StanzaRef<'a, R> {
    pub fn kind(&self) -> StanzaKind {
        self.data.header.stanza_type.kind()
    }

    pub fn stanza_type(&self) -> StanzaType {
        self.data.header.stanza_type
    }

    pub fn namespace(&self) -> StanzaNamespace {
        self.data.header.namespace
    }

    pub fn from(&self) -> Result<Option<JidRef<'a>>, HandleError> {
        self.data
            .header
            .from
            .map(|jid| jid.resolve(self.arena))
            .transpose()
    }

    pub fn to(&self) -> Result<Option<JidRef<'a>>, HandleError> {
        self.data
            .header
            .to
            .map(|jid| jid.resolve(self.arena))
            .transpose()
    }

    pub fn id(&self) -> Result<Option<&'a str>, HandleError> {
        self.data.header.id.map(|id| self.arena.get(id)).transpose()
    }

    pub fn lang(&self) -> Result<Option<&'a str>, HandleError> {
        self.data
            .header
            .lang
            .map(|lang| self.arena.get(lang))
            .transpose()
    }

    /// Yields extension attributes in insertion order.
    ///
    /// Common attributes use [`Self::from`], [`Self::to`], [`Self::id`],
    /// [`Self::lang`], and [`Self::stanza_type`].
    pub fn attributes(
        &self,
    ) -> Result<impl Iterator<Item = Result<AttributeRef<'a>, HandleError>> + 'a, HandleError> {
        element::attributes(self.data.attributes, self.arena)
    }

    /// Matches extension attributes by local name and namespace URI.
    ///
    /// Common stanza attributes require their typed accessors.
    pub fn attribute(&self, name: &str, namespace: &str) -> Result<Option<&'a str>, HandleError> {
        for value in self.attributes()? {
            let value = value?;
            if value.name == name && value.namespace == namespace {
                return Ok(Some(value.value));
            }
        }
        Ok(None)
    }

    /// Preserves child insertion order.
    pub fn children(
        &self,
    ) -> Result<impl Iterator<Item = Result<ElementRef<'a, R>, HandleError>> + 'a, HandleError>
    {
        let arena = self.arena;
        let namespaces = self.data.namespaces;
        Ok(self
            .data
            .children
            .get(arena)?
            .iter()
            .map(move |child| child.resolve_within(arena, namespaces)))
    }

    /// Returns only the first child with this local name and namespace URI.
    pub fn child(
        &self,
        name: &str,
        namespace: &str,
    ) -> Result<Option<ElementRef<'a, R>>, HandleError> {
        for child in self.children()? {
            let child = child?;
            if child.name() == name && child.namespace() == namespace {
                return Ok(Some(child));
            }
        }
        Ok(None)
    }

    /// Copies all content. The source arena can be dropped after this call.
    pub fn clone_in<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Stanza, BuildError> {
        self.to_builder_in(arena)?.build()
    }

    /// Copies the content namespace per RFC 6120 §4.8.3, preserving foreign subtrees.
    pub fn rescope_in<A: ChunkAllocator>(
        &self,
        namespace: StanzaNamespace,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        if namespace == self.namespace() {
            return self.clone_in(arena);
        }
        let mut header = self.copy_header_in(arena)?;
        header.namespace = namespace;
        let mut copies = NamespaceCopies::default();
        let mut rescoped = NamespaceCopies::default();
        let namespaces = self.data.namespaces.rescope_in(
            self.namespace().as_str(),
            namespace.as_str(),
            self.arena,
            arena,
            &mut rescoped,
        )?;
        let attributes =
            AttributesBuilder::copy_from(self.data.attributes, self.arena, &mut copies, arena)?;
        let mut children = SliceBuilder::new();
        for child in self.children()? {
            let child = child?.rescope_with_namespaces(
                self.namespace().as_str(),
                namespace.as_str(),
                arena,
                &mut copies,
                &mut rescoped,
            )?;
            children.push(child, arena)?;
        }
        StanzaBuilder {
            arena,
            header,
            namespaces,
            attributes,
            children,
        }
        .build()
    }

    /// Copies all content into the destination before applying edits.
    pub fn to_builder_in<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
    ) -> Result<StanzaBuilder<'b, A>, BuildError> {
        self.to_builder_in_filtered(arena, |_| Ok(true))
    }

    /// Evaluates `keep` on source children before copying them into the destination.
    pub fn to_builder_in_filtered<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
        mut keep: impl FnMut(&ElementRef<'a, R>) -> Result<bool, HandleError>,
    ) -> Result<StanzaBuilder<'b, A>, BuildError> {
        let header = self.copy_header_in(arena)?;
        let mut copies = NamespaceCopies::default();
        let namespaces = self
            .data
            .namespaces
            .clone_in(self.arena, arena, &mut copies)?;
        let attributes =
            AttributesBuilder::copy_from(self.data.attributes, self.arena, &mut copies, arena)?;
        let mut children = SliceBuilder::new();
        for child in self.children()? {
            let child = child?;
            if keep(&child)? {
                children.push(child.clone_with_namespaces(arena, &mut copies)?, arena)?;
            }
        }
        Ok(StanzaBuilder {
            arena,
            header,
            namespaces,
            attributes,
            children,
        })
    }

    fn copy_header_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
    ) -> Result<Header, BuildError> {
        Ok(Header {
            stanza_type: self.stanza_type(),
            original_message_type: self
                .data
                .header
                .original_message_type
                .map(|value| self.arena.get(value))
                .transpose()?
                .map(|value| arena.try_alloc_str(value))
                .transpose()?,
            namespace: self.namespace(),
            from: self.from()?.map(|jid| jid.clone_in(arena)).transpose()?,
            to: self.to()?.map(|jid| jid.clone_in(arena)).transpose()?,
            id: self.id()?.map(|id| arena.try_alloc_str(id)).transpose()?,
            lang: self
                .lang()?
                .map(|lang| arena.try_alloc_str(lang))
                .transpose()?,
        })
    }

    /// Reports whether the stanza has at most `limit` elements below it, without visiting more than needed.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for an unresolved handle.
    pub fn has_at_most_descendant_elements(&self, limit: usize) -> Result<bool, HandleError> {
        let mut remaining = limit;
        for child in self.children()? {
            if !child?.spend(&mut remaining, 1, 0)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Estimates the arena bytes that [`Self::compact_in`] needs, stopping once the estimate passes `limit`.
    ///
    /// The estimate is the written length plus a typical fixed cost per element and
    /// attribute. It is a heuristic for choosing whether a copy is worth trying and
    /// is not a bound. The walk stops as soon as the structure alone passes `limit`.
    /// Returns `limit + 1` for a larger estimate.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for an unresolved handle.
    pub fn compact_estimate(&self, limit: usize) -> Result<usize, HandleError> {
        const ELEMENT_BYTES: usize = 256;
        const ATTRIBUTE_BYTES: usize = 320;
        let mut remaining = limit;
        let attributes = self.data.attributes.get(self.arena)?.len();
        let root = ELEMENT_BYTES.saturating_add(ATTRIBUTE_BYTES.saturating_mul(attributes));
        if remaining < root {
            return Ok(limit.saturating_add(1));
        }
        remaining -= root;
        for child in self.children()? {
            if !child?.spend(&mut remaining, ELEMENT_BYTES, ATTRIBUTE_BYTES)? {
                return Ok(limit.saturating_add(1));
            }
        }
        let structure = limit - remaining;
        match self.written_len_as(self.namespace(), remaining) {
            Ok(written) => Ok(structure.saturating_add(written)),
            Err(WriteError::Access(error)) => Err(error),
            Err(WriteError::Output(_)) => Ok(limit.saturating_add(1)),
        }
    }

    fn copy_content_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'a>,
    ) -> Result<(NamespaceContext, SliceBuilder<Element>), BuildError> {
        let namespaces = self.data.namespaces.copy_within_in(
            self.arena,
            NamespaceContext::default(),
            arena,
            copies,
            NamespaceContext::default(),
        )?;
        let mut children = SliceBuilder::new();
        for child in self.children()? {
            let child = child?.clone_within_in(arena, copies, self.data.namespaces, namespaces)?;
            children.push(child, arena)?;
        }
        Ok((namespaces, children))
    }

    /// Copies the stanza into `arena` and leaves out storage that the source arena holds for removed content.
    ///
    /// Shadowed namespace declarations and redundant ones are left out, unless another prefix maps the same URI,
    /// and each namespace URI is stored once. The copy
    /// keeps the per-element and per-attribute storage of the source, so it is not
    /// smaller than the stanza's own structure.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] for an unresolved handle or
    /// [`BuildError::Allocation`] if allocation fails.
    pub fn compact_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        let header = self.copy_header_in(arena)?;
        let mut copies = NamespaceCopies::default();
        let attributes =
            AttributesBuilder::copy_from(self.data.attributes, self.arena, &mut copies, arena)?;
        let (namespaces, children) = self.copy_content_in(arena, &mut copies)?;
        StanzaBuilder {
            arena,
            header,
            namespaces,
            attributes,
            children,
        }
        .build_validated()
    }

    /// Copies the children that `keep` accepts, without any binding of the stream namespace.
    ///
    /// Returns `None` as soon as the copies take more than `limit` bytes as the children of a stanza without
    /// declarations. The copies share their bindings, but each of them declares on its own what it needs.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] for an unresolved handle or
    /// [`BuildError::Allocation`] if allocation fails.
    pub fn clone_children_without_stream_in<A: ChunkAllocator>(
        &self,
        mut keep: impl FnMut(&ElementRef<'a, R>) -> bool,
        limit: usize,
        arena: &mut Arena<A>,
    ) -> Result<Option<Vec<Element>>, BuildError> {
        let mut copies = NamespaceCopies::without_stream();
        let mut counter = Counter { len: 0, limit };
        let mut children = Vec::new();
        for child in self.children()? {
            let child = child?;
            if !keep(&child) {
                continue;
            }
            let copy = child.clone_with_namespaces(arena, &mut copies)?;
            let namespace = Some(self.namespace().as_str());
            match copy.resolve(&*arena)?.write_in(
                &mut counter,
                namespace,
                &mut Scope::default(),
                None,
            ) {
                Ok(()) => children.push(copy),
                Err(WriteError::Output(_)) => return Ok(None),
                Err(WriteError::Access(error)) => return Err(error.into()),
            }
        }
        Ok(Some(children))
    }

    /// Counts the bytes of [`Self::write_xml_as`] and stops once the count passes `limit`.
    ///
    /// Returns `limit + 1` for a longer stanza.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Access`] for an unresolved handle.
    pub fn written_len_as(
        &self,
        namespace: StanzaNamespace,
        limit: usize,
    ) -> Result<usize, WriteError> {
        self.written_extent_as(namespace, limit)
            .map(|extent| extent.len)
    }

    /// Measures the bytes of [`Self::write_xml_as`] and the declarations it keeps in scope.
    ///
    /// The length stops at `limit` and reports `limit + 1` for a longer stanza.
    /// The declarations are the most that any element has in scope at once, not counting the stream header.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Access`] for an unresolved handle.
    pub fn written_extent_as(
        &self,
        namespace: StanzaNamespace,
        limit: usize,
    ) -> Result<WrittenExtent, WriteError> {
        let mut counter = Counter { len: 0, limit };
        let mut scope = Scope::measuring();
        match self.write_scoped(namespace, &mut counter, &mut scope) {
            Ok(()) => Ok(WrittenExtent {
                len: counter.len,
                declarations: scope.widest(),
            }),
            Err(WriteError::Output(_)) => Ok(WrittenExtent {
                len: limit.saturating_add(1),
                declarations: scope.widest(),
            }),
            Err(error) => Err(error),
        }
    }

    /// Builds an error reply to this stanza for `to` in an arena of its own, which is wiped if the source is.
    ///
    /// The reply repeats the payload only if it stays within the limits of a stanza, and never the source attributes.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidErrorSource`] for an IQ response or an error stanza, and the
    /// errors of a copy that fails for another reason than the limits of a stanza.
    pub fn error_reply<A: ChunkAllocator + Clone>(
        &self,
        allocator: &A,
        to: Option<JidRef<'_>>,
        error: StanzaError,
    ) -> Result<(Stanza, Arena<A>), BuildError> {
        match self.error_reply_in_new_arena(allocator, to, error, true) {
            Err(excess) if excess.exceeds_stanza_limit() => {
                self.error_reply_without_payload(allocator, to, error)
            }
            reply => reply,
        }
    }

    /// Like [`Self::error_reply`], but never repeats the payload.
    pub fn error_reply_without_payload<A: ChunkAllocator + Clone>(
        &self,
        allocator: &A,
        to: Option<JidRef<'_>>,
        error: StanzaError,
    ) -> Result<(Stanza, Arena<A>), BuildError> {
        self.error_reply_in_new_arena(allocator, to, error, false)
    }

    fn error_reply_in_new_arena<A: ChunkAllocator + Clone>(
        &self,
        allocator: &A,
        to: Option<JidRef<'_>>,
        error: StanzaError,
        keep_payload: bool,
    ) -> Result<(Stanza, Arena<A>), BuildError> {
        let stanza_type = error_reply_type(self.stanza_type())?;
        let mut arena = Arena::try_new_in(Default::default(), allocator.clone())?;
        if self.arena.wipes_on_release() {
            arena.wipe_on_release();
        }
        let header = Header {
            stanza_type,
            original_message_type: None,
            namespace: self.namespace(),
            from: self.to()?.map(|jid| jid.clone_in(&mut arena)).transpose()?,
            to: to.map(|jid| jid.clone_in(&mut arena)).transpose()?,
            id: self.id()?.map(|id| arena.try_alloc_str(id)).transpose()?,
            lang: self
                .lang()?
                .map(|lang| arena.try_alloc_str(lang))
                .transpose()?,
        };
        let (namespaces, children) = if keep_payload {
            self.copy_content_in(&mut arena, &mut NamespaceCopies::default())?
        } else {
            (NamespaceContext::default(), SliceBuilder::new())
        };
        let error = error::error_element_in(header.namespace, error, &mut arena)?;
        let reply = StanzaBuilder {
            arena: &mut arena,
            header,
            namespaces,
            attributes: AttributesBuilder::new(),
            children,
        }
        .child(error)?
        .build()?;
        Ok((reply, arena))
    }

    /// Copies the stanza into an element with its header written as attributes.
    pub fn to_element_builder_in_filtered<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
        mut keep: impl FnMut(&ElementRef<'a, R>) -> Result<bool, HandleError>,
    ) -> Result<ElementBuilder<'b, A>, BuildError> {
        let mut frame = ElementFrame::new(self.kind().as_str(), self.namespace().as_str(), arena)?;
        if let Some(from) = self.from()? {
            frame.attribute("from", "", from.as_str(), arena)?;
        }
        if let Some(to) = self.to()? {
            frame.attribute("to", "", to.as_str(), arena)?;
        }
        if let Some(id) = self.id()? {
            frame.attribute("id", "", id, arena)?;
        }
        if let Some(stanza_type) = self.serialized_type()? {
            frame.attribute("type", "", stanza_type, arena)?;
        }
        if let Some(lang) = self.lang()? {
            frame.attribute("lang", XML_NAMESPACE, lang, arena)?;
        }
        let mut copies = NamespaceCopies::default();
        frame.append_attributes_from(self.data.attributes, self.arena, &mut copies, arena)?;
        frame.namespaces = self
            .data
            .namespaces
            .clone_in(self.arena, arena, &mut copies)?;
        for child in self.children()? {
            let child = child?;
            if keep(&child)? {
                let copied = child.clone_with_namespaces(arena, &mut copies)?;
                frame.child(copied, arena)?;
            }
        }
        Ok(frame.into_builder(arena))
    }

    /// Copies all content into an element that can outlive the source arena.
    pub fn to_element_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        self.to_element_builder_in_filtered(arena, |_| Ok(true))?
            .build()
    }

    fn serialized_type(&self) -> Result<Option<&str>, HandleError> {
        self.data
            .header
            .original_message_type
            .map(|value| self.arena.get(value))
            .transpose()
            .map(|original| original.or_else(|| self.stanza_type().as_str()))
    }

    /// Checks re-scoping without copying or allocating arena storage.
    ///
    /// # Errors
    ///
    /// Returns the validation errors from [`Self::rescope_in`], excluding allocation errors.
    pub fn validate_rescope(&self, namespace: StanzaNamespace) -> Result<(), BuildError> {
        if namespace == self.namespace() {
            return Ok(());
        }
        validate_stanza(
            Header {
                namespace,
                ..self.data.header
            },
            self.data.children.get(self.arena)?,
            self.arena,
            self.rescope(namespace),
            |_| Ok(()),
        )
    }

    fn rescope(&self, namespace: StanzaNamespace) -> Option<Rescope<'static>> {
        (namespace != self.namespace()).then_some(Rescope {
            from: self.namespace().as_str(),
            to: namespace.as_str(),
        })
    }

    /// Writes namespace declarations without requiring an enclosing stream.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Access`] for an unresolved handle or
    /// [`WriteError::Output`] if the destination rejects a write. Either error
    /// can leave partial XML in `output`.
    pub fn write_xml(&self, output: &mut impl fmt::Write) -> Result<(), WriteError> {
        self.write_xml_as(self.namespace(), output)
    }

    /// Writes the bytes of [`Self::rescope_in`] without copying; call [`Self::validate_rescope`] first.
    ///
    /// # Errors
    ///
    /// Access or output errors can leave partial XML; this method does not validate.
    pub fn write_xml_as(
        &self,
        namespace: StanzaNamespace,
        output: &mut impl fmt::Write,
    ) -> Result<(), WriteError> {
        self.write_scoped(namespace, output, &mut Scope::default())
    }

    fn write_scoped<'s>(
        &self,
        namespace: StanzaNamespace,
        output: &mut impl fmt::Write,
        scope: &mut Scope<'s>,
    ) -> Result<(), WriteError>
    where
        'a: 's,
    {
        let rescope = self.rescope(namespace);
        scope.open(
            ContextView {
                context: self.data.namespaces,
                rescope,
            },
            self.arena,
        )?;
        let name = self.kind().as_str();
        let prefix = scope.element_prefix(namespace.as_str());
        output.write_char('<')?;
        prefix.write(output)?;
        output.write_str(name)?;
        scope.write(output, prefix, namespace.as_str(), None)?;
        self.write_header_attributes(output)?;
        element::write_attributes(self.data.attributes, scope, prefix, self.arena, output)?;
        if self.data.children.get(self.arena)?.is_empty() {
            output.write_str("/>")?;
            return Ok(());
        }
        output.write_char('>')?;
        let namespace = scope.child_default(prefix, namespace.as_str(), None);
        for child in self.children()? {
            let child = child?;
            let child_rescope = rescope.filter(|rescope| child.namespace() == rescope.from);
            child.write_in(output, namespace, scope, child_rescope)?;
        }
        output.write_str("</")?;
        prefix.write(output)?;
        write!(output, "{name}>")?;
        Ok(())
    }

    /// Writes XML without flushing the destination.
    ///
    /// # Errors
    ///
    /// Access or I/O errors can leave partial XML in `output`.
    pub async fn write_xml_async<W: AsyncWrite + Unpin>(
        &self,
        output: &mut W,
    ) -> Result<(), AsyncWriteError> {
        self.write_xml_async_as(self.namespace(), output).await
    }

    /// Writes the re-scoped bytes without copying or flushing; call [`Self::validate_rescope`] first.
    ///
    /// # Errors
    ///
    /// Access or I/O errors can leave partial XML; this method does not validate.
    pub async fn write_xml_async_as<W: AsyncWrite + Unpin>(
        &self,
        namespace: StanzaNamespace,
        output: &mut W,
    ) -> Result<(), AsyncWriteError> {
        let rescope = self.rescope(namespace);
        let mut scope = Scope::default();
        scope.open(
            ContextView {
                context: self.data.namespaces,
                rescope,
            },
            self.arena,
        )?;
        let name = self.kind().as_str();
        let prefix = scope.element_prefix(namespace.as_str());
        output.write_all(b"<").await?;
        prefix.write_async(output).await?;
        output.write_all(name.as_bytes()).await?;
        scope
            .write_async(output, prefix, namespace.as_str(), None)
            .await?;
        self.write_header_attributes_async(output).await?;
        element::write_attributes_async(
            self.data.attributes,
            &mut scope,
            prefix,
            self.arena,
            output,
        )
        .await?;
        if self.data.children.get(self.arena)?.is_empty() {
            output.write_all(b"/>").await?;
            return Ok(());
        }
        output.write_all(b">").await?;
        let namespace = scope.child_default(prefix, namespace.as_str(), None);
        for child in self.children()? {
            let child = child?;
            let child_rescope = rescope.filter(|rescope| child.namespace() == rescope.from);
            child
                .write_in_async(output, namespace, &mut scope, child_rescope)
                .await?;
        }
        output.write_all(b"</").await?;
        prefix.write_async(output).await?;
        output.write_all(name.as_bytes()).await?;
        output.write_all(b">").await?;
        Ok(())
    }

    fn write_header_attributes(&self, output: &mut impl fmt::Write) -> Result<(), WriteError> {
        if let Some(jid) = self.from()? {
            xml::attribute(output, "from", jid.as_str())?;
        }
        if let Some(jid) = self.to()? {
            xml::attribute(output, "to", jid.as_str())?;
        }
        if let Some(id) = self.id()? {
            xml::attribute(output, "id", id)?;
        }
        if let Some(stanza_type) = self.serialized_type()? {
            xml::attribute(output, "type", stanza_type)?;
        }
        if let Some(lang) = self.lang()? {
            xml::attribute(output, "xml:lang", lang)?;
        }
        Ok(())
    }

    async fn write_header_attributes_async<W: AsyncWrite + Unpin>(
        &self,
        output: &mut W,
    ) -> Result<(), AsyncWriteError> {
        if let Some(jid) = self.from()? {
            xml::attribute_async(output, "from", jid.as_str()).await?;
        }
        if let Some(jid) = self.to()? {
            xml::attribute_async(output, "to", jid.as_str()).await?;
        }
        if let Some(id) = self.id()? {
            xml::attribute_async(output, "id", id).await?;
        }
        if let Some(stanza_type) = self.serialized_type()? {
            xml::attribute_async(output, "type", stanza_type).await?;
        }
        if let Some(lang) = self.lang()? {
            xml::attribute_async(output, "xml:lang", lang).await?;
        }
        Ok(())
    }
}

impl<A: ChunkAllocator> StanzaBuilder<'_, A> {
    pub fn stanza_type(mut self, stanza_type: StanzaType) -> Self {
        self.header.stanza_type = stanza_type;
        self.header.original_message_type = None;
        self
    }

    /// Accepts an address from this builder's arena; `None` clears the address.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] if the JID belongs to a different arena.
    pub fn from(mut self, jid: Option<Jid>) -> Result<Self, BuildError> {
        if let Some(jid) = jid {
            jid.resolve(self.arena)?;
        }
        self.header.from = jid;
        Ok(self)
    }

    /// Accepts an address from this builder's arena; `None` clears the address.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] if the JID belongs to a different arena.
    pub fn to(mut self, jid: Option<Jid>) -> Result<Self, BuildError> {
        if let Some(jid) = jid {
            jid.resolve(self.arena)?;
        }
        self.header.to = jid;
        Ok(self)
    }

    pub fn swap_addresses(mut self) -> Self {
        std::mem::swap(&mut self.header.from, &mut self.header.to);
        self
    }

    pub fn bare_to(mut self) -> Self {
        self.header.to = self.header.to.map(|jid| jid.bare());
        self
    }

    /// Copies the ID into the arena; `None` clears it.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidText`] for invalid XML characters or
    /// [`BuildError::Allocation`] if arena allocation fails.
    pub fn id(mut self, id: Option<&str>) -> Result<Self, BuildError> {
        self.header.id = store_text(id, self.arena)?;
        Ok(self)
    }

    /// Copies language text without validating it as a language tag.
    ///
    /// `None` removes the attribute; an empty string clears inherited language.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidText`] for invalid XML characters or
    /// [`BuildError::Allocation`] if arena allocation fails.
    pub fn lang(mut self, lang: Option<&str>) -> Result<Self, BuildError> {
        self.header.lang = store_text(lang, self.arena)?;
        Ok(self)
    }

    /// Replaces a matching extension attribute without changing its position.
    ///
    /// Matches local names and namespace URIs. Common stanza attributes require
    /// their typed setters.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::ReservedAttribute`] for common stanza attributes.
    /// Other failures follow [`ElementBuilder::attribute`].
    pub fn attribute(
        mut self,
        name: &str,
        namespace: &str,
        value: &str,
    ) -> Result<Self, BuildError> {
        if reserved_attribute(name, namespace) {
            return Err(BuildError::ReservedAttribute);
        }
        self.attributes.set(name, namespace, value, self.arena)?;
        Ok(self)
    }

    /// Leaves the builder unchanged when no extension attribute matches.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::ReservedAttribute`] for common stanza attributes,
    /// [`BuildError::Access`] for an unresolved handle, or
    /// [`BuildError::Allocation`] if copying shared storage fails.
    pub fn remove_attribute(mut self, name: &str, namespace: &str) -> Result<Self, BuildError> {
        if reserved_attribute(name, namespace) {
            return Err(BuildError::ReservedAttribute);
        }
        self.attributes.remove(name, namespace, self.arena)?;
        Ok(self)
    }

    pub fn clear_attributes(mut self) -> Self {
        self.attributes = AttributesBuilder::new();
        self
    }

    /// Shares the child's storage; the child must belong to this arena.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] for a different arena or
    /// [`BuildError::Allocation`] if the child list cannot grow.
    pub fn child(mut self, child: Element) -> Result<Self, BuildError> {
        child.resolve(self.arena)?;
        self.children.push(child, self.arena)?;
        Ok(self)
    }

    pub fn remove_children(self, name: &str, namespace: &str) -> Result<Self, BuildError> {
        self.retain_children(|child| Ok(child.name() != name || child.namespace() != namespace))
    }

    /// Copies shared child storage only when a removal shifts a retained child.
    pub fn retain_children(
        mut self,
        mut keep: impl FnMut(&ElementRef<'_, Arena<A>>) -> Result<bool, HandleError>,
    ) -> Result<Self, BuildError> {
        self.children
            .retain(self.arena, |child, arena| keep(&child.resolve(arena)?))?;
        Ok(self)
    }

    pub fn clear_children(mut self) -> Self {
        self.children = SliceBuilder::new();
        self
    }

    /// Validates stanza structure, excluding payload schemas and language tags.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::MissingServerAddresses`] without both addresses in the server or
    /// component namespace, [`BuildError::MissingIqId`] without an IQ ID, or
    /// [`BuildError::InvalidIqPayload`] for an invalid IQ child count.
    /// [`BuildError::InvalidErrorPayload`] rejects a missing, unexpected,
    /// repeated, or non-final error child. Tree limits, unresolved handles, and
    /// allocation failures return [`BuildError::TreeLimitExceeded`],
    /// [`BuildError::Access`], and [`BuildError::Allocation`], respectively.
    pub fn build(self) -> Result<Stanza, BuildError> {
        self.validate()?;
        self.build_validated()
    }

    fn build_validated(self) -> Result<Stanza, BuildError> {
        Ok(Stanza {
            data: self.arena.try_alloc(StanzaData {
                header: self.header,
                namespaces: self.namespaces,
                attributes: self.attributes.finish(),
                children: self.children.finish(),
            })?,
        })
    }

    fn validate(&self) -> Result<(), BuildError> {
        let mut nodes = 1;
        validate_stanza(
            self.header,
            self.children.as_slice(self.arena)?,
            self.arena,
            None,
            |child| {
                let (depth, count) = child.size();
                nodes += count;
                if depth >= MAX_ELEMENT_DEPTH || nodes > MAX_ELEMENT_NODES {
                    return Err(BuildError::TreeLimitExceeded);
                }
                Ok(())
            },
        )
    }
}

fn validate_stanza<R: ArenaRead>(
    header: Header,
    children: &[Element],
    arena: &R,
    rescope: Option<Rescope<'_>>,
    mut validate_child: impl FnMut(&ElementRef<'_, R>) -> Result<(), BuildError>,
) -> Result<(), BuildError> {
    if matches!(
        header.namespace,
        StanzaNamespace::Server | StanzaNamespace::ComponentAccept
    ) && (header.from.is_none() || header.to.is_none())
    {
        return Err(BuildError::MissingServerAddresses);
    }
    let mut errors = 0;
    for (index, child) in children.iter().enumerate() {
        let child = child.resolve(arena)?;
        validate_child(&child)?;
        let namespace = rescope
            .filter(|rescope| child.namespace() == rescope.from)
            .map_or(child.namespace(), |rescope| rescope.to);
        if child.name() == "error" && namespace == header.namespace.as_str() {
            errors += 1;
            if index + 1 != children.len() {
                return Err(BuildError::InvalidErrorPayload);
            }
        }
    }
    if errors != usize::from(header.stanza_type.is_error()) {
        return Err(BuildError::InvalidErrorPayload);
    }
    if let StanzaType::Iq(iq_type) = header.stanza_type {
        if header.id.is_none() {
            return Err(BuildError::MissingIqId);
        }
        let payloads = children.len() - errors;
        let valid = match iq_type {
            IqType::Get | IqType::Set => payloads == 1,
            IqType::Result | IqType::Error => payloads <= 1,
        };
        if !valid {
            return Err(BuildError::InvalidIqPayload);
        }
    }
    Ok(())
}

fn reserved_attribute(name: &str, namespace: &str) -> bool {
    (namespace.is_empty() && matches!(name, "from" | "to" | "id" | "type" | "xmlns"))
        || (namespace == XML_NAMESPACE && name == "lang")
}

fn store_text<A: ChunkAllocator>(
    text: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Option<Handle<str>>, BuildError> {
    text.map(|text| {
        xml::validate_text(text)?;
        Ok(arena.try_alloc_str(text)?)
    })
    .transpose()
}

impl fmt::Debug for Stanza {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Stanza").finish_non_exhaustive()
    }
}

impl<R: ArenaRead> fmt::Debug for StanzaRef<'_, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StanzaRef")
            .field("kind", &self.kind())
            .finish_non_exhaustive()
    }
}

impl From<ArenaError> for BuildError {
    fn from(error: ArenaError) -> Self {
        Self::Allocation(error)
    }
}
impl From<HandleError> for BuildError {
    fn from(error: HandleError) -> Self {
        Self::Access(error)
    }
}
impl From<JidError> for BuildError {
    fn from(error: JidError) -> Self {
        Self::Jid(error)
    }
}
impl From<HandleError> for WriteError {
    fn from(error: HandleError) -> Self {
        Self::Access(error)
    }
}
impl From<fmt::Error> for WriteError {
    fn from(error: fmt::Error) -> Self {
        Self::Output(error)
    }
}

impl From<HandleError> for AsyncWriteError {
    fn from(error: HandleError) -> Self {
        Self::Access(error)
    }
}

impl From<io::Error> for AsyncWriteError {
    fn from(error: io::Error) -> Self {
        Self::Output(error)
    }
}

impl fmt::Display for BuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Allocation(error) => write!(formatter, "stanza allocation failed: {error}"),
            Self::Access(error) => write!(formatter, "stanza arena access failed: {error}"),
            Self::Jid(error) => write!(formatter, "stanza address failed: {error}"),
            Self::InvalidName => formatter.write_str("invalid XML local name"),
            Self::InvalidNamespace => formatter.write_str("reserved XML namespace"),
            Self::InvalidText => formatter.write_str("invalid XML character"),
            Self::DuplicateAttribute => formatter.write_str("duplicate XML attribute"),
            Self::ReservedAttribute => {
                formatter.write_str("common stanza attribute requires its typed setter")
            }
            Self::MissingIqId => formatter.write_str("IQ stanza requires an ID"),
            Self::InvalidIqPayload => formatter.write_str("invalid IQ payload count"),
            Self::InvalidErrorPayload => formatter
                .write_str("error stanza requires one final error child; other types forbid it"),
            Self::MissingServerAddresses => {
                formatter.write_str("server or component stanza requires both addresses")
            }
            Self::NotIqRequest => {
                formatter.write_str("only IQ requests can produce result replies")
            }
            Self::InvalidErrorSource => {
                formatter.write_str("IQ responses and error stanzas cannot produce error replies")
            }
            Self::TreeLimitExceeded => {
                formatter.write_str("XML tree depth or expanded node count exceeds the limit")
            }
        }
    }
}

impl std::error::Error for BuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Allocation(error) => Some(error),
            Self::Access(error) => Some(error),
            Self::Jid(error) => Some(error),
            _ => None,
        }
    }
}

impl fmt::Display for WriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Access(error) => write!(formatter, "XML arena access failed: {error}"),
            Self::Output(error) => write!(formatter, "XML output failed: {error}"),
        }
    }
}

impl std::error::Error for WriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Access(error) => Some(error),
            Self::Output(error) => Some(error),
        }
    }
}

impl fmt::Display for AsyncWriteError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Access(error) => write!(formatter, "XML arena access failed: {error}"),
            Self::Output(error) => write!(formatter, "XML output failed: {error}"),
        }
    }
}

impl std::error::Error for AsyncWriteError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Access(error) => Some(error),
            Self::Output(error) => Some(error),
        }
    }
}

#[cfg(test)]
mod tests;
