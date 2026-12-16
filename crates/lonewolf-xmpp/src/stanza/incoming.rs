// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaError, ArenaRead, ChunkAllocator, Handle, HandleError};

use super::element::ElementFrame;
use super::namespace::NamespaceContext;
use super::{
    AttributesBuilder, BuildError, CLIENT_NAMESPACE, Element, Header, IqType, MessageType,
    PresenceType, SliceBuilder, Stanza, StanzaBuilder, StanzaErrorCondition, StanzaKind,
    StanzaNamespace, StanzaRef, StanzaType, XML_NAMESPACE, error_element_in, store_text, xml,
};
use crate::jid::{Jid, JidError, JidRef};

pub(crate) enum Frame {
    Element(ElementFrame),
    Stanza(StanzaFrame),
}

pub(crate) enum Completed {
    Element(Element),
    Stanza(Stanza),
    RejectedStanza(RejectedStanza),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StanzaRejection {
    BadRequest,
    JidMalformed,
    /// The stanza exceeds a limit, so its content is not kept.
    PolicyViolation,
}

impl StanzaRejection {
    pub fn condition(self) -> StanzaErrorCondition {
        match self {
            Self::BadRequest => StanzaErrorCondition::BadRequest,
            Self::JidMalformed => StanzaErrorCondition::JidMalformed,
            Self::PolicyViolation => StanzaErrorCondition::PolicyViolation,
        }
    }
}

#[derive(Clone, Copy)]
pub struct RejectedStanza {
    kind: StanzaKind,
    namespace: StanzaNamespace,
    reason: StanzaRejection,
    can_reply: bool,
    invalid_from: bool,
    invalid_to: bool,
    envelope: Handle<RejectedEnvelope>,
}

#[derive(Clone, Copy)]
struct RejectedEnvelope {
    from: Option<Jid>,
    to: Option<Jid>,
    id: Option<Handle<str>>,
    lang: Option<Handle<str>>,
}

/// The attributes of a stanza root that a refusal needs, as received.
#[derive(Clone, Copy)]
pub(crate) struct RawEnvelope<T> {
    pub(crate) kind: StanzaKind,
    pub(crate) namespace: StanzaNamespace,
    pub(crate) stanza_type: Option<T>,
    pub(crate) from: Option<T>,
    pub(crate) to: Option<T>,
    pub(crate) id: Option<T>,
    pub(crate) lang: Option<T>,
}

impl RawEnvelope<Handle<str>> {
    pub(crate) fn resolve<'a>(
        &self,
        arena: &'a impl ArenaRead,
    ) -> Result<RawEnvelope<&'a str>, HandleError> {
        let text = |value: Option<Handle<str>>| value.map(|value| arena.get(value)).transpose();
        Ok(RawEnvelope {
            kind: self.kind,
            namespace: self.namespace,
            stanza_type: text(self.stanza_type)?,
            from: text(self.from)?,
            to: text(self.to)?,
            id: text(self.id)?,
            lang: text(self.lang)?,
        })
    }
}

impl<T: std::ops::Deref<Target = str>> RawEnvelope<T> {
    pub(crate) fn as_deref(&self) -> RawEnvelope<&str> {
        RawEnvelope {
            kind: self.kind,
            namespace: self.namespace,
            stanza_type: self.stanza_type.as_deref(),
            from: self.from.as_deref(),
            to: self.to.as_deref(),
            id: self.id.as_deref(),
            lang: self.lang.as_deref(),
        }
    }
}

impl RejectedStanza {
    /// Refuses a stanza that exceeds a limit while it is parsed, and copies only what a reply needs.
    pub(crate) fn over_limit_in<A: ChunkAllocator>(
        raw: RawEnvelope<&str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        let mut parse = |raw: Option<&str>| {
            raw.map_or(Ok((None, false)), |raw| {
                parsed_address(Jid::parse_in(raw, arena))
            })
        };
        let (from, invalid_from) = parse(raw.from)?;
        let (to, invalid_to) = parse(raw.to)?;
        Self {
            kind: raw.kind,
            namespace: raw.namespace,
            reason: if invalid_from || invalid_to {
                StanzaRejection::JidMalformed
            } else {
                StanzaRejection::PolicyViolation
            },
            can_reply: allows_reply(raw.kind, raw.stanza_type),
            invalid_from,
            invalid_to,
            envelope: arena.try_alloc(RejectedEnvelope {
                from,
                to,
                id: None,
                lang: None,
            })?,
        }
        .with_labels(raw.id, raw.lang, arena)
    }

    /// Refuses a parsed stanza that exceeds a limit later, and copies only what a reply needs.
    pub fn exceeding_limit_in<A: ChunkAllocator>(
        stanza: &StanzaRef<'_, impl ArenaRead>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        let from = stanza.from()?.map(|jid| jid.clone_in(arena)).transpose()?;
        let to = stanza.to()?.map(|jid| jid.clone_in(arena)).transpose()?;
        let stanza_type = stanza.stanza_type();
        Self {
            kind: stanza.kind(),
            namespace: stanza.namespace(),
            reason: StanzaRejection::PolicyViolation,
            can_reply: !stanza_type.is_error() && stanza_type != StanzaType::Iq(IqType::Result),
            invalid_from: false,
            invalid_to: false,
            envelope: arena.try_alloc(RejectedEnvelope {
                from,
                to,
                id: None,
                lang: None,
            })?,
        }
        .with_labels(stanza.id()?, stanza.lang()?, arena)
    }

    /// Keeps the ID and language, or gives up the reply if they alone exceed the memory limit.
    fn with_labels<A: ChunkAllocator>(
        mut self,
        id: Option<&str>,
        lang: Option<&str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        let mut store = |text: Option<&str>| text.map(|text| arena.try_alloc_str(text)).transpose();
        let labels = store(id).and_then(|id| Ok((id, store(lang)?)));
        match labels {
            Ok((id, lang)) => {
                let envelope = arena.get_mut(self.envelope)?;
                envelope.id = id;
                envelope.lang = lang;
            }
            Err(ArenaError::ArenaLimitExceeded) => self.can_reply = false,
            Err(error) => return Err(error.into()),
        }
        Ok(self)
    }

    pub fn kind(&self) -> StanzaKind {
        self.kind
    }

    pub fn namespace(&self) -> StanzaNamespace {
        self.namespace
    }

    pub fn reason(&self) -> StanzaRejection {
        self.reason
    }

    pub fn can_reply(&self) -> bool {
        self.can_reply
    }

    pub fn invalid_from(&self) -> bool {
        self.invalid_from
    }

    pub fn invalid_to(&self) -> bool {
        self.invalid_to
    }

    pub fn from<'a>(&self, arena: &'a impl ArenaRead) -> Result<Option<JidRef<'a>>, HandleError> {
        arena
            .get(self.envelope)?
            .from
            .map(|jid| jid.resolve(arena))
            .transpose()
    }

    pub fn to<'a>(&self, arena: &'a impl ArenaRead) -> Result<Option<JidRef<'a>>, HandleError> {
        arena
            .get(self.envelope)?
            .to
            .map(|jid| jid.resolve(arena))
            .transpose()
    }

    pub fn id<'a>(&self, arena: &'a impl ArenaRead) -> Result<Option<&'a str>, HandleError> {
        arena
            .get(self.envelope)?
            .id
            .map(|id| arena.get(id))
            .transpose()
    }

    /// The rejection and both JIDs must belong to `arena`.
    /// Returns [`BuildError::InvalidErrorSource`] for IQ responses and error stanzas.
    pub fn error_in<A: ChunkAllocator>(
        &self,
        authenticated: Jid,
        server: Jid,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        let envelope = *arena.get(self.envelope)?;
        authenticated.resolve(arena)?;
        server.resolve(arena)?;
        if !self.can_reply {
            return Err(BuildError::InvalidErrorSource);
        }
        let from = if self.invalid_to {
            Some(server)
        } else {
            envelope.to
        };
        self.error_from_parts(
            self.namespace,
            RejectedEnvelope {
                from,
                to: Some(authenticated),
                ..envelope
            },
            arena,
        )
    }

    /// Builds the error for a peer in `output`, so a full `source` arena cannot prevent it.
    ///
    /// The reply comes from `server` if the recipient's address is invalid.
    /// Returns [`BuildError::InvalidErrorSource`] for IQ responses, error stanzas and invalid senders.
    pub fn error_copied_in<A: ChunkAllocator>(
        &self,
        source: &impl ArenaRead,
        server: &str,
        namespace: StanzaNamespace,
        output: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        let sender = self.from(source)?.ok_or(BuildError::InvalidErrorSource)?;
        if !self.can_reply {
            return Err(BuildError::InvalidErrorSource);
        }
        let envelope = source.get(self.envelope)?;
        let from = match self.to(source)? {
            Some(to) => Some(to.clone_in(output)?),
            None if self.invalid_to => {
                Some(Jid::from_trusted_parts_in(None, server, None, output)?)
            }
            None => None,
        };
        let to = Some(sender.clone_in(output)?);
        let mut text = |value: Option<Handle<str>>| -> Result<_, BuildError> {
            value
                .map(|value| Ok(output.try_alloc_str(source.get(value)?)?))
                .transpose()
        };
        let id = text(envelope.id)?;
        let lang = text(envelope.lang)?;
        self.error_from_parts(namespace, RejectedEnvelope { from, to, id, lang }, output)
    }

    fn error_from_parts<A: ChunkAllocator>(
        &self,
        namespace: StanzaNamespace,
        reply: RejectedEnvelope,
        arena: &mut Arena<A>,
    ) -> Result<Stanza, BuildError> {
        let condition = self.reason.condition();
        let error = error_element_in(namespace, condition, None, condition.default_text(), arena)?;
        let stanza_type = match self.kind {
            StanzaKind::Message => StanzaType::Message(MessageType::Error),
            StanzaKind::Presence => StanzaType::Presence(PresenceType::Error),
            StanzaKind::Iq => StanzaType::Iq(IqType::Error),
        };
        let id = match (reply.id, self.kind) {
            (None, StanzaKind::Iq) => Some(arena.try_alloc_str("")?),
            (id, _) => id,
        };
        StanzaBuilder {
            arena,
            header: Header {
                stanza_type,
                original_message_type: None,
                namespace,
                from: reply.from,
                to: reply.to,
                id,
                lang: reply.lang,
            },
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        }
        .child(error)?
        .build()
    }
}

pub(crate) struct StanzaFrame {
    kind: StanzaKind,
    namespace: StanzaNamespace,
    raw_type: Option<Handle<str>>,
    from: Option<Handle<str>>,
    to: Option<Handle<str>>,
    id: Option<Handle<str>>,
    lang: Option<Handle<str>>,
    invalid_text: bool,
    prefixed_content: bool,
    foreign_child: bool,
    namespaces: NamespaceContext,
    attributes: AttributesBuilder,
    children: SliceBuilder<Element>,
}

impl Frame {
    pub(crate) fn element<A: ChunkAllocator>(
        name: &str,
        namespace: &str,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        ElementFrame::new(name, namespace, arena).map(Self::Element)
    }

    /// `namespace` must be a stored URI that was validated when it was declared.
    pub(crate) fn element_with_namespace<A: ChunkAllocator>(
        name: &str,
        namespace: Handle<str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        ElementFrame::with_namespace(name, namespace, arena).map(Self::Element)
    }

    pub(crate) fn stanza(kind: StanzaKind, namespace: StanzaNamespace) -> Self {
        Self::Stanza(StanzaFrame {
            kind,
            namespace,
            raw_type: None,
            from: None,
            to: None,
            id: None,
            lang: None,
            invalid_text: false,
            prefixed_content: false,
            foreign_child: false,
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        })
    }

    pub(crate) fn namespaces(&self) -> NamespaceContext {
        match self {
            Self::Element(frame) => frame.namespaces(),
            Self::Stanza(frame) => frame.namespaces,
        }
    }

    pub(crate) fn envelope(&self) -> Option<RawEnvelope<Handle<str>>> {
        match self {
            Self::Element(_) => None,
            Self::Stanza(frame) => Some(RawEnvelope {
                kind: frame.kind,
                namespace: frame.namespace,
                stanza_type: frame.raw_type,
                from: frame.from,
                to: frame.to,
                id: frame.id,
                lang: frame.lang,
            }),
        }
    }

    pub(crate) fn reject_prefixed_content(&mut self) {
        if let Self::Stanza(frame) = self {
            frame.prefixed_content = true;
        }
    }

    /// Rejects the stanza if its child in `namespace` could gain a meaning on another stream after every check.
    ///
    /// Stanzas from servers and components are converted to `jabber:client` before anything reads their children,
    /// so a child already in it is safe, but an `error` in it can make the converted stanza invalid.
    pub(crate) fn reject_foreign_child(&mut self, name: &str, namespace: &str) {
        if let Self::Stanza(frame) = self {
            frame.foreign_child |= namespace != frame.namespace.as_str()
                && (namespace != CLIENT_NAMESPACE || name == "error");
        }
    }

    pub(crate) fn set_namespaces(&mut self, namespaces: NamespaceContext) {
        match self {
            Self::Element(frame) => frame.set_namespaces(namespaces),
            Self::Stanza(frame) => frame.namespaces = namespaces,
        }
    }

    /// `namespace` must be a stored, non-empty URI that was validated when it was declared.
    pub(crate) fn attribute_with_namespace<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: Handle<str>,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        match self {
            Self::Element(frame) => frame.attribute_with_namespace(name, namespace, value, arena),
            Self::Stanza(frame) => {
                if frame
                    .attributes
                    .find_stored(name, namespace, arena)?
                    .is_some()
                {
                    return Err(BuildError::DuplicateAttribute);
                }
                frame
                    .attributes
                    .push_with_namespace(name, namespace, value, arena)
            }
        }
    }

    pub(crate) fn attribute<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: &str,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        match self {
            Self::Element(frame) => frame.attribute(name, namespace, value, arena),
            Self::Stanza(frame) => {
                let slot = match (name, namespace) {
                    ("from", "") => &mut frame.from,
                    ("to", "") => &mut frame.to,
                    ("id", "") => &mut frame.id,
                    ("lang", XML_NAMESPACE) => &mut frame.lang,
                    ("type", "") => &mut frame.raw_type,
                    _ => {
                        if frame.attributes.find(name, namespace, arena)?.is_some() {
                            return Err(BuildError::DuplicateAttribute);
                        }
                        return frame.attributes.set(name, namespace, value, arena);
                    }
                };
                *slot = store_text(Some(value), arena)?;
                Ok(())
            }
        }
    }

    pub(crate) fn text<A: ChunkAllocator>(
        &mut self,
        text: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        match self {
            Self::Element(frame) => frame.text(text, arena),
            Self::Stanza(frame) => {
                xml::validate_text(text)?;
                frame.invalid_text |= !text
                    .bytes()
                    .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n'));
                Ok(())
            }
        }
    }

    pub(crate) fn child<A: ChunkAllocator>(
        &mut self,
        element: Element,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        match self {
            Self::Element(frame) => frame.child(element, arena),
            Self::Stanza(frame) => frame.children.push(element, arena),
        }
    }

    pub(crate) fn finish<A: ChunkAllocator>(
        self,
        arena: &mut Arena<A>,
        scratch: &mut String,
    ) -> Result<Completed, BuildError> {
        match self {
            Self::Element(frame) => frame.finish(arena).map(Completed::Element),
            Self::Stanza(frame) => frame.finish(arena, scratch),
        }
    }
}

impl StanzaFrame {
    fn finish<A: ChunkAllocator>(
        self,
        arena: &mut Arena<A>,
        scratch: &mut String,
    ) -> Result<Completed, BuildError> {
        let raw_type = self.raw_type.map(|value| arena.get(value)).transpose()?;
        let can_reply = allows_reply(self.kind, raw_type);
        let stanza_type = stanza_type(self.kind, raw_type);
        let (from, invalid_from) = address(self.from, arena, scratch)?;
        let (to, invalid_to) = address(self.to, arena, scratch)?;
        let header = Header {
            stanza_type: stanza_type.unwrap_or(match self.kind {
                StanzaKind::Message => StanzaType::Message(MessageType::Normal),
                StanzaKind::Presence => StanzaType::Presence(PresenceType::Available),
                StanzaKind::Iq => StanzaType::Iq(IqType::Get),
            }),
            original_message_type: (self.kind == StanzaKind::Message)
                .then_some(self.raw_type)
                .flatten(),
            namespace: self.namespace,
            from,
            to,
            id: self.id,
            lang: self.lang,
        };
        let builder = StanzaBuilder {
            arena,
            header,
            namespaces: self.namespaces,
            attributes: self.attributes,
            children: self.children,
        };
        let invalid_structure = match builder.validate() {
            Ok(()) => self.invalid_text || self.prefixed_content || stanza_type.is_none(),
            Err(BuildError::MissingServerAddresses) if invalid_from || invalid_to => false,
            Err(
                BuildError::MissingIqId
                | BuildError::InvalidIqPayload
                | BuildError::InvalidErrorPayload
                | BuildError::MissingServerAddresses,
            ) => true,
            Err(error) => return Err(error),
        };
        let reason = if invalid_structure {
            StanzaRejection::BadRequest
        } else if invalid_from || invalid_to {
            StanzaRejection::JidMalformed
        } else if self.foreign_child {
            StanzaRejection::BadRequest
        } else {
            return builder.build_validated().map(Completed::Stanza);
        };
        Ok(Completed::RejectedStanza(RejectedStanza {
            kind: self.kind,
            namespace: self.namespace,
            reason,
            can_reply,
            invalid_from,
            invalid_to,
            envelope: arena.try_alloc(RejectedEnvelope {
                from,
                to,
                id: self.id,
                lang: self.lang,
            })?,
        }))
    }
}

fn address<A: ChunkAllocator>(
    raw: Option<Handle<str>>,
    arena: &mut Arena<A>,
    scratch: &mut String,
) -> Result<(Option<Jid>, bool), BuildError> {
    let Some(raw) = raw else {
        return Ok((None, false));
    };
    // Reuse parser scratch so preparing arena-owned text needs no second arena.
    scratch.clear();
    scratch.push_str(arena.get(raw)?);
    let result = Jid::parse_in(scratch, arena);
    scratch.clear();
    parsed_address(result)
}

fn parsed_address(result: Result<Jid, JidError>) -> Result<(Option<Jid>, bool), BuildError> {
    match result {
        Ok(jid) => Ok((Some(jid), false)),
        Err(JidError::EmptyPart(_) | JidError::PartTooLong(_) | JidError::InvalidPart(_)) => {
            Ok((None, true))
        }
        Err(error) => Err(error.into()),
    }
}

/// RFC 6120 section 8.3.1 forbids an error in reply to an error, and section 8.2.3 in reply to an IQ result.
fn allows_reply(kind: StanzaKind, stanza_type: Option<&str>) -> bool {
    stanza_type != Some("error") && !(kind == StanzaKind::Iq && stanza_type == Some("result"))
}

fn stanza_type(kind: StanzaKind, value: Option<&str>) -> Option<StanzaType> {
    Some(match (kind, value) {
        (StanzaKind::Message, Some("chat")) => StanzaType::Message(MessageType::Chat),
        (StanzaKind::Message, Some("groupchat")) => StanzaType::Message(MessageType::Groupchat),
        (StanzaKind::Message, Some("headline")) => StanzaType::Message(MessageType::Headline),
        (StanzaKind::Message, Some("error")) => StanzaType::Message(MessageType::Error),
        (StanzaKind::Message, _) => StanzaType::Message(MessageType::Normal),
        (StanzaKind::Presence, None) => StanzaType::Presence(PresenceType::Available),
        (StanzaKind::Presence, Some("unavailable")) => {
            StanzaType::Presence(PresenceType::Unavailable)
        }
        (StanzaKind::Presence, Some("subscribe")) => StanzaType::Presence(PresenceType::Subscribe),
        (StanzaKind::Presence, Some("subscribed")) => {
            StanzaType::Presence(PresenceType::Subscribed)
        }
        (StanzaKind::Presence, Some("unsubscribe")) => {
            StanzaType::Presence(PresenceType::Unsubscribe)
        }
        (StanzaKind::Presence, Some("unsubscribed")) => {
            StanzaType::Presence(PresenceType::Unsubscribed)
        }
        (StanzaKind::Presence, Some("probe")) => StanzaType::Presence(PresenceType::Probe),
        (StanzaKind::Presence, Some("error")) => StanzaType::Presence(PresenceType::Error),
        (StanzaKind::Iq, Some("get")) => StanzaType::Iq(IqType::Get),
        (StanzaKind::Iq, Some("set")) => StanzaType::Iq(IqType::Set),
        (StanzaKind::Iq, Some("result")) => StanzaType::Iq(IqType::Result),
        (StanzaKind::Iq, Some("error")) => StanzaType::Iq(IqType::Error),
        _ => return None,
    })
}
