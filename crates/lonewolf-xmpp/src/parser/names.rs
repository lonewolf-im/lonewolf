// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;

use lonewolf_util::arena::{Arena, ChunkAllocator, Handle};
use quick_xml::XmlVersion;
use quick_xml::events::{BytesStart, attributes::Attribute};
use quick_xml::name::{
    Namespace, NamespaceError, NamespaceResolver, PrefixDeclaration, QName, ResolveResult,
};
use smallvec::SmallVec;

use super::header::HeaderPrefixes;
use super::{MAX_ATTRIBUTES_PER_ELEMENT, ParseError};
use crate::stanza::incoming::{Frame, RawEnvelope};
use crate::stanza::namespace::NamespaceContext;
use crate::stanza::{
    BuildError, CLIENT_NAMESPACE, COMPONENT_ACCEPT_NAMESPACE, SERVER_NAMESPACE, STREAM_NAMESPACE,
    StanzaKind, StanzaNamespace, XML_NAMESPACE, xml,
};

const XMLNS_NAMESPACE: &str = "http://www.w3.org/2000/xmlns/";

pub(super) fn validate_attribute_spacing(start: &BytesStart<'_>) -> Result<(), ParseError> {
    let bytes = start.attributes_raw().as_bytes();
    let mut position = 0;
    while position < bytes.len() {
        if !is_xml_whitespace(bytes[position]) {
            return Err(ParseError::NotWellFormed);
        }
        while position < bytes.len() && is_xml_whitespace(bytes[position]) {
            position += 1;
        }
        if position == bytes.len() {
            return Ok(());
        }
        let name_start = position;
        while position < bytes.len()
            && !is_xml_whitespace(bytes[position])
            && bytes[position] != b'='
        {
            position += 1;
        }
        if position == name_start {
            return Err(ParseError::NotWellFormed);
        }
        while position < bytes.len() && is_xml_whitespace(bytes[position]) {
            position += 1;
        }
        if bytes.get(position) != Some(&b'=') {
            return Err(ParseError::NotWellFormed);
        }
        position += 1;
        while position < bytes.len() && is_xml_whitespace(bytes[position]) {
            position += 1;
        }
        let Some(&quote @ (b'\'' | b'"')) = bytes.get(position) else {
            return Err(ParseError::NotWellFormed);
        };
        position += 1;
        while position < bytes.len() && bytes[position] != quote {
            position += 1;
        }
        if position == bytes.len() {
            return Err(ParseError::NotWellFormed);
        }
        position += 1;
    }
    Ok(())
}

fn is_xml_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

pub(super) fn push(
    resolver: &mut NamespaceResolver,
    start: &BytesStart<'_>,
) -> Result<(), ParseError> {
    validate_attribute_spacing(start)?;
    validate_qname(start.name())?;
    // Namespace values must be normalized before the resolver stores or compares them.
    resolver
        .push(&BytesStart::new(""))
        .map_err(quick_xml::Error::from)?;
    for (index, attribute) in start.attributes().enumerate() {
        if index == MAX_ATTRIBUTES_PER_ELEMENT {
            return Err(ParseError::TooManyAttributes);
        }
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        validate_qname(attribute.key)?;
        if let Some(prefix) = attribute.key.as_namespace_binding() {
            let value = normalized(&attribute)?;
            if value == XMLNS_NAMESPACE
                || (value == XML_NAMESPACE && prefix != PrefixDeclaration::Named("xml"))
                || (value.is_empty() && matches!(prefix, PrefixDeclaration::Named(_)))
            {
                return Err(ParseError::NotWellFormed);
            }
            resolver
                .add(prefix, Namespace(&value))
                .map_err(quick_xml::Error::from)?;
        }
    }
    Ok(())
}

/// Checks the syntax of a whole tag in linear time, for any number of attributes.
pub(super) fn validate_syntax(start: &BytesStart<'_>) -> Result<(), ParseError> {
    validate_attribute_spacing(start)?;
    validate_qname(start.name())?;
    let validate = |attribute: Result<Attribute<'_>, _>| {
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        validate_qname(attribute.key)?;
        normalized(&attribute).map(drop)
    };
    start
        .attributes()
        .take(MAX_ATTRIBUTES_PER_ELEMENT)
        .try_for_each(validate)?;
    start
        .attributes()
        .with_checks(false)
        .skip(MAX_ATTRIBUTES_PER_ELEMENT)
        .try_for_each(validate)
}

/// Reads what a refusal needs from a root tag with any number of attributes.
///
/// Returns `None` if the element is not a stanza.
pub(super) fn envelope<'a>(
    start: &'a BytesStart<'_>,
    content_namespace: &str,
    stream_lang: &'a str,
) -> Result<Option<RawEnvelope<Cow<'a, str>>>, ParseError> {
    let Some(kind) = stanza_kind(start.name().into_inner()) else {
        return Ok(None);
    };
    let mut namespace = None;
    let mut envelope = RawEnvelope {
        kind,
        namespace: StanzaNamespace::Client,
        stanza_type: None,
        from: None,
        to: None,
        id: None,
        lang: None,
    };
    for attribute in start.attributes().with_checks(false) {
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        let slot = match attribute.key.into_inner() {
            "xmlns" => &mut namespace,
            "type" => &mut envelope.stanza_type,
            "from" => &mut envelope.from,
            "to" => &mut envelope.to,
            "id" => &mut envelope.id,
            "xml:lang" => &mut envelope.lang,
            _ => continue,
        };
        if slot.replace(normalized(&attribute)?).is_some() {
            return Err(ParseError::NotWellFormed);
        }
    }
    let namespace = namespace.as_deref().unwrap_or(content_namespace);
    let Some(namespace) = stanza_namespace(namespace) else {
        return Ok(None);
    };
    envelope.namespace = namespace;
    if envelope.lang.is_none() && !stream_lang.is_empty() {
        envelope.lang = Some(Cow::Borrowed(stream_lang));
    }
    Ok(Some(envelope))
}

pub(super) fn element<'a, 'b>(
    resolver: &'a NamespaceResolver,
    start: &'b BytesStart<'_>,
) -> Result<(&'b str, &'a str), ParseError> {
    let (namespace, name) = resolver.resolve_element(start.name());
    Ok((name.into_inner(), resolved_namespace(namespace)?))
}

pub(super) fn is_stanza_namespace(namespace: &str) -> bool {
    stanza_namespace(namespace).is_some()
}

fn stanza_namespace(namespace: &str) -> Option<StanzaNamespace> {
    match namespace {
        CLIENT_NAMESPACE => Some(StanzaNamespace::Client),
        SERVER_NAMESPACE => Some(StanzaNamespace::Server),
        COMPONENT_ACCEPT_NAMESPACE => Some(StanzaNamespace::ComponentAccept),
        _ => None,
    }
}

fn stanza_kind(name: &str) -> Option<StanzaKind> {
    match name {
        "message" => Some(StanzaKind::Message),
        "presence" => Some(StanzaKind::Presence),
        "iq" => Some(StanzaKind::Iq),
        _ => None,
    }
}

pub(super) fn content_namespace(resolver: &NamespaceResolver) -> Result<&str, ParseError> {
    let (namespace, _) = resolver.resolve_element(QName("content"));
    resolved_namespace(namespace)
}

pub(super) fn has_extra_header_namespaces(resolver: &NamespaceResolver) -> bool {
    let mut stream_alias_seen = false;
    for (prefix, namespace) in resolver.bindings() {
        let PrefixDeclaration::Named(prefix) = prefix else {
            continue;
        };
        let namespace = namespace.into_inner();
        if prefix == "xml" && namespace == XML_NAMESPACE {
            continue;
        }
        if namespace != STREAM_NAMESPACE || stream_alias_seen {
            return true;
        }
        stream_alias_seen = true;
    }
    false
}

pub(super) struct FrameContext<'a> {
    pub(super) root: bool,
    pub(super) stream_lang: &'a str,
    pub(super) stream_space: Option<&'a str>,
    /// The enclosing element's bindings and how many they hold.
    pub(super) parent: Option<(NamespaceContext, usize)>,
    pub(super) limit: usize,
    pub(super) header: &'a mut HeaderPrefixes,
}

pub(super) fn frame<A: ChunkAllocator>(
    resolver: &NamespaceResolver,
    start: &BytesStart<'_>,
    arena: &mut Arena<A>,
    context: FrameContext<'_>,
) -> Result<(Frame, usize), ParseError> {
    let FrameContext {
        root,
        stream_lang,
        stream_space,
        parent,
        limit,
        header,
    } = context;
    let (name, namespace) = element(resolver, start)?;
    let stanza = if root {
        stanza_namespace(namespace).zip(stanza_kind(name))
    } else {
        None
    };
    if stanza.is_some() && start.name().prefix().is_some() {
        return Err(ParseError::BadNamespacePrefix);
    }
    let (mut namespaces, mut stored) = parent.unwrap_or_default();
    if parent.is_some() {
        for attribute in start.attributes() {
            let attribute = attribute.map_err(quick_xml::Error::from)?;
            if let Some(prefix) = attribute.key.as_namespace_binding() {
                let prefix = match prefix {
                    PrefixDeclaration::Default => "",
                    PrefixDeclaration::Named(prefix) => prefix,
                };
                let value = normalized(&attribute)?;
                let declared = declared_namespace(resolver, prefix).unwrap_or(&value);
                if stored >= limit {
                    return Err(
                        quick_xml::Error::from(NamespaceError::TooManyBindings(limit)).into(),
                    );
                }
                namespaces.bind(prefix, declared, arena)?;
                stored += 1;
            }
        }
    } else {
        let content = content_namespace(resolver)?;
        xml::validate_text(content).map_err(|_| ParseError::NotWellFormed)?;
        namespaces.bind("", content, arena)?;
        // The limit covers the declarations of the stream header even if the stanza does not use them.
        stored += 1 + named(resolver.bindings()).count();
        for (prefix, namespace) in named(resolver.bindings_of(resolver.level())) {
            xml::validate_text(namespace).map_err(|_| ParseError::NotWellFormed)?;
            namespaces.bind(prefix, namespace, arena)?;
        }
    }
    let mut frame = if let Some((namespace, kind)) = stanza {
        Frame::stanza(kind, namespace)
    } else {
        let prefix = start
            .name()
            .prefix()
            .map_or("", |prefix| prefix.into_inner());
        let shared = match shared_namespace(&namespaces, prefix, namespace, arena) {
            None => header.declare(prefix, resolver, namespaces, arena)?,
            stored => stored,
        };
        match shared {
            Some(handle) => Frame::element_with_namespace(name, handle, arena)?,
            None => Frame::element(name, namespace, arena)?,
        }
    };
    frame.set_namespaces(namespaces);
    let mut has_lang = false;
    let mut has_space = false;
    for attribute in start.attributes() {
        let attribute = attribute.map_err(quick_xml::Error::from)?;
        if attribute.key.as_namespace_binding().is_some() {
            continue;
        }
        let (namespace, name) = resolver.resolve_attribute(attribute.key);
        let namespace = resolved_namespace(namespace)?;
        let name = name.into_inner();
        let value = normalized(&attribute)?;
        has_lang |= name == "lang" && namespace == XML_NAMESPACE;
        has_space |= name == "space" && namespace == XML_NAMESPACE;
        let shared = match attribute.key.prefix() {
            Some(prefix) => {
                let prefix = prefix.into_inner();
                match shared_namespace(&namespaces, prefix, namespace, arena) {
                    None => header.declare(prefix, resolver, namespaces, arena)?,
                    stored => stored,
                }
            }
            None => None,
        };
        header.declare_in_text(&value, resolver, namespaces, arena)?;
        match shared {
            Some(handle) => frame.attribute_with_namespace(name, handle, &value, arena),
            None => frame.attribute(name, namespace, &value, arena),
        }
        .map_err(|error| {
            if matches!(error, BuildError::DuplicateAttribute) {
                ParseError::NotWellFormed
            } else {
                error.into()
            }
        })?;
    }
    if root && !has_lang && !stream_lang.is_empty() {
        frame.attribute("lang", XML_NAMESPACE, stream_lang, arena)?;
    }
    if root
        && !has_space
        && let Some(space) = stream_space
    {
        frame.attribute("space", XML_NAMESPACE, space, arena)?;
    }
    Ok((frame, stored))
}

/// Leaves out the default namespace and the prefixes that XML itself binds.
pub(super) fn named<'a>(
    bindings: impl Iterator<Item = (PrefixDeclaration<'a>, Namespace<'a>)>,
) -> impl Iterator<Item = (&'a str, &'a str)> {
    bindings.filter_map(|(prefix, namespace)| match prefix {
        PrefixDeclaration::Named(prefix) if !matches!(prefix, "xml" | "xmlns") => {
            Some((prefix, namespace.into_inner()))
        }
        _ => None,
    })
}

/// Finds the URI that the context stores for `prefix`.
///
/// Each binding is checked against the resolver when it is bound, so a bound prefix
/// needs no further comparison.
fn shared_namespace<A: ChunkAllocator>(
    namespaces: &NamespaceContext,
    prefix: &str,
    expected: &str,
    arena: &Arena<A>,
) -> Option<Handle<str>> {
    if expected.is_empty() {
        return None;
    }
    let handle = namespaces.namespace_of(prefix, arena).ok().flatten()?;
    let stored = arena.get(handle).ok()?;
    debug_assert_eq!(stored, expected);
    (stored.len() == expected.len()).then_some(handle)
}

/// Returns the URI that the resolver holds for a prefix declared on the current element.
fn declared_namespace<'r>(resolver: &'r NamespaceResolver, prefix: &str) -> Option<&'r str> {
    let mut name = SmallVec::<[u8; 64]>::new();
    if !prefix.is_empty() {
        name.extend_from_slice(prefix.as_bytes());
        name.push(b':');
    }
    name.push(b'x');
    let (namespace, _) = resolver.resolve_element(QName(std::str::from_utf8(&name).ok()?));
    let ResolveResult::Bound(namespace) = namespace else {
        return None;
    };
    let namespace = namespace.into_inner();
    #[cfg(test)]
    COMPARED_BYTES.with(|bytes| bytes.set(bytes.get() + namespace.len()));
    Some(namespace)
}

#[cfg(test)]
thread_local! {
    pub(super) static COMPARED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn normalized<'a>(attribute: &Attribute<'a>) -> Result<Cow<'a, str>, ParseError> {
    if attribute.value.contains('<') {
        return Err(ParseError::NotWellFormed);
    }
    let value = attribute.normalized_value(XmlVersion::Explicit1_0)?;
    xml::validate_text(&value).map_err(|_| ParseError::NotWellFormed)?;
    Ok(value)
}

fn resolved_namespace(namespace: ResolveResult<'_>) -> Result<&str, ParseError> {
    match namespace {
        ResolveResult::Unbound => Ok(""),
        ResolveResult::Bound(namespace) => Ok(namespace.into_inner()),
        ResolveResult::Unknown(_) => Err(ParseError::UnboundNamespacePrefix),
    }
}

fn validate_qname(name: QName<'_>) -> Result<(), ParseError> {
    let name = name.into_inner();
    if let Some((prefix, local)) = name.split_once(':') {
        xml::validate_name(prefix, "", false).map_err(|_| ParseError::NotWellFormed)?;
        xml::validate_name(local, "", false).map_err(|_| ParseError::NotWellFormed)?;
    } else {
        xml::validate_name(name, "", false).map_err(|_| ParseError::NotWellFormed)?;
    }
    Ok(())
}
