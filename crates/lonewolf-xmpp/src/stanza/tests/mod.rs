// SPDX-License-Identifier: Apache-2.0

mod error_reply;
mod rescope;

use std::alloc::Layout;
use std::fmt;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use crate::jid::Jid;
use crate::parser::{ParserConfig, StreamEvent, XmppParser};
use crate::stanza::{
    ApplicationCondition, AsyncWriteError, BuildError, CLIENT_NAMESPACE, Element, IqType,
    MAX_ELEMENT_DEPTH, MessageType, NodeRef, PresenceType, SERVER_NAMESPACE,
    STANZA_ERROR_NAMESPACE, STREAM_NAMESPACE, Stanza, StanzaError, StanzaErrorCondition,
    StanzaKind, StanzaNamespace, StanzaType, WriteError, XML_NAMESPACE, escaped_attribute_chars,
    escaped_len, is_xml_text,
};
use crate::test_support::declarations;
use futures_util::io::AsyncWrite;
use lonewolf_util::arena::{
    AllocationError, Arena, ArenaConfig, ArenaError, ArenaRead, Chunk, ChunkAllocator,
    GlobalChunkAllocator, HandleError,
};
use lonewolf_util::pool::{MIN_POOL_SIZE, PoolConfig, PooledChunkAllocator};

type TestResult = Result<(), Box<dyn std::error::Error>>;

#[derive(Default)]
struct FragmentedWriter {
    bytes: Vec<u8>,
    pending: bool,
    flushes: usize,
    fail_after: Option<usize>,
}

impl AsyncWrite for FragmentedWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        input: &[u8],
    ) -> Poll<io::Result<usize>> {
        let writer = self.get_mut();
        if writer.pending {
            writer.pending = false;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        if writer
            .fail_after
            .is_some_and(|limit| writer.bytes.len() >= limit)
        {
            return Poll::Ready(Err(io::Error::other("output failed")));
        }
        writer.pending = true;
        let len = input.len().min(3);
        writer.bytes.extend_from_slice(&input[..len]);
        Poll::Ready(Ok(len))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().flushes += 1;
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

fn stanza_xml(
    stanza: Stanza,
    arena: &impl ArenaRead,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut xml = String::new();
    stanza.resolve(arena)?.write_xml(&mut xml)?;
    Ok(xml)
}

fn element_xml(
    element: Element,
    arena: &impl ArenaRead,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut xml = String::new();
    element.resolve(arena)?.write_xml(&mut xml)?;
    Ok(xml)
}

fn body(arena: &mut Arena, text: &str) -> Result<Element, BuildError> {
    Element::builder_in("body", CLIENT_NAMESPACE, arena)?
        .text(text)?
        .build()
}

fn message(arena: &mut Arena, child: Element) -> Result<Stanza, BuildError> {
    Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        arena,
    )
    .child(child)?
    .build()
}

fn assert_rejected_error_source(input: &str, expected_from: Option<&str>) -> TestResult {
    futures_executor::block_on(async {
        let input = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{input}"
        );
        let mut parser = XmppParser::new(
            input.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(4096).ok_or("zero limit")?,
                arena: ArenaConfig::default(),
            },
            GlobalChunkAllocator,
        );
        assert!(matches!(
            parser.next_event().await?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::RejectedStanza(parsed)) = parser.next_event().await? else {
            return Err("expected rejection".into());
        };
        let (rejected, mut arena) = parsed.into_parts();
        let authenticated = Jid::parse_in("alice@example.org/desk", &mut arena)?;
        let server = Jid::parse_in("example.org", &mut arena)?;
        let reply = rejected.error_in(authenticated, server, &mut arena)?;
        let resolved = reply.resolve(&arena)?;
        assert_eq!(resolved.from()?.map(|jid| jid.as_str()), expected_from);
        assert_eq!(
            resolved.to()?.map(|jid| jid.as_str()),
            Some("alice@example.org/desk")
        );
        assert_eq!(resolved.id()?, Some("source-check"));
        assert!(!stanza_xml(reply, &arena)?.contains("bad@"));
        Ok(())
    })
}

#[test]
fn rejected_error_for_invalid_to_uses_server_domain() -> TestResult {
    assert_rejected_error_source(
        "<message to='bad@' id='source-check'/>",
        Some("example.org"),
    )
}

#[test]
fn rejected_error_for_absent_to_omits_from() -> TestResult {
    assert_rejected_error_source(
        "<iq type='bogus' id='source-check'><q xmlns='urn:x'/></iq>",
        None,
    )
}

#[test]
fn rejected_error_for_invalid_from_uses_valid_recipient() -> TestResult {
    assert_rejected_error_source(
        "<message from='bad@' to='bob@example.net' id='source-check'/>",
        Some("bob@example.net"),
    )
}

#[test]
fn builds_message_with_normalized_addresses_and_extensions() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("Alice@EXAMPLE.COM/Desk", &mut arena)?;
    let to = Jid::parse_in("bob@example.net", &mut arena)?;
    let body = body(&mut arena, "Hello <Bob> & friends")?;
    let receipt = Element::builder_in("request", "urn:xmpp:receipts", &mut arena)?.build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some("msg-1"))?
    .lang(Some("en"))?
    .child(body)?
    .child(receipt)?
    .attribute("flag", "urn:example:flags", "yes")?
    .build()?;
    let view = stanza.resolve(&arena)?;
    assert_eq!(view.kind(), StanzaKind::Message);
    assert_eq!(view.stanza_type(), StanzaType::Message(MessageType::Chat));
    assert_eq!(
        view.from()?.ok_or("from")?.as_str(),
        "alice@example.com/Desk"
    );
    assert_eq!(view.to()?.ok_or("to")?.as_str(), "bob@example.net");
    assert_eq!(view.id()?, Some("msg-1"));
    assert_eq!(view.lang()?, Some("en"));
    assert_eq!(view.attribute("flag", "urn:example:flags")?, Some("yes"));
    assert_eq!(
        view.child("body", CLIENT_NAMESPACE)?
            .ok_or("body")?
            .text()?,
        Some("Hello <Bob> & friends")
    );
    assert!(view.child("body", "urn:wrong")?.is_none());
    assert_eq!(
        stanza_xml(stanza, &arena)?,
        concat!(
            "<message xmlns=\"jabber:client\" from=\"alice@example.com/Desk\" to=\"bob@example.net\" id=\"msg-1\" type=\"chat\" xml:lang=\"en\"",
            " xmlns:ns0=\"urn:example:flags\" ns0:flag=\"yes\"><body>Hello &lt;Bob&gt; &amp; friends</body>",
            "<request xmlns=\"urn:xmpp:receipts\"/></message>"
        )
    );
    Ok(())
}

#[test]
fn an_attribute_is_overwritten_only_by_a_value_of_the_same_length() -> TestResult {
    let mut arena = Arena::try_new(Default::default())?;
    let element = Element::builder_in("a", "urn:a", &mut arena)?
        .attribute("id", "urn:other", "000")?
        .attribute("id", "", "000")?
        .build()?;
    for (name, value) in [("id", "12"), ("id", "1234"), ("by", "123")] {
        assert!(!element.overwrite_attribute(name, value, &mut arena)?);
    }
    let invalid = element.overwrite_attribute("id", "1\u{0}3", &mut arena);
    assert!(matches!(invalid, Err(BuildError::InvalidText)));
    assert_eq!(element.resolve(&arena)?.attribute("id", "")?, Some("000"));

    assert!(element.overwrite_attribute("id", "1<3", &mut arena)?);
    let view = element.resolve(&arena)?;
    assert_eq!(view.attribute("id", "")?, Some("1<3"));
    assert_eq!(view.attribute("id", "urn:other")?, Some("000"));
    Ok(())
}

#[test]
fn filtered_copy_preserves_headers_attributes_and_retained_child_order() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com/desk", &mut source)?;
    let to = Jid::parse_in("bob@example.org", &mut source)?;
    let first = body(&mut source, "first")?;
    let removed = Element::builder_in("delay", "urn:xmpp:delay", &mut source)?
        .attribute("from", "", "example.org")?
        .build()?;
    let last = Element::builder_in("received", "urn:xmpp:receipts", &mut source)?
        .attribute("id", "", "receipt")?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut source,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some("message-id"))?
    .lang(Some("en"))?
    .attribute("flag", "urn:test:flag", "yes")?
    .child(first)?
    .child(removed)?
    .child(last)?
    .build()?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let mut visited = Vec::new();
    let copied = stanza
        .resolve(&source)?
        .to_builder_in_filtered(&mut destination, |child| {
            visited.push(child.name());
            Ok(child.name() != "delay")
        })?
        .build()?;
    assert_eq!(visited, ["body", "delay", "received"]);
    drop(source);
    let view = copied.resolve(&destination)?;
    assert_eq!(view.stanza_type(), StanzaType::Message(MessageType::Chat));
    assert_eq!(view.namespace(), StanzaNamespace::Client);
    assert_eq!(
        view.from()?.ok_or("missing sender")?.as_str(),
        "alice@example.com/desk"
    );
    assert_eq!(
        view.to()?.ok_or("missing recipient")?.as_str(),
        "bob@example.org"
    );
    assert_eq!(view.id()?, Some("message-id"));
    assert_eq!(view.lang()?, Some("en"));
    assert_eq!(view.attribute("flag", "urn:test:flag")?, Some("yes"));
    let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].name(), "body");
    assert_eq!(children[0].text()?, Some("first"));
    assert_eq!(children[1].name(), "received");
    assert_eq!(children[1].attribute("id", "")?, Some("receipt"));
    Ok(())
}

#[test]
fn filtered_copy_does_not_allocate_removed_children() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let removed = Element::builder_in("large", "urn:test:large", &mut source)?
        .text(&"x".repeat(65_536))?
        .build()?;
    let retained = body(&mut source, "small")?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        &mut source,
    )
    .child(removed)?
    .child(retained)?
    .build()?;
    let config = ArenaConfig {
        chunk_size: NonZeroUsize::new(1_024).ok_or("invalid chunk size")?,
        max_reserved_bytes: NonZeroUsize::new(4_096).ok_or("invalid arena limit")?,
    };
    let mut destination = Arena::try_new(config)?;
    let copied = stanza
        .resolve(&source)?
        .to_builder_in_filtered(&mut destination, |child| Ok(child.name() != "large"))?
        .build()?;
    assert!(
        copied
            .resolve(&destination)?
            .child("large", "urn:test:large")?
            .is_none()
    );
    assert_eq!(
        copied
            .resolve(&destination)?
            .child("body", CLIENT_NAMESPACE)?
            .ok_or("missing body")?
            .text()?,
        Some("small")
    );
    let mut unfiltered = Arena::try_new(config)?;
    assert!(matches!(
        stanza.resolve(&source)?.to_builder_in(&mut unfiltered),
        Err(BuildError::Allocation(_))
    ));
    Ok(())
}

#[test]
fn retained_children_share_storage_until_a_removal_shifts_a_child() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let first = body(&mut arena, "first")?;
    let second = Element::builder_in("delay", "urn:xmpp:delay", &mut arena)?.build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        &mut arena,
    )
    .child(first)?
    .child(second)?
    .build()?;
    let before = stanza_xml(stanza, &arena)?;
    let used = arena.stats().used_bytes;
    let trailing = stanza
        .derive_in(&mut arena)?
        .retain_children(|child| Ok(child.name() != "delay"))?
        .build()?;
    let trailing_growth = arena.stats().used_bytes - used;
    let used = arena.stats().used_bytes;
    let leading = stanza
        .derive_in(&mut arena)?
        .retain_children(|child| Ok(child.name() != "body"))?
        .build()?;
    assert!(trailing_growth < arena.stats().used_bytes - used);
    assert_eq!(stanza_xml(stanza, &arena)?, before);
    assert_eq!(
        stanza_xml(trailing, &arena)?,
        "<message xmlns=\"jabber:client\"><body>first</body></message>"
    );
    assert_eq!(
        stanza_xml(leading, &arena)?,
        "<message xmlns=\"jabber:client\"><delay xmlns=\"urn:xmpp:delay\"/></message>"
    );
    Ok(())
}

#[test]
fn filtered_copy_propagates_predicate_access_errors() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let child = body(&mut source, "hello")?;
    let stanza = message(&mut source, child)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    assert!(matches!(
        stanza
            .resolve(&source)?
            .to_builder_in_filtered(&mut destination, |_| Err(HandleError::WrongArena)),
        Err(BuildError::Access(HandleError::WrongArena))
    ));
    Ok(())
}

fn parsed_stanza(xml: &str) -> Result<(Stanza, Arena), Box<dyn std::error::Error>> {
    futures_executor::block_on(async {
        let input = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
        );
        let mut parser = XmppParser::new(
            input.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(4096).ok_or("zero limit")?,
                arena: ArenaConfig::default(),
            },
            GlobalChunkAllocator,
        );
        assert!(matches!(
            parser.next_event().await?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
            return Err("expected stanza".into());
        };
        Ok(parsed.into_parts())
    })
}

#[test]
fn rescope_changes_content_namespaces_and_preserves_foreign_subtrees() -> TestResult {
    let (stanza, source) = parsed_stanza(concat!(
        "<message from='alice@example.org/desk' to='bob@example.net' type='chat'>",
        "<body>Hello <em>Bob</em>!</body><thread>thread-id</thread>",
        "<forwarded xmlns='urn:xmpp:forward:0'>",
        "<message xmlns='jabber:client'><body>original</body></message></forwarded>",
        "<request xmlns='urn:xmpp:receipts'/></message>"
    ))?;
    let original = stanza_xml(stanza, &source)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Server, &mut destination)?;
    drop(source);
    let view = copied.resolve(&destination)?;
    assert_eq!(view.namespace(), StanzaNamespace::Server);
    assert_eq!(
        view.from()?.ok_or("sender")?.as_str(),
        "alice@example.org/desk"
    );
    assert_eq!(view.to()?.ok_or("recipient")?.as_str(), "bob@example.net");
    let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        children
            .iter()
            .map(|child| child.name())
            .collect::<Vec<_>>(),
        ["body", "thread", "forwarded", "request"]
    );
    assert_eq!(children[0].namespace(), SERVER_NAMESPACE);
    let body_nodes = children[0].children()?.collect::<Result<Vec<_>, _>>()?;
    assert!(matches!(body_nodes[0], NodeRef::Text("Hello ")));
    let NodeRef::Element(emphasis) = &body_nodes[1] else {
        return Err("emphasis".into());
    };
    assert_eq!(emphasis.namespace(), SERVER_NAMESPACE);
    assert_eq!(emphasis.text()?, Some("Bob"));
    assert!(matches!(body_nodes[2], NodeRef::Text("!")));
    assert_eq!(children[1].namespace(), SERVER_NAMESPACE);
    assert_eq!(children[1].text()?, Some("thread-id"));
    assert_eq!(children[2].namespace(), "urn:xmpp:forward:0");
    let inner = children[2]
        .child("message", CLIENT_NAMESPACE)?
        .ok_or("forwarded message")?;
    assert_eq!(
        inner
            .child("body", CLIENT_NAMESPACE)?
            .ok_or("forwarded body")?
            .text()?,
        Some("original")
    );
    assert_eq!(children[3].namespace(), "urn:xmpp:receipts");
    assert_eq!(
        stanza_xml(copied, &destination)?,
        original.replacen("xmlns=\"jabber:client\"", "xmlns=\"jabber:server\"", 1)
    );
    let mut restored = Arena::try_new(ArenaConfig::default())?;
    let roundtrip = view.rescope_in(StanzaNamespace::Client, &mut restored)?;
    assert_eq!(stanza_xml(roundtrip, &restored)?, original);
    Ok(())
}

#[test]
fn rescope_shared_namespace_bindings_fit_the_source_arena_limit() -> TestResult {
    let mut input = String::with_capacity(100_000);
    input.push_str(concat!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>",
        "<message from='example.org' to='example.net'"
    ));
    input.push_str(&declarations(60));
    input.push('>');
    for _ in 0..1024 {
        input.push_str(concat!(
            "<body/>",
            "<extension xmlns='urn:test:extension'><body xmlns='jabber:client'/></extension>"
        ));
    }
    input.push_str("</message>");
    let config = ArenaConfig::default();
    let (stanza, source) = futures_executor::block_on(async {
        let mut parser = XmppParser::new(
            input.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(input.len()).ok_or("zero limit")?,
                arena: config,
            },
            GlobalChunkAllocator,
        );
        assert!(matches!(
            parser.next_event().await?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
            return Err("expected stanza".into());
        };
        Ok::<_, Box<dyn std::error::Error>>(parsed.into_parts())
    })?;
    let view = stanza.resolve(&source)?;
    let mut cloned = Arena::try_new(config)?;
    let clone = view.clone_in(&mut cloned)?;
    assert_eq!(clone.resolve(&cloned)?.children()?.count(), 2048);
    let mut destination = Arena::try_new(config)?;
    let copied = view.rescope_in(StanzaNamespace::Server, &mut destination)?;
    drop(source);
    let view = copied.resolve(&destination)?;
    assert_eq!(view.namespace(), StanzaNamespace::Server);
    assert_eq!(view.children()?.count(), 2048);
    for child in view.children()? {
        let child = child?;
        if child.name() == "body" {
            assert_eq!(child.namespace(), SERVER_NAMESPACE);
        } else {
            assert_eq!(child.namespace(), "urn:test:extension");
            assert!(child.child("body", CLIENT_NAMESPACE)?.is_some());
        }
    }
    Ok(())
}

#[test]
fn rescope_preserves_unknown_type_headers_and_attribute_namespaces() -> TestResult {
    let (stanza, source) = parsed_stanza(concat!(
        "<message from='alice@example.org' to='bob@example.net' id='m&amp;1' type='future' xml:lang='es'",
        " plain='yes' xmlns:c='jabber:client' c:flag='root'>",
        "<body c:flag='child'>hola</body></message>"
    ))?;
    let original = stanza_xml(stanza, &source)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Server, &mut destination)?;
    let view = copied.resolve(&destination)?;
    assert_eq!(view.id()?, Some("m&1"));
    assert_eq!(view.lang()?, Some("es"));
    assert_eq!(view.attribute("plain", "")?, Some("yes"));
    assert_eq!(view.attribute("flag", CLIENT_NAMESPACE)?, Some("root"));
    let child = view.child("body", SERVER_NAMESPACE)?.ok_or("body")?;
    assert_eq!(child.attribute("flag", CLIENT_NAMESPACE)?, Some("child"));
    assert!(stanza_xml(copied, &destination)?.contains("type=\"future\""));
    let mut restored = Arena::try_new(ArenaConfig::default())?;
    let roundtrip = view.rescope_in(StanzaNamespace::Client, &mut restored)?;
    assert_eq!(stanza_xml(roundtrip, &restored)?, original);
    Ok(())
}

#[test]
fn rescope_preserves_prefixed_content_under_a_foreign_default_namespace() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("example.org", &mut source)?;
    let to = Jid::parse_in("example.net", &mut source)?;
    let mut namespaces = super::NamespaceContext::default();
    namespaces.bind("", "urn:foreign", &mut source)?;
    namespaces.bind("c", CLIENT_NAMESPACE, &mut source)?;
    let mut frame = super::ElementFrame::new("body", CLIENT_NAMESPACE, &mut source)?;
    frame.set_namespaces(namespaces);
    frame.text("body", &mut source)?;
    let body = frame.finish(&mut source)?;
    assert!(element_xml(body, &source)?.starts_with("<c:body"));
    let nested = Element::builder_in("body", CLIENT_NAMESPACE, &mut source)?
        .text("foreign subtree")?
        .build()?;
    let extension = Element::builder_in("extension", "urn:foreign", &mut source)?
        .child(nested)?
        .build()?;
    let mut builder = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut source,
    )
    .from(Some(from))?
    .to(Some(to))?
    .child(body)?
    .child(extension)?;
    builder.namespaces = namespaces;
    let stanza = builder.build()?;
    let original = stanza_xml(stanza, &source)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Server, &mut destination)?;
    let view = copied.resolve(&destination)?;
    assert_eq!(
        view.child("body", SERVER_NAMESPACE)?
            .ok_or("body")?
            .text()?,
        Some("body")
    );
    assert_eq!(
        view.child("extension", "urn:foreign")?
            .ok_or("extension")?
            .child("body", CLIENT_NAMESPACE)?
            .ok_or("nested body")?
            .text()?,
        Some("foreign subtree")
    );
    let mut restored = Arena::try_new(ArenaConfig::default())?;
    let roundtrip = view.rescope_in(StanzaNamespace::Client, &mut restored)?;
    assert_eq!(stanza_xml(roundtrip, &restored)?, original);
    Ok(())
}

#[test]
fn rescope_changes_error_payload_namespace() -> TestResult {
    let (stanza, source) = parsed_stanza(concat!(
        "<message from='example.org' to='example.net' type='error'><body>body</body>",
        "<error type='wait'><remote-server-timeout xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>"
    ))?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Server, &mut destination)?;
    let error = copied
        .resolve(&destination)?
        .child("error", SERVER_NAMESPACE)?
        .ok_or("error")?;
    assert_eq!(error.attribute("type", "")?, Some("wait"));
    assert!(
        error
            .child("remote-server-timeout", STANZA_ERROR_NAMESPACE)?
            .is_some()
    );
    Ok(())
}

#[test]
fn remote_server_timeout_reply_uses_wait_and_default_text() -> TestResult {
    let (stanza, mut arena) = parsed_stanza("<message from='example.org' to='example.net'/>")?;
    let reply = stanza
        .error_reply_in(&mut arena, StanzaErrorCondition::RemoteServerTimeout.into())?
        .build()?;
    let error = reply
        .resolve(&arena)?
        .child("error", CLIENT_NAMESPACE)?
        .ok_or("error")?;
    assert_eq!(error.attribute("type", "")?, Some("wait"));
    assert!(
        error
            .child("remote-server-timeout", STANZA_ERROR_NAMESPACE)?
            .is_some()
    );
    assert_eq!(
        error
            .child("text", STANZA_ERROR_NAMESPACE)?
            .ok_or("text")?
            .text()?,
        Some("The server could not reach the remote domain in time.")
    );
    Ok(())
}

#[test]
fn rescope_to_same_namespace_preserves_serialization() -> TestResult {
    let (stanza, source) =
        parsed_stanza("<presence xml:lang='en'><show>away</show><x xmlns='urn:test'/></presence>")?;
    let original = stanza_xml(stanza, &source)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Client, &mut destination)?;
    drop(source);
    assert_eq!(stanza_xml(copied, &destination)?, original);
    Ok(())
}

#[test]
fn rescope_to_server_requires_both_addresses() -> TestResult {
    for input in [
        "<message from='example.org'/>",
        "<message to='example.net'/>",
        "<message/>",
    ] {
        let (stanza, source) = parsed_stanza(input)?;
        let mut destination = Arena::try_new(ArenaConfig::default())?;
        assert!(matches!(
            stanza
                .resolve(&source)?
                .rescope_in(StanzaNamespace::Server, &mut destination),
            Err(BuildError::MissingServerAddresses)
        ));
    }
    Ok(())
}

#[test]
fn rescope_copies_maximum_stanza_depth() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("example.org", &mut source)?;
    let to = Jid::parse_in("example.net", &mut source)?;
    let mut child = body(&mut source, "deep")?;
    for _ in 1..MAX_ELEMENT_DEPTH - 1 {
        child = Element::builder_in("nested", CLIENT_NAMESPACE, &mut source)?
            .child(child)?
            .build()?;
    }
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut source,
    )
    .from(Some(from))?
    .to(Some(to))?
    .child(child)?
    .build()?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let copied = stanza
        .resolve(&source)?
        .rescope_in(StanzaNamespace::Server, &mut destination)?;
    let child = copied
        .resolve(&destination)?
        .child("nested", SERVER_NAMESPACE)?
        .ok_or("nested")?;
    assert_eq!(child.size().0, MAX_ELEMENT_DEPTH - 1);
    Ok(())
}

#[test]
fn stanza_elements_keep_addresses_type_language_and_extension_attributes() -> TestResult {
    for lang in ["es", ""] {
        let (stanza, source) = parsed_stanza(&format!(
            "<message from='alice@example.org/desk' to='bob@example.org' id='m&amp;1' type='chat' xml:lang='{lang}' a='1&amp;&quot;' xmlns:p='urn:p' p:b='2'/>"
        ))?;
        let mut destination = Arena::try_new(ArenaConfig::default())?;
        let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
        let xml = format!("<wrapper>{}</wrapper>", element_xml(element, &destination)?);
        let parsed = futures_executor::block_on(crate::parser::parse_element(
            xml.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(4096).ok_or("zero limit")?,
                arena: ArenaConfig::default(),
            },
            GlobalChunkAllocator,
        ))?;
        let wrapper = parsed.value().resolve(parsed.arena())?;
        let copied = wrapper
            .child("message", CLIENT_NAMESPACE)?
            .ok_or("message")?;
        let attributes = copied
            .attributes()?
            .map(|attribute| {
                attribute.map(|attribute| (attribute.name, attribute.namespace, attribute.value))
            })
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            attributes,
            [
                ("from", "", "alice@example.org/desk"),
                ("to", "", "bob@example.org"),
                ("id", "", "m&1"),
                ("type", "", "chat"),
                ("lang", XML_NAMESPACE, lang),
                ("a", "", "1&\""),
                ("b", "urn:p", "2"),
            ]
        );
    }
    for (xml, name, namespace) in [
        ("<presence/>", "presence", CLIENT_NAMESPACE),
        ("<iq type='result' id='reply'/>", "iq", CLIENT_NAMESPACE),
        (
            "<message xmlns='jabber:server' from='example.org' to='example.net'/>",
            "message",
            SERVER_NAMESPACE,
        ),
    ] {
        let (stanza, source) = parsed_stanza(xml)?;
        let mut destination = Arena::try_new(ArenaConfig::default())?;
        let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
        let view = element.resolve(&destination)?;
        assert_eq!(view.name(), name);
        assert_eq!(view.namespace(), namespace);
    }
    Ok(())
}

#[test]
fn stanza_elements_preserve_omitted_and_unknown_message_types() -> TestResult {
    for (input, expected) in [
        ("<message/>", None),
        ("<message type='custom'/>", Some("custom")),
        ("<message type='normal'/>", Some("normal")),
    ] {
        let (stanza, source) = parsed_stanza(input)?;
        let mut destination = Arena::try_new(ArenaConfig::default())?;
        let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
        assert_eq!(
            element.resolve(&destination)?.attribute("type", "")?,
            expected
        );
        assert_eq!(
            element_xml(element, &destination)?,
            stanza_xml(stanza, &source)?
        );
    }
    Ok(())
}

#[test]
fn stanza_elements_keep_prefixed_children_and_namespace_bindings() -> TestResult {
    let (stanza, source) = parsed_stanza(
        "<message xmlns:r='urn:root' xmlns:q='urn:qname'><x:a xmlns:x='urn:x'/><r:b/><value>q:value</value></message>",
    )?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
    let xml = element_xml(element, &destination)?;
    assert_eq!(xml, stanza_xml(stanza, &source)?);
    assert!(xml.contains("xmlns:q=\"urn:qname\""));
    assert!(xml.contains("<x:a xmlns:x=\"urn:x\"/>"));
    assert!(xml.contains("<r:b/>"));
    let (reparsed, arena) = parsed_stanza(&xml)?;
    let view = reparsed.resolve(&arena)?;
    assert!(view.child("a", "urn:x")?.is_some());
    assert!(view.child("b", "urn:root")?.is_some());
    assert_eq!(
        view.child("value", CLIENT_NAMESPACE)?
            .ok_or("value")?
            .text()?,
        Some("q:value")
    );
    Ok(())
}

#[test]
fn forwarded_stanza_elements_declare_the_client_namespace() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let payload = body(&mut source, "hello")?;
    let stanza = message(&mut source, payload)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
    let forwarded = Element::builder_in("forwarded", "urn:xmpp:forward:0", &mut destination)?
        .child(element)?
        .build()?;
    let expected = "<forwarded xmlns=\"urn:xmpp:forward:0\"><message xmlns=\"jabber:client\" type=\"chat\"><body>hello</body></message></forwarded>";
    assert_eq!(element_xml(forwarded, &destination)?, expected);
    let outer = message(&mut destination, forwarded)?;
    assert_eq!(
        stanza_xml(outer, &destination)?,
        format!("<message xmlns=\"jabber:client\" type=\"chat\">{expected}</message>")
    );
    let mut writer = FragmentedWriter::default();
    futures_executor::block_on(
        forwarded
            .resolve(&destination)?
            .write_xml_async(&mut writer),
    )?;
    assert_eq!(writer.bytes, expected.as_bytes());
    assert_eq!(writer.flushes, 0);
    Ok(())
}

#[test]
fn stanza_elements_filter_children_before_copying() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let first = body(&mut source, "first")?;
    let removed = Element::builder_in("large", "urn:large", &mut source)?
        .text(&"x".repeat(65_536))?
        .build()?;
    let last = body(&mut source, "last")?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        &mut source,
    )
    .child(first)?
    .child(removed)?
    .child(last)?
    .build()?;
    let config = ArenaConfig {
        chunk_size: NonZeroUsize::new(1024).ok_or("chunk size")?,
        max_reserved_bytes: NonZeroUsize::new(4096).ok_or("arena limit")?,
    };
    let mut destination = Arena::try_new(config)?;
    let mut visited = Vec::new();
    let element = stanza
        .resolve(&source)?
        .to_element_builder_in_filtered(&mut destination, |child| {
            visited.push(child.name());
            Ok(child.name() != "large")
        })?
        .build()?;
    assert_eq!(visited, ["body", "large", "body"]);
    assert_eq!(
        element_xml(element, &destination)?,
        "<message xmlns=\"jabber:client\"><body>first</body><body>last</body></message>"
    );
    let mut unfiltered = Arena::try_new(config)?;
    assert!(matches!(
        stanza.resolve(&source)?.to_element_in(&mut unfiltered),
        Err(BuildError::Allocation(_))
    ));
    assert!(matches!(
        stanza
            .resolve(&source)?
            .to_element_builder_in_filtered(&mut destination, |_| Err(HandleError::WrongArena)),
        Err(BuildError::Access(HandleError::WrongArena))
    ));
    Ok(())
}

#[test]
fn stanza_elements_copy_error_stanzas_with_their_error_child() -> TestResult {
    let (stanza, source) = parsed_stanza(
        "<message type='error'><body>hello</body><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>",
    )?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
    assert_eq!(
        element_xml(element, &destination)?,
        stanza_xml(stanza, &source)?
    );
    let view = element.resolve(&destination)?;
    let names = view
        .children()?
        .map(|node| -> Result<_, Box<dyn std::error::Error>> {
            match node? {
                NodeRef::Element(child) => Ok(child.name()),
                NodeRef::Text(_) => Err("unexpected text".into()),
            }
        })
        .collect::<Result<Vec<_>, Box<dyn std::error::Error>>>()?;
    assert_eq!(names, ["body", "error"]);
    Ok(())
}

#[test]
fn stanza_elements_respect_tree_limits() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let mut deep = Element::builder_in("leaf", "urn:tree", &mut source)?.build()?;
    for _ in 1..MAX_ELEMENT_DEPTH - 1 {
        deep = Element::builder_in("node", "urn:tree", &mut source)?
            .child(deep)?
            .build()?;
    }
    let stanza = message(&mut source, deep)?;
    let config = ArenaConfig {
        max_reserved_bytes: NonZeroUsize::new(64 * 1024 * 1024).ok_or("arena limit")?,
        ..ArenaConfig::default()
    };
    let mut destination = Arena::try_new(config)?;
    let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
    assert_eq!(element.resolve(&destination)?.size().0, MAX_ELEMENT_DEPTH);
    assert_eq!(
        Element::builder_in("wrapper", "urn:tree", &mut destination)?
            .child(element)?
            .build()
            .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    let mut shared = Element::builder_in("leaf", "urn:tree", &mut source)?.build()?;
    for _ in 0..15 {
        shared = Element::builder_in("node", "urn:tree", &mut source)?
            .child(shared)?
            .child(shared)?
            .build()?;
    }
    let stanza = message(&mut source, shared)?;
    let element = stanza.resolve(&source)?.to_element_in(&mut destination)?;
    assert_eq!(
        element.resolve(&destination)?.size().1,
        super::MAX_ELEMENT_NODES
    );
    assert_eq!(
        Element::builder_in("wrapper", "urn:tree", &mut destination)?
            .child(element)?
            .build()
            .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    Ok(())
}

#[test]
fn stanza_elements_outlive_the_source_arena() -> TestResult {
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let element = {
        let (stanza, source) = parsed_stanza(
            "<message from='alice@example.org/desk' to='bob@example.org' id='hello' xml:lang='es' xmlns:p='urn:p' p:a='value'><p:body>p:text</p:body></message>",
        )?;
        stanza.resolve(&source)?.to_element_in(&mut destination)?
    };
    let view = element.resolve(&destination)?;
    assert_eq!(view.attribute("from", "")?, Some("alice@example.org/desk"));
    assert_eq!(view.attribute("to", "")?, Some("bob@example.org"));
    assert_eq!(view.attribute("id", "")?, Some("hello"));
    assert_eq!(view.attribute("lang", XML_NAMESPACE)?, Some("es"));
    assert_eq!(view.attribute("a", "urn:p")?, Some("value"));
    assert_eq!(
        view.child("body", "urn:p")?.ok_or("body")?.text()?,
        Some("p:text")
    );
    assert!(element_xml(element, &destination)?.contains("xmlns:p=\"urn:p\""));
    Ok(())
}

#[test]
fn stanza_element_builders_accept_appended_children() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let original = body(&mut source, "hello")?;
    let stanza = message(&mut source, original)?;
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let appended = Element::builder_in("stanza-id", "urn:xmpp:sid:0", &mut destination)?
        .attribute("id", "", "archive")?
        .build()?;
    let element = stanza
        .resolve(&source)?
        .to_element_builder_in_filtered(&mut destination, |_| Ok(true))?
        .child(appended)?
        .build()?;
    assert_eq!(
        element_xml(element, &destination)?,
        "<message xmlns=\"jabber:client\" type=\"chat\"><body>hello</body><stanza-id xmlns=\"urn:xmpp:sid:0\" id=\"archive\"/></message>"
    );
    let mut deep = Element::builder_in("leaf", "urn:tree", &mut destination)?.build()?;
    for _ in 1..MAX_ELEMENT_DEPTH {
        deep = Element::builder_in("node", "urn:tree", &mut destination)?
            .child(deep)?
            .build()?;
    }
    assert_eq!(
        stanza
            .resolve(&source)?
            .to_element_builder_in_filtered(&mut destination, |_| Ok(true))?
            .child(deep)?
            .build()
            .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    Ok(())
}

#[test]
fn writes_default_and_explicit_stanza_types() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    for (kind, name, value) in [
        (StanzaType::Message(MessageType::Normal), "message", None),
        (
            StanzaType::Message(MessageType::Chat),
            "message",
            Some("chat"),
        ),
        (
            StanzaType::Message(MessageType::Groupchat),
            "message",
            Some("groupchat"),
        ),
        (
            StanzaType::Message(MessageType::Headline),
            "message",
            Some("headline"),
        ),
        (
            StanzaType::Presence(PresenceType::Available),
            "presence",
            None,
        ),
        (
            StanzaType::Presence(PresenceType::Unavailable),
            "presence",
            Some("unavailable"),
        ),
        (
            StanzaType::Presence(PresenceType::Subscribe),
            "presence",
            Some("subscribe"),
        ),
        (
            StanzaType::Presence(PresenceType::Subscribed),
            "presence",
            Some("subscribed"),
        ),
        (
            StanzaType::Presence(PresenceType::Unsubscribe),
            "presence",
            Some("unsubscribe"),
        ),
        (
            StanzaType::Presence(PresenceType::Unsubscribed),
            "presence",
            Some("unsubscribed"),
        ),
        (
            StanzaType::Presence(PresenceType::Probe),
            "presence",
            Some("probe"),
        ),
    ] {
        let stanza = Stanza::builder_in(kind, StanzaNamespace::Client, &mut arena).build()?;
        let expected = match value {
            Some(value) => format!("<{name} xmlns=\"jabber:client\" type=\"{value}\"/>"),
            None => format!("<{name} xmlns=\"jabber:client\"/>"),
        };
        assert_eq!(stanza_xml(stanza, &arena)?, expected);
    }
    Ok(())
}

#[test]
fn represents_connection_elements_without_stanza_validation() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let tls = "urn:ietf:params:xml:ns:xmpp-tls";
    let sasl = "urn:ietf:params:xml:ns:xmpp-sasl";
    let required = Element::builder_in("required", tls, &mut arena)?.build()?;
    let starttls = Element::builder_in("starttls", tls, &mut arena)?
        .child(required)?
        .build()?;
    let mechanism = Element::builder_in("mechanism", sasl, &mut arena)?
        .text("SCRAM-SHA-256")?
        .build()?;
    let mechanisms = Element::builder_in("mechanisms", sasl, &mut arena)?
        .child(mechanism)?
        .build()?;
    let features = Element::builder_in("features", STREAM_NAMESPACE, &mut arena)?
        .child(starttls)?
        .child(mechanisms)?
        .build()?;
    assert_eq!(
        element_xml(features, &arena)?,
        concat!(
            "<stream:features xmlns:stream=\"http://etherx.jabber.org/streams\">",
            "<starttls xmlns=\"urn:ietf:params:xml:ns:xmpp-tls\"><required/></starttls>",
            "<mechanisms xmlns=\"urn:ietf:params:xml:ns:xmpp-sasl\"><mechanism>SCRAM-SHA-256</mechanism></mechanisms></stream:features>"
        )
    );
    let auth = Element::builder_in("auth", sasl, &mut arena)?
        .attribute("mechanism", "", "SCRAM-SHA-256")?
        .text("c2FzbC1wYXlsb2Fk")?
        .build()?;
    assert_eq!(
        element_xml(auth, &arena)?,
        "<auth xmlns=\"urn:ietf:params:xml:ns:xmpp-sasl\" mechanism=\"SCRAM-SHA-256\">c2FzbC1wYXlsb2Fk</auth>"
    );
    let condition = Element::builder_in(
        "not-authorized",
        "urn:ietf:params:xml:ns:xmpp-streams",
        &mut arena,
    )?
    .build()?;
    let error = Element::builder_in("error", STREAM_NAMESPACE, &mut arena)?
        .child(condition)?
        .build()?;
    assert!(element_xml(error, &arena)?.starts_with("<stream:error xmlns:stream="));
    let ack = Element::builder_in("a", "urn:xmpp:sm:3", &mut arena)?
        .attribute("h", "", "42")?
        .build()?;
    assert_eq!(
        element_xml(ack, &arena)?,
        "<a xmlns=\"urn:xmpp:sm:3\" h=\"42\"/>"
    );
    let derived = ack
        .derive_in(&mut arena)?
        .attribute("h", "", "43")?
        .build()?;
    assert_eq!(ack.resolve(&arena)?.attribute("h", "")?, Some("42"));
    assert_eq!(derived.resolve(&arena)?.attribute("h", "")?, Some("43"));
    Ok(())
}

#[test]
fn escaped_attribute_chars_counts_what_the_writer_writes() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let bare = Element::builder_in("a", "urn:a", &mut arena)?.build()?;
    let bare = element_xml(bare, &arena)?.chars().count();
    for value in [
        "",
        "plain",
        "room@conference.example/nick",
        "a\t\n\r\"<&>'",
        "Fünf Hexen 🧹 & \"Hekate\"",
    ] {
        let element = Element::builder_in("a", "urn:a", &mut arena)?
            .attribute("v", "", value)?
            .build()?;
        let written = element_xml(element, &arena)?.chars().count();
        assert_eq!(
            bare + " v=\"\"".len() + escaped_attribute_chars(value),
            written,
            "{value:?}"
        );
    }
    Ok(())
}

#[test]
fn escaped_len_matches_written_text_and_attributes() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let marker = Element::builder_in("m", "urn:a", &mut arena)?.build()?;
    let bare = Element::builder_in("a", "urn:a", &mut arena)?
        .child(marker)?
        .build()?;
    let bare = element_xml(bare, &arena)?.len();
    let empty = Element::builder_in("a", "urn:a", &mut arena)?.build()?;
    let empty = element_xml(empty, &arena)?.len();
    for value in ["", "plain", "é", "a&b<c>d\"e'f\tg\nh\ri"] {
        let marker = Element::builder_in("m", "urn:a", &mut arena)?.build()?;
        let text = Element::builder_in("a", "urn:a", &mut arena)?
            .child(marker)?
            .text(value)?
            .build()?;
        let written = element_xml(text, &arena)?.len();
        assert_eq!(bare + escaped_len(value, false), written, "{value:?}");
        let attribute = Element::builder_in("a", "urn:a", &mut arena)?
            .attribute("v", "", value)?
            .build()?;
        let written = element_xml(attribute, &arena)?.len();
        assert_eq!(
            empty + " v=\"\"".len() + escaped_len(value, true),
            written,
            "{value:?}"
        );
    }
    Ok(())
}

#[test]
fn is_xml_text_matches_xml_character_data() {
    for text in ["", "a\tb\nc\r", "é😀", "\u{fffd}"] {
        assert!(is_xml_text(text), "{text:?}");
    }
    for text in ["\u{0}", "\u{1}", "\u{fffe}", "\u{b}"] {
        assert!(!is_xml_text(text), "{text:?}");
    }
}

#[test]
fn preserves_mixed_content_expanded_names_and_xml_whitespace() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let empty = Element::builder_in("empty", "", &mut arena)?.build()?;
    let emphasis = Element::builder_in("em", "urn:text", &mut arena)?
        .text("bold")?
        .build()?;
    let element = Element::builder_in("p", "urn:text", &mut arena)?
        .attribute("lang", XML_NAMESPACE, "en")?
        .attribute("key", "", "a\t\n\r\"<&>")?
        .attribute("key", "urn:other", "namespaced")?
        .text("\"quoted\"\t&\r")?
        .child(emphasis)?
        .text("after & ]]>\n")?
        .child(empty)?
        .build()?;
    let expected = concat!(
        "<p xmlns=\"urn:text\" xml:lang=\"en\" key=\"a&#x9;&#xA;&#xD;&quot;&lt;&amp;&gt;\" xmlns:ns2=\"urn:other\" ns2:key=\"namespaced\">",
        "\"quoted\"\t&amp;&#xD;<em>bold</em>after &amp; ]]&gt;\n<empty xmlns=\"\"/></p>"
    );
    assert_eq!(element_xml(element, &arena)?, expected);
    let view = element.resolve(&arena)?;
    let mut writer = FragmentedWriter::default();
    futures_executor::block_on(view.write_xml_async(&mut writer))?;
    assert_eq!(writer.bytes, expected.as_bytes());
    assert_eq!(view.attribute("key", "")?, Some("a\t\n\r\"<&>"));
    assert_eq!(view.attribute("key", "urn:other")?, Some("namespaced"));
    assert_eq!(view.text()?, None);
    let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
    assert!(matches!(
        children.as_slice(),
        [
            NodeRef::Text("\"quoted\"\t&\r"),
            NodeRef::Element(_),
            NodeRef::Text("after & ]]>\n"),
            NodeRef::Element(_)
        ]
    ));
    let xml_element = Element::builder_in("custom", XML_NAMESPACE, &mut arena)?
        .child(empty)?
        .build()?;
    assert_eq!(
        element_xml(xml_element, &arena)?,
        "<xml:custom><empty xmlns=\"\"/></xml:custom>"
    );
    assert_eq!(element_xml(empty, &arena)?, "<empty xmlns=\"\"/>");
    Ok(())
}

#[test]
fn async_xml_matches_sync_with_partial_writes_and_backpressure() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com/Desk", &mut arena)?;
    let to = Jid::parse_in("bob@example.net", &mut arena)?;
    let empty = Element::builder_in("empty", "", &mut arena)?.build()?;
    let item = Element::builder_in("item", "urn:content", &mut arena)?
        .attribute("lang", XML_NAMESPACE, "es")?
        .attribute("key", "urn:attribute", "a\t\n\r\"<&>")?
        .text("before <&>\r")?
        .child(empty)?
        .text("after & ]]>\n")?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some("id\"<&"))?
    .lang(Some("en"))?
    .attribute("flag", "urn:flag", "yes & no")?
    .child(item)?
    .build()?;
    let mut writer = FragmentedWriter::default();
    futures_executor::block_on(stanza.resolve(&arena)?.write_xml_async(&mut writer))?;
    assert_eq!(writer.bytes, stanza_xml(stanza, &arena)?.as_bytes());
    assert_eq!(writer.flushes, 0);

    let feature = Element::builder_in("features", STREAM_NAMESPACE, &mut arena)?
        .child(item)?
        .build()?;
    let mut writer = FragmentedWriter::default();
    futures_executor::block_on(feature.resolve(&arena)?.write_xml_async(&mut writer))?;
    assert_eq!(writer.bytes, element_xml(feature, &arena)?.as_bytes());

    let mut deep = Element::builder_in("leaf", "urn:tree", &mut arena)?.build()?;
    for _ in 1..MAX_ELEMENT_DEPTH {
        deep = Element::builder_in("node", "urn:tree", &mut arena)?
            .child(deep)?
            .build()?;
    }
    let mut writer = FragmentedWriter::default();
    futures_executor::block_on(deep.resolve(&arena)?.write_xml_async(&mut writer))?;
    assert_eq!(writer.bytes, element_xml(deep, &arena)?.as_bytes());
    Ok(())
}

#[test]
fn async_xml_propagates_output_errors() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let body = body(&mut arena, "hello")?;
    let stanza = message(&mut arena, body)?;
    let mut writer = FragmentedWriter {
        fail_after: Some(6),
        ..FragmentedWriter::default()
    };
    assert!(matches!(
        futures_executor::block_on(stanza.resolve(&arena)?.write_xml_async(&mut writer)),
        Err(AsyncWriteError::Output(_))
    ));
    assert!(!writer.bytes.is_empty());
    Ok(())
}

#[test]
fn header_derivation_shares_large_payload_and_jid_storage() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let original_to = Jid::parse_in("alice@example.com", &mut arena)?;
    let next_to = Jid::parse_in("bob@example.com", &mut arena)?;
    let payload = body(&mut arena, &"x".repeat(32 * 1024))?;
    let original = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .to(Some(original_to))?
    .id(Some("unchanged"))?
    .child(payload)?
    .build()?;
    let before = arena.stats();
    let derived = original.derive_in(&mut arena)?.to(Some(next_to))?.build()?;
    assert!(arena.stats().used_bytes - before.used_bytes < 1024);
    let source = original.resolve(&arena)?;
    let target = derived.resolve(&arena)?;
    assert_eq!(source.to()?.ok_or("to")?.as_str(), "alice@example.com");
    assert_eq!(target.to()?.ok_or("to")?.as_str(), "bob@example.com");
    assert!(std::ptr::eq(
        source.id()?.ok_or("id")?,
        target.id()?.ok_or("id")?
    ));
    assert!(std::ptr::eq(
        source
            .child("body", CLIENT_NAMESPACE)?
            .ok_or("body")?
            .text()?
            .ok_or("text")?,
        target
            .child("body", CLIENT_NAMESPACE)?
            .ok_or("body")?
            .text()?
            .ok_or("text")?
    ));
    assert!(std::ptr::eq(
        target.to()?.ok_or("to")?.as_str(),
        next_to.resolve(&arena)?.as_str()
    ));
    Ok(())
}

#[test]
fn derived_edits_detach_lists_and_preserve_all_prior_versions() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let first = Element::builder_in("item", "urn:one", &mut arena)?
        .text("first")?
        .build()?;
    let second = Element::builder_in("item", "urn:two", &mut arena)?
        .text("second")?
        .build()?;
    let mut builder = Element::builder_in("root", "urn:root", &mut arena)?
        .child(first)?
        .child(second)?;
    for index in 0..9 {
        builder = builder.attribute(&format!("a{index}"), "", &index.to_string())?;
    }
    let original = builder.build()?;
    let before = element_xml(original, &arena)?;
    let changed_child = original
        .resolve(&arena)?
        .child("item", "urn:one")?
        .ok_or("child")?
        .handle()
        .derive_in(&mut arena)?
        .clear_children()
        .text("changed")?
        .build()?;
    let derived = original
        .derive_in(&mut arena)?
        .attribute("a4", "", "new")?
        .remove_attribute("a0", "")?
        .attribute("extra", "urn:attr", "last")?
        .remove_children("item", "urn:one")?
        .child(changed_child)?
        .text("tail")?
        .build()?;
    let derived_before = element_xml(derived, &arena)?;
    let cleared = derived
        .derive_in(&mut arena)?
        .remove_attribute("a4", "")?
        .clear_children()
        .build()?;
    assert_eq!(element_xml(original, &arena)?, before);
    assert_eq!(element_xml(derived, &arena)?, derived_before);
    assert_eq!(derived.resolve(&arena)?.attribute("a4", "")?, Some("new"));
    assert_eq!(derived.resolve(&arena)?.attribute("a0", "")?, None);
    assert_eq!(derived.resolve(&arena)?.attributes()?.count(), 9);
    assert_eq!(
        derived
            .resolve(&arena)?
            .child("item", "urn:one")?
            .ok_or("child")?
            .text()?,
        Some("changed")
    );
    assert_eq!(
        derived
            .resolve(&arena)?
            .child("item", "urn:two")?
            .ok_or("child")?
            .text()?,
        Some("second")
    );
    assert_eq!(cleared.resolve(&arena)?.children()?.count(), 0);
    assert_eq!(cleared.resolve(&arena)?.attribute("a4", "")?, None);
    Ok(())
}

#[test]
fn removing_repeated_children_preserves_order_and_shared_tail_storage() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let remove = Element::builder_in("remove", "urn:items", &mut arena)?.build()?;
    let keep = Element::builder_in("keep", "urn:items", &mut arena)?.build()?;
    let mut builder = Element::builder_in("root", "urn:items", &mut arena)?;
    for _ in 0..16 {
        builder = builder.child(remove)?.text("between")?.child(keep)?;
    }
    let original = builder.child(remove)?.build()?;
    let original_xml = element_xml(original, &arena)?;
    let filtered = original
        .derive_in(&mut arena)?
        .remove_children("remove", "urn:items")?
        .build()?;
    let expected = format!(
        "<root xmlns=\"urn:items\">{}</root>",
        "between<keep/>".repeat(16)
    );
    assert_eq!(element_xml(filtered, &arena)?, expected);
    assert_eq!(element_xml(original, &arena)?, original_xml);

    let tail = Element::builder_in("root", "urn:items", &mut arena)?
        .child(keep)?
        .child(remove)?
        .build()?;
    let trimmed = tail
        .derive_in(&mut arena)?
        .remove_children("remove", "urn:items")?
        .child(keep)?
        .build()?;
    assert_eq!(
        element_xml(trimmed, &arena)?,
        "<root xmlns=\"urn:items\"><keep/><keep/></root>"
    );
    assert_eq!(
        element_xml(tail, &arena)?,
        "<root xmlns=\"urn:items\"><keep/><remove/></root>"
    );
    Ok(())
}

#[test]
fn stanza_derivation_can_replace_payloads_and_clear_common_attributes() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com", &mut arena)?;
    let first = body(&mut arena, "first")?;
    let second = body(&mut arena, "second")?;
    let extension = Element::builder_in("body", "urn:extension", &mut arena)?.build()?;
    let original = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(from))?
    .id(Some("id"))?
    .lang(Some("en"))?
    .attribute("a", "urn:attr", "old")?
    .child(first)?
    .child(extension)?
    .build()?;
    let before = stanza_xml(original, &arena)?;
    let derived = original
        .derive_in(&mut arena)?
        .from(None)?
        .to(None)?
        .id(None)?
        .lang(None)?
        .stanza_type(StanzaType::Message(MessageType::Normal))
        .attribute("a", "urn:attr", "new")?
        .remove_children("body", CLIENT_NAMESPACE)?
        .child(second)?
        .build()?;
    assert_eq!(stanza_xml(original, &arena)?, before);
    let view = derived.resolve(&arena)?;
    assert!(view.from()?.is_none() && view.to()?.is_none());
    assert_eq!(view.id()?, None);
    assert_eq!(view.lang()?, None);
    assert_eq!(view.attribute("a", "urn:attr")?, Some("new"));
    assert_eq!(view.children()?.count(), 2);
    assert!(view.child("body", "urn:extension")?.is_some());
    let cleared = derived
        .derive_in(&mut arena)?
        .remove_attribute("a", "urn:attr")?
        .clear_children()
        .build()?;
    assert_eq!(
        stanza_xml(cleared, &arena)?,
        "<message xmlns=\"jabber:client\"/>"
    );
    Ok(())
}

#[test]
fn copies_from_frozen_arena_survive_source_destruction() -> TestResult {
    let mut destination = Arena::try_new(ArenaConfig::default())?;
    let (copy, edited, element, expected) = {
        let mut source = Arena::try_new(ArenaConfig::default())?;
        let from = Jid::parse_in("Alice@EXAMPLE.COM/Phone", &mut source)?;
        let body = body(&mut source, "retained text")?;
        let inner = Element::builder_in("item", "urn:items", &mut source)?
            .attribute("id", "urn:ids", "private")?
            .child(body)?
            .text("tail")?
            .build()?;
        let stanza = Stanza::builder_in(
            StanzaType::Message(MessageType::Chat),
            StanzaNamespace::Client,
            &mut source,
        )
        .from(Some(from))?
        .to(Some(from.bare()))?
        .id(Some("secret"))?
        .lang(Some("en"))?
        .attribute("mode", "urn:mode", "private")?
        .child(inner)?
        .build()?;
        let source = source.freeze();
        let expected = stanza_xml(stanza, &source)?;
        let view = stanza.resolve(&source)?;
        let copy = view.clone_in(&mut destination)?;
        let edited = view
            .to_builder_in(&mut destination)?
            .id(Some("new"))?
            .build()?;
        let element = inner
            .resolve(&source)?
            .to_builder_in(&mut destination)?
            .attribute("id", "urn:ids", "new")?
            .build()?;
        assert!(!std::ptr::eq(
            view.id()?.ok_or("id")?,
            copy.resolve(&destination)?.id()?.ok_or("copy ID")?
        ));
        (copy, edited, element, expected)
    };
    assert_eq!(stanza_xml(copy, &destination)?, expected);
    assert_eq!(edited.resolve(&destination)?.id()?, Some("new"));
    assert_eq!(
        element.resolve(&destination)?.attribute("id", "urn:ids")?,
        Some("new")
    );
    assert!(element_xml(element, &destination)?.contains("retained text"));
    Ok(())
}

#[test]
fn rejects_foreign_and_expired_handles() -> TestResult {
    let mut source = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in("example.com", &mut source)?;
    let element = body(&mut source, "source")?;
    let stanza = message(&mut source, element)?;
    let mut other = Arena::try_new(ArenaConfig::default())?;
    let wrong = BuildError::Access(HandleError::WrongArena);
    assert_eq!(stanza.resolve(&other).err(), Some(HandleError::WrongArena));
    assert_eq!(element.resolve(&other).err(), Some(HandleError::WrongArena));
    assert_eq!(
        stanza.derive_in(&mut other).err(),
        Some(HandleError::WrongArena)
    );
    assert_eq!(
        element.derive_in(&mut other).err(),
        Some(HandleError::WrongArena)
    );
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Message(MessageType::Normal),
            StanzaNamespace::Client,
            &mut other
        )
        .to(Some(jid))
        .err(),
        Some(wrong)
    );
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Message(MessageType::Normal),
            StanzaNamespace::Client,
            &mut other
        )
        .from(Some(jid))
        .err(),
        Some(wrong)
    );
    assert_eq!(message(&mut other, element).err(), Some(wrong));
    assert_eq!(
        Element::builder_in("root", "", &mut other)?
            .child(element)
            .err(),
        Some(wrong)
    );
    drop(source);
    let replacement = Arena::try_new(ArenaConfig::default())?;
    assert_eq!(
        stanza.resolve(&replacement).err(),
        Some(HandleError::WrongArena)
    );
    assert_eq!(
        element.resolve(&replacement).err(),
        Some(HandleError::WrongArena)
    );
    Ok(())
}

#[test]
fn enforces_iq_shape_and_generates_result_replies() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com/Phone", &mut arena)?;
    let to = Jid::parse_in("example.com", &mut arena)?;
    let query = Element::builder_in("query", "jabber:iq:version", &mut arena)?.build()?;
    for iq_type in [IqType::Get, IqType::Set] {
        assert_eq!(
            Stanza::builder_in(StanzaType::Iq(iq_type), StanzaNamespace::Client, &mut arena)
                .child(query)?
                .build()
                .err(),
            Some(BuildError::MissingIqId)
        );
        for count in [0, 2] {
            let mut builder =
                Stanza::builder_in(StanzaType::Iq(iq_type), StanzaNamespace::Client, &mut arena)
                    .id(Some("request"))?;
            for _ in 0..count {
                builder = builder.child(query)?;
            }
            assert_eq!(builder.build().err(), Some(BuildError::InvalidIqPayload));
        }
        let request =
            Stanza::builder_in(StanzaType::Iq(iq_type), StanzaNamespace::Client, &mut arena)
                .from(Some(from))?
                .to(Some(to))?
                .id(Some("request"))?
                .child(query)?
                .build()?;
        let result = request.reply_in(&mut arena)?.build()?;
        let view = result.resolve(&arena)?;
        assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Result));
        assert_eq!(view.id()?, Some("request"));
        assert_eq!(view.from()?.ok_or("from")?.as_str(), "example.com");
        assert_eq!(view.to()?.ok_or("to")?.as_str(), "alice@example.com/Phone");
        assert_eq!(view.children()?.count(), 0);
        assert_eq!(
            result.reply_in(&mut arena).err(),
            Some(BuildError::NotIqRequest)
        );
        assert_eq!(request.resolve(&arena)?.children()?.count(), 1);
    }
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Iq(IqType::Result),
            StanzaNamespace::Client,
            &mut arena
        )
        .id(Some("result"))?
        .child(query)?
        .child(query)?
        .build()
        .err(),
        Some(BuildError::InvalidIqPayload)
    );
    Stanza::builder_in(
        StanzaType::Iq(IqType::Result),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("result"))?
    .child(query)?
    .build()?;
    let presence = Stanza::builder_in(
        StanzaType::Presence(PresenceType::Available),
        StanzaNamespace::Client,
        &mut arena,
    )
    .build()?;
    assert_eq!(
        presence.reply_in(&mut arena).err(),
        Some(BuildError::NotIqRequest)
    );
    Ok(())
}

#[test]
fn requires_one_final_error_child_for_error_stanzas() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let condition =
        Element::builder_in("service-unavailable", STANZA_ERROR_NAMESPACE, &mut arena)?.build()?;
    let error = Element::builder_in("error", CLIENT_NAMESPACE, &mut arena)?
        .attribute("type", "", "cancel")?
        .child(condition)?
        .build()?;
    let payload = Element::builder_in("query", "urn:query", &mut arena)?.build()?;
    for stanza_type in [
        StanzaType::Message(MessageType::Error),
        StanzaType::Presence(PresenceType::Error),
        StanzaType::Iq(IqType::Error),
    ] {
        let stanza = Stanza::builder_in(stanza_type, StanzaNamespace::Client, &mut arena)
            .id(Some("error"))?
            .child(payload)?
            .child(error)?
            .build()?;
        assert!(stanza_xml(stanza, &arena)?.contains("type=\"error\""));
        assert_eq!(
            Stanza::builder_in(stanza_type, StanzaNamespace::Client, &mut arena)
                .id(Some("error"))?
                .build()
                .err(),
            Some(BuildError::InvalidErrorPayload)
        );
        assert_eq!(
            Stanza::builder_in(stanza_type, StanzaNamespace::Client, &mut arena)
                .id(Some("error"))?
                .child(error)?
                .child(payload)?
                .build()
                .err(),
            Some(BuildError::InvalidErrorPayload)
        );
        assert_eq!(
            Stanza::builder_in(stanza_type, StanzaNamespace::Client, &mut arena)
                .id(Some("error"))?
                .child(error)?
                .child(error)?
                .build()
                .err(),
            Some(BuildError::InvalidErrorPayload)
        );
    }
    assert_eq!(
        message(&mut arena, error).err(),
        Some(BuildError::InvalidErrorPayload)
    );
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Iq(IqType::Error),
            StanzaNamespace::Client,
            &mut arena
        )
        .id(Some("error"))?
        .child(payload)?
        .child(payload)?
        .child(error)?
        .build()
        .err(),
        Some(BuildError::InvalidIqPayload)
    );
    Ok(())
}

#[test]
fn derives_stanza_errors_without_changing_the_source() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com/Phone", &mut arena)?;
    let to = Jid::parse_in("example.com", &mut arena)?;
    let query = Element::builder_in("query", "jabber:iq:private", &mut arena)?.build()?;
    let request = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some("request"))?
    .child(query)?
    .build()?;
    let reply = request
        .error_reply_in(&mut arena, StanzaErrorCondition::ServiceUnavailable.into())?
        .build()?;
    let view = reply.resolve(&arena)?;
    assert_eq!(view.stanza_type(), StanzaType::Iq(IqType::Error));
    assert_eq!(view.id()?, Some("request"));
    assert_eq!(view.from()?.ok_or("from")?.as_str(), "example.com");
    assert_eq!(view.to()?.ok_or("to")?.as_str(), "alice@example.com/Phone");
    let children = view.children()?.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(children.len(), 2);
    assert_eq!(children[0].name(), "query");
    assert_eq!(children[0].namespace(), "jabber:iq:private");
    assert_eq!(children[1].name(), "error");
    assert_eq!(children[1].attribute("type", "")?, Some("cancel"));
    let NodeRef::Element(condition) = children[1].children()?.next().ok_or("condition")?? else {
        return Err("condition is not an element".into());
    };
    assert_eq!(condition.name(), "service-unavailable");
    assert_eq!(condition.namespace(), STANZA_ERROR_NAMESPACE);
    assert_eq!(
        request.resolve(&arena)?.stanza_type(),
        StanzaType::Iq(IqType::Get)
    );
    assert_eq!(request.resolve(&arena)?.children()?.count(), 1);
    assert_eq!(
        reply
            .error_reply_in(&mut arena, StanzaErrorCondition::ServiceUnavailable.into())
            .err(),
        Some(BuildError::InvalidErrorSource)
    );
    let result = request.reply_in(&mut arena)?.build()?;
    assert_eq!(
        result
            .error_reply_in(&mut arena, StanzaErrorCondition::ServiceUnavailable.into())
            .err(),
        Some(BuildError::InvalidErrorSource)
    );
    Ok(())
}

#[test]
fn copied_error_reply_copies_only_serialized_parts() -> TestResult {
    let mut retained = Vec::new();
    for padding in [0, 1024, 16 * 1024] {
        let mut source = Arena::try_new(ArenaConfig::default())?;
        let from = Jid::parse_in("alice@example.com/Phone", &mut source)?;
        let to = Jid::parse_in("bob@example.net", &mut source)?;
        let query = Element::builder_in("query", "jabber:iq:private", &mut source)?.build()?;
        let mut builder = Stanza::builder_in(
            StanzaType::Iq(IqType::Get),
            StanzaNamespace::Client,
            &mut source,
        )
        .from(Some(from))?
        .to(Some(to))?
        .id(Some("request"))?
        .child(query)?;
        if padding > 0 {
            builder = builder
                .attribute("pad", "urn:example:pad", &"x".repeat(padding))?
                .attribute(&"n".repeat(padding), "urn:example:pad", "v")?;
        }
        let request = builder.build()?;
        let view = request.resolve(&source)?;
        let (reply, destination) = view.error_reply(
            &GlobalChunkAllocator,
            view.from()?,
            StanzaErrorCondition::ServiceUnavailable.into(),
        )?;
        let stats = destination.stats();
        retained.push((stats.used_bytes, stats.reserved_bytes));
        let xml = stanza_xml(reply, &destination)?;
        assert!(!xml.contains("pad"));
        assert!(xml.len() < 1024);
    }
    assert_eq!(retained[0], retained[1]);
    assert_eq!(retained[0], retained[2]);
    Ok(())
}

#[test]
fn derives_message_and_presence_errors() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    for (source_type, error_type) in [
        (
            StanzaType::Message(MessageType::Chat),
            StanzaType::Message(MessageType::Error),
        ),
        (
            StanzaType::Presence(PresenceType::Available),
            StanzaType::Presence(PresenceType::Error),
        ),
    ] {
        let source =
            Stanza::builder_in(source_type, StanzaNamespace::Client, &mut arena).build()?;
        let reply = source
            .error_reply_in(&mut arena, StanzaErrorCondition::InternalServerError.into())?
            .build()?;
        let view = reply.resolve(&arena)?;
        assert_eq!(view.stanza_type(), error_type);
        let error = view.children()?.next().ok_or("missing error")??;
        assert_eq!(error.attribute("type", "")?, Some("cancel"));
        assert_eq!(source.resolve(&arena)?.stanza_type(), source_type);
    }
    Ok(())
}

#[test]
fn stanza_error_conditions_have_expected_names_and_types() {
    for condition in [
        StanzaErrorCondition::BadRequest,
        StanzaErrorCondition::Conflict,
        StanzaErrorCondition::FeatureNotImplemented,
        StanzaErrorCondition::Forbidden,
        StanzaErrorCondition::InternalServerError,
        StanzaErrorCondition::ItemNotFound,
        StanzaErrorCondition::JidMalformed,
        StanzaErrorCondition::NotAcceptable,
        StanzaErrorCondition::NotAllowed,
        StanzaErrorCondition::NotAuthorized,
        StanzaErrorCondition::PolicyViolation,
        StanzaErrorCondition::RegistrationRequired,
        StanzaErrorCondition::RemoteServerNotFound,
        StanzaErrorCondition::RemoteServerTimeout,
        StanzaErrorCondition::ResourceConstraint,
        StanzaErrorCondition::ServiceUnavailable,
        StanzaErrorCondition::UnexpectedRequest,
    ] {
        let expected = match condition {
            StanzaErrorCondition::BadRequest => ("bad-request", "modify"),
            StanzaErrorCondition::Conflict => ("conflict", "cancel"),
            StanzaErrorCondition::FeatureNotImplemented => ("feature-not-implemented", "cancel"),
            StanzaErrorCondition::Forbidden => ("forbidden", "auth"),
            StanzaErrorCondition::InternalServerError => ("internal-server-error", "cancel"),
            StanzaErrorCondition::ItemNotFound => ("item-not-found", "cancel"),
            StanzaErrorCondition::JidMalformed => ("jid-malformed", "modify"),
            StanzaErrorCondition::NotAcceptable => ("not-acceptable", "modify"),
            StanzaErrorCondition::NotAllowed => ("not-allowed", "cancel"),
            StanzaErrorCondition::NotAuthorized => ("not-authorized", "auth"),
            StanzaErrorCondition::PolicyViolation => ("policy-violation", "wait"),
            StanzaErrorCondition::RegistrationRequired => ("registration-required", "auth"),
            StanzaErrorCondition::RemoteServerNotFound => ("remote-server-not-found", "cancel"),
            StanzaErrorCondition::RemoteServerTimeout => ("remote-server-timeout", "wait"),
            StanzaErrorCondition::ResourceConstraint => ("resource-constraint", "wait"),
            StanzaErrorCondition::ServiceUnavailable => ("service-unavailable", "cancel"),
            StanzaErrorCondition::UnexpectedRequest => ("unexpected-request", "cancel"),
        };
        assert_eq!((condition.as_str(), condition.error_type()), expected);
    }
}

#[test]
fn validates_server_addresses_and_protects_common_attributes() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let from = Jid::parse_in("alice@example.com", &mut arena)?;
    let to = Jid::parse_in("bob@example.net", &mut arena)?;
    for (from, to) in [(None, None), (Some(from), None), (None, Some(to))] {
        assert_eq!(
            Stanza::builder_in(
                StanzaType::Presence(PresenceType::Available),
                StanzaNamespace::Server,
                &mut arena
            )
            .from(from)?
            .to(to)?
            .build()
            .err(),
            Some(BuildError::MissingServerAddresses)
        );
    }
    let body = Element::builder_in("body", SERVER_NAMESPACE, &mut arena)?
        .text("hello")?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Server,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .child(body)?
    .build()?;
    assert_eq!(
        stanza_xml(stanza, &arena)?,
        "<message xmlns=\"jabber:server\" from=\"alice@example.com\" to=\"bob@example.net\"><body>hello</body></message>"
    );
    for (name, namespace) in [
        ("from", ""),
        ("to", ""),
        ("id", ""),
        ("type", ""),
        ("xmlns", ""),
        ("lang", XML_NAMESPACE),
    ] {
        assert_eq!(
            stanza
                .derive_in(&mut arena)?
                .attribute(name, namespace, "wrong")
                .err(),
            Some(BuildError::ReservedAttribute)
        );
        assert_eq!(
            stanza
                .derive_in(&mut arena)?
                .remove_attribute(name, namespace)
                .err(),
            Some(BuildError::ReservedAttribute)
        );
    }
    let empty_id = stanza.derive_in(&mut arena)?.id(Some(""))?.build()?;
    assert_eq!(empty_id.resolve(&arena)?.id()?, Some(""));
    assert_eq!(
        stanza.derive_in(&mut arena)?.id(Some("\0")).err(),
        Some(BuildError::InvalidText)
    );
    assert_eq!(
        stanza.derive_in(&mut arena)?.lang(Some("\0")).err(),
        Some(BuildError::InvalidText)
    );
    Ok(())
}

#[test]
fn rejects_invalid_xml_names_characters_and_namespace_declarations() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    for name in [
        "",
        "1item",
        "prefix:item",
        "a b",
        "a/",
        "a<",
        "\u{b7}bad",
        "\u{f0000}",
    ] {
        assert_eq!(
            Element::builder_in(name, "", &mut arena).err(),
            Some(BuildError::InvalidName),
            "{name:?}"
        );
    }
    for name in ["_item", "é", "項目", "a-b.c", "a\u{300}", "\u{10000}"] {
        Element::builder_in(name, "", &mut arena)?.build()?;
    }
    for text in [
        "\0", "\u{8}", "\u{b}", "\u{c}", "\u{1f}", "\u{fffe}", "\u{ffff}",
    ] {
        assert_eq!(
            Element::builder_in("x", "", &mut arena)?.text(text).err(),
            Some(BuildError::InvalidText)
        );
        assert_eq!(
            Element::builder_in("x", "", &mut arena)?
                .attribute("a", "", text)
                .err(),
            Some(BuildError::InvalidText)
        );
        assert_eq!(
            Element::builder_in("x", text, &mut arena).err(),
            Some(BuildError::InvalidText)
        );
    }
    let xmlns = "http://www.w3.org/2000/xmlns/";
    assert_eq!(
        Element::builder_in("x", xmlns, &mut arena).err(),
        Some(BuildError::InvalidNamespace)
    );
    for (name, namespace) in [("xmlns", ""), ("anything", xmlns)] {
        assert_eq!(
            Element::builder_in("x", "", &mut arena)?
                .attribute(name, namespace, "urn:test")
                .err(),
            Some(BuildError::InvalidNamespace)
        );
    }
    assert_eq!(
        Element::builder_in("x", "", &mut arena)?
            .attribute("xml:lang", "", "en")
            .err(),
        Some(BuildError::InvalidName)
    );
    let valid = Element::builder_in("x", "", &mut arena)?
        .text("\t\n\r\u{20}\u{d7ff}\u{e000}\u{fffd}\u{10000}\u{10ffff}")?
        .build()?;
    element_xml(valid, &arena)?;
    Ok(())
}

#[test]
fn bounds_depth_and_expansion_of_shared_subtrees() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut element = Element::builder_in("leaf", "urn:tree", &mut arena)?.build()?;
    for _ in 1..MAX_ELEMENT_DEPTH {
        element = Element::builder_in("node", "urn:tree", &mut arena)?
            .child(element)?
            .build()?;
    }
    element_xml(element, &arena)?;
    assert_eq!(
        Element::builder_in("too-deep", "urn:tree", &mut arena)?
            .child(element)?
            .build()
            .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    assert_eq!(
        message(&mut arena, element).err(),
        Some(BuildError::TreeLimitExceeded)
    );
    let mut shared = Element::builder_in("leaf", "urn:tree", &mut arena)?.build()?;
    for _ in 0..15 {
        shared = Element::builder_in("node", "urn:tree", &mut arena)?
            .child(shared)?
            .child(shared)?
            .build()?;
    }
    assert_eq!(
        Element::builder_in("too-many", "urn:tree", &mut arena)?
            .child(shared)?
            .child(shared)?
            .build()
            .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Message(MessageType::Normal),
            StanzaNamespace::Client,
            &mut arena
        )
        .child(shared)?
        .child(shared)?
        .build()
        .err(),
        Some(BuildError::TreeLimitExceeded)
    );
    Ok(())
}

struct FailingAllocator {
    fail: Arc<AtomicBool>,
}

// All live blocks retain the global allocator's layout and ownership contracts.
unsafe impl ChunkAllocator for FailingAllocator {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        if self.fail.load(Ordering::Relaxed) {
            Err(AllocationError::Exhausted)
        } else {
            GlobalChunkAllocator.allocate(layout)
        }
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        // Each block came from the global allocator and is no longer borrowed.
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn allocation_failures_leave_published_values_unchanged() -> TestResult {
    let fail = Arc::new(AtomicBool::new(false));
    let mut arena = Arena::try_new_in(
        ArenaConfig::default(),
        FailingAllocator { fail: fail.clone() },
    )?;
    let element = Element::builder_in("body", CLIENT_NAMESPACE, &mut arena)?
        .attribute("flag", "", "retained")?
        .text("retained")?
        .build()?;
    let source = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        &mut arena,
    )
    .child(element)?
    .build()?;
    let expected = stanza_xml(source, &arena)?;
    fail.store(true, Ordering::Relaxed);
    let error = BuildError::Allocation(ArenaError::Allocation(AllocationError::Exhausted));
    assert_eq!(
        source
            .derive_in(&mut arena)?
            .id(Some(&"x".repeat(8192)))
            .err(),
        Some(error)
    );
    assert_eq!(
        element
            .derive_in(&mut arena)?
            .attribute("huge", "", &"x".repeat(8192))
            .err(),
        Some(error)
    );
    assert_eq!(stanza_xml(source, &arena)?, expected);
    while arena.try_alloc(0_u8).is_ok() {}
    assert_eq!(
        element
            .derive_in(&mut arena)?
            .attribute("flag", "", "")
            .err(),
        Some(error)
    );
    assert_eq!(
        element.resolve(&arena)?.attribute("flag", "")?,
        Some("retained")
    );
    assert_eq!(stanza_xml(source, &arena)?, expected);
    let mut full = Arena::try_new(ArenaConfig {
        max_reserved_bytes: NonZeroUsize::new(4096).ok_or("limit")?,
        ..ArenaConfig::default()
    })?;
    while full.try_alloc(0_u8).is_ok() {}
    let limit = BuildError::Allocation(ArenaError::ArenaLimitExceeded);
    assert_eq!(
        source.resolve(&arena)?.clone_in(&mut full).err(),
        Some(limit)
    );
    assert_eq!(
        element.resolve(&arena)?.clone_in(&mut full).err(),
        Some(limit)
    );
    assert_eq!(
        Stanza::builder_in(
            StanzaType::Presence(PresenceType::Available),
            StanzaNamespace::Client,
            &mut full
        )
        .build()
        .err(),
        Some(limit)
    );
    assert!(std::error::Error::source(&limit).is_some());
    assert_eq!(stanza_xml(source, &arena)?, expected);
    Ok(())
}

#[test]
fn frozen_pooled_storage_is_shared_across_threads_and_returned_on_drop() -> TestResult {
    let pool = Arc::new(PooledChunkAllocator::try_new(PoolConfig {
        total_bytes: NonZeroUsize::new(MIN_POOL_SIZE).ok_or("pool size")?,
        ..PoolConfig::default()
    })?);
    let initial = pool.stats();
    let mut arena = Arena::try_new_in(ArenaConfig::default(), pool.clone())?;
    let element = Element::builder_in("body", CLIENT_NAMESPACE, &mut arena)?
        .text("shared")?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Client,
        &mut arena,
    )
    .child(element)?
    .build()?;
    let arena = arena.freeze();
    let mut readers = Vec::new();
    for _ in 0..4 {
        let arena = arena.clone();
        readers.push(std::thread::spawn(move || {
            let mut output = String::new();
            stanza.resolve(&arena)?.write_xml(&mut output)?;
            Ok::<_, WriteError>(output)
        }));
    }
    drop(arena);
    for reader in readers {
        assert_eq!(
            reader.join().map_err(|_| "reader panicked")??,
            "<message xmlns=\"jabber:client\"><body>shared</body></message>"
        );
    }
    let after = pool.stats();
    assert_eq!(after.heap_allocation_count, initial.heap_allocation_count);
    for (before, after) in initial.buckets.iter().zip(after.buckets) {
        assert_eq!(before.available_chunks, after.available_chunks);
    }
    Ok(())
}

struct LimitedWriter {
    remaining: usize,
}

impl fmt::Write for LimitedWriter {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.remaining = self.remaining.checked_sub(text.len()).ok_or(fmt::Error)?;
        Ok(())
    }
}

#[test]
fn writer_propagates_output_failure_and_debug_omits_payloads() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let child = Element::builder_in("secret-element", "urn:secret", &mut arena)?
        .attribute("secret-name", "", "secret-value")?
        .text("secret-body")?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("secret-id"))?
    .child(child)?
    .build()?;
    assert_eq!(
        stanza
            .resolve(&arena)?
            .write_xml(&mut LimitedWriter { remaining: 10 }),
        Err(WriteError::Output(fmt::Error))
    );
    assert_eq!(
        child
            .resolve(&arena)?
            .write_xml(&mut LimitedWriter { remaining: 1 }),
        Err(WriteError::Output(fmt::Error))
    );
    let view = child.resolve(&arena)?;
    let node = view.children()?.next().ok_or("node")??;
    let attribute = view.attributes()?.next().ok_or("attribute")??;
    let debug = format!(
        "{stanza:?} {:?} {child:?} {view:?} {node:?} {attribute:?}",
        stanza.resolve(&arena)?
    );
    assert!(!debug.contains("secret"));
    Ok(())
}

#[test]
fn error_reply_writes_the_application_condition_after_the_defined_condition() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let source = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .build()?;
    let condition = StanzaErrorCondition::NotAcceptable;
    let reply = source
        .error_reply_in(
            &mut arena,
            StanzaError::described(
                condition,
                Some(ApplicationCondition {
                    name: "blocked",
                    namespace: "urn:xmpp:blocking:errors",
                    attribute: None,
                }),
                condition.default_text(),
            ),
        )?
        .build()?;
    let mut xml = String::new();
    reply.resolve(&arena)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        format!(
            r#"<message xmlns="jabber:client" type="error"><error type="{}"><not-acceptable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">A request value exceeds an allowed limit or has an unsupported format.</text><blocked xmlns="urn:xmpp:blocking:errors"/></error></message>"#,
            condition.error_type()
        )
    );
    Ok(())
}

#[test]
fn stanza_error_condition_names_round_trip_and_unknown_names_are_not_conditions() {
    for condition in [
        StanzaErrorCondition::BadRequest,
        StanzaErrorCondition::Conflict,
        StanzaErrorCondition::FeatureNotImplemented,
        StanzaErrorCondition::Forbidden,
        StanzaErrorCondition::InternalServerError,
        StanzaErrorCondition::ItemNotFound,
        StanzaErrorCondition::JidMalformed,
        StanzaErrorCondition::NotAcceptable,
        StanzaErrorCondition::NotAllowed,
        StanzaErrorCondition::NotAuthorized,
        StanzaErrorCondition::PolicyViolation,
        StanzaErrorCondition::RegistrationRequired,
        StanzaErrorCondition::RemoteServerNotFound,
        StanzaErrorCondition::RemoteServerTimeout,
        StanzaErrorCondition::ResourceConstraint,
        StanzaErrorCondition::ServiceUnavailable,
    ] {
        assert_eq!(
            StanzaErrorCondition::from_name(condition.as_str()),
            Some(condition)
        );
    }
    for name in [
        "",
        "future-condition",
        "text",
        "recipient-unavailable",
        "Bad-Request",
        " bad-request",
    ] {
        assert_eq!(StanzaErrorCondition::from_name(name), None);
    }
}

#[test]
fn clone_without_stream_leaves_out_only_bindings_of_the_stream_namespace()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) = parsed_stanza(
        "<message xmlns:x='urn:x'><body>stream:hi</body><x:a><x:b/></x:a><c xmlns='urn:c'><d/></c><e xmlns:stream='urn:other'/></message>",
    )?;
    let view = stanza.resolve(&arena)?;
    let mut copies = Arena::try_new(ArenaConfig::default())?;
    let mut written = Vec::new();
    for child in view.children()? {
        let child = child?;
        let (mut kept, mut copied) = (String::new(), String::new());
        child
            .clone_in(&mut copies)?
            .resolve(&copies)?
            .write_xml(&mut kept)?;
        child
            .clone_without_stream_in(&mut copies)?
            .resolve(&copies)?
            .write_xml(&mut copied)?;
        written.push((kept, copied));
    }
    let stream = " xmlns:stream=\"http://etherx.jabber.org/streams\"";
    let expected = [
        "<body xmlns:x=\"urn:x\" xmlns=\"jabber:client\">stream:hi</body>",
        "<x:a xmlns:x=\"urn:x\" xmlns=\"jabber:client\"><x:b/></x:a>",
        "<c xmlns=\"urn:c\" xmlns:x=\"urn:x\"><d/></c>",
        "<e xmlns:stream=\"urn:other\" xmlns:x=\"urn:x\" xmlns=\"jabber:client\"/>",
    ];
    for ((kept, copied), expected) in written.iter().zip(expected) {
        assert_eq!(copied, expected);
        assert_eq!(
            kept.replace(stream, ""),
            *expected,
            "only the stream binding differs"
        );
    }
    assert!(written[0].0.contains(stream), "{}", written[0].0);
    Ok(())
}

#[test]
fn cloned_children_share_storage_and_stay_within_the_limit()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) = parsed_stanza(
        "<message xmlns:x='urn:x' xmlns:y='urn:y'><body>stream:hi</body><x:a><y:b/></x:a><skip/><x:a/></message>",
    )?;
    let view = stanza.resolve(&arena)?;
    let mut separate = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let mut expected = Vec::new();
    for child in view.children()? {
        let child = child?;
        if child.name() == "skip" {
            continue;
        }
        let mut xml = String::new();
        child
            .clone_without_stream_in(&mut separate)?
            .resolve(&separate)?
            .write_xml(&mut xml)?;
        expected.push(xml);
    }
    let limit = expected.iter().map(String::len).sum();
    for (limit, fits) in [(limit, true), (limit - 1, false)] {
        let mut shared = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let children = view.clone_children_without_stream_in(
            |child| child.name() != "skip",
            limit,
            &mut shared,
        )?;
        assert_eq!(children.is_some(), fits);
        assert!(shared.stats().used_bytes < separate.stats().used_bytes);
        let mut written = Vec::new();
        for child in children.into_iter().flatten() {
            let mut xml = String::new();
            child.resolve(&shared)?.write_xml(&mut xml)?;
            written.push(xml);
        }
        if fits {
            assert_eq!(written, expected);
        }
    }
    Ok(())
}

#[test]
fn detached_copy_keeps_only_the_declarations_inside_the_element()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) = parsed_stanza(
        "<message xmlns:x='urn:x'><c xmlns='urn:c'><d/></c><e xmlns='urn:e' xmlns:stream='http://etherx.jabber.org/streams' xmlns:y='urn:y'><y:f/></e><x:g/></message>",
    )?;
    let view = stanza.resolve(&arena)?;
    let mut copies = Arena::try_new(ArenaConfig::default())?;
    let mut written = Vec::new();
    for child in view.children()? {
        let child = child?;
        let (mut kept, mut detached) = (String::new(), String::new());
        child
            .clone_in(&mut copies)?
            .resolve(&copies)?
            .write_xml(&mut kept)?;
        child
            .to_builder_detached_in(&mut copies)?
            .build()?
            .resolve(&copies)?
            .write_xml(&mut detached)?;
        written.push((kept, detached, child.detached_declaration_bytes()?));
    }
    let expected = [
        "<c xmlns=\"urn:c\"><d/></c>",
        "<e xmlns:y=\"urn:y\" xmlns=\"urn:e\"><y:f/></e>",
        "<g xmlns=\"urn:x\"/>",
    ];
    for ((kept, detached, bytes), expected) in written.iter().zip(expected) {
        assert_eq!(detached, expected);
        assert!(*bytes >= kept.len() - detached.len(), "{kept}");
    }
    for (kept, detached, bytes) in &written[..2] {
        assert_eq!(*bytes, kept.len() - detached.len(), "{kept}");
    }
    let c = view.children()?.next().ok_or("missing child")??;
    let mut resolved = String::new();
    c.handle()
        .resolve(&arena)?
        .to_builder_detached_in(&mut copies)?
        .build()?
        .resolve(&copies)?
        .write_xml(&mut resolved)?;
    assert_eq!(resolved, "<c xmlns=\"urn:c\" xmlns:x=\"urn:x\"><d/></c>");
    Ok(())
}

#[test]
fn clone_with_children_keeps_the_accepted_children_after_the_given_ones()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) = parsed_stanza(
        "<message><l xmlns='urn:l' xmlns:x='urn:x' a='1'>text<x:b x:c='2'/><d/><x:e><x:f/></x:e></l></message>",
    )?;
    let view = stanza.resolve(&arena)?;
    let list = view.child("l", "urn:l")?.ok_or("missing child")?;
    let mut copies = Arena::try_new(ArenaConfig::default())?;
    let first = Element::builder_in("g", "urn:l", &mut copies)?.build()?;
    let copy = list.clone_with_children_in([first], |child| child.name() != "d", &mut copies)?;
    let mut xml = String::new();
    copy.resolve(&copies)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        r#"<l xmlns:x="urn:x" xmlns="urn:l"><g/><x:b x:c="2"/><x:e><x:f/></x:e></l>"#
    );
    let other =
        Element::builder_in("g", "urn:l", &mut Arena::try_new(ArenaConfig::default())?)?.build()?;
    assert!(
        list.clone_with_children_in([other], |_| true, &mut copies)
            .is_err()
    );
    Ok(())
}

#[test]
fn clone_with_children_takes_no_more_memory_than_a_whole_clone()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) =
        parsed_stanza("<message><l xmlns='urn:l' xmlns:x='urn:x'><x:b/><c/><x:d/></l></message>")?;
    let view = stanza.resolve(&arena)?;
    let list = view.child("l", "urn:l")?.ok_or("missing child")?;
    let mut whole = Arena::try_new(ArenaConfig::default())?;
    list.clone_without_stream_in(&mut whole)?;
    let mut copies = Arena::try_new(ArenaConfig::default())?;
    list.clone_with_children_in([], |_| true, &mut copies)?;
    assert_eq!(copies.stats().used_bytes, whole.stats().used_bytes);
    Ok(())
}

#[test]
fn clone_without_stream_keeps_names_in_the_stream_namespace_under_a_generated_prefix()
-> Result<(), Box<dyn std::error::Error>> {
    let (stanza, arena) =
        parsed_stanza("<message><x xmlns='urn:x' stream:a='1'><stream:b/></x></message>")?;
    let view = stanza.resolve(&arena)?;
    let child = view.children()?.next().ok_or("missing child")??;
    let mut copies = Arena::try_new(ArenaConfig::default())?;
    let mut copied = String::new();
    child
        .clone_without_stream_in(&mut copies)?
        .resolve(&copies)?
        .write_xml(&mut copied)?;
    assert_eq!(
        copied,
        "<x xmlns=\"urn:x\" xmlns:ns0=\"http://etherx.jabber.org/streams\" ns0:a=\"1\"><ns0:b xmlns:ns0=\"http://etherx.jabber.org/streams\"/></x>"
    );
    Ok(())
}
