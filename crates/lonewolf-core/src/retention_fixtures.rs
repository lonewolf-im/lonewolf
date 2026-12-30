// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_util::arena::{
    ArenaConfig, ChunkAllocator, DEFAULT_MAX_RESERVED_BYTES, GlobalChunkAllocator,
};
use lonewolf_xmpp::parser::{
    MAX_NAMESPACE_BINDINGS, Parsed, ParserConfig, StreamEvent, XmppParser,
};
use lonewolf_xmpp::stanza::{RoutedStanza, Stanza, StanzaNamespace};

use crate::stages::ingress::delay::discard_forged;
use crate::test_allocator::ReservedBytes;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

pub(crate) const REMOTE_CHAT: &str =
    "<message from='alice@remote.test/desk' to='bob@localhost/desk' type='chat' id='m'>";

pub(crate) const NOTIFICATION: &str = "<message from='alice@localhost' to='bob@remote.test/phone' type='headline'><event xmlns='http://jabber.org/protocol/pubsub#event'><items node='tune'/></event></message>";

/// Counts the bytes a stream in `namespace` writes, reporting `limit + 1` for a longer stanza.
pub(crate) fn serialized_len<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    namespace: StanzaNamespace,
    limit: usize,
) -> Option<usize> {
    stanza.resolve().ok()?.written_len_as(namespace, limit).ok()
}

pub(crate) fn charged_len<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    namespace: StanzaNamespace,
    limit: usize,
) -> Option<usize> {
    crate::xml_stream::charged_extent(stanza, namespace, limit).map(|(len, _)| len)
}

pub(crate) fn declarations(count: usize) -> String {
    (0..count)
        .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
        .collect()
}

pub(crate) async fn parse<A: ChunkAllocator + Clone>(
    xml: &str,
    allocator: A,
) -> TestResult<Parsed<Stanza, A>> {
    parse_from(
        StanzaNamespace::Client,
        MAX_NAMESPACE_BINDINGS,
        xml,
        allocator,
    )
    .await
}

pub(crate) async fn parse_from<A: ChunkAllocator + Clone>(
    namespace: StanzaNamespace,
    namespace_limit: usize,
    xml: &str,
    allocator: A,
) -> TestResult<Parsed<Stanza, A>> {
    let config = ParserConfig {
        max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("limit")?,
        arena: ArenaConfig::default(),
    };
    parse_with(config, namespace, namespace_limit, xml, allocator).await
}

async fn parse_with<A: ChunkAllocator + Clone>(
    config: ParserConfig,
    namespace: StanzaNamespace,
    namespace_limit: usize,
    xml: &str,
    allocator: A,
) -> TestResult<Parsed<Stanza, A>> {
    let input = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='{}'>{xml}",
        namespace.as_str()
    );
    let mut parser =
        XmppParser::new(input.as_bytes(), config, allocator).with_namespace_limit(namespace_limit);
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(parsed),
        _ => Err("expected a stanza".into()),
    }
}

/// Prepares a stanza as peer and component ingress delivers it.
pub(crate) async fn rescoped(
    namespace: StanzaNamespace,
    xml: &str,
) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let (stanza, mut arena) =
        parse_from(namespace, MAX_NAMESPACE_BINDINGS, xml, GlobalChunkAllocator)
            .await?
            .into_parts();
    let stanza = stanza.rescope_derive_in(StanzaNamespace::Client, &mut arena)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// Many tiny elements under the start tag `head`, so a copy cannot shrink the storage.
pub(crate) async fn dense<A: ChunkAllocator + Clone>(
    head: &str,
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let content = format!("<x xmlns='urn:test:x'>{}</x>", "<a/>".repeat(25_000));
    enclosed(head, &content, allocator).await
}

/// A small written form under the start tag `head` whose parse arena holds redundant declarations.
pub(crate) async fn redundant<A: ChunkAllocator + Clone>(
    head: &str,
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let value = format!("urn:test:{}", "n".repeat(1000));
    let items = format!("<item xmlns:a='{value}'/>").repeat(40);
    let content = format!("<x xmlns='urn:test:x' xmlns:a='{value}'>{items}</x>");
    enclosed(head, &content, allocator).await
}

/// A parse arena that still holds a large delay notation that derivation removed.
pub(crate) async fn removed_delay<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let notation = "d".repeat(30_000);
    let (stanza, mut arena) = parse(
        &format!(
            "{REMOTE_CHAT}<body>hi</body><delay xmlns='urn:xmpp:delay' from='localhost'>{notation}</delay></message>"
        ),
        allocator,
    )
    .await?
    .into_parts();
    let stanza = discard_forged(stanza, &mut arena, |domain| domain == "localhost")?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

async fn enclosed<A: ChunkAllocator + Clone>(
    head: &str,
    content: &str,
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let name = head
        .trim_start_matches('<')
        .split([' ', '>'])
        .next()
        .unwrap_or_default();
    let parsed = parse(&format!("{head}{content}</{name}>"), allocator).await?;
    Ok(RoutedStanza::from_parsed(parsed))
}

/// Checks that a reply keeps `kept` and the same storage however much unwritten padding its source carries.
pub(crate) async fn assert_copies_only_serialized_parts(
    source: impl Fn(&str) -> String,
    kept: &str,
    reply: impl Fn(
        &Arc<ReservedBytes>,
        &RoutedStanza<Arc<ReservedBytes>>,
    ) -> TestResult<RoutedStanza<Arc<ReservedBytes>>>,
) -> TestResult {
    let mut retained = Vec::new();
    for padding in [0, 1024, 32 * 1024] {
        let allocator = Arc::new(ReservedBytes::default());
        let attribute = format!(
            " xmlns:x='urn:test:padding' x:padding='{}'",
            "q".repeat(padding)
        );
        let source = parse(&source(&attribute), allocator.clone()).await?;
        let source = RoutedStanza::from_parsed(source);
        let before = allocator.live();
        let reply = reply(&allocator, &source)?;
        retained.push(allocator.live() - before);
        let mut xml = String::new();
        reply.resolve()?.write_xml(&mut xml)?;
        assert!(xml.contains(kept), "{xml}");
        assert!(!xml.contains("qqqq"), "{xml}");
    }
    assert!(
        retained.iter().all(|bytes| *bytes == retained[0]),
        "{retained:?}"
    );
    Ok(())
}

/// Parses the stanza that `source` builds around a text too long for a copy to fit the memory limit.
pub(crate) async fn oversized(
    source: impl Fn(&str) -> String,
) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let limit = NonZeroUsize::new(2 * DEFAULT_MAX_RESERVED_BYTES).ok_or("limit")?;
    let config = ParserConfig {
        max_stanza_bytes: limit,
        arena: ArenaConfig {
            max_reserved_bytes: limit,
            ..ArenaConfig::default()
        },
    };
    let parsed = parse_with(
        config,
        StanzaNamespace::Client,
        MAX_NAMESPACE_BINDINGS,
        &source(&"x".repeat(DEFAULT_MAX_RESERVED_BYTES)),
        GlobalChunkAllocator,
    )
    .await?;
    Ok(RoutedStanza::from_parsed(parsed))
}

/// Checks that the reply to an oversized stanza is exactly `expected`, and is wiped only if its source is.
pub(crate) async fn assert_leaves_out_an_oversized_payload(
    source: impl Fn(&str) -> String,
    expected: &str,
    reply: impl Fn(
        &RoutedStanza<GlobalChunkAllocator>,
    ) -> TestResult<RoutedStanza<GlobalChunkAllocator>>,
) -> TestResult {
    let source = oversized(source).await?;
    for wipes in [false, true] {
        if wipes {
            source.wipe_on_release();
        }
        let reply = reply(&source)?;
        let mut xml = String::new();
        reply.resolve()?.write_xml(&mut xml)?;
        assert_eq!(xml, expected);
        assert_eq!(reply.wipes_on_release(), wipes);
    }
    Ok(())
}
