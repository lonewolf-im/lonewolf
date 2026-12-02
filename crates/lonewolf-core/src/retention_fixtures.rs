// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use lonewolf_xmpp::stanza::{RoutedStanza, Stanza, StanzaNamespace};

use crate::stages::ingress::delay::discard_forged;

type TestResult<T> = Result<T, Box<dyn Error>>;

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

pub(crate) async fn parse<A: ChunkAllocator + Clone>(
    xml: &str,
    allocator: A,
) -> TestResult<(Stanza, Arena<A>)> {
    let input = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let mut parser = XmppParser::new(
        input.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("limit")?,
            arena: ArenaConfig::default(),
        },
        allocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(parsed.into_parts()),
        _ => Err("expected a stanza".into()),
    }
}

/// A small written form whose parse arena holds many redundant namespace declarations.
pub(crate) async fn redundant_declarations<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let value = format!("urn:test:{}", "n".repeat(1000));
    let items = format!("<item xmlns:a='{value}'/>").repeat(40);
    let (stanza, arena) = parse(
        &format!(
            "<message from='alice@remote.test/desk' to='bob@localhost/desk' type='chat' id='m'><x xmlns='urn:test:x' xmlns:a='{value}'>{items}</x></message>"
        ),
        allocator,
    )
    .await?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// A parse arena that still holds a large delay notation that derivation removed.
pub(crate) async fn removed_delay<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let notation = "d".repeat(30_000);
    let (stanza, mut arena) = parse(
        &format!(
            "<message from='alice@remote.test/desk' to='bob@localhost/desk' type='chat' id='m'><body>hi</body><delay xmlns='urn:xmpp:delay' from='localhost'>{notation}</delay></message>"
        ),
        allocator,
    )
    .await?;
    let stanza = discard_forged(stanza, &mut arena, |domain| domain == "localhost")?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// Many tiny elements, so the stanza cannot shrink below its parsed structure.
pub(crate) async fn dense_elements<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    dense_message_to("bob@localhost/desk", allocator).await
}

/// Many tiny elements addressed to `to`.
pub(crate) async fn dense_message_to<A: ChunkAllocator + Clone>(
    to: &str,
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let (stanza, arena) = parse(
        &format!(
            "<message from='alice@remote.test/desk' to='{to}' type='chat' id='m'><x xmlns='urn:test:x'>{}</x></message>",
            "<a/>".repeat(25_000)
        ),
        allocator,
    )
    .await?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// A dense available presence from `alice@localhost/phone` to `alice@localhost`.
pub(crate) async fn dense_presence<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let (stanza, arena) = parse(
        &format!(
            "<presence from='alice@localhost/phone' to='alice@localhost'><x xmlns='urn:test:x'>{}</x></presence>",
            "<a/>".repeat(25_000)
        ),
        allocator,
    )
    .await?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// An available presence from `alice@localhost/desk` with many redundant namespace declarations.
pub(crate) async fn redundant_declarations_presence<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let value = format!("urn:test:{}", "n".repeat(1000));
    let items = format!("<item xmlns:a='{value}'/>").repeat(40);
    let (stanza, arena) = parse(
        &format!(
            "<presence from='alice@localhost/desk'><x xmlns='urn:test:x' xmlns:a='{value}'>{items}</x></presence>"
        ),
        allocator,
    )
    .await?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// A dense subscription request from a remote contact to `alice@localhost`.
pub(crate) async fn dense_subscription<A: ChunkAllocator + Clone>(
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let (stanza, arena) = parse(
        &format!(
            "<presence from='carol@remote.test' to='alice@localhost' type='subscribe'><x xmlns='urn:test:x'>{}</x></presence>",
            "<a/>".repeat(25_000)
        ),
        allocator,
    )
    .await?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}
