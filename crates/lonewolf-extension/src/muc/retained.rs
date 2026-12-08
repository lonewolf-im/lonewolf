// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{BuildError, Element, StanzaNamespace, StanzaRef};

use crate::delivery::DeliveryError;
use crate::detached::{self, EncodeError, Inherited};

/// A stanza element name would parse as a stanza, which a stored document cannot be.
const RETAINED_NAMESPACE: &str = "urn:lonewolf:muc:retained";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RetainError {
    TooLarge,
    BadRequest,
    Internal,
}

fn copy_children<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    mut keep: impl FnMut(&str, &str) -> bool,
    arena: &mut Arena<A>,
) -> Result<Vec<Element>, BuildError> {
    let mut children = Vec::new();
    for child in view.children()? {
        let child = child?;
        if keep(child.name(), child.namespace()) {
            children.push(child.clone_without_stream_in(arena)?);
        }
    }
    Ok(children)
}

fn internal<E>(_: E) -> RetainError {
    RetainError::Internal
}

/// Encodes the top-level children that `keep` accepts by name and namespace, or an empty string when it accepts none.
/// `keep` sees every child once, in order and in the client namespace, whatever namespace the stanza arrived in.
pub(super) async fn retain<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    keep: impl FnMut(&str, &str) -> bool,
    limit: NonZeroUsize,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<Arc<str>, RetainError> {
    let children = if view.namespace() == StanzaNamespace::Client {
        copy_children(view, keep, build)
    } else {
        let rescoped = view
            .rescope_in(StanzaNamespace::Client, scratch)
            .map_err(internal)?;
        let rescoped = rescoped.resolve(&*scratch).map_err(internal)?;
        copy_children(&rescoped, keep, build)
    }
    .map_err(internal)?;
    if children.is_empty() {
        return Ok(Arc::default());
    }
    let mut wrapper =
        Element::builder_in("retained", RETAINED_NAMESPACE, build).map_err(internal)?;
    for child in children {
        wrapper = wrapper.child(child).map_err(internal)?;
    }
    let wrapper = wrapper.build().map_err(internal)?;
    let root = wrapper.resolve(&*build).map_err(internal)?;
    let lang = view.lang().map_err(internal)?;
    detached::encode(
        &root,
        Inherited { lang, space: None },
        limit.get(),
        limit,
        scratch,
        |root| root.name() == "retained",
    )
    .await
    .map(Arc::from)
    .map_err(|error| match error {
        EncodeError::TooLarge { .. } => RetainError::TooLarge,
        EncodeError::InvalidSpace | EncodeError::InheritedSpace => RetainError::BadRequest,
        _ => RetainError::Internal,
    })
}

/// Parses a retained document with one poll: an in-memory parse never waits, and a source builds its stanzas synchronously.
pub(super) fn parse(
    xml: &str,
    limit: NonZeroUsize,
) -> Result<Option<Parsed<Element, GlobalChunkAllocator>>, DeliveryError> {
    if xml.is_empty() {
        return Ok(None);
    }
    let mut parse = pin!(detached::parse(xml, limit));
    match parse.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Ok(parsed)) => Ok(Some(parsed)),
        _ => Err(DeliveryError),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
    use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
    use lonewolf_xmpp::stanza::RoutedStanza;

    use super::retain;

    fn from_stream(namespace: &str, xml: &str) -> RoutedStanza<GlobalChunkAllocator> {
        futures_executor::block_on(async {
            let input = format!(
                "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='{namespace}'>{xml}"
            );
            let config = ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(4_096).unwrap(),
                arena: ArenaConfig::default(),
            };
            let mut parser = XmppParser::new(input.as_bytes(), config, GlobalChunkAllocator);
            assert!(matches!(
                parser.next_event().await.unwrap(),
                Some(StreamEvent::StreamStart { .. })
            ));
            let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await.unwrap() else {
                panic!("expected a stanza");
            };
            RoutedStanza::from_parsed(parsed)
        })
    }

    fn retained(stanza: &RoutedStanza<GlobalChunkAllocator>) -> String {
        let view = stanza.resolve().unwrap();
        let (mut build, mut scratch) = (
            Arena::try_new(ArenaConfig::default()).unwrap(),
            Arena::try_new(ArenaConfig::default()).unwrap(),
        );
        let limit = NonZeroUsize::new(4_096).unwrap();
        let keep = |_: &str, _: &str| true;
        let xml = futures_executor::block_on(retain(&view, keep, limit, &mut build, &mut scratch));
        xml.unwrap().to_string()
    }

    #[test]
    fn children_retained_from_a_stream_declare_no_stream_prefix() {
        let children = "<body>Hail</body><x:a><x:b/></x:a><active xmlns='http://jabber.org/protocol/chatstates'/>";
        for namespace in ["jabber:client", "jabber:server"] {
            let message = from_stream(
                namespace,
                &format!(
                    "<message from='a@b.example/c' to='room@conference.b.example' xmlns:x='urn:x'>{children}</message>"
                ),
            );
            let xml = retained(&message);
            assert!(!xml.contains("xmlns:stream"), "{xml}");
            assert!(xml.contains("<x:a xmlns:x=\"urn:x\""), "{xml}");
        }
    }
}
