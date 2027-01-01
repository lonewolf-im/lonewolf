// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_runtime;
use lonewolf_xmpp::parser::{
    INGRESS_NAMESPACE_BINDINGS, MAX_NAMESPACE_BINDINGS, Parsed, STREAM_HEADER_NAMESPACE_BINDINGS,
};
use lonewolf_xmpp::stanza::{BuildError, Element, Stanza, StanzaNamespace, StanzaRef};

use crate::delivery::DeliveryError;
use crate::detached::{self, EncodeError, Inherited};

/// A stanza element name would parse as a stanza, which a stored document cannot be.
const RETAINED_NAMESPACE: &str = "urn:lonewolf:muc:retained";

/// Besides what a client may declare, a copy can declare the default namespace three times: on the stanza, on its child
/// and on a prefixed element inside that child.
const MAX_COPY_DECLARATIONS: usize =
    INGRESS_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS + 3;

const _: () = assert!(
    MAX_COPY_DECLARATIONS + STREAM_HEADER_NAMESPACE_BINDINGS <= MAX_NAMESPACE_BINDINGS,
    "the next hop must accept every copy"
);

/// The longest document that a task handles before it lets other tasks run.
pub(crate) const PAUSE_BYTES: usize = 8_192;

/// Lets other tasks run between two steps with a long document, because each can take milliseconds.
pub(crate) async fn pause(document_bytes: usize) {
    if document_bytes > PAUSE_BYTES {
        yield_to_runtime().await;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetainError {
    TooLarge,
    TooManyDeclarations,
    BadRequest,
    /// The copy has more attributes than an element can have, or exceeds another limit of a stanza.
    StanzaLimit,
    Internal,
}

impl From<DeliveryError> for RetainError {
    fn from(_: DeliveryError) -> Self {
        Self::Internal
    }
}

impl From<BuildError> for RetainError {
    fn from(error: BuildError) -> Self {
        if error.exceeds_stanza_limit() {
            Self::StanzaLimit
        } else {
            Self::Internal
        }
    }
}

/// Walks the ascending positions of the dropped children while the children are visited in order,
/// so each child costs one comparison however many children a message carries.
pub(crate) struct Skip<'a> {
    claims: &'a [usize],
    position: usize,
}

impl<'a> Skip<'a> {
    pub(crate) fn new(claims: &'a [usize]) -> Self {
        Self {
            claims,
            position: 0,
        }
    }

    pub(crate) fn keeps_next(&mut self) -> bool {
        let dropped = self.claims.first() == Some(&self.position);
        if dropped {
            self.claims = &self.claims[1..];
        }
        self.position += 1;
        !dropped
    }
}

/// Refuses the children as soon as the copies pass `limit`, before the rest is copied.
fn copy_children<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    mut keep: impl FnMut(&str, &str) -> bool,
    limit: usize,
    arena: &mut Arena<A>,
) -> Result<Vec<Element>, RetainError> {
    view.clone_children_without_stream_in(
        |child| keep(child.name(), child.namespace()),
        limit,
        arena,
    )?
    .ok_or(RetainError::TooLarge)
}

fn internal<E>(_: E) -> RetainError {
    RetainError::Internal
}

/// Returns the length of a stanza like `view` with `children`.
///
/// Refuses `children` that would make a stanza like `view` exceed a limit once it is written for another server.
/// Measures the copy rather than the stanza that arrived, because the next hop checks the copy.
/// What the room adds is left out, because it stands beside `children` and declares one namespace.
fn check_next_hop<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    children: &[Element],
    limit: usize,
    arena: &mut Arena<A>,
) -> Result<usize, RetainError> {
    let mut copy = Stanza::builder_in(view.stanza_type(), StanzaNamespace::Client, arena);
    for child in children {
        copy = copy.child(*child)?;
    }
    let copy = copy.build()?;
    let extent = copy
        .resolve(&*arena)
        .map_err(internal)?
        .written_extent_as(StanzaNamespace::Server, limit)
        .map_err(internal)?;
    if extent.len > limit {
        Err(RetainError::TooLarge)
    } else if extent.declarations > MAX_COPY_DECLARATIONS {
        Err(RetainError::TooManyDeclarations)
    } else {
        Ok(extent.len)
    }
}

/// Encodes the top-level children that `keep` accepts by name and namespace, or an empty string when it accepts none.
/// `keep` sees the children in order and in the client namespace, whatever namespace the stanza arrived in, until
/// the copies pass `limit`.
pub(crate) async fn retain<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    keep: impl FnMut(&str, &str) -> bool,
    limit: NonZeroUsize,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<String, RetainError> {
    let children = if view.namespace() == StanzaNamespace::Client {
        copy_children(view, keep, limit.get(), build)?
    } else {
        let rescoped = view.rescope_in(StanzaNamespace::Client, scratch)?;
        let rescoped = rescoped.resolve(&*scratch).map_err(internal)?;
        copy_children(&rescoped, keep, limit.get(), build)?
    };
    if children.is_empty() {
        return Ok(String::new());
    }
    pause(check_next_hop(view, &children, limit.get(), build)?).await;
    let mut wrapper = Element::builder_in("retained", RETAINED_NAMESPACE, build)?;
    for child in children {
        wrapper = wrapper.child(child)?;
    }
    let wrapper = wrapper.build()?;
    let root = wrapper.resolve(&*build).map_err(internal)?;
    let lang = view.lang().map_err(internal)?;
    let inherited = Inherited { lang, space: None };
    let refusal = |error| match error {
        EncodeError::TooLarge { .. } => RetainError::TooLarge,
        EncodeError::InvalidSpace | EncodeError::InheritedSpace => RetainError::BadRequest,
        EncodeError::TooManyAttributes => RetainError::StanzaLimit,
        EncodeError::Build(error) => error.into(),
        EncodeError::Internal => RetainError::Internal,
    };
    let document = detached::write(&root, inherited, limit.get(), Some(limit), scratch, None)
        .map_err(refusal)?;
    pause(document.len()).await;
    detached::prove(&document, Some(limit), |root| root.name() == "retained")
        .await
        .map_err(refusal)?;
    pause(document.len()).await;
    Ok(document)
}

/// Parses a retained document with one poll: an in-memory parse never waits, and a source builds its stanzas synchronously.
pub(crate) fn parse(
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
    use std::future::Future;
    use std::num::NonZeroUsize;
    use std::pin::pin;
    use std::task::{Context, Waker};

    use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
    use lonewolf_xmpp::stanza::RoutedStanza;

    use super::{RetainError, Skip, retain};
    use crate::tests::from_stream;

    const LIMIT: usize = 2_048;

    fn try_retained(
        stanza: &RoutedStanza<GlobalChunkAllocator>,
        keep: impl FnMut(&str, &str) -> bool,
    ) -> Result<String, RetainError> {
        let view = stanza.resolve().unwrap();
        let (mut build, mut scratch) = (
            Arena::try_new(ArenaConfig::default()).unwrap(),
            Arena::try_new(ArenaConfig::default()).unwrap(),
        );
        let limit = NonZeroUsize::new(LIMIT).unwrap();
        futures_executor::block_on(retain(&view, keep, limit, &mut build, &mut scratch))
    }

    fn message(namespace: &str, children: &str) -> RoutedStanza<GlobalChunkAllocator> {
        from_stream(
            namespace,
            &format!(
                "<message from='a@b.example/c' to='room@conference.b.example' xmlns:x='urn:x'>{children}</message>"
            ),
        )
    }

    #[test]
    fn children_retained_from_a_stream_declare_no_stream_prefix() {
        let children = "<body>Hail</body><x:a><x:b/></x:a><active xmlns='http://jabber.org/protocol/chatstates'/>";
        for namespace in ["jabber:client", "jabber:server"] {
            let xml = try_retained(&message(namespace, children), |_, _| true).unwrap();
            assert!(!xml.contains("xmlns:stream"), "{xml}");
            assert!(xml.contains("<x:a xmlns:x=\"urn:x\""), "{xml}");
        }
    }

    #[test]
    fn no_child_is_copied_after_the_limit() {
        let child = format!("<x:a>{}</x:a>", "t".repeat(500));
        for namespace in ["jabber:client", "jabber:server"] {
            let mut seen = 0;
            let result = try_retained(&message(namespace, &child.repeat(7)), |_, _| {
                seen += 1;
                true
            });
            assert_eq!(result, Err(RetainError::TooLarge));
            assert_eq!(seen, LIMIT / 500);
        }
    }

    #[test]
    fn a_long_document_lets_other_tasks_run_after_each_step() {
        for (text, polls) in [(8_000, 1), (8_200, 4)] {
            let stanza = message("jabber:client", &format!("<x:a>{}</x:a>", "t".repeat(text)));
            let view = stanza.resolve().unwrap();
            let mut build = Arena::try_new(ArenaConfig::default()).unwrap();
            let mut scratch = Arena::try_new(ArenaConfig::default()).unwrap();
            let limit = NonZeroUsize::new(16_384).unwrap();
            let mut document = pin!(retain(&view, |_, _| true, limit, &mut build, &mut scratch));
            let mut context = Context::from_waker(Waker::noop());
            let ready = (1..=4).find(|_| document.as_mut().poll(&mut context).is_ready());
            assert_eq!(ready, Some(polls));
        }
    }

    #[test]
    fn a_copy_as_long_as_the_limit_is_kept() {
        let children = |text: usize| format!("<x:a><x:b/></x:a><x:a>{}</x:a>", "t".repeat(text));
        for namespace in ["jabber:client", "jabber:server"] {
            let retained = |text| try_retained(&message(namespace, &children(text)), |_, _| true);
            let text = LIMIT - retained(1).unwrap().len() + 1;
            assert_eq!(retained(text).unwrap().len(), LIMIT);
            assert_eq!(retained(text + 1), Err(RetainError::TooLarge));
        }
    }

    #[test]
    fn skipping_claimed_children_is_linear() {
        let claims = [0, 3, 4, 99_999];
        let mut skip = Skip::new(&claims);
        let kept: Vec<usize> = (0..100_000).filter(|_| skip.keeps_next()).collect();
        assert_eq!(kept.len(), 100_000 - claims.len());
        assert!(kept.iter().all(|position| !claims.contains(position)));
        assert!(skip.claims.is_empty(), "every claim was consumed once");
    }
}
