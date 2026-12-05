// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator, HandleError};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    BuildError, Element, StanzaErrorCondition, StanzaNamespace, StanzaRef,
};

use super::{NAMESPACE, USER_NAMESPACE, internal};
use crate::delivery::DeliveryError;
use crate::detached::{self, EncodeError, Inherited};

pub(super) const MAX_RETAINED_PRESENCE_BYTES: usize = 2_048;
const CEILING: NonZeroUsize = NonZeroUsize::new(MAX_RETAINED_PRESENCE_BYTES).unwrap();
/// A stanza element name would parse as a stanza, which a stored document cannot be.
const RETAINED_NAMESPACE: &str = "urn:lonewolf:muc:retained";
const MAX_STATUS_BYTES: usize = MAX_RETAINED_PRESENCE_BYTES;

pub(super) fn has_muc_element<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    Ok(view.child("x", NAMESPACE)?.is_some())
}

/// A nick needs at least one character that is not whitespace, a control character or an invisible format mark.
pub(super) fn is_visible(nick: &str) -> bool {
    nick.chars().any(|character| {
        !character.is_whitespace()
            && !character.is_control()
            && !matches!(
                character,
                '\u{ad}'
                    | '\u{200b}'..='\u{200f}'
                    | '\u{202a}'..='\u{202e}'
                    | '\u{2060}'..='\u{2064}'
                    | '\u{feff}'
            )
    })
}

/// The leaver's status text, dropped when it exceeds the retention bound.
pub(super) fn status_text<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
) -> Result<Option<Arc<str>>, HandleError> {
    let namespace = view.namespace().as_str();
    Ok(view
        .child("status", namespace)?
        .map(|status| status.text())
        .transpose()?
        .flatten()
        .filter(|text| text.len() <= MAX_STATUS_BYTES)
        .map(Arc::from))
}

fn copy_children<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    arena: &mut Arena<A>,
) -> Result<Vec<Element>, BuildError> {
    let mut children = Vec::new();
    for child in view.children()? {
        let child = child?;
        if child.namespace() != NAMESPACE && child.namespace() != USER_NAMESPACE {
            children.push(child.clone_in(arena)?);
        }
    }
    Ok(children)
}

/// Encodes the presence without its `muc` and `muc#user` children, or an empty string when nothing remains.
/// The server never retains client-supplied `muc#user` content, so no occupant can forge an item or status.
pub(super) async fn retain<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<Arc<str>, StanzaErrorCondition> {
    let children = if view.namespace() == StanzaNamespace::Client {
        copy_children(view, build)
    } else {
        let rescoped = view
            .rescope_in(StanzaNamespace::Client, scratch)
            .map_err(internal)?;
        let rescoped = rescoped.resolve(&*scratch).map_err(internal)?;
        copy_children(&rescoped, build)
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
        MAX_RETAINED_PRESENCE_BYTES,
        CEILING,
        scratch,
        |root| root.name() == "retained",
    )
    .await
    .map(Arc::from)
    .map_err(|error| match error {
        EncodeError::TooLarge { .. } => StanzaErrorCondition::NotAcceptable,
        EncodeError::InvalidSpace | EncodeError::InheritedSpace => StanzaErrorCondition::BadRequest,
        _ => StanzaErrorCondition::InternalServerError,
    })
}

/// Parses retained presence with one poll: an in-memory parse never waits, and a source builds its stanzas synchronously.
pub(super) fn parse(
    xml: &str,
) -> Result<Option<Parsed<Element, GlobalChunkAllocator>>, DeliveryError> {
    if xml.is_empty() {
        return Ok(None);
    }
    let mut parse = pin!(detached::parse(xml, CEILING));
    match parse.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Ok(parsed)) => Ok(Some(parsed)),
        _ => Err(DeliveryError),
    }
}

#[cfg(test)]
mod tests {
    use futures_executor::block_on;
    use lonewolf_util::arena::{Arena, ArenaConfig};
    use lonewolf_xmpp::stanza::{NodeRef, PresenceType, Stanza, StanzaType};

    use super::*;

    type Test = Arena<GlobalChunkAllocator>;

    fn presence_with(arena: &mut Test, children: &[(&str, &str, Option<&str>)]) -> Stanza {
        let children = children
            .iter()
            .map(|(name, namespace, text)| {
                let mut builder = Element::builder_in(name, namespace, arena).unwrap();
                if let Some(text) = text {
                    builder = builder.text(text).unwrap();
                }
                builder.build().unwrap()
            })
            .collect::<Vec<_>>();
        let mut stanza = Stanza::builder_in(
            StanzaType::Presence(PresenceType::Available),
            StanzaNamespace::Client,
            arena,
        );
        for child in children {
            stanza = stanza.child(child).unwrap();
        }
        stanza.build().unwrap()
    }

    fn retained(children: &[(&str, &str, Option<&str>)]) -> Result<Arc<str>, StanzaErrorCondition> {
        let mut arena: Test = Arena::try_new(ArenaConfig::default()).unwrap();
        let stanza = presence_with(&mut arena, children);
        let view = stanza.resolve(&arena).unwrap();
        let mut build: Test = Arena::try_new(ArenaConfig::default()).unwrap();
        let mut scratch: Test = Arena::try_new(ArenaConfig::default()).unwrap();
        block_on(retain(&view, &mut build, &mut scratch))
    }

    fn names(xml: &str) -> Vec<String> {
        let parsed = parse(xml).unwrap().unwrap();
        let root = parsed.value().resolve(parsed.arena()).unwrap();
        root.children()
            .unwrap()
            .map(|node| match node.unwrap() {
                NodeRef::Element(child) => format!("{}|{}", child.namespace(), child.name()),
                NodeRef::Text(_) => unreachable!(),
            })
            .collect()
    }

    #[test]
    fn client_muc_user_payload_is_stripped() {
        let xml = retained(&[
            ("show", "jabber:client", Some("away")),
            ("x", NAMESPACE, None),
            ("x", USER_NAMESPACE, None),
            ("status", "jabber:client", Some("brb")),
        ])
        .unwrap();
        assert_eq!(names(&xml), ["jabber:client|show", "jabber:client|status"]);
    }

    #[test]
    fn nothing_is_retained_without_other_children() {
        assert_eq!(&*retained(&[("x", NAMESPACE, None)]).unwrap(), "");
        assert!(parse("").unwrap().is_none());
    }

    #[test]
    fn retained_presence_is_bounded() {
        let long = "a".repeat(MAX_RETAINED_PRESENCE_BYTES);
        assert_eq!(
            retained(&[("status", "jabber:client", Some(&long))]).unwrap_err(),
            StanzaErrorCondition::NotAcceptable
        );
        let fits = "a".repeat(MAX_RETAINED_PRESENCE_BYTES / 2);
        assert!(retained(&[("status", "jabber:client", Some(&fits))]).is_ok());
    }

    #[test]
    fn nicks_need_a_visible_character() {
        assert!(is_visible("firstwitch"));
        assert!(is_visible(" a "));
        assert!(!is_visible(" "));
        assert!(!is_visible("\u{200b}\u{a0}"));
        assert!(!is_visible(""));
    }
}
