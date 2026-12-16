// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator, HandleError};
use lonewolf_xmpp::parser::{INGRESS_NAMESPACE_BINDINGS, Parsed};
use lonewolf_xmpp::stanza::{
    Element, NodeRef, PresenceType, Stanza, StanzaErrorCondition, StanzaNamespace, StanzaRef,
    StanzaType,
};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::retained::{self, RetainError};
use super::room::{HistoryRequest, RoomSecret};
use super::{NAMESPACE, USER_NAMESPACE, internal};
use crate::delivery::DeliveryError;

pub(super) const MAX_RETAINED_PRESENCE_BYTES: usize = 2_048;
const CEILING: NonZeroUsize = NonZeroUsize::new(MAX_RETAINED_PRESENCE_BYTES).unwrap();
const MAX_STATUS_BYTES: usize = MAX_RETAINED_PRESENCE_BYTES;

pub(super) fn has_muc_element<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    Ok(view.child("x", NAMESPACE)?.is_some())
}

/// The limits of the join's `<history/>`. A limit that does not parse counts as absent, so it never refuses the join.
pub(super) fn history_request<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
) -> Result<HistoryRequest, HandleError> {
    let Some(muc) = view.child("x", NAMESPACE)? else {
        return Ok(HistoryRequest::default());
    };
    let Some(history) = muc.child("history", NAMESPACE)? else {
        return Ok(HistoryRequest::default());
    };
    let number = |name| -> Result<Option<u32>, HandleError> {
        Ok(history
            .attribute(name, "")?
            .and_then(|value| value.parse().ok()))
    };
    let since = history.attribute("since", "")?.and_then(timestamp);
    Ok(HistoryRequest {
        maxchars: number("maxchars")?,
        maxstanzas: number("maxstanzas")?,
        seconds: number("seconds")?,
        since,
    })
}

/// The `<password/>` of the join's `muc` element. None when there is none, more than one, one with child elements, or
/// one longer than a room password may be, so no protected room admits the join.
pub(super) fn password<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
) -> Result<Option<RoomSecret>, HandleError> {
    let Some(muc) = view.child("x", NAMESPACE)? else {
        return Ok(None);
    };
    let mut password = None;
    for node in muc.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if child.name() != "password" || child.namespace() != NAMESPACE {
            continue;
        }
        if password.is_some() {
            return Ok(None);
        }
        password = match child.text()? {
            Some(text) => Some(text),
            None if child.children()?.next().is_none() => Some(""),
            None => return Ok(None),
        };
    }
    Ok(password.and_then(RoomSecret::new))
}

/// Whether the join's `muc` element has a `<password/>`, including one that [`password`] refuses.
pub(super) fn carries_password<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    let Some(muc) = view.child("x", NAMESPACE)? else {
        return Ok(false);
    };
    Ok(muc.child("password", NAMESPACE)?.is_some())
}

/// None for a malformed timestamp or a time the platform clock cannot hold.
pub(super) fn timestamp(value: &str) -> Option<SystemTime> {
    let time = OffsetDateTime::parse(value, &Rfc3339).ok()?;
    let seconds = time.unix_timestamp();
    let whole = match u64::try_from(seconds) {
        Ok(after) => UNIX_EPOCH.checked_add(Duration::from_secs(after)),
        Err(_) => UNIX_EPOCH.checked_sub(Duration::from_secs(seconds.unsigned_abs())),
    };
    whole?.checked_add(Duration::from_nanos(time.nanosecond().into()))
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

fn condition(error: RetainError) -> StanzaErrorCondition {
    match error {
        RetainError::TooLarge => StanzaErrorCondition::NotAcceptable,
        RetainError::BadRequest => StanzaErrorCondition::BadRequest,
        RetainError::Internal => StanzaErrorCondition::InternalServerError,
    }
}

/// Whether a presence with `children` is within the limits once it is written for another server.
/// Measures the copy rather than the stanza that arrived, because the next hop checks the copy.
fn fits_next_hop<A: ChunkAllocator>(
    children: &[Element],
    arena: &mut Arena<A>,
) -> Result<bool, StanzaErrorCondition> {
    let kind = StanzaType::Presence(PresenceType::Available);
    let mut copy = Stanza::builder_in(kind, StanzaNamespace::Client, arena);
    for child in children {
        copy = copy.child(*child).map_err(internal)?;
    }
    let copy = copy.build().map_err(internal)?;
    let extent = copy
        .resolve(&*arena)
        .map_err(internal)?
        .written_extent_as(StanzaNamespace::Server, MAX_RETAINED_PRESENCE_BYTES)
        .map_err(internal)?;
    Ok(extent.len <= MAX_RETAINED_PRESENCE_BYTES
        && extent.declarations <= INGRESS_NAMESPACE_BINDINGS)
}

/// Encodes the presence without its `muc` and `muc#user` children, or an empty string when nothing remains.
/// The server never retains client-supplied `muc#user` content, so no occupant can forge an item or status.
pub(super) async fn retain<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<Arc<str>, StanzaErrorCondition> {
    // A presence from another server is rescoped whole into `scratch`, password included.
    if carries_password(view).map_err(internal)? {
        scratch.wipe_on_release();
    }
    let keep = |_: &str, namespace: &str| namespace != NAMESPACE && namespace != USER_NAMESPACE;
    let children = retained::kept_children(view, keep, build, scratch).map_err(condition)?;
    if !fits_next_hop(&children, build)? {
        return Err(StanzaErrorCondition::NotAcceptable);
    }
    retained::encode(view, children, CEILING, build, scratch)
        .await
        .map_err(condition)
}

pub(super) fn parse(
    xml: &str,
) -> Result<Option<Parsed<Element, GlobalChunkAllocator>>, DeliveryError> {
    retained::parse(xml, CEILING)
}

#[cfg(test)]
mod tests {
    use futures_executor::block_on;
    use lonewolf_util::arena::{Arena, ArenaConfig};
    use lonewolf_xmpp::stanza::{NodeRef, PresenceType, Stanza, StanzaNamespace, StanzaType};

    use super::*;
    use crate::muc::tests::support::{El, el, stanza};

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
    fn join_password_is_read_from_the_muc_element_only() {
        let password = |children: Vec<El>| {
            let join = stanza(
                StanzaType::Presence(PresenceType::Available),
                "alice@localhost/desk",
                "room@conference.localhost/alice",
                None,
                &children,
            );
            super::password(&join.resolve().unwrap())
                .unwrap()
                .map(|secret| secret.as_str().to_owned())
        };
        let muc =
            |children: Vec<El>| vec![children.into_iter().fold(el("x", NAMESPACE), El::child)];
        let given = |text: &str| el("password", NAMESPACE).text(text);

        for (children, expected) in [
            (Vec::new(), None),
            (muc(Vec::new()), None),
            (muc(vec![given("cauldronburn")]), Some("cauldronburn")),
            (muc(vec![given("a&b <c>")]), Some("a&b <c>")),
            (muc(vec![el("password", NAMESPACE)]), Some("")),
            (
                muc(vec![el("history", NAMESPACE), given("cauldronburn")]),
                Some("cauldronburn"),
            ),
            (muc(vec![given(&"a".repeat(4_096))]), None),
            (muc(vec![given("a"), given("a")]), None),
            (
                muc(vec![
                    el("password", NAMESPACE).child(el("b", "urn:example")),
                ]),
                None,
            ),
            (
                muc(vec![el("password", USER_NAMESPACE).text("cauldronburn")]),
                None,
            ),
            (vec![given("cauldronburn")], None),
        ] {
            assert_eq!(password(children).as_deref(), expected);
        }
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
