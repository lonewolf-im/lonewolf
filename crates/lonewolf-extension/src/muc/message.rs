// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::SystemTime;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::parser::{INGRESS_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};
use lonewolf_xmpp::stanza::data_form::{self, FormError, form_type};
use lonewolf_xmpp::stanza::{BuildError, CLIENT_NAMESPACE, ElementRef, RoutedStanza, StanzaRef};

use super::USER_NAMESPACE;
use super::options::MAX_MESSAGE_BYTES;
use super::presence::timestamp;
use super::render;
use super::retained::{self, RetainError};
use super::room::{HistoryCopy, MAX_HISTORY_BYTES};
use crate::delivery::DeliveryError;

const MESSAGE_BYTES_PER_ELEMENT: usize = 32;
const COPY_FIXED_BYTES: usize = 16 * 1024;
const COPY_BYTES_PER_ELEMENT: usize = 384;
/// The most bytes the stored subject may take as a retained document.
pub(super) const MAX_SUBJECT_BYTES: usize = 2_048;
pub(super) const SUBJECT_CEILING: NonZeroUsize = NonZeroUsize::new(MAX_SUBJECT_BYTES).unwrap();
/// A history copy may take all that a room keeps, not only the message limit, because copying repeats the declarations
/// in scope on every top-level child, so a copy can outgrow a message that the room accepts.
pub(super) const HISTORY_CEILING: NonZeroUsize = NonZeroUsize::new(MAX_HISTORY_BYTES).unwrap();
pub(super) const DELAY_NAMESPACE: &str = "urn:xmpp:delay";

// A queued copy and its history copy must fit a room's queue budget.
const _: () = assert!(copy_cap(MAX_MESSAGE_BYTES) + HISTORY_CEILING.get() < 1 << 20);

/// The most storage the arena of a queued groupchat may reserve.
pub(super) const fn copy_cap(max: usize) -> usize {
    COPY_FIXED_BYTES + max / MESSAGE_BYTES_PER_ELEMENT * COPY_BYTES_PER_ELEMENT
}

/// A groupchat changes the subject only with a `<subject/>` and neither a `<body/>` nor a `<thread/>`.
pub(super) fn changes_subject<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    let namespace = view.namespace().as_str();
    Ok(view.child("subject", namespace)?.is_some()
        && view.child("body", namespace)?.is_none()
        && view.child("thread", namespace)?.is_none())
}

pub(super) fn has_body<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    Ok(view.child("body", view.namespace().as_str())?.is_some())
}

/// The first submitted form of type `wanted` in a message, None when it has none.
pub(super) fn submitted_form<'a, R: ArenaRead>(
    message: &StanzaRef<'a, R>,
    wanted: &str,
) -> Result<Option<ElementRef<'a, R>>, HandleError> {
    for child in message.children()? {
        let form = child?;
        if form.name() != "x"
            || form.namespace() != data_form::NAMESPACE
            || form.attribute("type", "")? != Some("submit")
        {
            continue;
        }
        match form_type(&form) {
            Ok(Some(named)) if named == wanted => return Ok(Some(form)),
            Ok(_) | Err(FormError::Malformed) => {}
            Err(FormError::Access(error)) => return Err(error),
        }
    }
    Ok(None)
}

/// Encodes every `<subject/>` child, with its language, as the document the room stores.
pub(super) async fn retain_subject<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<Arc<str>, RetainError> {
    let keep = |name: &str, namespace: &str| name == "subject" && namespace == CLIENT_NAMESPACE;
    retained::retain(view, keep, SUBJECT_CEILING, build, scratch).await
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum CopyRefusal {
    TooLarge,
    Unavailable,
    Internal,
}

impl From<BuildError> for CopyRefusal {
    fn from(error: BuildError) -> Self {
        match error {
            BuildError::Allocation(_) => Self::Unavailable,
            _ => Self::Internal,
        }
    }
}

impl From<HandleError> for CopyRefusal {
    fn from(_: HandleError) -> Self {
        Self::Internal
    }
}

/// Refuses a message that is longer than `max` bytes, has more than one element per 32 bytes of `max`,
/// or declares more namespaces than a client may send once the next hop adds its stream header.
pub(super) fn check_limits<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    max: usize,
) -> Result<(), CopyRefusal> {
    let extent = view
        .written_extent_as(view.namespace(), max)
        .map_err(|_| CopyRefusal::Internal)?;
    if extent.len > max
        || extent.declarations + STREAM_HEADER_NAMESPACE_BINDINGS > INGRESS_NAMESPACE_BINDINGS
        || !view.has_at_most_descendant_elements(max / MESSAGE_BYTES_PER_ELEMENT)?
    {
        return Err(CopyRefusal::TooLarge);
    }
    Ok(())
}

/// Copies a groupchat into `arena` so that what a queue keeps alive follows the message, not the
/// buffer it arrived in. Refuses a message beyond the limits that `check_limits` applies.
pub(super) fn groupchat_copy<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    max: usize,
    mut arena: Arena<A>,
) -> Result<RoutedStanza<A>, CopyRefusal> {
    check_limits(view, max)?;
    let copy = view.compact_in(&mut arena)?;
    let copy = RoutedStanza::from_parts(copy, arena).settled();
    if copy.reserved_bytes() > copy_cap(max) {
        return Err(CopyRefusal::TooLarge);
    }
    Ok(copy)
}

/// Top-level children that claim the room or its service vouched for a message, with the attribute that names the claimant.
const CLAIMS: [(&str, &str, &str); 3] = [
    ("delay", DELAY_NAMESPACE, "from"),
    ("x", "jabber:x:delay", "from"),
    ("stanza-id", "urn:xmpp:sid:0", "by"),
];

/// Compares after normalization, because clients normalize an address back to the room whatever its spelling.
/// A claim that is not an address carries nothing legitimate, so it counts as naming the room.
fn names_room<A: ChunkAllocator>(
    value: &str,
    room: &str,
    scratch: &mut Arena<A>,
) -> Result<bool, DeliveryError> {
    let jid = match Jid::parse_in(value, scratch) {
        Ok(jid) => jid,
        Err(JidError::AllocationFailed(_) | JidError::AccessFailed(_)) => {
            return Err(DeliveryError);
        }
        Err(_) => return Ok(true),
    };
    let jid = jid.resolve(scratch)?;
    let (local, domain) = room
        .split_once('@')
        .map_or((None, room), |(local, domain)| (Some(local), domain));
    Ok(jid.domainpart() == domain && (jid.localpart().is_none() || jid.localpart() == local))
}

/// The positions of the top-level children that a reflected message must not carry:
/// `muc#user` content and claims that the room or its service stamped the message.
pub(super) fn room_claims<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    room: &str,
    scratch_arena: impl Fn() -> Result<Arena<A>, DeliveryError>,
) -> Result<Vec<usize>, DeliveryError> {
    let mut claims = Vec::new();
    let mut scratch = None;
    for (index, child) in view.children()?.enumerate() {
        let child = child?;
        if child.namespace() == USER_NAMESPACE {
            claims.push(index);
            continue;
        }
        let Some((_, _, attribute)) = CLAIMS
            .iter()
            .find(|(name, namespace, _)| child.name() == *name && child.namespace() == *namespace)
        else {
            continue;
        };
        let Some(value) = child
            .attribute(attribute, "")?
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let scratch = match &mut scratch {
            Some(scratch) => scratch,
            None => scratch.insert(scratch_arena()?),
        };
        if names_room(value, room, scratch)? {
            claims.push(index);
        }
    }
    Ok(claims)
}

/// Walks the ascending positions of the dropped children while the children are visited in order,
/// so each child costs one comparison however many children a message carries.
pub(super) struct Skip<'a> {
    claims: &'a [usize],
    position: usize,
}

impl<'a> Skip<'a> {
    pub(super) fn new(claims: &'a [usize]) -> Self {
        Self {
            claims,
            position: 0,
        }
    }

    pub(super) fn keeps_next(&mut self) -> bool {
        let dropped = self.claims.first() == Some(&self.position);
        if dropped {
            self.claims = &self.claims[1..];
        }
        self.position += 1;
        !dropped
    }
}

fn is_delay(name: &str, namespace: &str) -> bool {
    name == "delay" && namespace == DELAY_NAMESPACE
}

/// The time in the one `<delay/>` that a reflection keeps. None when it keeps none or several, or when the time cannot
/// be read or written back.
fn carried_time<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    claims: &[usize],
) -> Result<Option<SystemTime>, HandleError> {
    let mut skip = Skip::new(claims);
    let mut stamp = None;
    for child in view.children()? {
        let child = child?;
        if !skip.keeps_next() || !is_delay(child.name(), child.namespace()) {
            continue;
        }
        if stamp.is_some() {
            return Ok(None);
        }
        stamp = Some(child.attribute("stamp", "")?);
    }
    Ok(stamp
        .flatten()
        .and_then(timestamp)
        .filter(|&time| render::stamp(time, &mut [0; render::STAMP_BYTES]).is_ok()))
}

/// Keeps the children that a reflection keeps, without any `<delay/>`, because a history copy carries only the room's.
/// `room` is the room's bare JID.
pub(super) async fn history_copy<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    room: &str,
    id: Option<&str>,
    arena: impl Fn() -> Result<Arena<A>, DeliveryError>,
) -> Result<HistoryCopy, DeliveryError> {
    let claims = room_claims(view, room, &arena)?;
    let mut skip = Skip::new(&claims);
    let keep = |name: &str, namespace: &str| skip.keeps_next() && !is_delay(name, namespace);
    let (mut build, mut scratch) = (arena()?, arena()?);
    let xml = retained::retain(view, keep, HISTORY_CEILING, &mut build, &mut scratch)
        .await
        .map_err(|_| DeliveryError)?;
    let chars = render::history_chars(room, id, &xml, &mut scratch)?;
    Ok(HistoryCopy {
        xml,
        chars,
        carried: carried_time(view, &claims)?,
    })
}

#[cfg(test)]
mod tests {
    use super::Skip;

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
