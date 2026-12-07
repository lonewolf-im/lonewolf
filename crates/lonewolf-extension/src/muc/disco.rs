// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::{BuildError, Element, IqType, Stanza, StanzaRef, StanzaType};

use super::NAMESPACE;
use crate::delivery::DeliveryError;
use crate::discovery::{INFO_NAMESPACE, ITEMS_NAMESPACE, Identity, QueryKind, info_in, items_in};

const IDENTITY: Identity = Identity {
    category: "conference",
    kind: "text",
    name: None,
};
/// History copies keep the sender's `id`, which `muc#stable_id` promises.
const STABLE_ID: &str = "http://jabber.org/protocol/muc#stable_id";
const FEATURES: [&str; 4] = [INFO_NAMESPACE, ITEMS_NAMESPACE, NAMESPACE, STABLE_ID];
const ROOM_FEATURES: [&str; 8] = [
    NAMESPACE,
    STABLE_ID,
    "muc_temporary",
    "muc_open",
    "muc_semianonymous",
    "muc_unmoderated",
    "muc_unsecured",
    "muc_hidden",
];

/// Builds the result from the request's ID and addresses only, so the reply retains none of the request.
pub(super) fn service_reply<A: ChunkAllocator, R: ArenaRead>(
    request: &StanzaRef<'_, R>,
    kind: QueryKind,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let from = request.to()?.ok_or(DeliveryError)?.clone_in(arena)?;
    let to = request.from()?.ok_or(DeliveryError)?.clone_in(arena)?;
    let payload = service_answer(kind, arena)?;
    Ok(
        Stanza::builder_in(StanzaType::Iq(IqType::Result), request.namespace(), arena)
            .id(request.id()?)?
            .from(Some(from))?
            .to(Some(to))?
            .child(payload)?
            .build()?,
    )
}

/// Rooms are hidden from listings, so the items result is always empty.
fn service_answer<A: ChunkAllocator>(
    kind: QueryKind,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    match kind {
        QueryKind::Info => info_in(None, &[IDENTITY], &FEATURES, arena),
        QueryKind::Items => items_in(None, &[], arena),
    }
}

/// Rooms are temporary, open, unmoderated, semi-anonymous, hidden and unsecured, and never list items.
pub(super) fn room_answer<A: ChunkAllocator>(
    kind: QueryKind,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    match kind {
        QueryKind::Info => info_in(None, &[IDENTITY], &ROOM_FEATURES, arena),
        QueryKind::Items => items_in(None, &[], arena),
    }
}
