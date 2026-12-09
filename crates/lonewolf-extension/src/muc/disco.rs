// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, Element, IqType, Stanza, StanzaRef, StanzaType, escaped_len,
};

use super::NAMESPACE;
use super::form::room_information;
use super::room::{Listing, RoomInfo, Whois};
use crate::delivery::DeliveryError;
use crate::discovery::{
    INFO_NAMESPACE, ITEMS_NAMESPACE, Identity, QueryKind, info_in, item_in, items_in,
};

const IDENTITY: Identity = Identity {
    category: "conference",
    kind: "text",
    name: None,
};
/// History copies keep the sender's `id`, which `muc#stable_id` promises.
const STABLE_ID: &str = "http://jabber.org/protocol/muc#stable_id";
const FEATURES: [&str; 4] = [INFO_NAMESPACE, ITEMS_NAMESPACE, NAMESPACE, STABLE_ID];

/// The size of an unpaged room list reply: the stanza size every peer must accept, and the smallest stanza limit
/// this server allows.
pub(super) const MAX_ROOM_LIST_REPLY_BYTES: usize = 10_000;
/// `<iq xmlns='jabber:client' type='result' id='' from='' to=''>`, the `disco#items` query start tag and
/// `</query></iq>`. `jabber:server` has the same length.
const ENVELOPE_SYNTAX_BYTES: usize = 127;
/// `<item jid=''/>`.
const ITEM_SYNTAX_BYTES: usize = 14;
/// ` name=''`.
const NAME_SYNTAX_BYTES: usize = 8;

/// The written length of the reply without items.
pub(super) fn reply_envelope_len(id: Option<&str>, service: &str, requester: &str) -> usize {
    ENVELOPE_SYNTAX_BYTES
        + escaped_len(id.unwrap_or_default(), true)
        + escaped_len(service, true)
        + escaped_len(requester, true)
}

/// The bytes one `<item/>` adds to the reply.
pub(super) fn room_item_len(room: &str, service: &str, name: Option<&str>) -> usize {
    ITEM_SYNTAX_BYTES
        + escaped_len(room, true)
        + '@'.len_utf8()
        + escaped_len(service, true)
        + name.map_or(0, |name| NAME_SYNTAX_BYTES + escaped_len(name, true))
}

/// Builds the result from the request's ID and addresses only, so the reply retains none of the request.
pub(super) fn service_reply<A: ChunkAllocator, R: ArenaRead>(
    request: &StanzaRef<'_, R>,
    kind: QueryKind,
    listing: &Listing,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let service = request.to()?.ok_or(DeliveryError)?;
    let requester = request.from()?.ok_or(DeliveryError)?;
    let id = request.id()?;
    let payload = match kind {
        QueryKind::Info => info_in(None, &[IDENTITY], &FEATURES, arena)?,
        QueryKind::Items => {
            let envelope = reply_envelope_len(id, service.as_str(), requester.as_str());
            room_list(service.as_str(), envelope, listing, arena)?
        }
    };
    let from = service.clone_in(arena)?;
    let to = requester.clone_in(arena)?;
    Ok(
        Stanza::builder_in(StanzaType::Iq(IqType::Result), request.namespace(), arena)
            .id(id)?
            .from(Some(from))?
            .to(Some(to))?
            .child(payload)?
            .build()?,
    )
}

/// Adds rooms in list order while the reply stays within `MAX_ROOM_LIST_REPLY_BYTES`, and stops at the first room
/// that does not fit.
fn room_list<A: ChunkAllocator>(
    service: &str,
    envelope: usize,
    listing: &Listing,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut items = Vec::new();
    let mut jid = String::new();
    listing.read(|rooms| {
        let mut length = envelope;
        for (room, name) in rooms.after(None) {
            length += room_item_len(room, service, name);
            if length > MAX_ROOM_LIST_REPLY_BYTES {
                break;
            }
            jid.clear();
            jid.push_str(room);
            jid.push('@');
            jid.push_str(service);
            items.push(item_in(&jid, None, name, arena)?);
        }
        Ok::<_, BuildError>(())
    })?;
    items_in(None, &items, arena)
}

/// Rooms are always open and unmoderated, so those features never change.
pub(super) fn room_info<A: ChunkAllocator>(
    info: &RoomInfo,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let mut identity = Element::builder_in("identity", INFO_NAMESPACE, arena)?
        .attribute("category", "", IDENTITY.category)?
        .attribute("type", "", IDENTITY.kind)?;
    if !info.name.is_empty() {
        identity = identity.attribute("name", "", &info.name)?;
    }
    let identity = identity.build()?;
    let listing = if info.public {
        "muc_public"
    } else {
        "muc_hidden"
    };
    let security = if info.password_protected {
        "muc_passwordprotected"
    } else {
        "muc_unsecured"
    };
    let anonymity = match info.whois {
        Whois::Moderators => "muc_semianonymous",
        Whois::Anyone => "muc_nonanonymous",
    };
    let lifetime = if info.persistent {
        "muc_persistent"
    } else {
        "muc_temporary"
    };
    let features = [
        NAMESPACE,
        STABLE_ID,
        listing,
        lifetime,
        security,
        anonymity,
        "muc_open",
        "muc_unmoderated",
    ];
    let mut children = Vec::with_capacity(features.len() + 2);
    children.push(identity);
    for feature in features {
        children.push(
            Element::builder_in("feature", INFO_NAMESPACE, arena)?
                .attribute("var", "", feature)?
                .build()?,
        );
    }
    children.push(room_information(info, arena)?);
    let mut query = Element::builder_in("query", INFO_NAMESPACE, arena)?;
    for child in children {
        query = query.child(child)?;
    }
    Ok(query.build()?)
}

/// Rooms never list items.
pub(super) fn room_items<A: ChunkAllocator>(arena: &mut Arena<A>) -> Result<Element, BuildError> {
    items_in(None, &[], arena)
}
