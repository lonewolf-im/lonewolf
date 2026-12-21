// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::rsm::{self, Page, Position, Reply};
use lonewolf_xmpp::stanza::{
    BuildError, Element, IqType, Stanza, StanzaErrorCondition, StanzaRef, StanzaType, escaped_len,
};

use super::NAMESPACE;
use super::form::room_information;
use super::register::{self, REGISTER_FORM_TYPE};
use super::room::{ListedRooms, Listing, RoomInfo, Whois};
use crate::delivery::DeliveryError;
use crate::discovery::{
    INFO_NAMESPACE, ITEMS_NAMESPACE, Identity, info_in, item_in, items_in, items_with_set_in,
};

const IDENTITY: Identity = Identity {
    category: "conference",
    kind: "text",
    name: None,
};
/// The node that a user asks a room for their own reserved nickname.
pub(super) const RESERVED_NICK_NODE: &str = "x-roomuser-item";
/// XEP-0045 requires a room without this node to answer `feature-not-implemented`.
pub(super) const TRAFFIC_NODE: &str = "http://jabber.org/protocol/muc#traffic";
/// History copies keep the sender's `id`, which `muc#stable_id` promises.
const STABLE_ID: &str = "http://jabber.org/protocol/muc#stable_id";
/// XEP-0410 asks for this feature on each room that answers a session pinging its own occupant.
const SELF_PING: &str = "http://jabber.org/protocol/muc#self-ping-optimization";
const FEATURES: [&str; 5] = [
    INFO_NAMESPACE,
    ITEMS_NAMESPACE,
    NAMESPACE,
    STABLE_ID,
    rsm::NAMESPACE,
];

/// The size of an unpaged room list reply: the stanza size every peer must accept, and the smallest stanza limit
/// this server allows.
pub(super) const MAX_ROOM_LIST_REPLY_BYTES: usize = 10_000;
pub(super) const MAX_ROOMS_PER_PAGE: usize = 256;
/// `<iq xmlns='jabber:client' type='result' id='' from='' to=''>`, the `disco#items` query start tag and
/// `</query></iq>`. `jabber:server` has the same length.
const ENVELOPE_SYNTAX_BYTES: usize = 127;
/// `<item jid=''/>`.
const ITEM_SYNTAX_BYTES: usize = 14;
/// ` name=''`.
const NAME_SYNTAX_BYTES: usize = 8;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ServiceQuery<'a> {
    Info,
    /// `None` when the request has no `<set/>`.
    Items(Option<rsm::Request<'a>>),
}

/// Refuses a UID longer than `max_uid`, which no entry of the list can match.
pub(super) fn check_paging(
    paging: &rsm::Request<'_>,
    max_uid: usize,
) -> Result<(), StanzaErrorCondition> {
    match paging.position {
        Position::After(uid) | Position::Before(uid) if uid.len() > max_uid => {
            Err(StanzaErrorCondition::ItemNotFound)
        }
        _ => Ok(()),
    }
}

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
    query: ServiceQuery<'_>,
    listing: &Listing,
    arena: &mut Arena<A>,
) -> Result<Stanza, DeliveryError> {
    let service = request.to()?.ok_or(DeliveryError)?;
    let requester = request.from()?.ok_or(DeliveryError)?;
    let id = request.id()?;
    let payload = match query {
        ServiceQuery::Info => info_in(None, &[IDENTITY], &FEATURES, arena)?,
        ServiceQuery::Items(paging) => {
            let envelope = reply_envelope_len(id, service.as_str(), requester.as_str());
            let bounds = PageBounds {
                service: service.as_str(),
                budget: MAX_ROOM_LIST_REPLY_BYTES.saturating_sub(envelope),
                limit: paging
                    .and_then(|paging| paging.max)
                    .map_or(MAX_ROOMS_PER_PAGE, |max| {
                        usize::try_from(max)
                            .map_or(MAX_ROOMS_PER_PAGE, |max| max.min(MAX_ROOMS_PER_PAGE))
                    }),
            };
            listing.read(|rooms| room_page(&bounds, paging, rooms, arena))?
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

struct PageBounds<'a> {
    service: &'a str,
    /// The bytes left for items and the `<set/>` once the rest of the reply is counted.
    budget: usize,
    limit: usize,
}

/// Selects the page from one read of the list, so its rooms, position and count belong to one moment.
fn room_page<A: ChunkAllocator>(
    bounds: &PageBounds<'_>,
    paging: Option<rsm::Request<'_>>,
    rooms: ListedRooms<'_>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let count = rooms.len();
    if count == 0 {
        return items_in(None, &[], arena);
    }
    let position = paging.map_or(Position::Start, |paging| paging.position);
    let mut items = Vec::new();
    let ends = match position {
        Position::Start => walk(bounds, count, rooms.after(None), false, &mut items, arena)?,
        Position::After(uid) => walk(
            bounds,
            count,
            rooms.after(Some(uid)),
            false,
            &mut items,
            arena,
        )?,
        Position::Index(index) => match usize::try_from(index) {
            Ok(index) if index < count => walk(
                bounds,
                count,
                rooms.starting_at(index),
                false,
                &mut items,
                arena,
            )?,
            _ => None,
        },
        Position::End => walk(bounds, count, rooms.before(None), true, &mut items, arena)?,
        Position::Before(uid) => walk(
            bounds,
            count,
            rooms.before(Some(uid)),
            true,
            &mut items,
            arena,
        )?,
    };
    let Some((first, last)) = ends else {
        let set = Reply {
            page: None,
            count: Some(count),
        };
        if set.written_len() > bounds.budget {
            return items_in(None, &[], arena);
        }
        let set = set.build_in(arena)?;
        return items_with_set_in(None, &[], Some(set), arena);
    };
    if paging.is_none() && items.len() == count {
        return items_in(None, &items, arena);
    }
    let index = match position {
        Position::Index(index) => usize::try_from(index).unwrap_or(usize::MAX),
        _ if rooms.after(Some(last)).next().is_none() => count - items.len(),
        _ => rooms.rank(first),
    };
    let set = Reply {
        page: Some(Page {
            first,
            index: Some(index),
            last,
        }),
        count: Some(count),
    }
    .build_in(arena)?;
    items_with_set_in(None, &items, Some(set), arena)
}

/// Takes rooms in walk order while the page holds fewer than `limit` rooms and its items and the largest `<set/>` it
/// can carry fit the budget. Stops at the first room that does not fit, so a page never skips a room.
///
/// Returns the first and last room of the page in list order, and leaves `items` in list order.
fn walk<'a, A: ChunkAllocator>(
    bounds: &PageBounds<'_>,
    count: usize,
    rooms: impl Iterator<Item = (&'a str, Option<&'a str>)>,
    backward: bool,
    items: &mut Vec<Element>,
    arena: &mut Arena<A>,
) -> Result<Option<(&'a str, &'a str)>, BuildError> {
    let mut jid = String::new();
    let mut used = 0;
    let mut ends = None;
    for (room, name) in rooms.take(bounds.limit) {
        let (start, _) = ends.unwrap_or((room, room));
        let page = if backward {
            (room, start)
        } else {
            (start, room)
        };
        let item_len = room_item_len(room, bounds.service, name);
        if used + item_len + set_reserve(page, count) > bounds.budget {
            break;
        }
        used += item_len;
        ends = Some((start, room));
        jid.clear();
        jid.push_str(room);
        jid.push('@');
        jid.push_str(bounds.service);
        items.push(item_in(&jid, None, name, arena)?);
    }
    if backward {
        items.reverse();
    }
    Ok(ends.map(|(start, end)| if backward { (end, start) } else { (start, end) }))
}

/// The written length of the largest `<set/>` that a page from `first` to `last` can carry in a list of `count` rooms.
fn set_reserve((first, last): (&str, &str), count: usize) -> usize {
    Reply {
        page: Some(Page {
            first,
            index: Some(count - 1),
            last,
        }),
        count: Some(count),
    }
    .written_len()
}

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
    let moderation = if info.moderated {
        "muc_moderated"
    } else {
        "muc_unmoderated"
    };
    let admission = if info.membersonly {
        "muc_membersonly"
    } else {
        "muc_open"
    };
    let features = [
        NAMESPACE,
        REGISTER_FORM_TYPE,
        SELF_PING,
        STABLE_ID,
        rsm::NAMESPACE,
        register::NAMESPACE,
        listing,
        lifetime,
        security,
        anonymity,
        admission,
        moderation,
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

/// The reserved nickname of the user who asks, or an empty `<query/>` when they have none.
pub(super) fn reserved_nick<A: ChunkAllocator>(
    nick: Option<&str>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let identity = nick
        .map(|nick| {
            Element::builder_in("identity", INFO_NAMESPACE, arena)?
                .attribute("category", "", IDENTITY.category)?
                .attribute("type", "", IDENTITY.kind)?
                .attribute("name", "", nick)?
                .build()
        })
        .transpose()?;
    let mut query = Element::builder_in("query", INFO_NAMESPACE, arena)?.attribute(
        "node",
        "",
        RESERVED_NICK_NODE,
    )?;
    if let Some(identity) = identity {
        query = query.child(identity)?;
    }
    query.build()
}

/// Rooms never list items.
pub(super) fn room_items<A: ChunkAllocator>(arena: &mut Arena<A>) -> Result<Element, BuildError> {
    items_in(None, &[], arena)
}
