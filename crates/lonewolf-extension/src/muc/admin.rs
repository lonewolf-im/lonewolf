// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{Jid, JidError, MAX_PART_LEN, normalize_resourcepart};
use lonewolf_xmpp::stanza::rsm::{self, Position};
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition, escaped_len};

use super::ADMIN_NAMESPACE;
use super::disco::check_paging;
use super::owner::reason;
use super::presence::is_visible;
use super::render::{affiliation_text, role_text};
use super::room::{
    Affiliation, AffiliationItem, MAX_RESERVED_NICK_BYTES, Member, PagePosition, PageRequest, Role,
    RoleItem, may_reserve_nick,
};
use crate::delivery::DeliveryError;

pub(super) const MAX_ADMIN_ITEMS: usize = 64;
pub(super) const MAX_ADMIN_REASON_BYTES: usize = 256;
/// The same bound as the public room list: the stanza size every peer must accept.
pub(super) const MAX_ADMIN_LIST_REPLY_BYTES: usize = 10_000;
pub(super) const MAX_ADMIN_ITEMS_PER_PAGE: usize = 256;
/// The longest bare JID: a localpart, `@` and a domainpart.
pub(super) const MAX_BARE_JID_BYTES: usize = 2 * MAX_PART_LEN + 1;
/// `<iq xmlns='jabber:client' type='result' id='' from='' to=''>`, the `muc#admin` query start tag and
/// `</query></iq>`. `jabber:server` has the same length.
const ENVELOPE_SYNTAX_BYTES: usize = 125;
/// `<item affiliation='' jid='' nick='' role=''/>`.
const ITEM_SYNTAX_BYTES: usize = 45;
/// `<item affiliation='' jid=''/>`.
const AFFILIATION_ITEM_SYNTAX_BYTES: usize = 29;
/// ` nick=''`.
const NICK_SYNTAX_BYTES: usize = 8;
/// What a `<reason/>` child adds to an affiliation item: `<reason></reason>`, and `></item>` in place of `/>`.
const REASON_SYNTAX_BYTES: usize = 23;

#[derive(Debug, Eq, PartialEq)]
pub(super) enum AdminRequest<'a> {
    /// A set of role items, at least one.
    Roles(Vec<RoleItem>),
    /// `paging` is None when the request has no `<set/>`.
    RoleList {
        role: Role,
        paging: Option<rsm::Request<'a>>,
    },
    /// A set of affiliation items, at least one.
    Affiliations(Vec<AffiliationItem>),
    /// `paging` is None when the request has no `<set/>`.
    AffiliationList {
        affiliation: Affiliation,
        paging: Option<rsm::Request<'a>>,
    },
}

/// What one item names.
enum Named<'a> {
    Role(&'a str),
    Affiliation(&'a str),
}

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Reads a `muc#admin` set of role or affiliation items, or a role or affiliation list request. `scratch` gives the
/// arena that normalizes the addresses of affiliation items.
pub(super) fn parse<'a, A: ChunkAllocator, R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'a, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<AdminRequest<'a>, StanzaErrorCondition> {
    if query.name() != "query" || query.namespace() != ADMIN_NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    match kind {
        IqType::Set => admin_set(query, scratch),
        IqType::Get => admin_list(query),
        IqType::Result | IqType::Error => Err(StanzaErrorCondition::ServiceUnavailable),
    }
}

fn admin_items<'a, R: ArenaRead>(
    query: &ElementRef<'a, R>,
) -> Result<
    impl Iterator<Item = Result<ElementRef<'a, R>, StanzaErrorCondition>> + 'a,
    StanzaErrorCondition,
> {
    Ok(query
        .children()
        .map_err(internal)?
        .filter_map(|node| match node {
            Ok(NodeRef::Element(child))
                if child.name() == "item" && child.namespace() == ADMIN_NAMESPACE =>
            {
                Some(Ok(child))
            }
            Ok(_) => None,
            Err(error) => Some(Err(internal(error))),
        }))
}

/// An item names a role or an affiliation, never both.
fn named<'a, R: ArenaRead>(item: &ElementRef<'a, R>) -> Result<Named<'a>, StanzaErrorCondition> {
    match (
        item.attribute("role", "").map_err(internal)?,
        item.attribute("affiliation", "").map_err(internal)?,
    ) {
        (Some(role), None) => Ok(Named::Role(role)),
        (None, Some(affiliation)) => Ok(Named::Affiliation(affiliation)),
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

/// Reads a set whose items all name roles or all name affiliations.
fn admin_set<'a, A: ChunkAllocator, R: ArenaRead>(
    query: &ElementRef<'a, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<AdminRequest<'a>, StanzaErrorCondition> {
    let mut roles = Vec::new();
    let mut affiliations = Vec::new();
    let mut scratch = Some(scratch);
    let mut arena = None;
    for item in admin_items(query)? {
        if roles.len() + affiliations.len() == MAX_ADMIN_ITEMS {
            return Err(StanzaErrorCondition::NotAcceptable);
        }
        let item = item?;
        match named(&item)? {
            Named::Role(role) if affiliations.is_empty() => roles.push(role_item(&item, role)?),
            Named::Affiliation(affiliation) if roles.is_empty() => {
                if let Some(scratch) = scratch.take() {
                    arena = Some(scratch().map_err(|_| StanzaErrorCondition::InternalServerError)?);
                }
                let arena = arena
                    .as_mut()
                    .ok_or(StanzaErrorCondition::InternalServerError)?;
                affiliations.push(affiliation_item(&item, affiliation, arena)?);
            }
            Named::Role(_) | Named::Affiliation(_) => {
                return Err(StanzaErrorCondition::BadRequest);
            }
        }
    }
    if !roles.is_empty() {
        Ok(AdminRequest::Roles(roles))
    } else if !affiliations.is_empty() {
        Ok(AdminRequest::Affiliations(affiliations))
    } else {
        Err(StanzaErrorCondition::BadRequest)
    }
}

/// Checks the query's shape before its `<set/>`, then refuses a UID that no entry of the list can match.
fn admin_list<'a, R: ArenaRead>(
    query: &ElementRef<'a, R>,
) -> Result<AdminRequest<'a>, StanzaErrorCondition> {
    let mut items = admin_items(query)?;
    let item = items.next().ok_or(StanzaErrorCondition::BadRequest)??;
    if items.next().is_some() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    let named = named(&item)?;
    let paging = rsm::Request::parse(query)?;
    let max_uid = match named {
        Named::Role(_) => MAX_PART_LEN,
        Named::Affiliation(_) => MAX_BARE_JID_BYTES,
    };
    if let Some(paging) = &paging {
        check_paging(paging, max_uid)?;
    }
    match named {
        Named::Role(role) => Ok(AdminRequest::RoleList {
            role: role_of(role)?.ok_or(StanzaErrorCondition::BadRequest)?,
            paging,
        }),
        Named::Affiliation(affiliation) => Ok(AdminRequest::AffiliationList {
            affiliation: affiliation_of(affiliation)?.ok_or(StanzaErrorCondition::BadRequest)?,
            paging,
        }),
    }
}

/// The role a value names, None for `none`.
fn role_of(role: &str) -> Result<Option<Role>, StanzaErrorCondition> {
    match role {
        "none" => Ok(None),
        "visitor" => Ok(Some(Role::Visitor)),
        "participant" => Ok(Some(Role::Participant)),
        "moderator" => Ok(Some(Role::Moderator)),
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

/// The affiliation a value names, None for `none`.
fn affiliation_of(affiliation: &str) -> Result<Option<Affiliation>, StanzaErrorCondition> {
    match affiliation {
        "none" => Ok(None),
        "outcast" => Ok(Some(Affiliation::Outcast)),
        "member" => Ok(Some(Affiliation::Member)),
        "admin" => Ok(Some(Affiliation::Admin)),
        "owner" => Ok(Some(Affiliation::Owner)),
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

fn role_item<R: ArenaRead>(
    item: &ElementRef<'_, R>,
    role: &str,
) -> Result<RoleItem, StanzaErrorCondition> {
    let role = role_of(role)?;
    let nick = item
        .attribute("nick", "")
        .map_err(internal)?
        .ok_or(StanzaErrorCondition::BadRequest)?;
    let nick = normalize_resourcepart(nick).map_err(|_| StanzaErrorCondition::BadRequest)?;
    Ok(RoleItem {
        nick: Arc::from(&*nick),
        role,
        reason: reason(item, ADMIN_NAMESPACE, MAX_ADMIN_REASON_BYTES)?.map(Arc::from),
    })
}

/// Reads an item that gives its `jid` an affiliation, reduced to the bare JID. Only a ban, or its removal, may name a
/// bare domain. The caller decides whether the address is local.
fn affiliation_item<A: ChunkAllocator, R: ArenaRead>(
    item: &ElementRef<'_, R>,
    affiliation: &str,
    arena: &mut Arena<A>,
) -> Result<AffiliationItem, StanzaErrorCondition> {
    let affiliation = affiliation_of(affiliation)?;
    let jid = item
        .attribute("jid", "")
        .map_err(internal)?
        .ok_or(StanzaErrorCondition::BadRequest)?;
    let jid = Jid::parse_in(jid, arena).map_err(|error| match error {
        JidError::AllocationFailed(_) | JidError::AccessFailed(_) => {
            StanzaErrorCondition::InternalServerError
        }
        _ => StanzaErrorCondition::JidMalformed,
    })?;
    let jid = jid.resolve(arena).map_err(internal)?.bare();
    if jid.localpart().is_none() && !matches!(affiliation, None | Some(Affiliation::Outcast)) {
        return Err(StanzaErrorCondition::NotAcceptable);
    }
    let nick = if may_reserve_nick(affiliation) {
        reserved_nick(item)?
    } else {
        None
    };
    Ok(AffiliationItem {
        jid: Arc::from(jid.as_str()),
        affiliation,
        nick,
        reason: reason(item, ADMIN_NAMESPACE, MAX_ADMIN_REASON_BYTES)?.map(Arc::from),
        local: false,
    })
}

/// The reserved nickname that an item sets, Some(None) when its empty `nick` releases one.
fn reserved_nick<R: ArenaRead>(
    item: &ElementRef<'_, R>,
) -> Result<Option<Option<Arc<str>>>, StanzaErrorCondition> {
    Ok(match item.attribute("nick", "").map_err(internal)? {
        None => None,
        Some("") => Some(None),
        Some(nick) => Some(Some(reservable_nick(nick)?)),
    })
}

/// The normalized form of `nick`. Refuses a nickname that no occupant could use or that is too long to reserve.
pub(super) fn reservable_nick(nick: &str) -> Result<Arc<str>, StanzaErrorCondition> {
    let nick = normalize_resourcepart(nick).map_err(|error| match error {
        JidError::PartTooLong(_) => StanzaErrorCondition::NotAcceptable,
        _ => StanzaErrorCondition::BadRequest,
    })?;
    if nick.len() > MAX_RESERVED_NICK_BYTES {
        return Err(StanzaErrorCondition::NotAcceptable);
    }
    if !is_visible(&nick) {
        return Err(StanzaErrorCondition::BadRequest);
    }
    Ok(Arc::from(&*nick))
}

/// The page that `paging` asks for, with `budget` bytes left for its items and `<set/>`.
pub(super) fn page_request(paging: Option<rsm::Request<'_>>, budget: usize) -> PageRequest {
    let Some(paging) = paging else {
        return PageRequest {
            paged: false,
            max: MAX_ADMIN_ITEMS_PER_PAGE,
            position: PagePosition::Start,
            budget,
        };
    };
    let max = paging.max.map_or(MAX_ADMIN_ITEMS_PER_PAGE, |max| {
        usize::try_from(max)
            .unwrap_or(usize::MAX)
            .min(MAX_ADMIN_ITEMS_PER_PAGE)
    });
    let position = match paging.position {
        Position::Start => PagePosition::Start,
        Position::After(uid) => PagePosition::After(uid.into()),
        Position::Before(uid) => PagePosition::Before(uid.into()),
        Position::End => PagePosition::End,
        Position::Index(index) => PagePosition::Index(usize::try_from(index).unwrap_or(usize::MAX)),
    };
    PageRequest {
        paged: true,
        max,
        position,
        budget,
    }
}

/// The written length of a `muc#admin` result without items.
pub(super) fn admin_envelope_len(id: Option<&str>, room: &str, requester: &str) -> usize {
    ENVELOPE_SYNTAX_BYTES
        + escaped_len(id.unwrap_or_default(), true)
        + escaped_len(room, true)
        + escaped_len(requester, true)
}

/// The bytes one role `<item/>` adds to the reply.
pub(super) fn role_item_len(member: &Member) -> usize {
    ITEM_SYNTAX_BYTES
        + affiliation_text(member.affiliation).len()
        + escaped_len(&member.real, true)
        + escaped_len(&member.nick, true)
        + role_text(member.role).len()
}

/// The bytes one affiliation `<item/>` adds to the reply, its `<reason/>` included.
pub(super) fn affiliation_item_len(
    affiliation: Affiliation,
    jid: &str,
    nick: Option<&str>,
    reason: Option<&str>,
) -> usize {
    AFFILIATION_ITEM_SYNTAX_BYTES
        + affiliation_text(Some(affiliation)).len()
        + escaped_len(jid, true)
        + nick.map_or(0, |nick| NICK_SYNTAX_BYTES + escaped_len(nick, true))
        + reason.map_or(0, |reason| REASON_SYNTAX_BYTES + escaped_len(reason, false))
}
