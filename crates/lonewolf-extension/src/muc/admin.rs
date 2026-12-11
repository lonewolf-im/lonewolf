// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::jid::normalize_resourcepart;
use lonewolf_xmpp::stanza::rsm::{self, Position};
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition, escaped_len};

use super::ADMIN_NAMESPACE;
use super::disco::check_paging;
use super::owner::reason;
use super::render::{affiliation_text, role_text};
use super::room::{Member, PagePosition, PageRequest, Role, RoleItem};

pub(super) const MAX_ADMIN_ITEMS: usize = 64;
pub(super) const MAX_ADMIN_REASON_BYTES: usize = 256;
/// The same bound as the public room list: the stanza size every peer must accept.
pub(super) const MAX_ADMIN_LIST_REPLY_BYTES: usize = 10_000;
pub(super) const MAX_ADMIN_ITEMS_PER_PAGE: usize = 256;
/// `<iq xmlns='jabber:client' type='result' id='' from='' to=''>`, the `muc#admin` query start tag and
/// `</query></iq>`. `jabber:server` has the same length.
const ENVELOPE_SYNTAX_BYTES: usize = 125;
/// `<item affiliation='' jid='' nick='' role=''/>`.
const ITEM_SYNTAX_BYTES: usize = 45;

#[derive(Debug, Eq, PartialEq)]
pub(super) enum AdminRequest<'a> {
    /// A set of role items, at least one.
    Roles(Vec<RoleItem>),
    /// `paging` is None when the request has no `<set/>`.
    RoleList {
        role: Role,
        paging: Option<rsm::Request<'a>>,
    },
}

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Reads a `muc#admin` set of role items or a role list request.
pub(super) fn parse<'a, R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'a, R>,
) -> Result<AdminRequest<'a>, StanzaErrorCondition> {
    if query.name() != "query" || query.namespace() != ADMIN_NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    match kind {
        IqType::Set => role_items(query).map(AdminRequest::Roles),
        IqType::Get => role_list(query),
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

fn role_items<R: ArenaRead>(
    query: &ElementRef<'_, R>,
) -> Result<Vec<RoleItem>, StanzaErrorCondition> {
    let mut items = Vec::new();
    for item in admin_items(query)? {
        if items.len() == MAX_ADMIN_ITEMS {
            return Err(StanzaErrorCondition::NotAcceptable);
        }
        items.push(role_item(&item?)?);
    }
    if items.is_empty() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    Ok(items)
}

/// Checks the query's shape before its `<set/>`, then refuses a UID that no nickname can match.
fn role_list<'a, R: ArenaRead>(
    query: &ElementRef<'a, R>,
) -> Result<AdminRequest<'a>, StanzaErrorCondition> {
    let mut items = admin_items(query)?;
    let item = items.next().ok_or(StanzaErrorCondition::BadRequest)??;
    if items.next().is_some() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    let role = named_role(&item)?.ok_or(StanzaErrorCondition::BadRequest)?;
    let paging = rsm::Request::parse(query)?;
    if let Some(paging) = &paging {
        check_paging(paging)?;
    }
    Ok(AdminRequest::RoleList { role, paging })
}

/// The role an item names, None for `none`. An item that names only an affiliation is `service-unavailable`, because
/// affiliations cannot be read or changed yet.
fn named_role<R: ArenaRead>(
    item: &ElementRef<'_, R>,
) -> Result<Option<Role>, StanzaErrorCondition> {
    let role = match (
        item.attribute("role", "").map_err(internal)?,
        item.attribute("affiliation", "").map_err(internal)?,
    ) {
        (Some(role), None) => role,
        (None, Some(_)) => return Err(StanzaErrorCondition::ServiceUnavailable),
        _ => return Err(StanzaErrorCondition::BadRequest),
    };
    match role {
        "none" => Ok(None),
        "visitor" => Ok(Some(Role::Visitor)),
        "participant" => Ok(Some(Role::Participant)),
        "moderator" => Ok(Some(Role::Moderator)),
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

fn role_item<R: ArenaRead>(item: &ElementRef<'_, R>) -> Result<RoleItem, StanzaErrorCondition> {
    let role = named_role(item)?;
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
