// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::jid::normalize_resourcepart;
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition};

use super::ADMIN_NAMESPACE;
use super::owner::reason;
use super::room::{Role, RoleItem};

pub(super) const MAX_ADMIN_ITEMS: usize = 64;
pub(super) const MAX_ADMIN_REASON_BYTES: usize = 256;

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Reads a `muc#admin` set of role items. A `get` and an item with only an affiliation are `service-unavailable`,
/// because role lists and affiliations cannot be read or changed yet.
pub(super) fn parse<R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'_, R>,
) -> Result<Vec<RoleItem>, StanzaErrorCondition> {
    if kind != IqType::Set || query.name() != "query" || query.namespace() != ADMIN_NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    let mut items = Vec::new();
    for node in query.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        if child.name() != "item" || child.namespace() != ADMIN_NAMESPACE {
            continue;
        }
        if items.len() == MAX_ADMIN_ITEMS {
            return Err(StanzaErrorCondition::NotAcceptable);
        }
        items.push(role_item(&child)?);
    }
    if items.is_empty() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    Ok(items)
}

fn role_item<R: ArenaRead>(item: &ElementRef<'_, R>) -> Result<RoleItem, StanzaErrorCondition> {
    let role = match (
        item.attribute("role", "").map_err(internal)?,
        item.attribute("affiliation", "").map_err(internal)?,
    ) {
        (Some(role), None) => role,
        (None, Some(_)) => return Err(StanzaErrorCondition::ServiceUnavailable),
        _ => return Err(StanzaErrorCondition::BadRequest),
    };
    let role = match role {
        "none" => None,
        "visitor" => Some(Role::Visitor),
        "participant" => Some(Role::Participant),
        "moderator" => Some(Role::Moderator),
        _ => return Err(StanzaErrorCondition::BadRequest),
    };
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
