// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::stanza::{ElementRef, NodeRef, StanzaErrorCondition, StanzaRef};

use super::USER_NAMESPACE;
use super::admin::MAX_ADMIN_REASON_BYTES;
use super::owner::reason;
use crate::delivery::DeliveryError;

pub(super) const MAX_INVITES_PER_MESSAGE: usize = 16;
pub(super) const MAX_THREAD_BYTES: usize = 256;

/// One invitee of a mediated invitation, with a bounded reason and thread.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Invitation {
    /// A normalized bare JID with a localpart.
    pub(super) to: Arc<str>,
    /// Whether the address is an account of this server.
    pub(super) local: bool,
    pub(super) reason: Option<Arc<str>>,
    /// Set when the request has `<continue/>`, with its thread when it names one.
    pub(super) continues: Option<Option<Arc<str>>>,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum UserMessage {
    /// At least one invitation.
    Invite(Vec<Invitation>),
    /// `to` names the inviter by a normalized bare JID.
    Decline {
        to: Arc<str>,
        reason: Option<Arc<str>>,
    },
}

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Reads the invitations or the decline in the first `muc#user` element of a message, or None when that element holds
/// neither. The caller decides whether each invitee is local. `scratch` gives the arena that normalizes the addresses.
pub(super) fn parse<A: ChunkAllocator, R: ArenaRead>(
    message: &StanzaRef<'_, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<Option<UserMessage>, StanzaErrorCondition> {
    let Some(user) = message.child("x", USER_NAMESPACE).map_err(internal)? else {
        return Ok(None);
    };
    let mut invites = Vec::new();
    let mut decline = None;
    for node in user.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        if child.namespace() != USER_NAMESPACE {
            continue;
        }
        match child.name() {
            "invite" if invites.len() == MAX_INVITES_PER_MESSAGE => {
                return Err(StanzaErrorCondition::NotAcceptable);
            }
            "invite" => invites.push(child),
            "decline" if decline.is_some() => return Err(StanzaErrorCondition::BadRequest),
            "decline" => decline = Some(child),
            _ => {}
        }
    }
    if invites.is_empty() && decline.is_none() {
        return Ok(None);
    }
    if !invites.is_empty() && decline.is_some() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    let mut arena = scratch().map_err(|_| StanzaErrorCondition::InternalServerError)?;
    if let Some(decline) = decline {
        return Ok(Some(UserMessage::Decline {
            to: address(&decline, &mut arena)?,
            reason: reason(&decline, USER_NAMESPACE, MAX_ADMIN_REASON_BYTES)?.map(Arc::from),
        }));
    }
    let mut read = Vec::with_capacity(invites.len());
    for invite in &invites {
        read.push(Invitation {
            to: address(invite, &mut arena)?,
            local: false,
            reason: reason(invite, USER_NAMESPACE, MAX_ADMIN_REASON_BYTES)?.map(Arc::from),
            continues: continuation(invite)?,
        });
    }
    Ok(Some(UserMessage::Invite(read)))
}

/// The `to` of an invitation or decline, reduced to a bare JID that must have a localpart.
fn address<A: ChunkAllocator, R: ArenaRead>(
    element: &ElementRef<'_, R>,
    arena: &mut Arena<A>,
) -> Result<Arc<str>, StanzaErrorCondition> {
    let to = element
        .attribute("to", "")
        .map_err(internal)?
        .ok_or(StanzaErrorCondition::JidMalformed)?;
    let jid = Jid::parse_in(to, arena).map_err(|error| match error {
        JidError::AllocationFailed(_) | JidError::AccessFailed(_) => {
            StanzaErrorCondition::InternalServerError
        }
        _ => StanzaErrorCondition::JidMalformed,
    })?;
    let jid = jid.resolve(arena).map_err(internal)?.bare();
    if jid.localpart().is_none() {
        return Err(StanzaErrorCondition::JidMalformed);
    }
    Ok(Arc::from(jid.as_str()))
}

/// The one `<continue/>` of an invitation, with its thread when it names a nonempty one.
fn continuation<R: ArenaRead>(
    invite: &ElementRef<'_, R>,
) -> Result<Option<Option<Arc<str>>>, StanzaErrorCondition> {
    let mut found = None;
    for node in invite.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        if child.name() != "continue" || child.namespace() != USER_NAMESPACE {
            continue;
        }
        if found.is_some() {
            return Err(StanzaErrorCondition::BadRequest);
        }
        let thread = child.attribute("thread", "").map_err(internal)?;
        if thread.is_some_and(|thread| thread.len() > MAX_THREAD_BYTES) {
            return Err(StanzaErrorCondition::NotAcceptable);
        }
        found = Some(thread.filter(|thread| !thread.is_empty()).map(Arc::from));
    }
    Ok(found)
}
