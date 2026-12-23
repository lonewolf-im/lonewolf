// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::data_form::{
    self, FieldType, FormError, boolean, field_in, form_type, form_type_in, read_submit, set,
    single,
};
use lonewolf_xmpp::stanza::{
    BuildError, Element, ElementRef, IqType, NodeRef, StanzaErrorCondition,
};

use super::admin::reservable_nick;
use super::internal;
use super::owner::{form_refusal, normalized};
use super::room::bare_jid;
use crate::delivery::DeliveryError;

pub(super) const NAMESPACE: &str = "jabber:iq:register";
pub(super) const REGISTER_FORM_TYPE: &str = "http://jabber.org/protocol/muc#register";
const ROOMNICK: &str = "muc#register_roomnick";
const ALLOW: &str = "muc#register_allow";
/// In Clark notation, as XEP-0068 asks of a field that its form type does not define.
pub(super) const JID_FIELD: &str = "{urn:lonewolf:muc}jid";

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum RegisterRequest {
    /// Asks for the registration form, or for the nickname that the sender registered.
    Requirements,
    /// `nick` is normalized and at most `MAX_RESERVED_NICK_BYTES` bytes.
    Reserve {
        nick: Arc<str>,
    },
    Release,
}

/// An owner's or admin's answer to a request for membership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Decision {
    /// A normalized bare JID with a localpart.
    pub(super) jid: Arc<str>,
    /// Normalized and at most `MAX_RESERVED_NICK_BYTES` bytes.
    pub(super) nick: Arc<str>,
    pub(super) allow: bool,
}

/// Reads a `jabber:iq:register` query. A set holds either `<remove/>` alone or one submitted `muc#register` form, of
/// which only the nickname is kept, so that the room never holds the personal data of the other registered fields.
pub(super) fn parse<R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'_, R>,
) -> Result<RegisterRequest, StanzaErrorCondition> {
    if query.name() != "query" || query.namespace() != NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    if kind == IqType::Get {
        return Ok(RegisterRequest::Requirements);
    }
    let (mut children, mut removes, mut form) = (0_usize, false, None);
    for node in query.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        children += 1;
        if child.name() == "remove" && child.namespace() == NAMESPACE {
            removes = true;
        } else if child.name() == "x"
            && child.namespace() == data_form::NAMESPACE
            && form.replace(child).is_some()
        {
            return Err(StanzaErrorCondition::BadRequest);
        }
    }
    if removes {
        return if children == 1 {
            Ok(RegisterRequest::Release)
        } else {
            Err(StanzaErrorCondition::BadRequest)
        };
    }
    let form = form.ok_or(StanzaErrorCondition::BadRequest)?;
    let nick = requested_nick(&form).map_err(form_refusal)?;
    Ok(RegisterRequest::Reserve {
        nick: reservable_nick(nick)?,
    })
}

fn requested_nick<'a, R: ArenaRead>(form: &ElementRef<'a, R>) -> Result<&'a str, FormError> {
    if form.attribute("type", "")? != Some("submit") || form_type(form)? != Some(REGISTER_FORM_TYPE)
    {
        return Err(FormError::Malformed);
    }
    let mut nick = None;
    read_submit(form, REGISTER_FORM_TYPE, |var, values| match var {
        ROOMNICK => set(&mut nick, Some(single(values)?)),
        _ => Ok(()),
    })?;
    nick.ok_or(FormError::Malformed)
}

/// Reads the approval form that an owner or admin sent back. `scratch` gives the arena that normalizes the address.
pub(super) fn decision<A: ChunkAllocator, R: ArenaRead>(
    form: &ElementRef<'_, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<Decision, StanzaErrorCondition> {
    let (mut jid, mut nick, mut allow) = (None, None, None);
    read_submit(form, REGISTER_FORM_TYPE, |var, values| match var {
        JID_FIELD => set(&mut jid, Some(single(values)?)),
        ROOMNICK => set(&mut nick, Some(single(values)?)),
        ALLOW => set(&mut allow, boolean(single(values)?)),
        _ => Ok(()),
    })
    .map_err(form_refusal)?;
    let (Some(jid), Some(nick), Some(allow)) = (jid, nick, allow) else {
        return Err(StanzaErrorCondition::BadRequest);
    };
    let jid = normalized(jid, scratch)?;
    let jid = bare_jid(&jid);
    if !jid.contains('@') {
        return Err(StanzaErrorCondition::BadRequest);
    }
    Ok(Decision {
        jid: Arc::from(jid),
        nick: reservable_nick(nick)?,
        allow,
    })
}

/// The form of Example 151 that asks an owner or admin to make `requester`, a bare JID, a member with the nickname
/// `nick`.
pub(super) fn approval_form<A: ChunkAllocator>(
    nick: &str,
    requester: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let title = Element::builder_in("title", data_form::NAMESPACE, arena)?
        .text("Registration request")?
        .build()?;
    let form_type = form_type_in(REGISTER_FORM_TYPE, arena)?;
    let roomnick = field_in(
        ROOMNICK,
        Some(FieldType::TextSingle),
        "Desired Nickname",
        nick,
        &[],
        arena,
    )?;
    let jid = field_in(
        JID_FIELD,
        Some(FieldType::JidSingle),
        "User ID",
        requester,
        &[],
        arena,
    )?;
    let allow = field_in(
        ALLOW,
        Some(FieldType::Boolean),
        "Allow this person to register with the room?",
        "false",
        &[],
        arena,
    )?;
    Ok(Element::builder_in("x", data_form::NAMESPACE, arena)?
        .attribute("type", "", "form")?
        .child(title)?
        .child(form_type)?
        .child(roomnick)?
        .child(jid)?
        .child(allow)?
        .build()?)
}

/// The query of Example 70, which asks only for the nickname.
pub(super) fn registration_form<A: ChunkAllocator>(
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let title = Element::builder_in("title", data_form::NAMESPACE, arena)?
        .text("Nickname registration")?
        .build()?;
    let form_type = form_type_in(REGISTER_FORM_TYPE, arena)?;
    let required = Element::builder_in("required", data_form::NAMESPACE, arena)?.build()?;
    let nick = Element::builder_in("field", data_form::NAMESPACE, arena)?
        .attribute("label", "", "Desired nickname")?
        .attribute("type", "", FieldType::TextSingle.as_str())?
        .attribute("var", "", ROOMNICK)?
        .child(required)?
        .build()?;
    let form = Element::builder_in("x", data_form::NAMESPACE, arena)?
        .attribute("type", "", "form")?
        .child(title)?
        .child(form_type)?
        .child(nick)?
        .build()?;
    Ok(Element::builder_in("query", NAMESPACE, arena)?
        .child(form)?
        .build()?)
}

/// The query of Example 69, which tells a user the nickname they registered.
pub(super) fn registered<A: ChunkAllocator>(
    nick: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let registered = Element::builder_in("registered", NAMESPACE, arena)?.build()?;
    let username = Element::builder_in("username", NAMESPACE, arena)?
        .text(nick)?
        .build()?;
    Element::builder_in("query", NAMESPACE, arena)?
        .child(registered)?
        .child(username)?
        .build()
}
