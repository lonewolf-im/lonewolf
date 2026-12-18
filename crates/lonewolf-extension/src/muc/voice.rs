// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::stanza::data_form::{
    self, FieldType, boolean, field_in, form_type_in, option_in, read_submit, single,
};
use lonewolf_xmpp::stanza::{Element, ElementRef, StanzaErrorCondition};

use super::nick::looked_up;
use super::owner::{form_refusal, normalized, set};
use super::room::{VoiceRequest, bare_jid};
use crate::delivery::DeliveryError;

pub(super) const REQUEST_FORM_TYPE: &str = "http://jabber.org/protocol/muc#request";
const ROLE: &str = "muc#role";
const JID: &str = "muc#jid";
const ROOMNICK: &str = "muc#roomnick";
const REQUEST_ALLOW: &str = "muc#request_allow";
const PARTICIPANT: &str = "participant";

#[derive(Default)]
struct Fields<'a> {
    role: Option<&'a str>,
    jid: Option<&'a str>,
    nick: Option<&'a str>,
    allow: Option<bool>,
}

/// Reads a voice request, or a moderator's decision when the form has `muc#request_allow`. Both must ask for the
/// `participant` role, and a decision must name the occupant by nick and full JID. `scratch` gives the arena that
/// normalizes the JID.
pub(super) fn parse<A: ChunkAllocator, R: ArenaRead>(
    form: &ElementRef<'_, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<VoiceRequest, StanzaErrorCondition> {
    let mut fields = Fields::default();
    read_submit(form, REQUEST_FORM_TYPE, |var, values| match var {
        ROLE => set(&mut fields.role, Some(single(values)?)),
        JID => set(&mut fields.jid, Some(single(values)?)),
        ROOMNICK => set(&mut fields.nick, Some(single(values)?)),
        REQUEST_ALLOW => set(&mut fields.allow, boolean(single(values)?)),
        _ => Ok(()),
    })
    .map_err(form_refusal)?;
    if fields.role != Some(PARTICIPANT) {
        return Err(StanzaErrorCondition::BadRequest);
    }
    let Some(allow) = fields.allow else {
        return Ok(VoiceRequest::Ask);
    };
    let (Some(nick), Some(jid)) = (fields.nick, fields.jid) else {
        return Err(StanzaErrorCondition::BadRequest);
    };
    let nick = looked_up(nick).map_err(|_| StanzaErrorCondition::BadRequest)?;
    let jid = normalized(jid, scratch)?;
    if bare_jid(&jid).len() == jid.len() {
        return Err(StanzaErrorCondition::BadRequest);
    }
    Ok(VoiceRequest::Decide {
        nick,
        jid: Arc::from(jid),
        allow,
    })
}

/// The form of Example 108 that asks a moderator to give voice to the visitor `nick`, whose real JID is `real`.
pub(super) fn approval_form<A: ChunkAllocator>(
    nick: &str,
    real: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let title = Element::builder_in("title", data_form::NAMESPACE, arena)?
        .text("Voice request")?
        .build()?;
    let form_type = form_type_in(REQUEST_FORM_TYPE, arena)?;
    // Some clients send back an empty role when the list has no options.
    let participant = option_in("Participant", PARTICIPANT, arena)?;
    let role = field_in(
        ROLE,
        Some(FieldType::ListSingle),
        "Requested role",
        PARTICIPANT,
        &[participant],
        arena,
    )?;
    let jid = field_in(JID, Some(FieldType::JidSingle), "User ID", real, &[], arena)?;
    let roomnick = field_in(
        ROOMNICK,
        Some(FieldType::TextSingle),
        "Room Nickname",
        nick,
        &[],
        arena,
    )?;
    let allow = field_in(
        REQUEST_ALLOW,
        Some(FieldType::Boolean),
        "Grant voice to this person?",
        "false",
        &[],
        arena,
    )?;
    Ok(Element::builder_in("x", data_form::NAMESPACE, arena)?
        .attribute("type", "", "form")?
        .child(title)?
        .child(form_type)?
        .child(role)?
        .child(jid)?
        .child(roomnick)?
        .child(allow)?
        .build()?)
}
