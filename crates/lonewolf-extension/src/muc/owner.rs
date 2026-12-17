// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::jid::{Jid, JidError};
use lonewolf_xmpp::stanza::data_form::{self, FormError, boolean, read_submit, single};
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition};

use super::OWNER_NAMESPACE;
use super::form::{
    ALLOWINVITES, ALLOWPM, CHANGESUBJECT, LANG, MAXHISTORYFETCH, MAXUSERS, MEMBERSONLY,
    MODERATEDROOM, PASSWORDPROTECTEDROOM, PERSISTENTROOM, PUBLICROOM, ROOMCONFIG_FORM_TYPE,
    ROOMDESC, ROOMNAME, ROOMSECRET, WHOIS,
};
use super::room::{
    AllowPm, MAX_DESTROY_REASON_BYTES, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MaxUsers,
    OwnerRequest, Pinned, RoomSecret, Submission, Whois, bounded_text, room_lang,
};
use crate::delivery::DeliveryError;

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

/// Reads a `muc#owner` query. An unsupported operation is `service-unavailable`, and a form that neither submits nor
/// cancels is `bad-request`. A submitted form that cannot be read is still a submission, which the room refuses, so
/// that a sender who owns no room learns nothing about it. `scratch` gives the arena that checks an alternate venue.
pub(super) fn parse<A: ChunkAllocator, R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'_, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<OwnerRequest, StanzaErrorCondition> {
    if query.name() != "query" || query.namespace() != OWNER_NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    if kind == IqType::Get {
        return Ok(OwnerRequest::Get);
    }
    let mut payload = None;
    for node in query.children().map_err(internal)? {
        if let NodeRef::Element(child) = node.map_err(internal)? {
            let known = (child.name() == "x" && child.namespace() == data_form::NAMESPACE)
                || (child.name() == "destroy" && child.namespace() == OWNER_NAMESPACE);
            if !known || payload.is_some() {
                return Err(StanzaErrorCondition::ServiceUnavailable);
            }
            payload = Some(child);
        }
    }
    let payload = payload.ok_or(StanzaErrorCondition::ServiceUnavailable)?;
    if payload.name() == "destroy" {
        return destroy(&payload, scratch);
    }
    let form = payload;
    match form.attribute("type", "").map_err(internal)? {
        Some("cancel") => Ok(OwnerRequest::Cancel),
        Some("submit") => match submission(&form) {
            Ok(submission) => Ok(OwnerRequest::Submit(Some(submission))),
            Err(FormError::Malformed) => Ok(OwnerRequest::Submit(None)),
            Err(FormError::Access(error)) => Err(internal(error)),
        },
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

/// Keeps the offered fields and the pinned ones and drops every other field, as XEP-0004 requires. A pinned field
/// that asks for another value than its own makes the form malformed.
fn submission<R: ArenaRead>(form: &ElementRef<'_, R>) -> Result<Submission, FormError> {
    let mut submission = Submission::default();
    let mut unpinned = false;
    read_submit(form, ROOMCONFIG_FORM_TYPE, |var, values| match var {
        ROOMNAME => set(
            &mut submission.name,
            bounded_text(single(values)?, MAX_ROOM_NAME_BYTES),
        ),
        ROOMDESC => set(
            &mut submission.description,
            bounded_text(single(values)?, MAX_ROOM_DESCRIPTION_BYTES),
        ),
        LANG => set(&mut submission.lang, room_lang(single(values)?)),
        PUBLICROOM => set(&mut submission.public, boolean(single(values)?)),
        PERSISTENTROOM => set(&mut submission.persistent, boolean(single(values)?)),
        MODERATEDROOM => set(&mut submission.moderated, boolean(single(values)?)),
        MEMBERSONLY => set(&mut submission.membersonly, boolean(single(values)?)),
        CHANGESUBJECT => set(&mut submission.changesubject, boolean(single(values)?)),
        ALLOWINVITES => set(&mut submission.allowinvites, boolean(single(values)?)),
        ALLOWPM => set(&mut submission.allowpm, AllowPm::parse(single(values)?)),
        MAXUSERS => set(&mut submission.maxusers, MaxUsers::parse(single(values)?)),
        MAXHISTORYFETCH => set(
            &mut submission.maxhistoryfetch,
            single(values)?.parse().ok(),
        ),
        PASSWORDPROTECTEDROOM => set(&mut submission.password_protected, boolean(single(values)?)),
        ROOMSECRET => set(&mut submission.secret, RoomSecret::new(single(values)?)),
        WHOIS => set(&mut submission.whois, Whois::parse(single(values)?)),
        // Keeps reading, so that a later field that cannot be accessed is still an internal error.
        _ => {
            unpinned |= Pinned::of(var).is_some_and(|pinned| !pinned.keeps(values));
            Ok(())
        }
    })?;
    if unpinned {
        return Err(FormError::Malformed);
    }
    Ok(submission)
}

/// Stores a field's value, which is malformed when it cannot be read or the field repeats.
pub(super) fn set<T>(slot: &mut Option<T>, value: Option<T>) -> Result<(), FormError> {
    if slot.is_some() {
        return Err(FormError::Malformed);
    }
    *slot = Some(value.ok_or(FormError::Malformed)?);
    Ok(())
}

pub(super) fn form_refusal(error: FormError) -> StanzaErrorCondition {
    match error {
        FormError::Malformed => StanzaErrorCondition::BadRequest,
        FormError::Access(_) => StanzaErrorCondition::InternalServerError,
    }
}

/// Reads a destruction, accepting and dropping a `<password/>` for the alternate venue because the room never
/// passes it on.
fn destroy<A: ChunkAllocator, R: ArenaRead>(
    destroy: &ElementRef<'_, R>,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<OwnerRequest, StanzaErrorCondition> {
    let alternate = match destroy.attribute("jid", "").map_err(internal)? {
        Some(venue) => Some(normalized(venue, scratch)?),
        None => None,
    };
    Ok(OwnerRequest::Destroy {
        alternate,
        reason: reason(destroy, OWNER_NAMESPACE, MAX_DESTROY_REASON_BYTES)?.map(Box::from),
    })
}

/// The text of the one `<reason/>` child of `parent` in `namespace`, None when it is absent or empty.
/// A text longer than `max` bytes is `not-acceptable`, and a second reason or one with child elements `bad-request`.
pub(super) fn reason<'a, R: ArenaRead>(
    parent: &ElementRef<'a, R>,
    namespace: &str,
    max: usize,
) -> Result<Option<&'a str>, StanzaErrorCondition> {
    let mut reason = None;
    for node in parent.children().map_err(internal)? {
        let NodeRef::Element(child) = node.map_err(internal)? else {
            continue;
        };
        if child.name() != "reason" || child.namespace() != namespace {
            continue;
        }
        if reason.is_some() {
            return Err(StanzaErrorCondition::BadRequest);
        }
        let text = match child.text().map_err(internal)? {
            Some(text) => text,
            None if child.children().map_err(internal)?.next().is_none() => "",
            None => return Err(StanzaErrorCondition::BadRequest),
        };
        if text.len() > max {
            return Err(StanzaErrorCondition::NotAcceptable);
        }
        reason = Some(text);
    }
    Ok(reason.filter(|reason| !reason.is_empty()))
}

/// The normalized form of the address `venue`, which is `bad-request` when it is not one.
pub(super) fn normalized<A: ChunkAllocator>(
    venue: &str,
    scratch: impl FnOnce() -> Result<Arena<A>, DeliveryError>,
) -> Result<Box<str>, StanzaErrorCondition> {
    let mut arena = scratch().map_err(|_| StanzaErrorCondition::InternalServerError)?;
    let jid = Jid::parse_in(venue, &mut arena).map_err(|error| match error {
        JidError::AllocationFailed(_) => StanzaErrorCondition::InternalServerError,
        _ => StanzaErrorCondition::BadRequest,
    })?;
    Ok(jid.resolve(&arena).map_err(internal)?.as_str().into())
}
