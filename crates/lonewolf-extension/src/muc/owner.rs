// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition};

use super::OWNER_NAMESPACE;
use super::form::{
    ALLOWPM, CHANGESUBJECT, DATA_NAMESPACE, FormError, MAXHISTORYFETCH, MAXUSERS,
    PASSWORDPROTECTEDROOM, ROOMCONFIG_FORM_TYPE, ROOMSECRET, WHOIS, boolean, read_submit, single,
};
use super::room::{AllowPm, MaxUsers, OwnerRequest, Pinned, RoomSecret, Submission, Whois};

/// Reads a `muc#owner` query. An unsupported operation is `service-unavailable`, and a form that neither submits nor
/// cancels is `bad-request`. A submitted form that cannot be read is still a submission, which the room refuses, so
/// that a sender who owns no room learns nothing about it.
pub(super) fn parse<R: ArenaRead>(
    kind: IqType,
    query: &ElementRef<'_, R>,
) -> Result<OwnerRequest, StanzaErrorCondition> {
    let internal = |_: HandleError| StanzaErrorCondition::InternalServerError;
    if query.name() != "query" || query.namespace() != OWNER_NAMESPACE {
        return Err(StanzaErrorCondition::ServiceUnavailable);
    }
    if kind == IqType::Get {
        return Ok(OwnerRequest::Get);
    }
    let mut form = None;
    for node in query.children().map_err(internal)? {
        if let NodeRef::Element(child) = node.map_err(internal)? {
            if child.name() != "x" || child.namespace() != DATA_NAMESPACE || form.is_some() {
                return Err(StanzaErrorCondition::ServiceUnavailable);
            }
            form = Some(child);
        }
    }
    let form = form.ok_or(StanzaErrorCondition::ServiceUnavailable)?;
    match form.attribute("type", "").map_err(internal)? {
        Some("cancel") => Ok(OwnerRequest::Cancel),
        Some("submit") => match submission(&form) {
            Ok(submission) => Ok(OwnerRequest::Submit(submission)),
            Err(FormError::Malformed) => Ok(OwnerRequest::Submit(Submission::REFUSED)),
            Err(FormError::Arena(error)) => Err(internal(error)),
        },
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}

/// Keeps the offered fields and the pinned ones and drops every other field, as XEP-0004 requires.
fn submission<R: ArenaRead>(form: &ElementRef<'_, R>) -> Result<Submission, FormError> {
    let mut submission = Submission::default();
    read_submit(form, ROOMCONFIG_FORM_TYPE, |var, values| match var {
        CHANGESUBJECT => set(&mut submission.changesubject, boolean(single(values)?)),
        ALLOWPM => set(&mut submission.allowpm, AllowPm::parse(single(values)?)),
        MAXUSERS => set(&mut submission.maxusers, MaxUsers::parse(single(values)?)),
        MAXHISTORYFETCH => set(
            &mut submission.maxhistoryfetch,
            single(values)?.parse().ok(),
        ),
        PASSWORDPROTECTEDROOM => set(&mut submission.password_protected, boolean(single(values)?)),
        ROOMSECRET => set(&mut submission.secret, RoomSecret::new(single(values)?)),
        WHOIS => set(&mut submission.whois, Whois::parse(single(values)?)),
        _ => {
            if Pinned::of(var).is_some_and(|pinned| !pinned.keeps(values)) {
                submission.refused = true;
            }
            Ok(())
        }
    })?;
    Ok(submission)
}

/// Stores a field's value, which is malformed when it cannot be read or the field repeats.
fn set<T>(slot: &mut Option<T>, value: Option<T>) -> Result<(), FormError> {
    if slot.is_some() {
        return Err(FormError::Malformed);
    }
    *slot = Some(value.ok_or(FormError::Malformed)?);
    Ok(())
}
