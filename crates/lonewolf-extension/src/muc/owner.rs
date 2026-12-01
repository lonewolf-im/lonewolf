// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::stanza::{ElementRef, IqType, NodeRef, StanzaErrorCondition};

use super::OWNER_NAMESPACE;
use super::room::OwnerRequest;

const DATA_NAMESPACE: &str = "jabber:x:data";
const FORM_TYPE: &str = "FORM_TYPE";

/// Reads a `muc#owner` query. An unsupported operation is `service-unavailable`; a malformed form is `bad-request`.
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
        Some("submit") => {
            for node in form.children().map_err(internal)? {
                if let NodeRef::Element(field) = node.map_err(internal)?
                    && field.name() == "field"
                    && field.attribute("var", "").map_err(internal)? != Some(FORM_TYPE)
                {
                    return Ok(OwnerRequest::SubmitFields);
                }
            }
            Ok(OwnerRequest::SubmitEmpty)
        }
        _ => Err(StanzaErrorCondition::BadRequest),
    }
}
