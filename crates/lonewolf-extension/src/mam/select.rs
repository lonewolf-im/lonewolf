// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::stanza::{MessageType, StanzaRef, StanzaType};

use crate::carbons::rules::HINTS_NAMESPACE;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Selection {
    Store,
    /// A processing hint keeps the message out, whatever else it carries.
    Hinted,
    Skip,
}

pub(crate) fn select<R: ArenaRead>(message: &StanzaRef<'_, R>) -> Result<Selection, HandleError> {
    if !matches!(
        message.stanza_type(),
        StanzaType::Message(MessageType::Chat | MessageType::Normal)
    ) {
        return Ok(Selection::Skip);
    }
    let stanza_namespace = message.namespace().as_str();
    let mut selection = Selection::Skip;
    for child in message.children()? {
        let child = child?;
        match (child.namespace(), child.name()) {
            (HINTS_NAMESPACE, "no-store" | "no-permanent-store") => return Ok(Selection::Hinted),
            (HINTS_NAMESPACE, "store")
            | ("eu.siacs.conversations.axolotl" | "urn:xmpp:omemo:2", "encrypted")
            | ("urn:xmpp:openpgp:0", "openpgp") => selection = Selection::Store,
            (namespace, "body") if namespace == stanza_namespace => selection = Selection::Store,
            _ => {}
        }
    }
    Ok(selection)
}
