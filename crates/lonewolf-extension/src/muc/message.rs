// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::stanza::StanzaRef;

/// A groupchat message that only sets the subject: changing it is not supported yet.
pub(super) fn is_subject_change<R: ArenaRead>(
    view: &StanzaRef<'_, R>,
) -> Result<bool, HandleError> {
    let namespace = view.namespace().as_str();
    Ok(view.child("subject", namespace)?.is_some() && view.child("body", namespace)?.is_none())
}
