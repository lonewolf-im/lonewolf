// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::RegisteredDecoration;
use lonewolf_extension::presence::PresenceScope;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::Stanza;

use super::CloseOutcome;
use crate::delivery::report_handler_failure;

/// Lets the extensions of the owner's host replace the children that they claim in an available presence.
pub(in super::super) async fn decorate<A: ChunkAllocator>(
    mut presence: Stanza,
    arena: &mut Arena<A>,
    owner: &AccountKey,
    scope: PresenceScope,
    decorations: &[RegisteredDecoration<A, RedbStorage>],
    transaction: &RedbRead,
) -> Result<Stanza, CloseOutcome> {
    for (extension, name, namespace, handler) in decorations {
        let replacement = handler
            .decorate(owner, presence, scope, transaction, arena)
            .await;
        let child = match replacement {
            Ok(None) => continue,
            Ok(Some(element)) => {
                let child = element.resolve(arena)?;
                if (child.name(), child.namespace()) == (*name, *namespace) {
                    Some(element)
                } else {
                    tracing::error!(
                        extension,
                        operation = "presence_decoration",
                        outcome = "misnamed",
                        "internal operation failed"
                    );
                    None
                }
            }
            Err(error) => {
                report_handler_failure(&error, owner);
                None
            }
        };
        // Without a replacement, the client's own children could tell what the extension would have left out.
        let mut builder = presence
            .derive_in(arena)?
            .remove_children(name, namespace)?;
        if let Some(child) = child {
            builder = builder.child(child)?;
        }
        presence = builder.build()?;
    }
    Ok(presence)
}
