// SPDX-License-Identifier: Apache-2.0

use std::io::Write;

use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{
    BuildError, Element, MessageType, RoutedStanza, Stanza, StanzaNamespace, StanzaType, forwarding,
};

use super::NAMESPACE;
use crate::archive::{ArchiveId, STANZA_ID_NAMESPACE, stanza_ids_by};
use crate::delivery::{DeliveryError, HostLookup};
use crate::observer::MessageRole;
use crate::retained::Skip;

pub struct Original<'a, A: ChunkAllocator> {
    pub stanza: &'a RoutedStanza<A>,
    pub role: MessageRole,
    /// The owner's archive ID for a sent copy.
    pub archived: Option<ArchiveId>,
}

/// The ascending positions of the stanza IDs that a copy for `owner` leaves out. A sent copy gets the owner's ID
/// instead, and a local recipient's ID is only for the recipient.
pub async fn left_out<A: ChunkAllocator>(
    owner: &AccountKey,
    original: &Original<'_, A>,
    hosts: &dyn HostLookup,
    arena: impl Fn() -> Result<Arena<A>, DeliveryError>,
) -> Result<Vec<usize>, DeliveryError> {
    if original.role == MessageRole::Received {
        return Ok(Vec::new());
    }
    let view = original.stanza.resolve()?;
    let recipient = view
        .to()?
        .filter(|to| hosts.is_local_host(to.domainpart()))
        .map_or(owner.as_str(), |to| to.bare().as_str());
    stanza_ids_by(&view, &[owner.as_str(), recipient], arena).await
}

/// Builds one copy per full JID in `targets`, with one shared forwarded payload without the children at `left_out`.
/// Returns no copies when the result would exceed the stanza tree limits.
pub fn build<A: ChunkAllocator>(
    owner: &AccountKey,
    original: Original<'_, A>,
    left_out: &[usize],
    targets: &[&str],
    mut arena: Arena<A>,
) -> Result<Vec<RoutedStanza<A>>, DeliveryError> {
    let view = original.stanza.resolve()?;
    let StanzaType::Message(kind) = view.stanza_type() else {
        return Err(DeliveryError);
    };
    if view.namespace() != StanzaNamespace::Client {
        return Err(DeliveryError);
    }
    // The copies carry the original, so they hold whatever secret made it ask for a wipe.
    if original.stanza.wipes_on_release() {
        arena.wipe_on_release();
    }
    let stanzas = (|| -> Result<Vec<Stanza>, BuildError> {
        let inner = match original.role {
            MessageRole::Received => view.to_element_in(&mut arena)?,
            MessageRole::Sent => {
                let archive_id = if let Some(id) = original.archived {
                    let mut buffer = [0; 36];
                    write!(buffer.as_mut_slice(), "{id}").map_err(|_| BuildError::InvalidText)?;
                    let id = std::str::from_utf8(&buffer).map_err(|_| BuildError::InvalidText)?;
                    Some(
                        Element::builder_in("stanza-id", STANZA_ID_NAMESPACE, &mut arena)?
                            .attribute("id", "", id)?
                            .attribute("by", "", owner.as_str())?
                            .build()?,
                    )
                } else {
                    None
                };
                let mut kept = Skip::new(left_out);
                let mut builder =
                    view.to_element_builder_in_filtered(&mut arena, |_| Ok(kept.keeps_next()))?;
                if let Some(id) = archive_id {
                    builder = builder.child(id)?;
                }
                builder.build()?
            }
        };
        let forwarded = forwarding::build_in(inner, None, &mut arena)?;
        let container = Element::builder_in(
            match original.role {
                MessageRole::Sent => "sent",
                MessageRole::Received => "received",
            },
            NAMESPACE,
            &mut arena,
        )?
        .child(forwarded)?
        .build()?;
        let owner_bare =
            Jid::from_trusted_parts_in(Some(owner.username()), owner.domain(), None, &mut arena)?;
        let wrapper_type = match kind {
            MessageType::Chat => MessageType::Chat,
            MessageType::Headline => MessageType::Headline,
            _ => MessageType::Normal,
        };
        let mut stanzas = Vec::with_capacity(targets.len());
        for target in targets {
            let target = Jid::parse_in(target, &mut arena)?;
            stanzas.push(
                Stanza::builder_in(
                    StanzaType::Message(wrapper_type),
                    StanzaNamespace::Client,
                    &mut arena,
                )
                .from(Some(owner_bare))?
                .to(Some(target))?
                .child(container)?
                .build()?,
            );
        }
        Ok(stanzas)
    })();
    match stanzas {
        Ok(stanzas) => Ok(RoutedStanza::from_parts_independent(stanzas, arena)),
        Err(BuildError::TreeLimitExceeded) => {
            tracing::debug!(outcome = "tree_limit_exceeded", "carbons copies skipped");
            Ok(Vec::new())
        }
        Err(_) => Err(DeliveryError),
    }
}
