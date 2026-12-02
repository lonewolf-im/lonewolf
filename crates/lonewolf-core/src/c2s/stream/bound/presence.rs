// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{PresenceType, Stanza, StanzaNamespace, StanzaType};

use super::CloseOutcome;
use crate::router::{Registration, RoutedStanza};

pub(super) const MAX_PRESENCE_BYTES: usize = 64 * 1024;
pub(super) const MAX_PRESENCE_ELEMENTS: usize = 128;
pub(super) const PRESENCE_TOO_LARGE: &str =
    "Presence exceeds the 128-element or 64 KiB server memory limit.";

pub(super) fn within_presence_bounds<A: ChunkAllocator>(presence: &RoutedStanza<A>) -> bool {
    presence.retained_bytes() <= MAX_PRESENCE_BYTES
        && presence
            .resolve()
            .and_then(|view| view.has_at_most_descendant_elements(MAX_PRESENCE_ELEMENTS))
            .unwrap_or(false)
}

/// Builds the unavailable presence that the server sends for a resource without client content.
pub(super) fn minimal_unavailable<A: ChunkAllocator + Clone>(
    registration: &Registration<A>,
    allocator: &A,
) -> Result<RoutedStanza<A>, CloseOutcome> {
    let mut arena = Arena::try_new_in(Default::default(), allocator.clone())?;
    let account = registration.account();
    let from = Jid::from_trusted_parts_in(
        Some(account.username()),
        account.domain(),
        Some(registration.resource()),
        &mut arena,
    )?;
    let stanza = Stanza::builder_in(
        StanzaType::Presence(PresenceType::Unavailable),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}
