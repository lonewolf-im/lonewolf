// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{
    BuildError, RoutedStanza, Stanza, StanzaErrorCondition, StanzaNamespace,
};

use crate::stages::ingress::delay;

/// Converts a peer's stanza to the client namespace and removes the delay notations it forged.
///
/// Returns `None` when the stanza's content is not valid there, and an error when memory or a handle fails.
pub(crate) fn convert<A: ChunkAllocator>(
    stanza: &Stanza,
    arena: &mut Arena<A>,
    served: impl Fn(&str) -> bool + Copy,
) -> Result<Option<Stanza>, BuildError> {
    let converted = stanza
        .rescope_derive_in(StanzaNamespace::Client, arena)
        .and_then(|converted| delay::discard_forged(converted, arena, served));
    match converted {
        Ok(converted) => Ok(Some(converted)),
        Err(error @ (BuildError::Allocation(_) | BuildError::Access(_) | BuildError::Jid(_))) => {
            Err(error)
        }
        Err(_) => Ok(None),
    }
}

/// Builds the `bad-request` for a stanza that [`convert`] refused, or `None` when the stanza allows no reply.
pub(crate) fn refusal<A: ChunkAllocator + Clone>(
    stanza: &Stanza,
    source: &Arena<A>,
    allocator: &A,
) -> Result<Option<RoutedStanza<A>>, BuildError> {
    let condition = StanzaErrorCondition::BadRequest;
    let mut arena = Arena::try_new_in(Default::default(), allocator.clone())?;
    let reply = match stanza.resolve(source)?.error_reply_without_payload_in(
        &mut arena,
        condition,
        condition.default_text(),
    ) {
        Ok(reply) => reply.build()?,
        Err(BuildError::InvalidErrorSource) => return Ok(None),
        Err(error) => return Err(error),
    };
    let reply = reply.rescope_derive_in(StanzaNamespace::Client, &mut arena)?;
    Ok(Some(RoutedStanza::from_parts(reply, arena)))
}
