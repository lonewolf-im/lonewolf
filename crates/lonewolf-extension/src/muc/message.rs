// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::parser::{INGRESS_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};
use lonewolf_xmpp::stanza::{BuildError, CLIENT_NAMESPACE, RoutedStanza, StanzaRef};

use super::options::MAX_MESSAGE_BYTES;
use super::retained::{self, RetainError};

const MESSAGE_BYTES_PER_ELEMENT: usize = 32;
const COPY_FIXED_BYTES: usize = 16 * 1024;
const COPY_BYTES_PER_ELEMENT: usize = 384;
/// The most bytes the stored subject may take as a retained document.
pub(super) const MAX_SUBJECT_BYTES: usize = 2_048;
pub(super) const SUBJECT_CEILING: NonZeroUsize = NonZeroUsize::new(MAX_SUBJECT_BYTES).unwrap();

// A queued copy must fit a room's queue budget.
const _: () = assert!(copy_cap(MAX_MESSAGE_BYTES) < 1 << 20);

/// The most storage the arena of a queued groupchat may reserve.
pub(super) const fn copy_cap(max: usize) -> usize {
    COPY_FIXED_BYTES + max / MESSAGE_BYTES_PER_ELEMENT * COPY_BYTES_PER_ELEMENT
}

/// A groupchat changes the subject only with a `<subject/>` and neither a `<body/>` nor a `<thread/>`.
pub(super) fn changes_subject<R: ArenaRead>(view: &StanzaRef<'_, R>) -> Result<bool, HandleError> {
    let namespace = view.namespace().as_str();
    Ok(view.child("subject", namespace)?.is_some()
        && view.child("body", namespace)?.is_none()
        && view.child("thread", namespace)?.is_none())
}

/// Encodes every `<subject/>` child, with its language, as the document the room stores.
pub(super) async fn retain_subject<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    build: &mut Arena<A>,
    scratch: &mut Arena<A>,
) -> Result<Arc<str>, RetainError> {
    let keep = |name: &str, namespace: &str| name == "subject" && namespace == CLIENT_NAMESPACE;
    retained::retain(view, keep, SUBJECT_CEILING, build, scratch).await
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum CopyRefusal {
    TooLarge,
    Unavailable,
    Internal,
}

impl From<BuildError> for CopyRefusal {
    fn from(error: BuildError) -> Self {
        match error {
            BuildError::Allocation(_) => Self::Unavailable,
            _ => Self::Internal,
        }
    }
}

impl From<HandleError> for CopyRefusal {
    fn from(_: HandleError) -> Self {
        Self::Internal
    }
}

/// Copies a groupchat into `arena` so that what a queue keeps alive follows the message, not the
/// buffer it arrived in.
///
/// Refuses a message that is longer than `max` bytes, has more than one element per 32 bytes of `max`,
/// or declares more namespaces than a client may send once the next hop adds its stream header.
pub(super) fn groupchat_copy<A: ChunkAllocator, R: ArenaRead>(
    view: &StanzaRef<'_, R>,
    max: usize,
    mut arena: Arena<A>,
) -> Result<RoutedStanza<A>, CopyRefusal> {
    let extent = view
        .written_extent_as(view.namespace(), max)
        .map_err(|_| CopyRefusal::Internal)?;
    if extent.len > max
        || extent.declarations + STREAM_HEADER_NAMESPACE_BINDINGS > INGRESS_NAMESPACE_BINDINGS
        || !view.has_at_most_descendant_elements(max / MESSAGE_BYTES_PER_ELEMENT)?
    {
        return Err(CopyRefusal::TooLarge);
    }
    let copy = view.compact_in(&mut arena)?;
    let copy = RoutedStanza::from_parts(copy, arena).settled();
    if copy.reserved_bytes() > copy_cap(max) {
        return Err(CopyRefusal::TooLarge);
    }
    Ok(copy)
}
