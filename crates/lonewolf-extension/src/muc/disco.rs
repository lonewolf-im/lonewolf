// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{BuildError, Element};

use super::NAMESPACE;
use crate::discovery::{INFO_NAMESPACE, ITEMS_NAMESPACE, Identity, QueryKind, info_in, items_in};

const IDENTITY: Identity = Identity {
    category: "conference",
    kind: "text",
    name: None,
};
const FEATURES: [&str; 3] = [INFO_NAMESPACE, ITEMS_NAMESPACE, NAMESPACE];

/// Rooms are hidden from listings, so the items result is always empty.
pub(super) fn service_answer<A: ChunkAllocator>(
    kind: QueryKind,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    match kind {
        QueryKind::Info => info_in(None, &[IDENTITY], &FEATURES, arena),
        QueryKind::Items => items_in(None, &[], arena),
    }
}
