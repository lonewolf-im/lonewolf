// SPDX-License-Identifier: Apache-2.0

//! Gives a stanza the declarations of its stream header that it uses.

use lonewolf_util::arena::{Arena, ChunkAllocator, Handle};
use quick_xml::name::NamespaceResolver;

use super::{MAX_HEADER_DECLARATION_BYTES, ParseError, STORED_NAMESPACE_BINDINGS, names};
use crate::stanza::namespace::{NamespaceContext, declaration_len};
use crate::stanza::xml;

const HEADER_LEVEL: u16 = 1;

const _: () = assert!(
    STORED_NAMESPACE_BINDINGS <= u128::BITS as usize,
    "every prefix of a header must have a bit"
);

/// The prefixes that the stream header declares, and which of them the current stanza uses.
#[derive(Default)]
pub(super) struct HeaderPrefixes {
    /// Sorted, because text can hold a possible prefix every two bytes.
    prefixes: Vec<Box<str>>,
    used: u128,
    bytes: usize,
}

impl HeaderPrefixes {
    pub(super) fn new(resolver: &NamespaceResolver) -> Self {
        let mut prefixes: Vec<Box<str>> = names::named(resolver.bindings_of(HEADER_LEVEL))
            .map(|(prefix, _)| prefix.into())
            .collect();
        prefixes.sort_unstable();
        Self {
            prefixes,
            ..Self::default()
        }
    }

    pub(super) fn start_stanza(&mut self) {
        self.used = 0;
        self.bytes = 0;
    }

    /// Declares `prefix` on the root of the stanza that `namespaces` belongs to, and returns the stored URI.
    ///
    /// Returns `None` if the header does not declare the prefix or the stanza already has the declaration.
    pub(super) fn declare<A: ChunkAllocator>(
        &mut self,
        prefix: &str,
        resolver: &NamespaceResolver,
        namespaces: NamespaceContext,
        arena: &mut Arena<A>,
    ) -> Result<Option<Handle<str>>, ParseError> {
        let Ok(index) = self
            .prefixes
            .binary_search_by(|known| (**known).cmp(prefix))
        else {
            return Ok(None);
        };
        let bit = 1 << index;
        if self.used & bit != 0 {
            return Ok(None);
        }
        let Some((_, namespace)) =
            names::named(resolver.bindings_of(HEADER_LEVEL)).find(|(known, _)| *known == prefix)
        else {
            return Ok(None);
        };
        self.bytes += declaration_len(prefix, namespace);
        if self.bytes > MAX_HEADER_DECLARATION_BYTES {
            return Err(ParseError::HeaderDeclarationsTooLong);
        }
        self.used |= bit;
        Ok(Some(namespaces.bind_outermost(prefix, namespace, arena)?))
    }

    /// Declares each prefix that stands before a colon, because an attribute value or text can hold qualified names.
    pub(super) fn declare_in_text<A: ChunkAllocator>(
        &mut self,
        text: &str,
        resolver: &NamespaceResolver,
        namespaces: NamespaceContext,
        arena: &mut Arena<A>,
    ) -> Result<(), ParseError> {
        if self.prefixes.is_empty() {
            return Ok(());
        }
        let mut rest = text;
        while let Some((before, after)) = rest.split_once(':') {
            let start = before
                .char_indices()
                .rev()
                .take_while(|(_, ch)| xml::name_char(*ch))
                .last()
                .map_or(before.len(), |(index, _)| index);
            self.declare(&before[start..], resolver, namespaces, arena)?;
            rest = after;
        }
        Ok(())
    }
}
