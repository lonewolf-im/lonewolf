// SPDX-License-Identifier: Apache-2.0

//! Stores one element as standalone XML that keeps its language and whitespace context.

use std::fmt;
use std::num::NonZeroUsize;

use lonewolf_util::arena::{
    Arena, ArenaConfig, ArenaError, ArenaRead, ChunkAllocator, GlobalChunkAllocator,
};
use lonewolf_xmpp::parser::{
    ParseError, Parsed, ParserConfig, parse_element, parse_stored_document,
};
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, NodeRef, WriteError, XML_NAMESPACE};

use crate::iq::XmlSpace;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Inherited<'a> {
    pub(crate) lang: Option<&'a str>,
    pub(crate) space: Option<XmlSpace>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EncodeError {
    InvalidSpace,
    InheritedSpace,
    TooLarge { limit: usize },
    TooManyAttributes,
    Build(BuildError),
    Internal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SpaceError {
    Invalid,
    Access,
}

/// Why a stored document has no element.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Unreadable {
    Corrupt,
    /// The server had no memory left, so the document can be fine.
    Overloaded,
}

impl From<ParseError> for Unreadable {
    fn from(error: ParseError) -> Self {
        match error {
            ParseError::Build(BuildError::Allocation(ArenaError::Allocation(_))) => {
                Self::Overloaded
            }
            _ => Self::Corrupt,
        }
    }
}

#[cfg(test)]
thread_local! {
    pub(crate) static WRITTEN_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

struct BoundedOutput {
    bytes: usize,
    limit: usize,
    exceeded: bool,
    output: Option<String>,
}

impl fmt::Write for BoundedOutput {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let Some(bytes) = self
            .bytes
            .checked_add(value.len())
            .filter(|bytes| *bytes <= self.limit)
        else {
            self.exceeded = true;
            return Err(fmt::Error);
        };
        if let Some(output) = &mut self.output {
            output.push_str(value);
        }
        #[cfg(test)]
        WRITTEN_BYTES.with(|total| total.set(total.get() + value.len()));
        self.bytes = bytes;
        Ok(())
    }
}

impl BoundedOutput {
    fn write<R: ArenaRead>(&mut self, element: &ElementRef<'_, R>) -> Result<(), EncodeError> {
        element.write_xml(self).map_err(|error| match error {
            WriteError::Output(_) if self.exceeded => EncodeError::TooLarge { limit: self.limit },
            _ => EncodeError::Internal,
        })
    }
}

/// Whether the XML of the element takes at most `limit` bytes.
pub(crate) fn fits<R: ArenaRead>(element: &ElementRef<'_, R>, limit: usize) -> bool {
    let mut output = BoundedOutput {
        bytes: 0,
        limit,
        exceeded: false,
        output: None,
    };
    output.write(element).is_ok()
}

/// Accepts only `default` and `preserve` for every `xml:space` in the subtree.
pub(crate) fn check_space<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<(), SpaceError> {
    if let Some(value) = element
        .attribute("space", XML_NAMESPACE)
        .map_err(|_| SpaceError::Access)?
        && !matches!(value, "default" | "preserve")
    {
        return Err(SpaceError::Invalid);
    }
    for node in element.children().map_err(|_| SpaceError::Access)? {
        if let NodeRef::Element(child) = node.map_err(|_| SpaceError::Access)? {
            check_space(&child)?;
        }
    }
    Ok(())
}

/// Serializes `element` with explicit root `xml:lang` and `xml:space` values, keeping only the namespace declarations
/// written inside it and none of the stream namespace, then proves that [`parse`] accepts the result and that `check`
/// holds for the parsed root.
///
/// `ceiling` applies before any copy is made, to the element less the root declarations that the document leaves out.
/// Without a `ceiling`, the element is not measured first. `limit` applies to the document while it is written.
pub(crate) async fn encode<A: ChunkAllocator>(
    element: &ElementRef<'_, Arena<A>>,
    inherited: Inherited<'_>,
    limit: usize,
    ceiling: Option<NonZeroUsize>,
    scratch: &mut Arena<A>,
    left_out: Option<&str>,
    check: impl FnOnce(&ElementRef<'_, Arena<GlobalChunkAllocator>>) -> bool,
) -> Result<String, EncodeError> {
    let document = write(element, inherited, limit, ceiling, scratch, left_out)?;
    prove(&document, ceiling, check).await?;
    Ok(document)
}

/// The first half of [`encode`], for a caller that lets other tasks run before [`prove`], the second one.
pub(crate) fn write<A: ChunkAllocator>(
    element: &ElementRef<'_, Arena<A>>,
    inherited: Inherited<'_>,
    limit: usize,
    ceiling: Option<NonZeroUsize>,
    scratch: &mut Arena<A>,
    left_out: Option<&str>,
) -> Result<String, EncodeError> {
    check_space(element).map_err(|error| match error {
        SpaceError::Invalid => EncodeError::InvalidSpace,
        SpaceError::Access => EncodeError::Internal,
    })?;
    let root_space = element
        .attribute("space", XML_NAMESPACE)
        .map_err(|_| EncodeError::Internal)?;
    if root_space.is_none() && inherited.space == Some(XmlSpace::Invalid) {
        return Err(EncodeError::InheritedSpace);
    }
    let mut output = BoundedOutput {
        bytes: 0,
        limit,
        exceeded: false,
        output: None,
    };
    if let Some(ceiling) = ceiling {
        let left_out = element
            .detached_declaration_bytes()
            .map_err(|_| EncodeError::Internal)?;
        output.limit = ceiling.get().saturating_add(left_out);
        output.write(element).map_err(|error| match error {
            EncodeError::TooLarge { .. } => EncodeError::TooLarge {
                limit: ceiling.get(),
            },
            error => error,
        })?;
    }
    let lang_missing = element
        .attribute("lang", XML_NAMESPACE)
        .map_err(|_| EncodeError::Internal)?
        .is_none();
    output.output = Some(String::with_capacity(output.bytes.min(limit)));
    output.bytes = 0;
    output.limit = limit;
    let mut builder = element
        .to_builder_detached_in(scratch)
        .map_err(EncodeError::Build)?;
    if let Some(name) = left_out {
        builder = builder
            .remove_children(name, element.namespace())
            .map_err(EncodeError::Build)?;
    }
    if lang_missing {
        builder = builder
            .attribute("lang", XML_NAMESPACE, inherited.lang.unwrap_or(""))
            .map_err(EncodeError::Build)?;
    }
    if root_space.is_none() {
        let space = if inherited.space == Some(XmlSpace::Preserve) {
            "preserve"
        } else {
            "default"
        };
        builder = builder
            .attribute("space", XML_NAMESPACE, space)
            .map_err(EncodeError::Build)?;
    }
    let materialized = builder.build().map_err(EncodeError::Build)?;
    let materialized = materialized
        .resolve(scratch)
        .map_err(|_| EncodeError::Internal)?;
    output.write(&materialized)?;
    output.output.ok_or(EncodeError::Internal)
}

pub(crate) async fn prove(
    document: &str,
    ceiling: Option<NonZeroUsize>,
    check: impl FnOnce(&ElementRef<'_, Arena<GlobalChunkAllocator>>) -> bool,
) -> Result<(), EncodeError> {
    let ceiling = ceiling.unwrap_or(NonZeroUsize::MAX);
    let parsed = parse_document(document, ceiling)
        .await
        .map_err(|error| match error {
            ParseError::SizeLimitExceeded { .. } => EncodeError::TooLarge {
                limit: ceiling.get(),
            },
            ParseError::TooManyAttributes => EncodeError::TooManyAttributes,
            ParseError::Build(
                error @ (BuildError::TreeLimitExceeded | BuildError::Allocation(_)),
            ) => EncodeError::Build(error),
            _ => EncodeError::Internal,
        })?;
    let root = parsed
        .value()
        .resolve(parsed.arena())
        .map_err(|_| EncodeError::Internal)?;
    if !has_context(&root) || !check(&root) {
        return Err(EncodeError::Internal);
    }
    Ok(())
}

/// Parses a document that [`encode`] produced and requires its root context attributes.
pub(crate) async fn parse(
    xml: &str,
    ceiling: NonZeroUsize,
) -> Result<Parsed<Element, GlobalChunkAllocator>, Unreadable> {
    let parsed = parse_stored_document(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: ceiling,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    )
    .await?;
    let root = parsed
        .value()
        .resolve(parsed.arena())
        .map_err(|_| Unreadable::Corrupt)?;
    if !has_context(&root) {
        return Err(Unreadable::Corrupt);
    }
    Ok(parsed)
}

fn has_context<R: ArenaRead>(root: &ElementRef<'_, R>) -> bool {
    matches!(root.attribute("lang", XML_NAMESPACE), Ok(Some(_)))
        && matches!(
            root.attribute("space", XML_NAMESPACE),
            Ok(Some("default" | "preserve"))
        )
        && check_space(root).is_ok()
}

async fn parse_document(
    xml: &str,
    ceiling: NonZeroUsize,
) -> Result<Parsed<Element, GlobalChunkAllocator>, ParseError> {
    parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: ceiling,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    )
    .await
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::fmt::Write;
    use std::num::NonZeroUsize;

    use futures_executor::block_on;
    use lonewolf_util::arena::{
        AllocationError, Arena, ArenaConfig, ArenaError, GlobalChunkAllocator,
    };
    use lonewolf_xmpp::parser::ParseError;
    use lonewolf_xmpp::stanza::BuildError;

    use super::{BoundedOutput, Inherited, Unreadable, encode, parse_document};

    #[test]
    fn a_document_is_not_corrupt_when_the_memory_ran_out() {
        for (error, expected) in [
            (
                ArenaError::Allocation(AllocationError::Exhausted),
                Unreadable::Overloaded,
            ),
            (ArenaError::ArenaLimitExceeded, Unreadable::Corrupt),
        ] {
            let error = ParseError::Build(BuildError::Allocation(error));
            assert_eq!(Unreadable::from(error), expected);
        }
    }

    #[test]
    fn the_space_reserved_up_front_stays_within_the_limit() -> Result<(), Box<dyn Error>> {
        block_on(async {
            let prefix = "p".repeat(1_000);
            let sent = format!("<query xmlns:{prefix}='urn:test'><{prefix}:a/></query>");
            let parsed = parse_document(&sent, NonZeroUsize::MAX).await?;
            let query = parsed.value().resolve(parsed.arena())?;
            let element = query.child("a", "urn:test")?.ok_or("missing element")?;
            for ceiling in [None, NonZeroUsize::new(10_000)] {
                let mut scratch = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
                let document = encode(
                    &element,
                    Inherited::default(),
                    500,
                    ceiling,
                    &mut scratch,
                    None,
                    |_| true,
                )
                .await
                .map_err(|error| format!("{error:?}"))?;
                assert!(document.capacity() <= 500);
            }
            Ok(())
        })
    }

    #[test]
    fn checked_length_overflow_rejects_before_append() {
        let mut output = BoundedOutput {
            bytes: usize::MAX,
            limit: usize::MAX,
            exceeded: false,
            output: Some(String::new()),
        };
        assert!(output.write_str("x").is_err());
        assert!(output.exceeded);
        assert_eq!(output.bytes, usize::MAX);
        assert_eq!(output.output.as_deref(), Some(""));
    }
}
