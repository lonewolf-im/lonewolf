// SPDX-License-Identifier: Apache-2.0

use std::io::Write;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};

use super::{BuildError, Element, ElementRef, NodeRef, StanzaErrorCondition, escaped_len};

pub const NAMESPACE: &str = "http://jabber.org/protocol/rsm";
/// The largest `xs:int`, the schema type of `<max/>`, `<index/>` and `<count/>`.
pub const MAX_INT: u32 = 2_147_483_647;
/// The most decimal digits of a `usize`.
const DECIMAL_BYTES: usize = 20;

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Request<'a> {
    pub max: Option<u32>,
    pub position: Position<'a>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Position<'a> {
    #[default]
    Start,
    After(&'a str),
    Before(&'a str),
    /// An empty `<before/>`: the page that ends with the last item.
    End,
    /// `<index/>`: the page that starts at this zero-based position.
    Index(u32),
}

impl<'a> Request<'a> {
    /// Reads the paging element of `parent`. Malformed paging is `bad-request`.
    pub fn parse<R: ArenaRead>(
        parent: &ElementRef<'a, R>,
    ) -> Result<Option<Self>, StanzaErrorCondition> {
        let mut set = None;
        for node in parent.children().map_err(internal)? {
            if let NodeRef::Element(child) = node.map_err(internal)?
                && child.name() == "set"
                && child.namespace() == NAMESPACE
                && set.replace(child).is_some()
            {
                return Err(StanzaErrorCondition::BadRequest);
            }
        }
        set.map(|set| Self::read(&set)).transpose()
    }

    fn read<R: ArenaRead>(set: &ElementRef<'a, R>) -> Result<Self, StanzaErrorCondition> {
        let (mut max, mut index, mut after, mut before) = (None, None, None, None);
        let (mut first, mut last, mut count) = (None, None, None);
        for node in set.children().map_err(internal)? {
            let NodeRef::Element(child) = node.map_err(internal)? else {
                continue;
            };
            if child.namespace() != NAMESPACE {
                continue;
            }
            let slot = match child.name() {
                "max" => &mut max,
                "index" => &mut index,
                "after" => &mut after,
                "before" => &mut before,
                "first" => &mut first,
                "last" => &mut last,
                "count" => &mut count,
                _ => continue,
            };
            if slot.replace(child).is_some() {
                return Err(StanzaErrorCondition::BadRequest);
            }
        }
        let position = match (after, before, index) {
            (None, None, None) => Position::Start,
            (Some(after), None, None) => Position::After(uid(&after)?),
            (None, Some(before), None) => match uid(&before)? {
                "" => Position::End,
                uid => Position::Before(uid),
            },
            (None, None, Some(index)) => Position::Index(int(&index)?),
            _ => return Err(StanzaErrorCondition::BadRequest),
        };
        Ok(Self {
            max: max.as_ref().map(int).transpose()?,
            position,
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reply<'a> {
    pub page: Option<Page<'a>>,
    pub count: Option<usize>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Page<'a> {
    pub first: &'a str,
    /// Position of `first` in the full result set.
    pub index: Option<usize>,
    pub last: &'a str,
}

impl Reply<'_> {
    pub fn build_in<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Element, BuildError> {
        let mut buffer = [0; DECIMAL_BYTES];
        let (mut first, mut last, mut count) = (None, None, None);
        if let Some(page) = self.page {
            let mut builder = Element::builder_in("first", NAMESPACE, arena)?;
            if let Some(index) = page.index {
                builder = builder.attribute("index", "", decimal(index, &mut buffer)?)?;
            }
            first = Some(builder.text(page.first)?.build()?);
            last = Some(text_in("last", page.last, arena)?);
        }
        if let Some(number) = self.count {
            count = Some(text_in("count", decimal(number, &mut buffer)?, arena)?);
        }
        let mut set = Element::builder_in("set", NAMESPACE, arena)?;
        for child in [first, last, count].into_iter().flatten() {
            set = set.child(child)?;
        }
        set.build()
    }

    /// Bytes this element adds to a serialized parent that is in another namespace and already has content.
    pub fn written_len(&self) -> usize {
        let page = self.page.map_or(0, |page| {
            let index = page
                .index
                .map_or(0, |index| " index=\"\"".len() + decimal_len(index));
            element_len("first", index, escaped_len(page.first, false))
                + element_len("last", 0, escaped_len(page.last, false))
        });
        let count = self
            .count
            .map_or(0, |count| element_len("count", 0, decimal_len(count)));
        element_len("set", " xmlns=\"\"".len() + NAMESPACE.len(), page + count)
    }
}

fn internal(_: HandleError) -> StanzaErrorCondition {
    StanzaErrorCondition::InternalServerError
}

fn uid<'a, R: ArenaRead>(element: &ElementRef<'a, R>) -> Result<&'a str, StanzaErrorCondition> {
    if let Some(text) = element.text().map_err(internal)? {
        return Ok(text);
    }
    match element.children().map_err(internal)?.next() {
        None => Ok(""),
        Some(_) => Err(StanzaErrorCondition::BadRequest),
    }
}

fn int<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<u32, StanzaErrorCondition> {
    element
        .text()
        .map_err(internal)?
        // Unsigned parsing takes an optional `+` and refuses any `-`, including in `-0`.
        .and_then(|text| text.trim_matches([' ', '\t', '\n', '\r']).parse().ok())
        .filter(|value| *value <= MAX_INT)
        .ok_or(StanzaErrorCondition::BadRequest)
}

fn text_in<A: ChunkAllocator>(
    name: &str,
    text: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    Element::builder_in(name, NAMESPACE, arena)?
        .text(text)?
        .build()
}

fn decimal(number: usize, buffer: &mut [u8; DECIMAL_BYTES]) -> Result<&str, BuildError> {
    let mut rest = buffer.as_mut_slice();
    write!(rest, "{number}").map_err(|_| BuildError::InvalidText)?;
    let written = DECIMAL_BYTES - rest.len();
    str::from_utf8(&buffer[..written]).map_err(|_| BuildError::InvalidText)
}

fn decimal_len(number: usize) -> usize {
    number.checked_ilog10().map_or(1, |log| log as usize + 1)
}

/// The serializer writes an element without content as self-closing.
fn element_len(name: &str, attributes: usize, content: usize) -> usize {
    if content == 0 {
        "<".len() + name.len() + attributes + "/>".len()
    } else {
        "<".len() + name.len() + attributes + ">".len() + content + "</>".len() + name.len()
    }
}

#[cfg(test)]
mod tests;
