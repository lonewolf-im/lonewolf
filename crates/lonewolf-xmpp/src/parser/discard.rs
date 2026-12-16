// SPDX-License-Identifier: Apache-2.0

//! Checks and discards the rest of a refused stanza in memory that does not grow with the input.

use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};

use super::input::is_whitespace;
use super::{MAX_ATTRIBUTES_PER_ELEMENT, ParseError};
use crate::stanza::{MAX_ELEMENT_DEPTH, xml};

/// Deeper elements are counted, but the names in their end tags are not compared.
const CHECKED_DEPTH: usize = MAX_ELEMENT_DEPTH;
const CDATA: &[u8] = b"[CDATA[";
const DECLARATION: &[u8] = b"xml";
const END_TAG: &[u8] = b"</";

/// Reads the content of an element up to the end of its end tag.
///
/// Names are compared by a hash with a random key, so no input can be built to collide.
pub(super) struct Discard {
    state: State,
    partial: [u8; 4],
    partial_len: usize,
    hashes: RandomState,
    name: Name,
    open: Vec<u64>,
    depth: usize,
    attributes: Vec<u64>,
    end_tag: Vec<u8>,
    name_length: usize,
}

#[derive(Clone, Copy)]
enum State {
    Text { brackets: usize },
    CData { brackets: usize },
    CDataStart { matched: usize },
    Comment,
    Instruction { matched: usize },
    Reference(Reference, Option<char>),
    Markup,
    Declaration,
    StartName,
    Tag { spaced: bool },
    AttributeName,
    Equals { seen: bool },
    Value { quote: char },
    EmptyTag,
    EndName,
    EndTag,
}

#[derive(Clone, Copy)]
enum Reference {
    Start,
    Entity { name: [u8; 4], len: usize },
    Number { radix: u32, code: Option<u32> },
}

struct Name {
    hasher: <RandomState as BuildHasher>::Hasher,
    prefixed: bool,
    started: bool,
}

impl Discard {
    pub(super) fn new() -> Self {
        let hashes = RandomState::new();
        Self {
            state: State::Text { brackets: 0 },
            partial: [0; 4],
            partial_len: 0,
            name: Name::new(&hashes),
            hashes,
            open: Vec::with_capacity(CHECKED_DEPTH),
            depth: 0,
            attributes: Vec::with_capacity(MAX_ATTRIBUTES_PER_ELEMENT),
            end_tag: Vec::new(),
            name_length: 0,
        }
    }

    /// Starts on the content of an element whose name has `name_length` bytes.
    pub(super) fn expect_end_tag(&mut self, name_length: usize) {
        self.name_length = name_length;
    }

    /// Returns how many bytes it used, and the element's own end tag once that is complete.
    pub(super) fn feed(&mut self, input: &[u8]) -> Result<(usize, Option<&[u8]>), ParseError> {
        let mut position = 0;
        while let Some(&byte) = input.get(position) {
            if self.partial_len == 0 {
                let plain = self.plain(&input[position..]);
                if plain > 0 {
                    position += plain;
                    continue;
                }
            }
            position += 1;
            if let Some(ch) = self.decode(byte)?
                && self.accept(ch)?
            {
                return Ok((position, Some(&self.end_tag)));
            }
        }
        Ok((position, None))
    }

    /// The error for input that ends here.
    pub(super) fn unexpected_end(&self) -> ParseError {
        if matches!(self.state, State::Text { .. }) && self.partial_len == 0 {
            ParseError::UnexpectedEof
        } else {
            ParseError::NotWellFormed
        }
    }

    /// Skips the leading bytes that cannot change the state.
    fn plain(&mut self, input: &[u8]) -> usize {
        let run = |special: [u8; 4]| {
            input
                .iter()
                .take_while(|byte| matches!(byte, b' '..=b'~') && !special.contains(byte))
                .count()
        };
        match &mut self.state {
            State::Text { brackets } | State::CData { brackets } => {
                let count = run(*b"<&]>");
                if count > 0 {
                    *brackets = 0;
                }
                count
            }
            State::Value { quote } => {
                let quote = u8::try_from(*quote).unwrap_or(b'"');
                run([b'<', b'&', quote, quote])
            }
            _ => 0,
        }
    }

    fn decode(&mut self, byte: u8) -> Result<Option<char>, ParseError> {
        if self.partial_len == 0 && byte.is_ascii() {
            return Ok(Some(char::from(byte)));
        }
        let Some(slot) = self.partial.get_mut(self.partial_len) else {
            return Err(ParseError::UnsupportedEncoding);
        };
        *slot = byte;
        self.partial_len += 1;
        match std::str::from_utf8(&self.partial[..self.partial_len]) {
            Ok(text) => {
                self.partial_len = 0;
                Ok(text.chars().next())
            }
            Err(error) if error.error_len().is_some() => Err(ParseError::UnsupportedEncoding),
            Err(_) => Ok(None),
        }
    }

    /// Returns true after the element's own end tag.
    fn accept(&mut self, ch: char) -> Result<bool, ParseError> {
        self.state = match self.state {
            State::Text { .. } if ch == '<' => State::Markup,
            State::Text { .. } if ch == '&' => State::Reference(Reference::Start, None),
            State::Text { brackets } if ch == '>' && brackets == 2 => {
                return Err(ParseError::NotWellFormed);
            }
            State::Text { brackets } => State::Text {
                brackets: closing_brackets(brackets, ch)?,
            },
            State::CData { brackets: 2 } if ch == '>' => State::Text { brackets: 0 },
            State::CData { brackets } => State::CData {
                brackets: closing_brackets(brackets, ch)?,
            },
            State::Reference(reference, quote) => match (reference.accept(ch)?, quote) {
                (Some(reference), quote) => State::Reference(reference, quote),
                (None, Some(quote)) => State::Value { quote },
                (None, None) => State::Text { brackets: 0 },
            },
            State::Markup => match ch {
                '!' => State::Declaration,
                '?' => State::Instruction { matched: 0 },
                '/' => {
                    self.name = Name::new(&self.hashes);
                    self.end_tag.clear();
                    self.end_tag.extend_from_slice(END_TAG);
                    State::EndName
                }
                _ => {
                    self.name = Name::new(&self.hashes);
                    self.name.accept(ch)?;
                    State::StartName
                }
            },
            State::Declaration => match ch {
                '[' => State::CDataStart { matched: 1 },
                '-' => State::Comment,
                'D' | 'd' => return Err(ParseError::RestrictedXml),
                _ => return Err(ParseError::NotWellFormed),
            },
            State::CDataStart { matched } => {
                if CDATA.get(matched).copied().map(char::from) != Some(ch) {
                    return Err(ParseError::NotWellFormed);
                }
                if matched + 1 == CDATA.len() {
                    State::CData { brackets: 0 }
                } else {
                    State::CDataStart {
                        matched: matched + 1,
                    }
                }
            }
            State::Comment if ch == '-' => return Err(ParseError::RestrictedXml),
            State::Comment => return Err(ParseError::NotWellFormed),
            State::Instruction { matched } => match DECLARATION.get(matched) {
                Some(expected) if char::from(*expected) == ch => State::Instruction {
                    matched: matched + 1,
                },
                None if ch == '?' || xml_whitespace(ch) => return Err(ParseError::NotWellFormed),
                _ => return Err(ParseError::RestrictedXml),
            },
            State::StartName => {
                if self.name.continues(ch)? {
                    State::StartName
                } else {
                    if self.depth < CHECKED_DEPTH {
                        self.open.push(self.name.hash());
                    }
                    self.depth += 1;
                    self.attributes.clear();
                    self.tag(false, ch)?
                }
            }
            State::Tag { spaced } => self.tag(spaced, ch)?,
            State::AttributeName => {
                if self.name.continues(ch)? {
                    State::AttributeName
                } else {
                    self.attribute()?;
                    equals(false, ch)?
                }
            }
            State::Equals { seen } => equals(seen, ch)?,
            State::Value { quote } => match ch {
                _ if ch == quote => State::Tag { spaced: false },
                '&' => State::Reference(Reference::Start, Some(quote)),
                '<' => return Err(ParseError::NotWellFormed),
                _ => {
                    text(ch)?;
                    State::Value { quote }
                }
            },
            State::EmptyTag if ch == '>' => {
                self.close();
                State::Text { brackets: 0 }
            }
            State::EmptyTag => return Err(ParseError::NotWellFormed),
            State::EndName => {
                if self.name.continues(ch)? {
                    if self.depth == 0 {
                        self.extend_end_tag(ch)?;
                    }
                    State::EndName
                } else {
                    return self.end_tag(ch);
                }
            }
            State::EndTag => return self.end_tag(ch),
        };
        Ok(false)
    }

    fn tag(&mut self, spaced: bool, ch: char) -> Result<State, ParseError> {
        Ok(match ch {
            '>' => State::Text { brackets: 0 },
            '/' => State::EmptyTag,
            _ if xml_whitespace(ch) => State::Tag { spaced: true },
            _ if spaced => {
                self.name = Name::new(&self.hashes);
                self.name.accept(ch)?;
                State::AttributeName
            }
            _ => return Err(ParseError::NotWellFormed),
        })
    }

    fn attribute(&mut self) -> Result<(), ParseError> {
        if self.attributes.len() < MAX_ATTRIBUTES_PER_ELEMENT {
            let name = self.name.hash();
            #[cfg(test)]
            COMPARED_NAMES.with(|names| names.set(names.get() + self.attributes.len()));
            if self.attributes.contains(&name) {
                return Err(ParseError::NotWellFormed);
            }
            self.attributes.push(name);
        }
        Ok(())
    }

    fn end_tag(&mut self, ch: char) -> Result<bool, ParseError> {
        if xml_whitespace(ch) {
            self.state = State::EndTag;
            return Ok(false);
        }
        if ch != '>' {
            return Err(ParseError::NotWellFormed);
        }
        self.state = State::Text { brackets: 0 };
        if self.depth == 0 {
            self.end_tag.push(b'>');
            return Ok(true);
        }
        if self.depth <= CHECKED_DEPTH && self.open.last() != Some(&self.name.hash()) {
            return Err(ParseError::NotWellFormed);
        }
        self.close();
        Ok(false)
    }

    fn close(&mut self) {
        self.depth -= 1;
        self.open.truncate(self.depth);
    }

    fn extend_end_tag(&mut self, ch: char) -> Result<(), ParseError> {
        if self.end_tag.len() >= END_TAG.len() + self.name_length {
            return Err(ParseError::NotWellFormed);
        }
        self.end_tag
            .extend_from_slice(ch.encode_utf8(&mut [0; 4]).as_bytes());
        Ok(())
    }
}

impl Name {
    fn new(hashes: &RandomState) -> Self {
        Self {
            hasher: hashes.build_hasher(),
            prefixed: false,
            started: false,
        }
    }

    /// Returns false if `ch` ends the name.
    fn continues(&mut self, ch: char) -> Result<bool, ParseError> {
        if !xml_whitespace(ch) && !matches!(ch, '>' | '/' | '=') {
            return self.accept(ch).map(|()| true);
        }
        if self.started {
            Ok(false)
        } else {
            Err(ParseError::NotWellFormed)
        }
    }

    fn accept(&mut self, ch: char) -> Result<(), ParseError> {
        let valid = if ch == ':' {
            std::mem::take(&mut self.started) && !std::mem::replace(&mut self.prefixed, true)
        } else if std::mem::replace(&mut self.started, true) {
            xml::name_char(ch)
        } else {
            xml::name_start(ch)
        };
        if !valid {
            return Err(ParseError::NotWellFormed);
        }
        self.hasher.write_u32(u32::from(ch));
        Ok(())
    }

    fn hash(&self) -> u64 {
        self.hasher.finish()
    }
}

impl Reference {
    /// Returns `None` after the end of the reference.
    fn accept(self, ch: char) -> Result<Option<Self>, ParseError> {
        match self {
            Self::Start if ch == '#' => Ok(Some(Self::Number {
                radix: 10,
                code: None,
            })),
            Self::Start if xml::name_start(ch) => Ok(Some(Self::entity([0; 4], 0, ch))),
            Self::Start => Err(ParseError::NotWellFormed),
            Self::Entity { name, len } if xml::name_char(ch) => {
                Ok(Some(Self::entity(name, len, ch)))
            }
            Self::Entity { name, len } if ch == ';' => name
                .get(..len)
                .and_then(|name| std::str::from_utf8(name).ok())
                .and_then(quick_xml::escape::resolve_predefined_entity)
                .map(|_| None)
                .ok_or(ParseError::RestrictedXml),
            Self::Entity { .. } => Err(ParseError::NotWellFormed),
            Self::Number {
                radix: 10,
                code: None,
            } if ch == 'x' => Ok(Some(Self::Number {
                radix: 16,
                code: None,
            })),
            Self::Number {
                code: Some(code), ..
            } if ch == ';' => {
                text(char::from_u32(code).ok_or(ParseError::NotWellFormed)?)?;
                Ok(None)
            }
            Self::Number { radix, code } => {
                let digit = ch.to_digit(radix).ok_or(ParseError::NotWellFormed)?;
                Ok(Some(Self::Number {
                    radix,
                    code: Some(
                        code.unwrap_or(0)
                            .saturating_mul(radix)
                            .saturating_add(digit),
                    ),
                }))
            }
        }
    }

    /// Gives a name that no predefined entity has a length that does not fit.
    fn entity(mut name: [u8; 4], len: usize, ch: char) -> Self {
        let len = match name.get_mut(len) {
            Some(slot) if ch.is_ascii() => {
                *slot = ch as u8;
                len + 1
            }
            _ => name.len() + 1,
        };
        Self::Entity { name, len }
    }
}

/// Counts up to two closing brackets at the end of the text.
fn closing_brackets(brackets: usize, ch: char) -> Result<usize, ParseError> {
    if ch == ']' {
        return Ok((brackets + 1).min(2));
    }
    text(ch).map(|()| 0)
}

fn text(ch: char) -> Result<(), ParseError> {
    if xml::text_char(ch) {
        Ok(())
    } else {
        Err(ParseError::NotWellFormed)
    }
}

fn equals(seen: bool, ch: char) -> Result<State, ParseError> {
    match ch {
        _ if xml_whitespace(ch) => Ok(State::Equals { seen }),
        '=' if !seen => Ok(State::Equals { seen: true }),
        '\'' | '"' if seen => Ok(State::Value { quote: ch }),
        _ => Err(ParseError::NotWellFormed),
    }
}

fn xml_whitespace(ch: char) -> bool {
    u8::try_from(ch).is_ok_and(is_whitespace)
}

#[cfg(test)]
thread_local! {
    pub(super) static COMPARED_NAMES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
