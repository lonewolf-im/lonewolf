// SPDX-License-Identifier: Apache-2.0

//! Reads and writes native payloads without building their `<extensions/>`, which can hold thousands of elements.

use std::fmt;

use lonewolf_xmpp::parser::{Outline, ParseError};
use lonewolf_xmpp::stanza::escape;

use super::{Bookmark, NATIVE_NODE};

const DECLARATION: &str = " xmlns=\"urn:xmpp:bookmarks:1\"";
const DIRECTIVES: &str = " xml:lang=\"\" xml:space=\"default\"";

/// A stored payload with its nick, its password and its extensions.
pub struct NativePayload<'a>(Outline<'a, 3>);

impl<'a> NativePayload<'a> {
    pub fn read(xml: &'a str) -> Result<Self, ParseError> {
        Outline::read(xml, NATIVE_NODE, ["nick", "password", "extensions"]).map(Self)
    }

    /// The payload without anything that a list does not show.
    pub fn shared_fields(&self) -> String {
        let Self(outline) = self;
        let [nick, password, _] = outline.children;
        // One that holds elements has no text.
        let [nick, password] = [nick, password].map(|child| {
            child
                .filter(|child| !child.has_elements)
                .map_or("", |child| child.xml)
        });
        [outline.start_tag, nick, password, outline.end_tag].concat()
    }
}

/// Writes the payload of a room. It keeps the `<extensions/>` of the `old` one as they are written, with the namespace
/// declarations and the language around them.
pub fn native_payload(
    room: &Bookmark<'_>,
    old: Option<&NativePayload<'_>>,
) -> Result<String, fmt::Error> {
    let old = old
        .map(|NativePayload(old)| old)
        .filter(|old| old.name == "conference" && &*old.namespace == NATIVE_NODE);
    let (prefix, declarations, directives, extensions) = match old {
        Some(old) => (
            old.prefix,
            &*old.declarations,
            &*old.directives,
            old.children[2].map_or("", |extensions| extensions.xml),
        ),
        None => ("", DECLARATION, DIRECTIVES, ""),
    };
    let mut xml = String::with_capacity(extensions.len() + 256);
    xml.extend(["<", prefix, "conference", declarations]);
    if let Some(name) = room.name {
        xml.push_str(" name=\"");
        escape(&mut xml, name, true)?;
        xml.push('"');
    }
    if room.autojoin {
        xml.push_str(" autojoin=\"true\"");
    }
    xml.push_str(directives);
    if room.nick.is_none() && room.password.is_none() && extensions.is_empty() {
        xml.push_str("/>");
        return Ok(xml);
    }
    xml.push('>');
    for (name, text) in [("nick", room.nick), ("password", room.password)] {
        if let Some(text) = text {
            xml.extend(["<", prefix, name, ">"]);
            escape(&mut xml, text, false)?;
            xml.extend(["</", prefix, name, ">"]);
        }
    }
    xml.extend([extensions, "</", prefix, "conference>"]);
    Ok(xml)
}
