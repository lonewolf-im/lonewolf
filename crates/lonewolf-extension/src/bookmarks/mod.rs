// SPDX-License-Identifier: Apache-2.0

//! Conversion rules between the legacy room bookmarks of XEP-0048 and the items of XEP-0402.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, NodeRef};

mod link;

pub(crate) use link::{Link, PrivateBookmarks};

pub const NATIVE_NODE: &str = "urn:xmpp:bookmarks:1";
/// The namespace of the legacy element and the name of the legacy node.
pub const LEGACY_NAMESPACE: &str = "storage:bookmarks";
pub const LEGACY_ELEMENT: &str = "storage";
pub const COMPAT_FEATURE: &str = "urn:xmpp:bookmarks:1#compat";
pub const COMPAT_PEP_FEATURE: &str = "urn:xmpp:bookmarks:1#compat-pep";

/// The fields both formats can express.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Bookmark<'a> {
    pub jid: &'a str,
    pub name: Option<&'a str>,
    pub autojoin: bool,
    pub nick: Option<&'a str>,
    pub password: Option<&'a str>,
}

impl fmt::Debug for Bookmark<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Bookmark")
            .field("autojoin", &self.autojoin)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Change<'a> {
    Add(Bookmark<'a>),
    /// The new payload keeps the `<extensions/>` of the stored one.
    Replace(Bookmark<'a>),
    Remove(&'a str),
}

impl fmt::Debug for Change<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Add(_) => "Add(..)",
            Self::Replace(_) => "Replace(..)",
            Self::Remove(_) => "Remove(..)",
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListMode {
    /// For a client's write: a room without an address is an error.
    Strict,
    /// For stored data: a room without an address is skipped and counted.
    Lenient,
}

/// A legacy list in which each address names one room.
pub struct LegacyList<'a, R: ArenaRead> {
    rooms: Vec<Bookmark<'a>>,
    others: Vec<ElementRef<'a, R>>,
    skipped: usize,
}

impl<'a, R: ArenaRead> LegacyList<'a, R> {
    /// In document order. A repeated address keeps only its last entry, at that entry's position.
    pub fn rooms(&self) -> &[Bookmark<'a>] {
        &self.rooms
    }

    /// The child elements that are not rooms, in document order.
    pub fn others(&self) -> &[ElementRef<'a, R>] {
        &self.others
    }

    pub fn skipped(&self) -> usize {
        self.skipped
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ListError {
    NotALegacyList,
    MissingAddress,
    Access(HandleError),
}

impl fmt::Display for ListError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::NotALegacyList => "element is not a legacy bookmark list",
            Self::MissingAddress => "bookmarked room has no address",
            Self::Access(_) => "bookmark list cannot be read",
        })
    }
}

impl Error for ListError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::NotALegacyList | Self::MissingAddress => None,
            Self::Access(error) => Some(error),
        }
    }
}

impl From<HandleError> for ListError {
    fn from(error: HandleError) -> Self {
        Self::Access(error)
    }
}

pub fn is_legacy_list<R: ArenaRead>(element: &ElementRef<'_, R>) -> bool {
    element.name() == LEGACY_ELEMENT && element.namespace() == LEGACY_NAMESPACE
}

pub fn read_legacy<'a, R: ArenaRead>(
    storage: &ElementRef<'a, R>,
    mode: ListMode,
) -> Result<LegacyList<'a, R>, ListError> {
    if !is_legacy_list(storage) {
        return Err(ListError::NotALegacyList);
    }
    let mut rooms = Vec::new();
    let mut others = Vec::new();
    let mut skipped = 0;
    for node in storage.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if !is_legacy_room(&child) {
            others.push(child);
            continue;
        }
        match child.attribute("jid", "")?.filter(|jid| !jid.is_empty()) {
            Some(jid) => rooms.push(bookmark(jid, &child)?),
            None if mode == ListMode::Strict => return Err(ListError::MissingAddress),
            None => skipped += 1,
        }
    }
    let mut seen = HashSet::with_capacity(rooms.len());
    rooms.reverse();
    rooms.retain(|room| seen.insert(room.jid));
    rooms.reverse();
    Ok(LegacyList {
        rooms,
        others,
        skipped,
    })
}

/// A payload that is not a native conference gives a room with no fields set.
pub fn read_native<'a, R: ArenaRead>(
    id: &'a str,
    payload: &ElementRef<'a, R>,
) -> Result<Bookmark<'a>, HandleError> {
    if payload.name() == "conference" && payload.namespace() == NATIVE_NODE {
        return bookmark(id, payload);
    }
    Ok(Bookmark {
        jid: id,
        name: None,
        autojoin: false,
        nick: None,
        password: None,
    })
}

/// Keeps the `<extensions/>` of the `old` payload.
pub fn native_payload<A: ChunkAllocator, R: ArenaRead>(
    room: &Bookmark<'_>,
    old: Option<&ElementRef<'_, R>>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let extensions = match old {
        Some(old) => old
            .child("extensions", NATIVE_NODE)?
            .map(|extensions| extensions.clone_without_stream_in(arena))
            .transpose()?,
        None => None,
    };
    conference(NATIVE_NODE, None, room, extensions, arena)
}

/// Lists `items` in the given order, then the elements of `stored` that are not rooms.
pub fn legacy_view<'b, A: ChunkAllocator, R: ArenaRead>(
    items: impl IntoIterator<Item = Bookmark<'b>>,
    stored: Option<&ElementRef<'_, R>>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let mut children = Vec::new();
    for room in items {
        children.push(conference(
            LEGACY_NAMESPACE,
            Some(room.jid),
            &room,
            None,
            arena,
        )?);
    }
    if let Some(stored) = stored {
        for node in stored.children()? {
            if let NodeRef::Element(child) = node?
                && !is_legacy_room(&child)
            {
                children.push(child.clone_without_stream_in(arena)?);
            }
        }
    }
    let mut builder = Element::builder_in(LEGACY_ELEMENT, LEGACY_NAMESPACE, arena)?;
    for child in children {
        builder = builder.child(child)?;
    }
    builder.build()
}

#[derive(Debug, Eq, PartialEq)]
pub struct LegacyWrite<'a> {
    /// Additions and replacements in list order, then removals in item order.
    pub changes: Vec<Change<'a>>,
    pub unchanged: usize,
}

/// The changes that make the native `items` hold the rooms of `list` and no others.
pub fn legacy_changes<'a, R: ArenaRead>(
    list: &LegacyList<'a, R>,
    items: &[Bookmark<'a>],
) -> LegacyWrite<'a> {
    let stored: HashMap<&str, &Bookmark<'a>> = items.iter().map(|item| (item.jid, item)).collect();
    let mut changes = Vec::new();
    let mut unchanged = 0;
    for room in list.rooms() {
        match stored.get(room.jid) {
            None => changes.push(Change::Add(*room)),
            Some(&item) if item != room => changes.push(Change::Replace(*room)),
            Some(_) => unchanged += 1,
        }
    }
    let listed: HashSet<&str> = list.rooms().iter().map(|room| room.jid).collect();
    changes.extend(
        items
            .iter()
            .filter(|item| !listed.contains(item.jid))
            .map(|item| Change::Remove(item.jid)),
    );
    LegacyWrite { changes, unchanged }
}

#[derive(Debug, Eq, PartialEq)]
pub struct Import<'a> {
    pub rooms: Vec<Bookmark<'a>>,
    pub skipped: usize,
}

/// The rooms of `list` that no native item id names.
pub fn import_rooms<'a, 'i, R: ArenaRead>(
    list: &LegacyList<'a, R>,
    ids: impl IntoIterator<Item = &'i str>,
) -> Import<'a> {
    let ids: HashSet<&str> = ids.into_iter().collect();
    Import {
        rooms: list
            .rooms()
            .iter()
            .filter(|room| !ids.contains(room.jid))
            .copied()
            .collect(),
        skipped: list.skipped(),
    }
}

fn is_legacy_room<R: ArenaRead>(element: &ElementRef<'_, R>) -> bool {
    element.name() == "conference" && element.namespace() == LEGACY_NAMESPACE
}

fn bookmark<'a, R: ArenaRead>(
    jid: &'a str,
    conference: &ElementRef<'a, R>,
) -> Result<Bookmark<'a>, HandleError> {
    Ok(Bookmark {
        jid,
        name: conference.attribute("name", "")?,
        autojoin: matches!(conference.attribute("autojoin", "")?, Some("1" | "true")),
        nick: child_text(conference, "nick")?,
        password: child_text(conference, "password")?,
    })
}

/// An empty child has empty text. A child that holds elements has no text.
fn child_text<'a, R: ArenaRead>(
    parent: &ElementRef<'a, R>,
    name: &str,
) -> Result<Option<&'a str>, HandleError> {
    let Some(child) = parent.child(name, parent.namespace())? else {
        return Ok(None);
    };
    Ok(match child.text()? {
        Some(text) => Some(text),
        None => child.children()?.next().is_none().then_some(""),
    })
}

fn conference<A: ChunkAllocator>(
    namespace: &str,
    jid: Option<&str>,
    room: &Bookmark<'_>,
    extensions: Option<Element>,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let nick = room
        .nick
        .map(|nick| text_element("nick", namespace, nick, arena))
        .transpose()?;
    let password = room
        .password
        .map(|password| text_element("password", namespace, password, arena))
        .transpose()?;
    let mut builder = Element::builder_in("conference", namespace, arena)?;
    if let Some(name) = room.name {
        builder = builder.attribute("name", "", name)?;
    }
    if room.autojoin {
        builder = builder.attribute("autojoin", "", "true")?;
    }
    if let Some(jid) = jid {
        builder = builder.attribute("jid", "", jid)?;
    }
    for child in [nick, password, extensions].into_iter().flatten() {
        builder = builder.child(child)?;
    }
    builder.build()
}

fn text_element<A: ChunkAllocator>(
    name: &str,
    namespace: &str,
    text: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    Element::builder_in(name, namespace, arena)?
        .text(text)?
        .build()
}

#[cfg(test)]
mod tests;
