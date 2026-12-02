// SPDX-License-Identifier: Apache-2.0

//! Tracks the namespace bindings in scope while the writer walks a tree.
//!
//! Each element pushes only the bindings it adds to its parent's chain, so a writer pass costs time
//! linear in the declarations it writes, whatever the length of the chain.

use std::collections::HashMap;
use std::fmt;

use futures_util::io::{AsyncWrite, AsyncWriteExt};
use lonewolf_util::arena::{ArenaRead, HandleError};
use smallvec::SmallVec;

use super::{Binding, ContextView, Prefix, Rescope};
use crate::stanza::{
    AsyncWriteError, STREAM_NAMESPACE, WriteError, XML_NAMESPACE,
    xml::{self, attribute, attribute_async},
};

const NONE: usize = usize::MAX;
const INLINE_ENTRIES: usize = 6;
const INLINE_DECLARATIONS: usize = 8;
const INDEX_ENTRIES: usize = 16;
const LONG_URI_BYTES: usize = 64;
const GENERATED_WORDS: usize = 2;
const GENERATED_LIMIT: usize = GENERATED_WORDS * u64::BITS as usize;

type Slot = u32;
const NO_SLOT: Slot = Slot::MAX;

fn slot(index: usize) -> Slot {
    if index == NONE {
        NO_SLOT
    } else {
        Slot::try_from(index).unwrap_or(NO_SLOT)
    }
}

fn index_of(slot: Slot) -> usize {
    if slot == NO_SLOT { NONE } else { slot as usize }
}

#[cfg(test)]
thread_local! {
    pub(in crate::stanza) static OPERATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(in crate::stanza) static COMPARED_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn operation() {
    OPERATIONS.with(|operations| operations.set(operations.get() + 1));
}

#[cfg(not(test))]
#[inline(always)]
fn operation() {}

#[cfg(test)]
fn compared(bytes: usize) {
    COMPARED_BYTES.with(|total| total.set(total.get() + bytes));
}

#[cfg(not(test))]
#[inline(always)]
fn compared(_: usize) {}

/// Compares stored URIs by address first, so a long URI that is shared costs nothing to compare.
fn same_uri(left: &str, right: &str) -> bool {
    if std::ptr::eq(left, right) {
        return true;
    }
    if left.len() == right.len() {
        compared(left.len());
    }
    left == right
}

fn substitute<'a>(rescope: Option<Rescope<'a>>, prefix: &str, uri: &'a str) -> &'a str {
    match rescope {
        Some(rescope) if prefix.is_empty() && uri == rescope.from => rescope.to,
        _ => uri,
    }
}

/// Returns the index of a prefix that the writer would generate, such as `ns7`.
fn generated_index(prefix: &str) -> Option<usize> {
    let suffix = prefix.strip_prefix("ns")?;
    let index = suffix.parse::<usize>().ok()?;
    (suffix.len() == (index.checked_ilog10().unwrap_or(0) + 1) as usize).then_some(index)
}

struct Entry<'a> {
    prefix: &'a str,
    uri: &'a str,
    /// The address of the chain node that this entry copies.
    node: usize,
    /// The previous entry for the same prefix, which this one shadows.
    shadowed: Slot,
    class: Slot,
    /// Neighbours in the list of visible entries with a named prefix and the same URI, newest first.
    newer: Slot,
    older: Slot,
}

/// Looks entries up by prefix and by URI once a core outgrows a linear scan.
struct Index<'a> {
    prefixes: HashMap<&'a str, Slot>,
    classes: HashMap<&'a str, Slot>,
    /// Remembers the class of each long URI by address, so a lookup does not hash it again.
    addresses: HashMap<(usize, usize), Slot>,
    newest: Vec<Slot>,
}

impl<'a> Index<'a> {
    fn new(capacity: usize) -> Self {
        Self {
            prefixes: HashMap::with_capacity(capacity),
            classes: HashMap::with_capacity(capacity),
            addresses: HashMap::new(),
            newest: Vec::new(),
        }
    }

    /// Identifies a URI by content. The key of a lookup must outlive the scope, so a temporary
    /// string can never be remembered by its address.
    fn class(&mut self, uri: &'a str, create: bool) -> Option<usize> {
        let long = uri.len() > LONG_URI_BYTES;
        let address = (uri.as_ptr().addr(), uri.len());
        if long && let Some(class) = self.addresses.get(&address) {
            return Some(index_of(*class));
        }
        compared(uri.len());
        let class = match self.classes.get(uri) {
            Some(class) => Some(index_of(*class)),
            None if create => {
                let class = self.newest.len();
                self.newest.push(NO_SLOT);
                self.classes.insert(uri, slot(class));
                Some(class)
            }
            None => None,
        };
        if long && let Some(class) = class {
            self.addresses.insert(address, slot(class));
        }
        class
    }

    fn link(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let prefix = entries[index].prefix;
        let shadowed = index_of(entries[index].shadowed);
        let uri = entries[index].uri;
        self.prefixes.insert(prefix, slot(index));
        let class = self.class(uri, true).unwrap_or(NONE);
        entries[index].class = slot(class);
        if prefix.is_empty() {
            return;
        }
        if shadowed != NONE {
            self.unlink(entries, shadowed);
        }
        let older = index_of(self.newest[class]);
        entries[index].older = slot(older);
        entries[index].newer = NO_SLOT;
        if older != NONE {
            entries[older].newer = slot(index);
        }
        self.newest[class] = slot(index);
    }

    fn unlink(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (class, newer, older) = {
            let entry = &entries[index];
            (
                index_of(entry.class),
                index_of(entry.newer),
                index_of(entry.older),
            )
        };
        if newer == NONE {
            self.newest[class] = slot(older);
        } else {
            entries[newer].older = slot(older);
        }
        if older != NONE {
            entries[older].newer = slot(newer);
        }
    }

    fn relink(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (class, newer, older) = {
            let entry = &entries[index];
            (
                index_of(entry.class),
                index_of(entry.newer),
                index_of(entry.older),
            )
        };
        if newer == NONE {
            self.newest[class] = slot(index);
        } else {
            entries[newer].older = slot(index);
        }
        if older != NONE {
            entries[older].newer = slot(index);
        }
    }

    /// Undoes `link` for the newest entry.
    fn unlink_newest(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (prefix, shadowed, class, older) = {
            let entry = &entries[index];
            (
                entry.prefix,
                index_of(entry.shadowed),
                index_of(entry.class),
                index_of(entry.older),
            )
        };
        if !prefix.is_empty() {
            self.newest[class] = slot(older);
            if older != NONE {
                entries[older].newer = NO_SLOT;
            }
            if shadowed != NONE {
                self.relink(entries, shadowed);
            }
        }
        if shadowed == NONE {
            self.prefixes.remove(prefix);
        } else {
            self.prefixes.insert(prefix, slot(shadowed));
        }
    }
}

struct Nodes(HashMap<usize, Slot>);

/// The bindings of one chain, pushed oldest first.
struct Core<'a> {
    entries: SmallVec<[Entry<'a>; INLINE_ENTRIES]>,
    index: Option<Box<Index<'a>>>,
    head: Option<usize>,
    rescope: Option<Rescope<'a>>,
    empty: bool,
    default: Slot,
    generated: [u64; GENERATED_WORDS],
    /// The core that held the chain of the latest child that did not extend this one.
    /// It can point at a core that was dropped since, so every entry into a core resets it.
    alternate: Slot,
    /// Records the chain nodes and the entries that differ from the enclosing element, so that a
    /// later sibling with the same tail can reuse this core.
    track: bool,
    nodes: Option<Box<Nodes>>,
    differing: SmallVec<[Slot; 4]>,
}

impl<'a> Core<'a> {
    fn new(track: bool) -> Self {
        Self {
            entries: SmallVec::new(),
            index: None,
            head: None,
            rescope: None,
            empty: true,
            default: NO_SLOT,
            generated: [0; GENERATED_WORDS],
            alternate: NO_SLOT,
            track,
            nodes: None,
            differing: SmallVec::new(),
        }
    }

    fn reset(&mut self) {
        self.truncate(0);
        self.head = None;
        self.rescope = None;
        self.empty = true;
        self.default = NO_SLOT;
        self.alternate = NO_SLOT;
    }

    fn push(&mut self, prefix: &'a str, uri: &'a str, node: usize, differs: bool) {
        let shadowed = self.find(prefix);
        let index = self.entries.len();
        self.entries.push(Entry {
            prefix,
            uri,
            node,
            shadowed: slot(shadowed),
            class: NO_SLOT,
            newer: NO_SLOT,
            older: NO_SLOT,
        });
        if let Some(lookup) = &mut self.index {
            lookup.link(&mut self.entries, index);
        } else if self.entries.len() > INDEX_ENTRIES || uri.len() > LONG_URI_BYTES {
            let mut lookup = Box::new(Index::new(self.entries.len() * 2));
            for index in 0..self.entries.len() {
                lookup.link(&mut self.entries, index);
            }
            self.index = Some(lookup);
        }
        if prefix.is_empty() {
            self.default = slot(index);
        }
        if let Some(number) = generated_index(prefix)
            && number < GENERATED_LIMIT
        {
            self.generated[number / 64] |= 1 << (number % 64);
        }
        if self.track {
            self.track_entry(index, node, differs && !prefix.is_empty());
        }
    }

    fn track_entry(&mut self, index: usize, node: usize, differs: bool) {
        if let Some(nodes) = &mut self.nodes {
            nodes.0.insert(node, slot(index));
        } else if self.entries.len() > INDEX_ENTRIES {
            let nodes = self
                .entries
                .iter()
                .enumerate()
                .map(|(index, entry)| (entry.node, slot(index)))
                .collect();
            self.nodes = Some(Box::new(Nodes(nodes)));
        }
        if differs {
            self.differing.push(slot(index));
        }
    }

    fn pop(&mut self) {
        let index = self.entries.len() - 1;
        if let Some(lookup) = &mut self.index {
            lookup.unlink_newest(&mut self.entries, index);
        }
        if self.track {
            if let Some(nodes) = &mut self.nodes {
                nodes.0.remove(&self.entries[index].node);
            }
            if self.differing.last() == Some(&slot(index)) {
                self.differing.pop();
            }
        }
        let Some(entry) = self.entries.pop() else {
            return;
        };
        if entry.prefix.is_empty() {
            self.default = entry.shadowed;
        }
        if let Some(number) = generated_index(entry.prefix)
            && number < GENERATED_LIMIT
            && entry.shadowed == NO_SLOT
        {
            self.generated[number / 64] &= !(1 << (number % 64));
        }
    }

    fn truncate(&mut self, length: usize) {
        while self.entries.len() > length {
            self.pop();
        }
    }

    fn restore(&mut self, mark: &Mark<'a>) {
        self.truncate(mark.entries as usize);
        self.head = mark.head;
        self.rescope = mark.rescope;
        self.empty = mark.empty;
        self.alternate = mark.alternate;
    }

    /// Finds the entry that holds a chain node.
    fn find_node(&self, node: usize) -> Option<usize> {
        operation();
        match &self.nodes {
            Some(nodes) => nodes.0.get(&node).map(|entry| index_of(*entry)),
            None => self.entries.iter().rposition(|entry| {
                operation();
                entry.node == node
            }),
        }
    }

    fn find(&self, prefix: &str) -> usize {
        if prefix.is_empty() {
            return index_of(self.default);
        }
        match &self.index {
            Some(index) => {
                operation();
                index
                    .prefixes
                    .get(prefix)
                    .map_or(NONE, |entry| index_of(*entry))
            }
            None => self
                .entries
                .iter()
                .rposition(|entry| {
                    operation();
                    entry.prefix == prefix
                })
                .unwrap_or(NONE),
        }
    }

    /// Returns the prefix and URI that a declaration writes.
    fn declaration(&self, index: usize) -> (&'a str, &'a str) {
        let entry = &self.entries[index];
        (
            entry.prefix,
            substitute(self.rescope, entry.prefix, entry.uri),
        )
    }

    fn default_uri(&self) -> Option<&'a str> {
        let index = self.find("");
        (index != NONE).then(|| substitute(self.rescope, "", self.entries[index].uri))
    }

    /// Reports whether the default namespace is `namespace`, comparing long URIs by class.
    fn default_is(&mut self, namespace: &'a str) -> bool {
        let index = self.find("");
        if index == NONE {
            return namespace.is_empty();
        }
        let uri = self.entries[index].uri;
        let value = substitute(self.rescope, "", uri);
        if !std::ptr::eq(value, uri) || uri.len() <= LONG_URI_BYTES || namespace.len() != uri.len()
        {
            return same_uri(value, namespace);
        }
        let class = index_of(self.entries[index].class);
        match &mut self.index {
            Some(lookup) => {
                std::ptr::eq(uri, namespace) || lookup.class(namespace, false) == Some(class)
            }
            None => same_uri(uri, namespace),
        }
    }

    fn named_prefix(&mut self, uri: &'a str) -> Option<&'a str> {
        operation();
        let index = if let Some(lookup) = &mut self.index {
            let class = lookup.class(uri, false)?;
            index_of(lookup.newest[class])
        } else {
            (0..self.entries.len()).rev().find(|index| {
                operation();
                let entry = &self.entries[*index];
                !entry.prefix.is_empty()
                    && same_uri(entry.uri, uri)
                    && self.find(entry.prefix) == *index
            })?
        };
        (index != NONE).then(|| self.entries[index].prefix)
    }

    /// Finds the first generated prefix index at or above `start` that no binding in scope uses.
    fn first_free(&self, start: usize) -> usize {
        operation();
        let mut index = start;
        while index < GENERATED_LIMIT {
            let word = index / 64;
            let free = !self.generated[word] >> (index % 64);
            if free != 0 {
                return index + free.trailing_zeros() as usize;
            }
            index = (word + 1) * 64;
        }
        let mut name = [0; 24];
        while self.find(generated_name(index, &mut name)) != NONE {
            index += 1;
        }
        index
    }

    /// Finds the entry that the enclosing element resolves for the prefix of `index`.
    fn inherited(&self, index: usize, enclosing: usize) -> Option<usize> {
        let mut parent = index_of(self.entries[index].shadowed);
        while parent != NONE && parent >= enclosing {
            operation();
            parent = index_of(self.entries[parent].shadowed);
        }
        (parent != NONE).then_some(parent)
    }
}

fn generated_name(index: usize, buffer: &mut [u8; 24]) -> &str {
    let mut digits = [0; 20];
    let mut count = 0;
    let mut rest = index;
    loop {
        digits[count] = b'0' + (rest % 10) as u8;
        count += 1;
        rest /= 10;
        if rest == 0 {
            break;
        }
    }
    buffer[..2].copy_from_slice(b"ns");
    for position in 0..count {
        buffer[2 + position] = digits[count - 1 - position];
    }
    std::str::from_utf8(&buffer[..2 + count]).unwrap_or("")
}

fn declares_default(parent: &Core<'_>, core: &Core<'_>, index: usize) -> bool {
    let value = substitute(core.rescope, "", core.entries[index].uri);
    !parent
        .default_uri()
        .is_some_and(|inherited| same_uri(inherited, value))
}

/// Holds the first two cores inline, so common stanzas build no vector.
struct Cores<'a> {
    inline: [Core<'a>; 2],
    rest: Vec<Core<'a>>,
    len: usize,
}

impl<'a> Cores<'a> {
    fn new() -> Self {
        Self {
            inline: [Core::new(false), Core::new(true)],
            rest: Vec::new(),
            len: 1,
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn get(&self, index: usize) -> Option<&Core<'a>> {
        (index < self.len).then(|| &self[index])
    }

    /// Prepares a core that holds the chain of a context that does not extend its parent's.
    fn push_alternate(&mut self) -> usize {
        let index = self.len;
        if index == 1 {
            self.inline[1].reset();
        } else {
            if let Some(core) = self.rest.get_mut(index - 2) {
                core.reset();
            } else {
                self.rest.push(Core::new(true));
            }
        }
        self.len += 1;
        index
    }

    fn truncate(&mut self, length: usize) {
        self.len = self.len.min(length);
    }

    /// Borrows a core and a later one together.
    fn pair(&mut self, lower: usize, upper: usize) -> (&Core<'a>, &mut Core<'a>) {
        if upper == 1 {
            let [first, second] = &mut self.inline;
            (&*first, second)
        } else if lower < 2 {
            (&self.inline[lower], &mut self.rest[upper - 2])
        } else {
            let (before, after) = self.rest.split_at_mut(upper - 2);
            (&before[lower - 2], &mut after[0])
        }
    }
}

impl<'a> std::ops::Index<usize> for Cores<'a> {
    type Output = Core<'a>;

    fn index(&self, index: usize) -> &Core<'a> {
        if index < 2 {
            &self.inline[index]
        } else {
            &self.rest[index - 2]
        }
    }
}

impl std::ops::IndexMut<usize> for Cores<'_> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        if index < 2 {
            &mut self.inline[index]
        } else {
            &mut self.rest[index - 2]
        }
    }
}

pub(in crate::stanza) struct Mark<'a> {
    from: Slot,
    target: Slot,
    entries: Slot,
    cores: Slot,
    alternate: Slot,
    empty: bool,
    head: Option<usize>,
    rescope: Option<Rescope<'a>>,
    written: u32,
}

enum Relation {
    Extends,
    Alternate { target: usize, position: usize },
    Unrelated,
}

/// The bindings visible to the element that the writer is inside.
///
/// A context that does not extend its parent's chain is held in a separate core, so the parent's
/// bindings stay intact while the child is open. The core that served the latest such child stays
/// available to its siblings, which then pay only for the bindings they add to the shared tail.
pub(in crate::stanza) struct Scope<'a> {
    cores: Cores<'a>,
    current: usize,
    pending: SmallVec<[&'a Binding; INLINE_DECLARATIONS]>,
    declared: SmallVec<[Slot; INLINE_DECLARATIONS]>,
    measuring: bool,
    written: usize,
    widest: usize,
}

impl Default for Scope<'_> {
    fn default() -> Self {
        Self {
            cores: Cores::new(),
            current: 0,
            pending: SmallVec::new(),
            declared: SmallVec::new(),
            measuring: false,
            written: 0,
            widest: 0,
        }
    }
}

impl<'a> Scope<'a> {
    /// Makes the scope count the declarations that the written elements keep in scope.
    pub(in crate::stanza) fn measuring() -> Self {
        Self {
            measuring: true,
            ..Self::default()
        }
    }

    /// Makes the bindings of `view` current and records the declarations that the element writes.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for a handle from another arena.
    pub(in crate::stanza) fn open(
        &mut self,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<Mark<'a>, HandleError> {
        let mark = self.open_context(view, arena)?;
        Ok(mark)
    }

    /// Counts a declaration that the element writes beyond the changed bindings.
    pub(in crate::stanza) fn count_declaration(&mut self) {
        if self.measuring {
            self.count(1);
        }
    }

    fn count(&mut self, declarations: usize) {
        self.written += declarations;
        self.widest = self.widest.max(self.written);
    }

    /// Returns the most declarations that the written elements had in scope at once.
    pub(in crate::stanza) fn widest(&self) -> usize {
        self.widest
    }

    fn open_context(
        &mut self,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<Mark<'a>, HandleError> {
        let from = self.current;
        let core = &self.cores[from];
        let mut mark = Mark {
            from: slot(from),
            target: slot(from),
            entries: slot(core.entries.len()),
            cores: slot(self.cores.len()),
            alternate: core.alternate,
            empty: core.empty,
            written: u32::try_from(self.written).unwrap_or(u32::MAX),
            head: core.head,
            rescope: core.rescope,
        };
        self.declared.clear();
        let head = view
            .context
            .0
            .map(|handle| {
                operation();
                arena
                    .get(handle)
                    .map(|binding| std::ptr::from_ref(binding).addr())
            })
            .transpose()?;
        if head == mark.head && view.rescope == mark.rescope {
            return Ok(mark);
        }
        match self.collect_added(view, arena)? {
            Relation::Extends => self.extend(&mark, head, view.rescope, arena)?,
            Relation::Alternate { target, position } => {
                self.cores[target].truncate(position + 1);
                self.enter(&mut mark, target, head, view, arena)?;
            }
            Relation::Unrelated => self.start_alternate(&mut mark, head, view, arena)?,
        }
        Ok(mark)
    }

    /// Restores the scope that was current before the matching `open`.
    pub(in crate::stanza) fn close(&mut self, mark: Mark<'a>) {
        let from = index_of(mark.from);
        if mark.target == mark.from {
            self.cores[from].restore(&mark);
        }
        self.cores.truncate(index_of(mark.cores));
        self.current = from;
        self.written = mark.written as usize;
    }

    /// Collects the bindings that the chain adds below a node that an existing core holds, nearest first.
    fn collect_added(
        &mut self,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<Relation, HandleError> {
        self.pending.clear();
        let core = &self.cores[self.current];
        let alternate = index_of(core.alternate);
        let alternate = self.cores.get(alternate).filter(|core| core.track);
        let mut relation = if core.head.is_none() {
            Relation::Extends
        } else {
            Relation::Unrelated
        };
        let mut current = view.context;
        while let Some(handle) = current.0 {
            operation();
            let binding = arena.get(handle)?;
            let node = std::ptr::from_ref(binding).addr();
            if Some(node) == core.head {
                relation = Relation::Extends;
                break;
            }
            if let Some(position) = alternate.and_then(|core| core.find_node(node)) {
                relation = Relation::Alternate {
                    target: index_of(core.alternate),
                    position,
                };
                break;
            }
            self.pending.push(binding);
            current = binding.parent;
        }
        Ok(relation)
    }

    fn extend(
        &mut self,
        mark: &Mark<'a>,
        head: Option<usize>,
        rescope: Option<Rescope<'a>>,
        arena: &'a impl ArenaRead,
    ) -> Result<(), HandleError> {
        let core = &mut self.cores[index_of(mark.from)];
        core.rescope = rescope;
        core.head = head;
        core.empty = head.is_none();
        core.alternate = NO_SLOT;
        for binding in self.pending.iter().rev() {
            let node = std::ptr::from_ref(*binding).addr();
            core.push(
                arena.get(binding.prefix)?,
                arena.get(binding.namespace)?,
                node,
                false,
            );
        }
        self.declare_added(mark);
        Ok(())
    }

    fn start_alternate(
        &mut self,
        mark: &mut Mark<'a>,
        head: Option<usize>,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<(), HandleError> {
        let from = index_of(mark.from);
        let kept = index_of(self.cores[from].alternate);
        let target = if self.cores.get(kept).is_some_and(|core| core.track) {
            self.cores[kept].truncate(0);
            kept
        } else {
            let target = self.cores.push_alternate();
            self.cores[from].alternate = slot(target);
            mark.cores = slot(self.cores.len());
            target
        };
        self.enter(mark, target, head, view, arena)
    }

    fn enter(
        &mut self,
        mark: &mut Mark<'a>,
        target: usize,
        head: Option<usize>,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<(), HandleError> {
        let (parent, core) = self.cores.pair(index_of(mark.from), target);
        core.alternate = NO_SLOT;
        core.rescope = view.rescope;
        core.head = head;
        core.empty = head.is_none();
        for binding in self.pending.iter().rev() {
            let node = std::ptr::from_ref(*binding).addr();
            let prefix = arena.get(binding.prefix)?;
            let uri = arena.get(binding.namespace)?;
            let inherited = parent.find(prefix);
            let differs = inherited == NONE || !same_uri(parent.entries[inherited].uri, uri);
            core.push(prefix, uri, node, differs);
        }
        mark.target = slot(target);
        self.current = target;
        self.declare_unrelated(mark);
        Ok(())
    }

    fn declare_added(&mut self, mark: &Mark<'a>) {
        let core = &self.cores[index_of(mark.from)];
        let enclosing = mark.entries as usize;
        let added = self.pending.len();
        for position in 0..added {
            let index = enclosing + added - 1 - position;
            let (prefix, uri) = (core.entries[index].prefix, core.entries[index].uri);
            operation();
            if core.find(prefix) != index {
                continue;
            }
            let value = substitute(core.rescope, prefix, uri);
            let inherited = core.inherited(index, enclosing);
            if !inherited.is_some_and(|parent| {
                same_uri(
                    substitute(mark.rescope, prefix, core.entries[parent].uri),
                    value,
                )
            }) {
                self.declared.push(slot(index));
            }
        }
        if mark.head.is_some() && core.rescope != mark.rescope {
            let index = core.find("");
            if index != NONE && index < enclosing {
                let uri = core.entries[index].uri;
                let value = substitute(core.rescope, "", uri);
                if !same_uri(substitute(mark.rescope, "", uri), value) {
                    self.declared.push(slot(index));
                }
            }
        }
    }

    fn declare_unrelated(&mut self, mark: &Mark<'a>) {
        let parent = &self.cores[index_of(mark.from)];
        let core = &self.cores[index_of(mark.target)];
        let default = core.find("");
        let mut default_pending = default != NONE;
        for index in core.differing.iter().rev().map(|index| index_of(*index)) {
            operation();
            if default_pending && default > index {
                self.declared
                    .extend(declares_default(parent, core, default).then(|| slot(default)));
                default_pending = false;
            }
            if core.find(core.entries[index].prefix) == index {
                self.declared.push(slot(index));
            }
        }
        if default_pending {
            self.declared
                .extend(declares_default(parent, core, default).then(|| slot(default)));
        }
    }

    pub(in crate::stanza) fn rescope(&self) -> Option<Rescope<'a>> {
        self.cores[self.current].rescope
    }

    pub(in crate::stanza) fn element_prefix(&mut self, namespace: &'a str) -> Prefix<'a> {
        let core = &mut self.cores[self.current];
        if namespace == XML_NAMESPACE {
            return Prefix::Named("xml");
        }
        if core.empty {
            return if namespace == STREAM_NAMESPACE {
                Prefix::Named("stream")
            } else {
                Prefix::Default
            };
        }
        if core.default_is(namespace) {
            return Prefix::Default;
        }
        match core.named_prefix(namespace) {
            Some(prefix) => Prefix::Named(prefix),
            None => Prefix::Generated(core.first_free(0)),
        }
    }

    pub(in crate::stanza) fn attribute_prefix(
        &mut self,
        namespace: &'a str,
        index: &mut usize,
    ) -> Prefix<'a> {
        let core = &mut self.cores[self.current];
        if namespace.is_empty() {
            return Prefix::Default;
        }
        if namespace == XML_NAMESPACE {
            return Prefix::Named("xml");
        }
        if let Some(prefix) = core.named_prefix(namespace) {
            return Prefix::Named(prefix);
        }
        *index = core.first_free(*index);
        let prefix = Prefix::Generated(*index);
        *index += 1;
        prefix
    }

    pub(in crate::stanza) fn child_default(
        &self,
        prefix: Prefix<'_>,
        namespace: &'a str,
        parent_namespace: Option<&'a str>,
    ) -> Option<&'a str> {
        if let Some(namespace) = self.cores[self.current].default_uri() {
            return Some(namespace);
        }
        if matches!(prefix, Prefix::Default) {
            Some(namespace)
        } else {
            parent_namespace
        }
    }

    pub(in crate::stanza) fn write(
        &mut self,
        output: &mut impl fmt::Write,
        element_prefix: Prefix<'_>,
        namespace: &str,
        parent_namespace: Option<&str>,
    ) -> Result<(), WriteError> {
        let empty = self.cores[self.current].empty;
        if self.measuring {
            self.count(self.declared.len());
        }
        let core = &self.cores[self.current];
        for declared in &self.declared {
            let (prefix, namespace) = core.declaration(index_of(*declared));
            write_binding(output, prefix, namespace)?;
        }
        if declares_extra(element_prefix, empty, namespace, parent_namespace) {
            self.count_declaration();
        }
        match element_prefix {
            Prefix::Generated(index) => {
                write!(output, " xmlns:ns{index}=\"")?;
                xml::escape(output, namespace, true)?;
                output.write_char('"')?;
            }
            Prefix::Default if empty && Some(namespace) != parent_namespace => {
                attribute(output, "xmlns", namespace)?;
            }
            Prefix::Named("stream") if empty => {
                attribute(output, "xmlns:stream", STREAM_NAMESPACE)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(in crate::stanza) async fn write_async<W: AsyncWrite + Unpin>(
        &mut self,
        output: &mut W,
        element_prefix: Prefix<'_>,
        namespace: &str,
        parent_namespace: Option<&str>,
    ) -> Result<(), AsyncWriteError> {
        let empty = self.cores[self.current].empty;
        if self.measuring {
            self.count(self.declared.len());
        }
        write_declared_async(output, &self.cores[self.current], &self.declared).await?;
        if declares_extra(element_prefix, empty, namespace, parent_namespace) {
            self.count_declaration();
        }
        match element_prefix {
            Prefix::Generated(index) => {
                output.write_all(b" xmlns:ns").await?;
                xml::number_async(output, index).await?;
                output.write_all(b"=\"").await?;
                xml::escape_async(output, namespace, true).await?;
                output.write_all(b"\"").await?;
            }
            Prefix::Default if empty && Some(namespace) != parent_namespace => {
                attribute_async(output, "xmlns", namespace).await?;
            }
            Prefix::Named("stream") if empty => {
                attribute_async(output, "xmlns:stream", STREAM_NAMESPACE).await?;
            }
            _ => {}
        }
        Ok(())
    }
}

/// Reports whether the start tag declares a namespace beyond the changed bindings.
fn declares_extra(
    prefix: Prefix<'_>,
    empty: bool,
    namespace: &str,
    parent_namespace: Option<&str>,
) -> bool {
    match prefix {
        Prefix::Generated(_) => true,
        Prefix::Named("stream") => empty,
        Prefix::Default => empty && Some(namespace) != parent_namespace,
        Prefix::Named(_) => false,
    }
}

async fn write_declared_async<W: AsyncWrite + Unpin>(
    output: &mut W,
    core: &Core<'_>,
    declared: &[Slot],
) -> Result<(), AsyncWriteError> {
    for declared in declared {
        let (prefix, namespace) = core.declaration(index_of(*declared));
        output.write_all(b" xmlns").await?;
        if !prefix.is_empty() {
            output.write_all(b":").await?;
            output.write_all(prefix.as_bytes()).await?;
        }
        output.write_all(b"=\"").await?;
        xml::escape_async(output, namespace, true).await?;
        output.write_all(b"\"").await?;
    }
    Ok(())
}

fn write_binding(output: &mut impl fmt::Write, prefix: &str, namespace: &str) -> fmt::Result {
    output.write_str(" xmlns")?;
    if !prefix.is_empty() {
        output.write_char(':')?;
        output.write_str(prefix)?;
    }
    output.write_str("=\"")?;
    xml::escape(output, namespace, true)?;
    output.write_char('"')
}
