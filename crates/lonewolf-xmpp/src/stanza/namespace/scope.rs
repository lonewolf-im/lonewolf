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
const INLINE_ENTRIES: usize = 8;
const LONG_URI_BYTES: usize = 64;
const GENERATED_WORDS: usize = 8;
const GENERATED_LIMIT: usize = GENERATED_WORDS * u64::BITS as usize;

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
    /// The previous entry for the same prefix, which this one shadows.
    shadowed: usize,
    class: usize,
    /// Neighbours in the list of visible entries with a named prefix and the same URI, newest first.
    newer: usize,
    older: usize,
}

/// Looks entries up by prefix and by URI once a core outgrows a linear scan.
#[derive(Default)]
struct Index<'a> {
    prefixes: HashMap<&'a str, usize>,
    classes: HashMap<&'a str, usize>,
    /// Remembers the class of each long URI by address, so a lookup does not hash it again.
    addresses: HashMap<(usize, usize), usize>,
    newest: Vec<usize>,
}

impl<'a> Index<'a> {
    fn class(&mut self, uri: &str, create: Option<&'a str>) -> Option<usize> {
        let long = uri.len() > LONG_URI_BYTES;
        let address = (uri.as_ptr().addr(), uri.len());
        if long && let Some(class) = self.addresses.get(&address) {
            return Some(*class);
        }
        compared(uri.len());
        let class = match (self.classes.get(uri), create) {
            (Some(class), _) => Some(*class),
            (None, Some(stored)) => {
                let class = self.newest.len();
                self.newest.push(NONE);
                self.classes.insert(stored, class);
                Some(class)
            }
            (None, None) => None,
        };
        if long && let Some(class) = class {
            self.addresses.insert(address, class);
        }
        class
    }

    fn link(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let prefix = entries[index].prefix;
        let shadowed = entries[index].shadowed;
        self.prefixes.insert(prefix, index);
        if prefix.is_empty() {
            return;
        }
        if shadowed != NONE {
            self.unlink(entries, shadowed);
        }
        let uri = entries[index].uri;
        let class = self.class(uri, Some(uri)).unwrap_or(NONE);
        let older = self.newest[class];
        entries[index].class = class;
        entries[index].older = older;
        entries[index].newer = NONE;
        if older != NONE {
            entries[older].newer = index;
        }
        self.newest[class] = index;
    }

    fn unlink(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (class, newer, older) = {
            let entry = &entries[index];
            (entry.class, entry.newer, entry.older)
        };
        if newer == NONE {
            self.newest[class] = older;
        } else {
            entries[newer].older = older;
        }
        if older != NONE {
            entries[older].newer = newer;
        }
    }

    fn relink(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (class, newer, older) = {
            let entry = &entries[index];
            (entry.class, entry.newer, entry.older)
        };
        if newer == NONE {
            self.newest[class] = index;
        } else {
            entries[newer].older = index;
        }
        if older != NONE {
            entries[older].newer = index;
        }
    }

    /// Undoes `link` for the newest entry.
    fn unlink_newest(&mut self, entries: &mut [Entry<'a>], index: usize) {
        let (prefix, shadowed, class, older) = {
            let entry = &entries[index];
            (entry.prefix, entry.shadowed, entry.class, entry.older)
        };
        if !prefix.is_empty() {
            self.newest[class] = older;
            if older != NONE {
                entries[older].newer = NONE;
            }
            if shadowed != NONE {
                self.relink(entries, shadowed);
            }
        }
        if shadowed == NONE {
            self.prefixes.remove(prefix);
        } else {
            self.prefixes.insert(prefix, shadowed);
        }
    }
}

/// Lets a core that holds the chain of an unrelated context serve later siblings with the same tail.
#[derive(Default)]
struct Joins {
    /// Maps the address of each chain node to its entry.
    nodes: HashMap<usize, usize>,
    addresses: Vec<usize>,
    /// Lists the entries with a named prefix that differ from the enclosing element.
    differing: Vec<usize>,
}

/// The bindings of one chain, pushed oldest first.
#[derive(Default)]
struct Core<'a> {
    entries: SmallVec<[Entry<'a>; INLINE_ENTRIES]>,
    index: Option<Box<Index<'a>>>,
    head: Option<usize>,
    rescope: Option<Rescope<'a>>,
    empty: bool,
    generated: [u64; GENERATED_WORDS],
    /// The core that holds the chain of the latest child that does not extend this one.
    alternate: Option<usize>,
    joins: Option<Box<Joins>>,
}

impl<'a> Core<'a> {
    fn empty() -> Self {
        Self {
            empty: true,
            ..Self::default()
        }
    }

    fn alternate() -> Self {
        Self {
            joins: Some(Box::default()),
            ..Self::empty()
        }
    }

    fn push(&mut self, prefix: &'a str, uri: &'a str, node: usize, differs: bool) {
        let shadowed = self.find(prefix);
        let index = self.entries.len();
        self.entries.push(Entry {
            prefix,
            uri,
            shadowed,
            class: NONE,
            newer: NONE,
            older: NONE,
        });
        if let Some(lookup) = &mut self.index {
            lookup.link(&mut self.entries, index);
        } else if self.entries.len() > INLINE_ENTRIES || uri.len() > LONG_URI_BYTES {
            let mut lookup = Box::<Index<'a>>::default();
            for index in 0..self.entries.len() {
                lookup.link(&mut self.entries, index);
            }
            self.index = Some(lookup);
        }
        if let Some(number) = generated_index(prefix)
            && number < GENERATED_LIMIT
        {
            self.generated[number / 64] |= 1 << (number % 64);
        }
        if let Some(joins) = &mut self.joins {
            joins.nodes.insert(node, index);
            joins.addresses.push(node);
            if differs && !prefix.is_empty() {
                joins.differing.push(index);
            }
        }
    }

    fn pop(&mut self) {
        let index = self.entries.len() - 1;
        if let Some(lookup) = &mut self.index {
            lookup.unlink_newest(&mut self.entries, index);
        }
        if let Some(joins) = &mut self.joins {
            if let Some(node) = joins.addresses.pop() {
                joins.nodes.remove(&node);
            }
            if joins.differing.last() == Some(&index) {
                joins.differing.pop();
            }
        }
        let Some(entry) = self.entries.pop() else {
            return;
        };
        if let Some(number) = generated_index(entry.prefix)
            && number < GENERATED_LIMIT
            && entry.shadowed == NONE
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
        self.truncate(mark.entries);
        self.head = mark.head;
        self.rescope = mark.rescope;
        self.empty = mark.empty;
        self.alternate = mark.alternate;
    }

    fn find(&self, prefix: &str) -> usize {
        match &self.index {
            Some(index) => {
                operation();
                index.prefixes.get(prefix).copied().unwrap_or(NONE)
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

    fn default_uri(&self) -> Option<&'a str> {
        let index = self.find("");
        (index != NONE).then(|| substitute(self.rescope, "", self.entries[index].uri))
    }

    fn named_prefix(&mut self, uri: &str) -> Option<&'a str> {
        operation();
        let index = if let Some(lookup) = &mut self.index {
            let class = lookup.class(uri, None)?;
            lookup.newest[class]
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
        while self.find(&format!("ns{index}")) != NONE {
            index += 1;
        }
        index
    }

    /// Finds the entry that the enclosing element resolves for the prefix of `index`.
    fn inherited(&self, index: usize, enclosing: usize) -> Option<usize> {
        let mut parent = self.entries[index].shadowed;
        while parent != NONE && parent >= enclosing {
            operation();
            parent = self.entries[parent].shadowed;
        }
        (parent != NONE).then_some(parent)
    }
}

fn default_declaration<'a>(
    parent: &Core<'a>,
    core: &Core<'a>,
    index: usize,
) -> Option<(&'a str, &'a str)> {
    let value = substitute(core.rescope, "", core.entries[index].uri);
    let inherited = parent.default_uri();
    (!inherited.is_some_and(|inherited| same_uri(inherited, value))).then_some(("", value))
}

/// Holds the first core inline, so the common case builds no vector.
struct Cores<'a> {
    first: Core<'a>,
    rest: Vec<Core<'a>>,
}

impl<'a> Cores<'a> {
    fn new() -> Self {
        Self {
            first: Core::empty(),
            rest: Vec::new(),
        }
    }

    fn len(&self) -> usize {
        1 + self.rest.len()
    }

    fn get(&self, index: usize) -> Option<&Core<'a>> {
        match index {
            0 => Some(&self.first),
            _ => self.rest.get(index - 1),
        }
    }

    fn push(&mut self, core: Core<'a>) {
        self.rest.push(core);
    }

    fn truncate(&mut self, length: usize) {
        self.rest.truncate(length.saturating_sub(1));
    }

    /// Borrows a core and a later one together.
    fn pair(&mut self, lower: usize, upper: usize) -> (&Core<'a>, &mut Core<'a>) {
        if lower == 0 {
            (&self.first, &mut self.rest[upper - 1])
        } else {
            let (before, after) = self.rest.split_at_mut(upper - 1);
            (&before[lower - 1], &mut after[0])
        }
    }
}

impl<'a> std::ops::Index<usize> for Cores<'a> {
    type Output = Core<'a>;

    fn index(&self, index: usize) -> &Core<'a> {
        match index {
            0 => &self.first,
            _ => &self.rest[index - 1],
        }
    }
}

impl std::ops::IndexMut<usize> for Cores<'_> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        match index {
            0 => &mut self.first,
            _ => &mut self.rest[index - 1],
        }
    }
}

pub(in crate::stanza) struct Mark<'a> {
    from: usize,
    target: usize,
    entries: usize,
    head: Option<usize>,
    rescope: Option<Rescope<'a>>,
    empty: bool,
    alternate: Option<usize>,
    cores: usize,
}

enum Relation {
    Extends,
    Alternate(usize),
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
    pending: SmallVec<[&'a Binding; INLINE_ENTRIES]>,
    declared: SmallVec<[(&'a str, &'a str); INLINE_ENTRIES]>,
}

impl Default for Scope<'_> {
    fn default() -> Self {
        Self {
            cores: Cores::new(),
            current: 0,
            pending: SmallVec::new(),
            declared: SmallVec::new(),
        }
    }
}

impl<'a> Scope<'a> {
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
        let from = self.current;
        let core = &self.cores[from];
        let mut mark = Mark {
            from,
            target: from,
            entries: core.entries.len(),
            head: core.head,
            rescope: core.rescope,
            empty: core.empty,
            alternate: core.alternate,
            cores: self.cores.len(),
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
            Relation::Alternate(position) => {
                self.reuse_alternate(&mut mark, position, head, view, arena)?;
            }
            Relation::Unrelated => self.start_alternate(&mut mark, head, view, arena)?,
        }
        Ok(mark)
    }

    /// Restores the scope that was current before the matching `open`.
    pub(in crate::stanza) fn close(&mut self, mark: Mark<'a>) {
        if mark.target == mark.from {
            self.cores[mark.from].restore(&mark);
        }
        self.cores.truncate(mark.cores);
        self.current = mark.from;
    }

    /// Collects the bindings that the chain adds below a node that an existing core holds, nearest first.
    fn collect_added(
        &mut self,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<Relation, HandleError> {
        self.pending.clear();
        let core = &self.cores[self.current];
        let joins = core
            .alternate
            .and_then(|index| self.cores.get(index))
            .and_then(|alternate| alternate.joins.as_deref());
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
            if let Some(position) = joins.and_then(|joins| joins.nodes.get(&node)) {
                relation = Relation::Alternate(*position);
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
        let core = &mut self.cores[mark.from];
        core.rescope = rescope;
        core.head = head;
        core.empty = head.is_none();
        core.alternate = None;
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

    fn reuse_alternate(
        &mut self,
        mark: &mut Mark<'a>,
        position: usize,
        head: Option<usize>,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<(), HandleError> {
        let Some(target) = self.cores[mark.from].alternate else {
            return Ok(());
        };
        self.cores[target].truncate(position + 1);
        self.enter(mark, target, head, view, arena)
    }

    fn start_alternate(
        &mut self,
        mark: &mut Mark<'a>,
        head: Option<usize>,
        view: ContextView<'a>,
        arena: &'a impl ArenaRead,
    ) -> Result<(), HandleError> {
        let kept = self.cores[mark.from].alternate.filter(|_| head.is_some());
        let target = if let Some(target) = kept {
            self.cores[target].truncate(0);
            target
        } else {
            self.cores.push(Core::alternate());
            let target = self.cores.len() - 1;
            if head.is_some() {
                self.cores[mark.from].alternate = Some(target);
                mark.cores = self.cores.len();
            }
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
        let (parent, core) = self.cores.pair(mark.from, target);
        core.alternate = None;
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
        mark.target = target;
        self.current = target;
        self.declare_unrelated(mark);
        Ok(())
    }

    fn declare_added(&mut self, mark: &Mark<'a>) {
        let core = &self.cores[mark.from];
        let added = self.pending.len();
        for position in 0..added {
            let index = mark.entries + added - 1 - position;
            let (prefix, uri) = (core.entries[index].prefix, core.entries[index].uri);
            operation();
            if core.find(prefix) != index {
                continue;
            }
            let value = substitute(core.rescope, prefix, uri);
            let inherited = core.inherited(index, mark.entries);
            if !inherited.is_some_and(|parent| {
                same_uri(
                    substitute(mark.rescope, prefix, core.entries[parent].uri),
                    value,
                )
            }) {
                self.declared.push((prefix, value));
            }
        }
        if mark.head.is_some() && core.rescope != mark.rescope {
            let index = core.find("");
            if index != NONE && index < mark.entries {
                let uri = core.entries[index].uri;
                let value = substitute(core.rescope, "", uri);
                if !same_uri(substitute(mark.rescope, "", uri), value) {
                    self.declared.push(("", value));
                }
            }
        }
    }

    fn declare_unrelated(&mut self, mark: &Mark<'a>) {
        let parent = &self.cores[mark.from];
        let core = &self.cores[mark.target];
        let default = core.find("");
        let mut default_pending = default != NONE;
        let differing = core
            .joins
            .as_deref()
            .map_or(&[][..], |joins| &joins.differing);
        for index in differing.iter().rev() {
            operation();
            if default_pending && default > *index {
                self.declared
                    .extend(default_declaration(parent, core, default));
                default_pending = false;
            }
            let entry = &core.entries[*index];
            if core.find(entry.prefix) == *index {
                self.declared.push((entry.prefix, entry.uri));
            }
        }
        if default_pending {
            self.declared
                .extend(default_declaration(parent, core, default));
        }
    }

    pub(in crate::stanza) fn element_prefix(&mut self, namespace: &str) -> Prefix<'a> {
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
        if same_uri(core.default_uri().unwrap_or(""), namespace) {
            return Prefix::Default;
        }
        match core.named_prefix(namespace) {
            Some(prefix) => Prefix::Named(prefix),
            None => Prefix::Generated(core.first_free(0)),
        }
    }

    pub(in crate::stanza) fn attribute_prefix(
        &mut self,
        namespace: &str,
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
        &self,
        output: &mut impl fmt::Write,
        element_prefix: Prefix<'_>,
        namespace: &str,
        parent_namespace: Option<&str>,
    ) -> Result<(), WriteError> {
        let empty = self.cores[self.current].empty;
        for (prefix, namespace) in &self.declared {
            write_binding(output, prefix, namespace)?;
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
        &self,
        output: &mut W,
        element_prefix: Prefix<'_>,
        namespace: &str,
        parent_namespace: Option<&str>,
    ) -> Result<(), AsyncWriteError> {
        let empty = self.cores[self.current].empty;
        for (prefix, namespace) in &self.declared {
            output.write_all(b" xmlns").await?;
            if !prefix.is_empty() {
                output.write_all(b":").await?;
                output.write_all(prefix.as_bytes()).await?;
            }
            output.write_all(b"=\"").await?;
            xml::escape_async(output, namespace, true).await?;
            output.write_all(b"\"").await?;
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
