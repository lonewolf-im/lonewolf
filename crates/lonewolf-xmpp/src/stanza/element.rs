// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use futures_util::io::{AsyncWrite, AsyncWriteExt};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, Handle, HandleError};
use smallvec::SmallVec;

use super::namespace::{
    ContextView, Mark, NamespaceContext, NamespaceCopies, Prefix, Rescope, Scope,
};
use super::storage::{SliceBuilder, StoredSlice};
use super::{AsyncWriteError, BuildError, MAX_ELEMENT_DEPTH, MAX_ELEMENT_NODES, WriteError, xml};

#[derive(Clone, Copy)]
struct Name {
    local: Handle<str>,
    namespace: Handle<str>,
}

impl Name {
    fn new<A: ChunkAllocator>(
        local: &str,
        namespace: &str,
        attribute: bool,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        xml::validate_name(local, namespace, attribute)?;
        Ok(Self {
            local: arena.try_alloc_str(local)?,
            namespace: arena.try_alloc_str(namespace)?,
        })
    }

    /// Reuses a namespace URI that the caller already validated and stored.
    fn shared<A: ChunkAllocator>(
        local: &str,
        namespace: Handle<str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        xml::validate_local(local)?;
        Ok(Self {
            local: arena.try_alloc_str(local)?,
            namespace,
        })
    }

    fn copied<'s, A: ChunkAllocator>(
        local: &str,
        namespace: &'s str,
        copies: &mut NamespaceCopies<'s>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        let namespace = copies.intern(namespace, arena)?;
        Self::shared(local, namespace, arena)
    }

    fn matches(
        &self,
        local: &str,
        namespace: &str,
        arena: &impl ArenaRead,
    ) -> Result<bool, HandleError> {
        Ok(arena.get(self.local)? == local && arena.get(self.namespace)? == namespace)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Attribute {
    name: Name,
    value: Handle<str>,
}

impl Attribute {
    fn resolve<'a>(&self, arena: &'a impl ArenaRead) -> Result<AttributeRef<'a>, HandleError> {
        Ok(AttributeRef {
            name: arena.get(self.name.local)?,
            namespace: arena.get(self.name.namespace)?,
            value: arena.get(self.value)?,
        })
    }
}

#[derive(Clone, Copy)]
pub struct AttributeRef<'a> {
    /// Excludes the namespace prefix.
    pub name: &'a str,
    /// Contains the resolved URI, or an empty string for no namespace.
    pub namespace: &'a str,
    pub value: &'a str,
}

#[derive(Clone, Copy)]
enum Node {
    Element(Element),
    Text(Handle<str>),
}

pub enum NodeRef<'a, R: ArenaRead> {
    Element(ElementRef<'a, R>),
    Text(&'a str),
}

#[derive(Clone, Copy)]
struct ElementData {
    name: Name,
    namespaces: NamespaceContext,
    attributes: StoredSlice<Attribute>,
    children: StoredSlice<Node>,
    depth: usize,
    nodes: usize,
}

/// Holds immutable content from one arena without retaining that arena.
#[derive(Clone, Copy)]
pub struct Element {
    data: Handle<ElementData>,
}

impl Element {
    /// Replaces the value of an attribute without a namespace in place, which takes no memory.
    ///
    /// Returns false when the element has no such attribute, or when the new value has another length.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidText`] for invalid XML characters or [`BuildError::Access`] for a different arena.
    pub fn overwrite_attribute<A: ChunkAllocator>(
        self,
        name: &str,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<bool, BuildError> {
        xml::validate_text(value)?;
        for attribute in arena.get(self.data)?.attributes.get(arena)? {
            if attribute.name.matches(name, "", arena)? {
                let stored = attribute.value;
                return Ok(arena.overwrite_str(stored, value)?);
            }
        }
        Ok(false)
    }
}

pub struct ElementRef<'a, R: ArenaRead> {
    handle: Element,
    arena: &'a R,
    data: &'a ElementData,
    name: &'a str,
    namespace: &'a str,
    /// The bindings of the parent that this view was reached through, empty for a view resolved from a handle.
    inherited: NamespaceContext,
}

struct WriteFrame<'a> {
    element: Element,
    namespace: Option<&'a str>,
    prefix: Prefix<'a>,
    mark: Mark<'a>,
    next_child: usize,
}

/// Retains removed or replaced storage until the arena is dropped.
///
/// Failed builds do not reclaim allocations.
pub struct ElementBuilder<'a, A: ChunkAllocator> {
    arena: &'a mut Arena<A>,
    name: Name,
    pub(super) namespaces: NamespaceContext,
    attributes: AttributesBuilder,
    children: SliceBuilder<Node>,
}

pub(crate) struct ElementFrame {
    name: Name,
    pub(super) namespaces: NamespaceContext,
    attributes: AttributesBuilder,
    children: SliceBuilder<Node>,
}

impl ElementFrame {
    pub(super) fn new<A: ChunkAllocator>(
        name: &str,
        namespace: &str,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        Ok(Self {
            name: Name::new(name, namespace, false, arena)?,
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        })
    }

    /// `namespace` must be a stored URI that was validated when it was declared.
    pub(super) fn with_namespace<A: ChunkAllocator>(
        name: &str,
        namespace: Handle<str>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        Ok(Self {
            name: Name::shared(name, namespace, arena)?,
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        })
    }

    pub(crate) fn namespaces(&self) -> NamespaceContext {
        self.namespaces
    }

    pub(crate) fn set_namespaces(&mut self, namespaces: NamespaceContext) {
        self.namespaces = namespaces;
    }

    pub(super) fn attribute<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: &str,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        if self.attributes.find(name, namespace, arena)?.is_some() {
            return Err(BuildError::DuplicateAttribute);
        }
        self.attributes.set(name, namespace, value, arena)
    }

    /// `namespace` must be a stored URI that was validated when it was declared.
    pub(super) fn attribute_with_namespace<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: Handle<str>,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        if self
            .attributes
            .find_stored(name, namespace, arena)?
            .is_some()
        {
            return Err(BuildError::DuplicateAttribute);
        }
        self.attributes
            .push_with_namespace(name, namespace, value, arena)
    }

    pub(super) fn append_attributes_from<'s, A: ChunkAllocator>(
        &mut self,
        values: StoredSlice<Attribute>,
        source: &'s impl ArenaRead,
        copies: &mut NamespaceCopies<'s>,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        self.attributes.append_from(values, source, copies, arena)
    }

    pub(super) fn text<A: ChunkAllocator>(
        &mut self,
        text: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        xml::validate_text(text)?;
        let text = arena.try_alloc_str(text)?;
        self.children.push(Node::Text(text), arena)
    }

    pub(super) fn child<A: ChunkAllocator>(
        &mut self,
        element: Element,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        self.children.push(Node::Element(element), arena)
    }

    pub(super) fn finish<A: ChunkAllocator>(
        self,
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        self.into_builder(arena).build()
    }

    pub(super) fn into_builder<'a, A: ChunkAllocator>(
        self,
        arena: &'a mut Arena<A>,
    ) -> ElementBuilder<'a, A> {
        ElementBuilder {
            arena,
            name: self.name,
            namespaces: self.namespaces,
            attributes: self.attributes,
            children: self.children,
        }
    }
}

impl Element {
    /// Accepts a local XML name without a namespace prefix.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidName`] for an invalid local name,
    /// [`BuildError::InvalidNamespace`] for the reserved `xmlns` URI,
    /// [`BuildError::InvalidText`] for invalid namespace characters, or
    /// [`BuildError::Allocation`] if arena allocation fails.
    pub fn builder_in<'a, A: ChunkAllocator>(
        name: &str,
        namespace: &str,
        arena: &'a mut Arena<A>,
    ) -> Result<ElementBuilder<'a, A>, BuildError> {
        let name = Name::new(name, namespace, false, arena)?;
        Ok(ElementBuilder {
            arena,
            name,
            namespaces: NamespaceContext::default(),
            attributes: AttributesBuilder::new(),
            children: SliceBuilder::new(),
        })
    }

    /// Borrows from the arena that owns this element.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] for a different arena.
    pub fn resolve<'a, R: ArenaRead>(
        &self,
        arena: &'a R,
    ) -> Result<ElementRef<'a, R>, HandleError> {
        self.resolve_within(arena, NamespaceContext::default())
    }

    pub(super) fn resolve_within<'a, R: ArenaRead>(
        &self,
        arena: &'a R,
        inherited: NamespaceContext,
    ) -> Result<ElementRef<'a, R>, HandleError> {
        let data = arena.get(self.data)?;
        Ok(ElementRef {
            handle: *self,
            arena,
            data,
            name: arena.get(data.name.local)?,
            namespace: arena.get(data.name.namespace)?,
            inherited,
        })
    }

    #[cfg(test)]
    pub(super) fn shares_storage_with(
        self,
        other: Self,
        arena: &impl ArenaRead,
    ) -> Result<bool, HandleError> {
        Ok(std::ptr::eq(arena.get(self.data)?, arena.get(other.data)?))
    }

    pub(super) fn rescope_shared_in<'s, A: ChunkAllocator>(
        self,
        from: &str,
        to: Handle<str>,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
    ) -> Result<Element, BuildError> {
        let data = *arena.get(self.data)?;
        if arena.get(data.name.namespace)? != from {
            return Ok(self);
        }
        let namespaces = data.namespaces.rescope_shared_in(from, to, arena, copies)?;
        let mut children = SliceBuilder::from_slice(data.children);
        for index in 0..data.children.get(arena)?.len() {
            if let Node::Element(child) = data.children.get(arena)?[index] {
                let rescoped = child.rescope_shared_in(from, to, arena, copies)?;
                if !std::ptr::eq(arena.get(rescoped.data)?, arena.get(child.data)?) {
                    children.set(index, Node::Element(rescoped), arena)?;
                }
            }
        }
        Ok(Self {
            data: arena.try_alloc(ElementData {
                name: Name {
                    local: data.name.local,
                    namespace: to,
                },
                namespaces,
                children: children.finish(),
                ..data
            })?,
        })
    }

    /// Shares unchanged storage. Edits do not alter the source element.
    ///
    /// # Errors
    ///
    /// Returns [`HandleError::WrongArena`] unless `arena` owns the source.
    pub fn derive_in<'a, A: ChunkAllocator>(
        &self,
        arena: &'a mut Arena<A>,
    ) -> Result<ElementBuilder<'a, A>, HandleError> {
        let data = *arena.get(self.data)?;
        Ok(ElementBuilder {
            arena,
            name: data.name,
            namespaces: data.namespaces,
            attributes: AttributesBuilder::from_slice(data.attributes),
            children: SliceBuilder::from_slice(data.children),
        })
    }
}

impl<'a, R: ArenaRead> ElementRef<'a, R> {
    pub fn handle(&self) -> Element {
        self.handle
    }

    #[cfg(test)]
    pub(super) fn namespaces(&self) -> NamespaceContext {
        self.data.namespaces
    }

    #[cfg(test)]
    pub(super) fn arena(&self) -> &'a R {
        self.arena
    }

    pub fn name(&self) -> &'a str {
        self.name
    }

    pub fn namespace(&self) -> &'a str {
        self.namespace
    }

    /// Preserves attribute insertion order.
    pub fn attributes(
        &self,
    ) -> Result<impl Iterator<Item = Result<AttributeRef<'a>, HandleError>> + 'a, HandleError> {
        attributes(self.data.attributes, self.arena)
    }

    /// Matches a local name and namespace URI, without a namespace prefix.
    pub fn attribute(&self, name: &str, namespace: &str) -> Result<Option<&'a str>, HandleError> {
        for attribute in self.attributes()? {
            let attribute = attribute?;
            if attribute.name == name && attribute.namespace == namespace {
                return Ok(Some(attribute.value));
            }
        }
        Ok(None)
    }

    /// Preserves the order of text and element children.
    pub fn children(
        &self,
    ) -> Result<impl Iterator<Item = Result<NodeRef<'a, R>, HandleError>> + 'a, HandleError> {
        let arena = self.arena;
        let namespaces = self.data.namespaces;
        Ok(self
            .data
            .children
            .get(arena)?
            .iter()
            .map(move |node| match node {
                Node::Element(element) => element
                    .resolve_within(arena, namespaces)
                    .map(NodeRef::Element),
                Node::Text(text) => arena.get(*text).map(NodeRef::Text),
            }))
    }

    /// Returns only the first child with this local name and namespace URI.
    pub fn child(
        &self,
        name: &str,
        namespace: &str,
    ) -> Result<Option<ElementRef<'a, R>>, HandleError> {
        for node in self.children()? {
            if let NodeRef::Element(element) = node?
                && element.name == name
                && element.namespace == namespace
            {
                return Ok(Some(element));
            }
        }
        Ok(None)
    }

    /// Returns text only for an element with one text node and no other nodes.
    pub fn text(&self) -> Result<Option<&'a str>, HandleError> {
        match self.data.children.get(self.arena)? {
            [Node::Text(text)] => self.arena.get(*text).map(Some),
            _ => Ok(None),
        }
    }

    /// Copies all content. The source arena can be dropped after this call.
    pub fn clone_in<A: ChunkAllocator>(&self, arena: &mut Arena<A>) -> Result<Element, BuildError> {
        self.to_builder_in(arena)?.build()
    }

    /// Copies all content like [`Self::clone_in`], without any binding of the stream namespace.
    ///
    /// An element parsed from a stream inherits the stream header's prefix for the stream namespace. A copy written
    /// outside its stanza would declare that prefix on its root, and a copy kept as its own document would carry the
    /// declaration into every stanza built from it. Element and attribute names in the stream namespace keep it under
    /// a generated prefix, but a prefixed name inside an attribute value or text no longer resolves to it.
    pub fn clone_without_stream_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        self.to_builder_with_namespaces(arena, &mut NamespaceCopies::without_stream())?
            .build()
    }

    /// Copies the element with its namespace declarations, but without its attributes and without any binding of the
    /// stream namespace. Its children are `first`, which must be in `arena`, and then copies of the child elements that
    /// `keep` accepts.
    pub fn clone_with_children_in<A: ChunkAllocator>(
        &self,
        first: impl IntoIterator<Item = Element>,
        keep: impl Fn(&Self) -> bool,
        arena: &mut Arena<A>,
    ) -> Result<Element, BuildError> {
        let mut copies = NamespaceCopies::without_stream();
        let namespaces = self
            .data
            .namespaces
            .clone_in(self.arena, arena, &mut copies)?;
        let name = Name::copied(self.name, self.namespace, &mut copies, arena)?;
        let mut children = SliceBuilder::new();
        for child in first {
            children.push(Node::Element(child), arena)?;
        }
        for node in self.children()? {
            if let NodeRef::Element(child) = node?
                && keep(&child)
            {
                let child = child.clone_with_namespaces(arena, &mut copies)?;
                children.push(Node::Element(child), arena)?;
            }
        }
        ElementBuilder {
            arena,
            name,
            namespaces,
            attributes: AttributesBuilder::new(),
            children,
        }
        .build()
    }

    /// Copies all content before applying edits, keeping only the namespace declarations written on this element and
    /// its descendants, and none of the stream namespace.
    ///
    /// A view reached through its parent's children leaves out what it inherits from the parent. A view resolved from
    /// a handle cannot tell, so it keeps every binding outside the stream namespace. Names in a namespace left out
    /// keep it under a generated prefix, but a prefixed name inside an attribute value or text no longer resolves.
    pub fn to_builder_detached_in<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
    ) -> Result<ElementBuilder<'b, A>, BuildError> {
        let mut copies = NamespaceCopies::detached(self.inherited, self.arena)?;
        self.to_builder_with_namespaces(arena, &mut copies)
    }

    /// Returns the bytes that [`Self::write_xml`] spends on this element's root declaring the bindings that
    /// [`Self::to_builder_detached_in`] leaves out.
    pub fn detached_declaration_bytes(&self) -> Result<usize, HandleError> {
        self.data
            .namespaces
            .detached_declaration_bytes(self.inherited, self.arena)
    }

    pub(super) fn rescope_with_namespaces<A: ChunkAllocator>(
        &self,
        from: &'a str,
        to: &'a str,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'a>,
        rescoped: &mut NamespaceCopies<'a>,
    ) -> Result<Element, BuildError> {
        if self.namespace != from || from == to {
            return self.clone_with_namespaces(arena, copies);
        }
        let namespace = rescoped.intern(to, arena)?;
        let mut frame = ElementFrame::with_namespace(self.name, namespace, arena)?;
        frame.namespaces = self
            .data
            .namespaces
            .rescope_in(from, to, self.arena, arena, rescoped)?;
        frame.append_attributes_from(self.data.attributes, self.arena, copies, arena)?;
        for node in self.children()? {
            match node? {
                NodeRef::Element(element) => {
                    let child =
                        element.rescope_with_namespaces(from, to, arena, copies, rescoped)?;
                    frame.child(child, arena)?;
                }
                NodeRef::Text(text) => frame.text(text, arena)?,
            }
        }
        frame.finish(arena)
    }

    /// Copies all content into the destination before applying edits.
    pub fn to_builder_in<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
    ) -> Result<ElementBuilder<'b, A>, BuildError> {
        self.to_builder_with_namespaces(arena, &mut NamespaceCopies::default())
    }

    pub(super) fn clone_with_namespaces<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'a>,
    ) -> Result<Element, BuildError> {
        self.to_builder_with_namespaces(arena, copies)?.build()
    }

    /// Copies the element without bindings that the writer would not emit under `parent`.
    pub(super) fn clone_within_in<A: ChunkAllocator>(
        &self,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'a>,
        source_parent: NamespaceContext,
        parent: NamespaceContext,
    ) -> Result<Element, BuildError> {
        let namespaces = self.data.namespaces.copy_within_in(
            self.arena,
            source_parent,
            arena,
            copies,
            parent,
        )?;
        let name = Name::copied(self.name, self.namespace, copies, arena)?;
        let attributes =
            AttributesBuilder::copy_from(self.data.attributes, self.arena, copies, arena)?;
        let mut children = SliceBuilder::new();
        for node in self.children()? {
            let node = match node? {
                NodeRef::Element(element) => Node::Element(element.clone_within_in(
                    arena,
                    copies,
                    self.data.namespaces,
                    namespaces,
                )?),
                NodeRef::Text(text) => Node::Text(arena.try_alloc_str(text)?),
            };
            children.push(node, arena)?;
        }
        ElementBuilder {
            arena,
            name,
            namespaces,
            attributes,
            children,
        }
        .build()
    }

    fn to_builder_with_namespaces<'b, A: ChunkAllocator>(
        &self,
        arena: &'b mut Arena<A>,
        copies: &mut NamespaceCopies<'a>,
    ) -> Result<ElementBuilder<'b, A>, BuildError> {
        let namespaces = self.data.namespaces.clone_in(self.arena, arena, copies)?;
        let name = Name::copied(self.name, self.namespace, copies, arena)?;
        let attributes =
            AttributesBuilder::copy_from(self.data.attributes, self.arena, copies, arena)?;
        let mut children = SliceBuilder::new();
        for node in self.children()? {
            let node = match node? {
                NodeRef::Element(element) => {
                    Node::Element(element.clone_with_namespaces(arena, copies)?)
                }
                NodeRef::Text(text) => Node::Text(arena.try_alloc_str(text)?),
            };
            children.push(node, arena)?;
        }
        Ok(ElementBuilder {
            arena,
            name,
            namespaces,
            attributes,
            children,
        })
    }

    /// Writes namespace declarations without requiring an enclosing element.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Access`] for an unresolved handle or
    /// [`WriteError::Output`] if the destination rejects a write. Either error
    /// can leave partial XML in `output`.
    pub fn write_xml(&self, output: &mut impl fmt::Write) -> Result<(), WriteError> {
        self.write_in(output, None, &mut Scope::default(), None)
    }

    /// Writes XML without flushing the destination.
    ///
    /// # Errors
    ///
    /// Access or I/O errors can leave partial XML in `output`.
    pub async fn write_xml_async<W: AsyncWrite + Unpin>(
        &self,
        output: &mut W,
    ) -> Result<(), AsyncWriteError> {
        self.write_in_async(output, None, &mut Scope::default(), None)
            .await
    }

    pub(super) fn size(&self) -> (usize, usize) {
        (self.data.depth, self.data.nodes)
    }

    /// Subtracts the cost of this element and its descendants, stopping when `remaining` runs out.
    ///
    /// Returns `false` once the cost passes `remaining`, without visiting the rest.
    pub(super) fn spend(
        &self,
        remaining: &mut usize,
        element: usize,
        attribute: usize,
    ) -> Result<bool, HandleError> {
        let attributes = self.data.attributes.get(self.arena)?.len();
        let cost = element.saturating_add(attribute.saturating_mul(attributes));
        if *remaining < cost {
            *remaining = 0;
            return Ok(false);
        }
        *remaining -= cost;
        for node in self.children()? {
            if let NodeRef::Element(child) = node?
                && !child.spend(remaining, element, attribute)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn write_in<'s>(
        &self,
        output: &mut impl fmt::Write,
        parent_namespace: Option<&'s str>,
        scope: &mut Scope<'s>,
        rescope: Option<Rescope<'s>>,
    ) -> Result<(), WriteError>
    where
        'a: 's,
    {
        let mark = scope.open(
            ContextView {
                context: self.data.namespaces,
                rescope,
            },
            self.arena,
        )?;
        let effective_namespace = rescope.map_or(self.namespace, |rescope| rescope.to);
        let prefix = scope.element_prefix(effective_namespace);
        output.write_char('<')?;
        prefix.write(output)?;
        output.write_str(self.name)?;
        scope.write(output, prefix, effective_namespace, parent_namespace)?;
        write_attributes(self.data.attributes, scope, prefix, self.arena, output)?;
        let children = self.data.children.get(self.arena)?;
        if children.is_empty() {
            output.write_str("/>")?;
            scope.close(mark);
            return Ok(());
        }
        output.write_char('>')?;
        let namespace = scope.child_default(prefix, effective_namespace, parent_namespace);
        for child in self.children()? {
            match child? {
                NodeRef::Element(element) => {
                    let child_rescope =
                        rescope.filter(|rescope| element.namespace() == rescope.from);
                    element.write_in(output, namespace, scope, child_rescope)?
                }
                NodeRef::Text(text) => xml::escape(output, text, false)?,
            }
        }
        output.write_str("</")?;
        prefix.write(output)?;
        output.write_str(self.name)?;
        output.write_char('>')?;
        scope.close(mark);
        Ok(())
    }

    pub(super) async fn write_in_async<'n, W: AsyncWrite + Unpin>(
        &self,
        output: &mut W,
        parent_namespace: Option<&'n str>,
        scope: &mut Scope<'n>,
        rescope: Option<Rescope<'n>>,
    ) -> Result<(), AsyncWriteError>
    where
        'a: 'n,
    {
        let mut frames = SmallVec::<[WriteFrame<'n>; 5]>::new();
        let root = self.handle.resolve(self.arena)?;
        if let Some((namespace, prefix, mark)) =
            write_start_async(&root, output, parent_namespace, scope, rescope).await?
        {
            frames.push(WriteFrame {
                element: self.handle,
                namespace,
                prefix,
                mark,
                next_child: 0,
            });
        }
        while let Some(frame) = frames.last_mut() {
            let element = frame.element.resolve(self.arena)?;
            let children = element.data.children.get(self.arena)?;
            if let Some(child) = children.get(frame.next_child) {
                frame.next_child += 1;
                let namespace = frame.namespace;
                match child {
                    Node::Element(child) => {
                        let view = child.resolve(self.arena)?;
                        let child_rescope = scope
                            .rescope()
                            .filter(|rescope| view.namespace() == rescope.from);
                        if let Some((child_namespace, prefix, mark)) =
                            write_start_async(&view, output, namespace, scope, child_rescope)
                                .await?
                        {
                            frames.push(WriteFrame {
                                element: *child,
                                namespace: child_namespace,
                                prefix,
                                mark,
                                next_child: 0,
                            });
                        }
                    }
                    Node::Text(text) => {
                        xml::escape_async(output, self.arena.get(*text)?, false).await?;
                    }
                }
            } else {
                write_end_async(&element, output, frame.prefix).await?;
                if let Some(frame) = frames.pop() {
                    scope.close(frame.mark);
                }
            }
        }
        Ok(())
    }
}

/// Writes the start tag and returns the open scope, or `None` after closing an empty element.
async fn write_start_async<'n, R: ArenaRead, W: AsyncWrite + Unpin>(
    element: &ElementRef<'n, R>,
    output: &mut W,
    parent_namespace: Option<&'n str>,
    scope: &mut Scope<'n>,
    rescope: Option<Rescope<'n>>,
) -> Result<Option<(Option<&'n str>, Prefix<'n>, Mark<'n>)>, AsyncWriteError> {
    let mark = scope.open(
        ContextView {
            context: element.data.namespaces,
            rescope,
        },
        element.arena,
    )?;
    let effective_namespace = rescope.map_or(element.namespace, |rescope| rescope.to);
    let prefix = scope.element_prefix(effective_namespace);
    output.write_all(b"<").await?;
    prefix.write_async(output).await?;
    output.write_all(element.name.as_bytes()).await?;
    scope
        .write_async(output, prefix, effective_namespace, parent_namespace)
        .await?;
    write_attributes_async(
        element.data.attributes,
        scope,
        prefix,
        element.arena,
        output,
    )
    .await?;
    if element.data.children.get(element.arena)?.is_empty() {
        output.write_all(b"/>").await?;
        scope.close(mark);
        return Ok(None);
    }
    output.write_all(b">").await?;
    let namespace = scope.child_default(prefix, effective_namespace, parent_namespace);
    Ok(Some((namespace, prefix, mark)))
}

async fn write_end_async<R: ArenaRead, W: AsyncWrite + Unpin>(
    element: &ElementRef<'_, R>,
    output: &mut W,
    prefix: Prefix<'_>,
) -> Result<(), AsyncWriteError> {
    output.write_all(b"</").await?;
    prefix.write_async(output).await?;
    output.write_all(element.name.as_bytes()).await?;
    output.write_all(b">").await?;
    Ok(())
}

impl<A: ChunkAllocator> ElementBuilder<'_, A> {
    /// Replaces a matching attribute without changing its position.
    ///
    /// Matches local names and namespace URIs, without namespace prefixes.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidName`] for an invalid local name,
    /// [`BuildError::InvalidNamespace`] for a reserved namespace declaration,
    /// [`BuildError::InvalidText`] for invalid XML characters,
    /// [`BuildError::Access`] for an unresolved handle, or
    /// [`BuildError::Allocation`] if arena allocation fails.
    pub fn attribute(
        mut self,
        name: &str,
        namespace: &str,
        value: &str,
    ) -> Result<Self, BuildError> {
        self.attributes.set(name, namespace, value, self.arena)?;
        Ok(self)
    }

    pub fn remove_attribute(mut self, name: &str, namespace: &str) -> Result<Self, BuildError> {
        self.attributes.remove(name, namespace, self.arena)?;
        Ok(self)
    }

    /// Appends a separate text node, ignoring empty strings.
    ///
    /// Consecutive calls do not merge nodes, so [`ElementRef::text`] returns
    /// `None` when more than one nonempty string has been appended.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::InvalidText`] for invalid XML characters,
    /// [`BuildError::Access`] for an unresolved handle, or
    /// [`BuildError::Allocation`] if arena allocation fails.
    pub fn text(mut self, text: &str) -> Result<Self, BuildError> {
        xml::validate_text(text)?;
        if !text.is_empty() {
            let text = self.arena.try_alloc_str(text)?;
            self.children.push(Node::Text(text), self.arena)?;
        }
        Ok(self)
    }

    /// Shares the child's storage; the child must belong to this arena.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::Access`] for a different arena or
    /// [`BuildError::Allocation`] if the child list cannot grow.
    pub fn child(mut self, element: Element) -> Result<Self, BuildError> {
        element.resolve(self.arena)?;
        self.children.push(Node::Element(element), self.arena)?;
        Ok(self)
    }

    /// Removes all matching direct elements while retaining text nodes.
    pub fn remove_children(mut self, name: &str, namespace: &str) -> Result<Self, BuildError> {
        self.children.retain(self.arena, |node, arena| match node {
            Node::Element(element) => arena
                .get(element.data)?
                .name
                .matches(name, namespace, arena)
                .map(|matches| !matches),
            Node::Text(_) => Ok(true),
        })?;
        Ok(self)
    }

    pub fn clear_children(mut self) -> Self {
        self.children = SliceBuilder::new();
        self
    }

    /// Checks tree limits with each shared subtree counted at every occurrence.
    ///
    /// # Errors
    ///
    /// Returns [`BuildError::TreeLimitExceeded`] above [`MAX_ELEMENT_DEPTH`] or
    /// [`MAX_ELEMENT_NODES`], [`BuildError::Access`] for an unresolved handle,
    /// or [`BuildError::Allocation`] if arena allocation fails.
    pub fn build(self) -> Result<Element, BuildError> {
        let mut depth = 1;
        let mut nodes = 1;
        for child in self.children.as_slice(self.arena)? {
            let (child_depth, child_nodes) = match child {
                Node::Element(element) => element.resolve(self.arena)?.size(),
                Node::Text(_) => (0, 1),
            };
            depth = depth.max(child_depth + 1);
            nodes += child_nodes;
            if depth > MAX_ELEMENT_DEPTH || nodes > MAX_ELEMENT_NODES {
                return Err(BuildError::TreeLimitExceeded);
            }
        }
        Ok(Element {
            data: self.arena.try_alloc(ElementData {
                name: self.name,
                namespaces: self.namespaces,
                attributes: self.attributes.finish(),
                children: self.children.finish(),
                depth,
                nodes,
            })?,
        })
    }
}

pub(super) struct AttributesBuilder {
    values: SliceBuilder<Attribute>,
}

impl AttributesBuilder {
    pub(super) fn new() -> Self {
        Self {
            values: SliceBuilder::new(),
        }
    }

    pub(super) fn from_slice(values: StoredSlice<Attribute>) -> Self {
        Self {
            values: SliceBuilder::from_slice(values),
        }
    }

    pub(super) fn set<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: &str,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        xml::validate_name(name, namespace, true)?;
        xml::validate_text(value)?;
        let index = self.find(name, namespace, arena)?;
        let stored_name = match index {
            Some(index) => self.values.as_slice(arena)?[index].name,
            None => Name::new(name, namespace, true, arena)?,
        };
        let value = Attribute {
            name: stored_name,
            value: arena.try_alloc_str(value)?,
        };
        match index {
            Some(index) => self.values.set(index, value, arena),
            None => self.values.push(value, arena),
        }
    }

    pub(super) fn push_with_namespace<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: Handle<str>,
        value: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        xml::validate_text(value)?;
        let value = Attribute {
            name: Name::shared(name, namespace, arena)?,
            value: arena.try_alloc_str(value)?,
        };
        self.values.push(value, arena)
    }

    pub(super) fn find_stored(
        &self,
        name: &str,
        namespace: Handle<str>,
        arena: &impl ArenaRead,
    ) -> Result<Option<usize>, HandleError> {
        let namespace = arena.get(namespace)?;
        self.find(name, namespace, arena)
    }

    pub(super) fn remove<A: ChunkAllocator>(
        &mut self,
        name: &str,
        namespace: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        if let Some(index) = self.find(name, namespace, arena)? {
            self.values.remove(index, arena)?;
        }
        Ok(())
    }

    pub(super) fn find(
        &self,
        name: &str,
        namespace: &str,
        arena: &impl ArenaRead,
    ) -> Result<Option<usize>, HandleError> {
        for (index, value) in self.values.as_slice(arena)?.iter().enumerate() {
            if value.name.matches(name, namespace, arena)? {
                return Ok(Some(index));
            }
        }
        Ok(None)
    }

    pub(super) fn copy_from<'s, A: ChunkAllocator>(
        values: StoredSlice<Attribute>,
        source: &'s impl ArenaRead,
        copies: &mut NamespaceCopies<'s>,
        arena: &mut Arena<A>,
    ) -> Result<Self, BuildError> {
        let mut result = Self::new();
        result.append_from(values, source, copies, arena)?;
        Ok(result)
    }

    /// Incoming attribute names must be unique and absent from this builder.
    pub(super) fn append_from<'s, A: ChunkAllocator>(
        &mut self,
        values: StoredSlice<Attribute>,
        source: &'s impl ArenaRead,
        copies: &mut NamespaceCopies<'s>,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        for value in values.get(source)? {
            let value = value.resolve(source)?;
            let value = Attribute {
                name: Name::copied(value.name, value.namespace, copies, arena)?,
                value: arena.try_alloc_str(value.value)?,
            };
            self.values.push(value, arena)?;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> StoredSlice<Attribute> {
        self.values.finish()
    }
}

pub(super) fn attributes<'a>(
    values: StoredSlice<Attribute>,
    arena: &'a impl ArenaRead,
) -> Result<impl Iterator<Item = Result<AttributeRef<'a>, HandleError>> + 'a, HandleError> {
    Ok(values
        .get(arena)?
        .iter()
        .map(move |attribute| attribute.resolve(arena)))
}

pub(super) fn write_attributes<'a>(
    values: StoredSlice<Attribute>,
    scope: &mut Scope<'a>,
    element_prefix: Prefix<'_>,
    arena: &'a impl ArenaRead,
    output: &mut impl fmt::Write,
) -> Result<(), WriteError> {
    let mut generated = match element_prefix {
        Prefix::Generated(index) => index + 1,
        _ => 0,
    };
    for (index, value) in attributes(values, arena)?.enumerate() {
        let value = value?;
        generated = generated.max(index);
        let prefix = scope.attribute_prefix(value.namespace, &mut generated);
        if let Prefix::Generated(index) = prefix {
            scope.count_declaration();
            write!(output, " xmlns:ns{index}=\"")?;
            xml::escape(output, value.namespace, true)?;
            output.write_char('"')?;
        }
        output.write_char(' ')?;
        prefix.write(output)?;
        output.write_str(value.name)?;
        output.write_str("=\"")?;
        xml::escape(output, value.value, true)?;
        output.write_char('"')?;
    }
    Ok(())
}

pub(super) async fn write_attributes_async<'a, W: AsyncWrite + Unpin>(
    values: StoredSlice<Attribute>,
    scope: &mut Scope<'a>,
    element_prefix: Prefix<'_>,
    arena: &'a impl ArenaRead,
    output: &mut W,
) -> Result<(), AsyncWriteError> {
    let mut generated = match element_prefix {
        Prefix::Generated(index) => index + 1,
        _ => 0,
    };
    for (index, value) in attributes(values, arena)?.enumerate() {
        let value = value?;
        generated = generated.max(index);
        let prefix = scope.attribute_prefix(value.namespace, &mut generated);
        if let Prefix::Generated(index) = prefix {
            scope.count_declaration();
            output.write_all(b" xmlns:ns").await?;
            xml::number_async(output, index).await?;
            output.write_all(b"=\"").await?;
            xml::escape_async(output, value.namespace, true).await?;
            output.write_all(b"\"").await?;
        }
        output.write_all(b" ").await?;
        prefix.write_async(output).await?;
        output.write_all(value.name.as_bytes()).await?;
        output.write_all(b"=\"").await?;
        xml::escape_async(output, value.value, true).await?;
        output.write_all(b"\"").await?;
    }
    Ok(())
}

impl fmt::Debug for Element {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Element").finish_non_exhaustive()
    }
}

impl<R: ArenaRead> fmt::Debug for ElementRef<'_, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("ElementRef").finish_non_exhaustive()
    }
}

impl fmt::Debug for AttributeRef<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AttributeRef")
            .finish_non_exhaustive()
    }
}

impl<R: ArenaRead> fmt::Debug for NodeRef<'_, R> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("NodeRef").finish_non_exhaustive()
    }
}
