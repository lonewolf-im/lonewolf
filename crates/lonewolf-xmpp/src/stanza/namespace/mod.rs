// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;

use futures_util::io::{AsyncWrite, AsyncWriteExt};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, Handle, HandleError};
use smallvec::SmallVec;

use super::{
    AsyncWriteError, BuildError, CLIENT_NAMESPACE, COMPONENT_ACCEPT_NAMESPACE, SERVER_NAMESPACE,
    STREAM_NAMESPACE, xml,
};

#[cfg(test)]
mod contexts;
#[cfg(test)]
mod cost;
#[cfg(test)]
mod differential;
#[cfg(test)]
mod oracle;
mod scope;

pub(super) use scope::{Mark, Scope};

#[derive(Clone, Copy, Default)]
pub(crate) struct NamespaceContext(Option<Handle<Binding>>);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Rescope<'n> {
    pub(super) from: &'n str,
    pub(super) to: &'n str,
}

#[derive(Clone, Copy)]
pub(super) struct ContextView<'n> {
    pub(super) context: NamespaceContext,
    pub(super) rescope: Option<Rescope<'n>>,
}

#[derive(Clone, Copy)]
struct Binding {
    parent: NamespaceContext,
    prefix: Handle<str>,
    namespace: Handle<str>,
}

type StringKey = (usize, usize);

/// A default declaration of a stanza namespace is written differently when a stream re-scopes it,
/// so dropping a redundant one could change the order of the declarations that are written.
fn is_stanza_namespace(namespace: &str) -> bool {
    matches!(
        namespace,
        CLIENT_NAMESPACE | SERVER_NAMESPACE | COMPONENT_ACCEPT_NAMESPACE
    )
}

/// Returns the bytes that the writer spends on a declaration.
pub(crate) fn declaration_len(prefix: &str, namespace: &str) -> usize {
    let name = if prefix.is_empty() {
        0
    } else {
        prefix.len() + 1
    };
    " xmlns=\"\"".len() + name + xml::escaped_len(namespace, true)
}

/// Remembers copies of source storage; it cannot outlive the borrow of the source it copies.
#[derive(Default)]
pub(super) struct NamespaceCopies<'s> {
    inline: SmallVec<[(*const Binding, Handle<Binding>); 8]>,
    copied: Option<HashMap<*const Binding, Handle<Binding>>>,
    strings: SmallVec<[(StringKey, Handle<str>); 4]>,
    interned: Option<HashMap<StringKey, Handle<str>>>,
    without_stream: bool,
    boundary: Option<*const Binding>,
    source: PhantomData<&'s ()>,
}

impl<'s> NamespaceCopies<'s> {
    /// Copies that leave out every binding of the stream namespace.
    pub(super) fn without_stream() -> Self {
        Self {
            without_stream: true,
            ..Self::default()
        }
    }

    /// Copies that leave out every binding of the stream namespace and every binding of `inherited`.
    pub(super) fn detached(
        inherited: NamespaceContext,
        source: &impl ArenaRead,
    ) -> Result<Self, HandleError> {
        Ok(Self {
            without_stream: true,
            boundary: inherited.head(source)?,
            ..Self::default()
        })
    }

    /// Copies each distinct source string once, identified by its address in the source arena.
    ///
    /// Source strings that share storage share one copy.
    pub(super) fn intern<A: ChunkAllocator>(
        &mut self,
        value: &'s str,
        arena: &mut Arena<A>,
    ) -> Result<Handle<str>, BuildError> {
        let key = (value.as_ptr() as usize, value.len());
        let known = match &self.interned {
            Some(map) => map.get(&key).copied(),
            None => self
                .strings
                .iter()
                .find_map(|(source, copied)| (*source == key).then_some(*copied)),
        };
        if let Some(copied) = known {
            return Ok(copied);
        }
        let copied = arena.try_alloc_str(value)?;
        if let Some(map) = &mut self.interned {
            map.insert(key, copied);
        } else if self.strings.len() < 4 {
            self.strings.push((key, copied));
        } else {
            let mut map = HashMap::with_capacity(5);
            map.extend(self.strings.drain(..));
            map.insert(key, copied);
            self.interned = Some(map);
        }
        Ok(copied)
    }

    fn get(&self, original: *const Binding) -> Option<Handle<Binding>> {
        match &self.copied {
            Some(copied) => copied.get(&original).copied(),
            None => self
                .inline
                .iter()
                .find_map(|(source, copied)| (*source == original).then_some(*copied)),
        }
    }

    fn insert(&mut self, original: *const Binding, copied: Handle<Binding>) {
        if let Some(map) = &mut self.copied {
            map.insert(original, copied);
        } else if let Some((_, value)) = self
            .inline
            .iter_mut()
            .find(|(source, _)| *source == original)
        {
            *value = copied;
        } else if self.inline.len() < 8 {
            self.inline.push((original, copied));
        } else {
            let mut map = HashMap::with_capacity(9);
            map.extend(self.inline.drain(..));
            map.insert(original, copied);
            self.copied = Some(map);
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Prefix<'a> {
    Default,
    Named(&'a str),
    Generated(usize),
}

impl Prefix<'_> {
    pub(super) fn write(self, output: &mut impl fmt::Write) -> fmt::Result {
        match self {
            Self::Default => Ok(()),
            Self::Named(prefix) => write!(output, "{prefix}:"),
            Self::Generated(index) => write!(output, "ns{index}:"),
        }
    }

    pub(super) async fn write_async<W: AsyncWrite + Unpin>(
        self,
        output: &mut W,
    ) -> Result<(), AsyncWriteError> {
        match self {
            Self::Default => return Ok(()),
            Self::Named(prefix) => output.write_all(prefix.as_bytes()).await?,
            Self::Generated(index) => {
                output.write_all(b"ns").await?;
                xml::number_async(output, index).await?;
            }
        }
        output.write_all(b":").await?;
        Ok(())
    }
}

impl NamespaceContext {
    pub(crate) fn bind<A: ChunkAllocator>(
        &mut self,
        prefix: &str,
        namespace: &str,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        let namespace = arena.try_alloc_str(namespace)?;
        self.bind_stored(prefix, namespace, arena)
    }

    fn bind_stored<A: ChunkAllocator>(
        &mut self,
        prefix: &str,
        namespace: Handle<str>,
        arena: &mut Arena<A>,
    ) -> Result<(), BuildError> {
        let prefix = arena.try_alloc_str(prefix)?;
        self.0 = Some(arena.try_alloc(Binding {
            parent: *self,
            prefix,
            namespace,
        })?);
        Ok(())
    }

    /// Adds a binding that every other binding of the chain shadows, and returns the stored URI.
    ///
    /// Every context that shares the chain gains the binding. An empty context stays empty.
    pub(crate) fn bind_outermost<A: ChunkAllocator>(
        self,
        prefix: &str,
        namespace: &str,
        arena: &mut Arena<A>,
    ) -> Result<Handle<str>, BuildError> {
        let namespace = arena.try_alloc_str(namespace)?;
        let mut outermost = Self::default();
        outermost.bind_stored(prefix, namespace, arena)?;
        let mut current = self;
        while let Some(handle) = current.0 {
            current = arena.get(handle)?.parent;
            if current.0.is_none() {
                arena.get_mut(handle)?.parent = outermost;
            }
        }
        Ok(namespace)
    }

    /// Returns the stored URI that this context binds to `prefix`.
    pub(crate) fn namespace_of(
        self,
        prefix: &str,
        arena: &impl ArenaRead,
    ) -> Result<Option<Handle<str>>, HandleError> {
        Ok(self
            .binding(prefix, arena)?
            .map(|binding| binding.namespace))
    }

    fn head(self, arena: &impl ArenaRead) -> Result<Option<*const Binding>, HandleError> {
        self.0
            .map(|handle| arena.get(handle).map(std::ptr::from_ref))
            .transpose()
    }

    /// Returns the bytes that an element written on its own spends declaring the bindings that a detached copy
    /// leaves out: those of `inherited`, and those of the stream namespace. A prefix that a nearer binding maps
    /// elsewhere is not declared, so it does not count.
    pub(super) fn detached_declaration_bytes(
        self,
        inherited: NamespaceContext,
        arena: &impl ArenaRead,
    ) -> Result<usize, HandleError> {
        let boundary = inherited.head(arena)?;
        let mut seen = SmallVec::<[&str; 8]>::new();
        let mut outside = false;
        let mut bytes = 0;
        let mut current = self;
        while let Some(handle) = current.0 {
            let binding = arena.get(handle)?;
            outside |= boundary == Some(std::ptr::from_ref(binding));
            let prefix = arena.get(binding.prefix)?;
            if !seen.contains(&prefix) {
                seen.push(prefix);
                let namespace = arena.get(binding.namespace)?;
                if outside || namespace == STREAM_NAMESPACE {
                    bytes += declaration_len(prefix, namespace);
                }
            }
            current = binding.parent;
        }
        Ok(bytes)
    }

    fn binding<'a>(
        self,
        prefix: &str,
        arena: &'a impl ArenaRead,
    ) -> Result<Option<&'a Binding>, HandleError> {
        let mut current = self;
        while let Some(handle) = current.0 {
            let binding = arena.get(handle)?;
            if arena.get(binding.prefix)? == prefix {
                return Ok(Some(binding));
            }
            current = binding.parent;
        }
        Ok(None)
    }

    pub(super) fn clone_in<'s, A: ChunkAllocator>(
        self,
        source: &'s impl ArenaRead,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
    ) -> Result<Self, BuildError> {
        self.copy_in(source, arena, copies, None)
    }

    pub(super) fn rescope_in<'s, A: ChunkAllocator>(
        self,
        from: &'s str,
        to: &'s str,
        source: &'s impl ArenaRead,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
    ) -> Result<Self, BuildError> {
        self.copy_in(source, arena, copies, Some((from, to)))
    }

    pub(super) fn rescope_shared_in<'s, A: ChunkAllocator>(
        self,
        from: &str,
        to: Handle<str>,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
    ) -> Result<Self, BuildError> {
        let mut missing = SmallVec::<[Handle<Binding>; 8]>::new();
        let mut current = self;
        let mut result = Self::default();
        while let Some(handle) = current.0 {
            let binding = arena.get(handle)?;
            if let Some(copied) = copies.get(std::ptr::from_ref(binding)) {
                result = Self(Some(copied));
                break;
            }
            missing.push(handle);
            current = binding.parent;
        }
        for handle in missing.into_iter().rev() {
            let original = std::ptr::from_ref(arena.get(handle)?);
            let binding = *arena.get(handle)?;
            let namespace =
                if arena.get(binding.prefix)?.is_empty() && arena.get(binding.namespace)? == from {
                    to
                } else {
                    binding.namespace
                };
            let copied = arena.try_alloc(Binding {
                parent: result,
                prefix: binding.prefix,
                namespace,
            })?;
            copies.insert(original, copied);
            result = Self(Some(copied));
        }
        Ok(result)
    }

    /// Copies the bindings that the writer emits for an element nested in `parent`.
    ///
    /// `source_parent` is the source context of that parent and `parent` its copy.
    /// Shadowed bindings and bindings that `parent` already resolves identically are skipped.
    pub(super) fn copy_within_in<'s, A: ChunkAllocator>(
        self,
        source: &'s impl ArenaRead,
        source_parent: Self,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
        parent: Self,
    ) -> Result<Self, BuildError> {
        let Some(head) = self.0 else {
            return Ok(Self::default());
        };
        let parent_head = source_parent
            .0
            .map(|handle| source.get(handle).map(std::ptr::from_ref))
            .transpose()?;
        if parent_head == Some(std::ptr::from_ref(source.get(head)?)) {
            return Ok(parent);
        }
        let mut own = SmallVec::<[Handle<Binding>; 8]>::new();
        let mut current = self;
        let mut extends_parent = parent_head.is_none();
        while let Some(handle) = current.0 {
            let binding = source.get(handle)?;
            if parent_head == Some(std::ptr::from_ref(binding)) {
                extends_parent = true;
                break;
            }
            own.push(handle);
            current = binding.parent;
        }
        let base = if extends_parent || source_parent.binds_all_prefixes_in(self, source)? {
            parent
        } else {
            Self::default()
        };
        let mut kept = SmallVec::<[Handle<Binding>; 8]>::new();
        for (index, handle) in own.iter().enumerate() {
            let binding = source.get(*handle)?;
            let prefix = source.get(binding.prefix)?;
            let shadowed = own[..index].iter().try_fold(false, |shadowed, nearer| {
                let nearer = source.get(source.get(*nearer)?.prefix)?;
                Ok::<_, HandleError>(shadowed || nearer == prefix)
            })?;
            if shadowed {
                continue;
            }
            let namespace = source.get(binding.namespace)?;
            let inherited = match base.binding(prefix, arena)? {
                Some(inherited) => arena.get(inherited.namespace)? == namespace,
                None => false,
            };
            if !inherited
                || (prefix.is_empty() && is_stanza_namespace(namespace))
                || Self::has_alias(*handle, source, base, arena, &own)?
            {
                kept.push(*handle);
            }
        }
        let mut result = base;
        for handle in kept.into_iter().rev() {
            let binding = source.get(handle)?;
            let namespace = copies.intern(source.get(binding.namespace)?, arena)?;
            result.bind_stored(source.get(binding.prefix)?, namespace, arena)?;
        }
        Ok(result)
    }

    /// Reports whether `other` binds every prefix that this context binds.
    fn binds_all_prefixes_in(
        self,
        other: Self,
        source: &impl ArenaRead,
    ) -> Result<bool, HandleError> {
        let mut current = self;
        while let Some(handle) = current.0 {
            let binding = source.get(handle)?;
            if other
                .binding(source.get(binding.prefix)?, source)?
                .is_none()
            {
                return Ok(false);
            }
            current = binding.parent;
        }
        Ok(true)
    }

    /// Reports whether another binding maps the same URI under a different prefix.
    ///
    /// The writer picks the first such prefix, so dropping a redundant binding
    /// could change which prefix it picks.
    fn has_alias<A: ChunkAllocator>(
        handle: Handle<Binding>,
        source: &impl ArenaRead,
        base: Self,
        arena: &Arena<A>,
        own: &[Handle<Binding>],
    ) -> Result<bool, HandleError> {
        let binding = source.get(handle)?;
        let prefix = source.get(binding.prefix)?;
        let namespace = source.get(binding.namespace)?;
        for other in own {
            let other = source.get(*other)?;
            if source.get(other.prefix)? != prefix && source.get(other.namespace)? == namespace {
                return Ok(true);
            }
        }
        let mut current = base;
        while let Some(handle) = current.0 {
            let other = arena.get(handle)?;
            if arena.get(other.prefix)? != prefix && arena.get(other.namespace)? == namespace {
                return Ok(true);
            }
            current = other.parent;
        }
        Ok(false)
    }

    fn copy_in<'s, A: ChunkAllocator>(
        self,
        source: &'s impl ArenaRead,
        arena: &mut Arena<A>,
        copies: &mut NamespaceCopies<'s>,
        rescope: Option<(&'s str, &'s str)>,
    ) -> Result<Self, BuildError> {
        let mut missing = SmallVec::<[Handle<Binding>; 8]>::new();
        let mut current = self;
        let mut result = Self::default();
        while let Some(handle) = current.0 {
            let original = std::ptr::from_ref(source.get(handle)?);
            if copies.boundary == Some(original) {
                break;
            }
            if let Some(copied) = copies.get(original) {
                result = Self(Some(copied));
                break;
            }
            missing.push(handle);
            current = source.get(handle)?.parent;
        }
        for handle in missing.into_iter().rev() {
            let binding = source.get(handle)?;
            let prefix = source.get(binding.prefix)?;
            let namespace = source.get(binding.namespace)?;
            if copies.without_stream && namespace == STREAM_NAMESPACE {
                continue;
            }
            let namespace = match rescope {
                Some((from, to)) if prefix.is_empty() && namespace == from => to,
                _ => namespace,
            };
            let namespace = copies.intern(namespace, arena)?;
            result.bind_stored(prefix, namespace, arena)?;
            if let Some(copied) = result.0 {
                copies.insert(std::ptr::from_ref(binding), copied);
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use lonewolf_util::arena::ArenaConfig;

    use super::*;
    use crate::stanza::{CLIENT_NAMESPACE, SERVER_NAMESPACE, STREAM_NAMESPACE};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn resolved<'a>(
        context: NamespaceContext,
        prefix: &str,
        arena: &'a Arena,
    ) -> Result<Option<&'a str>, HandleError> {
        context
            .namespace_of(prefix, arena)?
            .map(|handle| arena.get(handle))
            .transpose()
    }

    #[test]
    fn shared_context_copies_reuse_bindings_across_inline_promotion() -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let to = arena.try_alloc_str(CLIENT_NAMESPACE)?;
        let mut context = NamespaceContext::default();
        context.bind("", SERVER_NAMESPACE, &mut arena)?;
        let mut copies = NamespaceCopies::default();
        for index in 0..64 {
            context.bind("c", SERVER_NAMESPACE, &mut arena)?;
            let copied =
                context.rescope_shared_in(SERVER_NAMESPACE, to, &mut arena, &mut copies)?;
            let repeated =
                context.rescope_shared_in(SERVER_NAMESPACE, to, &mut arena, &mut copies)?;
            let original = context.0.ok_or("missing source binding")?;
            let head = copied.0.ok_or("missing copied binding")?;
            let repeated = repeated.0.ok_or("missing repeated binding")?;
            assert!(std::ptr::eq(arena.get(head)?, arena.get(repeated)?));
            assert!(!std::ptr::eq(arena.get(head)?, arena.get(original)?));
            assert_eq!(resolved(copied, "", &arena)?, Some(CLIENT_NAMESPACE));
            assert_eq!(resolved(copied, "c", &arena)?, Some(SERVER_NAMESPACE));
            assert!(std::ptr::eq(
                arena.get(arena.get(head)?.prefix)?,
                arena.get(arena.get(original)?.prefix)?
            ));
            if index < 7 {
                assert!(copies.copied.is_none());
                assert!(!copies.inline.spilled());
            } else {
                assert_eq!(copies.copied.as_ref().map(HashMap::len), Some(index + 2));
                assert!(copies.inline.is_empty());
                assert!(!copies.inline.spilled());
            }
        }
        Ok(())
    }

    #[test]
    fn shared_heads_emit_declarations_when_substitution_changes() -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let mut context = NamespaceContext::default();
        context.bind("", SERVER_NAMESPACE, &mut arena)?;
        context.bind("s", STREAM_NAMESPACE, &mut arena)?;
        let original = ContextView {
            context,
            rescope: None,
        };
        let substituted = ContextView {
            context,
            rescope: Some(Rescope {
                from: SERVER_NAMESPACE,
                to: CLIENT_NAMESPACE,
            }),
        };
        let other = ContextView {
            context,
            rescope: Some(Rescope {
                from: SERVER_NAMESPACE,
                to: "urn:other",
            }),
        };
        for (child, parent, namespace, expected) in [
            (
                original,
                substituted,
                SERVER_NAMESPACE,
                " xmlns=\"jabber:server\"",
            ),
            (
                substituted,
                original,
                CLIENT_NAMESPACE,
                " xmlns=\"jabber:client\"",
            ),
            (
                substituted,
                other,
                CLIENT_NAMESPACE,
                " xmlns=\"jabber:client\"",
            ),
            (other, substituted, "urn:other", " xmlns=\"urn:other\""),
            (original, original, SERVER_NAMESPACE, ""),
            (substituted, substituted, CLIENT_NAMESPACE, ""),
        ] {
            let mut scope = Scope::default();
            scope.open(parent, &arena)?;
            scope.open(child, &arena)?;
            let mut sync = String::new();
            scope.write(&mut sync, Prefix::Default, namespace, None)?;
            assert_eq!(sync, expected);
            let mut asynchronous = Vec::new();
            futures_executor::block_on(scope.write_async(
                &mut asynchronous,
                Prefix::Default,
                namespace,
                None,
            ))?;
            assert_eq!(asynchronous, expected.as_bytes());
        }
        let from = SERVER_NAMESPACE.to_owned();
        let to = CLIENT_NAMESPACE.to_owned();
        let equal_substitution = ContextView {
            context,
            rescope: Some(Rescope {
                from: &from,
                to: &to,
            }),
        };
        let mut scope = Scope::default();
        scope.open(equal_substitution, &arena)?;
        scope.open(substituted, &arena)?;
        let mut output = String::new();
        scope.write(&mut output, Prefix::Named("s"), CLIENT_NAMESPACE, None)?;
        assert_eq!(output, "");
        Ok(())
    }

    #[test]
    fn substitution_reads_inherited_defaults_and_keeps_named_bindings() -> TestResult {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let mut context = NamespaceContext::default();
        context.bind("", SERVER_NAMESPACE, &mut arena)?;
        context.bind("p", "urn:old", &mut arena)?;
        context.bind("c", SERVER_NAMESPACE, &mut arena)?;
        context.bind("ns0", SERVER_NAMESPACE, &mut arena)?;
        context.bind("s", STREAM_NAMESPACE, &mut arena)?;
        context.bind("p", "urn:new", &mut arena)?;
        let view = ContextView {
            context,
            rescope: Some(Rescope {
                from: SERVER_NAMESPACE,
                to: CLIENT_NAMESPACE,
            }),
        };
        {
            let mut scope = Scope::default();
            scope.open(view, &arena)?;
            assert!(matches!(
                scope.element_prefix(CLIENT_NAMESPACE),
                Prefix::Default
            ));
            assert!(matches!(
                scope.element_prefix(SERVER_NAMESPACE),
                Prefix::Named("ns0")
            ));
            let mut index = 0;
            assert!(matches!(
                scope.attribute_prefix(SERVER_NAMESPACE, &mut index),
                Prefix::Named("ns0")
            ));
            assert_eq!(index, 0);
            assert!(matches!(
                scope.attribute_prefix("urn:unbound", &mut index),
                Prefix::Generated(1)
            ));
            assert_eq!(index, 2);
            assert_eq!(
                scope.child_default(Prefix::Named("ns0"), SERVER_NAMESPACE, None),
                Some(CLIENT_NAMESPACE),
            );
            let mut output = String::new();
            scope.write(&mut output, Prefix::Default, CLIENT_NAMESPACE, None)?;
            assert_eq!(
                output,
                " xmlns:p=\"urn:new\" xmlns:s=\"http://etherx.jabber.org/streams\" xmlns:ns0=\"jabber:server\" xmlns:c=\"jabber:server\" xmlns=\"jabber:client\""
            );
        }
        for namespace in ["urn:foreign", ""] {
            let mut shadowed = context;
            shadowed.bind("", namespace, &mut arena)?;
            let shadowed = ContextView {
                context: shadowed,
                rescope: view.rescope,
            };
            let mut scope = Scope::default();
            scope.open(shadowed, &arena)?;
            assert_eq!(
                scope.child_default(Prefix::Named("ns0"), SERVER_NAMESPACE, None),
                Some(namespace)
            );
            let mut output = String::new();
            scope.write(&mut output, Prefix::Default, namespace, None)?;
            assert!(
                output.starts_with(&format!(" xmlns=\"{namespace}\"")),
                "{output}"
            );
        }
        Ok(())
    }
}
