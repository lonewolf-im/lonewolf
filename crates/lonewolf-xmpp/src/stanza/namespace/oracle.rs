// SPDX-License-Identifier: Apache-2.0

//! The writer algorithm that the scope stack replaced, kept as the reference for wire equality.

use std::fmt::{self, Write as _};

use lonewolf_util::arena::{ArenaRead, HandleError};

use super::*;
use crate::stanza::{
    AttributeRef, ElementRef, NodeRef, STREAM_NAMESPACE, StanzaNamespace, StanzaRef, WriteError,
    XML_NAMESPACE,
};

impl<'n> ContextView<'n> {
    pub(super) fn substitute<'a>(self, prefix: &str, namespace: &'a str) -> &'a str
    where
        'n: 'a,
    {
        match self.rescope {
            Some(rescope) if prefix.is_empty() && namespace == rescope.from => rescope.to,
            _ => namespace,
        }
    }

    pub(super) fn bindings<'a>(
        self,
        arena: &'a impl ArenaRead,
    ) -> impl Iterator<Item = Result<(&'a str, &'a str), HandleError>>
    where
        'n: 'a,
    {
        let mut current = self.context;
        std::iter::from_fn(move || {
            while let Some(handle) = current.0 {
                let result = (|| {
                    let binding = arena.get(handle)?;
                    current = binding.parent;
                    let prefix = arena.get(binding.prefix)?;
                    if !self
                        .context
                        .binding(prefix, arena)?
                        .is_some_and(|visible| std::ptr::eq(visible, binding))
                    {
                        return Ok(None);
                    }
                    Ok(Some((
                        prefix,
                        self.substitute(prefix, arena.get(binding.namespace)?),
                    )))
                })();
                match result {
                    Ok(None) => continue,
                    Ok(Some(binding)) => return Some(Ok(binding)),
                    Err(error) => {
                        current = NamespaceContext::default();
                        return Some(Err(error));
                    }
                }
            }
            None
        })
    }

    pub(super) fn changed_bindings<'a>(
        self,
        parent: Option<Self>,
        arena: &'a impl ArenaRead,
    ) -> impl Iterator<Item = Result<(&'a str, &'a str), HandleError>>
    where
        'n: 'a,
    {
        let unchanged = match (self.context.0, parent.and_then(|view| view.context.0)) {
            (Some(handle), Some(parent_head))
                if parent.is_some_and(|parent| self.rescope == parent.rescope) =>
            {
                arena.get(handle).and_then(|binding| {
                    arena
                        .get(parent_head)
                        .map(|parent| std::ptr::eq(binding, parent))
                })
            }
            _ => Ok(false),
        };
        let mut error = unchanged.err();
        let bindings = if unchanged.unwrap_or(false) {
            Self {
                context: NamespaceContext::default(),
                rescope: self.rescope,
            }
        } else {
            self
        };
        std::iter::from_fn(move || error.take().map(Err)).chain(
            bindings.bindings(arena).filter_map(move |result| {
                let (prefix, namespace) = match result {
                    Ok(binding) => binding,
                    Err(error) => return Some(Err(error)),
                };
                if let Some(parent) = parent {
                    let inherited = parent.resolve(prefix, arena);
                    match inherited {
                        Ok(Some(value)) if value == namespace => return None,
                        Err(error) => return Some(Err(error)),
                        _ => {}
                    }
                }
                Some(Ok((prefix, namespace)))
            }),
        )
    }

    pub(super) fn resolve<'a>(
        self,
        prefix: &str,
        arena: &'a impl ArenaRead,
    ) -> Result<Option<&'a str>, HandleError>
    where
        'n: 'a,
    {
        self.context
            .binding(prefix, arena)?
            .map(|binding| {
                arena
                    .get(binding.namespace)
                    .map(|namespace| self.substitute(prefix, namespace))
            })
            .transpose()
    }

    pub(super) fn named_prefix<'a>(
        self,
        namespace: &str,
        arena: &'a impl ArenaRead,
    ) -> Result<Option<&'a str>, HandleError>
    where
        'n: 'a,
    {
        for binding in self.bindings(arena) {
            let (prefix, value) = binding?;
            if !prefix.is_empty() && value == namespace {
                return Ok(Some(prefix));
            }
        }
        Ok(None)
    }

    pub(super) fn generated(
        self,
        mut index: usize,
        arena: &impl ArenaRead,
    ) -> Result<usize, HandleError> {
        loop {
            let mut occupied = false;
            for binding in self.bindings(arena) {
                let (prefix, _) = binding?;
                if prefix.strip_prefix("ns").is_some_and(|suffix| {
                    suffix.parse::<usize>() == Ok(index)
                        && suffix.len() == (index.checked_ilog10().unwrap_or(0) + 1) as usize
                }) {
                    occupied = true;
                    break;
                }
            }
            if !occupied {
                return Ok(index);
            }
            index += 1;
        }
    }

    pub(super) fn element_prefix<'a>(
        self,
        namespace: &str,
        arena: &'a impl ArenaRead,
    ) -> Result<Prefix<'a>, HandleError>
    where
        'n: 'a,
    {
        if namespace == XML_NAMESPACE {
            return Ok(Prefix::Named("xml"));
        }
        if self.context.0.is_none() {
            return Ok(if namespace == STREAM_NAMESPACE {
                Prefix::Named("stream")
            } else {
                Prefix::Default
            });
        }
        let default = self.resolve("", arena)?.unwrap_or("");
        if default == namespace {
            return Ok(Prefix::Default);
        }
        Ok(match self.named_prefix(namespace, arena)? {
            Some(prefix) => Prefix::Named(prefix),
            None => Prefix::Generated(self.generated(0, arena)?),
        })
    }

    pub(super) fn attribute_prefix<'a>(
        self,
        namespace: &str,
        index: &mut usize,
        arena: &'a impl ArenaRead,
    ) -> Result<Prefix<'a>, HandleError>
    where
        'n: 'a,
    {
        if namespace.is_empty() {
            return Ok(Prefix::Default);
        }
        if namespace == XML_NAMESPACE {
            return Ok(Prefix::Named("xml"));
        }
        if let Some(prefix) = self.named_prefix(namespace, arena)? {
            return Ok(Prefix::Named(prefix));
        }
        *index = self.generated(*index, arena)?;
        let prefix = Prefix::Generated(*index);
        *index += 1;
        Ok(prefix)
    }

    pub(super) fn write(
        self,
        arena: &impl ArenaRead,
        output: &mut impl fmt::Write,
        element_prefix: Prefix<'_>,
        namespace: &str,
        parent_namespace: Option<&str>,
        parent_context: Option<Self>,
    ) -> Result<(), WriteError> {
        for binding in self.changed_bindings(parent_context, arena) {
            let (prefix, namespace) = binding?;
            write_binding(output, prefix, namespace)?;
        }
        match element_prefix {
            Prefix::Generated(index) => {
                write!(output, " xmlns:ns{index}=\"")?;
                xml::escape(output, namespace, true)?;
                output.write_char('"')?;
            }
            Prefix::Default if self.context.0.is_none() && Some(namespace) != parent_namespace => {
                xml::attribute(output, "xmlns", namespace)?;
            }
            Prefix::Named("stream") if self.context.0.is_none() => {
                xml::attribute(output, "xmlns:stream", STREAM_NAMESPACE)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn child_default<'a>(
        self,
        prefix: Prefix<'_>,
        namespace: &'a str,
        parent_namespace: Option<&'a str>,
        arena: &'a impl ArenaRead,
    ) -> Result<Option<&'a str>, HandleError>
    where
        'n: 'a,
    {
        if let Some(namespace) = self.resolve("", arena)? {
            return Ok(Some(namespace));
        }
        Ok(if matches!(prefix, Prefix::Default) {
            Some(namespace)
        } else {
            parent_namespace
        })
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

fn write_attributes<'a, R: ArenaRead>(
    attributes: impl Iterator<Item = Result<AttributeRef<'a>, HandleError>>,
    namespaces: ContextView<'_>,
    element_prefix: Prefix<'_>,
    arena: &R,
    output: &mut impl fmt::Write,
) -> Result<(), WriteError> {
    let mut generated = match element_prefix {
        Prefix::Generated(index) => index + 1,
        _ => 0,
    };
    for (index, value) in attributes.enumerate() {
        let value = value?;
        generated = generated.max(index);
        let prefix = namespaces.attribute_prefix(value.namespace, &mut generated, arena)?;
        if let Prefix::Generated(index) = prefix {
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

fn write_element<R: ArenaRead>(
    element: &ElementRef<'_, R>,
    output: &mut impl fmt::Write,
    parent_namespace: Option<&str>,
    parent_context: Option<ContextView<'_>>,
    rescope: Option<Rescope<'_>>,
) -> Result<(), WriteError> {
    let arena = element.arena();
    let namespaces = ContextView {
        context: element.namespaces(),
        rescope,
    };
    let effective_namespace = rescope.map_or(element.namespace(), |rescope| rescope.to);
    let prefix = namespaces.element_prefix(effective_namespace, arena)?;
    output.write_char('<')?;
    prefix.write(output)?;
    output.write_str(element.name())?;
    namespaces.write(
        arena,
        output,
        prefix,
        effective_namespace,
        parent_namespace,
        parent_context,
    )?;
    write_attributes(element.attributes()?, namespaces, prefix, arena, output)?;
    let mut children = element.children()?.peekable();
    if children.peek().is_none() {
        output.write_str("/>")?;
        return Ok(());
    }
    output.write_char('>')?;
    let namespace =
        namespaces.child_default(prefix, effective_namespace, parent_namespace, arena)?;
    for child in children {
        match child? {
            NodeRef::Element(child) => {
                let child_rescope = rescope.filter(|rescope| child.namespace() == rescope.from);
                write_element(&child, output, namespace, Some(namespaces), child_rescope)?;
            }
            NodeRef::Text(text) => xml::escape(output, text, false)?,
        }
    }
    output.write_str("</")?;
    prefix.write(output)?;
    output.write_str(element.name())?;
    output.write_char('>')?;
    Ok(())
}

pub(super) fn element_xml<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<String, WriteError> {
    let mut output = String::new();
    write_element(element, &mut output, None, None, None)?;
    Ok(output)
}

pub(super) fn stanza_xml<R: ArenaRead>(
    stanza: &StanzaRef<'_, R>,
    namespace: StanzaNamespace,
) -> Result<String, WriteError> {
    let arena = stanza.arena;
    let rescope = stanza.rescope(namespace);
    let namespaces = ContextView {
        context: stanza.data.namespaces,
        rescope,
    };
    let name = stanza.kind().as_str();
    let mut output = String::new();
    let prefix = namespaces.element_prefix(namespace.as_str(), arena)?;
    output.write_char('<')?;
    prefix.write(&mut output)?;
    output.write_str(name)?;
    namespaces.write(arena, &mut output, prefix, namespace.as_str(), None, None)?;
    stanza.write_header_attributes(&mut output)?;
    write_attributes(stanza.attributes()?, namespaces, prefix, arena, &mut output)?;
    let mut children = stanza.children()?.peekable();
    if children.peek().is_none() {
        output.write_str("/>")?;
        return Ok(output);
    }
    output.write_char('>')?;
    let default = namespaces.child_default(prefix, namespace.as_str(), None, arena)?;
    for child in children {
        let child = child?;
        let child_rescope = rescope.filter(|rescope| child.namespace() == rescope.from);
        write_element(
            &child,
            &mut output,
            default,
            Some(namespaces),
            child_rescope,
        )?;
    }
    output.write_str("</")?;
    prefix.write(&mut output)?;
    write!(output, "{name}>")?;
    Ok(output)
}
