// SPDX-License-Identifier: Apache-2.0

use std::fmt;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};

use super::{BuildError, Element, ElementRef, NodeRef};

pub const NAMESPACE: &str = "jabber:x:data";
/// The `var` of the hidden field that names the form type (XEP-0068).
pub const FORM_TYPE: &str = "FORM_TYPE";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FieldType {
    Boolean,
    Fixed,
    Hidden,
    JidMulti,
    JidSingle,
    ListMulti,
    ListSingle,
    TextMulti,
    TextPrivate,
    TextSingle,
}

impl FieldType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Boolean => "boolean",
            Self::Fixed => "fixed",
            Self::Hidden => "hidden",
            Self::JidMulti => "jid-multi",
            Self::JidSingle => "jid-single",
            Self::ListMulti => "list-multi",
            Self::ListSingle => "list-single",
            Self::TextMulti => "text-multi",
            Self::TextPrivate => "text-private",
            Self::TextSingle => "text-single",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FormError {
    /// The form breaks XEP-0004 or is of another form type.
    Malformed,
    Access(HandleError),
}

impl From<HandleError> for FormError {
    fn from(error: HandleError) -> Self {
        Self::Access(error)
    }
}

impl fmt::Display for FormError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed => formatter.write_str("malformed data form"),
            Self::Access(error) => write!(formatter, "data form arena access failed: {error}"),
        }
    }
}

impl std::error::Error for FormError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Malformed => None,
            Self::Access(error) => Some(error),
        }
    }
}

/// The text of a `<value/>`, which is empty when the element has no content.
fn value_text<'a, R: ArenaRead>(value: &ElementRef<'a, R>) -> Result<&'a str, FormError> {
    if let Some(text) = value.text()? {
        return Ok(text);
    }
    match value.children()?.next() {
        None => Ok(""),
        Some(_) => Err(FormError::Malformed),
    }
}

/// Reads an XEP-0004 boolean, which has two spellings for each value.
pub fn boolean(value: &str) -> Option<bool> {
    match value {
        "0" | "false" => Some(false),
        "1" | "true" => Some(true),
        _ => None,
    }
}

pub const fn boolean_value(value: bool) -> &'static str {
    if value { "1" } else { "0" }
}

/// The one value of a single-valued field, which is empty when the field has none.
pub fn single<'v>(values: &[&'v str]) -> Result<&'v str, FormError> {
    match values {
        [] => Ok(""),
        [value] => Ok(value),
        _ => Err(FormError::Malformed),
    }
}

/// Stores a field's value, which is malformed when it cannot be read or the field repeats.
pub fn set<T>(slot: &mut Option<T>, value: Option<T>) -> Result<(), FormError> {
    if slot.is_some() {
        return Err(FormError::Malformed);
    }
    *slot = Some(value.ok_or(FormError::Malformed)?);
    Ok(())
}

/// The `var` of a form field, None for any other child.
fn field_var<'a, R: ArenaRead>(child: &ElementRef<'a, R>) -> Result<Option<&'a str>, FormError> {
    if child.name() != "field" || child.namespace() != NAMESPACE {
        return Ok(None);
    }
    Ok(child.attribute("var", "")?)
}

/// Replaces `values` with the text of each `<value/>` of `field`.
pub fn field_values<'a, R: ArenaRead>(
    field: &ElementRef<'a, R>,
    values: &mut Vec<&'a str>,
) -> Result<(), FormError> {
    values.clear();
    for node in field.children()? {
        if let NodeRef::Element(value) = node?
            && value.name() == "value"
            && value.namespace() == NAMESPACE
        {
            values.push(value_text(&value)?);
        }
    }
    Ok(())
}

/// Calls `field` with the `var` and values of every field of a `submit` form except `FORM_TYPE`.
///
/// A form that [`form_type`] reads as another type than `wanted` is malformed.
pub fn read_submit<'a, R: ArenaRead>(
    form: &ElementRef<'a, R>,
    wanted: &str,
    mut field: impl FnMut(&'a str, &[&'a str]) -> Result<(), FormError>,
) -> Result<(), FormError> {
    if form_type(form)?.is_some_and(|named| named != wanted) {
        return Err(FormError::Malformed);
    }
    let mut values = Vec::new();
    for node in form.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        let Some(var) = field_var(&child)?.filter(|&var| var != FORM_TYPE) else {
            continue;
        };
        field_values(&child, &mut values)?;
        field(var, &values)?;
    }
    Ok(())
}

/// The form type (XEP-0068) that `form` names, None when it names none. Reads no other field.
///
/// The first `FORM_TYPE` decides and the others are ignored, because some clients send the field twice. Outside a
/// `submit` form, a field with a `type` other than `hidden` does not count.
///
/// # Errors
///
/// Returns [`FormError::Malformed`] when the field that decides has other than one value.
pub fn form_type<'a, R: ArenaRead>(form: &ElementRef<'a, R>) -> Result<Option<&'a str>, FormError> {
    let submitted = form.attribute("type", "")? == Some("submit");
    for node in form.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if field_var(&child)? != Some(FORM_TYPE) {
            continue;
        }
        let kind = child.attribute("type", "")?;
        if !submitted && kind.is_some_and(|kind| kind != FieldType::Hidden.as_str()) {
            continue;
        }
        let mut values = Vec::new();
        field_values(&child, &mut values)?;
        return match values[..] {
            [value] => Ok(Some(value)),
            _ => Err(FormError::Malformed),
        };
    }
    Ok(None)
}

pub fn value_in<A: ChunkAllocator>(
    text: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    Element::builder_in("value", NAMESPACE, arena)?
        .text(text)?
        .build()
}

pub fn option_in<A: ChunkAllocator>(
    label: &str,
    value: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let value = value_in(value, arena)?;
    Element::builder_in("option", NAMESPACE, arena)?
        .attribute("label", "", label)?
        .child(value)?
        .build()
}

/// The hidden field that names the form type (XEP-0068).
pub fn form_type_in<A: ChunkAllocator>(
    form_type: &str,
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let form_type = value_in(form_type, arena)?;
    Element::builder_in("field", NAMESPACE, arena)?
        .attribute("type", "", FieldType::Hidden.as_str())?
        .attribute("var", "", FORM_TYPE)?
        .child(form_type)?
        .build()
}

/// A field with one value, followed by the `<option/>` elements of a list field.
pub fn field_in<A: ChunkAllocator>(
    var: &str,
    kind: Option<FieldType>,
    label: &str,
    value: &str,
    options: &[Element],
    arena: &mut Arena<A>,
) -> Result<Element, BuildError> {
    let value = value_in(value, arena)?;
    let mut field =
        Element::builder_in("field", NAMESPACE, arena)?.attribute("label", "", label)?;
    if let Some(kind) = kind {
        field = field.attribute("type", "", kind.as_str())?;
    }
    field = field.attribute("var", "", var)?.child(value)?;
    for option in options {
        field = field.child(*option)?;
    }
    field.build()
}

#[cfg(test)]
mod tests;
