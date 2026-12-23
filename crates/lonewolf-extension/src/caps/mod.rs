// SPDX-License-Identifier: Apache-2.0

//! Entity capabilities (XEP-0115): what a presence announces, and whether a service discovery answer proves it.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use lonewolf_storage::pubsub::MAX_PUBSUB_NODE_ID_BYTES;
use lonewolf_util::arena::{ArenaRead, HandleError};
use lonewolf_xmpp::stanza::data_form::{self, FORM_TYPE, FieldType, FormError};
use lonewolf_xmpp::stanza::{ElementRef, NodeRef, StanzaRef, XML_NAMESPACE};
use sha1::{Digest, Sha1};

use crate::discovery::INFO_NAMESPACE;

pub const NAMESPACE: &str = "http://jabber.org/protocol/caps";
pub const NOTIFY_SUFFIX: &str = "+notify";
/// The only `hash` that [`verify`] supports.
pub const SHA_1: &str = "sha-1";
/// The most node names that [`wanted_nodes`] returns.
pub const MAX_WANTED_NODES: usize = 64;
/// The most bytes that those names take together.
pub const MAX_WANTED_NODE_BYTES: usize = 4_096;

const MAX_HASH_BYTES: usize = 32;
const MAX_NODE_BYTES: usize = 512;
const MAX_VER_BYTES: usize = 128;
const MAX_IDENTITIES: usize = 32;
const MAX_FEATURES: usize = 512;
const MAX_FORMS: usize = 16;
const ENCODED_SHA_1_BYTES: usize = 28;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Announced<'a> {
    pub hash: Option<&'a str>,
    pub node: &'a str,
    pub ver: &'a str,
}

/// The capabilities child of a presence, or `None` when absent, incomplete or over a length bound.
pub fn announced<'a, R: ArenaRead>(presence: &StanzaRef<'a, R>) -> Option<Announced<'a>> {
    let capabilities = presence.child("c", NAMESPACE).ok()??;
    let hash = capabilities.attribute("hash", "").ok()?;
    let node = capabilities.attribute("node", "").ok()??;
    let ver = capabilities.attribute("ver", "").ok()??;
    (hash.is_none_or(|hash| hash.len() <= MAX_HASH_BYTES)
        && node.len() <= MAX_NODE_BYTES
        && ver.len() <= MAX_VER_BYTES)
        .then_some(Announced { hash, node, ver })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verification {
    Match,
    Mismatch,
    Malformed,
}

/// Rebuilds the SHA-1 verification string of a `disco#info` result and compares it with `ver`.
///
/// Two results that match the same `ver` give the same [`wanted_nodes`]. The verification string does not say which
/// part is a feature, so a result that could be read in another way is malformed: one with a `<` in a hashed text, or
/// with a hashed text other than a feature that ends in [`NOTIFY_SUFFIX`].
pub fn verify<R: ArenaRead>(query: &ElementRef<'_, R>, ver: &str) -> Verification {
    let Ok(digest) = digest(query) else {
        return Verification::Malformed;
    };
    let mut encoded = [0; ENCODED_SHA_1_BYTES];
    match STANDARD.encode_slice(digest, &mut encoded) {
        Ok(length) if encoded[..length] == *ver.as_bytes() => Verification::Match,
        _ => Verification::Mismatch,
    }
}

/// The sorted node names of the `NodeID+notify` features of a `disco#info` result.
///
/// The bounds apply in sorted order, so the order of the features does not change which names are kept.
pub fn wanted_nodes<R: ArenaRead>(query: &ElementRef<'_, R>) -> Vec<Box<str>> {
    let Ok(children) = query.children() else {
        return Vec::new();
    };
    let mut nodes: Vec<_> = children
        .filter_map(|node| match node {
            Ok(NodeRef::Element(child)) if is_feature(&child) => child
                .attribute("var", "")
                .ok()??
                .strip_suffix(NOTIFY_SUFFIX),
            _ => None,
        })
        .filter(|node| (1..=MAX_PUBSUB_NODE_ID_BYTES).contains(&node.len()))
        .collect();
    nodes.sort_unstable();
    nodes.dedup();
    let mut room = MAX_WANTED_NODE_BYTES;
    nodes
        .into_iter()
        .filter(|node| {
            let left = room.checked_sub(node.len());
            room = left.unwrap_or(room);
            left.is_some()
        })
        .take(MAX_WANTED_NODES)
        .map(Into::into)
        .collect()
}

fn is_feature<R: ArenaRead>(child: &ElementRef<'_, R>) -> bool {
    child.name() == "feature" && child.namespace() == INFO_NAMESPACE
}

struct Malformed;

impl From<HandleError> for Malformed {
    fn from(_: HandleError) -> Self {
        Self
    }
}

impl From<FormError> for Malformed {
    fn from(_: FormError) -> Self {
        Self
    }
}

/// Category, type, language and name, which is also their sort order.
type Identity<'a> = [&'a str; 4];

struct Form<'a> {
    kind: &'a str,
    hidden: bool,
    fields: Vec<(&'a str, Vec<&'a str>)>,
}

impl<'a> Form<'a> {
    /// Returns `None` for a form without a form type, which is not part of the verification string.
    fn read<R: ArenaRead>(form: &ElementRef<'a, R>) -> Result<Option<Self>, Malformed> {
        let mut kind = None;
        let mut hidden = true;
        let mut fields = Vec::new();
        for node in form.children()? {
            let NodeRef::Element(field) = node? else {
                continue;
            };
            if field.name() != "field" || field.namespace() != data_form::NAMESPACE {
                continue;
            }
            let var = text(&field, "var", "")?;
            let mut values = Vec::new();
            data_form::field_values(&field, &mut values)?;
            if var != FORM_TYPE {
                values.sort_unstable();
                fields.push((var, values));
                continue;
            }
            hidden &= field.attribute("type", "")? == Some(FieldType::Hidden.as_str());
            for value in values {
                if kind.replace(value).is_some_and(|earlier| earlier != value) {
                    return Err(Malformed);
                }
            }
        }
        fields.sort_by_key(|(var, _)| *var);
        Ok(kind.map(|kind| Self {
            kind,
            hidden,
            fields,
        }))
    }
}

fn text<'a, R: ArenaRead>(
    element: &ElementRef<'a, R>,
    name: &str,
    namespace: &str,
) -> Result<&'a str, Malformed> {
    Ok(element.attribute(name, namespace)?.unwrap_or_default())
}

fn push<T>(items: &mut Vec<T>, item: T, limit: usize) -> Result<(), Malformed> {
    if items.len() == limit {
        return Err(Malformed);
    }
    items.push(item);
    Ok(())
}

fn digest<R: ArenaRead>(query: &ElementRef<'_, R>) -> Result<[u8; 20], Malformed> {
    let mut identities: Vec<Identity<'_>> = Vec::new();
    let mut features = Vec::new();
    let mut forms = Vec::new();
    let mut form_count = 0;
    for node in query.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if is_feature(&child) {
            push(&mut features, text(&child, "var", "")?, MAX_FEATURES)?;
        } else if child.name() == "identity" && child.namespace() == INFO_NAMESPACE {
            let identity = [
                text(&child, "category", "")?,
                text(&child, "type", "")?,
                text(&child, "lang", XML_NAMESPACE)?,
                text(&child, "name", "")?,
            ];
            push(&mut identities, identity, MAX_IDENTITIES)?;
        } else if child.name() == "x" && child.namespace() == data_form::NAMESPACE {
            form_count += 1;
            if form_count > MAX_FORMS {
                return Err(Malformed);
            }
            forms.extend(Form::read(&child)?);
        }
    }
    identities.sort_unstable();
    features.sort_unstable();
    forms.sort_by_key(|form| form.kind);
    if identities.array_windows().any(|[one, next]| one == next)
        || features.array_windows().any(|[one, next]| one == next)
        || forms
            .array_windows()
            .any(|[one, next]| one.kind == next.kind)
    {
        return Err(Malformed);
    }

    let mut input = HashInput(Sha1::new());
    for [category, kind, lang, name] in identities {
        for part in [category, kind, lang] {
            input.append(part, b"/")?;
        }
        input.other(name)?;
    }
    for feature in features {
        input.append(feature, b"<")?;
    }
    for form in forms.iter().filter(|form| form.hidden) {
        input.other(form.kind)?;
        for (var, values) in &form.fields {
            input.other(var)?;
            for value in values {
                input.other(value)?;
            }
        }
    }
    Ok(input.0.finalize().into())
}

struct HashInput(Sha1);

impl HashInput {
    fn append(&mut self, text: &str, separator: &[u8]) -> Result<(), Malformed> {
        if text.contains('<') {
            return Err(Malformed);
        }
        self.0.update(text);
        self.0.update(separator);
        Ok(())
    }

    /// Appends the end of a text that is not a feature.
    fn other(&mut self, text: &str) -> Result<(), Malformed> {
        if text.ends_with(NOTIFY_SUFFIX) {
            return Err(Malformed);
        }
        self.append(text, b"<")
    }
}

#[cfg(test)]
pub(crate) mod tests;
