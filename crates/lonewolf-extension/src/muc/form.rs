// SPDX-License-Identifier: Apache-2.0

use std::io::Write as _;

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::stanza::{Element, ElementRef, NodeRef};

use super::Limits;
use super::room::{AllowPm, MAXUSERS_SIZES, MaxUsers, RoomConfig, RoomInfo, Whois, offered_sizes};
use crate::delivery::DeliveryError;

pub(super) const DATA_NAMESPACE: &str = "jabber:x:data";
pub(super) const ROOMCONFIG_FORM_TYPE: &str = "http://jabber.org/protocol/muc#roomconfig";
const ROOMINFO_FORM_TYPE: &str = "http://jabber.org/protocol/muc#roominfo";
pub(super) const ROOMNAME: &str = "muc#roomconfig_roomname";
pub(super) const ROOMDESC: &str = "muc#roomconfig_roomdesc";
pub(super) const LANG: &str = "muc#roomconfig_lang";
pub(super) const PUBLICROOM: &str = "muc#roomconfig_publicroom";
pub(super) const PERSISTENTROOM: &str = "muc#roomconfig_persistentroom";
pub(super) const CHANGESUBJECT: &str = "muc#roomconfig_changesubject";
pub(super) const ALLOWPM: &str = "muc#roomconfig_allowpm";
pub(super) const MAXUSERS: &str = "muc#roomconfig_maxusers";
pub(super) const MAXHISTORYFETCH: &str = "muc#maxhistoryfetch";
pub(super) const PASSWORDPROTECTEDROOM: &str = "muc#roomconfig_passwordprotectedroom";
pub(super) const ROOMSECRET: &str = "muc#roomconfig_roomsecret";
pub(super) const WHOIS: &str = "muc#roomconfig_whois";
const FORM_TYPE: &str = "FORM_TYPE";
/// The most decimal digits of a `usize`.
const DECIMAL_BYTES: usize = 20;

#[derive(Debug)]
pub(super) enum FormError {
    /// The form breaks XEP-0004 or is of another form type.
    Malformed,
    Arena(HandleError),
}

impl From<HandleError> for FormError {
    fn from(error: HandleError) -> Self {
        Self::Arena(error)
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

/// An XEP-0004 boolean, which has two spellings for each value.
pub(super) fn boolean(value: &str) -> Option<bool> {
    match value {
        "0" | "false" => Some(false),
        "1" | "true" => Some(true),
        _ => None,
    }
}

/// The one value of a single-valued field, which is empty when the field has none.
pub(super) fn single<'v>(values: &[&'v str]) -> Result<&'v str, FormError> {
    match values {
        [] => Ok(""),
        [value] => Ok(value),
        _ => Err(FormError::Malformed),
    }
}

/// Calls `field` with the `var` and values of every field of a `submit` form except its `FORM_TYPE`. A `FORM_TYPE`
/// without a `type` is the form type (XEP-0068), and a form of another type than `form_type` is malformed.
pub(super) fn read_submit<'a, R: ArenaRead>(
    form: &ElementRef<'a, R>,
    form_type: &str,
    mut field: impl FnMut(&'a str, &[&'a str]) -> Result<(), FormError>,
) -> Result<(), FormError> {
    let mut typed = false;
    let mut values = Vec::new();
    for node in form.children()? {
        let NodeRef::Element(child) = node? else {
            continue;
        };
        if child.name() != "field" || child.namespace() != DATA_NAMESPACE {
            continue;
        }
        let Some(var) = child.attribute("var", "")? else {
            continue;
        };
        values.clear();
        for node in child.children()? {
            if let NodeRef::Element(value) = node?
                && value.name() == "value"
                && value.namespace() == DATA_NAMESPACE
            {
                values.push(value_text(&value)?);
            }
        }
        let kind = child.attribute("type", "")?;
        if var == FORM_TYPE && kind.is_none_or(|kind| kind == "hidden") {
            if typed || single(&values)? != form_type {
                return Err(FormError::Malformed);
            }
            typed = true;
            continue;
        }
        field(var, &values)?;
    }
    Ok(())
}

fn decimal(number: usize, buffer: &mut [u8; DECIMAL_BYTES]) -> Result<&str, DeliveryError> {
    let mut rest = buffer.as_mut_slice();
    write!(rest, "{number}").map_err(|_| DeliveryError)?;
    let written = DECIMAL_BYTES - rest.len();
    std::str::from_utf8(&buffer[..written]).map_err(|_| DeliveryError)
}

fn value<A: ChunkAllocator>(text: &str, arena: &mut Arena<A>) -> Result<Element, DeliveryError> {
    Ok(Element::builder_in("value", DATA_NAMESPACE, arena)?
        .text(text)?
        .build()?)
}

fn option<A: ChunkAllocator>(
    label: &str,
    text: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let value = value(text, arena)?;
    Ok(Element::builder_in("option", DATA_NAMESPACE, arena)?
        .attribute("label", "", label)?
        .child(value)?
        .build()?)
}

fn form_type<A: ChunkAllocator>(
    form_type: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let form_type = value(form_type, arena)?;
    Ok(Element::builder_in("field", DATA_NAMESPACE, arena)?
        .attribute("type", "", "hidden")?
        .attribute("var", "", FORM_TYPE)?
        .child(form_type)?
        .build()?)
}

fn field<A: ChunkAllocator>(
    var: &str,
    kind: &str,
    label: &str,
    current: &str,
    options: &[Element],
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let current = value(current, arena)?;
    let mut field = Element::builder_in("field", DATA_NAMESPACE, arena)?
        .attribute("label", "", label)?
        .attribute("type", "", kind)?
        .attribute("var", "", var)?
        .child(current)?;
    for option in options {
        field = field.child(*option)?;
    }
    Ok(field.build()?)
}

fn boolean_value(value: bool) -> &'static str {
    if value { "1" } else { "0" }
}

fn whois_label(whois: Whois) -> &'static str {
    match whois {
        Whois::Moderators => "Moderators Only",
        Whois::Anyone => "Anyone",
    }
}

fn allowpm_label(allowpm: AllowPm) -> &'static str {
    match allowpm {
        AllowPm::Anyone => "Anyone",
        AllowPm::Participants => "Anyone with Voice",
        AllowPm::Moderators => "Moderators Only",
        AllowPm::Nobody => "Nobody",
    }
}

/// The configuration form of the room `local`, with `config` as the current values. It shows the room password,
/// because only owners get it.
pub(super) fn configuration_form<A: ChunkAllocator>(
    config: &RoomConfig,
    limits: &Limits,
    local: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let title = Element::builder_in("title", DATA_NAMESPACE, arena)?
        .text("Configuration for \"")?
        .text(local)?
        .text("\" Room")?
        .build()?;
    let form_type = form_type(ROOMCONFIG_FORM_TYPE, arena)?;
    let name = field(
        ROOMNAME,
        "text-single",
        "Natural-Language Room Name",
        &config.name,
        &[],
        arena,
    )?;
    let description = field(
        ROOMDESC,
        "text-single",
        "Short Description of Room",
        &config.description,
        &[],
        arena,
    )?;
    let lang = field(
        LANG,
        "text-single",
        "Natural Language for Room Discussions",
        &config.lang,
        &[],
        arena,
    )?;
    let changesubject = field(
        CHANGESUBJECT,
        "boolean",
        "Allow Occupants to Change Subject?",
        boolean_value(config.changesubject),
        &[],
        arena,
    )?;
    let mut options = Vec::with_capacity(MAXUSERS_SIZES.len() + 1);
    for allowpm in AllowPm::ALL {
        options.push(option(allowpm_label(allowpm), allowpm.value(), arena)?);
    }
    let allowpm = field(
        ALLOWPM,
        "list-single",
        "Who Can Send Private Messages?",
        config.allowpm.value(),
        &options,
        arena,
    )?;
    let mut buffer = [0; DECIMAL_BYTES];
    options.clear();
    for size in offered_sizes(limits.max_occupants_per_room) {
        let size = decimal(size, &mut buffer)?;
        options.push(option(size, size, arena)?);
    }
    options.push(option("None", MaxUsers::CEILING, arena)?);
    let maxusers = match config.maxusers {
        Some(size) => decimal(size.get(), &mut buffer)?,
        None => MaxUsers::CEILING,
    };
    let maxusers = field(
        MAXUSERS,
        "list-single",
        "Maximum Number of Occupants",
        maxusers,
        &options,
        arena,
    )?;
    let public = field(
        PUBLICROOM,
        "boolean",
        "Make Room Publicly Searchable?",
        boolean_value(config.public),
        &[],
        arena,
    )?;
    let persistent = field(
        PERSISTENTROOM,
        "boolean",
        "Make Room Persistent?",
        boolean_value(config.persistent),
        &[],
        arena,
    )?;
    let protected = field(
        PASSWORDPROTECTEDROOM,
        "boolean",
        "Password Required for Entry?",
        boolean_value(config.password_protected),
        &[],
        arena,
    )?;
    let secret = field(
        ROOMSECRET,
        "text-private",
        "Password",
        config.secret.as_str(),
        &[],
        arena,
    )?;
    options.clear();
    for whois in Whois::ALL {
        options.push(option(whois_label(whois), whois.value(), arena)?);
    }
    let whois = field(
        WHOIS,
        "list-single",
        "Who May Discover Real JIDs?",
        config.whois.value(),
        &options,
        arena,
    )?;
    let fetch = decimal(config.max_history(limits.max_history_messages), &mut buffer)?;
    let maxhistoryfetch = field(
        MAXHISTORYFETCH,
        "text-single",
        "Maximum Number of History Messages Returned by Room",
        fetch,
        &[],
        arena,
    )?;
    Ok(Element::builder_in("x", DATA_NAMESPACE, arena)?
        .attribute("type", "", "form")?
        .child(title)?
        .child(form_type)?
        .child(name)?
        .child(description)?
        .child(lang)?
        .child(changesubject)?
        .child(allowpm)?
        .child(maxusers)?
        .child(public)?
        .child(persistent)?
        .child(protected)?
        .child(secret)?
        .child(whois)?
        .child(maxhistoryfetch)?
        .build()?)
}

fn result_field<A: ChunkAllocator>(
    var: &str,
    kind: Option<&str>,
    label: &str,
    current: &str,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let current = value(current, arena)?;
    let mut field =
        Element::builder_in("field", DATA_NAMESPACE, arena)?.attribute("label", "", label)?;
    if let Some(kind) = kind {
        field = field.attribute("type", "", kind)?;
    }
    Ok(field.attribute("var", "", var)?.child(current)?.build()?)
}

/// The XEP-0128 room information, without empty values.
pub(super) fn room_information<A: ChunkAllocator>(
    info: &RoomInfo,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let mut fields = [None; 5];
    fields[0] = Some(form_type(ROOMINFO_FORM_TYPE, arena)?);
    if !info.description.is_empty() {
        fields[1] = Some(result_field(
            "muc#roominfo_description",
            None,
            "Description",
            &info.description,
            arena,
        )?);
    }
    if !info.lang.is_empty() {
        fields[2] = Some(result_field(
            "muc#roominfo_lang",
            None,
            "Language of discussion",
            &info.lang,
            arena,
        )?);
    }
    fields[3] = Some(result_field(
        "muc#roominfo_subjectmod",
        Some("boolean"),
        "Subject can be modified",
        boolean_value(info.changesubject),
        arena,
    )?);
    if let Some(occupants) = info.occupants {
        let mut buffer = [0; DECIMAL_BYTES];
        let occupants = decimal(occupants, &mut buffer)?;
        fields[4] = Some(result_field(
            "muc#roominfo_occupants",
            None,
            "Number of occupants",
            occupants,
            arena,
        )?);
    }
    let mut form =
        Element::builder_in("x", DATA_NAMESPACE, arena)?.attribute("type", "", "result")?;
    for field in fields.into_iter().flatten() {
        form = form.child(field)?;
    }
    Ok(form.build()?)
}

#[cfg(test)]
mod tests;
