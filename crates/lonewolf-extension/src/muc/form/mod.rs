// SPDX-License-Identifier: Apache-2.0

use std::io::Write as _;

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::Element;
use lonewolf_xmpp::stanza::data_form::{
    self, FieldType, boolean_value, field_in, form_type_in, option_in,
};

use super::Limits;
use super::room::{AllowPm, MAXUSERS_SIZES, MaxUsers, RoomConfig, RoomInfo, Whois, offered_sizes};
use crate::delivery::DeliveryError;

pub(super) const ROOMCONFIG_FORM_TYPE: &str = "http://jabber.org/protocol/muc#roomconfig";
const ROOMINFO_FORM_TYPE: &str = "http://jabber.org/protocol/muc#roominfo";
pub(super) const ROOMNAME: &str = "muc#roomconfig_roomname";
pub(super) const ROOMDESC: &str = "muc#roomconfig_roomdesc";
pub(super) const LANG: &str = "muc#roomconfig_lang";
pub(super) const PUBLICROOM: &str = "muc#roomconfig_publicroom";
pub(super) const PERSISTENTROOM: &str = "muc#roomconfig_persistentroom";
pub(super) const MODERATEDROOM: &str = "muc#roomconfig_moderatedroom";
pub(super) const MEMBERSONLY: &str = "muc#roomconfig_membersonly";
pub(super) const CHANGESUBJECT: &str = "muc#roomconfig_changesubject";
pub(super) const ALLOWINVITES: &str = "muc#roomconfig_allowinvites";
pub(super) const ALLOWPM: &str = "muc#roomconfig_allowpm";
pub(super) const MAXUSERS: &str = "muc#roomconfig_maxusers";
pub(super) const MAXHISTORYFETCH: &str = "muc#maxhistoryfetch";
pub(super) const PASSWORDPROTECTEDROOM: &str = "muc#roomconfig_passwordprotectedroom";
pub(super) const ROOMSECRET: &str = "muc#roomconfig_roomsecret";
pub(super) const WHOIS: &str = "muc#roomconfig_whois";
/// The most decimal digits of a `usize`.
const DECIMAL_BYTES: usize = 20;

fn decimal(number: usize, buffer: &mut [u8; DECIMAL_BYTES]) -> Result<&str, DeliveryError> {
    let mut rest = buffer.as_mut_slice();
    write!(rest, "{number}").map_err(|_| DeliveryError)?;
    let written = DECIMAL_BYTES - rest.len();
    std::str::from_utf8(&buffer[..written]).map_err(|_| DeliveryError)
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
    let title = Element::builder_in("title", data_form::NAMESPACE, arena)?
        .text("Configuration for \"")?
        .text(local)?
        .text("\" Room")?
        .build()?;
    let form_type = form_type_in(ROOMCONFIG_FORM_TYPE, arena)?;
    let name = field_in(
        ROOMNAME,
        Some(FieldType::TextSingle),
        "Natural-Language Room Name",
        &config.name,
        &[],
        arena,
    )?;
    let description = field_in(
        ROOMDESC,
        Some(FieldType::TextSingle),
        "Short Description of Room",
        &config.description,
        &[],
        arena,
    )?;
    let lang = field_in(
        LANG,
        Some(FieldType::TextSingle),
        "Natural Language for Room Discussions",
        &config.lang,
        &[],
        arena,
    )?;
    let changesubject = field_in(
        CHANGESUBJECT,
        Some(FieldType::Boolean),
        "Allow Occupants to Change Subject?",
        boolean_value(config.changesubject),
        &[],
        arena,
    )?;
    let allowinvites = field_in(
        ALLOWINVITES,
        Some(FieldType::Boolean),
        "Allow Occupants to Invite Others?",
        boolean_value(config.allowinvites),
        &[],
        arena,
    )?;
    let mut options = Vec::with_capacity(MAXUSERS_SIZES.len() + 1);
    for allowpm in AllowPm::ALL {
        options.push(option_in(allowpm_label(allowpm), allowpm.value(), arena)?);
    }
    let allowpm = field_in(
        ALLOWPM,
        Some(FieldType::ListSingle),
        "Who Can Send Private Messages?",
        config.allowpm.value(),
        &options,
        arena,
    )?;
    let mut buffer = [0; DECIMAL_BYTES];
    options.clear();
    for size in offered_sizes(limits.max_occupants_per_room) {
        let size = decimal(size, &mut buffer)?;
        options.push(option_in(size, size, arena)?);
    }
    options.push(option_in("None", MaxUsers::CEILING, arena)?);
    let maxusers = match config.maxusers {
        Some(size) => decimal(size.get(), &mut buffer)?,
        None => MaxUsers::CEILING,
    };
    let maxusers = field_in(
        MAXUSERS,
        Some(FieldType::ListSingle),
        "Maximum Number of Occupants",
        maxusers,
        &options,
        arena,
    )?;
    let public = field_in(
        PUBLICROOM,
        Some(FieldType::Boolean),
        "Make Room Publicly Searchable?",
        boolean_value(config.public),
        &[],
        arena,
    )?;
    let persistent = field_in(
        PERSISTENTROOM,
        Some(FieldType::Boolean),
        "Make Room Persistent?",
        boolean_value(config.persistent),
        &[],
        arena,
    )?;
    let moderated = field_in(
        MODERATEDROOM,
        Some(FieldType::Boolean),
        "Make Room Moderated?",
        boolean_value(config.moderated),
        &[],
        arena,
    )?;
    let membersonly = field_in(
        MEMBERSONLY,
        Some(FieldType::Boolean),
        "Make Room Members-Only?",
        boolean_value(config.membersonly),
        &[],
        arena,
    )?;
    let protected = field_in(
        PASSWORDPROTECTEDROOM,
        Some(FieldType::Boolean),
        "Password Required for Entry?",
        boolean_value(config.password_protected),
        &[],
        arena,
    )?;
    arena.wipe_on_release();
    let secret = field_in(
        ROOMSECRET,
        Some(FieldType::TextPrivate),
        "Password",
        config.secret.as_str(),
        &[],
        arena,
    )?;
    options.clear();
    for whois in Whois::ALL {
        options.push(option_in(whois_label(whois), whois.value(), arena)?);
    }
    let whois = field_in(
        WHOIS,
        Some(FieldType::ListSingle),
        "Who May Discover Real JIDs?",
        config.whois.value(),
        &options,
        arena,
    )?;
    let fetch = decimal(config.max_history(limits.max_history_messages), &mut buffer)?;
    let maxhistoryfetch = field_in(
        MAXHISTORYFETCH,
        Some(FieldType::TextSingle),
        "Maximum Number of History Messages Returned by Room",
        fetch,
        &[],
        arena,
    )?;
    Ok(Element::builder_in("x", data_form::NAMESPACE, arena)?
        .attribute("type", "", "form")?
        .child(title)?
        .child(form_type)?
        .child(name)?
        .child(description)?
        .child(lang)?
        .child(changesubject)?
        .child(allowinvites)?
        .child(allowpm)?
        .child(maxusers)?
        .child(public)?
        .child(persistent)?
        .child(moderated)?
        .child(membersonly)?
        .child(protected)?
        .child(secret)?
        .child(whois)?
        .child(maxhistoryfetch)?
        .build()?)
}

/// The XEP-0128 room information, without empty values.
pub(super) fn room_information<A: ChunkAllocator>(
    info: &RoomInfo,
    arena: &mut Arena<A>,
) -> Result<Element, DeliveryError> {
    let mut fields = [None; 5];
    fields[0] = Some(form_type_in(ROOMINFO_FORM_TYPE, arena)?);
    if !info.description.is_empty() {
        fields[1] = Some(field_in(
            "muc#roominfo_description",
            None,
            "Description",
            &info.description,
            &[],
            arena,
        )?);
    }
    if !info.lang.is_empty() {
        fields[2] = Some(field_in(
            "muc#roominfo_lang",
            None,
            "Language of discussion",
            &info.lang,
            &[],
            arena,
        )?);
    }
    fields[3] = Some(field_in(
        "muc#roominfo_subjectmod",
        Some(FieldType::Boolean),
        "Subject can be modified",
        boolean_value(info.changesubject),
        &[],
        arena,
    )?);
    if let Some(occupants) = info.occupants {
        let mut buffer = [0; DECIMAL_BYTES];
        let occupants = decimal(occupants, &mut buffer)?;
        fields[4] = Some(field_in(
            "muc#roominfo_occupants",
            None,
            "Number of occupants",
            occupants,
            &[],
            arena,
        )?);
    }
    let mut form =
        Element::builder_in("x", data_form::NAMESPACE, arena)?.attribute("type", "", "result")?;
    for field in fields.into_iter().flatten() {
        form = form.child(field)?;
    }
    Ok(form.build()?)
}

#[cfg(test)]
mod tests;
