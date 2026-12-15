// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lonewolf_storage::muc::MAX_MUC_ROOM_BYTES;
use lonewolf_xmpp::jid::{MAX_JID_LEN, MAX_PART_LEN};
use zeroize::Zeroizing;

use super::config::{
    AllowPm, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MAX_ROOM_SECRET_BYTES, RoomConfig,
    RoomSecret, Whois, bounded_text, room_lang,
};
use super::{MAX_OWNER_BYTES, MAX_OWNERS, MAX_RESERVED_NICK_BYTES, Subject};
use crate::muc::MAX_LANG_BYTES;
use crate::muc::message::MAX_SUBJECT_BYTES;

const OWNER: u8 = 1;
const NAME: u8 = 2;
const DESCRIPTION: u8 = 3;
const LANG: u8 = 4;
const PUBLIC: u8 = 5;
const CHANGESUBJECT: u8 = 6;
const MAXHISTORYFETCH: u8 = 7;
const ALLOWPM: u8 = 8;
const MAXUSERS: u8 = 9;
const PASSWORD_PROTECTED: u8 = 10;
const SECRET: u8 = 11;
const WHOIS: u8 = 12;
const SUBJECT: u8 = 13;
const SUBJECT_NICK: u8 = 14;
const SUBJECT_STAMP: u8 = 15;
const MODERATED: u8 = 16;
const MEMBERSONLY: u8 = 17;
const HOLDER: u8 = 18;
const ALLOWINVITES: u8 = 19;
/// The reserved nickname of the owner whose field comes last before it.
const OWNER_NICK: u8 = 20;

/// A tag byte and a big-endian length of two bytes.
const HEADER_BYTES: usize = 3;
const FLAG_BYTES: usize = 1;
const NUMBER_BYTES: usize = 8;
const STAMP_BYTES: usize = 12;
/// Every field but the owners and their nicknames, each at most once.
const OTHER_FIELDS: usize = 18;
/// The one-byte fields.
const FLAGS: usize = 8;

/// The longest record, with every field at its bound.
const MAX_RECORD_BYTES: usize = (2 * MAX_OWNERS + OTHER_FIELDS) * HEADER_BYTES
    + MAX_OWNER_BYTES
    + MAX_JID_LEN
    + MAX_ROOM_NAME_BYTES
    + MAX_ROOM_DESCRIPTION_BYTES
    + MAX_LANG_BYTES
    + FLAGS * FLAG_BYTES
    + 2 * NUMBER_BYTES
    + MAX_ROOM_SECRET_BYTES
    + MAX_SUBJECT_BYTES
    + MAX_PART_LEN
    + STAMP_BYTES;

const _: () = assert!(MAX_RECORD_BYTES <= MAX_MUC_ROOM_BYTES);

/// What storage keeps of a persistent room. A stored room is persistent, so the record does not carry that setting.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::muc) struct RoomRecord {
    /// At least one and at most `MAX_OWNERS`, in byte order of the address.
    pub(in crate::muc) owners: Vec<RecordOwner>,
    /// The creator key the room counts against. A record without one counts against its first owner.
    pub(in crate::muc) holder: Box<str>,
    pub(in crate::muc) config: RoomConfig,
    pub(in crate::muc) subject: Option<Subject>,
}

#[derive(Debug, Eq, PartialEq)]
pub(in crate::muc) struct RecordOwner {
    /// A bare JID.
    pub(in crate::muc) jid: Box<str>,
    pub(in crate::muc) nick: Option<Box<str>>,
}

/// A record that this codec did not write.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct RecordError;

impl RoomRecord {
    /// Skips fields with unknown tags, so that a record from a later version still decodes.
    pub(in crate::muc) fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        let mut fields = Fields::default();
        for field in framed(bytes) {
            let (tag, value) = field?;
            fields.set(tag, value)?;
        }
        fields.record()
    }

    /// The owners' bare JIDs in record order, read without decoding any other field. None for a record whose framing
    /// is cut short, or whose owners or holder this codec would not accept.
    pub(in crate::muc) fn owners(bytes: &[u8]) -> Option<impl Iterator<Item = &str> + Clone> {
        let mut holders = 0_usize;
        for field in framed(bytes) {
            let (tag, value) = field.ok()?;
            match tag {
                OWNER => {
                    name(value).ok()?;
                }
                HOLDER => {
                    name(value).ok()?;
                    holders += 1;
                }
                _ => {}
            }
        }
        let owners = fields_of(bytes, OWNER);
        (holders <= 1 && valid_owners(owners.clone())).then_some(owners)
    }

    /// The creator key the room counts against, read as `owners` reads the owners.
    pub(in crate::muc) fn holder(bytes: &[u8]) -> Option<&str> {
        let owners = Self::owners(bytes)?;
        fields_of(bytes, HOLDER).next().or_else(|| owners.min())
    }

    /// The text of every owner and holder field up to the first field that the record cuts short, which names every
    /// account that a record this codec wrote names.
    pub(in crate::muc) fn names(bytes: &[u8]) -> impl Iterator<Item = &str> {
        framed(bytes)
            .map_while(Result::ok)
            .filter(|(tag, _)| matches!(*tag, OWNER | HOLDER))
            .filter_map(|(_, value)| utf8(value).ok())
    }

    /// The record without the owner field of `owner` and its nickname, and with the first remaining owner as holder
    /// when `owner` holds the room. Keeps every other field byte for byte, unknown ones included. None for a record
    /// that `owners` does not read or that names no other owner.
    pub(in crate::muc) fn without_owner(bytes: &[u8], owner: &str) -> Option<Zeroizing<Vec<u8>>> {
        let successor = Self::owners(bytes)?.filter(|kept| *kept != owner).min()?;
        let holder = Self::holder(bytes)?;
        let holder = if holder == owner { successor } else { holder };
        // Room for the longer holder up front, so that growing never leaves an unwiped copy of the password behind.
        let mut out = Zeroizing::new(Vec::with_capacity(bytes.len() + holder.len()));
        let mut removing = false;
        for (tag, value) in framed(bytes).map_while(Result::ok) {
            if tag == OWNER {
                removing = value == owner.as_bytes();
            }
            match tag {
                OWNER | OWNER_NICK if removing => {}
                HOLDER => field(&mut out, HOLDER, holder.as_bytes()),
                _ => field(&mut out, tag, value),
            }
        }
        Some(out)
    }
}

/// The values of the fields tagged `tag` as text, up to the first field that the record cuts short.
fn fields_of(bytes: &[u8], tag: u8) -> impl Iterator<Item = &str> + Clone {
    framed(bytes)
        .map_while(Result::ok)
        .filter(move |(found, _)| *found == tag)
        .filter_map(|(_, value)| utf8(value).ok())
}

/// Whether `owners` is a list a room may hold: one to `MAX_OWNERS` distinct addresses within `MAX_OWNER_BYTES`.
fn valid_owners<'a>(owners: impl Iterator<Item = &'a str> + Clone) -> bool {
    let (count, bytes) = owners
        .clone()
        .fold((0_usize, 0_usize), |(count, bytes), owner| {
            (count + 1, bytes + owner.len())
        });
    (1..=MAX_OWNERS).contains(&count)
        && bytes <= MAX_OWNER_BYTES
        && owners
            .clone()
            .enumerate()
            .all(|(index, owner)| !owners.clone().skip(index + 1).any(|later| later == owner))
}

/// An owner or holder field: a nonempty address within `MAX_JID_LEN`.
fn name(value: &[u8]) -> Result<&str, RecordError> {
    let name = text(value, MAX_JID_LEN)?;
    if name.is_empty() {
        return Err(RecordError);
    }
    Ok(name)
}

/// Yields each tag with its value in record order, and an error for a value that the record cuts short.
fn framed(bytes: &[u8]) -> impl Iterator<Item = Result<(u8, &[u8]), RecordError>> + Clone {
    let mut rest = Some(bytes);
    std::iter::from_fn(move || {
        let (&tag, after) = rest?.split_first()?;
        let field = after.split_first_chunk::<2>().and_then(|(length, after)| {
            after.split_at_checked(usize::from(u16::from_be_bytes(*length)))
        });
        rest = field.map(|(_, after)| after);
        Some(field.map(|(value, _)| (tag, value)).ok_or(RecordError))
    })
}

/// Encodes the record of a room owned by `owners`, bare JIDs in byte order with their reserved nicknames, and counted
/// against `holder`, without checking any bound.
pub(in crate::muc) fn encode<'a>(
    owners: impl Iterator<Item = (&'a str, Option<&'a str>)> + Clone,
    holder: &str,
    config: &RoomConfig,
    subject: Option<&Subject>,
) -> Vec<u8> {
    let (owner_fields, owner_bytes) =
        owners
            .clone()
            .fold((0_usize, 0_usize), |(fields, bytes), (owner, nick)| {
                (
                    fields + 1 + usize::from(nick.is_some()),
                    bytes + owner.len() + nick.map_or(0, str::len),
                )
            });
    let texts = owner_bytes
        + holder.len()
        + config.name.len()
        + config.description.len()
        + config.lang.len()
        + config.secret.len()
        + subject.map_or(0, |subject| subject.xml.len() + subject.nick.len());
    // Room for every field up front, so that growing never leaves an unwiped copy of the password behind.
    let mut out = Vec::with_capacity(
        (owner_fields + OTHER_FIELDS) * HEADER_BYTES
            + texts
            + FLAGS * FLAG_BYTES
            + 2 * NUMBER_BYTES
            + STAMP_BYTES,
    );
    for (owner, nick) in owners {
        field(&mut out, OWNER, owner.as_bytes());
        if let Some(nick) = nick {
            field(&mut out, OWNER_NICK, nick.as_bytes());
        }
    }
    field(&mut out, HOLDER, holder.as_bytes());
    field(&mut out, NAME, config.name.as_bytes());
    field(&mut out, DESCRIPTION, config.description.as_bytes());
    field(&mut out, LANG, config.lang.as_bytes());
    field(&mut out, PUBLIC, &[u8::from(config.public)]);
    field(&mut out, CHANGESUBJECT, &[u8::from(config.changesubject)]);
    field(&mut out, ALLOWINVITES, &[u8::from(config.allowinvites)]);
    if let Some(fetch) = config.maxhistoryfetch {
        field(&mut out, MAXHISTORYFETCH, &wide(fetch).to_be_bytes());
    }
    field(&mut out, ALLOWPM, &[allowpm_code(config.allowpm)]);
    if let Some(maxusers) = config.maxusers {
        field(&mut out, MAXUSERS, &wide(maxusers.get()).to_be_bytes());
    }
    field(
        &mut out,
        PASSWORD_PROTECTED,
        &[u8::from(config.password_protected)],
    );
    field(&mut out, SECRET, config.secret.as_str().as_bytes());
    field(&mut out, WHOIS, &[whois_code(config.whois)]);
    field(&mut out, MODERATED, &[u8::from(config.moderated)]);
    field(&mut out, MEMBERSONLY, &[u8::from(config.membersonly)]);
    if let Some(subject) = subject {
        field(&mut out, SUBJECT, subject.xml.as_bytes());
        field(&mut out, SUBJECT_NICK, subject.nick.as_bytes());
        let since = subject.stamp.duration_since(UNIX_EPOCH).unwrap_or_default();
        let mut stamp = [0; STAMP_BYTES];
        stamp[..NUMBER_BYTES].copy_from_slice(&since.as_secs().to_be_bytes());
        stamp[NUMBER_BYTES..].copy_from_slice(&since.subsec_nanos().to_be_bytes());
        field(&mut out, SUBJECT_STAMP, &stamp);
    }
    out
}

/// A value too long for its length also makes the record longer than storage accepts, so it is never stored.
fn field(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
    let length = u16::try_from(value.len()).unwrap_or(u16::MAX);
    out.push(tag);
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(value);
}

fn wide(number: usize) -> u64 {
    u64::try_from(number).unwrap_or(u64::MAX)
}

fn allowpm_code(allowpm: AllowPm) -> u8 {
    match allowpm {
        AllowPm::Anyone => 0,
        AllowPm::Participants => 1,
        AllowPm::Moderators => 2,
        AllowPm::Nobody => 3,
    }
}

fn allowpm_of(code: u8) -> Option<AllowPm> {
    AllowPm::ALL
        .into_iter()
        .find(|allowpm| allowpm_code(*allowpm) == code)
}

fn whois_code(whois: Whois) -> u8 {
    match whois {
        Whois::Moderators => 0,
        Whois::Anyone => 1,
    }
}

fn whois_of(code: u8) -> Option<Whois> {
    Whois::ALL
        .into_iter()
        .find(|whois| whois_code(*whois) == code)
}

#[derive(Default)]
struct Fields {
    seen: u32,
    owners: Vec<RecordOwner>,
    holder: Option<Box<str>>,
    config: RoomConfig,
    subject: Option<Arc<str>>,
    subject_nick: Option<Arc<str>>,
    subject_stamp: Option<SystemTime>,
}

impl Fields {
    fn set(&mut self, tag: u8, value: &[u8]) -> Result<(), RecordError> {
        if (NAME..=ALLOWINVITES).contains(&tag) {
            let bit = 1 << tag;
            if self.seen & bit != 0 {
                return Err(RecordError);
            }
            self.seen |= bit;
        }
        let config = &mut self.config;
        match tag {
            OWNER if self.owners.len() < MAX_OWNERS => self.owners.push(RecordOwner {
                jid: name(value)?.into(),
                nick: None,
            }),
            OWNER => return Err(RecordError),
            OWNER_NICK => {
                let nick = text(value, MAX_RESERVED_NICK_BYTES)?;
                let owner = self.owners.last_mut().ok_or(RecordError)?;
                if nick.is_empty() || owner.nick.replace(nick.into()).is_some() {
                    return Err(RecordError);
                }
            }
            HOLDER => self.holder = Some(name(value)?.into()),
            NAME => {
                config.name = bounded_text(utf8(value)?, MAX_ROOM_NAME_BYTES).ok_or(RecordError)?
            }
            DESCRIPTION => {
                config.description =
                    bounded_text(utf8(value)?, MAX_ROOM_DESCRIPTION_BYTES).ok_or(RecordError)?;
            }
            LANG => config.lang = room_lang(utf8(value)?).ok_or(RecordError)?,
            PUBLIC => config.public = flag(value)?,
            CHANGESUBJECT => config.changesubject = flag(value)?,
            ALLOWINVITES => config.allowinvites = flag(value)?,
            MAXHISTORYFETCH => {
                config.maxhistoryfetch =
                    Some(usize::try_from(number(value)?).map_err(|_| RecordError)?);
            }
            ALLOWPM => config.allowpm = allowpm_of(byte(value)?).ok_or(RecordError)?,
            MAXUSERS => {
                let maxusers = usize::try_from(number(value)?).map_err(|_| RecordError)?;
                config.maxusers = Some(NonZeroUsize::new(maxusers).ok_or(RecordError)?);
            }
            PASSWORD_PROTECTED => config.password_protected = flag(value)?,
            SECRET => config.secret = RoomSecret::new(utf8(value)?).ok_or(RecordError)?,
            WHOIS => config.whois = whois_of(byte(value)?).ok_or(RecordError)?,
            MODERATED => config.moderated = flag(value)?,
            MEMBERSONLY => config.membersonly = flag(value)?,
            SUBJECT => self.subject = Some(text(value, MAX_SUBJECT_BYTES)?.into()),
            SUBJECT_NICK => self.subject_nick = Some(text(value, MAX_PART_LEN)?.into()),
            SUBJECT_STAMP => {
                let (seconds, nanos) = value
                    .split_first_chunk::<NUMBER_BYTES>()
                    .filter(|(_, nanos)| nanos.len() == STAMP_BYTES - NUMBER_BYTES)
                    .ok_or(RecordError)?;
                let nanos = u32::from_be_bytes(nanos.try_into().map_err(|_| RecordError)?);
                if nanos >= 1_000_000_000 {
                    return Err(RecordError);
                }
                let since = Duration::new(u64::from_be_bytes(*seconds), nanos);
                self.subject_stamp = Some(UNIX_EPOCH.checked_add(since).ok_or(RecordError)?);
            }
            _ => {}
        }
        Ok(())
    }

    fn record(self) -> Result<RoomRecord, RecordError> {
        let mut owners = self.owners;
        let bytes: usize = owners
            .iter()
            .map(|owner| owner.jid.len() + owner.nick.as_deref().map_or(0, str::len))
            .sum();
        if !valid_owners(owners.iter().map(|owner| &*owner.jid)) || bytes > MAX_OWNER_BYTES {
            return Err(RecordError);
        }
        owners.sort_unstable_by(|a, b| a.jid.cmp(&b.jid));
        let holder = match self.holder {
            Some(holder) => holder,
            None => owners.first().ok_or(RecordError)?.jid.clone(),
        };
        let mut config = self.config;
        if config.password_protected && config.secret.is_empty() {
            return Err(RecordError);
        }
        config.persistent = true;
        let subject = match (self.subject, self.subject_nick, self.subject_stamp) {
            (None, None, None) => None,
            (Some(xml), Some(nick), Some(stamp)) => Some(Subject { xml, nick, stamp }),
            _ => return Err(RecordError),
        };
        Ok(RoomRecord {
            owners,
            holder,
            config,
            subject,
        })
    }
}

fn utf8(value: &[u8]) -> Result<&str, RecordError> {
    std::str::from_utf8(value).map_err(|_| RecordError)
}

fn text(value: &[u8], max: usize) -> Result<&str, RecordError> {
    if value.len() > max {
        return Err(RecordError);
    }
    utf8(value)
}

fn byte(value: &[u8]) -> Result<u8, RecordError> {
    match value {
        [byte] => Ok(*byte),
        _ => Err(RecordError),
    }
}

fn flag(value: &[u8]) -> Result<bool, RecordError> {
    match byte(value)? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(RecordError),
    }
}

fn number(value: &[u8]) -> Result<u64, RecordError> {
    Ok(u64::from_be_bytes(
        value.try_into().map_err(|_| RecordError)?,
    ))
}

#[cfg(test)]
mod tests;
