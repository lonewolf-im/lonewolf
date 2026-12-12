// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lonewolf_storage::muc::MAX_MUC_ROOM_BYTES;
use lonewolf_xmpp::jid::{MAX_JID_LEN, MAX_PART_LEN};

use super::Subject;
use super::config::{
    AllowPm, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MAX_ROOM_SECRET_BYTES, RoomConfig,
    RoomSecret, Whois, bounded_text, room_lang,
};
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

/// A tag byte and a big-endian length of two bytes.
const HEADER_BYTES: usize = 3;
const FLAG_BYTES: usize = 1;
const NUMBER_BYTES: usize = 8;
const STAMP_BYTES: usize = 12;

/// The longest record, with every field at its bound.
const MAX_RECORD_BYTES: usize = 17 * HEADER_BYTES
    + MAX_JID_LEN
    + MAX_ROOM_NAME_BYTES
    + MAX_ROOM_DESCRIPTION_BYTES
    + MAX_LANG_BYTES
    + 7 * FLAG_BYTES
    + 2 * NUMBER_BYTES
    + MAX_ROOM_SECRET_BYTES
    + MAX_SUBJECT_BYTES
    + MAX_PART_LEN
    + STAMP_BYTES;

const _: () = assert!(MAX_RECORD_BYTES <= MAX_MUC_ROOM_BYTES);

/// What storage keeps of a persistent room. A stored room is persistent, so the record does not carry that setting.
#[derive(Debug, Eq, PartialEq)]
pub(in crate::muc) struct RoomRecord {
    /// The owner's bare JID.
    pub(in crate::muc) owner: Box<str>,
    pub(in crate::muc) config: RoomConfig,
    pub(in crate::muc) subject: Option<Subject>,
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

    /// The owner's bare JID, read without decoding any other field. None for a record whose framing is cut short or
    /// that does not hold exactly one valid owner.
    pub(in crate::muc) fn owner(bytes: &[u8]) -> Option<&str> {
        let mut owner = None;
        for field in framed(bytes) {
            let (tag, value) = field.ok()?;
            if tag == OWNER {
                if owner.is_some() {
                    return None;
                }
                owner = Some(
                    text(value, MAX_JID_LEN)
                        .ok()
                        .filter(|owner| !owner.is_empty())?,
                );
            }
        }
        owner
    }
}

/// Yields each tag with its value in record order, and an error for a value that the record cuts short.
fn framed(bytes: &[u8]) -> impl Iterator<Item = Result<(u8, &[u8]), RecordError>> {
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

/// Encodes the record of a room owned by `owner`, a bare JID, without checking any bound.
pub(in crate::muc) fn encode(
    owner: &str,
    config: &RoomConfig,
    subject: Option<&Subject>,
) -> Vec<u8> {
    let texts = owner.len()
        + config.name.len()
        + config.description.len()
        + config.lang.len()
        + config.secret.len()
        + subject.map_or(0, |subject| subject.xml.len() + subject.nick.len());
    // Room for every field up front, so that growing never leaves an unwiped copy of the password behind.
    let mut out = Vec::with_capacity(
        17 * HEADER_BYTES + texts + 7 * FLAG_BYTES + 2 * NUMBER_BYTES + STAMP_BYTES,
    );
    field(&mut out, OWNER, owner.as_bytes());
    field(&mut out, NAME, config.name.as_bytes());
    field(&mut out, DESCRIPTION, config.description.as_bytes());
    field(&mut out, LANG, config.lang.as_bytes());
    field(&mut out, PUBLIC, &[u8::from(config.public)]);
    field(&mut out, CHANGESUBJECT, &[u8::from(config.changesubject)]);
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
    owner: Option<Box<str>>,
    config: RoomConfig,
    subject: Option<Arc<str>>,
    subject_nick: Option<Arc<str>>,
    subject_stamp: Option<SystemTime>,
}

impl Fields {
    fn set(&mut self, tag: u8, value: &[u8]) -> Result<(), RecordError> {
        if (OWNER..=MEMBERSONLY).contains(&tag) {
            let bit = 1 << tag;
            if self.seen & bit != 0 {
                return Err(RecordError);
            }
            self.seen |= bit;
        }
        let config = &mut self.config;
        match tag {
            OWNER => {
                let owner = text(value, MAX_JID_LEN)?;
                if owner.is_empty() {
                    return Err(RecordError);
                }
                self.owner = Some(owner.into());
            }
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
        let owner = self.owner.ok_or(RecordError)?;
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
            owner,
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
