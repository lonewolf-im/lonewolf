// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{bare_jid, domain_of};

pub(in crate::muc) const MAX_PENDING_IQS_PER_ROOM: usize = 64;
pub(in crate::muc) const MAX_PENDING_IQS_PER_VISIT: usize = 16;
pub(in crate::muc) const PENDING_IQ_TIMEOUT: Duration = Duration::from_secs(30);
pub(in crate::muc) const FORWARD_ID_CHARS: usize = 32;

/// The `id` of a forwarded request: 16 random bytes, written as 32 lowercase hex characters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct ForwardId(u128);

impl ForwardId {
    #[cfg(test)]
    pub(in crate::muc) const fn new(value: u128) -> Self {
        Self(value)
    }

    pub(in crate::muc) fn random() -> Result<Self, getrandom::Error> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes)?;
        Ok(Self(u128::from_be_bytes(bytes)))
    }

    /// Accepts only the spelling that [`Self::write`] produces.
    fn parse(text: &str) -> Option<Self> {
        if text.len() != FORWARD_ID_CHARS
            || !text
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        {
            return None;
        }
        u128::from_str_radix(text, 16).ok().map(Self)
    }

    pub(in crate::muc) fn write(
        self,
        into: &mut [u8; FORWARD_ID_CHARS],
    ) -> Result<&str, std::str::Utf8Error> {
        const DIGITS: &[u8; 16] = b"0123456789abcdef";
        let mut value = self.0;
        for slot in into.iter_mut().rev() {
            *slot = DIGITS[(value & 0xf) as usize];
            value >>= 4;
        }
        std::str::from_utf8(into)
    }
}

/// A request that the room forwarded to an occupant and that still waits for its answer.
#[derive(Debug)]
pub(in crate::muc) struct PendingIq {
    /// The requester's real full JID.
    pub(in crate::muc) requester: Arc<str>,
    pub(in crate::muc) requester_visit: u64,
    /// The nick that the forwarded request came from.
    pub(in crate::muc) requester_nick: Arc<str>,
    pub(in crate::muc) original_id: Option<Box<str>>,
    pub(in crate::muc) target_visit: u64,
    /// The nick that the requester wrote, which the answer comes from.
    pub(in crate::muc) target_nick: Arc<str>,
    /// The target's real full JID.
    pub(in crate::muc) target: Arc<str>,
    /// The request went to the target's bare JID.
    pub(in crate::muc) bare: bool,
    pub(in crate::muc) deadline: Instant,
}

impl PendingIq {
    /// The address the request went to, the target's bare JID, or the target's server, which bounces it.
    fn answered_by(&self, from: &str) -> bool {
        from == bare_jid(&self.target)
            || from == domain_of(&self.target)
            || (!self.bare && from == &*self.target)
    }
}

/// Why forwarded requests end without an answer from their target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Lapse {
    /// No answer came within [`PENDING_IQ_TIMEOUT`].
    Expired,
    /// The target left the room or changed its nick.
    Withdrawn,
}

/// Forwarded requests that each get one error instead of their answer.
#[derive(Debug)]
pub(in crate::muc) struct Lapsed {
    pub(in crate::muc) cause: Lapse,
    pub(in crate::muc) entries: Vec<PendingIq>,
}

impl Lapsed {
    pub(super) fn new(cause: Lapse, entries: Vec<PendingIq>) -> Option<Self> {
        (!entries.is_empty()).then_some(Self { cause, entries })
    }
}

/// The requests one room forwarded, in the order it forwarded them.
///
/// The handler and the room actor share it, and an entry leaves it only under its lock, so each request gets exactly
/// one answer or error.
#[derive(Debug, Default)]
pub(in crate::muc) struct PendingIqs(Vec<(ForwardId, PendingIq)>);

impl PendingIqs {
    pub(in crate::muc) fn admits(&self, requester_visit: u64) -> bool {
        self.0.len() < MAX_PENDING_IQS_PER_ROOM
            && self
                .0
                .iter()
                .filter(|(_, entry)| entry.requester_visit == requester_visit)
                .count()
                < MAX_PENDING_IQS_PER_VISIT
    }

    /// Call only after [`Self::admits`] accepted the requester under the same lock.
    pub(in crate::muc) fn insert(&mut self, id: ForwardId, entry: PendingIq) {
        self.0.push((id, entry));
    }

    /// Removes the request that `from` answers to `nick` with `id`.
    pub(in crate::muc) fn claim(&mut self, id: &str, nick: &str, from: &str) -> Option<PendingIq> {
        let id = ForwardId::parse(id)?;
        let position = self.0.iter().position(|(key, entry)| {
            *key == id && &*entry.requester_nick == nick && entry.answered_by(from)
        })?;
        Some(self.0.remove(position).1)
    }

    pub(in crate::muc) fn expired(&mut self, now: Instant) -> Vec<PendingIq> {
        self.take(|entry| entry.deadline <= now)
    }

    pub(in crate::muc) fn for_target(&mut self, visit: u64) -> Vec<PendingIq> {
        self.take(|entry| entry.target_visit == visit)
    }

    pub(in crate::muc) fn clear(&mut self) {
        self.0.clear();
    }

    pub(in crate::muc) fn drop_requester(&mut self, visit: u64) {
        self.0.retain(|(_, entry)| entry.requester_visit != visit);
    }

    #[cfg(test)]
    pub(in crate::muc) fn requesters(&self) -> Vec<&str> {
        self.0.iter().map(|(_, entry)| &*entry.requester).collect()
    }

    pub(in crate::muc) fn earliest(&self) -> Option<Instant> {
        self.0.iter().map(|(_, entry)| entry.deadline).min()
    }

    fn take(&mut self, mut matches: impl FnMut(&PendingIq) -> bool) -> Vec<PendingIq> {
        self.0
            .extract_if(.., |(_, entry)| matches(entry))
            .map(|(_, entry)| entry)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{FORWARD_ID_CHARS, ForwardId};

    #[test]
    fn forward_ids_are_written_and_read_as_32_lowercase_hex_characters() {
        for value in [0, 0xabc, u128::MAX] {
            let mut written = [0; FORWARD_ID_CHARS];
            let text = ForwardId(value).write(&mut written).unwrap().to_owned();
            assert_eq!(text.len(), FORWARD_ID_CHARS, "{text}");
            assert_eq!(ForwardId::parse(&text), Some(ForwardId(value)));
        }
        let mut written = [0; FORWARD_ID_CHARS];
        assert_eq!(
            ForwardId(0xabc).write(&mut written).unwrap(),
            "00000000000000000000000000000abc"
        );
        for other in [
            "00000000000000000000000000000ABC",
            "+0000000000000000000000000000abc",
            "0000000000000000000000000000abc",
            "000000000000000000000000000000abc",
        ] {
            assert_eq!(ForwardId::parse(other), None, "{other}");
        }
    }
}
