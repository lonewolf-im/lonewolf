// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use super::{AFFILIATION_BYTES_PER_ENTRY, MAX_OWNER_BYTES, MAX_OWNERS};
use crate::muc::admin::MAX_BARE_JID_BYTES;
use crate::muc::options::MAX_AFFILIATIONS_PER_ROOM;

/// The least time between two writes of one user that change their own reserved nickname or the subject, and how long a
/// write holds its place.
pub(in crate::muc) const OWN_WRITE_INTERVAL: Duration = Duration::from_secs(10);
/// The places of the local or of the remote users who are neither owner nor admin.
pub(super) const MAX_RECENT_WRITERS: usize = 64;
/// The address bytes of the local or of the remote users who are neither owner nor admin together.
pub(super) const MAX_RECENT_WRITER_BYTES: usize = MAX_RECENT_WRITERS * 128;
/// The places of owners and admins, as many as a room can hold at once.
pub(super) const MAX_RECENT_MANAGERS: usize = MAX_OWNERS + MAX_AFFILIATIONS_PER_ROOM;
/// The address bytes of owners and admins together, within the byte budgets of the owners and of the lists.
pub(super) const MAX_RECENT_MANAGER_BYTES: usize =
    MAX_OWNER_BYTES + MAX_AFFILIATIONS_PER_ROOM * AFFILIATION_BYTES_PER_ENTRY;

const _: () = assert!(MAX_BARE_JID_BYTES <= MAX_RECENT_WRITER_BYTES);
const _: () = assert!(MAX_BARE_JID_BYTES <= MAX_RECENT_MANAGER_BYTES);

/// The places that a write takes. A write keeps its places until it expires, also after its writer's demotion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Place {
    /// An owner or admin.
    Managing,
    /// Another user with an account of this server.
    Local,
    /// Another user from another server.
    Remote,
}

#[derive(Debug)]
struct Write {
    writer: Box<str>,
    wrote: Instant,
    place: Place,
}

/// The users whose change of their own reserved nickname or of the subject a persistent room stored within the last
/// interval, by bare JID. Owners and admins, local users and remote users have places apart, so that none of them can
/// fill the places of another.
#[derive(Debug, Default)]
pub(super) struct Writers(Vec<Write>);

impl Writers {
    /// Whether the room may store a write of `bare` at `now`: the user did not write within the interval, and one of
    /// the places of `place` is free.
    pub(super) fn admits(&self, bare: &str, place: Place, now: Instant) -> bool {
        let mut held = 0;
        let mut bytes = 0;
        for write in self.recent(now) {
            if *write.writer == *bare {
                return false;
            }
            if write.place == place {
                held += 1;
                bytes += write.writer.len();
            }
        }
        let (max_held, max_bytes) = match place {
            Place::Managing => (MAX_RECENT_MANAGERS, MAX_RECENT_MANAGER_BYTES),
            Place::Local | Place::Remote => (MAX_RECENT_WRITERS, MAX_RECENT_WRITER_BYTES),
        };
        held < max_held && bytes + bare.len() <= max_bytes
    }

    /// Notes a write of `bare` at `now`, which the room admitted.
    pub(super) fn note(&mut self, bare: &str, place: Place, now: Instant) {
        self.expire(now);
        self.0.push(Write {
            writer: bare.into(),
            wrote: now,
            place,
        });
    }

    /// Drops the writes whose interval ended by `now`.
    pub(super) fn expire(&mut self, now: Instant) {
        self.0.retain(|write| is_recent(write, now));
    }

    pub(super) fn forget(&mut self, account: &str) {
        self.0.retain(|write| *write.writer != *account);
    }

    fn recent(&self, now: Instant) -> impl Iterator<Item = &Write> {
        self.0.iter().filter(move |write| is_recent(write, now))
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> Vec<&str> {
        self.0.iter().map(|write| &*write.writer).collect()
    }
}

fn is_recent(write: &Write, now: Instant) -> bool {
    now.saturating_duration_since(write.wrote) < OWN_WRITE_INTERVAL
}
