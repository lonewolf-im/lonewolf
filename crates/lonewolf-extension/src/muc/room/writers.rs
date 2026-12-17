// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use crate::muc::admin::MAX_BARE_JID_BYTES;

/// The least time between two writes of one user that change their own reserved nickname or the subject, and how long a
/// write holds its place.
pub(in crate::muc) const OWN_WRITE_INTERVAL: Duration = Duration::from_secs(10);
pub(super) const MAX_RECENT_WRITERS: usize = 64;
/// The address bytes of the recent writers together.
pub(super) const MAX_RECENT_WRITER_BYTES: usize = MAX_RECENT_WRITERS * 128;

const _: () = assert!(MAX_BARE_JID_BYTES <= MAX_RECENT_WRITER_BYTES);

/// The users whose change of their own reserved nickname or of the subject a persistent room stored within the last
/// interval, by bare JID.
#[derive(Debug, Default)]
pub(super) struct Writers(Vec<(Box<str>, Instant)>);

impl Writers {
    /// Whether the room may store a write of `bare` at `now`: the user did not write within the interval, and the room
    /// has a place for them.
    pub(super) fn admits(&self, bare: &str, now: Instant) -> bool {
        let mut held = 0;
        let mut bytes = 0;
        for (writer, _) in self.recent(now) {
            if **writer == *bare {
                return false;
            }
            held += 1;
            bytes += writer.len();
        }
        held < MAX_RECENT_WRITERS && bytes + bare.len() <= MAX_RECENT_WRITER_BYTES
    }

    /// Notes a write of `bare` at `now`, which the room admitted.
    pub(super) fn note(&mut self, bare: &str, now: Instant) {
        self.0
            .retain(|(_, wrote)| now.saturating_duration_since(*wrote) < OWN_WRITE_INTERVAL);
        self.0.push((bare.into(), now));
    }

    pub(super) fn forget(&mut self, account: &str) {
        self.0.retain(|(held, _)| **held != *account);
    }

    fn recent(&self, now: Instant) -> impl Iterator<Item = &(Box<str>, Instant)> {
        self.0
            .iter()
            .filter(move |(_, wrote)| now.saturating_duration_since(*wrote) < OWN_WRITE_INTERVAL)
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> Vec<&str> {
        self.0.iter().map(|(bare, _)| &**bare).collect()
    }
}
