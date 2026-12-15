// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use crate::muc::admin::MAX_BARE_JID_BYTES;

/// The least time between two requests of one user that the room takes, and how long a request holds its place.
pub(super) const REGISTRATION_REQUEST_INTERVAL: Duration = Duration::from_secs(60);
pub(super) const MAX_REGISTRATION_REQUESTERS: usize = 8;
/// The address bytes of the recent requesters together.
pub(super) const MAX_REGISTRATION_REQUESTER_BYTES: usize = MAX_REGISTRATION_REQUESTERS * 256;

const _: () = assert!(MAX_BARE_JID_BYTES <= MAX_REGISTRATION_REQUESTER_BYTES);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Admission {
    Admitted,
    /// The user already asked within the interval.
    Repeated,
    /// Too many other users asked within the interval.
    Full,
}

/// The users who asked a room for a membership within the last interval, by bare JID.
#[derive(Debug, Default)]
pub(super) struct Requesters(Vec<(Box<str>, Instant)>);

impl Requesters {
    /// Takes a request of `bare` at `now`, unless the user or too many others asked within the interval.
    pub(super) fn admit(&mut self, bare: &str, now: Instant) -> Admission {
        self.0.retain(|(_, asked)| {
            now.saturating_duration_since(*asked) < REGISTRATION_REQUEST_INTERVAL
        });
        if self.0.iter().any(|(held, _)| **held == *bare) {
            return Admission::Repeated;
        }
        let bytes: usize = self.0.iter().map(|(held, _)| held.len()).sum();
        if self.0.len() == MAX_REGISTRATION_REQUESTERS
            || bytes + bare.len() > MAX_REGISTRATION_REQUESTER_BYTES
        {
            return Admission::Full;
        }
        self.0.push((bare.into(), now));
        Admission::Admitted
    }

    pub(super) fn forget(&mut self, account: &str) {
        self.0.retain(|(held, _)| **held != *account);
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> Vec<&str> {
        self.0.iter().map(|(bare, _)| &**bare).collect()
    }
}
