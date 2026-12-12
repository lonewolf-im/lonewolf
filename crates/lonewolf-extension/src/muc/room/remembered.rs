// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;

use super::Role;

/// The address bytes a room may keep for each role it may remember.
const ADDRESS_BYTES_PER_ROLE: usize = 64;

/// The `participant` and `visitor` roles that requests set, by bare JID, oldest first.
#[derive(Debug, Default)]
pub(super) struct RememberedRoles {
    entries: VecDeque<(Box<str>, Role)>,
    /// The bytes of every address in `entries`.
    bytes: usize,
}

impl RememberedRoles {
    /// Remembers `role` for `bare` as its newest entry, or forgets `bare` when `role` is its default or `moderator`.
    /// Drops the oldest entries until the new one fits `max_entries` and its address bytes. An address longer than all
    /// those bytes is not remembered and drops nothing.
    pub(super) fn set(&mut self, bare: &str, role: Role, default: Role, max_entries: usize) {
        self.forget(bare);
        let max_bytes = max_entries.saturating_mul(ADDRESS_BYTES_PER_ROLE);
        if role == default || role == Role::Moderator || bare.len() > max_bytes {
            return;
        }
        while self.entries.len() >= max_entries || self.bytes + bare.len() > max_bytes {
            let Some((dropped, _)) = self.entries.pop_front() else {
                return;
            };
            self.bytes -= dropped.len();
        }
        self.bytes += bare.len();
        self.entries.push_back((bare.into(), role));
    }

    pub(super) fn forget(&mut self, bare: &str) {
        let Some(position) = self.entries.iter().position(|(held, _)| **held == *bare) else {
            return;
        };
        if let Some((dropped, _)) = self.entries.remove(position) {
            self.bytes -= dropped.len();
        }
    }

    /// Forgets every address for which `forgets` holds.
    pub(super) fn forget_where(&mut self, mut forgets: impl FnMut(&str) -> bool) {
        let bytes = &mut self.bytes;
        self.entries.retain(|(bare, _)| {
            let forgotten = forgets(bare);
            if forgotten {
                *bytes -= bare.len();
            }
            !forgotten
        });
    }

    pub(super) fn get(&self, bare: &str) -> Option<Role> {
        self.entries
            .iter()
            .find(|(held, _)| **held == *bare)
            .map(|(_, role)| *role)
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
    }

    #[cfg(test)]
    pub(super) fn held(&self) -> Vec<(&str, Role)> {
        self.entries
            .iter()
            .map(|(bare, role)| (&**bare, *role))
            .collect()
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }
}
