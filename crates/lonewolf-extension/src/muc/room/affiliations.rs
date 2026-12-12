// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use super::rows::{Listed, StoredAffiliation};
use super::{Affiliation, AffiliationItem};

/// The address and reason bytes a room may keep for each entry it may hold.
pub(in crate::muc) const AFFILIATION_BYTES_PER_ENTRY: usize = 64;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Held {
    affiliation: Affiliation,
    /// Kept only for an outcast.
    reason: Option<Arc<str>>,
}

/// The bytes an entry counts against the room's limit, or None for an owner, which the limit does not count.
fn cost(jid: &str, affiliation: Affiliation, reason: Option<&str>) -> Option<usize> {
    match affiliation {
        Affiliation::Owner => None,
        Affiliation::Admin | Affiliation::Member => Some(jid.len()),
        Affiliation::Outcast => Some(jid.len() + reason.map_or(0, str::len)),
    }
}

/// The affiliations of one room by normalized bare JID or bare domain, in byte order of the address.
#[derive(Clone, Debug, Default)]
pub(super) struct Affiliations {
    entries: BTreeMap<Arc<str>, Held>,
    /// The owner's entry, also kept here because every room command reads it.
    owner: Option<Arc<str>>,
    /// The admins, members and outcasts.
    listed: usize,
    /// The address and reason bytes of the admins, members and outcasts.
    bytes: usize,
}

impl Affiliations {
    pub(super) fn with_owner(owner: Arc<str>) -> Self {
        let mut affiliations = Self::default();
        affiliations.set(&owner, Some(Affiliation::Owner), None);
        affiliations
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    /// The affiliation that `jid` holds by its own entry.
    pub(super) fn own(&self, jid: &str) -> Option<Affiliation> {
        self.entries.get(jid).map(|held| held.affiliation)
    }

    /// Whether `jid` holds an own entry with `affiliation` and `reason`, which an outcast alone keeps.
    pub(super) fn holds(
        &self,
        jid: &str,
        affiliation: Option<Affiliation>,
        reason: Option<&str>,
    ) -> bool {
        let reason = reason.filter(|_| affiliation == Some(Affiliation::Outcast));
        match (self.entries.get(jid), affiliation) {
            (Some(held), Some(affiliation)) => {
                held.affiliation == affiliation && held.reason.as_deref() == reason
            }
            (None, None) => true,
            (Some(_), None) | (None, Some(_)) => false,
        }
    }

    /// Every entry but the owner's, as a persistent room stores it.
    pub(super) fn rows(&self) -> impl Iterator<Item = StoredAffiliation> + '_ {
        self.entries.iter().filter_map(|(jid, held)| {
            Some(StoredAffiliation {
                jid: Arc::clone(jid),
                affiliation: Listed::of(held.affiliation)?,
                reason: held.reason.clone(),
            })
        })
    }

    /// The affiliation of the bare JID `bare`: its own entry, else outcast when its domain is banned.
    pub(super) fn of(&self, bare: &str) -> Option<Affiliation> {
        self.own(bare).or_else(|| {
            let (_, domain) = bare.split_once('@')?;
            (self.own(domain) == Some(Affiliation::Outcast)).then_some(Affiliation::Outcast)
        })
    }

    pub(super) fn owner(&self) -> Option<&str> {
        self.owner.as_deref()
    }

    /// Gives `jid` `affiliation`, keeping `reason` only for an outcast, or removes its entry when `affiliation` is None.
    pub(super) fn set(
        &mut self,
        jid: &Arc<str>,
        affiliation: Option<Affiliation>,
        reason: Option<&Arc<str>>,
    ) {
        if affiliation == Some(Affiliation::Owner) {
            self.owner = Some(Arc::clone(jid));
        } else if self.owner.as_ref() == Some(jid) {
            self.owner = None;
        }
        let old = match affiliation {
            Some(affiliation) => {
                let reason = reason.filter(|_| affiliation == Affiliation::Outcast);
                if let Some(cost) = cost(jid, affiliation, reason.map(|reason| &**reason)) {
                    self.listed += 1;
                    self.bytes += cost;
                }
                let held = Held {
                    affiliation,
                    reason: reason.cloned(),
                };
                self.entries.insert(Arc::clone(jid), held)
            }
            None => self.entries.remove(&**jid),
        };
        if let Some(old) = old
            && let Some(cost) = cost(jid, old.affiliation, old.reason.as_deref())
        {
            self.listed -= 1;
            self.bytes -= cost;
        }
    }

    /// Removes the entry of `jid` unless it is the owner's. Returns whether an entry went.
    pub(super) fn remove_listed(&mut self, jid: &str) -> bool {
        let Some(cost) = self
            .entries
            .get(jid)
            .and_then(|held| cost(jid, held.affiliation, held.reason.as_deref()))
        else {
            return false;
        };
        self.entries.remove(jid);
        self.listed -= 1;
        self.bytes -= cost;
        true
    }

    /// Whether the entries stay within `max_entries` and its byte budget once every item of `items` applies, the last
    /// item for an address deciding its entry. Entries restored beyond a limit lowered since only refuse growth.
    pub(super) fn admits(&self, items: &[AffiliationItem], max_entries: NonZeroUsize) -> bool {
        let (mut listed, mut bytes) = (self.listed, self.bytes);
        for (index, item) in items.iter().enumerate() {
            if items[index + 1..].iter().any(|later| later.jid == item.jid) {
                continue;
            }
            let added = item
                .affiliation
                .and_then(|affiliation| cost(&item.jid, affiliation, item.reason.as_deref()));
            if let Some(added) = added {
                listed += 1;
                bytes += added;
            }
            let removed = self
                .entries
                .get(&*item.jid)
                .and_then(|held| cost(&item.jid, held.affiliation, held.reason.as_deref()));
            if let Some(removed) = removed {
                listed -= 1;
                bytes -= removed;
            }
        }
        let within = listed <= max_entries.get()
            && bytes
                <= max_entries
                    .get()
                    .saturating_mul(AFFILIATION_BYTES_PER_ENTRY);
        within || (listed <= self.listed && bytes <= self.bytes)
    }

    /// The addresses that hold `affiliation` with their kept reasons, in byte order of the address.
    pub(super) fn holding(
        &self,
        affiliation: Affiliation,
    ) -> impl Iterator<Item = (&Arc<str>, Option<&Arc<str>>)> {
        self.entries
            .iter()
            .filter(move |(_, held)| held.affiliation == affiliation)
            .map(|(jid, held)| (jid, held.reason.as_ref()))
    }

    #[cfg(test)]
    pub(super) fn entries(&self) -> Vec<(Box<str>, Affiliation)> {
        self.entries
            .iter()
            .map(|(jid, held)| ((&**jid).into(), held.affiliation))
            .collect()
    }

    #[cfg(test)]
    pub(super) fn totals(&self) -> (usize, usize) {
        (self.listed, self.bytes)
    }
}
