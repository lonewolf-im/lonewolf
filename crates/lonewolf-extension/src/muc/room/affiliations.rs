// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;

use super::registry::creator_key_of;
use super::rows::{Listed, StoredAffiliation};
use super::{Affiliation, AffiliationItem, may_reserve_nick};

/// The address, nickname and reason bytes a room may keep for each entry it may hold.
pub(in crate::muc) const AFFILIATION_BYTES_PER_ENTRY: usize = 64;
pub(in crate::muc) const MAX_RESERVED_NICK_BYTES: usize = 256;

#[derive(Clone, Debug, Eq, PartialEq)]
struct Held {
    affiliation: Affiliation,
    /// Kept only for an outcast.
    reason: Option<Arc<str>>,
    /// The reserved nickname, which an outcast never holds.
    nick: Option<Arc<str>>,
}

impl Held {
    fn cost(&self, jid: &str) -> Option<usize> {
        cost(
            jid,
            self.affiliation,
            self.reason.as_deref(),
            self.nick.as_deref(),
        )
    }
}

/// The bytes an entry counts against the room's limit, or None for an owner, which the limit does not count.
fn cost(
    jid: &str,
    affiliation: Affiliation,
    reason: Option<&str>,
    nick: Option<&str>,
) -> Option<usize> {
    let kept = match affiliation {
        Affiliation::Owner => return None,
        Affiliation::Admin | Affiliation::Member => nick,
        Affiliation::Outcast => reason,
    };
    Some(jid.len() + kept.map_or(0, str::len))
}

/// An owner's entry, with whether its address is an account of this server.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Owner {
    jid: Arc<str>,
    local: bool,
}

/// The creator key that a room counts against: the bare JID of a local account, or the domain of a remote server.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct Holder {
    key: Box<str>,
    local: bool,
}

impl Holder {
    /// The key of `jid`, a full or bare JID, which `remote` places on another server.
    pub(super) fn of(jid: &str, remote: bool) -> Self {
        Self {
            key: creator_key_of(jid, remote).into(),
            local: !remote,
        }
    }

    /// A stored holder, which is a local account because only one may hold a persistent room.
    pub(super) fn stored(key: Box<str>) -> Self {
        Self { key, local: true }
    }

    pub(super) fn key(&self) -> &str {
        &self.key
    }

    pub(super) fn is_local(&self) -> bool {
        self.local
    }

    /// Whether the holder is one of the deleted local accounts that `deleted` picks.
    pub(super) fn is_deleted(&self, deleted: impl Fn(&str) -> bool) -> bool {
        self.local && deleted(&self.key)
    }

    /// Moves the room to the first owner of `affiliations` when the holder is one of the deleted accounts that
    /// `deleted` picks.
    pub(super) fn forget(&mut self, affiliations: &Affiliations, deleted: impl Fn(&str) -> bool) {
        if !self.is_deleted(deleted) {
            return;
        }
        if let Some(first) = affiliations.owners.first() {
            *self = Self::of(&first.jid, !first.local);
        }
    }
}

/// The affiliations of one room by normalized bare JID or bare domain, in byte order of the address.
#[derive(Clone, Debug, Default)]
pub(super) struct Affiliations {
    entries: BTreeMap<Arc<str>, Held>,
    /// The owners' entries with whether each is local, in byte order of the address, also kept apart because every
    /// room command reads the first.
    owners: Vec<Owner>,
    /// The bare JID that holds each reserved nickname.
    nicks: HashMap<Arc<str>, Arc<str>>,
    /// The admins, members and outcasts.
    listed: usize,
    /// The address, nickname and reason bytes of the admins, members and outcasts.
    bytes: usize,
}

impl Affiliations {
    /// `local` tells whether `owner` is an account of this server.
    pub(super) fn with_owner(owner: Arc<str>, local: bool) -> Self {
        let mut affiliations = Self::default();
        affiliations.set(&owner, Some(Affiliation::Owner), None, local);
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

    /// The bare JID that holds the reserved nickname `nick`.
    pub(super) fn reserved_by(&self, nick: &str) -> Option<&str> {
        self.nicks.get(nick).map(|holder| &**holder)
    }

    pub(super) fn nick_of(&self, bare: &str) -> Option<&Arc<str>> {
        self.entries.get(bare)?.nick.as_ref()
    }

    /// The bare JID that holds the reserved nickname `nick` once `items` apply in order.
    pub(super) fn reserved_after<'a>(
        &'a self,
        nick: &str,
        items: &'a [AffiliationItem],
    ) -> Option<&'a str> {
        items.iter().fold(self.reserved_by(nick), |holder, item| {
            match item.reservation() {
                Some(Some(given)) if **given == *nick => Some(&item.jid),
                Some(_) if holder == Some(&*item.jid) => None,
                Some(_) | None => holder,
            }
        })
    }

    /// The reserved nickname of `jid` once `items` apply in order.
    pub(super) fn nick_after<'a>(
        &'a self,
        jid: &str,
        items: &'a [AffiliationItem],
    ) -> Option<&'a Arc<str>> {
        items
            .iter()
            .rev()
            .filter(|item| *item.jid == *jid)
            .find_map(AffiliationItem::reservation)
            .unwrap_or_else(|| self.nick_of(jid))
    }

    /// Whether `jid` holds an own entry with `affiliation`, `reason`, which an outcast alone keeps, and `nick`.
    pub(super) fn holds(
        &self,
        jid: &str,
        affiliation: Option<Affiliation>,
        reason: Option<&str>,
        nick: Option<&Arc<str>>,
    ) -> bool {
        let reason = reason.filter(|_| affiliation == Some(Affiliation::Outcast));
        match (self.entries.get(jid), affiliation) {
            (Some(held), Some(affiliation)) => {
                held.affiliation == affiliation
                    && held.reason.as_deref() == reason
                    && held.nick.as_ref() == nick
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
                nick: held.nick.clone(),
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

    /// The first owner in byte order of the address.
    pub(super) fn first_owner(&self) -> Option<&str> {
        self.owners.first().map(|owner| &*owner.jid)
    }

    /// The owners in byte order of the address.
    pub(super) fn owners(&self) -> impl Iterator<Item = &str> + Clone {
        self.owners.iter().map(|owner| &*owner.jid)
    }

    /// The owners with their reserved nicknames, in byte order of the address.
    pub(super) fn owners_with_nicks(&self) -> impl Iterator<Item = (&str, Option<&str>)> + Clone {
        self.owners()
            .map(|owner| (owner, self.nick_of(owner).map(|nick| &**nick)))
    }

    pub(super) fn owners_are_local(&self) -> bool {
        self.owners.iter().all(|owner| owner.local)
    }

    /// Whether every owner is one of the deleted local accounts that `deleted` picks, so no owner would remain.
    pub(super) fn is_owned_only_by(&self, deleted: impl Fn(&str) -> bool) -> bool {
        !self.owners.is_empty()
            && self
                .owners
                .iter()
                .all(|owner| owner.local && deleted(&owner.jid))
    }

    /// Whether an owner is one of the deleted local accounts that `deleted` picks.
    pub(super) fn is_owned_by(&self, deleted: impl Fn(&str) -> bool) -> bool {
        self.owners
            .iter()
            .any(|owner| owner.local && deleted(&owner.jid))
    }

    /// Gives `jid` `affiliation`, keeping `reason` only for an outcast and `local` only for an owner, or removes its
    /// entry when `affiliation` is None. A reserved nickname stays unless the new affiliation cannot hold one.
    pub(super) fn set(
        &mut self,
        jid: &Arc<str>,
        affiliation: Option<Affiliation>,
        reason: Option<&Arc<str>>,
        local: bool,
    ) {
        let owns = affiliation == Some(Affiliation::Owner);
        match self.owners.binary_search_by(|owner| owner.jid.cmp(jid)) {
            Ok(index) if !owns => {
                self.owners.remove(index);
            }
            Err(index) if owns => self.owners.insert(
                index,
                Owner {
                    jid: Arc::clone(jid),
                    local,
                },
            ),
            Ok(_) | Err(_) => {}
        }
        let keeps_nick = may_reserve_nick(affiliation);
        let old = match affiliation {
            Some(affiliation) => {
                let held = Held {
                    affiliation,
                    reason: reason
                        .filter(|_| affiliation == Affiliation::Outcast)
                        .cloned(),
                    nick: self.nick_of(jid).filter(|_| keeps_nick).cloned(),
                };
                if let Some(cost) = held.cost(jid) {
                    self.listed += 1;
                    self.bytes += cost;
                }
                self.entries.insert(Arc::clone(jid), held)
            }
            None => self.entries.remove(&**jid),
        };
        let Some(old) = old else {
            return;
        };
        if let Some(cost) = old.cost(jid) {
            self.listed -= 1;
            self.bytes -= cost;
        }
        if let Some(nick) = old.nick.filter(|_| !keeps_nick) {
            self.nicks.remove(&nick);
        }
    }

    /// Reserves `nick` for `jid` in place of an earlier nickname, or releases that one when `nick` is None. Does
    /// nothing when `jid` is no owner, admin or member, or when another address holds `nick`.
    pub(super) fn reserve(&mut self, jid: &Arc<str>, nick: Option<&Arc<str>>) {
        if nick
            .and_then(|nick| self.reserved_by(nick))
            .is_some_and(|holder| *holder != **jid)
        {
            return;
        }
        let Some(held) = self
            .entries
            .get_mut(&**jid)
            .filter(|held| may_reserve_nick(Some(held.affiliation)))
        else {
            return;
        };
        let old = std::mem::replace(&mut held.nick, nick.cloned());
        if held.affiliation != Affiliation::Owner {
            self.bytes += nick.map_or(0, |nick| nick.len());
            self.bytes -= old.as_ref().map_or(0, |old| old.len());
        }
        if let Some(old) = old {
            self.nicks.remove(&old);
        }
        if let Some(nick) = nick {
            self.nicks.insert(Arc::clone(nick), Arc::clone(jid));
        }
    }

    /// Removes the entry of `account`, the bare JID of a deleted local account: an admin, member or ban entry, or an
    /// owner's entry while another owner remains. Returns whether an entry went.
    pub(super) fn forget(&mut self, account: &str) -> bool {
        if let Ok(index) = self
            .owners
            .binary_search_by(|owner| (*owner.jid).cmp(account))
        {
            if !self.owners[index].local || self.owners.len() == 1 {
                return false;
            }
            self.owners.remove(index);
        }
        let Some(held) = self.entries.remove(account) else {
            return false;
        };
        if let Some(cost) = held.cost(account) {
            self.listed -= 1;
            self.bytes -= cost;
        }
        if let Some(nick) = held.nick {
            self.nicks.remove(&nick);
        }
        true
    }

    /// The owners and their address and nickname bytes once every item of `items` applies, the last item for an
    /// address deciding its affiliation.
    pub(super) fn owners_after(&self, items: &[AffiliationItem]) -> (usize, usize) {
        let mut owners = self.owners.len();
        let mut bytes: usize = self
            .owners_with_nicks()
            .map(|(owner, nick)| owner.len() + nick.map_or(0, str::len))
            .sum();
        for item in deciding_items(items) {
            if item.affiliation == Some(Affiliation::Owner) {
                owners += 1;
                bytes += item.jid.len();
                bytes += self
                    .nick_after(&item.jid, items)
                    .map_or(0, |nick| nick.len());
            }
            if self.own(&item.jid) == Some(Affiliation::Owner) {
                owners -= 1;
                bytes -= item.jid.len();
                bytes -= self.nick_of(&item.jid).map_or(0, |nick| nick.len());
            }
        }
        (owners, bytes)
    }

    /// The owners with their reserved nicknames once every item of `items` applies, in byte order of the address, or
    /// None when the items change neither.
    pub(super) fn next_owners<'a>(
        &'a self,
        items: &'a [AffiliationItem],
    ) -> Option<Vec<(&'a str, Option<&'a str>)>> {
        let changes = |item: &AffiliationItem| {
            let was = self.own(&item.jid) == Some(Affiliation::Owner);
            let is = item.affiliation == Some(Affiliation::Owner);
            was != is || (is && self.nick_of(&item.jid) != self.nick_after(&item.jid, items))
        };
        if !deciding_items(items).any(changes) {
            return None;
        }
        let mut owners: Vec<_> = self
            .owners_with_nicks()
            .filter(|(owner, _)| !items.iter().any(|item| *item.jid == **owner))
            .collect();
        owners.extend(
            deciding_items(items)
                .filter(|item| item.affiliation == Some(Affiliation::Owner))
                .map(|item| {
                    let nick = self.nick_after(&item.jid, items);
                    (&*item.jid, nick.map(|nick| &**nick))
                }),
        );
        owners.sort_unstable();
        Some(owners)
    }

    /// Whether the entries stay within `max_entries` and its byte budget once every item of `items` applies, the last
    /// item for an address deciding its affiliation. Entries restored beyond a limit lowered since only refuse growth.
    pub(super) fn admits(&self, items: &[AffiliationItem], max_entries: NonZeroUsize) -> bool {
        let (mut listed, mut bytes) = (self.listed, self.bytes);
        for item in deciding_items(items) {
            let added = item.affiliation.and_then(|affiliation| {
                let nick = self.nick_after(&item.jid, items);
                cost(
                    &item.jid,
                    affiliation,
                    item.reason.as_deref(),
                    nick.map(|nick| &**nick),
                )
            });
            if let Some(added) = added {
                listed += 1;
                bytes += added;
            }
            let removed = self
                .entries
                .get(&*item.jid)
                .and_then(|held| held.cost(&item.jid));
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

    /// Whether the entries stay within `max_entries` and its byte budget once each of `jids`, distinct addresses, is
    /// added as a member, counting each as new even when it already holds an affiliation, so that the answer reveals
    /// nothing about who does.
    pub(super) fn admits_new_members(&self, jids: &[&str], max_entries: NonZeroUsize) -> bool {
        let listed = self.listed.saturating_add(jids.len());
        let bytes = jids
            .iter()
            .fold(self.bytes, |bytes, jid| bytes.saturating_add(jid.len()));
        listed <= max_entries.get()
            && bytes
                <= max_entries
                    .get()
                    .saturating_mul(AFFILIATION_BYTES_PER_ENTRY)
    }

    /// The addresses that hold `affiliation` with their kept reasons and reserved nicknames, in byte order of the
    /// address.
    pub(super) fn holding(
        &self,
        affiliation: Affiliation,
    ) -> impl Iterator<Item = (&Arc<str>, Option<&Arc<str>>, Option<&Arc<str>>)> {
        self.entries
            .iter()
            .filter(move |(_, held)| held.affiliation == affiliation)
            .map(|(jid, held)| (jid, held.reason.as_ref(), held.nick.as_ref()))
    }

    #[cfg(test)]
    pub(super) fn owner_flags(&self) -> Vec<(Box<str>, bool)> {
        self.owners
            .iter()
            .map(|owner| ((&*owner.jid).into(), owner.local))
            .collect()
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

    #[cfg(test)]
    pub(super) fn assert_consistent(&self) {
        let held: HashMap<_, _> = self
            .entries
            .iter()
            .filter_map(|(jid, held)| Some((held.nick.clone()?, Arc::clone(jid))))
            .collect();
        assert_eq!(held, self.nicks, "the nickname index and the entries agree");
        let costs = self.entries.iter().filter_map(|(jid, held)| held.cost(jid));
        assert_eq!(
            (costs.clone().count(), costs.sum()),
            (self.listed, self.bytes),
            "the totals and the entries agree"
        );
    }
}

/// The items of `items` that decide an entry: the last one for each address.
pub(super) fn deciding_items(items: &[AffiliationItem]) -> impl Iterator<Item = &AffiliationItem> {
    items
        .iter()
        .enumerate()
        .filter(|(index, item)| !items[index + 1..].iter().any(|later| later.jid == item.jid))
        .map(|(_, item)| item)
}
