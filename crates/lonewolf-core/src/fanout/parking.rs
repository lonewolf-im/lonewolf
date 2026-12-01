// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use lonewolf_extension::service::Outgoing;
use lonewolf_util::arena::ChunkAllocator;

use super::{
    MAX_PARKED_RECIPIENTS, MAX_TOMBSTONES, PARK_RETRY_MIN, PARKED_PER_OWNER, PARKED_STANZAS, Run,
};
use crate::router::RoutedStanza;
use crate::router::metrics::ServiceMetrics;
use crate::stages::service::Admitted;

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    pub(super) entries: usize,
    pub(super) per_owner: usize,
    pub(super) tombstones: usize,
}

impl Limits {
    pub(super) const PRODUCTION: Self = Self {
        entries: MAX_PARKED_RECIPIENTS,
        per_owner: PARKED_PER_OWNER,
        tombstones: MAX_TOMBSTONES,
    };
}

trait Parts {
    fn parts(&self) -> (&str, &str, &str);
}

struct Key {
    domain: Arc<str>,
    from: Box<str>,
    to: Box<str>,
}

impl Parts for Key {
    fn parts(&self) -> (&str, &str, &str) {
        (&self.domain, &self.from, &self.to)
    }
}

struct Probe<'a>(&'a str, &'a str, &'a str);

impl Parts for Probe<'_> {
    fn parts(&self) -> (&str, &str, &str) {
        (self.0, self.1, self.2)
    }
}

impl Hash for dyn Parts + '_ {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

impl PartialEq for dyn Parts + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn Parts + '_ {}

/// The service domain, bare `from` and `to` of a stanza, shared by an entry, its schedule slot and its tombstone.
#[derive(Clone)]
pub(super) struct KeyRef(Rc<Key>);

impl KeyRef {
    pub(super) fn new(domain: &Arc<str>, from: &str, to: &str) -> Self {
        Self(Rc::new(Key {
            domain: Arc::clone(domain),
            from: Box::from(from),
            to: Box::from(to),
        }))
    }

    pub(super) fn domain(&self) -> &Arc<str> {
        &self.0.domain
    }

    pub(super) fn to(&self) -> &str {
        &self.0.to
    }
}

impl Hash for KeyRef {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.parts().hash(state);
    }
}

impl PartialEq for KeyRef {
    fn eq(&self, other: &Self) -> bool {
        self.0.parts() == other.0.parts()
    }
}

impl Eq for KeyRef {}

impl<'a> Borrow<dyn Parts + 'a> for KeyRef {
    fn borrow(&self) -> &(dyn Parts + 'a) {
        &*self.0
    }
}

pub(super) struct Held<A: ChunkAllocator> {
    pub(super) run: Run<A>,
    pub(super) carried: Option<Outgoing<A>>,
}

enum Item<A: ChunkAllocator> {
    Stanza(Outgoing<A>),
    Source(Held<A>),
}

pub(super) enum Front {
    Empty,
    Stanza,
    Source,
}

pub(super) struct Entry<A: ChunkAllocator> {
    key: KeyRef,
    id: u64,
    pub(super) recipient: u64,
    remote: bool,
    head: Option<Admitted<A>>,
    backlog: VecDeque<Item<A>>,
    buffered: usize,
    holds_source: bool,
    report: RoutedStanza<A>,
    stanzas: usize,
    pub(super) parked_at: Instant,
    pub(super) progress_at: Instant,
    pub(super) backoff: Duration,
    pub(super) next_at: Instant,
    metrics: Arc<ServiceMetrics>,
    lane: usize,
}

impl<A: ChunkAllocator> Entry<A> {
    fn gauge(&self, delta: isize) {
        if let Some(slot) = self.metrics.parked_stanzas_lane(self.lane) {
            let amount = u32::try_from(delta.unsigned_abs()).unwrap_or(u32::MAX);
            if delta >= 0 {
                slot.fetch_add(amount, Ordering::Relaxed);
            } else {
                slot.fetch_sub(amount, Ordering::Relaxed);
            }
        }
    }

    fn counted(&mut self, delta: isize) {
        self.stanzas = self.stanzas.saturating_add_signed(delta);
        self.gauge(delta);
    }

    pub(super) fn key(&self) -> &KeyRef {
        &self.key
    }

    /// The bare JID of a local recipient, or the domain of a remote one.
    fn owner(&self) -> &str {
        owner_of(self.key.to(), self.remote)
    }

    pub(super) fn report(&self) -> &RoutedStanza<A> {
        &self.report
    }

    pub(super) fn buffered(&self) -> usize {
        self.buffered
    }

    pub(super) fn holds_source(&self) -> bool {
        self.holds_source
    }

    pub(super) fn set_head(&mut self, head: Admitted<A>) {
        if self.head.replace(head).is_none() {
            self.counted(1);
        }
    }

    pub(super) fn take_head(&mut self) -> Option<Admitted<A>> {
        let head = self.head.take();
        if head.is_some() {
            self.counted(-1);
        }
        head
    }

    /// The caller checked `buffered` against `PARKED_STANZAS`.
    pub(super) fn buffer(&mut self, out: Outgoing<A>) {
        debug_assert!(self.buffered < PARKED_STANZAS);
        self.backlog.push_back(Item::Stanza(out));
        self.buffered += 1;
        self.counted(1);
    }

    /// A held source gives its lane budget back.
    pub(super) fn hold(&mut self, mut held: Held<A>) {
        debug_assert!(!self.holds_source);
        held.run.release_budget();
        if held.carried.is_some() {
            self.counted(1);
        }
        self.backlog.push_back(Item::Source(held));
        self.holds_source = true;
    }

    pub(super) fn front(&self) -> Front {
        match self.backlog.front() {
            None => Front::Empty,
            Some(Item::Stanza(_)) => Front::Stanza,
            Some(Item::Source(_)) => Front::Source,
        }
    }

    pub(super) fn pop_stanza(&mut self) -> Option<Outgoing<A>> {
        match self.backlog.pop_front()? {
            Item::Stanza(out) => {
                self.buffered -= 1;
                self.counted(-1);
                Some(out)
            }
            held @ Item::Source(_) => {
                self.backlog.push_front(held);
                None
            }
        }
    }

    /// The carried stanza first, then one stanza per pull; the source leaves the backlog when it ends or strays.
    pub(super) fn source_next(&mut self, metrics: &ServiceMetrics) -> Option<Outgoing<A>> {
        let Some(Item::Source(held)) = self.backlog.front_mut() else {
            return None;
        };
        if let Some(out) = held.carried.take() {
            self.counted(-1);
            return Some(out);
        }
        let Some(Item::Source(held)) = self.backlog.front_mut() else {
            return None;
        };
        let next = held.run.next_declared(metrics);
        if next.is_none() {
            self.backlog.pop_front();
            self.holds_source = false;
        }
        next
    }
}

impl<A: ChunkAllocator> Drop for Entry<A> {
    fn drop(&mut self) {
        if let Some(slot) = self.metrics.parked_lane(self.lane) {
            slot.fetch_sub(1, Ordering::Relaxed);
        }
        let stanzas = isize::try_from(self.stanzas).unwrap_or(isize::MAX);
        self.gauge(-stanzas);
    }
}

pub(super) enum Seen {
    Free,
    Entry,
    Tombstone,
}

pub(super) enum Room {
    Free,
    GiveUpNewcomer(Cause),
    Evict(KeyRef),
}

pub(super) enum Cause {
    Quota,
    Cap,
}

struct Tombstone {
    recipient: u64,
    until: Instant,
    seq: u64,
}

pub(super) struct Parking<A: ChunkAllocator> {
    entries: HashMap<KeyRef, Entry<A>>,
    due: BTreeMap<(Instant, u64), KeyRef>,
    tombstones: HashMap<KeyRef, Tombstone>,
    oldest: BTreeMap<u64, KeyRef>,
    next_id: u64,
    next_seq: u64,
    limits: Limits,
    metrics: Arc<ServiceMetrics>,
    lane: usize,
}

impl<A: ChunkAllocator> Drop for Parking<A> {
    fn drop(&mut self) {
        self.entries.clear();
        for slot in [
            self.metrics.parked_lane(self.lane),
            self.metrics.parked_stanzas_lane(self.lane),
        ]
        .into_iter()
        .flatten()
        {
            slot.store(0, Ordering::Relaxed);
        }
    }
}

impl<A: ChunkAllocator> Parking<A> {
    pub(super) fn new(metrics: Arc<ServiceMetrics>, lane: usize, limits: Limits) -> Self {
        Self {
            entries: HashMap::new(),
            due: BTreeMap::new(),
            tombstones: HashMap::new(),
            oldest: BTreeMap::new(),
            next_id: 0,
            next_seq: 0,
            limits,
            metrics,
            lane,
        }
    }

    pub(super) fn is_idle(&self) -> bool {
        self.entries.is_empty() && self.tombstones.is_empty()
    }

    pub(super) fn next_due(&self) -> Option<Instant> {
        self.due.first_key_value().map(|((at, _), _)| *at)
    }

    /// Removes an entry or tombstone of another recipient number and an expired tombstone.
    pub(super) fn lookup(
        &mut self,
        now: Instant,
        domain: &str,
        from: &str,
        to: &str,
        recipient: u64,
    ) -> Seen {
        let probe = Probe(domain, from, to);
        let probe: &dyn Parts = &probe;
        if let Some(entry) = self.entries.get(probe) {
            if entry.recipient == recipient {
                return Seen::Entry;
            }
            if let Some(entry) = self.entries.remove(probe) {
                self.unschedule(&entry);
            }
            return Seen::Free;
        }
        let Some(tombstone) = self.tombstones.get(probe) else {
            return Seen::Free;
        };
        if tombstone.recipient == recipient && now < tombstone.until {
            return Seen::Tombstone;
        }
        if let Some(tombstone) = self.tombstones.remove(probe) {
            self.oldest.remove(&tombstone.seq);
        }
        Seen::Free
    }

    pub(super) fn lookup_key(&self, domain: &str, from: &str, to: &str) -> Option<&Entry<A>> {
        let probe = Probe(domain, from, to);
        let probe: &dyn Parts = &probe;
        self.entries.get(probe)
    }

    pub(super) fn entry_mut(&mut self, key: &KeyRef) -> Option<&mut Entry<A>> {
        self.entries.get_mut(key)
    }

    pub(super) fn create(
        &mut self,
        key: KeyRef,
        recipient: u64,
        remote: bool,
        head: Admitted<A>,
        now: Instant,
    ) -> Entry<A> {
        self.next_id += 1;
        let report = head.stanza().clone();
        if let Some(slot) = self.metrics.parked_lane(self.lane) {
            slot.fetch_add(1, Ordering::Relaxed);
        }
        let mut entry = Entry {
            key,
            id: self.next_id,
            recipient,
            remote,
            head: None,
            backlog: VecDeque::new(),
            buffered: 0,
            holds_source: false,
            report,
            stanzas: 0,
            parked_at: now,
            progress_at: now,
            backoff: PARK_RETRY_MIN,
            next_at: now + PARK_RETRY_MIN,
            metrics: Arc::clone(&self.metrics),
            lane: self.lane,
        };
        entry.set_head(head);
        entry
    }

    pub(super) fn insert(&mut self, entry: Entry<A>) {
        self.due
            .insert((entry.next_at, entry.id), entry.key.clone());
        self.entries.insert(entry.key.clone(), entry);
    }

    pub(super) fn take(&mut self, key: &KeyRef) -> Option<Entry<A>> {
        let entry = self.entries.remove(key)?;
        self.unschedule(&entry);
        Some(entry)
    }

    /// The caller reattaches the entry or drops it, and no lookup runs in between.
    pub(super) fn detach_due(&mut self, now: Instant) -> Option<Entry<A>> {
        let (&(at, _), _) = self.due.first_key_value()?;
        if at > now {
            return None;
        }
        let (_, key) = self.due.pop_first()?;
        self.entries.remove(&key)
    }

    fn unschedule(&mut self, entry: &Entry<A>) {
        self.due.remove(&(entry.next_at, entry.id));
    }

    pub(super) fn tombstone(&mut self, key: KeyRef, recipient: u64, until: Instant) {
        if let Some(old) = self.tombstones.remove(&key) {
            self.oldest.remove(&old.seq);
        }
        while self.tombstones.len() >= self.limits.tombstones.max(1) {
            let Some((_, oldest)) = self.oldest.pop_first() else {
                break;
            };
            self.tombstones.remove(&oldest);
        }
        self.next_seq += 1;
        let seq = self.next_seq;
        self.oldest.insert(seq, key.clone());
        self.tombstones.insert(
            key,
            Tombstone {
                recipient,
                until,
                seq,
            },
        );
    }

    /// Past `per_owner` entries an owner loses its stalest one to a newcomer, but only at the entry limit.
    pub(super) fn room(&self, owner: &str) -> Room {
        if self.entries.len() < self.limits.entries {
            return Room::Free;
        }
        let held = self
            .entries
            .values()
            .filter(|entry| entry.owner() == owner)
            .count();
        if held >= self.limits.per_owner {
            return Room::GiveUpNewcomer(Cause::Quota);
        }
        let mut counts: HashMap<&str, usize> = HashMap::new();
        for entry in self.entries.values() {
            *counts.entry(entry.owner()).or_default() += 1;
        }
        let heaviest = counts
            .into_iter()
            .filter(|(_, count)| *count > self.limits.per_owner)
            .max_by(|(left, left_count), (right, right_count)| {
                left_count.cmp(right_count).then_with(|| right.cmp(left))
            });
        let Some((heaviest, _)) = heaviest else {
            return Room::GiveUpNewcomer(Cause::Cap);
        };
        self.entries
            .values()
            .filter(|entry| entry.owner() == heaviest)
            .min_by_key(|entry| (entry.progress_at, entry.parked_at, entry.id))
            .map_or(Room::GiveUpNewcomer(Cause::Cap), |entry| {
                Room::Evict(entry.key.clone())
            })
    }
}

pub(super) fn owner_of(to: &str, remote: bool) -> &str {
    let bare = to.split_once('/').map_or(to, |(bare, _)| bare);
    if remote {
        bare.split_once('@').map_or(bare, |(_, domain)| domain)
    } else {
        bare
    }
}
