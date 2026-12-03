// SPDX-License-Identifier: Apache-2.0

use std::borrow::Borrow;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use lonewolf_extension::service::Outgoing;
use lonewolf_util::arena::ChunkAllocator;

use super::{
    LANE_PARKED_BYTES, MAX_PARKED_RECIPIENTS, MAX_TOMBSTONES, OWNER_PARKED_BYTES, PARK_RETRY_MIN,
    PARKED_BYTES, PARKED_PER_OWNER, Run,
};
use crate::router::RoutedStanza;
use crate::router::metrics::ServiceMetrics;
use crate::stages::service::Admitted;

#[derive(Clone, Copy)]
pub(crate) struct Limits {
    pub(super) entries: usize,
    pub(super) per_owner: usize,
    pub(super) tombstones: usize,
    pub(super) entry_bytes: usize,
    pub(super) lane_bytes: usize,
    pub(super) owner_bytes: usize,
}

impl Limits {
    pub(super) const PRODUCTION: Self = Self {
        entries: MAX_PARKED_RECIPIENTS,
        per_owner: PARKED_PER_OWNER,
        tombstones: MAX_TOMBSTONES,
        entry_bytes: PARKED_BYTES,
        lane_bytes: LANE_PARKED_BYTES,
        owner_bytes: OWNER_PARKED_BYTES,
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
    Stanza(Outgoing<A>, usize, bool),
    Source(Held<A>, usize),
}

pub(super) enum Front {
    Empty,
    Stanza,
    Source,
}

/// The larger of the written length and the arena the stanza keeps alive, which other stanzas may share.
/// A stanza that cannot be measured is charged the entry limit, so it cannot slip past the byte bounds.
pub(super) fn measure<A: ChunkAllocator>(stanza: &RoutedStanza<A>) -> usize {
    stanza
        .resolve()
        .ok()
        .and_then(|view| view.written_len_as(view.namespace(), usize::MAX).ok())
        .unwrap_or(PARKED_BYTES)
        .max(stanza.reserved_bytes())
}

#[derive(Default)]
struct OwnerUse {
    entries: Cell<usize>,
    bytes: Cell<usize>,
}

type Owners = Rc<RefCell<HashMap<Rc<str>, Rc<OwnerUse>>>>;

pub(super) struct Entry<A: ChunkAllocator> {
    key: KeyRef,
    id: u64,
    pub(super) recipient: u64,
    from: Box<str>,
    owner: Rc<str>,
    usage: Rc<OwnerUse>,
    owners: Owners,
    head: Option<(Admitted<A>, usize)>,
    backlog: VecDeque<Item<A>>,
    buffered: usize,
    holds_source: bool,
    stanzas: usize,
    bytes: usize,
    pub(super) parked_at: Instant,
    pub(super) progress_at: Instant,
    pub(super) backoff: Duration,
    pub(super) next_at: Instant,
    metrics: Arc<ServiceMetrics>,
    lane: usize,
}

impl<A: ChunkAllocator> Entry<A> {
    fn counted(&mut self, stanzas: isize, bytes: isize) {
        self.stanzas = self.stanzas.saturating_add_signed(stanzas);
        self.bytes = self.bytes.saturating_add_signed(bytes);
        self.usage
            .bytes
            .set(self.usage.bytes.get().saturating_add_signed(bytes));
        self.gauges(stanzas, bytes);
    }

    fn gauges(&self, stanzas: isize, bytes: isize) {
        if let Some(slot) = self.metrics.parked_stanzas_lane(self.lane) {
            let amount = u32::try_from(stanzas.unsigned_abs()).unwrap_or(u32::MAX);
            if stanzas >= 0 {
                slot.fetch_add(amount, Ordering::Relaxed);
            } else {
                slot.fetch_sub(amount, Ordering::Relaxed);
            }
        }
        if let Some(slot) = self.metrics.parked_bytes_lane(self.lane) {
            let amount = u64::try_from(bytes.unsigned_abs()).unwrap_or(u64::MAX);
            if bytes >= 0 {
                slot.fetch_add(amount, Ordering::Relaxed);
            } else {
                slot.fetch_sub(amount, Ordering::Relaxed);
            }
        }
    }

    pub(super) fn key(&self) -> &KeyRef {
        &self.key
    }

    pub(super) fn take_from(&mut self) -> Box<str> {
        std::mem::take(&mut self.from)
    }

    pub(super) fn owner(&self) -> &str {
        &self.owner
    }

    pub(super) fn buffered(&self) -> usize {
        self.buffered
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn holds_source(&self) -> bool {
        self.holds_source
    }

    pub(super) fn set_head(&mut self, head: Admitted<A>, bytes: usize) {
        let before = self.head.replace((head, bytes));
        let (stanzas, released) = before.map_or((0, 0), |(_, old)| (1, old));
        let added = isize::try_from(bytes).unwrap_or(isize::MAX);
        let released = isize::try_from(released).unwrap_or(isize::MAX);
        self.counted(1 - stanzas, added.saturating_sub(released));
    }

    pub(super) fn take_head(&mut self) -> Option<(Admitted<A>, usize)> {
        let (head, bytes) = self.head.take()?;
        self.counted(-1, -isize::try_from(bytes).unwrap_or(isize::MAX));
        Some((head, bytes))
    }

    /// The caller checked the stanza and byte limits.
    pub(super) fn buffer(&mut self, out: Outgoing<A>, bytes: usize, best_effort: bool) {
        self.backlog
            .push_back(Item::Stanza(out, bytes, best_effort));
        self.buffered += 1;
        self.counted(1, isize::try_from(bytes).unwrap_or(isize::MAX));
    }

    /// Drops buffered best-effort stanzas from the front until one more stanza of `incoming` bytes fits
    /// within `max_stanzas` and `max_bytes`, or none remain. Returns how many it dropped.
    /// The head and a held source stay.
    pub(super) fn shed_best_effort(
        &mut self,
        max_stanzas: usize,
        max_bytes: usize,
        incoming: usize,
    ) -> usize {
        let mut dropped = 0;
        let mut from = 0;
        while self.buffered >= max_stanzas || self.bytes.saturating_add(incoming) > max_bytes {
            let next = self
                .backlog
                .iter()
                .skip(from)
                .position(|item| matches!(item, Item::Stanza(_, _, true)));
            let Some(next) = next else {
                break;
            };
            from += next;
            let Some(Item::Stanza(_, bytes, _)) = self.backlog.remove(from) else {
                break;
            };
            self.buffered -= 1;
            self.counted(-1, -isize::try_from(bytes).unwrap_or(isize::MAX));
            dropped += 1;
        }
        dropped
    }

    /// A held source gives its lane budget back. `bytes` is the size of its carried stanza.
    pub(super) fn hold(&mut self, mut held: Held<A>, bytes: usize) {
        held.run.release_budget();
        if held.carried.is_some() {
            self.counted(1, isize::try_from(bytes).unwrap_or(isize::MAX));
        }
        self.backlog.push_back(Item::Source(held, bytes));
        self.holds_source = true;
    }

    pub(super) fn front(&self) -> Front {
        match self.backlog.front() {
            None => Front::Empty,
            Some(Item::Stanza(..)) => Front::Stanza,
            Some(Item::Source(..)) => Front::Source,
        }
    }

    pub(super) fn pop_stanza(&mut self) -> Option<(Outgoing<A>, usize)> {
        match self.backlog.pop_front()? {
            Item::Stanza(out, bytes, _) => {
                self.buffered -= 1;
                self.counted(-1, -isize::try_from(bytes).unwrap_or(isize::MAX));
                Some((out, bytes))
            }
            held @ Item::Source(..) => {
                self.backlog.push_front(held);
                None
            }
        }
    }

    /// The carried stanza first, then one stanza per pull; the source leaves the backlog when it ends or strays.
    /// A pulled stanza has no recorded size yet.
    pub(super) fn source_next(
        &mut self,
        metrics: &ServiceMetrics,
    ) -> Option<(Outgoing<A>, Option<usize>)> {
        let Some(Item::Source(held, carried_bytes)) = self.backlog.front_mut() else {
            return None;
        };
        if let Some(out) = held.carried.take() {
            let bytes = std::mem::take(carried_bytes);
            self.counted(-1, -isize::try_from(bytes).unwrap_or(isize::MAX));
            return Some((out, Some(bytes)));
        }
        let next = held.run.next_declared(metrics);
        if next.is_none() {
            self.backlog.pop_front();
            self.holds_source = false;
        }
        next.map(|out| (out, None))
    }
}

impl<A: ChunkAllocator> Drop for Entry<A> {
    fn drop(&mut self) {
        if let Some(slot) = self.metrics.parked_lane(self.lane) {
            slot.fetch_sub(1, Ordering::Relaxed);
        }
        let stanzas = isize::try_from(self.stanzas).unwrap_or(isize::MAX);
        let bytes = isize::try_from(self.bytes).unwrap_or(isize::MAX);
        self.counted(-stanzas, -bytes);
        self.usage.entries.set(self.usage.entries.get() - 1);
        if self.usage.entries.get() == 0 {
            debug_assert_eq!(self.usage.bytes.get(), 0);
            self.owners.borrow_mut().remove(&*self.owner);
        }
    }
}

pub(super) enum Seen {
    Free,
    Entry,
    Tombstone,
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
    owners: Owners,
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
        if let Some(slot) = self.metrics.parked_bytes_lane(self.lane) {
            slot.store(0, Ordering::Relaxed);
        }
    }
}

impl<A: ChunkAllocator> Parking<A> {
    pub(super) fn new(metrics: Arc<ServiceMetrics>, lane: usize, limits: Limits) -> Self {
        Self {
            entries: HashMap::new(),
            owners: Rc::default(),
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

    pub(super) fn limits(&self) -> Limits {
        self.limits
    }

    pub(super) fn lane_bytes(&self) -> usize {
        self.metrics.parked_bytes_lane(self.lane).map_or(0, |slot| {
            usize::try_from(slot.load(Ordering::Relaxed)).unwrap_or(usize::MAX)
        })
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
        self.prune(now);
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
        owner: &str,
        from: Box<str>,
        head: (Admitted<A>, usize),
        now: Instant,
    ) -> Entry<A> {
        self.next_id += 1;
        if let Some(slot) = self.metrics.parked_lane(self.lane) {
            slot.fetch_add(1, Ordering::Relaxed);
        }
        let (owner, usage) = {
            let mut owners = self.owners.borrow_mut();
            let known = owners
                .get_key_value(owner)
                .map(|(name, usage)| (Rc::clone(name), Rc::clone(usage)));
            known.unwrap_or_else(|| {
                let name: Rc<str> = Rc::from(owner);
                let usage = Rc::new(OwnerUse::default());
                owners.insert(Rc::clone(&name), Rc::clone(&usage));
                (name, usage)
            })
        };
        usage.entries.set(usage.entries.get() + 1);
        let mut entry = Entry {
            key,
            id: self.next_id,
            recipient,
            from,
            owner,
            usage,
            owners: Rc::clone(&self.owners),
            head: None,
            backlog: VecDeque::new(),
            buffered: 0,
            holds_source: false,
            stanzas: 0,
            bytes: 0,
            parked_at: now,
            progress_at: now,
            backoff: PARK_RETRY_MIN,
            next_at: now + PARK_RETRY_MIN,
            metrics: Arc::clone(&self.metrics),
            lane: self.lane,
        };
        entry.set_head(head.0, head.1);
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

    /// Tombstones expire in the order they were written, so only the oldest can be expired.
    pub(super) fn prune(&mut self, now: Instant) {
        while let Some((_, key)) = self.oldest.first_key_value() {
            let expired = self
                .tombstones
                .get(key)
                .is_none_or(|tombstone| tombstone.until <= now);
            if !expired {
                break;
            }
            if let Some((_, key)) = self.oldest.pop_first() {
                self.tombstones.remove(&key);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn owner_usage(&self, owner: &str) -> Option<(usize, usize)> {
        RefCell::borrow(&self.owners)
            .get(owner)
            .map(|usage| (usage.entries.get(), usage.bytes.get()))
    }

    pub(super) fn slots_full(&self) -> bool {
        self.entries.len() >= self.limits.entries
    }

    pub(super) fn entry_owner(&self, key: &KeyRef) -> Option<Rc<str>> {
        self.entries.get(key).map(|entry| Rc::clone(&entry.owner))
    }

    /// Chooses the entries to evict so that `owner` can add `bytes` and, if `slot` is set, one entry.
    /// Nothing is evicted unless the whole plan makes room.
    /// Only owners above their byte share, or above the entry quota, lose entries, and never `owner` itself.
    pub(super) fn plan(&self, owner: &str, bytes: usize, slot: bool) -> Result<Vec<KeyRef>, Cause> {
        let owners = RefCell::borrow(&self.owners);
        let own = owners.get(owner);
        if slot && own.is_some_and(|usage| usage.entries.get() >= self.limits.per_owner) {
            return Err(Cause::Quota);
        }
        let over = self
            .lane_bytes()
            .saturating_add(bytes)
            .saturating_sub(self.limits.lane_bytes);
        let mut victims: Vec<KeyRef> = Vec::new();
        if over > 0 {
            let own_bytes = own.map_or(0, |usage| usage.bytes.get());
            if own_bytes.saturating_add(bytes) > self.limits.owner_bytes {
                return Err(Cause::Quota);
            }
            let mut remaining: HashMap<&str, usize> = owners
                .iter()
                .filter(|(name, usage)| {
                    &***name != owner && usage.bytes.get() > self.limits.owner_bytes
                })
                .map(|(name, usage)| (&**name, usage.bytes.get()))
                .collect();
            let mut chosen: HashSet<u64> = HashSet::new();
            let mut freed = 0_usize;
            while freed < over {
                let heaviest = remaining
                    .iter()
                    .filter(|(_, held)| **held > self.limits.owner_bytes)
                    .max_by(|(left, left_held), (right, right_held)| {
                        left_held.cmp(right_held).then_with(|| right.cmp(left))
                    })
                    .map(|(name, _)| *name);
                let Some(heaviest) = heaviest else {
                    return Err(Cause::Cap);
                };
                let stalest = self
                    .entries
                    .values()
                    .filter(|entry| entry.owner() == heaviest && !chosen.contains(&entry.id))
                    .min_by_key(|entry| (entry.progress_at, entry.parked_at, entry.id));
                let Some(stalest) = stalest else {
                    remaining.remove(heaviest);
                    continue;
                };
                chosen.insert(stalest.id);
                victims.push(stalest.key.clone());
                freed = freed.saturating_add(stalest.bytes());
                if let Some(held) = remaining.get_mut(heaviest) {
                    *held = held.saturating_sub(stalest.bytes());
                }
            }
        }
        if slot && victims.is_empty() {
            let heaviest = owners
                .iter()
                .filter(|(_, usage)| usage.entries.get() > self.limits.per_owner)
                .max_by(|(left, left_usage), (right, right_usage)| {
                    left_usage
                        .entries
                        .get()
                        .cmp(&right_usage.entries.get())
                        .then_with(|| right.cmp(left))
                })
                .map(|(name, _)| name);
            let stalest = heaviest.and_then(|heaviest| {
                self.entries
                    .values()
                    .filter(|entry| entry.owner() == &**heaviest)
                    .min_by_key(|entry| (entry.progress_at, entry.parked_at, entry.id))
            });
            let Some(stalest) = stalest else {
                return Err(Cause::Cap);
            };
            victims.push(stalest.key.clone());
        }
        Ok(victims)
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
