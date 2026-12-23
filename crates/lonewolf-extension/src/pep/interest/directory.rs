// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::{iter, mem};

use lonewolf_storage::account::AccountKey;
use parking_lot::Mutex;

use super::Tracked;
use crate::caps::{Announced, SHA_1};
use crate::pep::metrics::{EvictionReason, Origin, PepMetrics, QueryOutcome};

/// Sorted node names, shared by every resource with the same capabilities.
///
/// One allocation holds them all, because the names of a hostile client are not shared.
#[derive(Clone, Default)]
pub(super) struct Nodes(Arc<str>);

/// Ends each name. No XML text can contain it.
const NAME_END: char = '\0';

/// How many waiting resources are handled before the lock is released.
const BATCH: usize = 256;

/// How many accounts and domains that failed a request remembers.
const MAX_FAILED: usize = 32;

pub(super) struct Limits {
    pub(super) contact_resources: usize,
    pub(super) account_resources: usize,
    pub(super) server_resources: usize,
    pub(super) cached: usize,
    pub(super) queries: usize,
    /// Requests for the resources of an account's contacts.
    pub(super) account_queries: usize,
    pub(super) contact_queries: usize,
    pub(super) domain_queries: usize,
    /// Requests for an account's own sessions.
    pub(super) session_queries: usize,
}

impl Nodes {
    fn new<'a>(sorted: impl Iterator<Item = &'a str>) -> Self {
        let mut names = String::new();
        for name in sorted {
            names.push_str(name);
            names.push(NAME_END);
        }
        Self(names.into())
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &str> {
        self.0.split_terminator(NAME_END)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The names that `earlier` does not have.
    fn added_to(&self, earlier: &Self) -> Self {
        if earlier.is_empty() {
            return self.clone();
        }
        let mut earlier = earlier.iter().peekable();
        Self::new(self.iter().filter(|name| {
            while earlier.next_if(|passed| passed < name).is_some() {}
            earlier.peek() != Some(name)
        }))
    }

    fn is_shared(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }
}

impl Limits {
    pub(super) const DEFAULT: Self = Self {
        contact_resources: 8,
        account_resources: 1_024,
        server_resources: 262_144,
        cached: 2_048,
        queries: 64,
        account_queries: 4,
        contact_queries: 2,
        domain_queries: 16,
        session_queries: 8,
    };
}

/// The available resources that personal eventing knows, and the nodes that each one wants.
///
/// One lock covers all of it. Nothing awaits while it is held.
pub(in crate::pep) struct Directory {
    state: Mutex<State>,
}

struct State {
    limits: Limits,
    metrics: Arc<PepMetrics>,
    last_number: u64,
    /// How many accounts were forgotten, so that a roster read from before a deletion admits nothing after it.
    epoch: u64,
    resources: HashMap<u64, Resource>,
    accounts: HashMap<Arc<str>, Account>,
    tracked: [usize; Origin::ALL.len()],
    cache: HashMap<Arc<str>, Nodes>,
    flights: BTreeMap<u64, Flight>,
}

#[derive(Default)]
struct Account {
    /// The resources of each bare JID. The account's own bare JID holds its sessions.
    peers: HashMap<Box<str>, Vec<u64>>,
    /// The resources of contacts, least recently refreshed first.
    contacts: BTreeSet<(u64, u64)>,
}

struct Resource {
    name: Name,
    refreshed: u64,
    /// Set while a request for it is unanswered, and after its nodes are known.
    announcement: Option<Announcement>,
    wait: Option<Wait>,
    /// Those of the earlier announcement until the current one is known.
    nodes: Nodes,
}

/// A place in the line of a request.
#[derive(Clone, Copy)]
struct Wait {
    flight: u64,
    place: u64,
    steps_back: usize,
}

#[derive(Clone)]
struct Name {
    origin: Origin,
    account: Arc<str>,
    jid: Arc<str>,
}

impl Name {
    /// Who shares the requests in flight with it: the account of a session, or the domain of a contact.
    fn group(&self) -> &str {
        match self.origin {
            Origin::Local => &self.account,
            Origin::Remote => domain(&self.jid),
        }
    }

    /// Whose other resources are asked later when this one fails: its account, and the domain of a contact.
    fn suspects(&self) -> impl Iterator<Item = &str> {
        let domain = (self.origin == Origin::Remote).then(|| domain(&self.jid));
        iter::once(&*self.account).chain(domain)
    }
}

struct Announcement {
    hash: Box<str>,
    node: Box<str>,
    ver: Arc<str>,
}

/// One request in flight. It holds one of the server's slots until it is settled or dropped.
struct Flight {
    /// The verification string that the answer must match. Without one, the answer is good only for the asked resource.
    ver: Option<Arc<str>>,
    asked: u64,
    name: Name,
    /// Every resource that needs the answer, by place, including the asked one until it leaves.
    ///
    /// A resource always enters at the end, so nobody can keep one that already waits from its turn.
    line: BTreeMap<u64, u64>,
    /// Accounts and domains that failed to answer.
    failed: Vec<Box<str>>,
}

enum Turn {
    Ask(Target),
    /// The first resource in line was not asked. It stepped back or was skipped.
    Passed,
    Over,
}

pub(super) enum Sighting {
    /// The resource is not tracked yet. The roster must admit it, read after this value was returned.
    Unknown {
        epoch: u64,
    },
    /// Nothing more to do. Holds the nodes that the resource wants now and did not want before.
    Known(Option<Nodes>),
    Ask(Query),
}

pub(super) struct Report {
    pub(super) origin: Origin,
    pub(super) account: Arc<str>,
    pub(super) resource: Arc<str>,
    pub(super) nodes: Nodes,
}

pub(super) enum Answer {
    Learned(Vec<Box<str>>),
    Failed(QueryOutcome),
}

/// A request to send. Dropping it before it is settled frees its slot and leaves its resources without interest.
pub(super) struct Query {
    directory: Arc<Directory>,
    flight: u64,
    pub(super) ver: Option<Arc<str>>,
    pub(super) target: Target,
}

pub(super) struct Target {
    pub(super) from: Box<str>,
    pub(super) to: Arc<str>,
    pub(super) node: String,
}

impl Directory {
    pub(in crate::pep) fn new(metrics: Arc<PepMetrics>) -> Self {
        Self::with_limits(metrics, Limits::DEFAULT)
    }

    pub(super) fn with_limits(metrics: Arc<PepMetrics>, limits: Limits) -> Self {
        Self {
            state: Mutex::new(State {
                limits,
                metrics,
                last_number: 0,
                epoch: 0,
                resources: HashMap::new(),
                accounts: HashMap::new(),
                tracked: [0; Origin::ALL.len()],
                cache: HashMap::new(),
                flights: BTreeMap::new(),
            }),
        }
    }

    /// Appends the available sessions of `account` that want `node`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "Nothing sends notifications yet.")
    )]
    pub(in crate::pep) fn local_wanting(
        &self,
        account: &AccountKey,
        node: &str,
        out: &mut Vec<Box<str>>,
    ) {
        self.wanting(account, account.as_str(), node, out);
    }

    /// Appends the tracked non-local resources of `contact` under `account` that want `node`.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "Nothing sends notifications yet.")
    )]
    pub(in crate::pep) fn remote_wanting(
        &self,
        account: &AccountKey,
        contact: &str,
        node: &str,
        out: &mut Vec<Box<str>>,
    ) {
        self.wanting(account, contact, node, out);
    }

    fn wanting(&self, account: &AccountKey, peer: &str, node: &str, out: &mut Vec<Box<str>>) {
        let state = self.state.lock();
        let wanting = state
            .peer(account.as_str(), peer)
            .filter_map(|id| state.resources.get(&id))
            .filter(|resource| resource.wants(node))
            .map(|resource| Box::from(&*resource.name.jid));
        out.extend(wanting);
    }

    /// Whether this exact full JID is tracked as available.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "Nothing sends notifications yet.")
    )]
    pub(in crate::pep) fn is_available(&self, account: &AccountKey, resource: &str) -> bool {
        self.state.lock().find(account.as_str(), resource).is_some()
    }

    /// Records available presence. `admitted` is the epoch that the caller got before it read the roster.
    pub(super) fn sight(
        self: &Arc<Self>,
        tracked: Tracked<'_>,
        announced: Option<Announced<'_>>,
        admitted: Option<u64>,
    ) -> Sighting {
        let (origin, account, jid) = match tracked {
            Tracked::Local { session } => (Origin::Local, session.bare().as_str(), session),
            Tracked::Remote { account, resource } => (Origin::Remote, account.as_str(), resource),
        };
        let mut state = self.state.lock();
        let id = match state.find(account, jid.as_str()) {
            Some(id) => {
                state.refresh(id);
                id
            }
            None if origin == Origin::Remote && admitted != Some(state.epoch) => {
                return Sighting::Unknown { epoch: state.epoch };
            }
            None => match state.track(origin, account, jid.as_str()) {
                Some(id) => id,
                None => return Sighting::Known(None),
            },
        };
        let announced = announced.and_then(|announced| Some((announced.hash?, announced)));
        let Some((hash, announced)) = announced else {
            state.lose(id);
            return Sighting::Known(None);
        };
        match state.announce(id, hash, announced) {
            Announce::Known(added) => Sighting::Known(added),
            Announce::Ask {
                flight,
                ver,
                target,
            } => Sighting::Ask(Query {
                directory: Arc::clone(self),
                flight,
                ver,
                target,
            }),
        }
    }

    /// Ends the resource with this full JID, or every resource of this bare JID.
    pub(super) fn end(&self, account: &str, jid: &str) {
        let mut state = self.state.lock();
        if jid.contains('/') {
            if let Some(id) = state.find(account, jid) {
                state.remove(id);
            }
        } else {
            let ids: Vec<_> = state.peer(account, jid).collect();
            for id in ids {
                state.remove(id);
            }
        }
    }

    pub(super) fn forget(&self, account: &str) {
        let mut state = self.state.lock();
        state.epoch += 1;
        let ids: Vec<_> = state
            .accounts
            .get(account)
            .into_iter()
            .flat_map(|account| account.peers.values().flatten().copied())
            .collect();
        for id in ids {
            state.remove(id);
        }
    }
}

impl Query {
    /// Ends the request, or turns it into one for the next resource that waits for the same answer.
    /// Returns what to report when the request is over.
    pub(super) fn settle(&mut self, answer: Answer) -> Option<Vec<Report>> {
        match answer {
            Answer::Learned(nodes) => {
                Some(self.share(&Nodes::new(nodes.iter().map(|node| &**node))))
            }
            Answer::Failed(outcome) => {
                self.directory.state.lock().fail(self.flight, outcome);
                loop {
                    let mut state = self.directory.state.lock();
                    for _ in 0..BATCH {
                        match state.next_turn(self.flight) {
                            Turn::Ask(target) => {
                                self.target = target;
                                return None;
                            }
                            Turn::Passed => {}
                            Turn::Over => {
                                state.flights.remove(&self.flight);
                                return Some(Vec::new());
                            }
                        }
                    }
                }
            }
        }
    }

    fn share(&self, nodes: &Nodes) -> Vec<Report> {
        let mut state = self.directory.state.lock();
        state.metrics.query(if self.ver.is_some() {
            QueryOutcome::Verified
        } else {
            QueryOutcome::UnsupportedHash
        });
        let flight = state.flights.remove(&self.flight);
        if let Some(ver) = &self.ver {
            state.cache(ver, nodes);
        }
        drop(state);
        let mut reports = Vec::new();
        self.release(flight, |state, id| {
            if let Some(added) = state.learn(id, nodes)
                && let Some(resource) = state.resources.get(&id)
            {
                let Name {
                    origin,
                    account,
                    jid,
                } = resource.name.clone();
                reports.push(Report {
                    origin,
                    account,
                    resource: jid,
                    nodes: added,
                });
            }
        });
        reports
    }

    /// Calls `each` for every resource that still waits for a request that is over.
    fn release(&self, flight: Option<Flight>, mut each: impl FnMut(&mut State, u64)) {
        let mut waiting = flight
            .map(|flight| flight.line)
            .unwrap_or_default()
            .into_values();
        while waiting.len() > 0 {
            let mut state = self.directory.state.lock();
            for id in waiting.by_ref().take(BATCH) {
                if state.waits_for(id, self.flight) {
                    each(&mut state, id);
                }
            }
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        let flight = self.directory.state.lock().flights.remove(&self.flight);
        self.release(flight, State::skip);
    }
}

enum Announce {
    Known(Option<Nodes>),
    Ask {
        flight: u64,
        ver: Option<Arc<str>>,
        target: Target,
    },
}

impl Resource {
    fn wants(&self, node: &str) -> bool {
        self.nodes.iter().any(|wanted| wanted == node)
    }

    fn target(&self) -> Option<Target> {
        let Name {
            origin,
            account,
            jid,
        } = &self.name;
        let announcement = self.announcement.as_ref()?;
        Some(Target {
            from: match origin {
                Origin::Local => domain(account).into(),
                Origin::Remote => Box::from(&**account),
            },
            to: Arc::clone(jid),
            node: format!("{}#{}", announcement.node, announcement.ver),
        })
    }
}

impl State {
    fn number(&mut self) -> u64 {
        self.last_number += 1;
        self.last_number
    }

    fn peer(&self, account: &str, jid: &str) -> impl Iterator<Item = u64> {
        self.accounts
            .get(account)
            .and_then(|account| account.peers.get(jid))
            .into_iter()
            .flatten()
            .copied()
    }

    fn find(&self, account: &str, jid: &str) -> Option<u64> {
        self.peer(account, bare(jid)).find(|id| {
            self.resources
                .get(id)
                .is_some_and(|resource| *resource.name.jid == *jid)
        })
    }

    fn refresh(&mut self, id: u64) {
        let number = self.number();
        let Some(resource) = self.resources.get_mut(&id) else {
            return;
        };
        let earlier = mem::replace(&mut resource.refreshed, number);
        if resource.name.origin == Origin::Remote
            && let Some(account) = self.accounts.get_mut(&resource.name.account)
        {
            account.contacts.remove(&(earlier, id));
            account.contacts.insert((number, id));
        }
    }

    fn track(&mut self, origin: Origin, account: &str, jid: &str) -> Option<u64> {
        if origin == Origin::Remote {
            if let Some((reason, id)) = self.crowded_out(account, bare(jid)) {
                self.metrics.eviction(reason);
                self.remove(id);
            }
            if self.tracked[origin as usize] >= self.limits.server_resources {
                self.metrics.eviction(EvictionReason::Server);
                return None;
            }
        }
        let id = self.number();
        let account = self
            .accounts
            .get_key_value(account)
            .map_or_else(|| Arc::from(account), |(account, _)| Arc::clone(account));
        let entry = self.accounts.entry(Arc::clone(&account)).or_default();
        entry.peers.entry(bare(jid).into()).or_default().push(id);
        if origin == Origin::Remote {
            entry.contacts.insert((id, id));
        }
        self.resources.insert(
            id,
            Resource {
                name: Name {
                    origin,
                    account,
                    jid: jid.into(),
                },
                refreshed: id,
                announcement: None,
                wait: None,
                nodes: Nodes::default(),
            },
        );
        self.tracked[origin as usize] += 1;
        self.metrics
            .set_tracked(origin, self.tracked[origin as usize]);
        Some(id)
    }

    /// The resource that must go before `contact` can get one more under `account`.
    fn crowded_out(&self, account: &str, contact: &str) -> Option<(EvictionReason, u64)> {
        let account = self.accounts.get(account)?;
        if let Some(ids) = account.peers.get(contact)
            && ids.len() >= self.limits.contact_resources
        {
            let oldest = ids
                .iter()
                .copied()
                .min_by_key(|id| self.resources.get(id).map(|resource| resource.refreshed))?;
            return Some((EvictionReason::Contact, oldest));
        }
        if account.contacts.len() < self.limits.account_resources {
            return None;
        }
        let (_, oldest) = account.contacts.first()?;
        Some((EvictionReason::Account, *oldest))
    }

    fn remove(&mut self, id: u64) {
        self.leave(id);
        let Some(resource) = self.resources.remove(&id) else {
            return;
        };
        let Name {
            origin,
            account,
            jid,
        } = resource.name;
        self.tracked[origin as usize] -= 1;
        self.metrics
            .set_tracked(origin, self.tracked[origin as usize]);
        let Some(entry) = self.accounts.get_mut(&account) else {
            return;
        };
        entry.contacts.remove(&(resource.refreshed, id));
        if let Some(ids) = entry.peers.get_mut(bare(&jid)) {
            ids.retain(|other| *other != id);
            if ids.is_empty() {
                entry.peers.remove(bare(&jid));
            }
        }
        if entry.peers.is_empty() {
            self.accounts.remove(&account);
        }
    }

    fn announce(&mut self, id: u64, hash: &str, announced: Announced<'_>) -> Announce {
        let unchanged = self
            .resources
            .get(&id)
            .and_then(|resource| resource.announcement.as_ref())
            .is_some_and(|earlier| *earlier.hash == *hash && *earlier.ver == *announced.ver);
        if unchanged {
            return Announce::Known(None);
        }
        self.leave(id);
        let cached = (hash == SHA_1)
            .then(|| self.cache.get_key_value(announced.ver))
            .flatten()
            .map(|(ver, nodes)| (Arc::clone(ver), nodes.clone()));
        let shared = (hash == SHA_1)
            .then(|| {
                self.flights
                    .iter()
                    .find(|(_, flight)| flight.ver.as_deref() == Some(announced.ver))
            })
            .flatten()
            .map(|(number, _)| *number);
        let Some(resource) = self.resources.get_mut(&id) else {
            return Announce::Known(None);
        };
        let mut announcement = Announcement {
            hash: hash.into(),
            node: announced.node.into(),
            ver: announced.ver.into(),
        };
        if let Some((ver, nodes)) = cached {
            announcement.ver = ver;
            resource.announcement = Some(announcement);
            return Announce::Known(self.learn(id, &nodes));
        }
        if let Some(number) = shared {
            resource.announcement = Some(announcement);
            self.join(id, number, 0);
            return Announce::Known(None);
        }
        let name = resource.name.clone();
        let ver = (hash == SHA_1).then(|| Arc::clone(&announcement.ver));
        resource.announcement = Some(announcement);
        let target = resource.target();
        let Some(target) = target
            .filter(|_| self.flights.len() < self.limits.queries && self.has_share(&name, None))
        else {
            self.skip(id);
            return Announce::Known(None);
        };
        let number = self.number();
        self.flights.insert(
            number,
            Flight {
                ver: ver.clone(),
                asked: id,
                name,
                line: BTreeMap::new(),
                failed: Vec::new(),
            },
        );
        self.join(id, number, 0);
        Announce::Ask {
            flight: number,
            ver,
            target,
        }
    }

    /// Whether the sender's share has room for one more request, not counting `flight`.
    fn has_share(&self, name: &Name, flight: Option<u64>) -> bool {
        let mut account = 0;
        let mut contact = 0;
        let mut group = 0;
        for (number, other) in &self.flights {
            if flight == Some(*number) || other.name.origin != name.origin {
                continue;
            }
            group += usize::from(other.name.group() == name.group());
            if other.name.account == name.account {
                account += 1;
                contact += usize::from(bare(&other.name.jid) == bare(&name.jid));
            }
        }
        match name.origin {
            Origin::Local => group < self.limits.session_queries,
            Origin::Remote => {
                account < self.limits.account_queries
                    && contact < self.limits.contact_queries
                    && group < self.limits.domain_queries
            }
        }
    }

    fn waits_for(&self, id: u64, flight: u64) -> bool {
        self.resources
            .get(&id)
            .and_then(|resource| resource.wait)
            .is_some_and(|wait| wait.flight == flight)
    }

    /// Puts the resource at the end of the line.
    fn join(&mut self, id: u64, number: u64, steps_back: usize) {
        let place = self.number();
        if let Some(resource) = self.resources.get_mut(&id)
            && let Some(flight) = self.flights.get_mut(&number)
        {
            flight.line.insert(place, id);
            resource.wait = Some(Wait {
                flight: number,
                place,
                steps_back,
            });
        }
    }

    /// Gives up on the asked resource.
    fn fail(&mut self, number: u64, outcome: QueryOutcome) {
        self.metrics.query(outcome);
        let Some(flight) = self.flights.get_mut(&number) else {
            return;
        };
        for suspect in flight.name.suspects() {
            if flight.failed.len() < MAX_FAILED && !flight.has_failed(suspect) {
                flight.failed.push(suspect.into());
            }
        }
        let asked = flight.asked;
        if self.waits_for(asked, number) {
            self.lose(asked);
        }
    }

    /// Looks at the first resource in line, and asks it in the slot of the request if it can be asked now.
    ///
    /// It steps back once for its account and once for its domain when they failed, so that others go first. The
    /// number of steps must stay bounded, because each one lets every resource in line go first.
    fn next_turn(&mut self, number: u64) -> Turn {
        let first = self.flights.get(&number).and_then(|flight| {
            let id = *flight.line.first_key_value()?.1;
            let resource = self.resources.get(&id)?;
            Some((flight, id, resource, resource.wait?))
        });
        let Some((flight, id, resource, wait)) = first else {
            return Turn::Over;
        };
        let has_share = self.has_share(&resource.name, Some(number));
        let failed = resource
            .name
            .suspects()
            .filter(|suspect| flight.has_failed(suspect))
            .count();
        if wait.steps_back < failed.max(usize::from(!has_share)) {
            self.leave(id);
            self.join(id, number, wait.steps_back + 1);
            return Turn::Passed;
        }
        let Some(target) = resource.target().filter(|_| has_share) else {
            self.skip(id);
            return Turn::Passed;
        };
        let name = resource.name.clone();
        if let Some(flight) = self.flights.get_mut(&number) {
            flight.asked = id;
            flight.name = name;
        }
        Turn::Ask(target)
    }

    fn leave(&mut self, id: u64) {
        if let Some(wait) = self
            .resources
            .get_mut(&id)
            .and_then(|resource| resource.wait.take())
            && let Some(flight) = self.flights.get_mut(&wait.flight)
        {
            flight.line.remove(&wait.place);
        }
    }

    fn skip(&mut self, id: u64) {
        self.metrics.query(QueryOutcome::Skipped);
        self.lose(id);
    }

    /// Leaves the resource without interest until its next presence with capabilities.
    fn lose(&mut self, id: u64) {
        self.leave(id);
        if let Some(resource) = self.resources.get_mut(&id) {
            resource.announcement = None;
            resource.nodes = Nodes::default();
        }
    }

    /// Returns the nodes that the resource did not want before.
    fn learn(&mut self, id: u64, nodes: &Nodes) -> Option<Nodes> {
        let resource = self.resources.get_mut(&id)?;
        resource.wait = None;
        let earlier = mem::replace(&mut resource.nodes, nodes.clone());
        let added = nodes.added_to(&earlier);
        (!added.is_empty()).then_some(added)
    }

    /// Keeps `nodes` for other resources, unless every cached entry is in use.
    fn cache(&mut self, ver: &Arc<str>, nodes: &Nodes) {
        if self.cache.len() >= self.limits.cached {
            let unused = self
                .cache
                .iter()
                .find(|(_, nodes)| !nodes.is_shared())
                .map(|(ver, _)| Arc::clone(ver));
            let Some(unused) = unused else {
                return;
            };
            self.cache.remove(&unused);
        }
        self.cache.insert(Arc::clone(ver), nodes.clone());
        self.metrics.set_cached(self.cache.len());
    }
}

impl Flight {
    fn has_failed(&self, suspect: &str) -> bool {
        self.failed.iter().any(|failed| **failed == *suspect)
    }
}

fn bare(jid: &str) -> &str {
    jid.split_once('/').map_or(jid, |(bare, _)| bare)
}

fn domain(jid: &str) -> &str {
    let bare = bare(jid);
    bare.split_once('@').map_or(bare, |(_, domain)| domain)
}

#[cfg(test)]
mod tests {
    use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
    use lonewolf_xmpp::jid::Jid;

    use super::*;

    const BOB: &str = "bob@remote.example/desk";

    fn sight(directory: &Arc<Directory>, account: &str, jid: &str, ver: &str) -> Sighting {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default()).unwrap();
        let account = Jid::parse_in(account, &mut arena).unwrap();
        let jid = Jid::parse_in(jid, &mut arena).unwrap();
        let tracked = Tracked::Remote {
            account: &AccountKey::try_from(account.resolve(&arena).unwrap()).unwrap(),
            resource: jid.resolve(&arena).unwrap(),
        };
        let announced = Announced {
            hash: Some(SHA_1),
            node: "n",
            ver,
        };
        directory.sight(tracked, Some(announced), Some(0))
    }

    #[test]
    fn a_resource_that_left_occupies_no_memory() {
        let directory = Arc::new(Directory::new(Arc::default()));
        let query = sight(&directory, "alice@example.com", BOB, "v");
        assert!(matches!(query, Sighting::Ask(_)));
        for _ in 0..3 {
            sight(&directory, "carol@example.com", BOB, "v");
            directory.end("carol@example.com", BOB);
        }
        directory.end("alice@example.com", "bob@remote.example");
        let state = directory.state.lock();
        assert!(state.resources.is_empty());
        assert!(state.accounts.is_empty());
        assert!(state.flights.values().all(|flight| flight.line.is_empty()));
        drop(state);
        drop(query);
        assert!(directory.state.lock().flights.is_empty());
    }

    #[test]
    fn a_request_remembers_a_bounded_number_of_failures() {
        let directory = Arc::new(Directory::new(Arc::default()));
        let bot = |index: usize| {
            let account = format!("user{index}@example.com");
            sight(
                &directory,
                &account,
                &format!("bot@d{index}.example/x"),
                "v",
            )
        };
        let Sighting::Ask(mut query) = bot(0) else {
            panic!("not asked");
        };
        for index in 1..40 {
            bot(index);
        }
        while query
            .settle(Answer::Failed(QueryOutcome::Timeout))
            .is_none()
        {
            let state = directory.state.lock();
            assert!(state.flights[&query.flight].failed.len() <= 32);
        }
        assert!(directory.state.lock().flights.is_empty());
    }

    #[test]
    fn a_resource_that_moves_on_while_an_outcome_is_shared_does_not_get_it() {
        let directory = Arc::new(Directory::new(Arc::default()));
        let Sighting::Ask(query) = sight(&directory, "alice@example.com", BOB, "v") else {
            panic!("not asked");
        };
        sight(&directory, "carol@example.com", BOB, "v");
        let flight = directory.state.lock().flights.remove(&query.flight);
        let moved = sight(&directory, "alice@example.com", BOB, "w");
        assert!(matches!(moved, Sighting::Ask(_)));
        let mut told = 0;
        query.release(flight, |_, _| told += 1);
        assert_eq!(told, 1);
    }
}
