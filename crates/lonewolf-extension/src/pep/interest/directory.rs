// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::mem;
use std::sync::Arc;

use parking_lot::{Mutex, MutexGuard};

use super::Tracked;
use super::line::Line;
use crate::caps::{Announced, MAX_WANTED_NODES, SHA_1};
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

/// How many domains that failed a request remembers.
const MAX_FAILED: usize = 32;

/// The line of a request that every resource enters first.
const FIRST_LINE: usize = 0;

/// The line for those whose domain failed or whose share was full at their turn.
const SECOND_LINE: usize = 1;

pub(super) struct Limits {
    pub(super) contact_resources: usize,
    pub(super) account_resources: usize,
    pub(super) server_resources: usize,
    pub(super) cached: usize,
    /// Requests for sessions, and as many for the resources of contacts.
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
        queries: 32,
        account_queries: 4,
        contact_queries: 2,
        domain_queries: 16,
        session_queries: 4,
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
    /// Turns the owner and the name of a node into a short mark.
    marks: RandomState,
}

#[derive(Default)]
struct Account {
    /// The resources of each bare JID. The account's own bare JID holds its sessions.
    peers: HashMap<Box<str>, Vec<u64>>,
    /// The resources of contacts, those that give way first in front.
    contacts: BTreeSet<Rank>,
}

/// Whether the contact may see the account's presence, the last refresh, and the resource.
type Rank = (bool, u64, u64);

struct Resource {
    name: Name,
    refreshed: u64,
    /// Set while a request for it is unanswered, and after its nodes are known.
    announcement: Option<Announcement>,
    wait: Option<Wait>,
    /// Those of the earlier announcement until the current one is known.
    nodes: Nodes,
    /// Set for a contact that may not see the account's presence. It is not asked for anything until it may.
    held: bool,
    /// A node with an item that was published before the resource was asked what it wants.
    owed: Option<Box<str>>,
    /// The newest items that a subscription brings it while the server does not know what it wants.
    news: Vec<News>,
}

/// The newest item of the node with this mark.
struct News {
    mark: u64,
    number: u64,
    progress: Progress,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Progress {
    /// Its notification waits.
    Waiting,
    /// The last item was left to the notification that waits.
    Awaited,
    HandedOver,
    Missed,
}

/// A place in the line of a request.
#[derive(Clone, Copy)]
struct Wait {
    flight: u64,
    line: usize,
    place: u64,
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

    /// Keeps only what the shares of others need.
    fn forget_account(&mut self) {
        self.account = Arc::default();
        self.jid = domain(&self.jid).into();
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
    /// Every resource that needs the answer, including the asked one until it leaves. Both lines get every second
    /// request while both have someone, so neither can hold up the other.
    lines: [Line; 2],
    /// The line that the asked resource comes from, or the next one when that failed.
    turn: usize,
    /// Domains of contacts that failed to answer.
    failed: Vec<Box<str>>,
}

enum Turn {
    Ask(Target),
    /// The first resource in line was not asked. It moved to the second line or was skipped.
    Passed,
    Over,
}

/// What the roster of an account says about a contact, and the epoch that was returned before it was read.
#[derive(Clone, Copy)]
pub(super) struct Admission {
    pub(super) epoch: u64,
    /// Whether the contact may see the account's presence.
    pub(super) subscriber: bool,
}

pub(super) enum Sighting {
    /// Only the roster, read after this value was returned, tells whether to track or to ask the resource.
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

/// What is known about resources that were held, and the requests to send for the others.
#[derive(Default)]
pub(in crate::pep) struct Introduction {
    pub(super) known: Vec<Report>,
    pub(super) queries: Vec<Query>,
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

/// A new item of a node, for the full JIDs that subscribed to the node.
#[derive(Clone, Copy)]
pub(in crate::pep) struct NewItem<'a> {
    pub(in crate::pep) owner: &'a str,
    pub(in crate::pep) subscribed: &'a [Arc<str>],
}

/// A waiting notification of a new item. Unless it is kept, the resource gets the item as the last one.
pub(in crate::pep) struct Promise {
    directory: Arc<Directory>,
    resource: u64,
    pub(in crate::pep) jid: Arc<str>,
    mark: u64,
    number: u64,
    is_kept: bool,
}

impl Promise {
    /// Call it when the item was handed over.
    pub(in crate::pep) fn keep(mut self) {
        self.is_kept = true;
    }

    /// Whether the resource wants the item by now and gets no last item anymore.
    pub(in crate::pep) fn is_awaited(&self) -> bool {
        let mut state = self.directory.state.lock();
        state
            .news(self)
            .is_some_and(|news| news.progress == Progress::Awaited)
    }
}

impl Drop for Promise {
    fn drop(&mut self) {
        let mut state = self.directory.state.lock();
        let Some(news) = state.news(self) else {
            return;
        };
        if news.progress == Progress::Waiting {
            news.progress = if self.is_kept {
                Progress::HandedOver
            } else {
                Progress::Missed
            };
        } else if let Some(resource) = state.resources.get_mut(&self.resource) {
            resource.news.retain(|news| news.mark != self.mark);
        }
    }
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
                marks: RandomState::new(),
            }),
        }
    }

    /// Appends the resources of `peer`, tracked under `account`, that want `node`. The sessions of an account are its
    /// own peer. For a new `item`, returns a promise for each resource that could also get it as the last one.
    pub(in crate::pep) fn wanting(
        self: &Arc<Self>,
        (account, peer): (&str, &str),
        node: &str,
        item: Option<NewItem<'_>>,
        out: &mut Vec<Arc<str>>,
    ) -> Vec<Promise> {
        let mut promises = Vec::new();
        let mut state = self.state.lock();
        let number = state.number();
        let State {
            accounts,
            resources,
            marks,
            ..
        } = &mut *state;
        let ids = accounts
            .get(account)
            .and_then(|account| account.peers.get(peer));
        for id in ids.into_iter().flatten() {
            let Some(resource) = resources.get_mut(id) else {
                continue;
            };
            let wants = resource.wants(node);
            if wants {
                out.push(Arc::clone(&resource.name.jid));
            }
            let Some(NewItem { owner, subscribed }) = item else {
                continue;
            };
            let mark = marks.hash_one((owner, node));
            let earlier = resource.news.iter().position(|news| news.mark == mark);
            let earlier = earlier.map(|place| resource.news.remove(place).progress);
            let is_unknown = !wants && (resource.held || resource.wait.is_some());
            if (earlier.is_none() && !is_unknown)
                || !(wants || subscribed.contains(&resource.name.jid))
            {
                continue;
            }
            if resource.news.len() >= MAX_WANTED_NODES {
                resource.news.remove(0);
            }
            resource.news.push(News {
                mark,
                number,
                progress: match earlier {
                    Some(Progress::Awaited) => Progress::Awaited,
                    _ => Progress::Waiting,
                },
            });
            promises.push(Promise {
                directory: Arc::clone(self),
                resource: *id,
                jid: Arc::clone(&resource.name.jid),
                mark,
                number,
                is_kept: false,
            });
        }
        promises
    }

    /// Whether a resource that wants the owner's node missed its newest item. `None` when no notification of the item
    /// was meant for it. Call it only when the last item is sent next, because it answers once.
    pub(in crate::pep) fn take_missed(
        &self,
        (account, resource): (&str, &str),
        owner: &str,
        node: &str,
    ) -> Option<bool> {
        let mut state = self.state.lock();
        let mark = state.marks.hash_one((owner, node));
        let id = state.find(account, resource)?;
        let news = &mut state.resources.get_mut(&id)?.news;
        let place = news.iter().position(|news| news.mark == mark)?;
        match news[place].progress {
            Progress::Waiting | Progress::Awaited => news[place].progress = Progress::Awaited,
            Progress::HandedOver => drop(news.remove(place)),
            Progress::Missed => {
                news.remove(place);
                return Some(true);
            }
        }
        Some(false)
    }

    /// Keeps the nodes that this exact full JID still wants, which is none of them when it is not tracked.
    pub(in crate::pep) fn retain_wanted(
        &self,
        account: &str,
        resource: &str,
        nodes: &mut Vec<Box<str>>,
    ) {
        let state = self.state.lock();
        let tracked = state
            .find(account, resource)
            .and_then(|id| state.resources.get(&id));
        nodes.retain(|node| tracked.is_some_and(|resource| resource.wants(node)));
    }

    /// Whether this exact full JID is tracked as available.
    pub(in crate::pep) fn is_available(&self, account: &str, resource: &str) -> bool {
        self.state.lock().find(account, resource).is_some()
    }

    /// The node whose last item reaches this resource whatever the node says about last items. Answers once.
    pub(in crate::pep) fn take_owed(&self, account: &str, resource: &str) -> Option<Box<str>> {
        let mut state = self.state.lock();
        let id = state.find(account, resource)?;
        state.resources.get_mut(&id)?.owed.take()
    }

    /// Starts to ask the resources of a contact that were held, because an item was published in `node`. Call it only
    /// when the roster lets the contact see the account's presence.
    pub(in crate::pep) fn introduce(
        self: &Arc<Self>,
        account: &str,
        contact: &str,
        node: &str,
        introduction: &mut Introduction,
    ) {
        let mut state = self.state.lock();
        let held: Vec<_> = state
            .peer(account, contact)
            .filter(|id| state.is_held(*id))
            .collect();
        for id in held {
            let Some(announcement) = state.hold(id, false) else {
                continue;
            };
            if let Some(resource) = state.resources.get_mut(&id) {
                resource.owed = Some(node.into());
            }
            let outcome = state.announce(id, &announcement.hash, announcement.announced());
            let Some(resource) = state.resources.get_mut(&id) else {
                continue;
            };
            if resource.announcement.is_none() {
                // Without room for a request, the next item tries again.
                resource.announcement = Some(announcement);
                state.hold(id, true);
                continue;
            }
            match outcome {
                Announce::Known(nodes) => introduction.known.extend(nodes.map(|nodes| Report {
                    origin: Origin::Remote,
                    account: Arc::clone(&resource.name.account),
                    resource: Arc::clone(&resource.name.jid),
                    nodes,
                })),
                Announce::Ask {
                    flight,
                    ver,
                    target,
                } => introduction.queries.push(Query {
                    directory: Arc::clone(self),
                    flight,
                    ver,
                    target,
                }),
            }
        }
    }

    /// Records available presence.
    pub(super) fn sight(
        self: &Arc<Self>,
        tracked: Tracked<'_>,
        announced: Option<Announced<'_>>,
        admission: Option<Admission>,
    ) -> Sighting {
        let (origin, account, jid) = match tracked {
            Tracked::Local { session } => (Origin::Local, session.bare().as_str(), session),
            Tracked::Remote { account, resource } => (Origin::Remote, account.as_str(), resource),
        };
        let mut state = self.state.lock();
        let tracked = state.find(account, jid.as_str());
        let id = match tracked {
            Some(id) if !state.is_held(id) => {
                state.refresh(id);
                id
            }
            _ => {
                let admission = admission.filter(|admission| admission.epoch == state.epoch);
                let held = match (origin, admission) {
                    (Origin::Local, _) => false,
                    (Origin::Remote, Some(admission)) => !admission.subscriber,
                    (Origin::Remote, None) => {
                        return Sighting::Unknown { epoch: state.epoch };
                    }
                };
                if let Some(id) = tracked {
                    state.hold(id, held);
                    state.refresh(id);
                    id
                } else if let Some(id) = state.track(origin, account, jid.as_str(), held) {
                    id
                } else {
                    return Sighting::Known(None);
                }
            }
        };
        let announced = announced.and_then(|announced| Some((announced.hash?, announced)));
        let Some((hash, announced)) = announced else {
            state.lose(id);
            return Sighting::Known(None);
        };
        if state.is_held(id) {
            if let Some(resource) = state.resources.get_mut(&id) {
                resource.announcement = Some(Announcement::new(hash, announced));
            }
            return Sighting::Known(None);
        }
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
        for flight in state.flights.values_mut() {
            if *flight.name.account == *account {
                flight.name.forget_account();
            }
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
                    // A plain unlock lets this thread take the lock again before those that wait for it.
                    MutexGuard::unlock_fair(state);
                }
            }
        }
    }

    fn share(&self, nodes: &Nodes) -> Vec<Report> {
        let mut state = self.directory.state.lock();
        let metrics = Arc::clone(&state.metrics);
        let flight = state.flights.remove(&self.flight);
        if let Some(ver) = &self.ver {
            state.cache(ver, nodes);
        }
        drop(state);
        let waiting = flight.map(Flight::into_waiting).unwrap_or_default();
        let mut reports = Vec::with_capacity(waiting.len());
        self.release(&waiting, |state, id| {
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
        metrics.query(if self.ver.is_some() {
            QueryOutcome::Verified
        } else {
            QueryOutcome::UnsupportedHash
        });
        reports
    }

    /// Calls `each` for every resource that still waits for a request that is over.
    fn release(&self, waiting: &[u64], mut each: impl FnMut(&mut State, u64)) {
        for batch in waiting.chunks(BATCH) {
            let mut state = self.directory.state.lock();
            for id in batch {
                if state.waits_for(*id, self.flight) {
                    each(&mut state, *id);
                }
            }
            // A plain unlock lets this thread take the lock again before those that wait for it.
            MutexGuard::unlock_fair(state);
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        let flight = self.directory.state.lock().flights.remove(&self.flight);
        self.release(
            &flight.map(Flight::into_waiting).unwrap_or_default(),
            State::skip,
        );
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

impl Announcement {
    fn new(hash: &str, announced: Announced<'_>) -> Self {
        Self {
            hash: hash.into(),
            node: announced.node.into(),
            ver: announced.ver.into(),
        }
    }

    fn announced(&self) -> Announced<'_> {
        Announced {
            hash: Some(&self.hash),
            node: &self.node,
            ver: &self.ver,
        }
    }
}

impl Resource {
    fn rank(&self, id: u64) -> Rank {
        (!self.held, self.refreshed, id)
    }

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

    /// `None` when a later item replaced the one of the promise.
    fn news(&mut self, promise: &Promise) -> Option<&mut News> {
        let resource = self.resources.get_mut(&promise.resource)?;
        resource
            .news
            .iter_mut()
            .find(|news| (news.mark, news.number) == (promise.mark, promise.number))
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
        self.change_rank(id, |resource| resource.refreshed = number);
    }

    fn is_held(&self, id: u64) -> bool {
        self.resources
            .get(&id)
            .is_some_and(|resource| resource.held)
    }

    /// Returns the announcement when it no longer counts, because the resource was held and is not anymore.
    fn hold(&mut self, id: u64, held: bool) -> Option<Announcement> {
        let mut announcement = None;
        self.change_rank(id, |resource| {
            if mem::replace(&mut resource.held, held) && !held {
                announcement = resource.announcement.take();
            }
        });
        announcement
    }

    fn change_rank(&mut self, id: u64, change: impl FnOnce(&mut Resource)) {
        let Some(resource) = self.resources.get_mut(&id) else {
            return;
        };
        let earlier = resource.rank(id);
        change(resource);
        if resource.name.origin == Origin::Remote
            && let Some(account) = self.accounts.get_mut(&resource.name.account)
        {
            account.contacts.remove(&earlier);
            account.contacts.insert(resource.rank(id));
        }
    }

    fn track(&mut self, origin: Origin, account: &str, jid: &str, held: bool) -> Option<u64> {
        if origin == Origin::Remote {
            if let Some((reason, id)) = self.crowded_out(account, bare(jid)) {
                self.metrics.eviction(reason);
                // A contact that gets nothing must not push out one that does.
                if held && !self.is_held(id) && reason == EvictionReason::Account {
                    return None;
                }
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
            entry.contacts.insert((!held, id, id));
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
                held,
                owed: None,
                news: Vec::new(),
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
        let (_, _, oldest) = account.contacts.first()?;
        Some((EvictionReason::Account, *oldest))
    }

    fn remove(&mut self, id: u64) {
        self.leave(id);
        let Some(resource) = self.resources.remove(&id) else {
            return;
        };
        let rank = resource.rank(id);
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
        entry.contacts.remove(&rank);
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
        if let Some(resource) = self.resources.get_mut(&id)
            && resource.announcement.is_some()
            && resource.wait.is_none()
        {
            resource.news.clear();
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
        let mut announcement = Announcement::new(hash, announced);
        if let Some((ver, nodes)) = cached {
            announcement.ver = ver;
            resource.announcement = Some(announcement);
            return Announce::Known(self.learn(id, &nodes));
        }
        if let Some(number) = shared {
            resource.announcement = Some(announcement);
            self.join(id, number, FIRST_LINE);
            return Announce::Known(None);
        }
        let name = resource.name.clone();
        let ver = (hash == SHA_1).then(|| Arc::clone(&announcement.ver));
        resource.announcement = Some(announcement);
        let target = resource.target();
        let Some(target) = target.filter(|_| self.has_share(&name, None)) else {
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
                lines: Default::default(),
                turn: FIRST_LINE,
                failed: Vec::new(),
            },
        );
        self.join(id, number, FIRST_LINE);
        Announce::Ask {
            flight: number,
            ver,
            target,
        }
    }

    /// Whether there is room for one more request in the share of `name`, not counting `flight`.
    fn has_share(&self, name: &Name, flight: Option<u64>) -> bool {
        let mut total = 0;
        let mut account = 0;
        let mut contact = 0;
        let mut group = 0;
        for (number, other) in &self.flights {
            if flight == Some(*number) || other.name.origin != name.origin {
                continue;
            }
            total += 1;
            group += usize::from(other.name.group() == name.group());
            if other.name.account == name.account {
                account += 1;
                contact += usize::from(bare(&other.name.jid) == bare(&name.jid));
            }
        }
        total < self.limits.queries
            && match name.origin {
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

    fn join(&mut self, id: u64, number: u64, line: usize) {
        let place = self.number();
        if let Some(resource) = self.resources.get_mut(&id)
            && let Some(flight) = self.flights.get_mut(&number)
        {
            flight.lines[line].join(&resource.name.account, place, id);
            resource.wait = Some(Wait {
                flight: number,
                line,
                place,
            });
        }
    }

    /// Gives up on the asked resource.
    fn fail(&mut self, number: u64, outcome: QueryOutcome) {
        self.metrics.query(outcome);
        let end = self.number();
        let Some(flight) = self.flights.get_mut(&number) else {
            return;
        };
        if flight.name.origin == Origin::Remote
            && flight.failed.len() < MAX_FAILED
            && !flight.has_failed(&flight.name)
        {
            flight.failed.push(domain(&flight.name.jid).into());
        }
        flight.lines[flight.turn].pass(&flight.name.account, end);
        flight.end_turn();
        let asked = flight.asked;
        if self.waits_for(asked, number) {
            self.lose(asked);
        }
    }

    /// Looks at the first resource in line, and asks it in the slot of the request if it can be asked now.
    fn next_turn(&mut self, number: u64) -> Turn {
        let Some(flight) = self.flights.get_mut(&number) else {
            return Turn::Over;
        };
        if flight.lines[flight.turn].is_empty() {
            flight.end_turn();
        }
        let line = flight.turn;
        let Some(id) = flight.lines[line].first() else {
            return Turn::Over;
        };
        let Some(resource) = self.resources.get(&id) else {
            return Turn::Over;
        };
        let name = resource.name.clone();
        let has_failed = flight.has_failed(&name);
        let has_share = self.has_share(&name, Some(number));
        let moves = line == FIRST_LINE && (has_failed || !has_share);
        let target = resource.target().filter(|_| has_share && !moves);
        if let Some(target) = target {
            if let Some(flight) = self.flights.get_mut(&number) {
                flight.asked = id;
                flight.name = name;
            }
            return Turn::Ask(target);
        }
        if moves {
            self.leave(id);
            self.join(id, number, SECOND_LINE);
        } else {
            self.skip(id);
        }
        if !has_share {
            let end = self.number();
            if let Some(flight) = self.flights.get_mut(&number) {
                flight.lines[line].pass(&name.account, end);
            }
        }
        Turn::Passed
    }

    fn leave(&mut self, id: u64) {
        if let Some(resource) = self.resources.get_mut(&id)
            && let Some(wait) = resource.wait.take()
            && let Some(flight) = self.flights.get_mut(&wait.flight)
        {
            flight.lines[wait.line].leave(&resource.name.account, wait.place);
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
            resource.owed = None;
            resource.news.clear();
        }
    }

    /// Returns the nodes that the resource did not want before.
    fn learn(&mut self, id: u64, nodes: &Nodes) -> Option<Nodes> {
        let resource = self.resources.get_mut(&id)?;
        resource.wait = None;
        let earlier = mem::replace(&mut resource.nodes, nodes.clone());
        let owed = resource.owed.take();
        resource.owed = owed.filter(|node| resource.wants(node));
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
    fn into_waiting(self) -> Vec<u64> {
        self.lines.into_iter().flat_map(Line::into_ids).collect()
    }

    fn has_failed(&self, name: &Name) -> bool {
        let domain = domain(&name.jid);
        self.failed.iter().any(|failed| **failed == *domain)
    }

    fn end_turn(&mut self) {
        self.turn = FIRST_LINE + SECOND_LINE - self.turn;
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
    use lonewolf_storage::account::AccountKey;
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
        let admission = Admission {
            epoch: 0,
            subscriber: true,
        };
        directory.sight(tracked, Some(announced), Some(admission))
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
        assert!(
            state
                .flights
                .values()
                .all(|flight| flight.lines.iter().all(Line::is_empty))
        );
        drop(state);
        drop(query);
        assert!(directory.state.lock().flights.is_empty());
    }

    #[test]
    fn a_resource_remembers_a_bounded_number_of_items_that_it_got() {
        let account = "alice@example.com";
        let directory = Arc::new(Directory::new(Arc::default()));
        let query = sight(&directory, account, BOB, "v");
        let item = NewItem {
            owner: account,
            subscribed: &[BOB.into()],
        };
        let nodes: Vec<_> = (0..=MAX_WANTED_NODES).map(|n| n.to_string()).collect();
        let mut wanting = Vec::new();
        for node in &nodes {
            let peer = (account, "bob@remote.example");
            for promise in directory.wanting(peer, node, Some(item), &mut wanting) {
                promise.keep();
            }
        }
        assert!(wanting.is_empty());
        let handed_over = nodes
            .iter()
            .filter(|node| directory.take_missed((account, BOB), account, node) == Some(false));
        assert!(handed_over.eq(&nodes[1..]));
        drop(query);
    }

    #[test]
    fn a_request_in_flight_does_not_keep_the_address_of_a_forgotten_account() {
        let directory = Arc::new(Directory::new(Arc::default()));
        let query = sight(&directory, "alice@example.com", BOB, "v");
        directory.forget("alice@example.com");
        let state = directory.state.lock();
        let name = &state.flights.values().next().unwrap().name;
        assert_eq!((&*name.account, &*name.jid), ("", "remote.example"));
        drop(state);
        drop(query);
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
        query.release(
            &flight.map(Flight::into_waiting).unwrap_or_default(),
            |_, _| told += 1,
        );
        assert_eq!(told, 1);
    }
}
