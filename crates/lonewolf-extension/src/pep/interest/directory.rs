// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use lonewolf_util::core_dispatcher::yield_to_runtime;
use parking_lot::{Mutex, MutexGuard};

use super::line::Line;
use super::room::{Marks, Room, Shares};
use super::{REQUEST_TIMEOUT, Tracked};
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
pub(super) const BATCH: usize = 256;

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
    /// How long a request keeps its slot for all that wait for the same answer.
    pub(super) slot: Duration,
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
        slot: REQUEST_TIMEOUT,
    };

    fn shares(&self, origin: Origin) -> Shares {
        match origin {
            Origin::Local => Shares {
                total: self.queries,
                account: self.session_queries,
                contact: usize::MAX,
                domain: usize::MAX,
            },
            Origin::Remote => Shares {
                total: self.queries,
                account: self.account_queries,
                contact: self.contact_queries,
                domain: self.domain_queries,
            },
        }
    }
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
    /// By origin.
    rooms: [Room; Origin::ALL.len()],
    /// The resources that wait for room and can use the answer to another one, by verification string.
    unasked: BTreeSet<(Arc<str>, u64)>,
    /// Turns the owner and the name of a node, or an address, into a short mark.
    marks: RandomState,
}

#[derive(Default)]
struct Account {
    /// The resources of each bare JID. The account's own bare JID holds its sessions.
    peers: HashMap<Box<str>, Vec<u64>>,
    /// The resources of contacts, those that give way first in front.
    contacts: BTreeSet<Rank>,
    /// By origin, the turn in which a resource was last asked. The others get no earlier one than this.
    served: [u64; Origin::ALL.len()],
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
    /// When it last began to wait before it could be asked, as a number of [`State::number`].
    waited: u64,
    /// When it was last admitted, because the roster let the contact see the account's presence. After a later wait,
    /// the roster is read again before the resource is asked.
    admitted: u64,
    /// Since its last new announcement.
    #[cfg(test)]
    moves: usize,
    /// A node with an item that was published before the resource was asked what it wants.
    owed: Option<Box<str>>,
    /// For the nodes that it subscribed to before the server knew that it also wants them.
    news: Vec<News>,
    /// The marks of the nodes whose last item it got while earlier changes still waited.
    shown: Vec<u64>,
    /// When it last began to want a node, as a number of [`State::number`].
    began: u64,
}

/// The newest item of the node with this mark.
struct News {
    mark: u64,
    receipt: Receipt,
}

#[derive(Clone, Copy)]
enum Wait {
    /// For the answer to a request in flight, at this place in one of its lines.
    Answer {
        flight: u64,
        line: usize,
        place: u64,
        /// The turn to wait for room with, if the request ends without an answer.
        turn: u64,
    },
    /// For room to send a request.
    Room,
}

#[derive(Clone)]
struct Name {
    origin: Origin,
    account: Arc<str>,
    jid: Arc<str>,
}

impl Name {
    fn marks(&self, marks: &RandomState) -> Marks {
        Marks {
            account: marks.hash_one(&self.account),
            contact: marks.hash_one((&self.account, bare(&self.jid))),
            domain: marks.hash_one(domain(&self.jid)),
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
    /// The verification string that the answer must match. Without one, nobody else can join the request.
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
    /// The answer, while it is being shared.
    learned: Option<Nodes>,
}

enum Turn {
    Ask(Target),
    /// The first resource in line was not asked. It moved to the second line or waits for room.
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
    /// The resource was not asked, because the roster no longer lets the contact see the account's presence. Holds
    /// what the roster says instead, as in [`Admission`], or nothing when the contact must not be tracked.
    Withdrawn(Option<bool>),
}

/// What is known about resources that were held or waited, and the requests to send for the others.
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
    /// How long the request has kept its slot.
    pub(super) held: Duration,
    /// What the last settlement did for resources that waited for something else.
    pub(super) others: Introduction,
}

pub(super) struct Target {
    pub(super) origin: Origin,
    pub(super) from: Box<str>,
    pub(super) to: Arc<str>,
    pub(super) node: String,
    /// Whether the roster must be read before a contact is asked.
    pub(super) needs_check: bool,
    /// When the resource got its turn, as a number of [`State::number`].
    since: u64,
}

/// Tells an item of a node from all others that the node ever had, also when they have the same id.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::pep) struct Version {
    pub(in crate::pep) sequence: u64,
    /// A node that is created again counts from the start.
    pub(in crate::pep) published_at: i64,
}

/// A new item of a node, for the full JIDs that subscribed to the node.
#[derive(Clone, Copy)]
pub(in crate::pep) struct NewItem<'a> {
    pub(in crate::pep) version: Version,
    pub(in crate::pep) owner: &'a str,
    pub(in crate::pep) subscribed: &'a [Arc<str>],
}

/// A new item that a resource can get in its notification and as the last item. Whichever comes second is not sent.
#[derive(Clone)]
pub(in crate::pep) struct Receipt {
    number: u64,
    version: Version,
    /// The newest item of the node that the resource got either way.
    received: Arc<AtomicU64>,
}

impl Receipt {
    /// Call it only when the item was handed over, so that the other way still brings one that was not.
    pub(in crate::pep) fn receive(&self) {
        self.received.fetch_max(self.number, Ordering::Relaxed);
    }

    /// Whether the resource got this item or a newer one.
    pub(in crate::pep) fn is_received(&self) -> bool {
        self.received.load(Ordering::Relaxed) >= self.number
    }

    pub(in crate::pep) fn is_for(&self, version: Version) -> bool {
        self.version == version
    }
}

impl Directory {
    pub(in crate::pep) fn new(metrics: Arc<PepMetrics>) -> Self {
        Self::with_limits(metrics, Limits::DEFAULT)
    }

    pub(super) fn with_limits(metrics: Arc<PepMetrics>, limits: Limits) -> Self {
        Self {
            state: Mutex::new(State {
                rooms: Origin::ALL.map(|origin| Room::new(limits.shares(origin))),
                unasked: BTreeSet::new(),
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
    /// own peer. For a new `item`, returns a receipt for each resource that could also get it as the last one.
    pub(in crate::pep) fn wanting(
        &self,
        (account, peer): (&str, &str),
        node: &str,
        item: Option<NewItem<'_>>,
        out: &mut Vec<Arc<str>>,
    ) -> Vec<(Arc<str>, Receipt)> {
        let mut receipts = Vec::new();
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
            let Some(NewItem {
                version,
                owner,
                subscribed,
            }) = item
            else {
                continue;
            };
            let mark = marks.hash_one((owner, node));
            let earlier = resource.news.iter().position(|news| news.mark == mark);
            let earlier = earlier.map(|place| resource.news.remove(place).receipt);
            let is_unknown = !wants && (resource.held || resource.wait.is_some());
            if (earlier.is_none() && !is_unknown)
                || !(wants || subscribed.contains(&resource.name.jid))
            {
                continue;
            }
            if resource.news.len() >= MAX_WANTED_NODES {
                resource.news.remove(0);
            }
            let receipt = Receipt {
                number,
                version,
                received: earlier.map_or_else(Arc::default, |earlier| earlier.received),
            };
            resource.news.push(News {
                mark,
                receipt: receipt.clone(),
            });
            receipts.push((Arc::clone(&resource.name.jid), receipt));
        }
        receipts
    }

    /// The receipt of the newest item of the owner's node, when a subscription could bring it too. Answers once.
    pub(in crate::pep) fn take_receipt(
        &self,
        (account, resource): (&str, &str),
        owner: &str,
        node: &str,
    ) -> Option<Receipt> {
        let mut state = self.state.lock();
        let mark = state.marks.hash_one((owner, node));
        let id = state.find(account, resource)?;
        let news = &mut state.resources.get_mut(&id)?.news;
        let place = news.iter().position(|news| news.mark == mark)?;
        Some(news.remove(place).receipt)
    }

    /// A number for a change that is announced now. Later changes and sessions that begin later get higher ones.
    pub(in crate::pep) fn number(&self) -> u64 {
        self.state.lock().number()
    }

    /// Records that a resource got the last item of the owner's node, which was read after this number was drawn.
    pub(in crate::pep) fn show(
        &self,
        (account, resource): (&str, &str),
        (owner, node): (&str, &str),
        number: u64,
    ) {
        let mut state = self.state.lock();
        let mark = state.marks.hash_one((owner, node));
        // A session that began since then did not get the item.
        let id = state.find(account, resource).filter(|id| *id < number);
        let Some(resource) = id.and_then(|id| state.resources.get_mut(&id)) else {
            return;
        };
        let shown = &mut resource.shown;
        shown.retain(|earlier| *earlier != mark);
        if shown.len() >= MAX_WANTED_NODES {
            shown.remove(0);
        }
        shown.push(mark);
    }

    /// Whether a resource that wanted the owner's node at the change with this number stopped to want it, began again,
    /// and got the last item, which is newer. Can also be true when it only began to want another node.
    pub(in crate::pep) fn is_ahead(
        &self,
        (account, resource): (&str, &str),
        (owner, node): (&str, &str),
        change: u64,
    ) -> bool {
        let state = self.state.lock();
        let mark = state.marks.hash_one((owner, node));
        let id = state.find(account, resource);
        id.and_then(|id| state.resources.get(&id))
            .is_some_and(|resource| resource.began > change && resource.shown.contains(&mark))
    }

    /// Drops the resources whose session began after the change with this number and already got the last item of the
    /// owner's node, which is newer. The others can still miss the change.
    pub(in crate::pep) fn retain_unaware(
        &self,
        account: &str,
        (owner, node): (&str, &str),
        change: u64,
        resources: &mut Vec<Arc<str>>,
    ) {
        if resources.is_empty() {
            return;
        }
        let state = self.state.lock();
        let mark = state.marks.hash_one((owner, node));
        resources.retain(|jid| {
            let id = state.find(account, jid).filter(|id| *id > change);
            let session = id.and_then(|id| state.resources.get(&id));
            !session.is_some_and(|session| session.shown.contains(&mark))
        });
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
            let announce = state.announce(id, &announcement.hash, announcement.announced());
            self.add(introduction, &state, id, announce);
        }
    }

    fn add(
        self: &Arc<Self>,
        introduction: &mut Introduction,
        state: &State,
        id: u64,
        announce: Announce,
    ) {
        match announce {
            Announce::Known(nodes) => introduction
                .known
                .extend(nodes.and_then(|nodes| state.report(id, nodes))),
            Announce::Ask(start) => introduction.queries.push(self.query(start)),
        }
    }

    fn query(self: &Arc<Self>, start: Start) -> Query {
        let Start {
            flight,
            ver,
            target,
        } = start;
        Query {
            directory: Arc::clone(self),
            flight,
            ver,
            target,
            held: Duration::ZERO,
            others: Introduction::default(),
        }
    }

    /// Asks the resources that waited for room and have it now.
    ///
    /// There are fewer slots than a batch has resources. The rest of a full batch got an answer that another task is
    /// still sharing, and that task comes back here when it is done.
    fn admit(self: &Arc<Self>, state: &mut State, introduction: &mut Introduction) {
        for _ in 0..BATCH {
            let Some(id) = state.next_with_room() else {
                return;
            };
            let announce = state.look_again(id);
            self.add(introduction, state, id, announce);
        }
    }

    /// Whether a resource waits although there is room, because the server refused the work of an earlier request.
    pub(super) fn has_overlooked(&self) -> bool {
        self.state.lock().next_with_room().is_some()
    }

    pub(super) fn overlooked(self: &Arc<Self>) -> Introduction {
        let mut introduction = Introduction::default();
        self.admit(&mut self.state.lock(), &mut introduction);
        introduction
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
            Announce::Ask(start) => Sighting::Ask(self.query(start)),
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

    #[cfg(test)]
    pub(super) fn in_flight(&self) -> usize {
        self.state.lock().flights.len()
    }

    /// Caches an answer without telling the resources that wait for it, like another thread that is still sharing it.
    #[cfg(test)]
    pub(super) fn cache(&self, ver: &str, node: &str) {
        let nodes = Nodes::new([node].into_iter());
        self.state.lock().cache(&ver.into(), &nodes);
    }

    /// The most moves of a resource since its last new announcement.
    #[cfg(test)]
    pub(super) fn most_moves(&self) -> usize {
        let state = self.state.lock();
        // The first wait is where the resource starts, not a move.
        let moves = state.resources.values().map(|resource| resource.moves);
        moves.max().unwrap_or_default().saturating_sub(1)
    }

    /// The resources that wait although their request fits, found without the order that they wait in.
    #[cfg(test)]
    pub(super) fn left_waiting(&self) -> Vec<Arc<str>> {
        let state = self.state.lock();
        let waiting = state.resources.values();
        waiting
            .filter(|resource| matches!(resource.wait, Some(Wait::Room)))
            .filter(|resource| state.fits(&resource.name))
            .map(|resource| Arc::clone(&resource.name.jid))
            .collect()
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        let state = self.state.lock();
        state.resources.is_empty()
            && state.accounts.is_empty()
            && state.flights.is_empty()
            && state.unasked.is_empty()
            && state.rooms.iter().all(Room::is_empty)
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
        let State {
            flights,
            rooms,
            marks,
            ..
        } = &mut *state;
        for (number, flight) in flights {
            if *flight.name.account == *account {
                flight.name.forget_account();
                let room = &mut rooms[flight.name.origin as usize];
                room.free(*number);
                room.take(*number, flight.name.marks(marks));
            }
        }
    }
}

impl Query {
    /// Records that the roster still lets the contact see the account's presence.
    pub(super) fn pass_check(&self) {
        let state = &mut *self.directory.state.lock();
        if let Some(flight) = state.flights.get(&self.flight)
            && let Some(resource) = state.resources.get_mut(&flight.asked)
        {
            resource.admitted = resource.admitted.max(self.target.since);
        }
    }

    /// Ends the request, or turns it into one for the next resource that waits for the same answer.
    /// Returns what to report when the request is over.
    pub(super) async fn finish(&mut self, answer: Answer) -> Option<Vec<Report>> {
        match answer {
            Answer::Learned(nodes) => {
                let nodes = Nodes::new(nodes.iter().map(|node| &**node));
                Some(self.share(&nodes).await)
            }
            Answer::Failed(outcome) => {
                self.move_on(|state, flight| state.fail(flight, outcome))
                    .await
            }
            Answer::Withdrawn(subscriber) => {
                let since = self.target.since;
                self.move_on(|state, flight| state.withdraw(flight, since, subscriber))
                    .await
            }
        }
    }

    #[cfg(test)]
    pub(super) fn settle(&mut self, answer: Answer) -> Option<Vec<Report>> {
        futures_executor::block_on(self.finish(answer))
    }

    async fn move_on(&mut self, give_up: impl FnOnce(&mut State, u64)) -> Option<Vec<Report>> {
        let directory = Arc::clone(&self.directory);
        let gives_way = {
            let mut state = directory.state.lock();
            give_up(&mut state, self.flight);
            self.held >= state.limits.slot
        };
        loop {
            {
                let mut state = directory.state.lock();
                let known = state.known(self.flight);
                for _ in 0..BATCH {
                    if let Some(nodes) = &known
                        && let Some(id) = state.first_in_line(self.flight)
                    {
                        let report = state.learn_and_report(id, nodes);
                        self.others.known.extend(report);
                        continue;
                    }
                    if gives_way && let Some(id) = state.first_in_line(self.flight) {
                        let announce = state.look_again(id);
                        directory.add(&mut self.others, &state, id, announce);
                        continue;
                    }
                    match state.next_turn(self.flight) {
                        Turn::Ask(target) => {
                            self.target = target;
                            directory.admit(&mut state, &mut self.others);
                            return None;
                        }
                        Turn::Passed => {}
                        Turn::Over => {
                            state.end_flight(self.flight);
                            directory.admit(&mut state, &mut self.others);
                            return Some(Vec::new());
                        }
                    }
                }
                // A plain unlock lets this thread take the lock again before those that wait for it.
                MutexGuard::unlock_fair(state);
            }
            yield_to_runtime().await;
        }
    }

    async fn share(&mut self, nodes: &Nodes) -> Vec<Report> {
        let directory = Arc::clone(&self.directory);
        let mut reports = Vec::new();
        loop {
            {
                let mut state = directory.state.lock();
                if let Some(ver) = &self.ver {
                    state.cache(ver, nodes);
                    if let Some(flight) = state.flights.get_mut(&self.flight) {
                        flight.learned = Some(nodes.clone());
                    }
                }
                for _ in 0..BATCH {
                    let Some(id) = state.next_to_tell(self.flight, self.ver.as_ref()) else {
                        state.metrics.query(if self.ver.is_some() {
                            QueryOutcome::Verified
                        } else {
                            QueryOutcome::UnsupportedHash
                        });
                        state.end_flight(self.flight);
                        directory.admit(&mut state, &mut self.others);
                        return reports;
                    };
                    reports.extend(state.learn_and_report(id, nodes));
                }
                // A plain unlock lets this thread take the lock again before those that wait for it.
                MutexGuard::unlock_fair(state);
            }
            yield_to_runtime().await;
        }
    }
}

impl Drop for Query {
    fn drop(&mut self) {
        loop {
            let mut state = self.directory.state.lock();
            for _ in 0..BATCH {
                let Some(id) = state.first_in_line(self.flight) else {
                    state.end_flight(self.flight);
                    return;
                };
                state.skip(id);
            }
            // A plain unlock lets this thread take the lock again before those that wait for it.
            MutexGuard::unlock_fair(state);
        }
    }
}

enum Announce {
    Known(Option<Nodes>),
    Ask(Start),
}

struct Start {
    flight: u64,
    ver: Option<Arc<str>>,
    target: Target,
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

    /// The verification string, when an answer for it can be checked and shared.
    fn shared_ver(&self) -> Option<&Arc<str>> {
        (*self.hash == *SHA_1).then_some(&self.ver)
    }
}

impl Resource {
    fn rank(&self, id: u64) -> Rank {
        (!self.held, self.refreshed, id)
    }

    fn wants(&self, node: &str) -> bool {
        self.nodes.iter().any(|wanted| wanted == node)
    }

    fn wait_for(&mut self, wait: Wait) {
        self.wait = Some(wait);
        #[cfg(test)]
        {
            self.moves += 1;
        }
    }

    fn target(&self, since: u64) -> Option<Target> {
        let Name {
            origin,
            account,
            jid,
        } = &self.name;
        let announcement = self.announcement.as_ref()?;
        Some(Target {
            origin: *origin,
            from: match origin {
                Origin::Local => domain(account).into(),
                Origin::Remote => Box::from(&**account),
            },
            to: Arc::clone(jid),
            node: format!("{}#{}", announcement.node, announcement.ver),
            needs_check: self.waited > self.admitted,
            since,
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
        let number = self.number();
        self.change_rank(id, |resource| {
            if mem::replace(&mut resource.held, held) && !held {
                announcement = resource.announcement.take();
                resource.admitted = number;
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
                waited: 0,
                admitted: id,
                #[cfg(test)]
                moves: 0,
                owed: None,
                began: 0,
                news: Vec::new(),
                shown: Vec::new(),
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
        let Some(resource) = self.resources.get(&id) else {
            return Announce::Known(None);
        };
        let unchanged = resource
            .announcement
            .as_ref()
            .is_some_and(|earlier| *earlier.hash == *hash && *earlier.ver == *announced.ver);
        if unchanged {
            let has_room = matches!(resource.wait, Some(Wait::Room)) && self.fits(&resource.name);
            return if has_room {
                self.look_again(id)
            } else {
                Announce::Known(None)
            };
        }
        self.leave(id);
        if let Some(resource) = self.resources.get_mut(&id) {
            resource.announcement = Some(Announcement::new(hash, announced));
            #[cfg(test)]
            {
                resource.moves = 0;
            }
        }
        let announce = self.look_for_answer(id, None);
        if self.waits_for_room(id) {
            self.metrics.query(QueryOutcome::Skipped);
        }
        announce
    }

    /// Gives a resource that waits another chance to get its answer. Without one it keeps its turn.
    fn look_again(&mut self, id: u64) -> Announce {
        let turn = self.leave(id);
        self.look_for_answer(id, turn)
    }

    /// Finds out what the resource wants from the cache or from a request, its own or that of another resource. When
    /// there is no room for its own, it waits with this turn or with a new one.
    ///
    /// A resource that waited before does not join the request of another one. Otherwise a few failures could move
    /// everyone who waits back and forth.
    fn look_for_answer(&mut self, id: u64, turn: Option<u64>) -> Announce {
        let Some(resource) = self.resources.get_mut(&id) else {
            return Announce::Known(None);
        };
        let Some(announcement) = &mut resource.announcement else {
            return Announce::Known(None);
        };
        let ver = announcement.shared_ver().cloned();
        if let Some(ver) = &ver {
            if let Some((ver, nodes)) = self.cache.get_key_value(ver) {
                announcement.ver = Arc::clone(ver);
                let nodes = nodes.clone();
                return Announce::Known(self.learn(id, &nodes));
            }
            let shared = self
                .flights
                .iter()
                .find(|(_, flight)| flight.ver.as_ref() == Some(ver))
                .map(|(number, _)| *number);
            if let Some(number) = shared.filter(|_| turn.is_none()) {
                self.join(id, number, FIRST_LINE, turn);
                self.delay(id);
                return Announce::Known(None);
            }
        }
        let name = resource.name.clone();
        let target = resource.target(self.last_number);
        let Some(target) = target.filter(|_| self.fits(&name)) else {
            self.wait_for_room(id, turn);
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
                learned: None,
            },
        );
        self.join(id, number, FIRST_LINE, turn);
        self.take_slot(number);
        Announce::Ask(Start {
            flight: number,
            ver,
            target,
        })
    }

    /// Whether there is room for one more request in the share of `name`.
    fn fits(&self, name: &Name) -> bool {
        self.rooms[name.origin as usize].fits(name.marks(&self.marks), None)
    }

    /// Counts the request for the resource that it asks now, whose account goes behind the others that wait.
    fn take_slot(&mut self, number: u64) {
        let served = self.number();
        let Some(flight) = self.flights.get(&number) else {
            return;
        };
        let marks = flight.name.marks(&self.marks);
        let origin = flight.name.origin as usize;
        for room in &mut self.rooms {
            room.free(number);
        }
        self.rooms[origin].take(number, marks);
        self.rooms[origin].serve(marks, served);
        if let Some(account) = self.accounts.get_mut(&flight.name.account) {
            account.served[origin] = served;
        }
    }

    fn end_flight(&mut self, number: u64) {
        if let Some(flight) = self.flights.remove(&number) {
            self.rooms[flight.name.origin as usize].free(number);
        }
    }

    fn next_with_room(&self) -> Option<u64> {
        self.rooms.iter().find_map(Room::next)
    }

    fn first_in_line(&self, number: u64) -> Option<u64> {
        let flight = self.flights.get(&number)?;
        flight.lines.iter().find_map(Line::first)
    }

    /// The next resource that can use the answer to this request. Others may have been asked for the same string.
    fn next_to_tell(&self, number: u64, ver: Option<&Arc<str>>) -> Option<u64> {
        self.first_in_line(number).or_else(|| {
            let ver = ver?;
            let waiting = self.unasked.range((Arc::clone(ver), 0)..).next();
            let waiting = waiting.filter(|(waiting, _)| waiting == ver);
            waiting.map(|(_, id)| *id).or_else(|| {
                let same = self.flights.iter();
                let mut same = same.filter(|(_, flight)| flight.ver.as_ref() == Some(ver));
                same.find_map(|(number, _)| self.first_in_line(*number))
            })
        })
    }

    /// The answer to this request, when another one for the same string has it and is still sharing it.
    fn known(&self, number: u64) -> Option<Nodes> {
        let ver = self.flights.get(&number)?.ver.as_ref()?;
        let same = self.flights.values();
        let mut same = same.filter(|flight| flight.ver.as_ref() == Some(ver));
        same.find_map(|flight| flight.learned.clone())
    }

    fn waits_for(&self, id: u64, number: u64) -> bool {
        self.resources
            .get(&id)
            .is_some_and(|resource| match resource.wait {
                Some(Wait::Answer { flight, .. }) => flight == number,
                Some(Wait::Room) | None => false,
            })
    }

    fn waits_for_room(&self, id: u64) -> bool {
        self.resources
            .get(&id)
            .is_some_and(|resource| matches!(resource.wait, Some(Wait::Room)))
    }

    fn join(&mut self, id: u64, number: u64, line: usize, turn: Option<u64>) {
        let place = self.number();
        if let Some(resource) = self.resources.get_mut(&id)
            && let Some(flight) = self.flights.get_mut(&number)
        {
            flight.lines[line].join(&resource.name.account, place, id);
            resource.wait_for(Wait::Answer {
                flight: number,
                line,
                place,
                turn: turn.unwrap_or(place),
            });
        }
    }

    /// Records that the resource waits, so that the roster may change before it is asked.
    fn delay(&mut self, id: u64) {
        let number = self.number();
        if let Some(resource) = self.resources.get_mut(&id) {
            resource.waited = number;
        }
    }

    fn wait_for_room(&mut self, id: u64, turn: Option<u64>) {
        self.delay(id);
        let number = self.number();
        let Some(resource) = self.resources.get_mut(&id) else {
            return;
        };
        let origin = resource.name.origin as usize;
        let served = self
            .accounts
            .get(&resource.name.account)
            .map_or(0, |account| account.served[origin]);
        let turn = turn.unwrap_or(number).max(served);
        self.rooms[origin].wait(resource.name.marks(&self.marks), id, turn);
        resource.wait_for(Wait::Room);
        let announcement = resource.announcement.as_ref();
        if let Some(ver) = announcement.and_then(Announcement::shared_ver) {
            self.unasked.insert((Arc::clone(ver), id));
        }
    }

    /// Gives up on the asked resource, unless its answer is known by now. Then it stays in line to be told.
    fn fail(&mut self, number: u64, outcome: QueryOutcome) {
        self.metrics.query(outcome);
        if let Some(flight) = self.flights.get_mut(&number)
            && flight.name.origin == Origin::Remote
            && flight.failed.len() < MAX_FAILED
            && !flight.has_failed(&flight.name)
        {
            flight.failed.push(domain(&flight.name.jid).into());
        }
        let is_known = self.known(number).is_some();
        if let Some(asked) = self.end_turn(number)
            && !is_known
        {
            self.lose(asked);
        }
    }

    /// Treats the asked resource like one that the roster was just read for, also when it announced something else
    /// since. If it was admitted in the meantime, either read can be the newer one, so the next request needs another.
    fn withdraw(&mut self, number: u64, since: u64, subscriber: Option<bool>) {
        self.end_turn(number);
        let Some(asked) = self.flights.get(&number).map(|flight| flight.asked) else {
            return;
        };
        let resource = self.resources.get(&asked);
        if resource.is_some_and(|resource| resource.admitted > since) {
            self.delay(asked);
            return;
        }
        if subscriber.is_none() {
            self.remove(asked);
            return;
        }
        self.leave(asked);
        if let Some(resource) = self.resources.get_mut(&asked) {
            resource.nodes = Nodes::default();
            resource.owed = None;
        }
        self.hold(asked, true);
    }

    /// Returns the asked resource if it still waits for the answer.
    fn end_turn(&mut self, number: u64) -> Option<u64> {
        let end = self.number();
        let flight = self.flights.get_mut(&number)?;
        flight.lines[flight.turn].pass(&flight.name.account, end);
        flight.end_turn();
        let asked = flight.asked;
        self.waits_for(asked, number).then_some(asked)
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
        let has_share =
            self.rooms[name.origin as usize].fits(name.marks(&self.marks), Some(number));
        let moves = line == FIRST_LINE && (has_failed || !has_share);
        let target = resource.target(self.last_number);
        let target = target.filter(|_| has_share && !moves);
        if let Some(target) = target {
            if let Some(flight) = self.flights.get_mut(&number) {
                flight.asked = id;
                flight.name = name;
            }
            self.take_slot(number);
            return Turn::Ask(target);
        }
        let turn = self.leave(id);
        if moves {
            self.join(id, number, SECOND_LINE, turn);
        } else {
            self.metrics.query(QueryOutcome::Skipped);
            self.wait_for_room(id, turn);
        }
        if !has_share {
            let end = self.number();
            if let Some(flight) = self.flights.get_mut(&number) {
                flight.lines[line].pass(&name.account, end);
            }
        }
        Turn::Passed
    }

    /// Returns the turn that the resource gives up.
    fn leave(&mut self, id: u64) -> Option<u64> {
        let resource = self.resources.get_mut(&id)?;
        match resource.wait.take()? {
            Wait::Answer {
                flight,
                line,
                place,
                turn,
            } => {
                if let Some(flight) = self.flights.get_mut(&flight) {
                    flight.lines[line].leave(&resource.name.account, place);
                }
                Some(turn)
            }
            Wait::Room => {
                let announcement = resource.announcement.as_ref();
                if let Some(ver) = announcement.and_then(Announcement::shared_ver) {
                    self.unasked.remove(&(Arc::clone(ver), id));
                }
                let account = resource.name.marks(&self.marks).account;
                self.rooms[resource.name.origin as usize].leave(account, id)
            }
        }
    }

    fn skip(&mut self, id: u64) {
        self.metrics.query(QueryOutcome::Skipped);
        self.lose(id);
        self.delay(id);
    }

    /// Leaves the resource without interest until its next presence with capabilities.
    fn lose(&mut self, id: u64) {
        self.leave(id);
        if let Some(resource) = self.resources.get_mut(&id) {
            resource.announcement = None;
            resource.nodes = Nodes::default();
            resource.owed = None;
        }
    }

    /// Returns the nodes that the resource did not want before.
    fn learn(&mut self, id: u64, nodes: &Nodes) -> Option<Nodes> {
        self.leave(id);
        let number = self.number();
        let resource = self.resources.get_mut(&id)?;
        let earlier = mem::replace(&mut resource.nodes, nodes.clone());
        let owed = resource.owed.take();
        resource.owed = owed.filter(|node| resource.wants(node));
        let added = nodes.added_to(&earlier);
        if added.is_empty() {
            return None;
        }
        resource.began = number;
        Some(added)
    }

    fn learn_and_report(&mut self, id: u64, nodes: &Nodes) -> Option<Report> {
        let added = self.learn(id, nodes)?;
        self.report(id, added)
    }

    fn report(&self, id: u64, nodes: Nodes) -> Option<Report> {
        let Name {
            origin,
            account,
            jid,
        } = self.resources.get(&id)?.name.clone();
        Some(Report {
            origin,
            account,
            resource: jid,
            nodes,
        })
    }

    /// Keeps `nodes` for other resources, unless every cached entry is in use.
    fn cache(&mut self, ver: &Arc<str>, nodes: &Nodes) {
        if self.cache.contains_key(ver) {
            return;
        }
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
    use std::pin::pin;
    use std::task::{Context, Waker};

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
        let version = Version {
            sequence: 1,
            published_at: 0,
        };
        let item = NewItem {
            version,
            owner: account,
            subscribed: &[BOB.into()],
        };
        let nodes: Vec<_> = (0..=MAX_WANTED_NODES).map(|n| n.to_string()).collect();
        let mut wanting = Vec::new();
        for node in &nodes {
            let peer = (account, "bob@remote.example");
            for (_, receipt) in directory.wanting(peer, node, Some(item), &mut wanting) {
                receipt.receive();
            }
        }
        assert!(wanting.is_empty());
        let received = nodes.iter().filter(|node| {
            let receipt = directory.take_receipt((account, BOB), account, node);
            receipt.is_some_and(|receipt| receipt.is_received())
        });
        assert!(received.eq(&nodes[1..]));
        let again = directory.take_receipt((account, BOB), account, &nodes[1]);
        assert!(again.is_none());
        drop(query);
    }

    /// Whether a waiting change with this number still goes to Bob.
    fn is_unaware(directory: &Directory, account: &str, node: &str, change: u64) -> bool {
        let mut resources = vec![BOB.into()];
        directory.retain_unaware(account, (account, node), change, &mut resources);
        !resources.is_empty()
    }

    #[test]
    fn a_resource_remembers_a_bounded_number_of_last_items_that_it_got() {
        let account = "alice@example.com";
        let directory = Arc::new(Directory::new(Arc::default()));
        let change = directory.number();
        let query = sight(&directory, account, BOB, "v");
        let nodes: Vec<_> = (0..=MAX_WANTED_NODES).map(|n| n.to_string()).collect();
        for node in nodes.iter().chain([&nodes[1]; MAX_WANTED_NODES]) {
            directory.show((account, BOB), (account, node), directory.number());
        }
        let unaware = nodes
            .iter()
            .filter(|node| is_unaware(&directory, account, node, change));
        assert!(unaware.eq(&nodes[..1]));
        drop(query);
    }

    #[test]
    fn a_last_item_that_an_earlier_session_got_does_not_count_for_a_later_one() {
        let account = "alice@example.com";
        let directory = Arc::new(Directory::new(Arc::default()));
        let change = directory.number();
        let mut queries = vec![sight(&directory, account, BOB, "v")];
        let snapshot = directory.number();
        directory.show((account, BOB), (account, "n"), snapshot);
        assert!(!is_unaware(&directory, account, "n", change));
        directory.end(account, BOB);
        assert!(is_unaware(&directory, account, "n", change));
        queries.push(sight(&directory, account, BOB, "v"));
        directory.show((account, BOB), (account, "n"), snapshot);
        assert!(is_unaware(&directory, account, "n", change));
        drop(queries);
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
    fn a_request_that_ends_tells_a_client_that_waits_for_room_what_is_cached_by_now() {
        for answer in [
            Answer::Failed(QueryOutcome::Timeout),
            Answer::Learned(["m".into()].into()),
        ] {
            let limits = Limits {
                queries: 1,
                ..Limits::DEFAULT
            };
            let directory = Arc::new(Directory::with_limits(Arc::default(), limits));
            let Sighting::Ask(mut query) = sight(&directory, "alice@example.com", BOB, "v") else {
                panic!("not asked");
            };
            sight(&directory, "carol@example.com", BOB, "w");
            directory.cache("w", "n");
            query.settle(answer);
            let told: Vec<_> = query
                .others
                .known
                .iter()
                .map(|report| &*report.account)
                .collect();
            assert_eq!(told, ["carol@example.com"]);
        }
    }

    #[test]
    fn a_request_that_gives_way_tells_what_another_one_learned_meanwhile() {
        let limits = Limits {
            queries: 1,
            slot: Duration::ZERO,
            ..Limits::DEFAULT
        };
        let directory = Arc::new(Directory::with_limits(Arc::default(), limits));
        let Sighting::Ask(mut query) = sight(&directory, "alice@example.com", BOB, "v") else {
            panic!("not asked");
        };
        sight(&directory, "carol@example.com", BOB, "v");
        sight(&directory, "dave@example.com", BOB, "w");
        directory.cache("v", "n");
        query.settle(Answer::Failed(QueryOutcome::Timeout));
        let others = &query.others;
        let told: Vec<_> = others.known.iter().map(|report| &*report.account).collect();
        assert_eq!(told, ["carol@example.com"]);
        let next: Vec<_> = others
            .queries
            .iter()
            .map(|next| &*next.target.from)
            .collect();
        assert_eq!(next, ["dave@example.com"]);
    }

    #[test]
    fn a_resource_that_moves_on_while_an_outcome_is_shared_does_not_get_it() {
        for answer in [
            Answer::Failed(QueryOutcome::Timeout),
            Answer::Learned(["n".into()].into()),
        ] {
            let limits = Limits {
                queries: 1,
                slot: Duration::ZERO,
                ..Limits::DEFAULT
            };
            let directory = Arc::new(Directory::with_limits(Arc::default(), limits));
            let account = |index: usize| format!("user{index}@example.com");
            let Sighting::Ask(mut query) = sight(&directory, &account(0), BOB, "v") else {
                panic!("not asked");
            };
            for index in 1..=2 * BATCH {
                sight(&directory, &account(index), BOB, "v");
            }
            let last = account(2 * BATCH);
            {
                let mut finish = pin!(query.finish(answer));
                let mut context = Context::from_waker(Waker::noop());
                assert!(finish.as_mut().poll(&mut context).is_pending());
                sight(&directory, &last, BOB, "w");
                while finish.as_mut().poll(&mut context).is_pending() {}
            }
            assert!(
                directory
                    .wanting((&last, "bob@remote.example"), "n", None, &mut Vec::new())
                    .is_empty()
            );
            let state = directory.state.lock();
            let id = state.find(&last, BOB).unwrap();
            let resource = &state.resources[&id];
            assert_eq!(&*resource.announcement.as_ref().unwrap().ver, "w");
            assert!(resource.wait.is_some());
        }
    }
}
