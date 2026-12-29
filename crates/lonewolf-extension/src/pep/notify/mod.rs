// SPDX-License-Identifier: Apache-2.0

//! Tells the resources that want a node or subscribed to it about its changes, and gives its last item to those that
//! become available or subscribe (XEP-0163 §4). Who may hear of a change is checked again right before each message.

use std::collections::HashSet;
use std::iter;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::{BookmarkReads, BookmarkSource};
use lonewolf_storage::pubsub::{
    PubsubError, PubsubReads, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use lonewolf_storage::roster::{
    RosterError, RosterItem, RosterJid, RosterQuota, RosterReads, RosterVersion, SubscriptionState,
};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::{yield_to_input, yield_to_runtime};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{Element, RoutedStanza, escaped_len};

use super::conversion::ListItem;
use super::interest::{Directory, InterestSink, Introduction, Observer, Tracked, tracked_jid};
use super::metrics::{LegacyOperation, LegacyOutcome, NotificationKind, PepMetrics};
use super::{Denial, Pace, Profiles};
use crate::Deliver;
use crate::bookmarks::{LEGACY_NAMESPACE, NATIVE_NODE};
use crate::delivery::{
    BoundResource, DeliveryError, DeliveryFuture, DeliveryHandle, FailureKind, HostLookup,
    SessionLookup,
};
use crate::gates::Gates;
use crate::pubsub::{
    Access, AccessModel, Addressing, Applied, Event, NodeConfig, Notice, Refusal, SendLastItem,
    Standing, is_announced, notification_in, parse_payload, random_id, read_access,
    subscribed_resources, subscribers,
};
#[cfg(test)]
use crate::steps::{Point, stop};

mod catch_ups;
mod endings;
mod lanes;

use catch_ups::{CatchUp, CatchUps, Walker};
use endings::{Deletion, Ending, Endings};
use lanes::{Lane, Lanes, Pending};

/// Accepts every stored roster, so that a lowered limit cannot change who may read a node.
pub(super) const ANY_ROSTER: RosterQuota = RosterQuota {
    max_items: NonZeroUsize::MAX,
    max_bytes: NonZeroUsize::MAX,
};

const MAX_RETRACTIONS: usize = 64;

/// Bytes of the written item ids in one message. Some servers close the stream after a stanza of more than 128 KiB,
/// and the addresses and the node name can add about 20 KiB.
const MAX_RETRACTION_BYTES: usize = 32_768;

/// Contacts and nodes that one piece of work gets to before others have their turn.
const MAX_WORK: usize = 128;

type Payload = Parsed<Element, GlobalChunkAllocator>;

/// Sends the notifications of every account.
pub(super) struct Notifier<S> {
    profiles: Arc<Profiles>,
    directory: Arc<Directory>,
    metrics: Arc<PepMetrics>,
    /// Set before the server accepts connections.
    storage: Arc<OnceLock<S>>,
    /// Entered to read what an account shows and send it, so that nobody gets an older state after a newer one.
    gates: Arc<Gates>,
    lanes: Arc<Lanes>,
    endings: Arc<Endings>,
    catch_ups: Arc<CatchUps>,
}

/// The changes of one request that are announced, all to the same node. Who hears of them is known only at their turn.
struct Changes {
    /// The one that storage gave to the node.
    number: u64,
    /// The settings of the node after the changes, or before its deletion. `None` when they could not be read.
    config: Option<NodeConfig>,
    /// The version of the owner's roster at that time. A contact that was approved later hears nothing.
    roster: RosterVersion,
    events: Vec<Event>,
    /// The stored XML of each published item, in the order of `events`, unless the node sends its items empty.
    payloads: Vec<String>,
    /// The session that made the request.
    requester: Box<str>,
    pending: Pending,
    /// Set for a deletion, to check it and the changes before it.
    _ending: Option<Ending>,
}

impl Changes {
    fn node(&self) -> &str {
        &self.pending.node
    }

    /// How many places they take among the changes that wait, so that a list of new items cannot hide as one change.
    fn weight(&self) -> usize {
        self.events
            .iter()
            .filter(|event| is_item(event))
            .count()
            .max(1)
    }
}

/// Changes that are not committed yet.
pub(super) struct Announcement {
    changes: Changes,
    /// Nothing else tells the rooms of now to the clients that keep them as a list.
    needs_list: bool,
}

impl Announcement {
    /// The same changes, for a request that is announced as a list itself.
    pub(super) fn without_list(mut self) -> Self {
        self.needs_list = false;
        self
    }
}

/// A full JID that got a subscription to a node.
pub(super) struct Newcomer {
    node: Box<str>,
    /// The bare part of `jid`.
    subscriber: RosterJid,
    jid: Box<str>,
}

impl Newcomer {
    pub(super) fn new(node: &str, requester: JidRef<'_>, jid: String) -> Self {
        Self {
            node: node.into(),
            subscriber: RosterJid::from(requester.bare()),
            jid: jid.into(),
        }
    }
}

enum Job {
    Changes(Changes),
    /// The bookmarks of the account as one list, which is built only when its turn comes.
    List {
        requester: Box<str>,
    },
    /// The last item of the node with this name, which waited for changes.
    LastItem(Arc<str>, LastItem),
}

impl Job {
    fn weight(&self) -> usize {
        match self {
            Self::Changes(changes) => changes.weight(),
            Self::List { .. } | Self::LastItem(..) => 0,
        }
    }
}

/// Who waits for the last item of a node. Everything else is looked up only when it goes out.
struct LastItem {
    resource: Box<str>,
    /// `None` for a resource of the account itself.
    contact: Option<Arc<RosterJid>>,
    occasion: Occasion,
}

/// The resources of the account itself or of one contact that hear of changes at their turn.
struct Audience {
    is_own: bool,
    /// Whether the node is still the one that changed.
    has_node: bool,
    /// Those that asked for the node in their capabilities.
    wanting: Vec<Arc<str>>,
    /// Those that only a subscription names.
    subscribed: Vec<String>,
}

impl Audience {
    /// An item of a node that is gone reaches only the resources of the account itself that want it.
    fn recipients(&self, kind: NotificationKind) -> impl Iterator<Item = &str> {
        let is_withheld = kind == NotificationKind::Item && !self.has_node;
        let wanting = self
            .wanting
            .iter()
            .filter(move |_| self.is_own || !is_withheld);
        let subscribed = self.subscribed.iter().filter(move |_| !is_withheld);
        wanting
            .map(|jid| &**jid)
            .chain(subscribed.map(String::as_str))
    }
}

/// Which full JIDs of a subscriber can still get something.
enum Reach {
    Nobody,
    Everyone,
    Bound(Vec<BoundResource>),
}

impl Reach {
    /// A subscribed bare JID gets what its resources want without one, so it does not need a session.
    fn includes(&self, jid: &str) -> bool {
        match (self, jid.split_once('/')) {
            (Self::Nobody, _) => false,
            (Self::Everyone, _) | (Self::Bound(_), None) => true,
            (Self::Bound(sessions), Some((_, resource))) => sessions
                .iter()
                .any(|session| *session.resource == *resource),
        }
    }
}

impl<S: Storage> Notifier<S> {
    pub(super) fn new(profiles: Arc<Profiles>, metrics: Arc<PepMetrics>) -> Self {
        Self {
            profiles,
            directory: Arc::new(Directory::new(Arc::clone(&metrics))),
            metrics,
            storage: Arc::default(),
            gates: Arc::default(),
            lanes: Arc::default(),
            endings: Arc::default(),
            catch_ups: Arc::default(),
        }
    }

    /// Whether so many changes of the account wait for their notifications that it should make no more for now.
    pub(super) fn is_behind(&self, owner: &AccountKey) -> bool {
        self.lanes.is_full(owner)
    }

    /// Works out what to announce. Removes the subscriptions that can no longer get anything, also when nothing is
    /// announced. Without `sessions`, those of clients of this server that are offline stay until the next change.
    ///
    /// Reads the roster only for the contacts that subscribed, because the whole server waits for this transaction.
    pub(super) async fn prepare<T: PubsubReads + PubsubWrites + RosterReads>(
        &self,
        owner: &AccountKey,
        requester: &str,
        applied: &mut Applied,
        transaction: &mut T,
        (hosts, sessions): (&dyn HostLookup, Option<&dyn SessionLookup>),
    ) -> Result<Option<Announcement>, Refusal> {
        let config = applied.config.take();
        let mut events = std::mem::take(&mut applied.events);
        let has_new_rooms = applied.node == NATIVE_NODE && !events.is_empty();
        events.retain(|event| is_announced(event, config.as_ref()));
        // The rooms outlive a published list, so a client that hears that one is gone needs the list of now.
        let needs_list =
            has_new_rooms || applied.node == LEGACY_NAMESPACE && !events.iter().all(is_item);
        let node = std::mem::take(&mut applied.node);
        let mut former = applied.former.take();
        let mut subscribed = Vec::new();
        // Unreadable settings do not tell who lost access, so contacts hear nothing and keep their subscriptions.
        if let Some(config) = &config {
            let addresses = match &mut former {
                Some(former) => std::mem::take(&mut former.subscribers),
                None => {
                    let profile = self.profiles.get(owner.domain());
                    let quota = &profile.ok_or(Refusal::Internal)?.quota;
                    subscribers(owner.as_str(), &node, quota, transaction).await?
                }
            };
            let mut reach = (String::new(), Reach::Nobody);
            for jid in addresses {
                let subscriber = bare(&jid);
                if reach.0 != subscriber {
                    let found = reach_of(owner, subscriber, config, transaction, (hosts, sessions));
                    reach = (subscriber.to_owned(), found.await?);
                }
                match (reach.1.includes(&jid), &former) {
                    (true, Some(_)) if jid.contains('/') => subscribed.push(jid),
                    (false, None) => {
                        transaction
                            .remove_pubsub_subscription(owner.as_str(), &node, &jid)
                            .await
                            .map_err(|error| pubsub_failure(&error, "pubsub_subscription_write"))?;
                    }
                    _ => {}
                }
            }
        }
        if events.is_empty() && !needs_list {
            return Ok(None);
        }
        let roster = transaction
            .roster_version(owner)
            .await
            .map_err(|error| roster_failure(&error, "roster_read"))?;
        let number = match &former {
            Some(former) => former.number,
            None => transaction
                .pubsub_node(owner.as_str(), &node)
                .await
                .map_err(|error| pubsub_failure(&error, "pubsub_node_read"))?
                .map_or(0, |stored| stored.number),
        };
        let ending = former.map(|_| {
            let deletion = Deletion {
                config: config.clone(),
                roster,
                subscribed,
            };
            self.endings.add(number, deletion)
        });
        let delivers = config
            .as_ref()
            .is_some_and(|config| config.deliver_payloads);
        let payloads = if delivers && events.iter().any(is_item) {
            std::mem::take(&mut applied.published)
        } else {
            Vec::new()
        };
        Ok(Some(Announcement {
            changes: Changes {
                number,
                config,
                roster,
                events,
                payloads,
                requester: requester.into(),
                pending: self.lanes.register(owner, &node),
                _ending: ending,
            },
            needs_list,
        }))
    }

    /// Queues the notifications of committed changes. Call it in the order of the commits of the owner.
    pub(super) fn announce<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        announcement: Announcement,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        let Announcement {
            changes,
            needs_list,
        } = announcement;
        let list = needs_list.then(|| Job::List {
            requester: changes.requester.clone(),
        });
        let changes = (!changes.events.is_empty()).then_some(Job::Changes(changes));
        for job in changes.into_iter().chain(list) {
            self.lanes.push(owner, job);
        }
        // Sending here instead would keep the publisher and every later delivery to the owner waiting.
        if self.start(owner, delivery).is_err() {
            tracing::warn!(account_jid = ?owner.as_str(), "pep notifications dropped");
        }
    }

    /// Has the jobs of the account worked off, unless someone does it already. Drops them when the server has no room
    /// for the work.
    fn start<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let Some(lane) = self.lanes.lane(owner) else {
            return Ok(());
        };
        let notifier = Arc::clone(self);
        delivery.detach(Box::new(move |delivery| {
            Box::pin(async move { notifier.work_off(lane, delivery).await })
        }))
    }

    pub(super) fn observer<A: ChunkAllocator>(self: &Arc<Self>) -> Observer<A, S> {
        Observer::new(
            Arc::clone(&self.directory),
            Arc::new(Arc::clone(self)),
            Arc::clone(&self.storage),
        )
    }

    /// The account under which the directory tracks the resources of a contact, or those of the owner without one.
    fn tracking_account<'a>(&self, owner: &'a str, contact: Option<&'a RosterJid>) -> &'a str {
        contact
            .filter(|contact| self.profiles.contains_key(contact.domain()))
            .map_or(owner, RosterJid::as_str)
    }

    async fn work_off<A: ChunkAllocator>(
        self: &Arc<Self>,
        mut lane: Lane,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let observer = self.observer();
        let mut result = Ok(());
        while let Some(job) = lane.next().await {
            match job {
                Job::Changes(changes) => {
                    let sent = self.fan_out(&lane.account, &changes, &observer, delivery);
                    result = sent.await.and(result);
                }
                Job::List { requester } => {
                    self.send_list(&lane.account, &requester, delivery).await;
                }
                Job::LastItem(node, last_item) => {
                    let sent = self.send_deferred(&lane.account, &node, last_item, delivery);
                    if let Err(failure) = sent.await {
                        failure.log(&lane.account);
                    }
                }
            }
        }
        result
    }

    /// The resources of the account itself that keep its bookmarks as a list.
    fn list_readers(&self, owner: &AccountKey) -> Vec<Arc<str>> {
        let owner = owner.as_str();
        let mut readers = Vec::new();
        self.directory
            .wanting((owner, owner), LEGACY_NAMESPACE, &mut readers);
        readers
    }

    async fn send_list<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        requester: &str,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        let Some(turn) = self.gates.enter(owner).await else {
            return;
        };
        let readers = self.list_readers(owner);
        if readers.is_empty() {
            return;
        }
        let list = async {
            let Some(storage) = self.storage.get() else {
                return Ok(None);
            };
            let transaction = read(storage).await?;
            let config = self.list_config(owner, &transaction).await?;
            if !config.deliver_notifications {
                return Ok(None);
            }
            let item = ListItem::find(owner, &transaction).await?;
            // Without any bookmark left, the clients still have to hear of it.
            let item = item.unwrap_or_default();
            self.list(owner, item, &config, &transaction).await
        };
        match list.await {
            Ok(Some((item, payload))) => {
                let notice = Notice::Item {
                    node: LEGACY_NAMESPACE,
                    item: &item.id,
                    payload: payload.as_ref(),
                    delayed_from: None,
                };
                for resource in &readers {
                    let kind = NotificationKind::BookmarkList;
                    self.send(owner, resource, requester, kind, &notice, delivery)
                        .await;
                }
            }
            Ok(None) => {}
            Err(failure) => failure.log(owner),
        }
        drop(turn);
        yield_to_runtime().await;
    }

    /// The configuration of the node that holds the list, whether the node exists or not.
    async fn list_config<T: PubsubReads>(
        &self,
        owner: &AccountKey,
        transaction: &T,
    ) -> Result<NodeConfig, ReadFailure> {
        let stored = stored_config(&self.profiles, owner, LEGACY_NAMESPACE, transaction).await?;
        stored
            .or_else(|| {
                let profile = self.profiles.get(owner.domain())?;
                Some(profile.defaults_of(LEGACY_NAMESPACE).clone())
            })
            .ok_or(corrupt("pubsub_node_decode"))
    }

    /// The last item of the node that holds the list, for a resource of the account itself, or `None` if it `waits`. A
    /// client that got the list that was published last would save it, and so undo every later change.
    async fn last_list<T: BookmarkReads + PubsubReads>(
        &self,
        owner: &AccountKey,
        config: &NodeConfig,
        transaction: &T,
        waits: impl FnOnce() -> bool,
    ) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
        let item = ListItem::find(owner, transaction).await?;
        match item.filter(|_| !waits()) {
            Some(item) => self.list(owner, item, config, transaction).await,
            None => Ok(None),
        }
    }

    /// Builds the list of an item. Returns `None` when no item can hold it.
    async fn list<T: BookmarkReads + PubsubReads>(
        &self,
        owner: &AccountKey,
        item: ListItem,
        config: &NodeConfig,
        transaction: &T,
    ) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
        if !config.deliver_payloads {
            return Ok(Some((item.item, None)));
        }
        let Some(profile) = self.profiles.get(owner.domain()) else {
            return Ok(None);
        };
        // A deletion waits for this turn while it holds up every write of the server.
        let is_deleted = || self.gates.is_closed(owner.as_str());
        let item = item.build(owner, profile, is_deleted, transaction).await;
        if is_deleted() {
            return Ok(None);
        }
        let outcome = item
            .as_ref()
            .map_or_else(|denial| denial.outcome().into(), |_| LegacyOutcome::Ok);
        self.metrics
            .legacy_request(BookmarkSource::LegacyNode, LegacyOperation::Notify, outcome);
        match item {
            Ok(item) => {
                let payload = payload(&item.payload).await?;
                Ok(Some((item, Some(payload))))
            }
            Err(_) if outcome == LegacyOutcome::Limit => Ok(None),
            Err(Denial::Refused(refusal)) => Err(refusal.into()),
            Err(_) => Err(Refusal::Internal.into()),
        }
    }

    async fn fan_out<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        changes: &Changes,
        observer: &Observer<A, S>,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let node = changes.node();
        let mut payloads = changes.payloads.iter();
        let notices: Vec<_> = changes
            .events
            .iter()
            .flat_map(notices)
            .map(|(kind, notice)| {
                let is_item = kind == NotificationKind::Item;
                (kind, notice, is_item.then(|| payloads.next()).flatten())
            })
            .collect();
        let has_item = changes.events.iter().any(is_item);
        let contacts = self
            .contacts(owner, (node, changes))
            .await
            .unwrap_or_else(|failure| {
                failure.log(owner);
                Vec::new()
            });
        let mut result = Ok(());
        // Only one at a time, because a parsed payload can take 50 times the memory of the stored one.
        let mut parsed = None;
        let mut pace = Pace::default();
        for contact in iter::once(None).chain(contacts.iter().map(Some)) {
            let Some(turn) = self.gates.enter(owner).await else {
                return result;
            };
            let audience = self.audience(owner, contact, (node, changes)).await;
            if audience.is_own && has_item && node == LEGACY_NAMESPACE {
                self.directory
                    .note_list(owner.as_str(), &audience.subscribed);
            }
            if let Some(contact) = contact.map(RosterJid::as_str)
                && has_item
                && audience.has_node
            {
                let mut introduction = Introduction::default();
                self.directory
                    .introduce(owner.as_str(), contact, node, &mut introduction);
                // Before the messages, because no one reads the roster again before these requests.
                if !introduction.is_empty() {
                    let introduced = observer.introduce(introduction, delivery).await;
                    result = result.and(introduced);
                }
            }
            for (place, (kind, notice, stored)) in notices.iter().enumerate() {
                // A deletion waits for this turn while it holds up every write of the server.
                if self.gates.is_closed(owner.as_str()) {
                    break;
                }
                let mut recipients = audience.recipients(*kind).peekable();
                if recipients.peek().is_none() {
                    continue;
                }
                if let Some(stored) = stored
                    && parsed.as_ref().is_none_or(|(of, _)| *of != place)
                {
                    drop(parsed.take());
                    match payload(stored).await {
                        Ok(payload) => parsed = Some((place, payload)),
                        Err(failure) => {
                            failure.log(owner);
                            return result;
                        }
                    }
                }
                let payload = parsed.as_ref().filter(|(of, _)| *of == place);
                let notice = &notice.with_payload(payload.map(|(_, payload)| payload));
                for resource in recipients {
                    self.send(owner, resource, &changes.requester, *kind, notice, delivery)
                        .await;
                    // The resource drops what does not fit its queue, so let it write some of it first.
                    pace.spend(stored.map_or(0, String::len)).await;
                }
            }
            drop(turn);
            yield_to_runtime().await;
        }
        // Asks those that still wait because the server had no room for the work of an earlier request.
        let introduced = observer.introduce(Introduction::default(), delivery);
        result.and(introduced.await)
    }

    /// The contacts that the settings at the time of the changes admit and that have a resource to tell.
    async fn contacts(
        &self,
        owner: &AccountKey,
        (node, changes): (&str, &Changes),
    ) -> Result<Vec<RosterJid>, ReadFailure> {
        let config = changes.config.as_ref();
        let config = config.filter(|config| config.access != AccessModel::Whitelist);
        let (Some(config), Some(storage)) = (config, self.storage.get()) else {
            return Ok(Vec::new());
        };
        let roster = read(storage).await?.roster(owner, ANY_ROSTER).await;
        let roster = roster.map_err(|error| roster_failure(&error, "roster_read"))?;
        let compares_groups = config.access == AccessModel::Roster;
        let mut contacts = Vec::new();
        for (place, contact) in roster.items.into_iter().enumerate() {
            // The other access models decide too fast to be worth a pause, which is long on a busy worker.
            if compares_groups && place > 0 && place.is_multiple_of(MAX_WORK) {
                yield_to_input().await;
            }
            if admits(config, &contact) && contact.jid.as_str() != owner.as_str() {
                contacts.push(contact.jid);
            }
        }
        let is_concerned = |contact: &mut RosterJid| {
            let account = self.tracking_account(owner.as_str(), Some(contact));
            self.directory.concerns((account, contact.as_str()), node)
        };
        let mut concerned: Vec<_> = contacts.extract_if(.., is_concerned).collect();
        let subscribed = self.subscribed(owner, (node, changes)).await?;
        let subscribed: HashSet<_> = subscribed.iter().map(|jid| bare(jid)).collect();
        // Asks again, because a client can go from a subscription to asking for the node while storage is read.
        concerned.extend(contacts.extract_if(.., |contact| {
            subscribed.contains(contact.as_str()) || is_concerned(contact)
        }));
        Ok(concerned)
    }

    /// The addresses with a subscription to the node that changed, or those that had one until it was deleted.
    async fn subscribed(
        &self,
        owner: &AccountKey,
        (node, changes): (&str, &Changes),
    ) -> Result<Vec<String>, ReadFailure> {
        let (Some(storage), Some(profile)) =
            (self.storage.get(), self.profiles.get(owner.domain()))
        else {
            return Ok(Vec::new());
        };
        let transaction = read(storage).await?;
        if stored_node(owner, node, changes.number, &transaction)
            .await?
            .is_some()
        {
            return Ok(subscribers(owner.as_str(), node, &profile.quota, &transaction).await?);
        }
        let deletion = self.endings.get(changes.number);
        Ok(deletion.map_or_else(Vec::new, |deletion| deletion.subscribed.clone()))
    }

    /// Who hears of the changes now. Call it only while no one else sends for the owner.
    async fn audience(
        &self,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        (node, changes): (&str, &Changes),
    ) -> Audience {
        let peer = contact.map_or(owner.as_str(), RosterJid::as_str);
        let resources = (self.tracking_account(owner.as_str(), contact), peer);
        let mut wanting = Vec::new();
        self.directory.wanting(resources, node, &mut wanting);
        let admitted = self
            .admission(owner, contact, (node, changes))
            .await
            .unwrap_or_else(|failure| {
                failure.log(owner);
                None
            });
        if admitted.is_none() && contact.is_some() {
            wanting.clear();
        } else {
            // Asks again, because a client can go from a subscription to asking for the node while storage is read.
            self.directory.wanting(resources, node, &mut wanting);
        }
        let (has_node, mut subscribed) = admitted.unwrap_or_default();
        subscribed.retain(|jid| !wanting.iter().any(|wanting| **wanting == **jid));
        Audience {
            is_own: contact.is_none(),
            has_node,
            wanting,
            subscribed,
        }
    }

    /// Whether the node is still the one that changed, and the full JIDs with a subscription to it. Returns `None` when
    /// the contact may not hear of the changes.
    async fn admission(
        &self,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        (node, changes): (&str, &Changes),
    ) -> Result<Option<(bool, Vec<String>)>, ReadFailure> {
        let Some(storage) = self.storage.get() else {
            return Ok(None);
        };
        let transaction = read(storage).await?;
        let peer = contact.map_or(owner.as_str(), RosterJid::as_str);
        let mut entry = None;
        if let Some(contact) = contact {
            entry = transaction
                .approved_contact(owner, contact, ANY_ROSTER)
                .await
                .map_err(|error| roster_failure(&error, "roster_read"))?
                .filter(|entry| entry.approved <= changes.roster);
            if entry.is_none() {
                return Ok(None);
            }
        }
        // A group that the contact got later does not count, because it could not read the node with it.
        let could_read = |config: Option<&NodeConfig>, at: RosterVersion| {
            entry.as_ref().is_none_or(|entry| {
                config.is_some_and(|config| admits_groups(config, entry.groups_since(at)))
            })
        };
        if !could_read(changes.config.as_ref(), changes.roster) {
            return Ok(None);
        }
        if let Some(stored) = stored_node(owner, node, changes.number, &transaction).await? {
            if let Some(entry) = &entry {
                let profile = self.profiles.get(owner.domain());
                let config = profile.and_then(|profile| profile.stored_config(&stored));
                if !admits(&config.ok_or(corrupt("pubsub_node_decode"))?, &entry.item) {
                    return Ok(None);
                }
            }
            let subscribed = subscribed_resources((owner.as_str(), node), peer, &transaction)
                .await
                .map_err(|error| pubsub_failure(&error, "pubsub_subscription_read"))?;
            let subscribed = subscribed.into_iter().map(|(jid, _)| jid).collect();
            return Ok(Some((true, subscribed)));
        }
        let Some(deletion) = self.endings.get(changes.number) else {
            return Ok(None);
        };
        if !could_read(deletion.config.as_ref(), deletion.roster) {
            return Ok(None);
        }
        let subscribed = deletion.subscribed.iter().filter(|jid| bare(jid) == peer);
        Ok(Some((false, subscribed.cloned().collect())))
    }

    /// Gives the last items of `nodes` to a resource, detached from the session that sent its presence.
    fn catch_up<A: ChunkAllocator>(
        self: &Arc<Self>,
        tracked: Tracked<'_>,
        nodes: &[&str],
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let own;
        let (account, contact, resource) = match tracked {
            Tracked::Local { session } => {
                own = AccountKey::try_from(session.bare()).map_err(|_| DeliveryError)?;
                (&own, None, session)
            }
            Tracked::Remote { account, resource } => {
                (account, Some(RosterJid::from(resource.bare())), resource)
            }
        };
        let new = CatchUp {
            contact,
            resource: resource.as_str().into(),
            subscribed_to: None,
            nodes: nodes.iter().copied().map(Box::from).collect(),
            after: None,
        };
        self.queue(account, new, storage, delivery);
        Ok(())
    }

    /// Gives the last item of a node to a full JID that just subscribed to it.
    pub(super) fn greet<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        newcomer: Newcomer,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        let Some(storage) = self.storage.get() else {
            return;
        };
        let Newcomer {
            node,
            subscriber,
            jid,
        } = newcomer;
        let local = AccountKey::try_from(&subscriber)
            .ok()
            .filter(|_| self.profiles.contains_key(subscriber.domain()));
        let new = CatchUp {
            contact: local.is_none().then_some(subscriber),
            resource: jid,
            subscribed_to: Some(owner.clone()),
            nodes: vec![node],
            after: None,
        };
        self.queue(local.as_ref().unwrap_or(owner), new, storage, delivery);
    }

    fn queue<A: ChunkAllocator>(
        self: &Arc<Self>,
        account: &AccountKey,
        new: CatchUp,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        if let Some(walker) = self.catch_ups.add(account, new, &self.directory) {
            let notifier = Arc::clone(self);
            let storage = storage.clone();
            // Without room for the work, the resource waits for the next walker.
            let _ = delivery.detach(Box::new(move |delivery| {
                Box::pin(async move {
                    notifier.walk(walker, &storage, delivery).await;
                    Ok(())
                })
            }));
        }
    }

    async fn walk<A: ChunkAllocator>(
        self: &Arc<Self>,
        mut walker: Walker,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        while let Some((account, mut catch_up)) = walker.next() {
            match self.serve(&account, &mut catch_up, storage, delivery).await {
                Ok(true) => {}
                Ok(false) => walker.pause(catch_up),
                Err(failure) => failure.log(&account),
            }
            yield_to_runtime().await;
        }
    }

    /// Returns whether the resource got everything. Otherwise it needs another turn.
    async fn serve<A: ChunkAllocator>(
        self: &Arc<Self>,
        account: &AccountKey,
        catch_up: &mut CatchUp,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<bool, ReadFailure> {
        if let Some(owner) = catch_up.subscribed_to.take() {
            let contact = catch_up.contact.take();
            let contact = contact.or_else(|| (owner != *account).then(|| RosterJid::from(account)));
            let Some(_turn) = self.gates.enter(&owner).await else {
                return Ok(true);
            };
            self.send_last_items(
                &owner,
                contact.as_ref(),
                (&catch_up.resource, &catch_up.nodes),
                |_| Occasion::Subscription,
                storage,
                delivery,
            )
            .await?;
            return Ok(true);
        }
        if catch_up.after.is_none() {
            let contact = catch_up.contact.take();
            self.last_items(
                account,
                contact.as_ref(),
                account,
                catch_up,
                storage,
                delivery,
            )
            .await?;
            if contact.is_some() {
                return Ok(true);
            }
        }
        let subscriber = RosterJid::from(account);
        let mut work = 0;
        while !catch_up.nodes.is_empty() {
            if work >= MAX_WORK {
                return Ok(false);
            }
            let next = read(storage)
                .await?
                .next_roster_subscription(account, catch_up.after.as_ref())
                .await
                .map_err(|error| roster_failure(&error, "roster_read"))?;
            let Some((contact, subscription)) = next else {
                break;
            };
            let contact = &*catch_up.after.insert(contact);
            work += 1;
            if !matches!(
                subscription.state,
                SubscriptionState::To | SubscriptionState::Both
            ) || contact.as_str() == account.as_str()
                || !self.profiles.contains_key(contact.domain())
            {
                continue;
            }
            let Ok(owner) = AccountKey::try_from(contact) else {
                continue;
            };
            match self
                .last_items(
                    &owner,
                    Some(&subscriber),
                    account,
                    catch_up,
                    storage,
                    delivery,
                )
                .await
            {
                Ok(nodes) => work += nodes,
                Err(failure) => failure.log(&owner),
            }
            yield_to_runtime().await;
        }
        Ok(true)
    }

    /// Sends the last items of one owner to a resource that the directory tracks under `account`, and forgets the nodes
    /// that the resource does not want anymore. Without a contact, the resource is the owner's own. Returns how many
    /// nodes it read.
    async fn last_items<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        account: &AccountKey,
        catch_up: &mut CatchUp,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<usize, ReadFailure> {
        let Some(_turn) = self.gates.enter(owner).await else {
            return Ok(0);
        };
        self.directory
            .retain_wanted(account.as_str(), &catch_up.resource, &mut catch_up.nodes);
        if catch_up.nodes.is_empty() {
            return Ok(0);
        }
        let owed = self
            .directory
            .take_owed(account.as_str(), &catch_up.resource);
        let has_old_list = contact.is_none()
            && catch_up
                .nodes
                .iter()
                .any(|node| **node == *LEGACY_NAMESPACE)
            && self
                .directory
                .take_list(account.as_str(), &catch_up.resource);
        let occasion = |node: &str| Occasion::Presence {
            is_owed: owed.as_deref() == Some(node) || (has_old_list && node == LEGACY_NAMESPACE),
        };
        let recipient = (&*catch_up.resource, &*catch_up.nodes);
        self.send_last_items(owner, contact, recipient, occasion, storage, delivery)
            .await
    }

    /// Sends a last item that waited for changes, if the resource still gets it now.
    async fn send_deferred<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        node: &str,
        last_item: LastItem,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), ReadFailure> {
        let LastItem {
            resource,
            contact,
            occasion,
        } = last_item;
        let (Some(storage), Some(turn)) = (self.storage.get(), self.gates.enter(owner).await)
        else {
            return Ok(());
        };
        let contact = contact.as_deref();
        let mut nodes = vec![Box::from(node)];
        if matches!(occasion, Occasion::Presence { .. }) {
            let account = self.tracking_account(owner.as_str(), contact);
            self.directory.retain_wanted(account, &resource, &mut nodes);
        }
        if nodes.is_empty() {
            return Ok(());
        }
        let recipient = (&*resource, &*nodes);
        self.send_last_items(owner, contact, recipient, |_| occasion, storage, delivery)
            .await?;
        drop(turn);
        yield_to_runtime().await;
        Ok(())
    }

    /// Call it only while no one else sends for the owner.
    async fn send_last_items<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        (resource, nodes): (&str, &[Box<str>]),
        occasion: impl Fn(&str) -> Occasion,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<usize, ReadFailure> {
        let transaction = read(storage).await?;
        let entry = match contact {
            None => None,
            Some(contact) => match subscriber(owner, contact, &transaction).await? {
                None => return Ok(0),
                entry => entry,
            },
        };
        for node in nodes {
            let occasion = occasion(node);
            let is_list = contact.is_none() && **node == *LEGACY_NAMESPACE;
            let found = async {
                let config = if is_list {
                    Some(self.list_config(owner, &transaction).await?)
                } else {
                    stored_config(&self.profiles, owner, node, &transaction).await?
                };
                let is_admitted =
                    |config: &NodeConfig| entry.as_ref().is_none_or(|entry| admits(config, entry));
                let Some(config) = config.filter(is_admitted) else {
                    return Ok(None);
                };
                let recipient = (resource, occasion);
                if !is_due(owner, node, &config, recipient, &transaction).await? {
                    return Ok(None);
                }
                let waits = || self.defer(owner, contact, (node, recipient), delivery);
                if is_list {
                    self.last_list(owner, &config, &transaction, waits).await
                } else {
                    last_item(owner, node, &config, &transaction, waits).await
                }
            };
            match found.await {
                Ok(None) => {}
                Ok(Some((item, payload))) => {
                    let notice = Notice::Item {
                        node,
                        item: &item.id,
                        payload: payload.as_ref(),
                        delayed_from: Some(item.published_at),
                    };
                    self.send(
                        owner,
                        resource,
                        &item.publisher,
                        NotificationKind::LastItem,
                        &notice,
                        delivery,
                    )
                    .await;
                }
                Err(failure) => failure.log(owner),
            }
        }
        Ok(nodes.len())
    }

    /// Lets a last item wait while a change of its node is not over. Returns whether it waits.
    fn defer<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        (node, recipient): (&str, (&str, Occasion)),
        delivery: &dyn DeliveryHandle<A>,
    ) -> bool {
        // Without room for the work, it goes out before the changes.
        self.lanes.defer(owner, node, contact, recipient) && self.start(owner, delivery).is_ok()
    }

    /// Call it only while no one else sends for the owner.
    async fn send<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        resource: &str,
        reply_to: &str,
        kind: NotificationKind,
        notice: &Notice<'_>,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        // The blocklist of a deleted account is gone, so it can no longer hold anything back.
        if self.gates.is_closed(bare(resource)) {
            return;
        }
        match message(owner, resource, reply_to, notice, delivery) {
            Ok(message) => {
                let sent = delivery.account_headline(message).await;
                self.metrics.notification(kind, sent.into());
            }
            Err(DeliveryError) => {
                tracing::error!(
                    failure_kind = FailureKind::Delivery.as_str(),
                    operation = "pep_notification_build",
                    account_jid = ?owner.as_str(),
                    "internal operation failed"
                );
            }
        }
    }

    /// Stops all notifications of an account that is being deleted before its roster and its blocklist are gone.
    pub(super) async fn forget<A: ChunkAllocator>(&self, account: &AccountKey) -> Deliver<A> {
        let closed = self.gates.close(account).await;
        let lanes = Arc::clone(&self.lanes);
        let account = account.clone();
        Box::new(move |_| {
            lanes.clear(&account);
            drop(closed);
            Box::pin(async { Ok(()) })
        })
    }
}

impl<A: ChunkAllocator, S: Storage> InterestSink<A, S> for Arc<Notifier<S>> {
    fn interest_added<'a>(
        &'a self,
        tracked: Tracked<'a>,
        nodes: &'a [&'a str],
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move { self.catch_up(tracked, nodes, storage, delivery) })
    }
}

/// Why a resource gets the last item of a node.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Occasion {
    Presence {
        /// The resource missed the item or a change of it, so it gets the item whatever the node says.
        is_owed: bool,
    },
    Subscription,
}

impl Occasion {
    fn calls_for(self, setting: SendLastItem) -> bool {
        match self {
            Self::Presence { is_owed } => is_owed || setting == SendLastItem::OnSubAndPresence,
            Self::Subscription => setting != SendLastItem::Never,
        }
    }
}

/// Which full JIDs of a subscriber can get something that a node with this configuration announces.
async fn reach_of<T: RosterReads>(
    owner: &AccountKey,
    subscriber: &str,
    config: &NodeConfig,
    transaction: &T,
    (hosts, sessions): (&dyn HostLookup, Option<&dyn SessionLookup>),
) -> Result<Reach, Refusal> {
    let local;
    let account = if subscriber == owner.as_str() {
        owner
    } else {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())
            .map_err(|_| Refusal::Overloaded)?;
        let jid = tracked_jid(subscriber, &mut arena).map_err(|_| Refusal::Internal)?;
        let contact = RosterJid::from(jid.resolve(&arena).map_err(|_| Refusal::Internal)?);
        let entry = self::subscriber(owner, &contact, transaction).await?;
        if !entry.is_some_and(|entry| admits(config, &entry)) {
            return Ok(Reach::Nobody);
        }
        if !hosts.is_local_host(contact.domain()) {
            return Ok(Reach::Everyone);
        }
        local = AccountKey::try_from(&contact).map_err(|_| Refusal::Internal)?;
        &local
    };
    let Some(sessions) = sessions else {
        return Ok(Reach::Everyone);
    };
    let bound = sessions.resources(account).await;
    bound.map(Reach::Bound).map_err(|_| Refusal::Internal)
}

/// Why something that storage holds could not be used.
struct ReadFailure {
    kind: StorageErrorKind,
    operation: &'static str,
}

impl ReadFailure {
    fn log(&self, owner: &AccountKey) {
        tracing::error!(
            failure_kind = FailureKind::Storage(self.kind).as_str(),
            operation = self.operation,
            account_jid = ?owner.as_str(),
            "internal operation failed"
        );
    }
}

impl From<ReadFailure> for Refusal {
    fn from(ReadFailure { kind, operation }: ReadFailure) -> Self {
        Self::Storage { kind, operation }
    }
}

impl From<Refusal> for ReadFailure {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Storage { kind, operation } => Self { kind, operation },
            _ => Self {
                kind: StorageErrorKind::Other,
                operation: "bookmark_list_build",
            },
        }
    }
}

fn pubsub_failure(error: &PubsubError, operation: &'static str) -> ReadFailure {
    let kind = match error {
        PubsubError::Storage(error) => error.kind(),
        _ => StorageErrorKind::Other,
    };
    ReadFailure { kind, operation }
}

fn roster_failure(error: &RosterError, operation: &'static str) -> ReadFailure {
    let kind = match error {
        RosterError::Storage(error) => error.kind(),
        _ => StorageErrorKind::Other,
    };
    ReadFailure { kind, operation }
}

const fn corrupt(operation: &'static str) -> ReadFailure {
    ReadFailure {
        kind: StorageErrorKind::CorruptData,
        operation,
    }
}

async fn read<S: Storage>(storage: &S) -> Result<S::Read, ReadFailure> {
    #[cfg(test)]
    stop(Point::BeforeSnapshot).await;
    let transaction = storage.begin_read().await.map_err(|error| ReadFailure {
        kind: error.kind(),
        operation: "pep_notification_read",
    })?;
    #[cfg(test)]
    stop(Point::AfterSnapshot).await;
    Ok(transaction)
}

/// The roster entry of a contact that has a presence subscription to the owner.
async fn subscriber<T: RosterReads>(
    owner: &AccountKey,
    contact: &RosterJid,
    transaction: &T,
) -> Result<Option<RosterItem>, ReadFailure> {
    let entry = transaction
        .roster_item(owner, contact, ANY_ROSTER)
        .await
        .map_err(|error| roster_failure(&error, "roster_read"))?;
    Ok(entry.filter(|entry| entry.subscription.state.gets_presence()))
}

/// An open node needs the subscription too, because a stranger gets no notifications.
fn admits(config: &NodeConfig, contact: &RosterItem) -> bool {
    contact.subscription.state.gets_presence()
        && admits_groups(config, contact.groups.iter().map(|group| &**group))
}

/// Whether a contact with these groups may read the node if it gets the presence of the owner.
fn admits_groups<'a>(config: &NodeConfig, groups: impl Iterator<Item = &'a str>) -> bool {
    let groups: Vec<_> = groups.collect();
    read_access(config, &Standing::Contact { groups: &groups }) == Access::Granted
}

async fn has_subscription<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    jid: &str,
    transaction: &T,
) -> Result<bool, ReadFailure> {
    let subscription = transaction
        .pubsub_subscription(owner.as_str(), node, jid)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_subscription_read"))?;
    Ok(subscription.is_some())
}

/// The node with this name if it is still the one with this number.
async fn stored_node<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    number: u64,
    transaction: &T,
) -> Result<Option<StoredPubsubNode>, ReadFailure> {
    let stored = transaction
        .pubsub_node(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_node_read"))?;
    Ok(stored.filter(|stored| stored.number == number))
}

async fn stored_config<T: PubsubReads>(
    profiles: &Profiles,
    owner: &AccountKey,
    node: &str,
    transaction: &T,
) -> Result<Option<NodeConfig>, ReadFailure> {
    let Some(profile) = profiles.get(owner.domain()) else {
        return Ok(None);
    };
    transaction
        .pubsub_node(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_node_read"))?
        .map(|stored| {
            let config = profile.stored_config(&stored);
            config.ok_or(corrupt("pubsub_node_decode"))
        })
        .transpose()
}

/// Whether a node with this configuration sends its last item to the resource on this occasion.
async fn is_due<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    config: &NodeConfig,
    (resource, occasion): (&str, Occasion),
    transaction: &T,
) -> Result<bool, ReadFailure> {
    if !config.deliver_notifications || !occasion.calls_for(config.send_last_item) {
        return Ok(false);
    }
    match occasion {
        Occasion::Presence { .. } => Ok(true),
        Occasion::Subscription => has_subscription(owner, node, resource, transaction).await,
    }
}

/// The newest item of a node with this configuration, or `None` if it `waits`.
async fn last_item<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    config: &NodeConfig,
    transaction: &T,
    waits: impl FnOnce() -> bool,
) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
    let item = transaction
        .pubsub_last_item(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_item_read"))?;
    let Some(item) = item.filter(|_| !waits()) else {
        return Ok(None);
    };
    let payload = if config.deliver_payloads {
        Some(payload(&item.payload).await?)
    } else {
        None
    };
    Ok(Some((item, payload)))
}

async fn payload(xml: &str) -> Result<Payload, ReadFailure> {
    parse_payload(xml)
        .await
        .map_err(|_| corrupt("pubsub_item_decode"))
}

fn is_item(event: &Event) -> bool {
    matches!(event, Event::Published { .. })
}

/// Leaves out the payload of a published item.
fn notices(event: &Event) -> Vec<(NotificationKind, Notice<'_>)> {
    match event {
        Event::Published { node, item, .. } => vec![(
            NotificationKind::Item,
            Notice::Item {
                node,
                item,
                payload: None,
                delayed_from: None,
            },
        )],
        Event::Retracted { node, items, .. } | Event::Evicted { node, items } => items
            .chunk_by(retracted_together())
            .map(|items| (NotificationKind::Retract, Notice::Retract { node, items }))
            .collect(),
        Event::Purged { node } => vec![(NotificationKind::Purge, Notice::Purge { node })],
        Event::Deleted { node } => vec![(NotificationKind::Delete, Notice::Delete { node })],
    }
}

/// Whether the second of two neighbors still fits in the message of the first.
fn retracted_together() -> impl FnMut(&String, &String) -> bool {
    let (mut count, mut bytes) = (0, 0);
    move |earlier, item| {
        if count == 0 {
            (count, bytes) = (1, escaped_len(earlier, true));
        }
        count += 1;
        bytes += escaped_len(item, true);
        let fits = count <= MAX_RETRACTIONS && bytes <= MAX_RETRACTION_BYTES;
        if !fits {
            count = 0;
        }
        fits
    }
}

fn message<A: ChunkAllocator>(
    owner: &AccountKey,
    resource: &str,
    reply_to: &str,
    notice: &Notice<'_>,
    delivery: &dyn DeliveryHandle<A>,
) -> Result<RoutedStanza<A>, DeliveryError> {
    let id = random_id().map_err(|_| DeliveryError)?;
    let mut arena = delivery.arena()?;
    let addressing = Addressing {
        from: tracked_jid(owner.as_str(), &mut arena)?,
        to: tracked_jid(resource, &mut arena)?,
        id: &id,
        reply_to: Some(reply_to),
    };
    let stanza = notification_in(&addressing, notice, &mut arena)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

fn bare(jid: &str) -> &str {
    jid.split_once('/').map_or(jid, |(bare, _)| bare)
}

#[cfg(test)]
pub(super) mod tests;
