// SPDX-License-Identifier: Apache-2.0

//! Tells the resources that want a node or subscribed to it about its changes, and gives its last item to those that
//! become available or subscribe (XEP-0163 §4). Who may hear of a change is checked again right before each message.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::bookmarks::{BookmarkReads, BookmarkSource};
use lonewolf_storage::pubsub::{PubsubError, PubsubReads, PubsubWrites, StoredPubsubItem};
use lonewolf_storage::roster::{
    RosterError, RosterItem, RosterJid, RosterQuota, RosterReads, SubscriptionState,
};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{ChunkAllocator, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_runtime;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{Element, RoutedStanza, escaped_len};

use super::conversion::ListItem;
use super::interest::{Directory, Introduction, NewItem, Receipt, Tracked, Version, tracked_jid};
use super::metrics::{LegacyOperation, LegacyOutcome, NotificationKind, PepMetrics};
use super::{Denial, Pace, Profiles};
use crate::Deliver;
use crate::bookmarks::{LEGACY_NAMESPACE, NATIVE_NODE};
use crate::delivery::{DeliveryError, DeliveryHandle, FailureKind, HostLookup, SessionLookup};
use crate::gates::Gates;
use crate::pubsub::{
    Access, AccessModel, Addressing, Applied, Event, NodeConfig, Notice, Refusal, SendLastItem,
    Standing, is_announced, notification_in, parse_payload, random_id, read_access, subscribers,
    subscription_number,
};
use crate::service::Sent;

mod catch_ups;
mod endings;
mod lanes;

use catch_ups::{CatchUp, CatchUps, Walker};
use endings::{Ending, Endings};
use lanes::{Lane, Lanes};

/// Accepts every stored roster, so that a lowered limit cannot change who may read a node.
pub(super) const ANY_ROSTER: RosterQuota = RosterQuota {
    max_items: NonZeroUsize::MAX,
    max_bytes: NonZeroUsize::MAX,
};

const MAX_RETRACTIONS: usize = 64;

/// Bytes of the written item ids in one message. Some servers close the stream after a stanza of more than 128 KiB,
/// and the addresses and the node name can add about 20 KiB.
const MAX_RETRACTION_BYTES: usize = 32_768;

/// Contacts and nodes that a resource gets to before others have their turn.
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

/// The changes of one request that are announced, all to the same node.
struct Changes {
    events: Vec<Event>,
    /// The stored XML of each published item, in the order of `events`, unless the node sends its items empty.
    payloads: Vec<String>,
    /// The session that made the request.
    requester: Box<str>,
    /// The numbers of the subscriptions to the node at that time, or none for its deletion, which ended them.
    subscriptions: Vec<u64>,
}

impl Changes {
    /// How many places they take among the changes that wait, so that a list of new items cannot hide as one change.
    fn weight(&self) -> usize {
        self.events
            .iter()
            .filter(|event| is_item(event))
            .count()
            .max(1)
    }
}

/// Changes that are not committed yet, with the owner and the contacts that may hear of them. The resources that want
/// the node are not known yet.
pub(super) struct Announcement {
    node: String,
    changes: Changes,
    audience: Vec<Audience>,
    ending: Option<Ending>,
    /// The rooms of the account changed, and nothing else tells it to the clients that keep them as a list.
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
    Changes {
        /// Tells which sessions began after the changes were announced.
        number: u64,
        changes: Changes,
        audience: Vec<Audience>,
        /// Set for a deletion, to check it and the changes before it.
        _ending: Option<Ending>,
    },
    /// The bookmarks of the account as one list, which is built only when its turn comes.
    List { requester: Box<str> },
}

impl Job {
    fn weight(&self) -> usize {
        match self {
            Self::Changes { changes, .. } => changes.weight(),
            Self::List { .. } => 0,
        }
    }
}

struct Audience {
    /// `None` for the account itself.
    contact: Option<RosterJid>,
    /// The resources that asked for the node in their capabilities.
    wanting: Vec<Arc<str>>,
    /// Those that only a subscription names.
    subscribed: Vec<Arc<str>>,
    /// For the resources of either list that could also get a new item as the last one.
    receipts: Vec<(Arc<str>, Receipt)>,
}

impl<S: Storage> Notifier<S> {
    pub(super) fn new(
        profiles: Arc<Profiles>,
        directory: Arc<Directory>,
        metrics: Arc<PepMetrics>,
        storage: Arc<OnceLock<S>>,
    ) -> Self {
        Self {
            profiles,
            directory,
            metrics,
            storage,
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

    /// Works out what to announce. Reads the roster in the transaction of the change, so that nobody is left out who
    /// could read the node at that time. Removes the subscriptions that can no longer get anything, also when nothing is
    /// announced. Without `sessions`, those of clients of this server that are offline stay until the next change.
    pub(super) async fn prepare<T: PubsubReads + PubsubWrites + RosterReads>(
        &self,
        owner: &AccountKey,
        requester: &str,
        applied: &mut Applied,
        transaction: &mut T,
        (hosts, sessions): (&dyn HostLookup, Option<&dyn SessionLookup>),
    ) -> Result<Option<Announcement>, Refusal> {
        let config = applied.config.as_ref();
        let mut events = std::mem::take(&mut applied.events);
        let needs_list = applied.node == NATIVE_NODE && !events.is_empty();
        events.retain(|event| is_announced(event, config));
        let node = std::mem::take(&mut applied.node);
        let is_deleted = matches!(events.first(), Some(Event::Deleted { .. }));
        self.endings.confirm(owner);
        let mut audience = vec![Audience {
            contact: None,
            wanting: Vec::new(),
            subscribed: Vec::new(),
            receipts: Vec::new(),
        }];
        let mut numbers = Vec::new();
        // Unreadable settings do not tell who lost access, so contacts hear nothing and keep their subscriptions.
        if let Some(config) = config {
            let addresses = if is_deleted {
                std::mem::take(&mut applied.former_subscribers)
            } else {
                let profile = self.profiles.get(owner.domain());
                let quota = &profile.ok_or(Refusal::Internal)?.quota;
                let subscribers = subscribers(owner.as_str(), &node, quota, transaction).await?;
                let addresses;
                (addresses, numbers) = subscribers.into_iter().unzip();
                addresses
            };
            if events.is_empty() && addresses.is_empty() && !needs_list {
                return Ok(None);
            }
            let mut subscriptions = Subscriptions::new(addresses);
            audience[0].subscribed = subscriptions.take(owner.as_str());
            if config.access != AccessModel::Whitelist {
                let contacts = transaction
                    .roster(owner, ANY_ROSTER)
                    .await
                    .map_err(|error| roster_failure(&error, "roster_read"))?
                    .items;
                audience.extend(
                    contacts
                        .into_iter()
                        .filter(|contact| {
                            admits(config, contact) && contact.jid.as_str() != owner.as_str()
                        })
                        .map(|contact| Audience {
                            wanting: Vec::new(),
                            subscribed: subscriptions.take(contact.jid.as_str()),
                            receipts: Vec::new(),
                            contact: Some(contact.jid),
                        }),
                );
            }
            let mut lost = subscriptions.rest();
            if let Some(sessions) = sessions {
                for audience in audience
                    .iter_mut()
                    .filter(|audience| !audience.subscribed.is_empty())
                {
                    let subscriber = match &audience.contact {
                        None => owner,
                        Some(contact) if hosts.is_local_host(contact.domain()) => {
                            &AccountKey::try_from(contact).map_err(|_| Refusal::Internal)?
                        }
                        Some(_) => continue,
                    };
                    retain_bound(&mut audience.subscribed, &mut lost, subscriber, sessions).await?;
                }
            }
            if !is_deleted {
                for jid in lost {
                    transaction
                        .remove_pubsub_subscription(owner.as_str(), &node, &jid)
                        .await
                        .map_err(|error| pubsub_failure(&error, "pubsub_subscription_write"))?;
                }
            }
        }
        if events.is_empty() && !needs_list {
            return Ok(None);
        }
        let ending = is_deleted.then(|| {
            let readers = audience.iter().flat_map(|audience| {
                let contact = audience.contact.as_ref().map(RosterJid::as_str);
                contact
                    .into_iter()
                    .chain(audience.subscribed.iter().map(|jid| &**jid))
            });
            self.endings.add(owner, &node, readers)
        });
        let delivers = config.is_some_and(|config| config.deliver_payloads);
        let payloads = if delivers && events.iter().any(is_item) {
            std::mem::take(&mut applied.published)
        } else {
            Vec::new()
        };
        Ok(Some(Announcement {
            node,
            changes: Changes {
                events,
                payloads,
                requester: requester.into(),
                subscriptions: numbers,
            },
            audience,
            ending,
            needs_list,
        }))
    }

    /// Queues the notifications of committed changes. Call it in the order of the commits of the owner.
    pub(super) fn announce<A: ChunkAllocator>(
        self: &Arc<Self>,
        owner: &AccountKey,
        announcement: Announcement,
        introduction: &mut Introduction,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        let Announcement {
            node,
            changes,
            mut audience,
            ending,
            needs_list,
        } = announcement;
        if changes.events.is_empty() {
            audience.clear();
        }
        let newest = changes.events.iter().rev().find_map(|event| match event {
            Event::Published {
                sequence,
                published_at,
                ..
            } => Some(Version {
                sequence: *sequence,
                published_at: *published_at,
            }),
            _ => None,
        });
        let number = self.directory.number();
        for Audience {
            contact,
            wanting,
            subscribed,
            receipts,
        } in &mut audience
        {
            let owner = owner.as_str();
            let peer = contact.as_ref().map_or(owner, RosterJid::as_str);
            let account = self.tracking_account(owner, contact.as_ref());
            let is_remote = account != peer;
            let item = newest.map(|version| NewItem {
                version,
                owner,
                subscribed,
            });
            *receipts = self
                .directory
                .wanting((account, peer), &node, item, wanting);
            if is_remote && newest.is_some() {
                self.directory.introduce(owner, peer, &node, introduction);
            }
            subscribed.retain(|jid| !wanting.contains(jid));
        }
        audience.retain(|audience| !audience.wanting.is_empty() || !audience.subscribed.is_empty());
        // A waiting list can reach a new session after a newer last item, so the list of now has to follow it.
        let follows = (needs_list || node == LEGACY_NAMESPACE) && self.lanes.is_busy(owner);
        let is_needed = follows || (needs_list && !self.list_readers(owner).is_empty());
        let list = is_needed.then(|| Job::List {
            requester: changes.requester.clone(),
        });
        // Without the ending, an earlier change would be checked against a later node with the same name.
        let ends = ending.is_some() && self.lanes.is_busy(owner);
        let changes = (ends || !audience.is_empty()).then_some(Job::Changes {
            number,
            changes,
            audience,
            _ending: ending,
        });
        let mut lane = None;
        for job in changes.into_iter().chain(list) {
            lane = lane.or(self.lanes.push(owner, job));
        }
        let Some(lane) = lane else {
            return;
        };
        let notifier = Arc::clone(self);
        let work: Deliver<A> = Box::new(move |delivery| {
            Box::pin(async move {
                notifier.work_off(lane, delivery).await;
                Ok(())
            })
        });
        // Sending here instead would keep the publisher and every later delivery to the owner waiting.
        if delivery.detach(work).is_err() {
            tracing::warn!(account_jid = ?owner.as_str(), "pep notifications dropped");
        }
    }

    /// The account under which the directory tracks the resources of a contact, or those of the owner without one.
    fn tracking_account<'a>(&self, owner: &'a str, contact: Option<&'a RosterJid>) -> &'a str {
        contact
            .filter(|contact| self.profiles.contains_key(contact.domain()))
            .map_or(owner, RosterJid::as_str)
    }

    async fn work_off<A: ChunkAllocator>(&self, mut lane: Lane, delivery: &dyn DeliveryHandle<A>) {
        while let Some(job) = lane.next() {
            match job {
                Job::Changes {
                    number,
                    changes,
                    audience,
                    ..
                } => {
                    self.fan_out(&lane.account, (number, changes), audience, delivery)
                        .await;
                }
                Job::List { requester } => {
                    self.send_list(&lane.account, &requester, delivery).await;
                }
            }
        }
    }

    /// The resources of the account itself that keep its bookmarks as a list.
    fn list_readers(&self, owner: &AccountKey) -> Vec<Arc<str>> {
        let owner = owner.as_str();
        let mut readers = Vec::new();
        self.directory
            .wanting((owner, owner), LEGACY_NAMESPACE, None, &mut readers);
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

    /// The last item of the node that holds the list, for a resource of the account itself. A client that got the list
    /// that was published last would save it, and so undo every later change.
    async fn last_list<T: BookmarkReads + PubsubReads>(
        &self,
        owner: &AccountKey,
        recipient: (&str, &Occasion),
        transaction: &T,
    ) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
        let config = self.list_config(owner, transaction).await?;
        let is_due = match recipient.1 {
            // Other methods change the list without a new item, so what the resource already got does not count.
            Occasion::Presence {
                receipt: Some(_), ..
            } => config.deliver_notifications,
            _ => is_due(owner, LEGACY_NAMESPACE, &config, recipient, transaction).await?,
        };
        if !is_due {
            return Ok(None);
        }
        match ListItem::find(owner, transaction).await? {
            Some(item) => self.list(owner, item, &config, transaction).await,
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
        (number, changes): (u64, Changes),
        audience: Vec<Audience>,
        delivery: &dyn DeliveryHandle<A>,
    ) {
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
        // Only this one can also come as the last item of the node.
        let newest = notices
            .iter()
            .rposition(|(kind, ..)| *kind == NotificationKind::Item);
        // Only one at a time, because a parsed payload can take 50 times the memory of the stored one.
        let mut parsed = None;
        let mut pace = Pace::default();
        let Some(event) = changes.events.first() else {
            return;
        };
        let Some(storage) = self.storage.get() else {
            return;
        };
        let node = node_of(event);
        for mut audience in audience {
            let Some(turn) = self.gates.enter(owner).await else {
                return;
            };
            let admitted = self
                .still_admits(owner, &mut audience, (node, &changes))
                .await
                .unwrap_or_else(|failure| {
                    failure.log(owner);
                    false
                });
            let Audience {
                contact,
                mut wanting,
                mut subscribed,
                receipts,
            } = audience;
            let account = self.tracking_account(owner.as_str(), contact.as_ref());
            for resources in [&mut wanting, &mut subscribed] {
                let node = (owner.as_str(), node);
                self.directory
                    .retain_unaware(account, node, number, resources);
            }
            for (place, (kind, notice, stored)) in notices.iter().enumerate() {
                // A deletion waits for this turn while it holds up every write of the server.
                if !admitted || self.gates.is_closed(owner.as_str()) {
                    break;
                }
                if let Some(stored) = stored
                    && parsed.as_ref().is_none_or(|(of, _)| *of != place)
                {
                    drop(parsed.take());
                    match payload(stored).await {
                        Ok(payload) => parsed = Some((place, payload)),
                        Err(failure) => return failure.log(owner),
                    }
                }
                let payload = parsed.as_ref().filter(|(of, _)| *of == place);
                let notice = &notice.with_payload(payload.map(|(_, payload)| payload));
                for resource in wanting.iter().chain(&subscribed) {
                    let receipt = receipts.iter().find(|(jid, _)| jid == resource);
                    let receipt = receipt.filter(|_| Some(place) == newest);
                    let receipt = receipt.map(|(_, receipt)| receipt);
                    if receipt.is_some_and(Receipt::is_received) {
                        continue;
                    }
                    let is_handed_over = self
                        .send(owner, resource, &changes.requester, *kind, notice, delivery)
                        .await;
                    if let Some(receipt) = receipt.filter(|_| is_handed_over) {
                        receipt.receive();
                    }
                    // The resource drops what does not fit its queue, so let it write some of it first.
                    pace.spend(stored.map_or(0, String::len)).await;
                }
            }
            for resource in &wanting {
                if !admitted || self.gates.is_closed(owner.as_str()) {
                    break;
                }
                let of = (owner.as_str(), node);
                if !self.directory.is_ahead((account, resource), of, number) {
                    continue;
                }
                parsed = None;
                // It got the last item before these older changes, so it gets it once more.
                let nodes = [node.into()];
                let sent = self.send_last_items(
                    owner,
                    contact.as_ref(),
                    (account, resource, &nodes),
                    |_| Occasion::Presence {
                        is_owed: true,
                        receipt: None,
                    },
                    storage,
                    delivery,
                );
                if let Err(failure) = sent.await {
                    failure.log(owner);
                }
            }
            drop(turn);
            yield_to_runtime().await;
        }
    }

    /// Whether the audience may hear of these changes of the node now. Drops the resources whose subscription ended.
    async fn still_admits(
        &self,
        owner: &AccountKey,
        Audience {
            contact,
            subscribed,
            ..
        }: &mut Audience,
        (node, changes): (&str, &Changes),
    ) -> Result<bool, ReadFailure> {
        if contact.is_none() && subscribed.is_empty() {
            return Ok(true);
        }
        let Some(storage) = self.storage.get() else {
            return Ok(false);
        };
        let transaction = read(storage).await?;
        let entry = match contact {
            None => None,
            Some(contact) => match subscriber(owner, contact, &transaction).await? {
                None => return Ok(false),
                entry => entry,
            },
        };
        let has_item = changes.events.iter().any(is_item);
        let readers = self.endings.readers(owner, node);
        // No contact gets an item after its node is gone, also when a new one has the name.
        if has_item && entry.is_some() && readers.as_ref().is_some_and(|it| it.is_committed()) {
            return Ok(false);
        }
        // A deleted node has no access model anymore, and one created again under its name can have another one.
        let readers = readers.filter(|_| !has_item);
        if let Some(entry) = entry
            && !match &readers {
                Some(readers) => readers.contains(entry.jid.as_str()),
                None => stored_config(&self.profiles, owner, node, &transaction)
                    .await?
                    .is_some_and(|config| admits(&config, &entry)),
            }
        {
            return Ok(false);
        }
        let mut kept = 0;
        while let Some(jid) = subscribed.get(kept) {
            let is_kept = match subscription(owner, node, jid, &transaction).await? {
                // One that began after the change brings the newest item, so nothing older may follow it.
                Some(number) => changes.subscriptions.contains(&number),
                None => readers.as_ref().is_some_and(|it| it.contains(jid)),
            };
            if is_kept {
                kept += 1;
            } else {
                subscribed.remove(kept);
            }
        }
        Ok(true)
    }

    /// Gives the last items of `nodes` to a resource, detached from the session that sent its presence.
    pub(super) fn catch_up<A: ChunkAllocator>(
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
        &self,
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
        &self,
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
                (account.as_str(), &catch_up.resource, &catch_up.nodes),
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
        &self,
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
        let catch_up = &*catch_up;
        let owed = self
            .directory
            .take_owed(account.as_str(), &catch_up.resource);
        let resource = (account.as_str(), &*catch_up.resource);
        let occasion = |node: &str| Occasion::Presence {
            is_owed: owed.as_deref() == Some(node),
            receipt: self.directory.take_receipt(resource, owner.as_str(), node),
        };
        let recipient = (account.as_str(), &*catch_up.resource, &*catch_up.nodes);
        self.send_last_items(owner, contact, recipient, occasion, storage, delivery)
            .await
    }

    /// Call it only while no one else sends for the owner, with the account that the directory tracks the resource under.
    async fn send_last_items<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        contact: Option<&RosterJid>,
        (account, resource, nodes): (&str, &str, &[Box<str>]),
        occasion: impl Fn(&str) -> Occasion,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<usize, ReadFailure> {
        // Before the snapshot, because a later receipt can stand for an item that the snapshot does not show.
        let occasions: Vec<_> = nodes.iter().map(|node| occasion(node)).collect();
        let number = self.directory.number();
        let transaction = read(storage).await?;
        let entry = match contact {
            None => None,
            Some(contact) => match subscriber(owner, contact, &transaction).await? {
                None => return Ok(0),
                entry => entry,
            },
        };
        for (node, occasion) in nodes.iter().zip(&occasions) {
            let recipient = (resource, occasion);
            let found = if entry.is_none() && **node == *LEGACY_NAMESPACE {
                self.last_list(owner, recipient, &transaction).await
            } else {
                let contact = entry.as_ref();
                last_item(
                    &self.profiles,
                    owner,
                    node,
                    contact,
                    recipient,
                    &transaction,
                )
                .await
            };
            match found {
                Ok(None) => {}
                Ok(Some((item, payload))) => {
                    let notice = Notice::Item {
                        node,
                        item: &item.id,
                        payload: payload.as_ref(),
                        delayed_from: Some(item.published_at),
                    };
                    let is_handed_over = self
                        .send(
                            owner,
                            resource,
                            &item.publisher,
                            NotificationKind::LastItem,
                            &notice,
                            delivery,
                        )
                        .await;
                    if !is_handed_over {
                        continue;
                    }
                    if let Occasion::Presence {
                        receipt: Some(receipt),
                        ..
                    } = occasion
                    {
                        receipt.receive();
                    }
                    // The list of bookmarks follows every change that waits, so none has to be held back for it.
                    if **node != *LEGACY_NAMESPACE && self.lanes.is_busy(owner) {
                        self.directory
                            .show((account, resource), (owner.as_str(), node), number);
                    }
                }
                Err(failure) => failure.log(owner),
            }
        }
        Ok(nodes.len())
    }

    /// Returns whether the message was handed over. Call it only while no one else sends for the owner.
    async fn send<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        resource: &str,
        reply_to: &str,
        kind: NotificationKind,
        notice: &Notice<'_>,
        delivery: &dyn DeliveryHandle<A>,
    ) -> bool {
        // The blocklist of a deleted account is gone, so it can no longer hold anything back.
        if self.gates.is_closed(bare(resource)) {
            return false;
        }
        match message(owner, resource, reply_to, notice, delivery) {
            Ok(message) => {
                let sent = delivery.account_headline(message).await;
                self.metrics.notification(kind, sent.into());
                sent == Sent::Delivered
            }
            Err(DeliveryError) => {
                tracing::error!(
                    failure_kind = FailureKind::Delivery.as_str(),
                    operation = "pep_notification_build",
                    account_jid = ?owner.as_str(),
                    "internal operation failed"
                );
                false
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

/// Why a resource gets the last item of a node.
enum Occasion {
    Presence {
        /// The item was held back for this resource, so it gets it whatever the node says.
        is_owed: bool,
        /// Set when a subscription could bring the newest announced item too.
        receipt: Option<Receipt>,
    },
    Subscription,
}

impl Occasion {
    fn calls_for(&self, setting: SendLastItem) -> bool {
        match self {
            Self::Presence {
                receipt: Some(receipt),
                ..
            } if !receipt.is_received() => true,
            Self::Presence { is_owed, .. } => *is_owed || setting == SendLastItem::OnSubAndPresence,
            Self::Subscription => setting != SendLastItem::Never,
        }
    }

    /// Whether the resource already got this item in its notification.
    fn has_brought(&self, item: &StoredPubsubItem) -> bool {
        let version = Version {
            sequence: item.sequence,
            published_at: item.published_at,
        };
        match self {
            Self::Presence {
                receipt: Some(receipt),
                ..
            } => receipt.is_received() && receipt.is_for(version),
            _ => false,
        }
    }
}

/// The addresses with a subscription to a node, by bare JID.
struct Subscriptions(HashMap<String, Vec<Arc<str>>>);

impl Subscriptions {
    fn new(addresses: Vec<String>) -> Self {
        let mut subscriptions = HashMap::<_, Vec<_>>::new();
        for jid in addresses {
            subscriptions
                .entry(bare(&jid).to_owned())
                .or_default()
                .push(jid.into());
        }
        Self(subscriptions)
    }

    /// The full JIDs of `jid`. A subscribed bare JID gets what its resources want without one.
    fn take(&mut self, jid: &str) -> Vec<Arc<str>> {
        let mut addresses = self.0.remove(jid).unwrap_or_default();
        addresses.retain(|address| address.contains('/'));
        addresses
    }

    fn rest(self) -> Vec<Arc<str>> {
        self.0.into_values().flatten().collect()
    }
}

/// Moves the full JIDs that have no session to `lost`.
async fn retain_bound(
    addresses: &mut Vec<Arc<str>>,
    lost: &mut Vec<Arc<str>>,
    account: &AccountKey,
    sessions: &dyn SessionLookup,
) -> Result<(), Refusal> {
    let bound = sessions
        .resources(account)
        .await
        .map_err(|_| Refusal::Internal)?;
    lost.extend(addresses.extract_if(.., |address| {
        let resource = address.split_once('/').map(|(_, resource)| resource);
        !bound
            .iter()
            .any(|session| Some(&*session.resource) == resource)
    }));
    Ok(())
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
    storage.begin_read().await.map_err(|error| ReadFailure {
        kind: error.kind(),
        operation: "pep_notification_read",
    })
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
    Ok(entry.filter(is_subscribed))
}

fn is_subscribed(contact: &RosterItem) -> bool {
    matches!(
        contact.subscription.state,
        SubscriptionState::From | SubscriptionState::Both
    )
}

/// An open node needs the subscription too, because a stranger gets no notifications.
fn admits(config: &NodeConfig, contact: &RosterItem) -> bool {
    let groups: Vec<_> = contact.groups.iter().map(|group| &**group).collect();
    is_subscribed(contact)
        && read_access(config, &Standing::Contact { groups: &groups }) == Access::Granted
}

/// The number of the subscription of an address, if it has one.
async fn subscription<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    jid: &str,
    transaction: &T,
) -> Result<Option<u64>, ReadFailure> {
    let subscription = transaction
        .pubsub_subscription(owner.as_str(), node, jid)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_subscription_read"))?;
    Ok(subscription.map(subscription_number))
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
    (resource, occasion): (&str, &Occasion),
    transaction: &T,
) -> Result<bool, ReadFailure> {
    if !config.deliver_notifications || !occasion.calls_for(config.send_last_item) {
        return Ok(false);
    }
    match occasion {
        Occasion::Presence { .. } => Ok(true),
        Occasion::Subscription => {
            let subscription = subscription(owner, node, resource, transaction).await?;
            Ok(subscription.is_some())
        }
    }
}

/// The newest item of a node that sends it on this occasion, for the owner or for a contact that may read the node.
async fn last_item<T: PubsubReads>(
    profiles: &Profiles,
    owner: &AccountKey,
    node: &str,
    contact: Option<&RosterItem>,
    (resource, occasion): (&str, &Occasion),
    transaction: &T,
) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
    let Some(config) = stored_config(profiles, owner, node, transaction).await? else {
        return Ok(None);
    };
    if !contact.is_none_or(|contact| admits(&config, contact))
        || !is_due(owner, node, &config, (resource, occasion), transaction).await?
    {
        return Ok(None);
    }
    let Some(item) = transaction
        .pubsub_last_item(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_item_read"))?
    else {
        return Ok(None);
    };
    if occasion.has_brought(&item) {
        return Ok(None);
    }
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

fn node_of(event: &Event) -> &str {
    match event {
        Event::Published { node, .. }
        | Event::Retracted { node, .. }
        | Event::Evicted { node, .. }
        | Event::Purged { node }
        | Event::Deleted { node } => node,
    }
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
