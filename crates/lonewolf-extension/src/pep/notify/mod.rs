// SPDX-License-Identifier: Apache-2.0

//! Tells the resources that want a node about its changes, and gives its last item to those that become available
//! (XEP-0163 §4). Who may hear of a change is checked again right before each message.

use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::pubsub::{PubsubError, PubsubReads, StoredPubsubItem};
use lonewolf_storage::roster::{
    RosterError, RosterItem, RosterJid, RosterQuota, RosterReads, SubscriptionState,
};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{ChunkAllocator, GlobalChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_runtime;
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{Element, RoutedStanza, escaped_len};

use super::Profiles;
use super::interest::{Directory, Introduction, Tracked, tracked_jid};
use super::metrics::{NotificationKind, PepMetrics};
use crate::Deliver;
use crate::delivery::{DeliveryError, DeliveryHandle, FailureKind};
use crate::pubsub::{
    Access, AccessModel, Addressing, Applied, Event, NodeConfig, Notice, Refusal, SendLastItem,
    Standing, is_announced, notification_in, parse_payload, random_id, read_access,
};

mod catch_ups;
mod gates;
mod lanes;

use catch_ups::{CatchUp, CatchUps, Walker};
use gates::Gates;
use lanes::{Lane, Lanes};

/// Accepts every stored roster, so that a lowered limit cannot change who may read a node.
const ANY_ROSTER: RosterQuota = RosterQuota {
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
    /// Set by the first available resource. Until then a change has nobody to notify.
    storage: Arc<OnceLock<S>>,
    gates: Arc<Gates>,
    lanes: Arc<Lanes>,
    catch_ups: Arc<CatchUps>,
}

/// The changes of one request that are announced, all to the same node.
struct Changes {
    events: Vec<Event>,
    /// The stored XML of a published item, unless the node sends its items empty.
    payload: Option<String>,
    /// The session that made the request.
    requester: Box<str>,
}

/// Changes that are not committed yet, with the contacts that may hear of them.
pub(super) struct Announcement {
    node: String,
    changes: Changes,
    contacts: Vec<RosterJid>,
}

struct Job {
    changes: Changes,
    audience: Vec<Audience>,
}

struct Audience {
    /// `None` for the account itself.
    contact: Option<RosterJid>,
    resources: Vec<Arc<str>>,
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
            catch_ups: Arc::default(),
        }
    }

    /// Whether so many changes of the account wait for their notifications that it should make no more for now.
    pub(super) fn is_behind(&self, owner: &AccountKey) -> bool {
        self.lanes.is_full(owner)
    }

    /// Works out what to announce. Reads the roster in the transaction of the change, so that nobody is left out who
    /// could read the node at that time.
    pub(super) async fn prepare<T: PubsubReads + RosterReads>(
        &self,
        owner: &AccountKey,
        requester: &str,
        applied: &mut Applied,
        transaction: &T,
    ) -> Result<Option<Announcement>, Refusal> {
        let config = applied.config.as_ref();
        let mut events = std::mem::take(&mut applied.events);
        events.retain(|event| is_announced(event, config));
        let Some(first) = events.first() else {
            return Ok(None);
        };
        let node = node_of(first).to_owned();
        let payload = match first {
            Event::Published { node, item, .. }
                if config.is_some_and(|config| config.deliver_payloads) =>
            {
                transaction
                    .pubsub_item(owner.as_str(), node, item)
                    .await
                    .map_err(|error| pubsub_failure(&error, "pubsub_item_read"))?
                    .map(|item| item.payload)
            }
            _ => None,
        };
        let contacts = match config {
            Some(config) if config.access != AccessModel::Whitelist => transaction
                .roster(owner, ANY_ROSTER)
                .await
                .map_err(|error| roster_failure(&error, "roster_read"))?
                .items
                .into_iter()
                .filter(|contact| admits(config, contact) && contact.jid.as_str() != owner.as_str())
                .map(|contact| contact.jid)
                .collect(),
            _ => Vec::new(),
        };
        Ok(Some(Announcement {
            node,
            changes: Changes {
                events,
                payload,
                requester: requester.into(),
            },
            contacts,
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
            contacts,
        } = announcement;
        let is_published = matches!(changes.events.first(), Some(Event::Published { .. }));
        let mut audience = Vec::new();
        for contact in std::iter::once(None).chain(contacts.into_iter().map(Some)) {
            let mut resources = Vec::new();
            match &contact {
                None => self
                    .directory
                    .local_wanting(owner.as_str(), &node, &mut resources),
                Some(contact) if self.profiles.contains_key(contact.domain()) => self
                    .directory
                    .local_wanting(contact.as_str(), &node, &mut resources),
                Some(contact) => {
                    self.directory.remote_wanting(
                        owner.as_str(),
                        contact.as_str(),
                        &node,
                        &mut resources,
                    );
                    if is_published {
                        self.directory.introduce(
                            owner.as_str(),
                            contact.as_str(),
                            &node,
                            introduction,
                        );
                    }
                }
            }
            if !resources.is_empty() {
                audience.push(Audience { contact, resources });
            }
        }
        if audience.is_empty() {
            return;
        }
        let Some(lane) = self.lanes.push(owner, Job { changes, audience }) else {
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

    async fn work_off<A: ChunkAllocator>(&self, mut lane: Lane, delivery: &dyn DeliveryHandle<A>) {
        while let Some(job) = lane.next() {
            self.fan_out(&lane.account, &job, delivery).await;
        }
    }

    async fn fan_out<A: ChunkAllocator>(
        &self,
        owner: &AccountKey,
        job: &Job,
        delivery: &dyn DeliveryHandle<A>,
    ) {
        let payload = match &job.changes.payload {
            Some(stored) => match payload(stored).await {
                Ok(payload) => Some(payload),
                Err(failure) => return failure.log(owner),
            },
            None => None,
        };
        let notices: Vec<_> = job
            .changes
            .events
            .iter()
            .flat_map(|event| notices(event, payload.as_ref()))
            .collect();
        // A deleted node has no access model anymore, and one created again under its name can have another one.
        let node = job.changes.events.iter().find_map(|event| match event {
            Event::Deleted { .. } => None,
            event => Some(node_of(event)),
        });
        for Audience { contact, resources } in &job.audience {
            let Some(turn) = self.gates.enter(owner).await else {
                return;
            };
            let admitted = match contact {
                None => true,
                Some(contact) => self
                    .still_admits(owner, contact, node)
                    .await
                    .unwrap_or_else(|failure| {
                        failure.log(owner);
                        false
                    }),
            };
            if admitted {
                for resource in resources {
                    for (kind, notice) in &notices {
                        self.send(
                            owner,
                            resource,
                            &job.changes.requester,
                            *kind,
                            notice,
                            delivery,
                        )
                        .await;
                    }
                }
            }
            drop(turn);
            yield_to_runtime().await;
        }
    }

    /// Whether the contact may hear of the node now. Without a node, only its presence subscription counts.
    async fn still_admits(
        &self,
        owner: &AccountKey,
        contact: &RosterJid,
        node: Option<&str>,
    ) -> Result<bool, ReadFailure> {
        let Some(storage) = self.storage.get() else {
            return Ok(false);
        };
        let transaction = read(storage).await?;
        let Some(entry) = subscriber(owner, contact, &transaction).await? else {
            return Ok(false);
        };
        let Some(node) = node else {
            return Ok(true);
        };
        Ok(stored_config(owner, node, &transaction)
            .await?
            .is_some_and(|config| admits(&config, &entry)))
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
            nodes: nodes.iter().copied().map(Box::from).collect(),
            after: None,
        };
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
        Ok(())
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
        let CatchUp {
            resource, nodes, ..
        } = catch_up;
        self.directory
            .retain_wanted(account.as_str(), resource, nodes);
        if nodes.is_empty() {
            return Ok(0);
        }
        let owed = self.directory.take_owed(account.as_str(), resource);
        let transaction = read(storage).await?;
        let entry = match contact {
            None => None,
            Some(contact) => match subscriber(owner, contact, &transaction).await? {
                None => return Ok(0),
                entry => entry,
            },
        };
        for node in nodes.iter() {
            let owed = owed.as_ref() == Some(node);
            match last_item(owner, node, entry.as_ref(), owed, &transaction).await {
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
            Err(DeliveryError) => tracing::error!(
                failure_kind = FailureKind::Delivery.as_str(),
                operation = "pep_notification_build",
                account_jid = ?owner.as_str(),
                "internal operation failed"
            ),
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

async fn stored_config<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    transaction: &T,
) -> Result<Option<NodeConfig>, ReadFailure> {
    transaction
        .pubsub_node(owner.as_str(), node)
        .await
        .map_err(|error| pubsub_failure(&error, "pubsub_node_read"))?
        .map(|stored| NodeConfig::decode(&stored.record).ok_or(corrupt("pubsub_node_decode")))
        .transpose()
}

/// The newest item of a node that sends it to new resources, for the owner or for a contact that may read the node.
/// Any other node sends it only when it is `owed`.
async fn last_item<T: PubsubReads>(
    owner: &AccountKey,
    node: &str,
    contact: Option<&RosterItem>,
    owed: bool,
    transaction: &T,
) -> Result<Option<(StoredPubsubItem, Option<Payload>)>, ReadFailure> {
    let Some(config) = stored_config(owner, node, transaction).await? else {
        return Ok(None);
    };
    if !config.deliver_notifications
        || !(owed || config.send_last_item == SendLastItem::OnSubAndPresence)
        || !contact.is_none_or(|contact| admits(&config, contact))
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

fn notices<'a>(
    event: &'a Event,
    payload: Option<&'a Payload>,
) -> Vec<(NotificationKind, Notice<'a>)> {
    match event {
        Event::Published { node, item, .. } => vec![(
            NotificationKind::Item,
            Notice::Item {
                node,
                item,
                payload,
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
mod tests;
