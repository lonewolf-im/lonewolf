// SPDX-License-Identifier: Apache-2.0

use std::num::{NonZeroU32, NonZeroUsize};

use lonewolf_storage::pubsub::{
    NewPubsubItem, PubsubError, PubsubQuota, PubsubReads, PubsubWrites, StoredPubsubItem,
    StoredPubsubNode,
};
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{BuildError, Element, escaped_len, rsm};

use super::protocol::{MAX_REPLY_ITEMS, configuration_in, item_in, published_in, retrieved_in};
use super::{
    ConfigChange, ConfigForm, Create, Event, Items, NAMESPACE, NodeConfig, Profile, Publish,
    Refusal, Retract, Standing, parse_payload, read_access,
};
use crate::detached::{self, EncodeError, Inherited};
use crate::discovery::{Identity, info_in, item_in as entry_in, items_with_set_in};
use crate::iq::XmlSpace;

mod subscriptions;

pub(crate) use subscriptions::subscribers;
pub use subscriptions::{Subscribed, subscribe, unsubscribe};

/// The most bytes of payloads and ids that one reply holds, as they are written, because another server can refuse a
/// long stanza. The newest item is returned even when it is larger.
const MAX_REPLY_BYTES: usize = 131_072;
/// The arena memory that keeps a reply from taking another item, half of what an arena allows by default.
const MAX_REPLY_MEMORY: usize = 4_194_304;
const READ_BYTES: NonZeroUsize = NonZeroUsize::new(MAX_REPLY_BYTES).unwrap();
/// How many reads one list of ids takes. Each one also reads the payloads, which the reply does not show.
const MAX_ID_READS: usize = 4;
const ITEM_MARKUP: usize = "<item id=\"\"></item>".len();
const ENTRY_MARKUP: usize = "<item jid=\"\" name=\"\"/>".len();
const NODE_IDENTITY: Identity = Identity {
    category: "pubsub",
    kind: "leaf",
    name: None,
};
const GENERATED_ID_BYTES: usize = 16;

/// The service that a request addresses and who sent it.
#[derive(Clone, Copy)]
pub struct Context<'a> {
    pub service: &'a str,
    pub profile: &'a Profile,
    pub standing: &'a Standing<'a>,
}

/// What the server knows about a publish besides the request.
#[derive(Clone, Copy)]
pub struct Publication<'a> {
    pub publisher: &'a str,
    /// Seconds since the Unix epoch.
    pub published_at: i64,
    /// The language and the space directive of the stanza.
    pub lang: Option<&'a str>,
    pub space: Option<XmlSpace>,
}

pub struct Applied {
    pub payload: Option<Element>,
    pub events: Vec<Event>,
    /// Decides who hears of the events: the configuration that a deleted node had, or else the one that is stored now.
    /// `None` when the stored one cannot be read.
    pub config: Option<NodeConfig>,
    /// The addresses that had a subscription to a deleted node, because storage does not have them anymore.
    pub former_subscribers: Vec<String>,
}

/// Stores one item and creates its node when there is none.
///
/// Drop the transaction when this fails, because it can hold a new node without the item.
pub async fn publish<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Publish<'_, Arena<A>>,
    publication: Publication<'_>,
    transaction: &mut T,
    response: &mut Arena<A>,
) -> Result<Applied, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    require_owner(context)?;
    let config = match read_node(context, request.node, transaction).await? {
        Some((_, config)) => {
            if !request.options.is_met_by(&config) {
                return Err(Refusal::PreconditionNotMet);
            }
            config
        }
        None => create_node(context, request.node, &request.options, transaction).await?,
    };
    let payload = detached::encode(
        &request.payload,
        Inherited {
            lang: request.lang.or(publication.lang),
            space: request.space.or(publication.space),
        },
        profile.max_item_bytes.get(),
        profile.max_item_bytes,
        response,
        |root| {
            root.name() == request.payload.name() && root.namespace() == request.payload.namespace()
        },
    )
    .await
    .map_err(encode_refusal)?;
    let generated;
    let id = match request.item {
        Some(id) => id,
        None => {
            generated = unused_id(context, request.node, random_id, transaction).await?;
            &generated
        }
    };
    let put = transaction
        .put_pubsub_item(
            service,
            request.node,
            NewPubsubItem {
                id,
                publisher: publication.publisher,
                published_at: publication.published_at,
                payload: &payload,
            },
            count(config.item_limit(profile.max_items)),
            profile.quota,
        )
        .await
        .map_err(|error| refusal(error, &profile.quota, "pubsub_item_write"))?;
    let mut events = vec![Event::Published {
        node: request.node.into(),
        item: id.into(),
        publisher: publication.publisher.into(),
        published_at: publication.published_at,
    }];
    events.extend(evicted(request.node, put.evicted));
    let payload = published_in(request.node, id, response).map_err(reply_refusal)?;
    Ok(Applied {
        payload: Some(payload),
        events,
        config: Some(config),
        former_subscribers: Vec::new(),
    })
}

pub async fn retract<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Retract<'_>,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let removed = transaction
        .remove_pubsub_item(context.service, request.node, request.item)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_write"))?;
    if !removed {
        return Err(Refusal::ItemMissing);
    }
    Ok(Applied {
        payload: None,
        events: vec![Event::Retracted {
            node: request.node.into(),
            items: vec![request.item.into()],
            notify: request.notify,
        }],
        config: stored_config(context, request.node, transaction).await?,
        former_subscribers: Vec::new(),
    })
}

pub async fn create<T: PubsubWrites>(
    context: &Context<'_>,
    request: &Create<'_>,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let config = create_node(context, request.node, &request.change, transaction).await?;
    Ok(Applied {
        payload: None,
        events: Vec::new(),
        config: Some(config),
        former_subscribers: Vec::new(),
    })
}

pub async fn configuration<A: ChunkAllocator, T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    require_owner(context)?;
    let (_, config) = read_node(context, node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    config
        .form_in(context.profile, response)
        .and_then(|form| configuration_in(Some(node), form, response))
        .map_err(reply_refusal)
}

pub fn default_configuration<A: ChunkAllocator>(
    context: &Context<'_>,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    require_owner(context)?;
    context
        .profile
        .defaults
        .form_in(context.profile, response)
        .and_then(|form| configuration_in(None, form, response))
        .map_err(reply_refusal)
}

/// Changes the settings that the form names, and removes the oldest items when this lowers the item limit of the node.
pub async fn configure<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    form: &ConfigForm,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    require_owner(context)?;
    let (stored, mut config) = read_node(context, node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    let events = match form {
        ConfigForm::Submit(change) => {
            // The limit of the service can hide that the form lowers the one of the node.
            let own_limit = |config: &NodeConfig| config.item_limit(NonZeroU32::MAX);
            let before = own_limit(&config);
            change.apply(&mut config);
            let limit = config.item_limit(profile.max_items);
            // Another change must not remove the items above a limit that the operator lowered.
            let kept = if own_limit(&config) < before {
                limit
            } else {
                NonZeroU32::new(stored.items).unwrap_or(limit)
            };
            let removed = transaction
                .update_pubsub_node(service, node, &config.encode(), count(kept), profile.quota)
                .await
                .map_err(|error| refusal(error, &profile.quota, "pubsub_node_write"))?;
            evicted(node, removed).into_iter().collect()
        }
        ConfigForm::Cancel => Vec::new(),
    };
    Ok(Applied {
        payload: None,
        events,
        config: Some(config),
        former_subscribers: Vec::new(),
    })
}

pub async fn delete<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let config = stored_config(context, node, transaction).await?;
    let former_subscribers =
        subscribers(context.service, node, &context.profile.quota, transaction).await?;
    let removed = transaction
        .delete_pubsub_node(context.service, node)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_node_write"))?;
    if !removed {
        return Err(Refusal::NodeMissing);
    }
    Ok(Applied {
        payload: None,
        events: vec![Event::Deleted { node: node.into() }],
        config,
        former_subscribers,
    })
}

/// Removes every item and keeps the node, its configuration and its subscriptions.
pub async fn purge<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let stored = stored_node(context, node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    transaction
        .purge_pubsub_node(context.service, node)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_node_write"))?;
    Ok(Applied {
        payload: None,
        events: vec![Event::Purged { node: node.into() }],
        config: NodeConfig::decode(&stored.record),
        former_subscribers: Vec::new(),
    })
}

/// Returns the wanted items that fit one reply, oldest first, starting from the newest one or from the paging position.
pub async fn retrieve<A: ChunkAllocator, T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    let stored = readable_node(context, request.node, transaction).await?;
    let window = Window::of(
        request.paging,
        request.max_items.filter(|_| request.ids.is_empty()),
    )?;
    let mut page = if request.ids.is_empty() {
        newest(context, request.node, &stored, window, transaction).await?
    } else {
        wanted(context, request, window, transaction).await?
    };
    let items = page.decode_in(response).await?;
    let set = page.set_in(window, response).map_err(reply_refusal)?;
    retrieved_in(request.node, items.into_iter().rev(), set, response).map_err(reply_refusal)
}

pub async fn discover_node<A: ChunkAllocator, T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    readable_node(context, node, transaction).await?;
    info_in(Some(node), &[NODE_IDENTITY], &[NAMESPACE], response).map_err(reply_refusal)
}

/// Answers a discovery query for the items of a node with their ids. The pages are those of a retrieval without
/// payloads.
pub async fn discover_items<A: ChunkAllocator, T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    paging: Option<rsm::Request<'_>>,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    let stored = readable_node(context, node, transaction).await?;
    let window = Window::of(paging, None)?;
    let page = newest_ids(context, node, &stored, window, transaction).await?;
    let mut entries = Vec::with_capacity(page.items.len());
    for item in page.items.iter().rev() {
        let entry = entry_in(context.service, None, Some(&item.id), response);
        entries.push(entry.map_err(reply_refusal)?);
    }
    let set = page.set_in(window, response).map_err(reply_refusal)?;
    items_with_set_in(Some(node), &entries, set, response).map_err(reply_refusal)
}

/// The part of a node's items that a request asks for.
#[derive(Clone, Copy)]
struct Window {
    /// Leaves out the items with this sequence number or a later one.
    before: Option<u64>,
    /// How many items the requester wants at most, whatever one reply holds.
    asked: usize,
    /// The requester expects a paging element.
    is_paged: bool,
}

impl Window {
    fn of(
        paging: Option<rsm::Request<'_>>,
        max_items: Option<NonZeroU32>,
    ) -> Result<Self, Refusal> {
        let is_paged = paging.is_some();
        let paging = paging.unwrap_or_default();
        let before = match paging.position {
            rsm::Position::Start | rsm::Position::End => None,
            rsm::Position::Before(uid) => Some(uid.parse().map_err(|_| Refusal::ItemMissing)?),
            rsm::Position::After(_) | rsm::Position::Index(_) => {
                return Err(Refusal::UnsupportedPaging);
            }
        };
        let asked = [paging.max, max_items.map(NonZeroU32::get)]
            .into_iter()
            .flatten()
            .filter_map(|limit| usize::try_from(limit).ok())
            .min()
            .unwrap_or(usize::MAX);
        Ok(Self {
            before,
            asked,
            is_paged,
        })
    }

    fn limit(self) -> usize {
        self.asked.min(MAX_REPLY_ITEMS)
    }
}

/// The newest of the offered items that fit one reply.
struct Page {
    /// Newest first.
    items: Vec<StoredPubsubItem>,
    /// What the reply writes for each item besides its id and its payload.
    overhead: usize,
    bytes: usize,
    limit: usize,
    /// The sequence number of the newest item that did not fit. Nothing older fits either, so that a page has no gap.
    cut: Option<u64>,
    /// An item before the paging position is not on the page.
    left_out: bool,
    /// The items on every page together.
    count: usize,
}

impl Page {
    fn new(window: Window, overhead: usize) -> Self {
        Self {
            items: Vec::new(),
            overhead,
            bytes: 0,
            limit: window.limit(),
            cut: None,
            left_out: false,
            count: 0,
        }
    }

    fn offer(&mut self, item: StoredPubsubItem) {
        if self.cut.is_some_and(|cut| item.sequence < cut) {
            return;
        }
        let position = self
            .items
            .partition_point(|kept| kept.sequence > item.sequence);
        self.bytes += self.written_len(&item);
        self.items.insert(position, item);
        while self.items.len() > self.limit
            || (self.bytes > MAX_REPLY_BYTES && self.items.len() > 1)
        {
            let Some(oldest) = self.items.pop() else {
                return;
            };
            self.bytes -= self.written_len(&oldest);
            self.cut = Some(oldest.sequence);
            self.left_out = true;
        }
    }

    fn written_len(&self, item: &StoredPubsubItem) -> usize {
        self.overhead + escaped_len(&item.id, true) + item.payload.len()
    }

    /// Decodes the items and drops the oldest ones when their elements take too much memory.
    async fn decode_in<A: ChunkAllocator>(
        &mut self,
        response: &mut Arena<A>,
    ) -> Result<Vec<Element>, Refusal> {
        let mut decoded = Vec::with_capacity(self.items.len());
        for item in &self.items {
            let payload = stored_payload(item).await?;
            let memory = response.stats().reserved_bytes + payload.arena().stats().reserved_bytes;
            if memory > MAX_REPLY_MEMORY && !decoded.is_empty() {
                self.left_out = true;
                break;
            }
            let payload = payload
                .value()
                .resolve(payload.arena())?
                .clone_in(response)
                .map_err(reply_refusal)?;
            decoded.push(item_in(&item.id, payload, response).map_err(reply_refusal)?);
        }
        self.items.truncate(decoded.len());
        Ok(decoded)
    }

    /// The position of the oldest item on the page among all of them, when it is known without counting.
    fn first_index(&self, window: Window) -> Option<usize> {
        if !self.left_out {
            return Some(0);
        }
        window
            .before
            .is_none()
            .then(|| self.count.saturating_sub(self.items.len()))
    }

    /// The paging element, for a requester that pages or that gets fewer items than it asked for.
    fn set_in<A: ChunkAllocator>(
        &self,
        window: Window,
        response: &mut Arena<A>,
    ) -> Result<Option<Element>, BuildError> {
        if !window.is_paged && !(self.left_out && self.items.len() < window.asked) {
            return Ok(None);
        }
        let bounds = self
            .items
            .last()
            .zip(self.items.first())
            .map(|(first, last)| (first.sequence.to_string(), last.sequence.to_string()));
        rsm::Reply {
            page: bounds.as_ref().map(|(first, last)| rsm::Page {
                first,
                index: self.first_index(window),
                last,
            }),
            count: Some(self.count),
        }
        .build_in(response)
        .map(Some)
    }
}

async fn newest<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    stored: &StoredPubsubNode,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window, ITEM_MARKUP);
    page.count = usize::try_from(stored.items).map_err(|_| Refusal::Internal)?;
    let Some(limit) = NonZeroUsize::new(window.limit()) else {
        page.left_out = page.count > 0;
        return Ok(page);
    };
    let found = transaction
        .pubsub_items_before(context.service, node, window.before, limit, READ_BYTES)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
    for item in found.items {
        page.offer(item);
    }
    page.left_out |= !found.complete;
    Ok(page)
}

/// Like [`newest`], but drops each payload as soon as it is read.
async fn newest_ids<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    stored: &StoredPubsubNode,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window, ENTRY_MARKUP + escaped_len(context.service, true));
    page.count = usize::try_from(stored.items).map_err(|_| Refusal::Internal)?;
    let mut before = window.before;
    let mut complete = page.count == 0;
    let mut reads = 0..MAX_ID_READS;
    while !complete
        && page.cut.is_none()
        && reads.next().is_some()
        && let Some(limit) = NonZeroUsize::new(page.limit - page.items.len())
    {
        let found = transaction
            .pubsub_items_before(context.service, node, before, limit, READ_BYTES)
            .await
            .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
        complete = found.complete;
        for item in found.items {
            before = Some(item.sequence);
            page.offer(StoredPubsubItem {
                payload: String::new(),
                ..item
            });
        }
    }
    page.left_out |= !complete;
    Ok(page)
}

async fn wanted<T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window, ITEM_MARKUP);
    for id in &request.ids {
        let Some(item) = transaction
            .pubsub_item(context.service, request.node, id)
            .await
            .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?
        else {
            continue;
        };
        page.count += 1;
        if window.before.is_none_or(|before| item.sequence < before) {
            page.offer(item);
        }
    }
    Ok(page)
}

fn require_owner(context: &Context<'_>) -> Result<(), Refusal> {
    match context.standing {
        Standing::Owner => Ok(()),
        Standing::Contact { .. } | Standing::Other => Err(Refusal::Forbidden),
    }
}

/// The node, when the requester may read it.
async fn readable_node<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<StoredPubsubNode, Refusal> {
    let (stored, config) = read_node(context, node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    read_access(&config, context.standing).granted()?;
    Ok(stored)
}

async fn stored_node<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Option<StoredPubsubNode>, Refusal> {
    transaction
        .pubsub_node(context.service, node)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_node_read"))
}

/// Lets a change that does not need the configuration go on when it cannot be read.
async fn stored_config<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Option<NodeConfig>, Refusal> {
    Ok(stored_node(context, node, transaction)
        .await?
        .and_then(|stored| NodeConfig::decode(&stored.record)))
}

async fn read_node<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Option<(StoredPubsubNode, NodeConfig)>, Refusal> {
    let Some(stored) = stored_node(context, node, transaction).await? else {
        return Ok(None);
    };
    let config =
        NodeConfig::decode(&stored.record).ok_or(Refusal::corrupt("pubsub_node_decode"))?;
    Ok(Some((stored, config)))
}

/// Creates a node with the default configuration and `change` over it.
async fn create_node<T: PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    change: &ConfigChange,
    transaction: &mut T,
) -> Result<NodeConfig, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    let mut config = profile.defaults.clone();
    change.apply(&mut config);
    transaction
        .create_pubsub_node(service, node, &config.encode(), profile.quota)
        .await
        .map_err(|error| refusal(error, &profile.quota, "pubsub_node_write"))?;
    Ok(config)
}

fn evicted(node: &str, items: Vec<String>) -> Option<Event> {
    (!items.is_empty()).then(|| Event::Evicted {
        node: node.into(),
        items,
    })
}

/// An id that no one can guess or repeat.
pub(crate) fn random_id() -> Result<String, Refusal> {
    let mut bytes = [0; GENERATED_ID_BYTES];
    getrandom::fill(&mut bytes).map_err(|_| Refusal::Internal)?;
    Ok(format!("{:032x}", u128::from_be_bytes(bytes)))
}

async fn unused_id<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    mut candidate: impl FnMut() -> Result<String, Refusal>,
    transaction: &T,
) -> Result<String, Refusal> {
    loop {
        let id = candidate()?;
        let taken = transaction
            .pubsub_item(context.service, node, &id)
            .await
            .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
        if taken.is_none() {
            return Ok(id);
        }
    }
}

async fn stored_payload(
    item: &StoredPubsubItem,
) -> Result<Parsed<Element, GlobalChunkAllocator>, Refusal> {
    parse_payload(&item.payload)
        .await
        .map_err(|_| Refusal::corrupt("pubsub_item_decode"))
}

fn count(limit: NonZeroU32) -> NonZeroUsize {
    NonZeroUsize::try_from(limit).unwrap_or(NonZeroUsize::MAX)
}

fn refusal(error: PubsubError, quota: &PubsubQuota, operation: &'static str) -> Refusal {
    match error {
        PubsubError::NodeLimit => Refusal::NodeLimit {
            limit: quota.max_nodes.get(),
        },
        PubsubError::ByteLimit => Refusal::ByteLimit {
            limit: quota.max_bytes.get(),
        },
        PubsubError::TooLarge => Refusal::TooLong,
        PubsubError::Storage(error) => Refusal::Storage {
            kind: error.kind(),
            operation,
        },
        PubsubError::NodeExists => Refusal::NodeExists,
        PubsubError::SubscriptionLimit => Refusal::TooManySubscriptions,
        PubsubError::NodeMissing => Refusal::Internal,
    }
}

fn encode_refusal(error: EncodeError) -> Refusal {
    match error {
        EncodeError::InvalidSpace | EncodeError::InheritedSpace => Refusal::InvalidSpace,
        EncodeError::TooLarge { limit } => Refusal::PayloadTooBig { limit },
        EncodeError::TooManyAttributes => Refusal::PayloadTooComplex,
        EncodeError::Build(error) => build_refusal(error, Refusal::PayloadTooComplex),
        EncodeError::Internal => Refusal::Internal,
    }
}

fn build_refusal(error: BuildError, exceeded: Refusal) -> Refusal {
    match error {
        error if error.exceeds_stanza_limit() => exceeded,
        BuildError::Allocation(_) => Refusal::Overloaded,
        _ => Refusal::Internal,
    }
}

fn reply_refusal(error: BuildError) -> Refusal {
    build_refusal(error, Refusal::ReplyTooComplex)
}

#[cfg(test)]
mod tests;
