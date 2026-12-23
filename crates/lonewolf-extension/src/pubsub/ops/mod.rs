// SPDX-License-Identifier: Apache-2.0

use std::num::{NonZeroU32, NonZeroUsize};

use lonewolf_storage::pubsub::{
    NewPubsubItem, PubsubError, PubsubQuota, PubsubReads, PubsubWrites, StoredPubsubItem,
    StoredPubsubNode,
};
use lonewolf_util::arena::{Arena, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{BuildError, Element, rsm};

use super::protocol::{MAX_REPLY_ITEMS, configuration_in, item_in, published_in, retrieved_in};
use super::{
    Access, ConfigChange, ConfigForm, Create, Event, Items, NodeConfig, Profile, Publish, Refusal,
    Retract, Standing, parse_payload, read_access,
};
use crate::detached::{self, EncodeError, Inherited};
use crate::iq::XmlSpace;

/// The most bytes of payloads and ids that one reply holds. The newest item is returned even when it is larger.
const MAX_REPLY_BYTES: usize = 131_072;
/// The arena memory that keeps a reply from taking another item, half of what an arena allows by default.
const MAX_REPLY_MEMORY: usize = 4_194_304;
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
    })
}

pub async fn delete<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let config = stored_config(context, node, transaction).await?;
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
    })
}

/// Returns the wanted items that fit one reply, oldest first, starting from the newest one or from the paging position.
pub async fn retrieve<A: ChunkAllocator, T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    let (stored, config) = read_node(context, request.node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    match read_access(&config, context.standing) {
        Access::Granted => {}
        Access::PresenceRequired => return Err(Refusal::PresenceRequired),
        Access::NotInRosterGroup => return Err(Refusal::NotInRosterGroup),
        Access::Closed => return Err(Refusal::ClosedNode),
    }
    let window = Window::of(request)?;
    let mut page = if request.ids.is_empty() {
        newest(context, request.node, &stored, window, transaction).await?
    } else {
        wanted(context, request, window, transaction).await?
    };
    let items = page.decode_in(response).await?;
    let bounds = page
        .items
        .last()
        .zip(page.items.first())
        .map(|(first, last)| (first.sequence.to_string(), last.sequence.to_string()));
    let truncated = page.left_out && page.items.len() < window.asked;
    let set = (request.paging.is_some() || truncated).then(|| rsm::Reply {
        page: bounds.as_ref().map(|(first, last)| rsm::Page {
            first,
            index: page.first_index(window),
            last,
        }),
        count: Some(page.count),
    });
    retrieved_in(request.node, items.into_iter().rev(), set, response).map_err(reply_refusal)
}

/// The part of a node's items that a request asks for.
#[derive(Clone, Copy)]
struct Window {
    /// Leaves out the items with this sequence number or a later one.
    before: Option<u64>,
    /// How many items the requester wants at most, whatever one reply holds.
    asked: usize,
}

impl Window {
    fn of(request: &Items<'_>) -> Result<Self, Refusal> {
        let paging = request.paging.unwrap_or_default();
        let before = match paging.position {
            rsm::Position::Start | rsm::Position::End => None,
            rsm::Position::Before(uid) => Some(uid.parse().map_err(|_| Refusal::ItemMissing)?),
            rsm::Position::After(_) | rsm::Position::Index(_) => {
                return Err(Refusal::UnsupportedPaging);
            }
        };
        let newest = request.max_items.filter(|_| request.ids.is_empty());
        let asked = [paging.max, newest.map(NonZeroU32::get)]
            .into_iter()
            .flatten()
            .filter_map(|limit| usize::try_from(limit).ok())
            .min()
            .unwrap_or(usize::MAX);
        Ok(Self { before, asked })
    }

    fn limit(self) -> usize {
        self.asked.min(MAX_REPLY_ITEMS)
    }
}

/// The newest of the offered items that fit one reply.
struct Page {
    /// Newest first.
    items: Vec<StoredPubsubItem>,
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
    fn new(window: Window) -> Self {
        Self {
            items: Vec::new(),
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
        self.bytes += reply_bytes(&item);
        self.items.insert(position, item);
        while self.items.len() > self.limit
            || (self.bytes > MAX_REPLY_BYTES && self.items.len() > 1)
        {
            let Some(oldest) = self.items.pop() else {
                return;
            };
            self.bytes -= reply_bytes(&oldest);
            self.cut = Some(oldest.sequence);
            self.left_out = true;
        }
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
}

fn reply_bytes(item: &StoredPubsubItem) -> usize {
    item.id.len() + item.payload.len()
}

async fn newest<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    stored: &StoredPubsubNode,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window);
    page.count = usize::try_from(stored.items).map_err(|_| Refusal::Internal)?;
    let Some(limit) = NonZeroUsize::new(window.limit()) else {
        page.left_out = page.count > 0;
        return Ok(page);
    };
    let found = transaction
        .pubsub_items_before(
            context.service,
            node,
            window.before,
            limit,
            const { NonZeroUsize::new(MAX_REPLY_BYTES).unwrap() },
        )
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
    for item in found.items {
        page.offer(item);
    }
    page.left_out |= !found.complete;
    Ok(page)
}

async fn wanted<T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window);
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
        PubsubError::NodeMissing | PubsubError::SubscriptionLimit => Refusal::Internal,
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
