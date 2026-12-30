// SPDX-License-Identifier: Apache-2.0

use std::num::{NonZeroU32, NonZeroUsize};

use lonewolf_storage::pubsub::{
    NewPubsubItem, PubsubError, PubsubItemIdPage, PubsubPageLimits, PubsubQuota, PubsubReads,
    PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, GlobalChunkAllocator, HandleError};
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{BuildError, Element, ElementRef, NodeRef, escaped_len, rsm};

use super::protocol::{MAX_REPLY_ITEMS, configuration_in, item_in, published_in, retrieved_in};
use super::{
    ConfigChange, ConfigForm, Create, Event, Items, MAX_MARKUP_BYTES, NAMESPACE, NodeConfig,
    Profile, Publish, Refusal, Retract, Standing, parse_payload, read_access,
};
use crate::detached::{self, EncodeError, Inherited, Unreadable};
use crate::discovery::{Identity, info_in, item_in as entry_in, items_with_set_in};
use crate::iq::XmlSpace;

mod edit;
mod subscriptions;

use edit::close;
pub(crate) use edit::{Edit, edit, every_item, item_limit};
pub use subscriptions::{Subscribed, subscribe, unsubscribe};
pub(crate) use subscriptions::{subscribed_resources, subscribers};

/// The most bytes of payloads and ids that one reply holds, as they are written, because another server can refuse a
/// long stanza. The newest item is returned even when it is larger.
const MAX_REPLY_BYTES: usize = 131_072;
/// The arena memory that keeps a reply from taking another item, half of what an arena allows by default.
const MAX_REPLY_MEMORY: usize = 4_194_304;
/// The most bytes of rows that one search for items reads, besides its last row. Rows hold addresses that no reply
/// shows, and a small request can name many large items.
const MAX_READ_BYTES: NonZeroUsize = NonZeroUsize::new(262_144).unwrap();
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
    pub node: String,
    pub payload: Option<Element>,
    pub events: Vec<Event>,
    /// The stored XML of each published item, in the order of `events`.
    pub published: Vec<String>,
    /// Decides who hears of the events: the configuration that a deleted node had, or else the one that is stored now.
    /// `None` when the stored one cannot be read.
    pub config: Option<NodeConfig>,
    /// Set for a deletion, because storage does not have the node anymore.
    pub former: Option<FormerNode>,
}

pub struct FormerNode {
    /// The one that storage gave to the node.
    pub number: u64,
    /// The addresses that had a subscription.
    pub subscribers: Vec<String>,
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
    let config = published_under(context, request, transaction).await?;
    let payload = encode_publication(context, request, publication, response).await?;
    store_publication(
        context,
        request,
        publication,
        (&config, payload),
        transaction,
        response,
    )
    .await
}

/// Publishes like [`publish`], with the payload that [`encode_publication`] returned.
pub(crate) async fn publish_encoded<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Publish<'_, Arena<A>>,
    publication: Publication<'_>,
    payload: String,
    transaction: &mut T,
    response: &mut Arena<A>,
) -> Result<Applied, Refusal> {
    let config = published_under(context, request, transaction).await?;
    store_publication(
        context,
        request,
        publication,
        (&config, payload),
        transaction,
        response,
    )
    .await
}

/// The configuration of the node, which this creates when there is none. Gives a reserved node its access model.
async fn published_under<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Publish<'_, Arena<A>>,
    transaction: &mut T,
) -> Result<NodeConfig, Refusal> {
    require_owner(context)?;
    match read_node(context, request.node, transaction).await? {
        Some((_, config)) if !request.options.is_met_by(&config) => {
            Err(Refusal::PreconditionNotMet)
        }
        Some((stored, config)) => close(context, stored, config, transaction).await,
        None => create_node(context, request.node, &request.options, transaction).await,
    }
}

/// Checks the payload of a publish and returns the XML to store.
pub(crate) async fn encode_publication<A: ChunkAllocator>(
    context: &Context<'_>,
    request: &Publish<'_, Arena<A>>,
    publication: Publication<'_>,
    scratch: &mut Arena<A>,
) -> Result<String, Refusal> {
    let inherited = Inherited {
        lang: request.lang.or(publication.lang),
        space: request.space.or(publication.space),
    };
    let limit = context.profile.item_bytes(request.node);
    encode_payload(&request.payload, inherited, limit, scratch).await
}

async fn store_publication<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Publish<'_, Arena<A>>,
    publication: Publication<'_>,
    (config, payload): (&NodeConfig, String),
    transaction: &mut T,
    response: &mut Arena<A>,
) -> Result<Applied, Refusal> {
    let generated;
    let id = match request.item {
        Some(id) => id,
        None => {
            generated = unused_id(context, request.node, random_id, transaction).await?;
            &generated
        }
    };
    let item = NewPubsubItem {
        id,
        publisher: publication.publisher,
        published_at: publication.published_at,
        payload: &payload,
    };
    let events = put_item(context, request.node, config, item, transaction).await?;
    let reply = published_in(request.node, id, response).map_err(reply_refusal)?;
    Ok(Applied {
        node: request.node.into(),
        payload: Some(reply),
        events,
        published: vec![payload],
        config: Some(config.clone()),
        former: None,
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
        node: request.node.into(),
        payload: None,
        events: vec![Event::Retracted {
            node: request.node.into(),
            items: vec![request.item.into()],
            notify: request.notify,
        }],
        published: Vec::new(),
        config: stored_config(context, request.node, transaction).await?,
        former: None,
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
        node: request.node.into(),
        payload: None,
        events: Vec::new(),
        published: Vec::new(),
        config: Some(config),
        former: None,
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
        .form_in(context.profile.access_models_of(node), response)
        .and_then(|form| configuration_in(Some(node), form, response))
        .map_err(reply_refusal)
}

pub fn default_configuration<A: ChunkAllocator>(
    context: &Context<'_>,
    response: &mut Arena<A>,
) -> Result<Element, Refusal> {
    require_owner(context)?;
    let profile = context.profile;
    profile
        .defaults
        .form_in(profile.access_models, response)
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
        node: node.into(),
        payload: None,
        events,
        published: Vec::new(),
        config: Some(config),
        former: None,
    })
}

pub async fn delete<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let stored = stored_node(context, node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    let former = FormerNode {
        number: stored.number,
        subscribers: subscribers(context.service, node, &context.profile.quota, transaction)
            .await?,
    };
    transaction
        .delete_pubsub_node(context.service, node)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_node_write"))?;
    Ok(Applied {
        node: node.into(),
        payload: None,
        events: vec![Event::Deleted { node: node.into() }],
        published: Vec::new(),
        config: context.profile.stored_config(&stored),
        former: Some(former),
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
        node: node.into(),
        payload: None,
        events: vec![Event::Purged { node: node.into() }],
        published: Vec::new(),
        config: context.profile.stored_config(&stored),
        former: None,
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
    let window = Window::of_items(request)?;
    let mut page = asked(context, request, &stored, window, transaction).await?;
    page.reply_in(request.node, window, None, response).await
}

/// Retrieves like [`retrieve`] for the owner, but the item `newest` has the payload that `show` builds. It must be the
/// newest one of the node. A node without items, or no node, counts as one that holds only this item.
///
/// Calls `show` only when the reply holds the item.
pub(crate) async fn retrieve_showing<A: ChunkAllocator, T: PubsubReads, E: From<Refusal>>(
    context: &Context<'_>,
    request: &Items<'_>,
    newest: &StoredPubsubItem,
    show: impl AsyncFnOnce(&mut Arena<A>) -> Result<Element, E>,
    transaction: &T,
    response: &mut Arena<A>,
) -> Result<Element, E> {
    require_owner(context)?;
    let window = Window::of_items(request)?;
    let mut page = match read_node(context, request.node, transaction).await? {
        Some((stored, _)) if stored.items > 0 => {
            asked(context, request, &stored, window, transaction).await?
        }
        _ => {
            let mut page = Page::new(window, ITEM_MARKUP);
            page.count = Some(1);
            if window.holds(newest) {
                page.offer(newest.clone());
            }
            page
        }
    };
    let is_newest = |item: &StoredPubsubItem| item.sequence == newest.sequence;
    let shown = if page.items.first().is_some_and(is_newest) {
        Some(show(response).await?)
    } else {
        None
    };
    Ok(page.reply_in(request.node, window, shown, response).await?)
}

async fn asked<T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    stored: &StoredPubsubNode,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    if request.ids.is_empty() {
        newest(context, request.node, stored, window, transaction).await
    } else {
        wanted(context, request, window, transaction).await
    }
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
    fn of_items(request: &Items<'_>) -> Result<Self, Refusal> {
        let max_items = request.max_items.filter(|_| request.ids.is_empty());
        Self::of(request.paging, max_items)
    }

    fn holds(self, item: &StoredPubsubItem) -> bool {
        self.before.is_none_or(|before| item.sequence < before)
    }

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
    /// The items on every page together, when it is known.
    count: Option<usize>,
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
            count: None,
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

    async fn reply_in<A: ChunkAllocator>(
        &mut self,
        node: &str,
        window: Window,
        shown: Option<Element>,
        response: &mut Arena<A>,
    ) -> Result<Element, Refusal> {
        let items = self.decode_in(shown, response).await?;
        let set = self.set_in(window, response).map_err(reply_refusal)?;
        retrieved_in(node, items.into_iter().rev(), set, response).map_err(reply_refusal)
    }

    /// Decodes the items and drops the oldest ones when their elements take too much memory. The newest one has the
    /// payload `shown` if there is one.
    async fn decode_in<A: ChunkAllocator>(
        &mut self,
        mut shown: Option<Element>,
        response: &mut Arena<A>,
    ) -> Result<Vec<Element>, Refusal> {
        let mut decoded = Vec::with_capacity(self.items.len());
        for item in &self.items {
            if let Some(payload) = shown.take() {
                decoded.push(item_in(&item.id, payload, response).map_err(reply_refusal)?);
                continue;
            }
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
        match window.before {
            Some(_) => None,
            None => self.count?.checked_sub(self.items.len()),
        }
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
            count: self.count,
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
    page.count = Some(usize::try_from(stored.items).map_err(|_| Refusal::Internal)?);
    let Some(items) = NonZeroUsize::new(window.limit()) else {
        page.left_out = stored.items > 0;
        return Ok(page);
    };
    let limits = PubsubPageLimits {
        items,
        payload_bytes: const { NonZeroUsize::new(MAX_REPLY_BYTES).unwrap() },
        row_bytes: MAX_READ_BYTES,
    };
    let found = transaction
        .pubsub_items_before(context.service, node, window.before, limits)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
    for item in found.items {
        page.offer(item);
    }
    page.left_out |= !found.complete;
    Ok(page)
}

/// Like [`newest`], but finds only the ids.
async fn newest_ids<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    stored: &StoredPubsubNode,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window, ENTRY_MARKUP + escaped_len(context.service, true));
    page.count = Some(usize::try_from(stored.items).map_err(|_| Refusal::Internal)?);
    let Some(limit) = NonZeroUsize::new(window.limit()) else {
        page.left_out = stored.items > 0;
        return Ok(page);
    };
    let found = index(context, node, window.before, limit, transaction).await?;
    for (sequence, id) in found.items {
        page.offer(StoredPubsubItem {
            sequence,
            id,
            publisher: String::new(),
            published_at: 0,
            payload: String::new(),
        });
    }
    page.left_out |= !found.complete;
    Ok(page)
}

/// Finds the items that a request names.
///
/// The position of an item is known only after its whole row is read. So when the named rows take too much, the newest
/// ones are found through the index instead.
async fn wanted<T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let mut page = Page::new(window, ITEM_MARKUP);
    let mut count = 0;
    let mut read = 0;
    for id in &request.ids {
        if read > MAX_READ_BYTES.get() {
            return newest_wanted(context, request, window, transaction).await;
        }
        let Some(item) = named(context, request.node, id, transaction).await? else {
            continue;
        };
        read += row_len(context, request.node, &item);
        count += 1;
        if window.holds(&item) {
            page.offer(item);
        }
    }
    page.count = Some(count);
    Ok(page)
}

async fn newest_wanted<T: PubsubReads>(
    context: &Context<'_>,
    request: &Items<'_>,
    window: Window,
    transaction: &T,
) -> Result<Page, Refusal> {
    let is_named = |id: &str| request.ids.binary_search(&id).is_ok();
    let mut page = Page::new(window, ITEM_MARKUP);
    let mut found = index(context, request.node, None, NonZeroUsize::MAX, transaction).await?;
    if found.complete {
        page.count = Some(found.items.iter().filter(|(_, id)| is_named(id)).count());
    } else if window.before.is_some() {
        found = index(
            context,
            request.node,
            window.before,
            NonZeroUsize::MAX,
            transaction,
        )
        .await?;
    }
    let mut read = 0;
    let mut is_empty = true;
    for (_, id) in found.items.iter().filter(|(sequence, id)| {
        window.before.is_none_or(|before| *sequence < before) && is_named(id)
    }) {
        is_empty = false;
        if page.cut.is_some() || read > MAX_READ_BYTES.get() {
            page.left_out = true;
            break;
        }
        let item = named(context, request.node, id, transaction)
            .await?
            .ok_or(Refusal::Internal)?;
        read += row_len(context, request.node, &item);
        page.offer(item);
    }
    if !found.complete {
        // An empty page would tell that no older item is left.
        if is_empty {
            return Err(Refusal::NamedTooLarge);
        }
        page.left_out = true;
    }
    Ok(page)
}

async fn named<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    id: &str,
    transaction: &T,
) -> Result<Option<StoredPubsubItem>, Refusal> {
    transaction
        .pubsub_item(context.service, node, id)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))
}

async fn index<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    before: Option<u64>,
    limit: NonZeroUsize,
    transaction: &T,
) -> Result<PubsubItemIdPage, Refusal> {
    transaction
        .pubsub_item_ids_before(context.service, node, before, limit, MAX_READ_BYTES)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))
}

fn row_len(context: &Context<'_>, node: &str, item: &StoredPubsubItem) -> usize {
    context.service.len() + node.len() + item.id.len() + item.publisher.len() + item.payload.len()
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
        .and_then(|stored| context.profile.stored_config(&stored)))
}

async fn read_node<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Option<(StoredPubsubNode, NodeConfig)>, Refusal> {
    let Some(stored) = stored_node(context, node, transaction).await? else {
        return Ok(None);
    };
    let config = context
        .profile
        .stored_config(&stored)
        .ok_or(Refusal::corrupt("pubsub_node_decode"))?;
    Ok(Some((stored, config)))
}

/// Creates a node with its default configuration and `change` over it.
async fn create_node<T: PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    change: &ConfigChange,
    transaction: &mut T,
) -> Result<NodeConfig, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    let mut config = profile.defaults_of(node).clone();
    change.apply(&mut config);
    transaction
        .create_pubsub_node(service, node, &config.encode(), profile.quota)
        .await
        .map_err(|error| refusal(error, &profile.quota, "pubsub_node_write"))?;
    Ok(config)
}

/// Checks a payload and returns the XML to store, which keeps the language and the space directive around it.
pub(crate) async fn encode_payload<A: ChunkAllocator>(
    payload: &ElementRef<'_, Arena<A>>,
    inherited: Inherited<'_>,
    limit: usize,
    scratch: &mut Arena<A>,
) -> Result<String, Refusal> {
    let dense = text_len(payload)? + MAX_MARKUP_BYTES;
    detached::encode(
        payload,
        inherited,
        limit.min(dense),
        NonZeroUsize::new(limit.min(dense)),
        scratch,
        None,
        |root| root.name() == payload.name() && root.namespace() == payload.namespace(),
    )
    .await
    .map_err(|error| match error {
        EncodeError::TooLarge { .. } if dense < limit => Refusal::PayloadTooComplex,
        error => encode_refusal(error),
    })
}

/// The bytes of all text in the element, without what escapes add.
fn text_len<R: ArenaRead>(element: &ElementRef<'_, R>) -> Result<usize, HandleError> {
    element.children()?.try_fold(0, |bytes, node| {
        Ok(bytes
            + match node? {
                NodeRef::Element(child) => text_len(&child)?,
                NodeRef::Text(text) => text.len(),
            })
    })
}

/// Stores an item with an encoded payload and returns what changed.
async fn put_item<T: PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    config: &NodeConfig,
    item: NewPubsubItem<'_>,
    transaction: &mut T,
) -> Result<Vec<Event>, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    let mut events = vec![Event::Published {
        node: node.into(),
        item: item.id.into(),
        publisher: item.publisher.into(),
        published_at: item.published_at,
    }];
    let put = transaction
        .put_pubsub_item(
            service,
            node,
            item,
            count(config.item_limit(profile.max_items)),
            profile.quota,
        )
        .await
        .map_err(|error| refusal(error, &profile.quota, "pubsub_item_write"))?;
    events.extend(evicted(node, put.evicted));
    Ok(events)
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
        .map_err(|error| unreadable(error, "pubsub_item_decode"))
}

pub(crate) fn unreadable(error: Unreadable, operation: &'static str) -> Refusal {
    match error {
        Unreadable::Corrupt => Refusal::corrupt(operation),
        Unreadable::Overloaded => Refusal::Overloaded,
    }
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

pub(crate) fn build_refusal(error: BuildError, exceeded: Refusal) -> Refusal {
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
