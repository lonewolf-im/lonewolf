// SPDX-License-Identifier: Apache-2.0

//! Changes several items of one node together, which no request of a client can do.

use lonewolf_storage::pubsub::{
    PubsubPageLimits, PubsubQuota, PubsubReads, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};

use super::*;

const NO_LIMIT: NonZeroUsize = NonZeroUsize::MAX;

pub(crate) struct Edit<'a> {
    pub(crate) node: &'a str,
    pub(crate) removed: Vec<&'a str>,
    /// The id and the encoded payload of each new or changed item, which must fit the item limit of the node once the
    /// others are removed.
    pub(crate) published: Vec<(&'a str, String)>,
    pub(crate) publisher: &'a str,
    /// Seconds since the Unix epoch.
    pub(crate) published_at: i64,
}

/// Removes items, then publishes others in their order. Drop the transaction when this fails.
///
/// Before that, gives a reserved node its access model. Creates a missing node only when there is an item to publish.
pub(crate) async fn edit<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    edit: Edit<'_>,
    transaction: &mut T,
) -> Result<Applied, Refusal> {
    require_owner(context)?;
    let Edit {
        node,
        removed,
        published,
        publisher,
        published_at,
    } = edit;
    let mut applied = Applied {
        node: node.into(),
        payload: None,
        events: Vec::new(),
        published: Vec::new(),
        config: None,
        former: None,
    };
    let config = match read_node(context, node, transaction).await? {
        Some((stored, config)) => close(context, stored, config, transaction).await?,
        None if published.is_empty() => return Ok(applied),
        None => create_node(context, node, &ConfigChange::default(), transaction).await?,
    };
    let mut items = Vec::with_capacity(removed.len());
    for item in removed {
        if transaction
            .remove_pubsub_item(context.service, node, item)
            .await
            .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_write"))?
        {
            items.push(item.into());
        }
    }
    if !items.is_empty() {
        applied.events.push(Event::Retracted {
            node: node.into(),
            items,
            notify: true,
        });
    }
    let config = &*applied.config.insert(config);
    for (id, payload) in published {
        let item = NewPubsubItem {
            id,
            publisher,
            published_at,
            payload: &payload,
        };
        let events = put_item(context, node, config, item, transaction).await?;
        applied.events.extend(events);
        applied.published.push(payload);
    }
    Ok(applied)
}

/// Stores the access model of a reserved node when its record has another one, and keeps the rest of the record.
pub(super) async fn close<T: PubsubWrites>(
    context: &Context<'_>,
    stored: StoredPubsubNode,
    config: NodeConfig,
    transaction: &mut T,
) -> Result<NodeConfig, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    if profile.reserved(&stored.node).is_none()
        || NodeConfig::decode(&stored.record).is_some_and(|old| old.access == config.access)
    {
        return Ok(config);
    }
    // An account without a byte left must be able to close its node too.
    let quota = PubsubQuota {
        max_bytes: NO_LIMIT,
        ..profile.quota
    };
    transaction
        .update_pubsub_node(service, &stored.node, &config.encode(), NO_LIMIT, quota)
        .await
        .map_err(|error| refusal(error, &quota, "pubsub_node_write"))?;
    Ok(config)
}

/// How many items the node keeps, or will keep once it exists.
pub(crate) async fn item_limit<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<usize, Refusal> {
    let profile = context.profile;
    let limit = match read_node(context, node, transaction).await? {
        Some((_, config)) => config.item_limit(profile.max_items),
        None => profile.defaults_of(node).item_limit(profile.max_items),
    };
    Ok(count(limit).get())
}

/// Every item of the node, oldest first. Fails instead of returning only some of them.
pub(crate) async fn every_item<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Vec<StoredPubsubItem>, Refusal> {
    let limits = PubsubPageLimits {
        items: NO_LIMIT,
        payload_bytes: NO_LIMIT,
        row_bytes: NO_LIMIT,
    };
    let found = transaction
        .pubsub_items_before(context.service, node, None, limits)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
    if !found.complete {
        return Err(Refusal::Internal);
    }
    let mut items = found.items;
    items.reverse();
    Ok(items)
}
