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

pub(crate) struct Edited {
    pub(crate) applied: Applied,
    /// The storage limit that kept the rest of the items out.
    pub(crate) stopped_by: Option<Refusal>,
}

/// Removes items, then publishes others in their order until one exceeds a storage limit.
///
/// Before that, gives a reserved node its access model. Creates a missing node only when there is an item to publish.
pub(crate) async fn edit<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    edit: Edit<'_>,
    transaction: &mut T,
) -> Result<Edited, Refusal> {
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
        former_subscribers: Vec::new(),
    };
    let config = match read_node(context, node, transaction).await? {
        Some((stored, config)) => close(context, stored, config, transaction).await?,
        None if published.is_empty() => {
            return Ok(Edited {
                applied,
                stopped_by: None,
            });
        }
        None => match create_node(context, node, &ConfigChange::default(), transaction).await {
            Ok(config) => config,
            Err(refusal) => return stopped(applied, refusal),
        },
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
        match put_item(context, node, config, item, transaction).await {
            Ok(events) => applied.events.extend(events),
            Err(refusal) => return stopped(applied, refusal),
        }
        applied.published.push(payload);
    }
    Ok(Edited {
        applied,
        stopped_by: None,
    })
}

fn stopped(applied: Applied, refusal: Refusal) -> Result<Edited, Refusal> {
    match refusal {
        Refusal::NodeLimit { .. } | Refusal::ByteLimit { .. } | Refusal::TooLong => Ok(Edited {
            applied,
            stopped_by: Some(refusal),
        }),
        refusal => Err(refusal),
    }
}

/// Stores the access model of a reserved node, when the node exists with another one.
pub(crate) async fn close_node<T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    node: &str,
    transaction: &mut T,
) -> Result<(), Refusal> {
    if let Some((stored, config)) = read_node(context, node, transaction).await? {
        close(context, stored, config, transaction).await?;
    }
    Ok(())
}

/// Stores the access model of a reserved node when its record has another one, and keeps the rest of the record.
async fn close<T: PubsubWrites>(
    context: &Context<'_>,
    stored: StoredPubsubNode,
    config: NodeConfig,
    transaction: &mut T,
) -> Result<NodeConfig, Refusal> {
    let Context {
        service, profile, ..
    } = *context;
    if NodeConfig::decode(&stored.record).is_some_and(|old| old.access == config.access) {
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

/// The ids of all items, newest first.
pub(crate) async fn every_item_id<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    transaction: &T,
) -> Result<Vec<String>, Refusal> {
    let found = transaction
        .pubsub_item_ids_before(context.service, node, None, NO_LIMIT, NO_LIMIT)
        .await
        .map_err(|error| refusal(error, &context.profile.quota, "pubsub_item_read"))?;
    if !found.complete {
        return Err(Refusal::Internal);
    }
    Ok(found.items.into_iter().map(|(_, id)| id).collect())
}
