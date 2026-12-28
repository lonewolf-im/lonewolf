// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use lonewolf_storage::pubsub::{PubsubError, PubsubQuota, PubsubReads, PubsubWrites};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidError, JidRef};
use lonewolf_xmpp::stanza::Element;

use super::{read_node, refusal, reply_refusal, stored_node};
use crate::pubsub::protocol::subscribed_in;
use crate::pubsub::{Context, Refusal, Standing, Subscription, read_access};

/// How many addresses of one requester can have a subscription to a node. One more replaces the oldest.
const MAX_SUBSCRIPTIONS_PER_SUBSCRIBER: usize = 4;

pub struct Subscribed {
    pub payload: Element,
    /// The full JID that had no subscription before and is owed the last item.
    pub newcomer: Option<String>,
}

/// Subscribes an address of the requester. Only the owner and its contacts can subscribe, because each subscription
/// is stored and makes the service send messages.
///
/// Drop the transaction when this fails, because an older subscription can be missing from it.
pub async fn subscribe<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Subscription<'_>,
    requester: JidRef<'_>,
    transaction: &mut T,
    response: &mut Arena<A>,
) -> Result<Subscribed, Refusal> {
    let Context { service, .. } = *context;
    let (_, config) = read_node(context, request.node, transaction)
        .await?
        .ok_or(Refusal::NodeMissing)?;
    if matches!(context.standing, Standing::Other) {
        return Err(Refusal::PresenceRequired);
    }
    let jid = own_address(request.jid, requester, response)?.ok_or(Refusal::InvalidJid)?;
    read_access(&config, context.standing).granted()?;
    let payload = subscribed_in(request.node, &jid, response).map_err(reply_refusal)?;
    let known = transaction
        .pubsub_subscription(service, request.node, &jid)
        .await
        .map_err(|error| read_refusal(context, error))?
        .is_some();
    if known {
        return Ok(Subscribed {
            payload,
            newcomer: None,
        });
    }
    let mut held = held_by(context, request.node, requester, transaction).await?;
    let number = next_number(held.last().map(|(_, number)| *number))?;
    held.truncate((held.len() + 1).saturating_sub(MAX_SUBSCRIPTIONS_PER_SUBSCRIBER));
    for (oldest, _) in held {
        transaction
            .remove_pubsub_subscription(service, request.node, &oldest)
            .await
            .map_err(|error| write_refusal(context, error))?;
    }
    transaction
        .put_pubsub_subscription(
            service,
            request.node,
            &jid,
            &number.to_be_bytes(),
            quota(context),
        )
        .await
        .map_err(|error| write_refusal(context, error))?;
    Ok(Subscribed {
        payload,
        newcomer: jid.contains('/').then_some(jid),
    })
}

/// Ends the subscription of an address of the requester, whether or not it may still read the node.
pub async fn unsubscribe<A: ChunkAllocator, T: PubsubReads + PubsubWrites>(
    context: &Context<'_>,
    request: &Subscription<'_>,
    requester: JidRef<'_>,
    transaction: &mut T,
    scratch: &mut Arena<A>,
) -> Result<(), Refusal> {
    if stored_node(context, request.node, transaction)
        .await?
        .is_none()
    {
        return Err(Refusal::NodeMissing);
    }
    let jid = own_address(request.jid, requester, scratch)?.ok_or(Refusal::Forbidden)?;
    let removed = transaction
        .remove_pubsub_subscription(context.service, request.node, &jid)
        .await
        .map_err(|error| write_refusal(context, error))?;
    if removed {
        Ok(())
    } else {
        Err(Refusal::NotSubscribed)
    }
}

/// A number above `latest`. The lower half is random, so that no later subscription of an address looks like an earlier
/// one that ended.
fn next_number(latest: Option<u64>) -> Result<u64, Refusal> {
    let mut random = [0; size_of::<u32>()];
    getrandom::fill(&mut random).map_err(|_| Refusal::Internal)?;
    let place = latest.map_or(0, |latest| (latest >> u32::BITS).saturating_add(1));
    Ok(place << u32::BITS | u64::from(u32::from_be_bytes(random)))
}

/// The number that a subscription is stored with. A value that is no number counts as the oldest.
pub(crate) fn subscription_number(value: Vec<u8>) -> u64 {
    value.try_into().map_or(0, u64::from_be_bytes)
}

/// The addresses that have a stored subscription to the node, with its number.
pub(crate) async fn subscribers<T: PubsubReads>(
    service: &str,
    node: &str,
    quota: &PubsubQuota,
    transaction: &T,
) -> Result<Vec<(String, u64)>, Refusal> {
    let rows = transaction
        .pubsub_subscriptions_after(service, node, None, quota.max_subscriptions)
        .await
        .map_err(|error| refusal(error, quota, "pubsub_subscription_read"))?;
    let numbered = |(jid, value)| (jid, subscription_number(value));
    Ok(rows.into_iter().map(numbered).collect())
}

/// The normalized form of an address with the bare JID of the requester.
fn own_address<A: ChunkAllocator>(
    address: &str,
    requester: JidRef<'_>,
    scratch: &mut Arena<A>,
) -> Result<Option<String>, Refusal> {
    let jid = match Jid::parse_in(address, scratch) {
        Ok(jid) => jid.resolve(scratch)?,
        Err(JidError::AllocationFailed(_)) => return Err(Refusal::Overloaded),
        Err(_) => return Ok(None),
    };
    Ok((jid.bare().as_str() == requester.bare().as_str()).then(|| jid.as_str().to_owned()))
}

/// The subscriptions of the requester with their numbers, oldest first.
async fn held_by<T: PubsubReads>(
    context: &Context<'_>,
    node: &str,
    requester: JidRef<'_>,
    transaction: &T,
) -> Result<Vec<(String, u64)>, Refusal> {
    let bare = requester.bare();
    let bare = bare.as_str();
    let own = transaction
        .pubsub_subscription(context.service, node, bare)
        .await
        .map_err(|error| read_refusal(context, error))?
        .map(|value| (bare.to_owned(), value));
    let prefix = format!("{bare}/");
    let resources = transaction
        .pubsub_subscriptions_after(
            context.service,
            node,
            Some(&prefix),
            const { NonZeroUsize::new(MAX_SUBSCRIPTIONS_PER_SUBSCRIBER).unwrap() },
        )
        .await
        .map_err(|error| read_refusal(context, error))?;
    let mut held: Vec<_> = own
        .into_iter()
        .chain(
            resources
                .into_iter()
                .take_while(|(jid, _)| jid.starts_with(&prefix)),
        )
        .map(|(jid, value)| (jid, subscription_number(value)))
        .collect();
    held.sort_unstable_by_key(|(_, number)| *number);
    Ok(held)
}

/// Others choose how many subscriptions they add, so these leave half of the bytes to the owner.
fn quota(context: &Context<'_>) -> PubsubQuota {
    let quota = context.profile.quota;
    match context.standing {
        Standing::Owner => quota,
        Standing::Contact { .. } | Standing::Other => PubsubQuota {
            max_bytes: NonZeroUsize::new(quota.max_bytes.get() / 2).unwrap_or(NonZeroUsize::MIN),
            ..quota
        },
    }
}

fn read_refusal(context: &Context<'_>, error: PubsubError) -> Refusal {
    refusal(error, &context.profile.quota, "pubsub_subscription_read")
}

fn write_refusal(context: &Context<'_>, error: PubsubError) -> Refusal {
    match (error, context.standing) {
        // How much the owner stores is not for others to know.
        (PubsubError::ByteLimit, Standing::Contact { .. } | Standing::Other) => {
            Refusal::TooManySubscriptions
        }
        (error, _) => refusal(error, &context.profile.quota, "pubsub_subscription_write"),
    }
}
