// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::presence::{PresenceHandler, PresenceRequestType};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbStorage, Storage};
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::PresenceType;

use super::{Context, IngressFailure, apply_subscription_receipt};
use crate::component::metrics::DropReason;
use crate::delivery::{report_failure, report_handler_failure, storage_failure};
use crate::router::{Destination, RoutedStanza};
use crate::stages::ingress::{
    peer::{
        PeerReply,
        presence::{self as peer_presence, PresenceAdmission},
    },
    presence::{SubscriptionIngress, receive_subscription},
};
use crate::stages::{Stage, observe};

#[cfg(test)]
mod tests;

pub(super) async fn handle<A: ChunkAllocator + Clone + 'static>(
    context: &Context<A>,
    domain: &str,
    stage: &Stage<'_, A>,
    routed: RoutedStanza<A>,
    kind: PresenceType,
) -> Result<(), IngressFailure> {
    let view = routed.resolve().map_err(|_| IngressFailure)?;
    let target = view
        .to()
        .map_err(|_| IngressFailure)?
        .ok_or(IngressFailure)?;
    let destination = context.router.destination(target);
    match destination {
        Destination::Remote => {
            if kind == PresenceType::Error {
                let _ = context.router.route_remote(routed);
            } else {
                let _ = context.router.route_remote_or_bounce(routed);
            }
            return Ok(());
        }
        Destination::Account | Destination::Resource => {}
        Destination::Server | Destination::ServerResource | Destination::Service => return Ok(()),
    }
    let subscription = PresenceRequestType::from_subscription_stanza(kind);
    if let Some(kind) = subscription
        && context
            .router
            .presence_handlers(target.domainpart())
            .and_then(|handlers| handlers.find(kind))
            .is_some()
    {
        let receipt =
            receive_subscription(stage, routed, kind, SubscriptionIngress::Component).await?;
        apply_subscription_receipt(context, domain, receipt);
        return Ok(());
    }
    let account = AccountKey::try_from(target.bare()).map_err(|_| IngressFailure)?;
    if kind == PresenceType::Probe {
        if let Some(replies) = peer_presence::probe(stage, account, &routed).await? {
            let peer = PeerReply::Component {
                registry: &context.registry,
                domain,
                connection_id: &context.connection_id,
            };
            for reply in replies {
                peer.send(reply.stanza);
            }
        }
        return Ok(());
    }
    let Some(admission) = peer_presence::admit(stage, &account, &view, kind).await? else {
        return Ok(());
    };
    let mut observed = observe::observed_presence_kind(&context.router, &account, kind);
    let filtered = kind == PresenceType::Available && destination == Destination::Account;
    if (filtered || observed.is_some())
        && let Some(handler) = context
            .router
            .presence_handlers(account.domain())
            .and_then(|handlers| handlers.find(PresenceRequestType::Available))
    {
        let sender = view
            .from()
            .map_err(|_| IngressFailure)?
            .ok_or(IngressFailure)?
            .bare();
        let accepted = accepts(context, handler, &account, sender, &admission).await;
        if filtered && accepted != Some(true) {
            if accepted.is_some() {
                context
                    .registry
                    .metrics()
                    .dropped(DropReason::PresenceNotSubscribed, 1);
                tracing::debug!(
                    outcome = "not_subscribed",
                    account_jid = ?account.as_str(),
                    contact_jid = ?sender.as_str(),
                    "component presence dropped"
                );
            }
            return Ok(());
        }
        observed = observed.filter(|_| accepted == Some(true));
    }
    let observed = observed.map(|kind| (kind, routed.clone()));
    admission
        .deliver(kind, async {
            if subscription.is_some() {
                context.router.route_subscription_presence(routed).await
            } else {
                peer_presence::route(&context.router, routed, destination, kind).await
            }
        })
        .await?;
    if let Some((kind, stanza)) = &observed {
        observe::contact_presence(stage, &account, *kind, stanza).await;
    }
    Ok(())
}

/// Returns none after it reports a failed check.
async fn accepts<A: ChunkAllocator + Clone>(
    context: &Context<A>,
    handler: &dyn PresenceHandler<A, RedbStorage>,
    account: &AccountKey,
    sender: JidRef<'_>,
    admission: &PresenceAdmission,
) -> Option<bool> {
    let fresh;
    let transaction = if let Some(transaction) = admission.read() {
        transaction
    } else {
        fresh = match context.storage.begin_read().await {
            Ok(transaction) => transaction,
            Err(error) => {
                report_failure(
                    storage_failure(error, "presence_filter_begin_read"),
                    account,
                );
                return None;
            }
        };
        &fresh
    };
    handler
        .accepts_presence(account, sender, transaction)
        .await
        .map_err(|error| report_handler_failure(&error, account))
        .ok()
}
