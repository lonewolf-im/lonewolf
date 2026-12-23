// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::delivery::{Failure, FailureKind};
use lonewolf_extension::presence::PresenceRequestType;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::{RosterError, RosterJid, RosterReads, SubscriptionState};
use lonewolf_storage::{RedbRead, Storage, StorageErrorKind};
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::PresenceType;

use super::{Context, IngressFailure, apply_subscription_receipt};
use crate::component::metrics::DropReason;
use crate::delivery::{report_failure, report_handler_failure, storage_failure};
use crate::router::{Destination, RoutedStanza};
use crate::stages::ingress::{
    peer::{PeerReply, presence as peer_presence},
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
        let fresh = match admission.read() {
            Some(_) => None,
            None => begin_read(context, &account).await,
        };
        let transaction = admission.read().or(fresh.as_ref());
        let accepted = match transaction {
            Some(transaction) => handler
                .accepts_presence(&account, sender, transaction)
                .await
                .map_err(|error| report_handler_failure(&error, &account))
                .ok(),
            None => None,
        };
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
        let subscribed = observed.is_some()
            && accepted == Some(true)
            && match transaction {
                Some(transaction) => subscribed_to(transaction, &account, sender).await,
                None => false,
            };
        observed = observed.filter(|_| subscribed);
    } else {
        observed = None;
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

/// Returns none after it reports the failure.
async fn begin_read<A: ChunkAllocator + Clone>(
    context: &Context<A>,
    account: &AccountKey,
) -> Option<RedbRead> {
    context
        .storage
        .begin_read()
        .await
        .map_err(|error| {
            report_failure(
                storage_failure(error, "presence_filter_begin_read"),
                account,
            );
        })
        .ok()
}

/// A contact whose roster item cannot be read counts as not subscribed to.
async fn subscribed_to(transaction: &RedbRead, account: &AccountKey, contact: JidRef<'_>) -> bool {
    match transaction
        .roster_subscription(account, &RosterJid::from(contact))
        .await
    {
        Ok(subscription) => subscription.is_some_and(|subscription| {
            matches!(
                subscription.state,
                SubscriptionState::To | SubscriptionState::Both
            )
        }),
        Err(error) => {
            let kind = match error {
                RosterError::Storage(error) => error.kind(),
                _ => StorageErrorKind::Other,
            };
            report_failure(
                Failure {
                    kind: FailureKind::Storage(kind),
                    operation: "observed_presence_roster_read",
                },
                account,
            );
            false
        }
    }
}
