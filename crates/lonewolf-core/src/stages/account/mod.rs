// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::policy::Verdict;
use lonewolf_extension::service::Sent;
use lonewolf_storage::RedbRead;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{MessageType, StanzaRef, StanzaType};

use super::ingress::checks::{self, Snapshot};
use super::message::{self, DeliveryAdmission, MissingRecipientPolicy, Refusal};
use super::policy::Selection;
use super::service::sent_for_error;
use super::{Stage, StageFailure};
use crate::order::Ticket;
use crate::router::{Destination, RoutedStanza, RouterError, RouterHandle};

/// Returns the account whose bare JID is `from`.
pub(crate) fn sending_account<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    from: JidRef<'_>,
) -> Option<AccountKey> {
    (router.destination(from) == Destination::Account)
        .then(|| AccountKey::try_from(from).ok())
        .flatten()
}

pub(crate) enum Admission {
    /// Hold the ticket until the stanza is routed, so that a later block takes effect after it.
    Allowed(Option<Ticket>),
    Refused(Sent),
}

/// `before` is the snapshot that the sending handle carries, if it has one.
pub(crate) async fn admit<A: ChunkAllocator + Clone, R: ArenaRead>(
    stage: &Stage<'_, A>,
    before: Option<&RedbRead>,
    account: &AccountKey,
    view: &StanzaRef<'_, R>,
) -> Result<Admission, StageFailure> {
    let to = view.to()?.ok_or(StageFailure)?;
    let parties = checks::parties_for(stage.router, Some(account), to, view.kind())?;
    let recipient = parties.recipient.as_ref();
    let ordered =
        checks::fix_explicit_snapshot(stage.router, stage.storage, Some(account), recipient)
            .await?;
    // This stanza does not wait for its turn, so without the lost rules it could still reach an open session.
    if before.is_none()
        && ordered
            .as_ref()
            .is_some_and(|(_, ticket)| ticket.met_deletion())
    {
        return Ok(Admission::Refused(Sent::Filtered));
    }
    let snapshot = ordered
        .as_ref()
        .map_or(Snapshot::Fresh, |(read, _)| Snapshot::Ordered(read));
    let mut evaluated = checks::check_from_flagged(
        stage.router,
        stage.storage,
        Some(account),
        recipient,
        view,
        None,
        snapshot,
    )
    .await?;
    // Current storage has lost the rules of a deleted account, and the snapshot misses the recipient's newer ones.
    if evaluated.verdict == Verdict::Allow
        && let Some(before) = before
    {
        evaluated = checks::check_selected_flagged(
            (stage.router, stage.storage),
            Some(account),
            recipient,
            view,
            None,
            Snapshot::Ordered(before),
            Selection::Explicit,
        )
        .await?;
    }
    if evaluated.verdict != Verdict::Allow {
        return Ok(Admission::Refused(if evaluated.failed {
            Sent::Failed
        } else {
            Sent::Filtered
        }));
    }
    // The caller can hold an earlier ticket for the same accounts, so waiting for this turn could deadlock.
    Ok(Admission::Allowed(ordered.map(|(_, ticket)| ticket)))
}

pub(crate) async fn send_headline<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    before: Option<&RedbRead>,
    components: bool,
    stanza: RoutedStanza<A>,
) -> Sent {
    let account = stanza.resolve().ok().and_then(|view| {
        let from = view.from().ok().flatten()?;
        (view.stanza_type() == StanzaType::Message(MessageType::Headline))
            .then(|| sending_account(stage.router, from))
            .flatten()
    });
    let Some(account) = account else {
        tracing::debug!(outcome = "invalid", "account headline rejected");
        return Sent::Failed;
    };
    let sent = route_headline(stage, before, components, &account, stanza)
        .await
        .unwrap_or(Sent::Failed);
    tracing::debug!(
        account_jid = ?account.as_str(),
        outcome = ?sent,
        "account headline handled"
    );
    sent
}

async fn route_headline<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    before: Option<&RedbRead>,
    components: bool,
    account: &AccountKey,
    stanza: RoutedStanza<A>,
) -> Result<Sent, StageFailure> {
    let view = stanza.resolve()?;
    let to = view.to()?.filter(JidRef::is_full).ok_or(StageFailure)?;
    let component = match stage.router.destination(to) {
        Destination::Resource | Destination::Remote => false,
        Destination::Service if components && stage.router.is_component_domain(to.domainpart()) => {
            true
        }
        Destination::Service
        | Destination::Server
        | Destination::ServerResource
        | Destination::Account => return Ok(Sent::Unroutable),
    };
    let ticket = match admit(stage, before, account, &view).await? {
        Admission::Allowed(ticket) => ticket,
        Admission::Refused(sent) => return Ok(sent),
    };
    if component {
        let routed = stage.router.route_to_component(stanza);
        drop(ticket);
        return Ok(match routed {
            Ok(()) => Sent::Delivered,
            Err(RouterError::Offline) => Sent::Unroutable,
            Err(error) => sent_for_error(error),
        });
    }
    let resolved = message::deliver_resolved(
        stage,
        stanza,
        MessageType::Headline,
        MissingRecipientPolicy::Discard,
        DeliveryAdmission {
            source: Some(account),
            liveness: None,
            ticket,
            keeps_turn: false,
            recipients: None,
        },
    )
    .await?;
    Ok(match resolved.refusal {
        None => Sent::Delivered,
        Some(Refusal::Router(error)) => sent_for_error(error),
        Some(Refusal::Policy) => Sent::Filtered,
        Some(Refusal::PolicyFailure | Refusal::Declined) => Sent::Failed,
    })
}

#[cfg(test)]
mod tests;
