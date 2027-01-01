// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::archive::ArchiveId;
use lonewolf_extension::carbons::rules::MUC_USER_NAMESPACE;
use lonewolf_extension::observer::{MessageEvent, MessageOutcome, MessageRole};
use lonewolf_extension::policy::{Direction, Verdict};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::{RedbRead, RedbStorage, Storage};
use lonewolf_util::arena::{ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaKind, StanzaRef, StanzaType};

use super::Origin;
use crate::delivery::{CopiedSessions, RouterDelivery, report_failure, storage_failure};
use crate::order::Ticket;
use crate::router::local::SessionHandle;
use crate::router::{Destination, RouterHandle};
use crate::stages::message::DeliveryOutcome;
use crate::stages::policy::Evaluated;
use crate::stages::{Stage, StageFailure, archive, observe, policy};

pub(crate) struct Parties {
    pub(crate) local_recipient: bool,
    pub(crate) same_account: bool,
    pub(crate) recipient: Option<AccountKey>,
}

pub(crate) fn parties<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    origin: &Origin<'_, A>,
    to: JidRef<'_>,
    kind: StanzaKind,
) -> Result<Parties, StageFailure> {
    parties_for(router, origin.sender(), to, kind)
}

pub(crate) fn parties_for<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    sender: Option<&AccountKey>,
    to: JidRef<'_>,
    kind: StanzaKind,
) -> Result<Parties, StageFailure> {
    let local_recipient = matches!(
        router.destination(to),
        Destination::Account | Destination::Resource
    );
    let same_account = sender.is_some_and(|sender| sender.as_str() == to.bare().as_str());
    let recipient_needed = local_recipient
        && ((!same_account && !router.policies(to.domainpart()).is_empty())
            || (kind == StanzaKind::Message
                && ((!same_account
                    && sender.is_some_and(|sender| {
                        policy::Selection::Explicit.configured(router, sender.domain())
                    }))
                    || sender
                        .is_some_and(|sender| router.archive_handler(sender.domain()).is_some())
                    || router.archive_handler(to.domainpart()).is_some()
                    || !router.message_observers(to.domainpart()).is_empty())));
    Ok(Parties {
        local_recipient,
        same_account,
        recipient: recipient_needed
            .then(|| AccountKey::try_from(to.bare()))
            .transpose()?,
    })
}

pub(crate) fn policy_applies<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    origin: &Origin<'_, A>,
    to: JidRef<'_>,
    parties: &Parties,
) -> bool {
    policy_applies_for(
        router,
        origin.sender().map(|sender| sender.domain()),
        parties.same_account,
    ) || policy_applies_for(
        router,
        parties.local_recipient.then_some(to.domainpart()),
        parties.same_account,
    )
}

pub(crate) fn policy_applies_for<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    domain: Option<&str>,
    same_account: bool,
) -> bool {
    !same_account && domain.is_some_and(|domain| !router.policies(domain).is_empty())
}

pub(crate) enum Snapshot<'t> {
    Fresh,
    Ordered(&'t RedbRead),
}

pub(crate) async fn fix_explicit_snapshot<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    storage: &RedbStorage,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
) -> Result<Option<(RedbRead, Ticket)>, StageFailure> {
    if !explicit_applies(router, source, recipient) {
        return Ok(None);
    }
    let identity = source.or(recipient).ok_or(StageFailure)?;
    let accounts = source.into_iter().chain(recipient).cloned().collect();
    router
        .order()
        .read(accounts, || storage.begin_read())
        .await
        .map(Some)
        .map_err(|error| {
            report_failure(
                storage_failure(error, "addressed_policy_begin_read"),
                identity,
            );
            StageFailure
        })
}

/// Takes a message's place in the order, with the view that an explicit policy needs.
///
/// A message that can be archived always gets a place, so that it is delivered in the order of its archive entry.
pub(crate) async fn order_message<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    storage: &RedbStorage,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    kind: StanzaType,
) -> Result<(Option<RedbRead>, Option<Ticket>), StageFailure> {
    if let Some((snapshot, ticket)) =
        fix_explicit_snapshot(router, storage, source, recipient).await?
    {
        return Ok((Some(snapshot), Some(ticket)));
    }
    let ticket = archive::applies(router, source, recipient, kind).then(|| {
        let recipient = recipient.filter(|recipient| Some(*recipient) != source);
        let accounts = source.into_iter().chain(recipient).cloned().collect();
        router.order().ticket(accounts)
    });
    Ok((None, ticket))
}

pub(crate) fn explicit_applies<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
) -> bool {
    source != recipient
        && source
            .into_iter()
            .chain(recipient)
            .any(|account| policy::Selection::Explicit.configured(router, account.domain()))
}

#[cfg(test)]
pub(crate) async fn check<A: ChunkAllocator + Clone, R: ArenaRead>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    view: &StanzaRef<'_, R>,
    parties: &Parties,
    snapshot: Snapshot<'_>,
) -> Result<Verdict, StageFailure> {
    check_flagged(stage, origin, view, parties, snapshot)
        .await
        .map(|evaluated| evaluated.verdict)
}

pub(crate) async fn check_flagged<A: ChunkAllocator + Clone, R: ArenaRead>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    view: &StanzaRef<'_, R>,
    parties: &Parties,
    snapshot: Snapshot<'_>,
) -> Result<Evaluated, StageFailure> {
    let to = view.to()?.ok_or(StageFailure)?;
    if !policy_applies(stage.router, origin, to, parties) {
        return Ok(Evaluated::ALLOWED);
    }
    check_from_flagged(
        stage.router,
        stage.storage,
        origin.sender(),
        parties.recipient.as_ref(),
        view,
        None,
        snapshot,
    )
    .await
}

pub(crate) async fn check_from<A: ChunkAllocator + Clone, R: ArenaRead>(
    router: &RouterHandle<A>,
    storage: &RedbStorage,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    view: &StanzaRef<'_, R>,
    authenticated_from: Option<JidRef<'_>>,
    snapshot: Snapshot<'_>,
) -> Result<Verdict, StageFailure> {
    check_from_flagged(
        router,
        storage,
        source,
        recipient,
        view,
        authenticated_from,
        snapshot,
    )
    .await
    .map(|evaluated| evaluated.verdict)
}

pub(crate) async fn check_from_flagged<A: ChunkAllocator + Clone, R: ArenaRead>(
    router: &RouterHandle<A>,
    storage: &RedbStorage,
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    view: &StanzaRef<'_, R>,
    authenticated_from: Option<JidRef<'_>>,
    snapshot: Snapshot<'_>,
) -> Result<Evaluated, StageFailure> {
    check_selected_flagged(
        (router, storage),
        source,
        recipient,
        view,
        authenticated_from,
        snapshot,
        policy::Selection::All,
    )
    .await
}

pub(crate) async fn check_selected<A: ChunkAllocator + Clone, R: ArenaRead>(
    context: (&RouterHandle<A>, &RedbStorage),
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    view: &StanzaRef<'_, R>,
    authenticated_from: Option<JidRef<'_>>,
    snapshot: Snapshot<'_>,
    selection: policy::Selection,
) -> Result<Verdict, StageFailure> {
    check_selected_flagged(
        context,
        source,
        recipient,
        view,
        authenticated_from,
        snapshot,
        selection,
    )
    .await
    .map(|evaluated| evaluated.verdict)
}

pub(crate) async fn check_selected_flagged<A: ChunkAllocator + Clone, R: ArenaRead>(
    (router, storage): (&RouterHandle<A>, &RedbStorage),
    source: Option<&AccountKey>,
    recipient: Option<&AccountKey>,
    view: &StanzaRef<'_, R>,
    authenticated_from: Option<JidRef<'_>>,
    snapshot: Snapshot<'_>,
    selection: policy::Selection,
) -> Result<Evaluated, StageFailure> {
    let to = view
        .to()?
        .or_else(|| {
            (view.kind() == StanzaKind::Iq)
                .then_some(authenticated_from)
                .flatten()
                .map(|sender| sender.bare())
        })
        .ok_or(StageFailure)?;
    if source.is_some_and(|source| source.as_str() == to.bare().as_str())
        || (source.is_none_or(|source| !selection.configured(router, source.domain()))
            && recipient.is_none_or(|recipient| !selection.configured(router, recipient.domain())))
    {
        return Ok(Evaluated::ALLOWED);
    }
    let from = match authenticated_from {
        Some(sender) => sender,
        None => view.from()?.ok_or(StageFailure)?,
    };
    let Some(account) = source.or(recipient) else {
        return Ok(Evaluated::ALLOWED);
    };
    let checks = [
        policy::Check {
            account: source.unwrap_or(account),
            direction: Direction::Outbound,
            peer: to,
        },
        policy::Check {
            account: recipient.unwrap_or(account),
            direction: Direction::Inbound,
            peer: from,
        },
    ];
    let checks = &checks[usize::from(source.is_none())..if recipient.is_some() { 2 } else { 1 }];
    let muc_user =
        view.kind() == StanzaKind::Message && view.child("x", MUC_USER_NAMESPACE)?.is_some();
    match snapshot {
        Snapshot::Fresh => {
            policy::evaluate_selected_flagged(
                router,
                storage,
                view.stanza_type(),
                muc_user,
                checks,
                selection,
            )
            .await
        }
        Snapshot::Ordered(transaction) => {
            policy::evaluate_selected_in_flagged(
                router,
                transaction,
                view.stanza_type(),
                muc_user,
                checks,
                selection,
            )
            .await
        }
    }
}

#[cfg(test)]
pub(crate) async fn observe_message<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    parties: &Parties,
    stanza: &RoutedStanza<A>,
    outcome: &mut DeliveryOutcome<A>,
    archived: (Option<ArchiveId>, Option<ArchiveId>),
    rejection: Option<&RoutedStanza<A>>,
) {
    let session = origin.session().map(crate::router::Registration::handle);
    let observed = Observed {
        stanza,
        archived,
        rejection,
        copied: None,
    };
    observe_from(stage, session.as_ref(), parties, observed, outcome).await;
}

pub(crate) struct Observed<'a, A: ChunkAllocator> {
    pub(crate) stanza: &'a RoutedStanza<A>,
    /// The sender's and the recipient's archive entries.
    pub(crate) archived: (Option<ArchiveId>, Option<ArchiveId>),
    pub(crate) rejection: Option<&'a RoutedStanza<A>>,
    /// Learns which of the recipient's sessions get a copy.
    pub(crate) copied: Option<&'a CopiedSessions>,
}

pub(crate) async fn observe_from<A: ChunkAllocator + Clone>(
    stage: &Stage<'_, A>,
    session: Option<&SessionHandle<A>>,
    parties: &Parties,
    observed: Observed<'_, A>,
    delivery_outcome: &mut DeliveryOutcome<A>,
) {
    let Observed {
        stanza,
        archived,
        rejection,
        copied,
    } = observed;
    let outcome = MessageOutcome::from(&*delivery_outcome);
    let (admitted, copies) = match delivery_outcome {
        DeliveryOutcome::Routed { admitted, copies }
        | DeliveryOutcome::Stored { admitted, copies } => (admitted.as_slice(), copies.take()),
        DeliveryOutcome::Retired
        | DeliveryOutcome::Policy { .. }
        | DeliveryOutcome::Discarded
        | DeliveryOutcome::Rejected { .. } => ([].as_slice(), None),
    };
    let sender = session.map(SessionHandle::session_id);
    let combined = if parties.same_account {
        let mut holders = Vec::with_capacity(1 + admitted.len());
        holders.extend(sender);
        holders.extend_from_slice(admitted);
        holders
    } else {
        Vec::new()
    };
    let mut delivery = RouterDelivery::with_session(
        stage.router,
        stage.storage,
        stage.allocator,
        session.cloned(),
    );
    if let (Some(recipient), Some(copied)) = (&parties.recipient, copied) {
        delivery.record_copies(recipient, copied);
    }
    if let Some(session) = session {
        observe::message(
            stage,
            &delivery,
            MessageEvent {
                account: session.account(),
                role: MessageRole::Sent,
                stanza,
                outcome,
                archived: archived.0,
                holders: if parties.same_account {
                    &combined
                } else {
                    sender.as_slice()
                },
                rejection,
            },
        )
        .await;
    }
    if matches!(outcome, MessageOutcome::Routed | MessageOutcome::Stored)
        && let Some(recipient) = parties.recipient.as_ref()
    {
        if let Some(copies) = copies {
            delivery.restrict_received_copies(recipient, copies);
        }
        observe::message(
            stage,
            &delivery,
            MessageEvent {
                account: recipient,
                role: MessageRole::Received,
                stanza,
                outcome,
                archived: archived.1,
                holders: if parties.same_account {
                    &combined
                } else {
                    admitted
                },
                rejection: None,
            },
        )
        .await;
    }
}
