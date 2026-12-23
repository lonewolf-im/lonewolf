// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;
use std::time::{Instant, SystemTime};

use lonewolf_extension::ExtensionFuture;
use lonewolf_extension::delivery::{DeliveryError, DeliveryFuture, HostLookup};
use lonewolf_extension::policy::Verdict;
use lonewolf_extension::service::{Sent, ServiceContext, ServiceOutbound, ServiceSender};
use lonewolf_storage::RedbStorage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{
    IqType, MessageType, PresenceType, StanzaErrorCondition, StanzaRef, StanzaType,
};

use super::ingress::{
    Origin,
    checks::{self, Snapshot},
    message::{self, Handled, MessageDisposition},
    peer,
};
use super::message::Refusal;
use super::{Stage, StageFailure};
use crate::component::registry::ComponentRegistry;
use crate::delivery::WorkHandle;
use crate::order::Ticket;
use crate::router::metrics::{MessageOutcome, ServiceStanzaOutcome};
use crate::router::{
    Destination, RoutedStanza, RouterError, RouterHandle, ServiceRoute, ServiceTask,
};

mod presence;
pub(crate) use presence::{ServicePresenceGate, ServicePresenceGates, ServicePresenceLease};

pub(crate) enum ServiceOutcome<A: ChunkAllocator> {
    Handled,
    Rejected {
        stanza: RoutedStanza<A>,
        condition: StanzaErrorCondition,
        text: lonewolf_xmpp::stanza::StanzaErrorText,
    },
}

pub(crate) async fn dispatch<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    route: &ServiceRoute<A>,
    stanza: RoutedStanza<A>,
) -> Result<ServiceOutcome<A>, StageFailure> {
    dispatch_with_component_reply(stage, route, stanza, None).await
}

pub(crate) struct ComponentReplyTarget<'a, A: ChunkAllocator> {
    pub(crate) registry: &'a ComponentRegistry<A>,
    pub(crate) domain: &'a str,
    pub(crate) connection_id: u64,
}

pub(crate) async fn dispatch_with_component_reply<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    route: &ServiceRoute<A>,
    stanza: RoutedStanza<A>,
    target: Option<ComponentReplyTarget<'_, A>>,
) -> Result<ServiceOutcome<A>, StageFailure> {
    let outbound = Outbound {
        router: stage.router,
        storage: stage.storage,
        allocator: stage.allocator,
        work: stage.work,
        domain: &route.domain,
        component_reply: target.map(|target| ComponentReply {
            target,
            request: &stanza,
            claimed: Cell::new(false),
        }),
    };
    let result = route
        .handler
        .route(
            stanza.clone(),
            ServiceContext {
                domain: &route.domain,
                storage: stage.storage,
                outbound: &outbound,
            },
        )
        .await;
    if let Err(error) = result {
        if let Some(failure) = error.failure() {
            tracing::error!(
                failure_kind = failure.kind.as_str(),
                operation = failure.operation,
                service_domain = %route.domain,
                "internal operation failed"
            );
        }
        if outbound
            .component_reply
            .as_ref()
            .is_some_and(|reply| reply.claimed.get())
        {
            return Ok(ServiceOutcome::Handled);
        }
        let reject = match stanza.resolve()?.stanza_type() {
            StanzaType::Iq(IqType::Get | IqType::Set) => true,
            StanzaType::Message(kind) => kind != MessageType::Error,
            _ => false,
        };
        if reject {
            return Ok(ServiceOutcome::Rejected {
                stanza,
                condition: error.condition(),
                text: error.text(),
            });
        }
    }
    Ok(ServiceOutcome::Handled)
}

struct ComponentReply<'a, A: ChunkAllocator> {
    target: ComponentReplyTarget<'a, A>,
    request: &'a RoutedStanza<A>,
    claimed: Cell<bool>,
}

impl<A: ChunkAllocator> ComponentReply<'_, A> {
    fn claim(&self, from: JidRef<'_>, to: JidRef<'_>, id: &str) -> Result<(), DeliveryError> {
        if self.claimed.get() || to.domainpart() != self.target.domain {
            return Err(DeliveryError);
        }
        let request = self.request.resolve()?;
        if !matches!(
            request.stanza_type(),
            StanzaType::Iq(IqType::Get | IqType::Set)
        ) || request.id()? != Some(id)
            || request.to()? != Some(from)
            || request.from()? != Some(to)
        {
            return Err(DeliveryError);
        }
        self.claimed.set(true);
        Ok(())
    }
}

struct Outbound<'a, A: ChunkAllocator> {
    router: &'a RouterHandle<A>,
    storage: &'a RedbStorage,
    allocator: &'a A,
    work: &'a WorkHandle,
    domain: &'a str,
    component_reply: Option<ComponentReply<'a, A>>,
}

impl<A: ChunkAllocator + Clone> HostLookup for Outbound<'_, A> {
    fn is_local_host(&self, domain: &str) -> bool {
        self.router.is_local_host(domain)
    }

    fn federates(&self, local_domain: &str) -> bool {
        self.router.federates_domain(local_domain)
    }

    fn is_component_domain(&self, domain: &str) -> bool {
        self.router.is_component_domain(domain)
    }
}

impl<A: ChunkAllocator + Clone + 'static> ServiceOutbound<A> for Outbound<'_, A> {
    fn arena(&self) -> Result<Arena<A>, DeliveryError> {
        Ok(Arena::try_new_in(
            Default::default(),
            self.allocator.clone(),
        )?)
    }

    fn route<'a>(&'a self, stanza: RoutedStanza<A>) -> DeliveryFuture<'a> {
        Box::pin(async move {
            let view = stanza.resolve()?;
            if !sender_in_domain(view.from()?, self.domain) {
                return Err(DeliveryError);
            }
            let to = view.to()?.ok_or(DeliveryError)?;
            if self.router.destination(to) == Destination::Service {
                let from = view.from()?.ok_or(DeliveryError)?;
                let reply = self.component_reply.as_ref().ok_or(DeliveryError)?;
                if !matches!(
                    view.stanza_type(),
                    StanzaType::Iq(IqType::Result | IqType::Error)
                ) {
                    return Err(DeliveryError);
                }
                reply.claim(from, to, view.id()?.ok_or(DeliveryError)?)?;
                let target = &reply.target;
                let _ = target
                    .registry
                    .reply(target.domain, target.connection_id, stanza);
                return Ok(());
            }
            let stage = Stage {
                router: self.router,
                storage: self.storage,
                allocator: self.allocator,
                work: self.work,
            };
            if route_checked(&stage, self.domain, stanza, Caller::Handler)
                .await
                .ok
            {
                Ok(())
            } else {
                Err(DeliveryError)
            }
        })
    }

    fn sender(&self) -> Option<Arc<dyn ServiceSender<A>>> {
        Some(Arc::new(Sender {
            router: self.router.clone(),
            storage: self.storage.clone(),
            allocator: self.allocator.clone(),
            work: self.router.service_work().clone(),
            domain: Arc::from(self.domain),
        }))
    }

    fn detach(&self, task: ServiceTask) -> Result<(), ServiceTask> {
        self.router.service_tasks().spawn(task)
    }
}

struct Sender<A: ChunkAllocator> {
    router: RouterHandle<A>,
    storage: RedbStorage,
    allocator: A,
    work: WorkHandle,
    domain: Arc<str>,
}

impl<A: ChunkAllocator + Clone + 'static> ServiceSender<A> for Sender<A> {
    fn arena(&self) -> Result<Arena<A>, DeliveryError> {
        Ok(Arena::try_new_in(
            Default::default(),
            self.allocator.clone(),
        )?)
    }

    fn send<'a>(&'a self, stanza: RoutedStanza<A>) -> ExtensionFuture<'a, Sent> {
        Box::pin(async move {
            // Taken before the stop check, so a drain after the stop waits for every send that passed it.
            let _guard = self.work.start();
            let sent = if self.router.service_tasks().is_stopping() {
                Sent::Failed
            } else {
                let stage = Stage {
                    router: &self.router,
                    storage: &self.storage,
                    allocator: &self.allocator,
                    work: &self.work,
                };
                sent_for(route_from_service(&stage, &self.domain, stanza).await)
            };
            self.router.metrics().service_stanza(outcome_for(sent));
            sent
        })
    }

    fn wall_now(&self) -> SystemTime {
        crate::clock::wall_now()
    }

    fn now(&self) -> Instant {
        crate::clock::now()
    }

    fn sleep_until(&self, deadline: Instant) -> ExtensionFuture<'_, ()> {
        Box::pin(crate::clock::sleep_until(deadline))
    }
}

pub(crate) fn sent_for_error(error: RouterError) -> Sent {
    sent_for(delivery_for(error))
}

fn sent_for(delivery: ServiceDelivery) -> Sent {
    match delivery {
        ServiceDelivery::Delivered => Sent::Delivered,
        ServiceDelivery::Filtered => Sent::Filtered,
        ServiceDelivery::Busy => Sent::Busy,
        ServiceDelivery::Gone => Sent::Gone,
        ServiceDelivery::Unroutable => Sent::Unroutable,
        ServiceDelivery::Failed => Sent::Failed,
    }
}

fn outcome_for(sent: Sent) -> ServiceStanzaOutcome {
    match sent {
        Sent::Delivered => ServiceStanzaOutcome::Delivered,
        Sent::Filtered => ServiceStanzaOutcome::Filtered,
        Sent::Busy => ServiceStanzaOutcome::Busy,
        Sent::Gone => ServiceStanzaOutcome::Gone,
        Sent::Unroutable => ServiceStanzaOutcome::Unroutable,
        Sent::Failed => ServiceStanzaOutcome::Failed,
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ServiceDelivery {
    Delivered,
    Filtered,
    Busy,
    Gone,
    Unroutable,
    Failed,
}

/// `ok` is the result `Outbound::route` returns for the outcome.
struct Routed {
    delivery: ServiceDelivery,
    ok: bool,
}

impl Routed {
    const FAILED: Self = Self::new(ServiceDelivery::Failed, false);

    const fn new(delivery: ServiceDelivery, ok: bool) -> Self {
        Self { delivery, ok }
    }

    fn from_error(error: RouterError, ok: bool) -> Self {
        Self::new(delivery_for(error), ok)
    }
}

fn delivery_for(error: RouterError) -> ServiceDelivery {
    match error {
        RouterError::NotFound | RouterError::Offline => ServiceDelivery::Gone,
        RouterError::Busy => ServiceDelivery::Busy,
        RouterError::RemoteNotFound
        | RouterError::RemoteTimeout
        | RouterError::RemoteUnsupported => ServiceDelivery::Unroutable,
        RouterError::InvalidTarget
        | RouterError::InvalidResource
        | RouterError::ResourceLimit
        | RouterError::NamespaceLimit
        | RouterError::DirectedPresenceLimit
        | RouterError::Unavailable
        | RouterError::Stopped => ServiceDelivery::Failed,
    }
}

fn sender_in_domain(from: Option<JidRef<'_>>, domain: &str) -> bool {
    let valid = from.is_some_and(|from| from.domainpart() == domain);
    if !valid {
        tracing::warn!(service_domain = %domain, outcome = "invalid_from", "service stanza rejected");
    }
    valid
}

pub(crate) async fn route_from_service<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
) -> ServiceDelivery {
    let Ok(view) = stanza.resolve() else {
        return ServiceDelivery::Failed;
    };
    if !view.from().is_ok_and(|from| sender_in_domain(from, domain)) {
        return ServiceDelivery::Failed;
    }
    let addressed = view.to().ok().flatten().is_some_and(|to| {
        to.is_full()
            || match view.stanza_type() {
                StanzaType::Iq(IqType::Result | IqType::Error) => true,
                StanzaType::Iq(IqType::Get | IqType::Set)
                | StanzaType::Message(MessageType::Normal) => to.localpart().is_some(),
                StanzaType::Message(_) | StanzaType::Presence(_) => false,
            }
    });
    if !addressed {
        tracing::debug!(service_domain = %domain, outcome = "bare_recipient", "service stanza rejected");
        return ServiceDelivery::Failed;
    }
    let stanza = crate::xml_stream::compact(stanza);
    route_checked(stage, domain, stanza, Caller::Sender)
        .await
        .delivery
}

/// Handlers keep the results they always had.
/// Only the sender checks for a missing resource before policy and gets answers to IQ requests sent to a local account.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Caller {
    Handler,
    Sender,
}

async fn route_checked<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
    caller: Caller,
) -> Routed {
    try_route(stage, domain, stanza, caller)
        .await
        .unwrap_or(Routed::FAILED)
}

async fn try_route<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
    caller: Caller,
) -> Result<Routed, DeliveryError> {
    let router = stage.router;
    let view = stanza.resolve()?;
    let to = view.to()?.ok_or(DeliveryError)?;
    let destination = router.destination(to);
    match destination {
        Destination::Remote => {
            return Ok(match router.route_remote(stanza) {
                Ok(()) => Routed::new(ServiceDelivery::Delivered, true),
                Err(error) => Routed::from_error(error, false),
            });
        }
        Destination::Account | Destination::Resource => {}
        Destination::Service | Destination::Server | Destination::ServerResource => {
            return Ok(Routed::new(ServiceDelivery::Unroutable, false));
        }
    }
    if caller == Caller::Sender
        && destination == Destination::Account
        && let StanzaType::Iq(kind @ (IqType::Get | IqType::Set)) = view.stanza_type()
    {
        return Ok(answer_for_account(stage, domain, stanza, kind).await);
    }
    let policies = !router.policies(to.domainpart()).is_empty();
    let kind = view.stanza_type();
    let origin = Origin::Service { domain };
    let parties = if policies {
        Some(checks::parties(router, &origin, to, view.kind()).map_err(|_| DeliveryError)?)
    } else {
        None
    };
    // A chat message to a missing resource falls back to the bare address, so it is not gone.
    if caller == Caller::Sender
        && destination == Destination::Resource
        && kind != StanzaType::Message(MessageType::Chat)
        && let Some(recipient) = parties
            .as_ref()
            .and_then(|parties| parties.recipient.as_ref())
        && let Some(gone) = missing_resource(router, to, kind, recipient).await?
    {
        return Ok(gone);
    }
    if let StanzaType::Message(message_kind) = kind {
        let handled = message::handle_typed(stage, &origin, stanza, message_kind, parties)
            .await
            .map_err(|_| DeliveryError)?;
        return Ok(message_routed(handled));
    }
    let admission = match &parties {
        Some(parties) => match admit(stage, &origin, &view, parties).await? {
            Ok(admission) => admission,
            Err(refused) => return Ok(refused),
        },
        None => None,
    };
    let routed = deliver_local(router, stanza, kind, destination).await;
    drop(admission);
    Ok(routed)
}

async fn answer_for_account<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
    kind: IqType,
) -> Routed {
    let Some(route) = stage.router.service(domain) else {
        return Routed::FAILED;
    };
    let origin = Origin::Service { domain };
    let answered = peer::answer_iq(
        stage,
        &origin,
        stanza,
        Destination::Account,
        kind,
        async |answer| {
            // An IQ result or error never gets an error reply, so a failed dispatch needs no handling.
            let _ = dispatch(stage, route, answer).await;
        },
    )
    .await;
    if answered.is_ok() {
        Routed::new(ServiceDelivery::Delivered, true)
    } else {
        Routed::FAILED
    }
}

async fn missing_resource<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    to: JidRef<'_>,
    kind: StanzaType,
    recipient: &AccountKey,
) -> Result<Option<Routed>, DeliveryError> {
    let resource = to.resourcepart().ok_or(DeliveryError)?;
    Ok(match router.resource_match(recipient, resource).await {
        Ok(Some(_)) => None,
        Ok(None) => {
            match kind {
                StanzaType::Message(MessageType::Error) => {
                    router.metrics().message(MessageOutcome::Discarded);
                }
                StanzaType::Message(_) => router.metrics().message(MessageOutcome::Rejected),
                _ => {}
            }
            Some(Routed::new(ServiceDelivery::Gone, false))
        }
        Err(error) => Some(Routed::from_error(error, false)),
    })
}

fn message_routed<A: ChunkAllocator>(handled: Handled<A>) -> Routed {
    let delivery = match handled.refusal {
        None => ServiceDelivery::Delivered,
        Some(Refusal::Policy) => ServiceDelivery::Filtered,
        Some(Refusal::PolicyFailure | Refusal::Declined) => ServiceDelivery::Failed,
        Some(Refusal::Router(error)) => delivery_for(error),
    };
    let ok = matches!(handled.disposition, MessageDisposition::Done);
    Routed::new(delivery, ok)
}

/// The inner error carries the outcome of a stanza that the recipient's policy refused.
async fn admit<A: ChunkAllocator + Clone, R: ArenaRead>(
    stage: &Stage<'_, A>,
    origin: &Origin<'_, A>,
    view: &StanzaRef<'_, R>,
    parties: &checks::Parties,
) -> Result<Result<Option<Ticket>, Routed>, DeliveryError> {
    let ordered = checks::fix_explicit_snapshot(
        stage.router,
        stage.storage,
        None,
        parties.recipient.as_ref(),
    )
    .await
    .map_err(|_| DeliveryError)?;
    let snapshot = ordered
        .as_ref()
        .map_or(Snapshot::Fresh, |(read, _)| Snapshot::Ordered(read));
    let evaluated = checks::check_flagged(stage, origin, view, parties, snapshot)
        .await
        .map_err(|_| DeliveryError)?;
    let refused = if evaluated.failed {
        ServiceDelivery::Failed
    } else {
        ServiceDelivery::Filtered
    };
    match evaluated.verdict {
        Verdict::Allow => {}
        Verdict::Drop | Verdict::OutboundBlocked => return Ok(Err(Routed::new(refused, true))),
        Verdict::Reject { .. } => return Ok(Err(Routed::new(refused, false))),
    }
    let mut admission = ordered.map(|(_, ticket)| ticket);
    if let Some(ticket) = &mut admission {
        ticket.turn().await;
    }
    Ok(Ok(admission))
}

async fn deliver_local<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    stanza: RoutedStanza<A>,
    kind: StanzaType,
    destination: Destination,
) -> Routed {
    match kind {
        StanzaType::Presence(presence) => {
            let delivered = if presence == PresenceType::Error {
                router.route_presence_error(stanza).await
            } else if destination == Destination::Resource {
                router.route_full(stanza).await
            } else {
                router.route_presence(stanza).await
            };
            match delivered {
                Ok(()) => Routed::new(ServiceDelivery::Delivered, true),
                Err(error @ (RouterError::NotFound | RouterError::Busy)) => {
                    Routed::from_error(error, true)
                }
                Err(error) => Routed::from_error(error, false),
            }
        }
        _ if destination == Destination::Resource => match router.route_full(stanza).await {
            Ok(()) => Routed::new(ServiceDelivery::Delivered, true),
            Err(error) => Routed::from_error(error, false),
        },
        _ => Routed::FAILED,
    }
}

#[cfg(test)]
mod outbound_tests;
#[cfg(test)]
mod tests;
