// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::sync::Arc;

use lonewolf_extension::delivery::{DeliveryError, DeliveryFuture, HostLookup};
use lonewolf_extension::policy::Verdict;
use lonewolf_extension::service::{FanOut, ServiceContext, ServiceOutbound, UndeliverableReport};
use lonewolf_storage::RedbStorage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::stanza::{IqType, MessageType, PresenceType, StanzaErrorCondition, StanzaType};

use super::ingress::{
    Origin,
    checks::{self, Snapshot},
    message::{self, MessageDisposition},
};
use super::message::Refusal;
use super::{Stage, StageFailure};
use crate::component::registry::ComponentRegistry;
use crate::delivery::WorkHandle;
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
            if route_checked(&stage, self.domain, stanza).await.ok {
                Ok(())
            } else {
                Err(DeliveryError)
            }
        })
    }

    fn fan_out(&self) -> Option<Arc<dyn FanOut<A>>> {
        self.router.fan_out(self.domain)
    }

    fn detach(&self, task: ServiceTask) -> Result<(), ServiceTask> {
        self.router.service_tasks().spawn(task)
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
    let in_domain = stanza
        .resolve()
        .and_then(|view| view.from())
        .is_ok_and(|from| sender_in_domain(from, domain));
    if !in_domain {
        return ServiceDelivery::Failed;
    }
    route_checked(stage, domain, stanza).await.delivery
}

async fn route_checked<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
) -> Routed {
    try_route(stage, domain, stanza)
        .await
        .unwrap_or(Routed::FAILED)
}

async fn try_route<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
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
    let policies = !router.policies(to.domainpart()).is_empty();
    let kind = view.stanza_type();
    // A chat message to a missing resource falls back to the bare address, so it is not gone.
    if policies
        && destination == Destination::Resource
        && kind != StanzaType::Message(MessageType::Chat)
    {
        let account = AccountKey::try_from(to.bare()).map_err(|_| DeliveryError)?;
        let resource = to.resourcepart().ok_or(DeliveryError)?;
        match router.resource_match(&account, resource).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                let ok = matches!(kind, StanzaType::Presence(_));
                return Ok(Routed::new(ServiceDelivery::Gone, ok));
            }
            Err(error) => return Ok(Routed::from_error(error, false)),
        }
    }
    if let StanzaType::Message(message_kind) = kind {
        let origin = Origin::Service { domain };
        let handled = message::handle_typed(stage, &origin, stanza, message_kind)
            .await
            .map_err(|_| DeliveryError)?;
        let delivery = match handled.refusal {
            None => ServiceDelivery::Delivered,
            Some(Refusal::Policy) => ServiceDelivery::Filtered,
            Some(Refusal::Router(error)) => delivery_for(error),
            Some(Refusal::Declined) => ServiceDelivery::Failed,
        };
        return Ok(Routed::new(
            delivery,
            matches!(handled.disposition, MessageDisposition::Done),
        ));
    }
    let admission = if policies {
        let origin = Origin::Service { domain };
        let parties =
            checks::parties(router, &origin, to, view.kind()).map_err(|_| DeliveryError)?;
        let ordered =
            checks::fix_explicit_snapshot(router, stage.storage, None, parties.recipient.as_ref())
                .await
                .map_err(|_| DeliveryError)?;
        let snapshot = ordered
            .as_ref()
            .map_or(Snapshot::Fresh, |(read, _)| Snapshot::Ordered(read));
        match checks::check(stage, &origin, &view, &parties, snapshot)
            .await
            .map_err(|_| DeliveryError)?
        {
            Verdict::Allow => {}
            Verdict::Drop | Verdict::OutboundBlocked => {
                return Ok(Routed::new(ServiceDelivery::Filtered, true));
            }
            Verdict::Reject { .. } => return Ok(Routed::new(ServiceDelivery::Filtered, false)),
        }
        let mut admission = ordered.map(|(_, ticket)| ticket);
        if let Some(ticket) = &mut admission {
            ticket.turn().await;
        }
        admission
    } else {
        None
    };
    let routed = match kind {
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
    };
    drop(admission);
    Ok(routed)
}

/// Awaits the service handler's report; the caller counts the event.
pub(crate) async fn report_undeliverable<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    report: UndeliverableReport<'_>,
) {
    let Some(route) = stage.router.service(domain) else {
        return;
    };
    let outbound = Outbound {
        router: stage.router,
        storage: stage.storage,
        allocator: stage.allocator,
        work: stage.work,
        domain: &route.domain,
        component_reply: None,
    };
    route
        .handler
        .undeliverable(
            ServiceContext {
                domain: &route.domain,
                storage: stage.storage,
                outbound: &outbound,
            },
            report,
        )
        .await;
}

#[cfg(test)]
mod tests;
