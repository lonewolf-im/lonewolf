// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use lonewolf_extension::account::AccountHandler;
use lonewolf_extension::archive::ArchiveHandler;
use lonewolf_extension::delivery::{BoundResource, CopyFactory, SessionId, SessionTag};
use lonewolf_extension::discovery::{AccountNodes, Discovery};
use lonewolf_extension::iq::IqRegistry;
use lonewolf_extension::message::MessageHandler;
use lonewolf_extension::observer::{ContactPresenceObserver, MessageObserver, SessionObserver};
use lonewolf_extension::policy::PolicyHandler;
use lonewolf_extension::presence::PresenceRegistry;
use lonewolf_extension::service::ServiceHandler;
use lonewolf_extension::{ExtensionRegistry, RegisteredDecoration, RegisteredHandler};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::RosterJid;
use lonewolf_storage::{RedbRead, RedbStorage};
use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator};
use lonewolf_util::race::race;
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::stanza::{
    Element, MessageType, PresenceType, Stanza, StanzaNamespace, StanzaRef, StanzaType,
};
use lonewolf_xmpp::stanza::{StanzaError, StanzaErrorCondition, StanzaErrorText};
use prometheus_client::registry::Registry;

use crate::component::registry::{ComponentRegistry, EnqueueError, NOT_CONNECTED_TEXT};
use crate::component::service::ComponentService;
use crate::delivery::{CopiedSessions, WorkGroup, WorkHandle};
use crate::hosts::Hosts;
use crate::order::Order;
use crate::stages::policy::{PresencePolicy, Selection};
use crate::stages::service::{ServicePresenceGate, ServicePresenceGates};
pub(crate) use local::ResourceMatch;

mod blocking_presence;
pub(crate) use blocking_presence::unavailable_stanza;
pub(crate) mod iq_requests;
pub(crate) mod local;
pub(crate) mod metrics;

use iq_requests::IqRequests;
use metrics::{RouterCollector, RouterMetrics};

const MAX_DETACHED: usize = 4096;
const MAX_SERVICE_TASKS: usize = 4096;

/// Sessions of the recipient account that a message was enqueued to.
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Admitted {
    None,
    One(SessionId),
    Many(Vec<SessionId>),
}

pub(crate) struct PresenceDelivery<A: ChunkAllocator> {
    pub(crate) stanza: RoutedStanza<A>,
    pub(crate) source: Option<SessionLiveness>,
}

impl<A: ChunkAllocator> PresenceDelivery<A> {
    pub(crate) fn is_current(&self) -> bool {
        self.source.as_ref().is_none_or(SessionLiveness::is_alive)
    }
}

pub(crate) struct MessageTarget {
    pub(crate) resource: Box<str>,
    pub(crate) session: SessionId,
    pub(crate) direct: bool,
    pub(crate) bare: bool,
}

pub(crate) struct PresenceTarget {
    pub(crate) resource: Box<str>,
    pub(crate) session: SessionId,
    pub(crate) available: bool,
}

impl Admitted {
    pub(crate) fn as_slice(&self) -> &[SessionId] {
        match self {
            Self::None => &[],
            Self::One(session) => std::slice::from_ref(session),
            Self::Many(sessions) => sessions,
        }
    }
}

#[derive(Clone)]
pub(crate) struct DetachedWork {
    active: Arc<AtomicUsize>,
    limit: usize,
}

impl Default for DetachedWork {
    fn default() -> Self {
        Self::with_limit(MAX_DETACHED)
    }
}

pub(crate) struct DetachedGuard {
    active: Arc<AtomicUsize>,
}

impl DetachedWork {
    fn with_limit(limit: usize) -> Self {
        Self {
            active: Arc::default(),
            limit,
        }
    }

    pub(crate) fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn try_start(&self) -> Option<DetachedGuard> {
        self.active
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |active| {
                (active < self.limit).then_some(active + 1)
            })
            .ok()
            .map(|_| DetachedGuard {
                active: Arc::clone(&self.active),
            })
    }
}

impl Drop for DetachedGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) type ServiceTask = Pin<Box<dyn Future<Output = ()>>>;

/// Runs service tasks on the calling worker under a limit separate from detached delivery work.
#[derive(Clone)]
pub(crate) struct ServiceTasks {
    work: DetachedWork,
    stop: async_channel::Sender<()>,
    stopped: async_channel::Receiver<()>,
}

impl ServiceTasks {
    fn new() -> Self {
        let (stop, stopped) = async_channel::bounded(1);
        Self {
            work: DetachedWork::with_limit(MAX_SERVICE_TASKS),
            stop,
            stopped,
        }
    }

    pub(crate) fn stop(&self) {
        self.stop.close();
    }

    pub(crate) fn is_stopping(&self) -> bool {
        self.stop.is_closed()
    }

    /// Returns the task when the limit is reached or the server is stopping.
    pub(crate) fn spawn(&self, task: ServiceTask) -> Result<(), ServiceTask> {
        if self.stop.is_closed() {
            return Err(task);
        }
        let Some(guard) = self.work.try_start() else {
            return Err(task);
        };
        let stopped = self.stopped.clone();
        compio::runtime::spawn(async move {
            let _guard = guard;
            let _ = race(task, stopped.recv()).await;
        })
        .detach();
        Ok(())
    }
}

#[cfg(test)]
mod detached_tests {
    use super::*;

    #[test]
    fn detached_work_limit_is_shared_and_dropped_guards_free_slots()
    -> Result<(), Box<dyn std::error::Error>> {
        let work = DetachedWork::default();
        let other = work.clone();
        let mut guards = Vec::with_capacity(MAX_DETACHED);
        for _ in 0..MAX_DETACHED {
            guards.push(work.try_start().ok_or("available detached slot")?);
        }
        assert!(other.try_start().is_none());
        drop(guards.pop());
        let replacement = other.try_start().ok_or("released detached slot")?;
        assert!(work.try_start().is_none());
        drop(guards);
        drop(replacement);
        assert_eq!(work.active.load(Ordering::Relaxed), 0);
        Ok(())
    }
}

#[cfg(test)]
pub(crate) use local::MailboxBudget;
pub(crate) use local::Registration;
use local::SessionLiveness;
use local::{LocalRouter, LocalRouterHandle};
pub(crate) use local::{
    Mailbox, MailboxCharge, MailboxEntry, SessionHandle, StoredRelease, release_deferred,
};
pub(crate) use lonewolf_xmpp::stanza::RoutedStanza;

pub(crate) struct Router<A: ChunkAllocator> {
    local: LocalRouter<A>,
    handle: RouterHandle<A>,
    service_work: WorkGroup,
}

pub(crate) struct RouterHandle<A: ChunkAllocator> {
    hosts: Hosts,
    remote: Option<crate::s2s::outbound::RemoteRouter<A>>,
    local: LocalRouterHandle<A>,
    extensions: Arc<BTreeMap<String, ExtensionRegistry<A, RedbStorage>>>,
    every_host_accounts: Arc<[AccountHandlerEntry<A>]>,
    explicit_policy: bool,
    services: Arc<BTreeMap<String, ServiceRoute<A>>>,
    service_presence: Option<Arc<ServicePresenceGates>>,
    order: Arc<Order>,
    iq_requests: Arc<IqRequests<A>>,
    detached_work: DetachedWork,
    service_tasks: ServiceTasks,
    service_work: WorkHandle,
}

type AccountHandlerEntry<A> = RegisteredHandler<&'static str, dyn AccountHandler<A, RedbStorage>>;

pub(crate) struct ServiceRoute<A: ChunkAllocator> {
    pub(crate) domain: Arc<str>,
    pub(crate) handler: Arc<dyn ServiceHandler<A, RedbStorage>>,
    pub(crate) component: Option<ComponentRegistry<A>>,
}

impl<A: ChunkAllocator + Clone + 'static> ServiceRoute<A> {
    pub(crate) fn extension(
        domain: Arc<str>,
        handler: Arc<dyn ServiceHandler<A, RedbStorage>>,
    ) -> Self {
        Self {
            domain,
            handler,
            component: None,
        }
    }

    pub(crate) fn component(domain: Arc<str>, registry: ComponentRegistry<A>) -> Self {
        let handler = Arc::new(ComponentService::new(Arc::clone(&domain), registry.clone()));
        Self {
            domain,
            handler,
            component: Some(registry),
        }
    }
}

impl<A: ChunkAllocator> Clone for ServiceRoute<A> {
    fn clone(&self) -> Self {
        Self {
            domain: Arc::clone(&self.domain),
            handler: Arc::clone(&self.handler),
            component: self.component.clone(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum DeliveryScope {
    ComponentAware,
    FederationOnly,
}

impl DeliveryScope {
    pub(crate) const fn allows_components(self) -> bool {
        matches!(self, Self::ComponentAware)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Destination {
    Server,
    /// A resource of a served domain, which no session can bind.
    ServerResource,
    Account,
    Resource,
    Service,
    Remote,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RouterFailure {
    pub shard_id: usize,
}

impl fmt::Display for RouterFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "router shard {} panicked", self.shard_id)
    }
}

impl std::error::Error for RouterFailure {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouterState {
    Running,
    Stopping,
    Failed(RouterFailure),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RouterError {
    InvalidTarget,
    RemoteUnsupported,
    RemoteNotFound,
    RemoteTimeout,
    InvalidResource,
    ResourceLimit,
    NamespaceLimit,
    DirectedPresenceLimit,
    NotFound,
    Offline,
    Busy,
    Unavailable,
    Stopped,
}

impl<A: ChunkAllocator + Clone> Router<A> {
    pub(crate) fn new(hosts: Hosts, local: LocalRouter<A>) -> Self {
        let service_work = WorkGroup::new();
        let handle = RouterHandle {
            hosts,
            remote: None,
            local: local.handle(),
            extensions: Arc::default(),
            every_host_accounts: Arc::new([]),
            explicit_policy: false,
            services: Arc::default(),
            service_presence: None,
            order: Order::new(),
            iq_requests: IqRequests::new(),
            detached_work: DetachedWork::default(),
            service_tasks: ServiceTasks::new(),
            service_work: service_work.handle(),
        };
        Self {
            local,
            handle,
            service_work,
        }
    }

    pub(crate) fn with_remote(mut self, remote: crate::s2s::outbound::RemoteRouter<A>) -> Self {
        self.handle.remote = Some(remote);
        self
    }

    pub(crate) fn handle(&self) -> RouterHandle<A> {
        self.handle.clone()
    }

    pub(crate) fn register_metrics(&self, registry: &mut Registry) {
        registry.register_collector(Box::new(RouterCollector::new(
            Arc::clone(self.handle.local.metrics()),
            self.handle.detached_work.clone(),
            self.handle.service_tasks.work.clone(),
            Arc::clone(&self.handle.order),
        )));
    }

    pub(crate) fn with_extensions(
        mut self,
        extensions: BTreeMap<String, ExtensionRegistry<A, RedbStorage>>,
    ) -> Self {
        self.handle.explicit_policy = extensions.values().any(|registry| {
            registry
                .policies()
                .iter()
                .any(|(_, policy)| policy.checks_explicit_addresses())
        });
        let mut every_host_accounts: Vec<AccountHandlerEntry<A>> = Vec::new();
        // One instance of an extension serves every host that enables it, so its first registration stands for all.
        for (name, handler) in extensions
            .values()
            .flat_map(ExtensionRegistry::every_host_account_handlers)
        {
            if every_host_accounts.iter().all(|(listed, _)| listed != name) {
                every_host_accounts.push((name, Arc::clone(handler)));
            }
        }
        self.handle.every_host_accounts = every_host_accounts.into();
        self.handle.extensions = Arc::new(extensions);
        self
    }

    pub(crate) fn state(&self) -> RouterState {
        self.local.state()
    }

    pub(crate) fn with_services(mut self, services: BTreeMap<String, ServiceRoute<A>>) -> Self {
        self.handle.service_presence = (!services.is_empty()).then(Arc::default);
        self.handle.services = Arc::new(services);
        self
    }

    /// Every registered service handler once, however many domains share it.
    pub(crate) fn service_handlers(&self) -> Vec<Arc<dyn ServiceHandler<A, RedbStorage>>> {
        let mut handlers: Vec<Arc<dyn ServiceHandler<A, RedbStorage>>> = Vec::new();
        for route in self.handle.services.values() {
            if !handlers
                .iter()
                .any(|handler| Arc::ptr_eq(handler, &route.handler))
            {
                handlers.push(Arc::clone(&route.handler));
            }
        }
        handlers
    }

    pub(crate) fn stop(&self) {
        self.handle.service_tasks.stop();
        self.local.stop();
    }

    pub(crate) async fn failure(&mut self) -> RouterFailure {
        self.local.failure().await
    }

    pub(crate) async fn drain_services(&mut self) {
        self.service_work.drain().await;
    }

    pub(crate) async fn shutdown(self) -> io::Result<()> {
        self.local.shutdown().await
    }
}

impl<A: ChunkAllocator + Clone> Clone for RouterHandle<A> {
    fn clone(&self) -> Self {
        Self {
            hosts: self.hosts.clone(),
            remote: self.remote.clone(),
            local: self.local.clone(),
            extensions: Arc::clone(&self.extensions),
            every_host_accounts: Arc::clone(&self.every_host_accounts),
            explicit_policy: self.explicit_policy,
            services: Arc::clone(&self.services),
            service_presence: self.service_presence.clone(),
            order: Arc::clone(&self.order),
            iq_requests: Arc::clone(&self.iq_requests),
            detached_work: self.detached_work.clone(),
            service_tasks: self.service_tasks.clone(),
            service_work: self.service_work.clone(),
        }
    }
}

impl<A: ChunkAllocator + Clone> RouterHandle<A> {
    pub(crate) fn remote_router(&self) -> Option<&crate::s2s::outbound::RemoteRouter<A>> {
        self.remote.as_ref()
    }

    pub(crate) fn federation_enabled(&self) -> bool {
        self.remote.is_some()
    }

    pub(crate) fn federates_domain(&self, domain: &str) -> bool {
        self.federation_enabled()
            && (self.hosts.federates(domain)
                || (self.service(domain).is_some()
                    && self.hosts.certificate_host_for(domain).is_some()))
    }

    pub(crate) fn route_remote(&self, stanza: RoutedStanza<A>) -> Result<(), RouterError> {
        use crate::s2s::outbound::{RemoteError, RemoteFailure};
        let Some(remote) = &self.remote else {
            return Err(RouterError::RemoteUnsupported);
        };
        let view = stanza.resolve().map_err(|_| {
            remote.unsupported();
            RouterError::RemoteUnsupported
        })?;
        let to = view.to().ok().flatten();
        let from = view.from().ok().flatten();
        let (Some(to), Some(from)) = (to, from) else {
            remote.unsupported();
            return Err(RouterError::RemoteUnsupported);
        };
        if self.destination(to) != Destination::Remote || !self.federates_domain(from.domainpart())
        {
            remote.unsupported();
            return Err(RouterError::RemoteUnsupported);
        }
        remote
            .route(self, from.domainpart(), to.domainpart(), stanza.clone())
            .map_err(|error| match error {
                RemoteError::Busy => RouterError::Busy,
                RemoteError::Stopped => RouterError::Stopped,
                RemoteError::TooManyNamespaces => RouterError::NamespaceLimit,
                RemoteError::Backoff(RemoteFailure::NotFound) => RouterError::RemoteNotFound,
                RemoteError::Backoff(RemoteFailure::Timeout) => RouterError::RemoteTimeout,
            })
    }

    pub(crate) fn route_remote_or_bounce(
        &self,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let condition = match self.route_remote(stanza.clone()) {
            Err(RouterError::Busy | RouterError::NamespaceLimit) => {
                StanzaErrorCondition::ResourceConstraint
            }
            Err(RouterError::RemoteNotFound) => StanzaErrorCondition::RemoteServerNotFound,
            Err(RouterError::RemoteTimeout) => StanzaErrorCondition::RemoteServerTimeout,
            result => return result,
        };
        let remote = self.remote.as_ref().ok_or(RouterError::RemoteUnsupported)?;
        remote
            .bounce(self, stanza, condition)
            .map_err(|_| RouterError::Stopped)
    }

    pub(crate) fn route_to_component(&self, stanza: RoutedStanza<A>) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let from = view
            .from()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let route = self
            .service(to.domainpart())
            .ok_or(RouterError::InvalidTarget)?;
        let registry = route.component.as_ref().ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(from.domainpart()) {
            return Err(RouterError::InvalidTarget);
        }
        if self.state() != RouterState::Running {
            return Err(RouterError::Stopped);
        }
        registry
            .enqueue(&route.domain, stanza)
            .map_err(|error| match error {
                EnqueueError::NotConnected | EnqueueError::Stopped => RouterError::Offline,
                EnqueueError::Busy => RouterError::Busy,
                EnqueueError::NamespaceLimit => RouterError::NamespaceLimit,
            })
    }

    pub(crate) async fn route_to_component_or_bounce(
        &self,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let (condition, text) = match self.route_to_component(stanza.clone()) {
            Err(RouterError::Offline) => (
                StanzaErrorCondition::RemoteServerTimeout,
                StanzaErrorText::Static(NOT_CONNECTED_TEXT),
            ),
            Err(RouterError::Busy | RouterError::NamespaceLimit) => (
                StanzaErrorCondition::ResourceConstraint,
                StanzaErrorCondition::ResourceConstraint.default_text(),
            ),
            Err(error @ (RouterError::Stopped | RouterError::Unavailable)) => return Err(error),
            _ => return Ok(()),
        };
        let view = stanza.resolve().map_err(|_| RouterError::Unavailable)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Presence(
                PresenceType::Subscribe
                    | PresenceType::Subscribed
                    | PresenceType::Unsubscribe
                    | PresenceType::Unsubscribed
            )
        ) {
            return Ok(());
        }
        let reply = presence_error_reply(&view, self.local.allocator(), condition, text)?;
        match self.route_presence_error(reply).await {
            Err(error @ (RouterError::Stopped | RouterError::Unavailable)) => Err(error),
            _ => Ok(()),
        }
    }

    pub(crate) fn iq_requests(&self) -> &Arc<IqRequests<A>> {
        &self.iq_requests
    }

    pub(crate) fn metrics(&self) -> &RouterMetrics {
        self.local.metrics()
    }

    pub(crate) fn detached_work(&self) -> &DetachedWork {
        &self.detached_work
    }

    pub(crate) fn service_tasks(&self) -> &ServiceTasks {
        &self.service_tasks
    }

    pub(crate) fn service_work(&self) -> &WorkHandle {
        &self.service_work
    }

    pub(crate) fn state(&self) -> RouterState {
        self.local.state()
    }

    pub(crate) fn is_local_host(&self, domain: &str) -> bool {
        self.hosts.is_local_host(domain)
    }

    pub(crate) fn default_host(&self) -> &str {
        self.hosts.default_host_name()
    }

    pub(crate) fn serves_domain(&self, domain: &str) -> bool {
        self.hosts.is_local_host(domain) || self.services.contains_key(domain)
    }

    pub(crate) fn destination(&self, to: JidRef<'_>) -> Destination {
        if !self.hosts.is_local_host(to.domainpart()) {
            return if self.services.contains_key(to.domainpart()) {
                Destination::Service
            } else {
                Destination::Remote
            };
        }
        match (to.localpart(), to.resourcepart()) {
            (None, None) => Destination::Server,
            (None, Some(_)) => Destination::ServerResource,
            (Some(_), None) => Destination::Account,
            (Some(_), Some(_)) => Destination::Resource,
        }
    }

    pub(crate) fn is_component_domain(&self, domain: &str) -> bool {
        self.service(domain)
            .is_some_and(|route| route.component.is_some())
    }

    /// Reports a service that this server provides itself, unlike a component.
    pub(crate) fn is_built_in_service(&self, domain: &str) -> bool {
        self.service(domain)
            .is_some_and(|route| route.component.is_none())
    }

    pub(crate) fn service(&self, domain: &str) -> Option<&ServiceRoute<A>> {
        self.services.get(domain)
    }

    pub(crate) fn service_presence_gate(&self, source: &str) -> Option<Arc<ServicePresenceGate>> {
        self.service_presence
            .as_ref()
            .map(|gates| gates.gate(source))
    }

    pub(crate) fn iq_handlers(&self, domain: &str) -> Option<&IqRegistry<A, RedbStorage>> {
        self.extensions.get(domain).map(ExtensionRegistry::iq)
    }

    pub(crate) fn archive_handler(&self, domain: &str) -> Option<&Arc<dyn ArchiveHandler<A>>> {
        self.extensions
            .get(domain)
            .and_then(ExtensionRegistry::archive)
    }

    pub(crate) fn message_observers(
        &self,
        domain: &str,
    ) -> &[RegisteredHandler<&'static str, dyn MessageObserver<A, RedbStorage>>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::message_observers)
    }

    pub(crate) fn session_observers(
        &self,
        domain: &str,
    ) -> &[RegisteredHandler<&'static str, dyn SessionObserver<A, RedbStorage>>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::session_observers)
    }

    pub(crate) fn contact_presence_observers(
        &self,
        domain: &str,
    ) -> &[RegisteredHandler<&'static str, dyn ContactPresenceObserver<A, RedbStorage>>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::contact_presence_observers)
    }

    pub(crate) fn presence_decorations(
        &self,
        domain: &str,
    ) -> &[RegisteredDecoration<A, RedbStorage>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::presence_decorations)
    }

    pub(crate) fn policies(
        &self,
        domain: &str,
    ) -> &[RegisteredHandler<&'static str, dyn PolicyHandler<RedbStorage>>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::policies)
    }

    pub(crate) fn discovery(&self, domain: &str) -> Option<&Arc<Discovery>> {
        self.extensions
            .get(domain)
            .map(ExtensionRegistry::discovery)
    }

    /// What provides the nodes of the accounts of `domain`, if it runs personal eventing.
    pub(crate) fn account_nodes(
        &self,
        domain: &str,
    ) -> Option<&Arc<dyn AccountNodes<A, RedbStorage>>> {
        self.extensions
            .get(domain)
            .and_then(ExtensionRegistry::account_nodes)
    }

    pub(crate) fn presence_handlers(
        &self,
        domain: &str,
    ) -> Option<&PresenceRegistry<A, RedbStorage>> {
        self.extensions.get(domain).map(ExtensionRegistry::presence)
    }

    pub(crate) fn message_handler(
        &self,
        domain: &str,
    ) -> Option<&Arc<dyn MessageHandler<A, RedbStorage>>> {
        self.extensions
            .get(domain)
            .and_then(ExtensionRegistry::messages)
    }

    pub(crate) fn stream_features(&self, domain: &str) -> &str {
        self.extensions
            .get(domain)
            .map_or("", ExtensionRegistry::stream_features)
    }

    pub(crate) fn order(&self) -> &Arc<Order> {
        &self.order
    }

    pub(crate) fn account_handlers(
        &self,
        domain: &str,
    ) -> &[RegisteredHandler<&'static str, dyn AccountHandler<A, RedbStorage>>] {
        self.extensions
            .get(domain)
            .map_or(&[], ExtensionRegistry::account_handlers)
    }

    /// Each extension's handler for the deletion of an account on any host, once per extension.
    pub(crate) fn every_host_account_handlers(&self) -> &[AccountHandlerEntry<A>] {
        &self.every_host_accounts
    }

    pub(crate) async fn retire_account(&self, account: &AccountKey) -> Result<(), RouterError> {
        self.local.retire_account(account).await
    }

    pub(crate) async fn account_resources(
        &self,
        account: &AccountKey,
    ) -> Result<Vec<BoundResource>, RouterError> {
        if !self.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.account_resources(account).await
    }

    pub(crate) async fn resource_match(
        &self,
        account: &AccountKey,
        resource: &str,
    ) -> Result<Option<ResourceMatch>, RouterError> {
        if !self.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.resource_match(account, resource).await
    }

    #[cfg(test)]
    pub(crate) async fn has_directed_grant(
        &self,
        source: &AccountKey,
        resource: &str,
        observer: JidRef<'_>,
    ) -> Result<bool, RouterError> {
        self.local
            .has_directed_grant(source, resource, observer)
            .await
    }

    /// Applies the incoming listener's limit to resources on all listeners.
    pub(crate) async fn register(
        &self,
        account: &AccountKey,
        requested: Option<&str>,
        limit: NonZeroUsize,
    ) -> Result<Registration<A>, RouterError> {
        if self.state() != RouterState::Running {
            return Err(RouterError::Stopped);
        }
        if !self.hosts.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.register(account, requested, limit).await
    }

    /// Enqueues a stanza for a connected full JID without waiting for socket I/O.
    pub(crate) async fn route_full(&self, stanza: RoutedStanza<A>) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.deliver_full(stanza).await
    }

    /// The caller holds the source and target account tickets through admission.
    #[cfg(test)]
    pub(crate) async fn route_iq_request(
        &self,
        stanza: RoutedStanza<A>,
        subscribed: bool,
    ) -> Result<(), RouterError> {
        self.route_iq_request_guarded(stanza, subscribed, None)
            .await
    }

    pub(crate) async fn route_iq_request_guarded(
        &self,
        stanza: RoutedStanza<A>,
        subscribed: bool,
        source: Option<SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local
            .deliver_iq_request(stanza, subscribed, source)
            .await
    }

    pub(crate) async fn route_full_guarded(
        &self,
        stanza: RoutedStanza<A>,
        source: SessionLiveness,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.deliver_full_guarded(stanza, source).await
    }

    #[cfg(test)]
    pub(crate) async fn route_message(
        &self,
        stanza: RoutedStanza<A>,
    ) -> Result<Admitted, RouterError> {
        self.route_addressed_message(stanza, None, None)
            .await
            .map(|result| result.unwrap_or(Admitted::None))
    }

    pub(crate) async fn route_addressed_message(
        &self,
        stanza: RoutedStanza<A>,
        source: Option<SessionLiveness>,
        allowed: Option<&[SessionId]>,
    ) -> Result<Option<Admitted>, RouterError> {
        self.route_message_with(stanza, None, source, allowed).await
    }

    pub(crate) async fn message_targets(
        &self,
        account: &AccountKey,
        resource: Option<&str>,
        kind: MessageType,
    ) -> Result<Vec<MessageTarget>, RouterError> {
        self.local.message_targets(account, resource, kind).await
    }

    #[cfg(test)]
    pub(crate) async fn route_stored_message(
        &self,
        stanza: RoutedStanza<A>,
        release: StoredRelease<A>,
    ) -> Result<Admitted, RouterError> {
        self.route_stored_message_to(stanza, release, None).await
    }

    pub(crate) async fn route_stored_message_to(
        &self,
        stanza: RoutedStanza<A>,
        release: StoredRelease<A>,
        allowed: Option<&[SessionId]>,
    ) -> Result<Admitted, RouterError> {
        self.route_message_with(stanza, Some(release), None, allowed)
            .await
            .map(|result| result.unwrap_or(Admitted::None))
    }

    async fn route_message_with(
        &self,
        stanza: RoutedStanza<A>,
        release: Option<StoredRelease<A>>,
        source: Option<SessionLiveness>,
        allowed: Option<&[SessionId]>,
    ) -> Result<Option<Admitted>, RouterError> {
        if source.as_ref().is_some_and(|session| !session.is_alive()) {
            return Ok(None);
        }
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if !matches!(view.stanza_type(), StanzaType::Message(_)) {
            return Err(RouterError::InvalidTarget);
        }
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let destination = self.destination(to);
        match destination {
            Destination::Remote if release.is_some() => Err(RouterError::InvalidTarget),
            Destination::Remote if self.federation_enabled() => {
                self.route_remote(stanza).map(|()| Some(Admitted::None))
            }
            Destination::Service | Destination::Remote => Err(RouterError::RemoteUnsupported),
            Destination::Server | Destination::ServerResource => Err(RouterError::NotFound),
            Destination::Resource => {
                self.local
                    .deliver_message(stanza, release, source, allowed)
                    .await
            }
            Destination::Account => {
                self.local
                    .deliver_bare_message(stanza, release, source, allowed)
                    .await
            }
        }
    }

    pub(crate) async fn route_presence(&self, stanza: RoutedStanza<A>) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if !matches!(view.stanza_type(), StanzaType::Presence(_)) {
            return Err(RouterError::InvalidTarget);
        }
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        if to.localpart().is_none() || to.resourcepart().is_some() {
            return Err(RouterError::InvalidTarget);
        }
        self.local.deliver_presence(stanza).await
    }

    pub(crate) async fn route_subscription_presence(
        &self,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Presence(
                PresenceType::Subscribe
                    | PresenceType::Subscribed
                    | PresenceType::Unsubscribe
                    | PresenceType::Unsubscribed
            )
        ) {
            return Err(RouterError::InvalidTarget);
        }
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        if to.localpart().is_none() {
            return Err(RouterError::InvalidTarget);
        }
        self.local.deliver_subscription_presence(stanza).await
    }

    pub(crate) async fn route_presence_error(
        &self,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        self.route_addressed_presence_error(stanza, None, None)
            .await
    }

    pub(crate) async fn route_addressed_presence_error(
        &self,
        stanza: RoutedStanza<A>,
        source: Option<SessionLiveness>,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if view.stanza_type() != StanzaType::Presence(PresenceType::Error) {
            return Err(RouterError::InvalidTarget);
        }
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        if to.localpart().is_none() {
            return Err(RouterError::InvalidTarget);
        }
        if to.resourcepart().is_some() {
            match source {
                Some(source) => self.route_full_guarded(stanza, source).await,
                None => self.route_full(stanza).await,
            }
        } else {
            let allowed = self.presence_recipient_filter(snapshot, &stanza).await?;
            self.local
                .deliver_presence_error_guarded(stanza, source, allowed.as_deref())
                .await
        }
    }

    pub(crate) async fn route_presence_to_tagged(
        &self,
        tag: SessionTag,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if !matches!(view.stanza_type(), StanzaType::Presence(_)) {
            return Err(RouterError::InvalidTarget);
        }
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !self.hosts.is_local_host(to.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        if to.localpart().is_none() || to.resourcepart().is_some() {
            return Err(RouterError::InvalidTarget);
        }
        self.local.deliver_presence_to_tagged(tag, stanza).await
    }

    pub(crate) fn has_explicit_policy(&self) -> bool {
        self.explicit_policy
    }

    pub(crate) fn presence_effects_need_snapshot(&self, accounts: &[AccountKey]) -> bool {
        self.explicit_policy
            && accounts
                .iter()
                .any(|account| Selection::Explicit.configured(self, account.domain()))
    }

    pub(crate) async fn presence_allowed(
        &self,
        snapshot: Option<&RedbRead>,
        stanza: &RoutedStanza<A>,
    ) -> Result<bool, RouterError> {
        let Some(snapshot) = snapshot else {
            return Ok(true);
        };
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let (from, to) = presence_peers(&view)?;
        PresencePolicy {
            router: self,
            snapshot,
        }
        .allows(from, to, view.stanza_type())
        .await
        .map_err(|_| RouterError::Unavailable)
    }

    pub(crate) async fn presence_recipient_filter(
        &self,
        snapshot: Option<&RedbRead>,
        stanza: &RoutedStanza<A>,
    ) -> Result<Option<Vec<SessionId>>, RouterError> {
        let Some(snapshot) = snapshot else {
            return Ok(None);
        };
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let (from, to) = presence_peers(&view)?;
        let policy = PresencePolicy {
            router: self,
            snapshot,
        };
        // Inbound policy depends on the actual source, which the addressed check already used.
        if self.destination(to) != Destination::Account
            || !self.is_local_host(from.domainpart())
            || from.localpart().is_none()
            || from.bare() == to.bare()
            || !Selection::Explicit.configured(self, from.domainpart())
        {
            return Ok(None);
        }
        let account = AccountKey::try_from(to).map_err(|_| RouterError::InvalidTarget)?;
        let targets = self.local.presence_targets(&account).await?;
        if targets.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let sender = AccountKey::try_from(from.bare()).map_err(|_| RouterError::InvalidTarget)?;
        let mut arena = Arena::try_new_in(Default::default(), self.local.allocator())
            .map_err(|_| RouterError::Unavailable)?;
        let mut allowed = Vec::with_capacity(targets.len());
        for target in targets {
            let recipient = Jid::from_trusted_parts_in(
                Some(account.username()),
                account.domain(),
                Some(&target.resource),
                &mut arena,
            )
            .map_err(|_| RouterError::Unavailable)?;
            let recipient = recipient
                .resolve(&arena)
                .map_err(|_| RouterError::Unavailable)?;
            if policy
                .allows_outbound(&sender, recipient, view.stanza_type())
                .await
                .map_err(|_| RouterError::Unavailable)?
            {
                allowed.push(target.session);
            }
        }
        Ok(Some(allowed))
    }

    pub(crate) async fn route_generated_presence(
        &self,
        snapshot: Option<&RedbRead>,
        stanza: RoutedStanza<A>,
        tag: Option<SessionTag>,
        source: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let allowed_kind = match view.stanza_type() {
            StanzaType::Presence(
                PresenceType::Available
                | PresenceType::Unavailable
                | PresenceType::Subscribe
                | PresenceType::Subscribed
                | PresenceType::Unsubscribe
                | PresenceType::Unsubscribed,
            ) => true,
            StanzaType::Presence(_) => tag.is_some(),
            _ => false,
        };
        if self.destination(to) != Destination::Account || !allowed_kind {
            return Err(RouterError::InvalidTarget);
        }
        if source.is_some_and(|source| !source.is_alive())
            || !self.presence_allowed(snapshot, &stanza).await?
        {
            return Ok(());
        }
        let allowed = self.presence_recipient_filter(snapshot, &stanza).await?;
        match self
            .local
            .deliver_filtered_presence(stanza, tag, allowed.as_deref(), source)
            .await
        {
            Ok(()) | Err(RouterError::NotFound | RouterError::Busy) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn route_current_presence(
        &self,
        source: &AccountKey,
        target: &str,
        scope: DeliveryScope,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        let (component, remote) = self.roster_presence_route(source, target, scope)?;
        for delivery in self.local.presence_snapshot(source).await? {
            let stanza = self.readdress(&delivery.stanza, target)?;
            self.route_roster_presence(
                stanza,
                component,
                remote,
                snapshot,
                delivery.source.as_ref(),
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn probe_presence(
        &self,
        requester: &SessionHandle<A>,
        request: &RoutedStanza<A>,
        subscribed: bool,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        let view = request.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let (observer, target) = presence_peers(&view)?;
        if !self.is_local_host(target.domainpart()) {
            return Err(RouterError::RemoteUnsupported);
        }
        if !requester.matches(observer) {
            return Err(RouterError::InvalidTarget);
        }
        let deliveries = self.probe_remote(request, subscribed, snapshot).await?;
        self.local.deliver_probe(requester, deliveries).await
    }

    pub(crate) async fn probe_remote(
        &self,
        request: &RoutedStanza<A>,
        subscribed: bool,
        snapshot: Option<&RedbRead>,
    ) -> Result<Vec<PresenceDelivery<A>>, RouterError> {
        let deliveries = self.local.probe_candidates(request, subscribed).await?;
        let Some(snapshot) = snapshot else {
            return Ok(deliveries);
        };
        let mut allowed = Vec::with_capacity(deliveries.len());
        for delivery in deliveries {
            if self
                .presence_allowed(Some(snapshot), &delivery.stanza)
                .await?
            {
                allowed.push(delivery);
            }
        }
        Ok(allowed)
    }

    pub(crate) async fn current_presence(
        &self,
        source: &AccountKey,
        observer: JidRef<'_>,
        snapshot: Option<&RedbRead>,
    ) -> Result<Vec<PresenceDelivery<A>>, RouterError> {
        let current = self.local.presence_snapshot(source).await?;
        let mut stanzas = Vec::with_capacity(current.len());
        for delivery in current {
            if let Some(snapshot) = snapshot {
                let view = delivery
                    .stanza
                    .resolve()
                    .map_err(|_| RouterError::Unavailable)?;
                let from = view
                    .from()
                    .map_err(|_| RouterError::Unavailable)?
                    .ok_or(RouterError::InvalidTarget)?;
                let policy = PresencePolicy {
                    router: self,
                    snapshot,
                };
                if !policy
                    .allows(from, observer, view.stanza_type())
                    .await
                    .map_err(|_| RouterError::Unavailable)?
                {
                    continue;
                }
            }
            stanzas.push(PresenceDelivery {
                stanza: self.readdress(&delivery.stanza, observer.bare().as_str())?,
                source: delivery.source,
            });
        }
        Ok(stanzas)
    }

    /// Copies into a private arena so that each queue charges and releases its stanza independently.
    fn readdress(
        &self,
        stanza: &RoutedStanza<A>,
        target: &str,
    ) -> Result<RoutedStanza<A>, RouterError> {
        let mut arena = Arena::try_new_in(Default::default(), self.local.allocator())
            .map_err(|_| RouterError::Unavailable)?;
        let target = Jid::parse_in(target, &mut arena).map_err(|_| RouterError::InvalidTarget)?;
        let stanza = stanza
            .resolve()
            .map_err(|_| RouterError::Unavailable)?
            .to_builder_in(&mut arena)
            .map_err(|_| RouterError::Unavailable)?
            .to(Some(target))
            .map_err(|_| RouterError::Unavailable)?
            .build()
            .map_err(|_| RouterError::Unavailable)?;
        Ok(RoutedStanza::from_parts(stanza, arena))
    }

    fn roster_presence_route(
        &self,
        source: &AccountKey,
        target: &str,
        scope: DeliveryScope,
    ) -> Result<(bool, bool), RouterError> {
        let domain = bare_jid_domain(target);
        let remote = !self.hosts.is_local_host(domain);
        let component = scope.allows_components() && self.is_component_domain(domain);
        if !self.hosts.is_local_host(source.domain())
            || (remote && !component && !self.federation_enabled())
        {
            return Err(RouterError::RemoteUnsupported);
        }
        Ok((component, remote))
    }

    pub(crate) async fn route_unavailable_presence(
        &self,
        source: &AccountKey,
        target: &str,
        scope: DeliveryScope,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        let (component, remote) = self.roster_presence_route(source, target, scope)?;
        for stanza in self.local.withdrawal_snapshot(source).await? {
            let mut arena = Arena::try_new_in(Default::default(), self.local.allocator())
                .map_err(|_| RouterError::Unavailable)?;
            let from = stanza
                .resolve()
                .map_err(|_| RouterError::Unavailable)?
                .from()
                .map_err(|_| RouterError::Unavailable)?
                .ok_or(RouterError::Unavailable)?;
            let from =
                Jid::parse_in(from.as_str(), &mut arena).map_err(|_| RouterError::Unavailable)?;
            let target =
                Jid::parse_in(target, &mut arena).map_err(|_| RouterError::InvalidTarget)?;
            let stanza = Stanza::builder_in(
                StanzaType::Presence(PresenceType::Unavailable),
                StanzaNamespace::Client,
                &mut arena,
            )
            .from(Some(from))
            .map_err(|_| RouterError::Unavailable)?
            .to(Some(target))
            .map_err(|_| RouterError::Unavailable)?
            .build()
            .map_err(|_| RouterError::Unavailable)?;
            let stanza = RoutedStanza::from_parts(stanza, arena);
            self.route_roster_presence(stanza, component, remote, snapshot, None)
                .await?;
        }
        Ok(())
    }

    async fn route_roster_presence(
        &self,
        stanza: RoutedStanza<A>,
        component: bool,
        remote: bool,
        snapshot: Option<&RedbRead>,
        source: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        if !component && !remote {
            return self
                .route_generated_presence(snapshot, stanza, None, source)
                .await;
        }
        if !self.presence_allowed(snapshot, &stanza).await? {
            return Ok(());
        }
        self.route_external_roster_presence(stanza, component, source)
    }

    fn route_external_roster_presence(
        &self,
        stanza: RoutedStanza<A>,
        component: bool,
        source: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        if source.is_some_and(|source| !source.is_alive()) {
            return Ok(());
        }
        if component {
            match self.route_to_component(stanza) {
                Ok(())
                | Err(RouterError::Offline | RouterError::Busy | RouterError::NamespaceLimit) => {
                    Ok(())
                }
                Err(error) => Err(error),
            }
        } else {
            match self.route_remote_or_bounce(stanza) {
                Err(RouterError::Stopped) => Err(RouterError::Stopped),
                _ => Ok(()),
            }
        }
    }

    /// The audience filter has already checked external subscriber addresses.
    pub(crate) async fn broadcast_presence(
        &self,
        source: &RoutedStanza<A>,
        subscribers: &[RosterJid],
        snapshot: Option<&RedbRead>,
        liveness: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = source.resolve().map_err(|_| RouterError::Unavailable)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Presence(PresenceType::Available | PresenceType::Unavailable)
        ) {
            return Err(RouterError::InvalidTarget);
        }
        for subscriber in subscribers {
            if self.is_component_domain(subscriber.domain()) {
                continue;
            }
            let remote = !self.hosts.is_local_host(subscriber.domain());
            if remote && !self.federation_enabled() {
                continue;
            }
            let stanza = self.readdress(source, subscriber.as_str())?;
            if remote {
                self.route_external_roster_presence(stanza, false, liveness)?;
            } else {
                self.route_generated_presence(snapshot, stanza, None, liveness)
                    .await?;
            }
        }
        Ok(())
    }

    /// The audience filter has already checked component subscriber addresses.
    pub(crate) fn broadcast_component_presence(
        &self,
        source: &RoutedStanza<A>,
        subscribers: &[RosterJid],
        liveness: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = source.resolve().map_err(|_| RouterError::Unavailable)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Presence(PresenceType::Available | PresenceType::Unavailable)
        ) {
            return Err(RouterError::InvalidTarget);
        }
        for subscriber in subscribers {
            if self.is_component_domain(subscriber.domain()) {
                let stanza = self.readdress(source, subscriber.as_str())?;
                self.route_external_roster_presence(stanza, true, liveness)?;
            }
        }
        Ok(())
    }

    /// Absent or busy recipients and local domain-only targets are not errors.
    pub(crate) async fn route_directed_presence(
        &self,
        stanza: RoutedStanza<A>,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        if !self.presence_allowed(snapshot, &stanza).await? {
            return Ok(());
        }
        let full = {
            let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
            if !matches!(view.stanza_type(), StanzaType::Presence(_)) {
                return Err(RouterError::InvalidTarget);
            }
            let to = view
                .to()
                .map_err(|_| RouterError::InvalidTarget)?
                .ok_or(RouterError::InvalidTarget)?;
            match self.destination(to) {
                Destination::Resource => true,
                Destination::Account => false,
                Destination::Remote if self.federation_enabled() => {
                    return match self.route_remote_or_bounce(stanza) {
                        Err(RouterError::Stopped) => Err(RouterError::Stopped),
                        _ => Ok(()),
                    };
                }
                Destination::Server
                | Destination::ServerResource
                | Destination::Service
                | Destination::Remote => {
                    return Ok(());
                }
            }
        };
        let delivered = if full {
            self.local.deliver_full(stanza).await
        } else {
            self.route_generated_presence(snapshot, stanza, None, None)
                .await
        };
        match delivered {
            Ok(()) | Err(RouterError::NotFound | RouterError::Busy) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn send_directed<'r>(
        &self,
        source: &RoutedStanza<A>,
        recipients: impl IntoIterator<Item = &'r str>,
        snapshot: Option<&RedbRead>,
    ) -> Result<(), RouterError> {
        let view = source.resolve().map_err(|_| RouterError::Unavailable)?;
        for recipient in recipients {
            let mut arena = Arena::try_new_in(Default::default(), self.local.allocator())
                .map_err(|_| RouterError::Unavailable)?;
            let Ok(target) = Jid::parse_in(recipient, &mut arena) else {
                continue;
            };
            let stanza = view
                .to_builder_in(&mut arena)
                .map_err(|_| RouterError::Unavailable)?
                .to(Some(target))
                .map_err(|_| RouterError::Unavailable)?
                .build()
                .map_err(|_| RouterError::Unavailable)?;
            self.route_directed_presence(RoutedStanza::from_parts(stanza, arena), snapshot)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn retire_tagged(
        &self,
        account: &AccountKey,
        tag: SessionTag,
    ) -> Result<(), RouterError> {
        if !self.hosts.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.retire_tagged(account, tag).await
    }

    #[cfg(test)]
    pub(crate) async fn copy_to_tagged(
        &self,
        account: &AccountKey,
        tag: SessionTag,
        holders: &[SessionId],
        build: CopyFactory<'_, A>,
    ) -> Result<(), RouterError> {
        self.copy_to_tagged_for(account, tag, holders, None, None, build)
            .await
    }

    pub(crate) async fn copy_to_tagged_for(
        &self,
        account: &AccountKey,
        tag: SessionTag,
        holders: &[SessionId],
        allowed: Option<&[SessionId]>,
        copied: Option<&CopiedSessions>,
        build: CopyFactory<'_, A>,
    ) -> Result<(), RouterError> {
        if !self.hosts.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        let mut sessions = self.local.tagged_sessions(account, tag, holders).await?;
        if let Some(allowed) = allowed {
            sessions.retain(|(_, token)| allowed.contains(&SessionId::new(*token)));
        }
        if sessions.is_empty() {
            return Ok(());
        }
        let targets: Vec<_> = sessions
            .iter()
            .map(|(resource, _)| format!("{}/{resource}", account.as_str()))
            .collect();
        let targets: Vec<_> = targets.iter().map(String::as_str).collect();
        let stanzas = build(&targets).map_err(|_| RouterError::Unavailable)?;
        if stanzas.is_empty() {
            return Ok(());
        }
        if stanzas.len() != targets.len() {
            return Err(RouterError::InvalidTarget);
        }
        for (stanza, target) in stanzas.iter().zip(targets) {
            validate_target(stanza, target)?;
        }
        if let Some(copied) = copied {
            let sessions = sessions.iter().map(|(_, token)| SessionId::new(*token));
            copied.lock().extend(sessions);
        }
        let copies = sessions
            .into_iter()
            .zip(stanzas)
            .map(|((resource, token), stanza)| (resource, token, stanza))
            .collect();
        self.local.deliver_copies(account, tag, copies).await
    }

    /// The builder must use the supplied full JID and must not block the calling thread.
    /// A build failure retires all tagged sessions. A mailbox failure retires its session.
    pub(crate) async fn route_to_tagged(
        &self,
        account: &AccountKey,
        tag: SessionTag,
        build: impl FnMut(&str) -> Result<RoutedStanza<A>, RouterError> + Send + 'static,
    ) -> Result<(), RouterError> {
        if !self.hosts.is_local_host(account.domain()) {
            return Err(RouterError::RemoteUnsupported);
        }
        self.local.deliver_to_tagged(account, tag, build).await
    }
}

fn validate_target<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    expected: &str,
) -> Result<(), RouterError> {
    let target = stanza
        .resolve()
        .map_err(|_| RouterError::InvalidTarget)?
        .to()
        .map_err(|_| RouterError::InvalidTarget)?
        .ok_or(RouterError::InvalidTarget)?;
    if target.as_str() == expected {
        Ok(())
    } else {
        Err(RouterError::InvalidTarget)
    }
}

fn probe_current<A: ChunkAllocator>(
    request: &RoutedStanza<A>,
    presence: &RoutedStanza<A>,
    allocator: A,
) -> Result<RoutedStanza<A>, RouterError> {
    let mut arena =
        Arena::try_new_in(Default::default(), allocator).map_err(|_| RouterError::Unavailable)?;
    let observer = request
        .resolve()
        .map_err(|_| RouterError::InvalidTarget)?
        .from()
        .map_err(|_| RouterError::InvalidTarget)?
        .ok_or(RouterError::InvalidTarget)?;
    let to = Jid::parse_in(observer.as_str(), &mut arena).map_err(|_| RouterError::Unavailable)?;
    let stanza = presence
        .resolve()
        .map_err(|_| RouterError::Unavailable)?
        .to_builder_in(&mut arena)
        .and_then(|builder| builder.to(Some(to)))
        .and_then(|builder| builder.build())
        .map_err(|_| RouterError::Unavailable)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

fn probe_reply<A: ChunkAllocator>(
    request: &RoutedStanza<A>,
    from: &str,
    kind: PresenceType,
    id: Option<&str>,
    at: Option<SystemTime>,
    allocator: A,
) -> Result<RoutedStanza<A>, RouterError> {
    let mut arena =
        Arena::try_new_in(Default::default(), allocator).map_err(|_| RouterError::Unavailable)?;
    let view = request.resolve().map_err(|_| RouterError::InvalidTarget)?;
    let observer = view
        .from()
        .map_err(|_| RouterError::InvalidTarget)?
        .ok_or(RouterError::InvalidTarget)?;
    let to = Jid::parse_in(observer.as_str(), &mut arena).map_err(|_| RouterError::Unavailable)?;
    let from = Jid::parse_in(from, &mut arena).map_err(|_| RouterError::Unavailable)?;
    let delay = at
        .map(|at| {
            let seconds = at
                .duration_since(UNIX_EPOCH)
                .map_err(|_| RouterError::Unavailable)?
                .as_secs();
            let seconds = i64::try_from(seconds).map_err(|_| RouterError::Unavailable)?;
            let time = time::OffsetDateTime::from_unix_timestamp(seconds)
                .map_err(|_| RouterError::Unavailable)?;
            let mut stamp = [0; 20];
            let written = time
                .format_into(
                    &mut stamp.as_mut_slice(),
                    &time::format_description::well_known::Rfc3339,
                )
                .map_err(|_| RouterError::Unavailable)?;
            let stamp =
                std::str::from_utf8(&stamp[..written]).map_err(|_| RouterError::Unavailable)?;
            Element::builder_in("delay", "urn:xmpp:delay", &mut arena)
                .and_then(|builder| builder.attribute("stamp", "", stamp))
                .and_then(|builder| builder.build())
                .map_err(|_| RouterError::Unavailable)
        })
        .transpose()?;
    let mut builder = Stanza::builder_in(
        StanzaType::Presence(kind),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))
    .and_then(|builder| builder.to(Some(to)))
    .and_then(|builder| builder.id(id))
    .map_err(|_| RouterError::Unavailable)?;
    if let Some(delay) = delay {
        builder = builder.child(delay).map_err(|_| RouterError::Unavailable)?;
    }
    let stanza = builder.build().map_err(|_| RouterError::Unavailable)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

impl fmt::Display for RouterError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidTarget => "destination JID is invalid",
            Self::RemoteUnsupported => "remote routing is unavailable",
            Self::RemoteNotFound => "remote server was not found",
            Self::RemoteTimeout => "remote server timed out",
            Self::InvalidResource => "resource identifier is invalid",
            Self::ResourceLimit => "account resource limit reached",
            Self::NamespaceLimit => "stanza declares more namespaces than the next hop accepts",
            Self::DirectedPresenceLimit => "resource directed-presence recipient limit reached",
            Self::NotFound => "destination resource is not connected",
            Self::Offline => "destination account has no eligible resource",
            Self::Busy => "destination resource cannot accept a stanza",
            Self::Unavailable => "router cannot register a resource",
            Self::Stopped => "router has stopped",
        })
    }
}

impl std::error::Error for RouterError {}

fn presence_peers<'a>(
    view: &StanzaRef<'a, impl ArenaRead>,
) -> Result<(JidRef<'a>, JidRef<'a>), RouterError> {
    let from = view
        .from()
        .map_err(|_| RouterError::InvalidTarget)?
        .ok_or(RouterError::InvalidTarget)?;
    let to = view
        .to()
        .map_err(|_| RouterError::InvalidTarget)?
        .ok_or(RouterError::InvalidTarget)?;
    Ok((from, to))
}

fn bare_jid_domain(jid: &str) -> &str {
    jid.split_once('@').map_or(jid, |(_, domain)| domain)
}

fn presence_error_reply<A: ChunkAllocator + Clone>(
    source: &StanzaRef<'_, impl ArenaRead>,
    allocator: A,
    condition: StanzaErrorCondition,
    text: StanzaErrorText,
) -> Result<RoutedStanza<A>, RouterError> {
    let to = source
        .from()
        .map_err(|_| RouterError::Unavailable)?
        .map(|from| from.bare());
    let (reply, arena) = source
        .error_reply(
            &allocator,
            to,
            StanzaError::described(condition, None, text),
        )
        .map_err(|_| RouterError::Unavailable)?;
    Ok(RoutedStanza::from_parts(reply, arena))
}

#[cfg(test)]
mod tests;
