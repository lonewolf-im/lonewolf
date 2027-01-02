// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use lonewolf_storage::Storage;
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator};
use lonewolf_xmpp::jid::Jid;

use crate::account::AccountHandler;
use crate::archive::ArchiveHandler;
use crate::discovery::{AccountNodes, AccountNodesSlot, DiscoScope, Identity};
use crate::iq::{IqDestinationRule, IqHandler, IqRequestKey, IqRoute, SessionIqHandler};
use crate::message::MessageHandler;
use crate::observer::{ContactPresenceObserver, MessageObserver, SessionObserver};
use crate::policy::PolicyHandler;
use crate::presence::{PresenceDecorator, PresenceHandler, PresenceRequestType};
use crate::service::ServiceHandler;
use crate::{CollectorSource, ExtensionRegistry, RegistrationError};

pub struct Slots<'r, A: ChunkAllocator, S: Storage> {
    registry: &'r mut ExtensionRegistry<A, S>,
    extension: &'static str,
}

impl<'r, A: ChunkAllocator, S: Storage> Slots<'r, A, S> {
    pub(crate) fn new(registry: &'r mut ExtensionRegistry<A, S>, extension: &'static str) -> Self {
        Self {
            registry,
            extension,
        }
    }

    pub fn iq(
        &mut self,
        route: IqRoute,
        handler: Arc<dyn IqHandler<A, S>>,
    ) -> Result<(), RegistrationError> {
        self.registry.iq.register(route, handler)
    }

    /// Registers a `set` route that the server answers from a read snapshot with `IqHandler::query`.
    /// `route.kind` must be `IqRequestType::Set`.
    pub fn iq_query(
        &mut self,
        route: IqRoute,
        handler: Arc<dyn IqHandler<A, S>>,
    ) -> Result<(), RegistrationError> {
        self.registry.iq.register_query(route, handler)
    }

    pub fn session_iq(
        &mut self,
        namespace: &'static str,
        name: &'static str,
        handler: Arc<dyn SessionIqHandler<A>>,
    ) -> Result<(), RegistrationError> {
        self.registry.iq.register_session(namespace, name, handler)
    }

    pub fn iq_destination(
        &mut self,
        key: IqRequestKey,
        rule: IqDestinationRule,
    ) -> Result<(), RegistrationError> {
        self.registry.iq.register_destination(key, rule)
    }

    pub fn presence(
        &mut self,
        kind: PresenceRequestType,
        handler: Arc<dyn PresenceHandler<A, S>>,
    ) -> Result<(), RegistrationError> {
        self.registry.presence.register(kind, handler)
    }

    /// Registers every stanza addressed to the normalized domain or a JID under it.
    pub fn service(
        &mut self,
        domain: &str,
        handler: Arc<dyn ServiceHandler<A, S>>,
    ) -> Result<(), RegistrationError> {
        let invalid = || RegistrationError::InvalidServiceDomain(domain.into());
        let mut arena = Arena::try_new(ArenaConfig::default()).map_err(|_| invalid())?;
        let jid = Jid::from_parts_in(None, domain, None, &mut arena).map_err(|_| invalid())?;
        if jid.resolve(&arena).map_err(|_| invalid())?.domainpart() != domain {
            return Err(invalid());
        }
        if self
            .registry
            .services
            .iter()
            .any(|(registered, _)| registered == domain)
        {
            return Err(RegistrationError::DuplicateService(domain.into()));
        }
        self.registry.services.push((domain.into(), handler));
        Arc::make_mut(&mut self.registry.discovery).add_service(domain);
        Ok(())
    }

    /// Registers the host's only offline fallback.
    pub fn offline(
        &mut self,
        handler: Arc<dyn MessageHandler<A, S>>,
    ) -> Result<(), RegistrationError> {
        if self.registry.messages.is_some() {
            return Err(RegistrationError::DuplicateMessageHandler);
        }
        self.registry.messages = Some(handler);
        Ok(())
    }

    pub fn stream_feature(&mut self, feature: &'static str) {
        self.registry.stream_features.push_str(feature);
    }

    pub fn archive(
        &mut self,
        handler: Arc<dyn ArchiveHandler<A>>,
    ) -> Result<(), RegistrationError> {
        if self.registry.archive.is_some() {
            return Err(RegistrationError::DuplicateArchiveHandler);
        }
        self.registry.archive = Some(handler);
        Ok(())
    }

    /// Sets how long the archives of `domain` keep an entry. A domain can be registered once.
    pub fn archive_retention(
        &mut self,
        domain: &str,
        retention: Duration,
    ) -> Result<(), RegistrationError> {
        let times = &mut self.registry.archive_retention;
        if times.iter().any(|(registered, _)| registered == domain) {
            return Err(RegistrationError::DuplicateArchiveRetention(domain.into()));
        }
        times.push((domain.into(), retention));
        Ok(())
    }

    pub fn message_observer(&mut self, handler: Arc<dyn MessageObserver<A, S>>) {
        self.registry
            .message_observers
            .push((self.extension, handler));
    }

    pub fn session_observer(&mut self, handler: Arc<dyn SessionObserver<A, S>>) {
        self.registry
            .session_observers
            .push((self.extension, handler));
    }

    pub fn contact_presence_observer(&mut self, handler: Arc<dyn ContactPresenceObserver<A, S>>) {
        self.registry
            .contact_presence_observers
            .push((self.extension, handler));
    }

    /// Claims a child of the available presence that the accounts of this host send.
    pub fn presence_decoration(
        &mut self,
        name: &'static str,
        namespace: &'static str,
        handler: Arc<dyn PresenceDecorator<A, S>>,
    ) -> Result<(), RegistrationError> {
        if self.registry.presence_decorations.iter().any(
            |(_, registered_name, registered_namespace, _)| {
                *registered_name == name && *registered_namespace == namespace
            },
        ) {
            return Err(RegistrationError::DuplicatePresenceDecoration { name, namespace });
        }
        self.registry
            .presence_decorations
            .push((self.extension, name, namespace, handler));
        Ok(())
    }

    pub fn policy(&mut self, handler: Arc<dyn PolicyHandler<S>>) {
        self.registry.policies.push((self.extension, handler));
    }

    /// Registers a metrics source. The server registers each distinct source once.
    pub fn collector(&mut self, source: Arc<dyn CollectorSource>) {
        self.registry.collectors.push(source);
    }

    pub fn disco_feature(&mut self, scope: DiscoScope, feature: &'static str) {
        Arc::make_mut(&mut self.registry.discovery).add_feature(scope, feature);
    }

    pub fn disco_identity(&mut self, scope: DiscoScope, identity: Identity) {
        Arc::make_mut(&mut self.registry.discovery).add_identity(scope, identity);
    }

    /// Registers what provides the nodes of this host's accounts to discovery and to the operator.
    pub fn account_nodes(
        &mut self,
        provider: Arc<dyn AccountNodes<A, S>>,
    ) -> Result<(), RegistrationError> {
        self.registry
            .account_nodes
            .set(provider)
            .map_err(|_| RegistrationError::DuplicateAccountNodes)
    }

    pub(crate) fn account_nodes_slot(&self) -> AccountNodesSlot<A, S> {
        Arc::clone(&self.registry.account_nodes)
    }

    /// Adds a handler that runs inside every account deletion transaction on this host.
    pub fn account(&mut self, handler: Arc<dyn AccountHandler<A, S>>) {
        self.registry.accounts.push((self.extension, handler));
    }

    /// Adds a handler that runs once per extension for the deletion of an account on any host of this server,
    /// and delivers after that account's sessions are retired. An extension uses this slot or `account`, never both.
    pub fn every_host_account(&mut self, handler: Arc<dyn AccountHandler<A, S>>) {
        self.registry
            .every_host_accounts
            .push((self.extension, handler));
    }
}
