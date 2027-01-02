// SPDX-License-Identifier: Apache-2.0

//! These interfaces are not stable for independent crates.

#![cfg_attr(
    test,
    expect(
        clippy::cognitive_complexity,
        reason = "Keep each test scenario and its assertions together."
    )
)]

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::ChunkAllocator;
use serde::de::DeserializeOwned;

pub mod account;
pub mod archive;
mod avatar;
pub mod blocking;
pub mod bookmarks;
pub mod caps;
pub mod carbons;
pub mod delivery;
mod detached;
pub mod disco;
pub mod discovery;
mod gates;
pub mod iq;
pub mod mam;
pub mod message;
mod metrics;
pub mod muc;
pub mod observer;
pub mod offline;
pub mod pep;
pub mod ping;
pub mod policy;
pub mod presence;
pub mod private;
pub mod pubsub;
mod record;
mod retained;
pub mod roster;
pub mod service;
mod slots;
#[cfg(test)]
mod steps;
#[cfg(test)]
mod test_allocator;
mod time;
pub mod vcard;
pub mod version;

pub use slots::Slots;

/// Stored stanza bytes one replay page may hold; a larger single record fills a page alone.
pub const REPLAY_PAGE_BYTES: NonZeroUsize = NonZeroUsize::new(262_144).unwrap();

pub type ExtensionFuture<'a, T> = Pin<Box<dyn Future<Output = T> + 'a>>;

use account::AccountHandler;
use archive::ArchiveHandler;
use blocking::BlockingPresenceChange;
use delivery::{DeliveryFuture, DeliveryHandle};
use discovery::{AccountNodes, AccountNodesSlot, Discovery};
use iq::{IqRegistry, IqRequestKey, IqRoute};
use message::MessageHandler;
use observer::{ContactPresenceObserver, MessageObserver, SessionObserver};
use policy::PolicyHandler;
use presence::{PresenceDecorator, PresenceRegistry, PresenceRequestType};
use service::ServiceHandler;

/// Deliveries run after commit in storage-view order for the listed accounts.
/// A blocklist edit also reserves authorized local recipients whose visibility changes.
pub struct Effects<A> {
    pub accounts: Vec<AccountKey>,
    pub deliver: Deliver<A>,
    local_blocklist_edit: Option<Arc<BlockingPresenceChange>>,
}

pub type Deliver<A> = Box<dyn for<'d> FnOnce(&'d dyn DeliveryHandle<A>) -> DeliveryFuture<'d>>;

impl<A: ChunkAllocator> Effects<A> {
    pub fn new(
        accounts: Vec<AccountKey>,
        deliver: impl for<'d> FnOnce(&'d dyn DeliveryHandle<A>) -> DeliveryFuture<'d> + 'static,
    ) -> Self {
        Self {
            accounts,
            deliver: Box::new(deliver),
            local_blocklist_edit: None,
        }
    }

    pub fn local_blocklist_edit(&self) -> Option<&Arc<BlockingPresenceChange>> {
        self.local_blocklist_edit.as_ref()
    }

    pub fn none() -> Self {
        Self::new(Vec::new(), |_| Box::pin(async { Ok(()) }))
    }
}

/// A source of metrics that an extension owns.
pub trait CollectorSource: Send + Sync {
    fn collector(&self) -> Box<dyn prometheus_client::collector::Collector>;
}

/// One instance serves every host that enables it.
pub trait Extension<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// The name hosts use to enable the extension, nonempty and without surrounding whitespace.
    fn name(&self) -> &'static str;

    /// Extensions that every host enabling this one must also enable.
    fn depends(&self) -> &'static [&'static str] {
        &[]
    }

    fn register(
        self: Arc<Self>,
        host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError>;
}

pub struct HostOptions<'a> {
    pub domain: &'a str,
    pub options: Option<&'a toml::Table>,
}

impl HostOptions<'_> {
    fn parse<T: DeserializeOwned>(&self) -> Result<Option<T>, OptionsError> {
        self.options
            .cloned()
            .map(toml::Table::try_into)
            .transpose()
            .map_err(|error| OptionsError {
                domain: self.domain.into(),
                reason: error.to_string(),
            })
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct OptionsError {
    pub domain: String,
    pub reason: String,
}

pub trait ExtensionFactory<A: ChunkAllocator, S: Storage>: Send + Sync {
    fn name(&self) -> &'static str;

    /// Builds the instance shared by every host in `hosts`.
    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError>;
}

pub struct HostSelection<'a> {
    pub domain: &'a str,
    pub extensions: &'a [String],
    pub options: &'a BTreeMap<String, toml::Table>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct EnableError {
    pub host: String,
    pub source: RegistrationError,
}

impl fmt::Display for EnableError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.source.fmt(formatter)
    }
}

impl Error for EnableError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.source)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum RegistrationError {
    InvalidExtensionName,
    DuplicateExtension(&'static str),
    UnknownExtension(String),
    DuplicateRoute(IqRoute),
    InvalidQueryRoute(IqRoute),
    DuplicateIqDestinationRule(IqRequestKey),
    DuplicatePresenceRoute(PresenceRequestType),
    DuplicatePresenceDecoration {
        name: &'static str,
        namespace: &'static str,
    },
    DuplicateMessageHandler,
    DuplicateArchiveHandler,
    DuplicateArchiveRetention(String),
    DuplicateAccountNodes,
    InvalidServiceDomain(String),
    DuplicateService(String),
    MissingDependency {
        extension: &'static str,
        dependency: &'static str,
    },
    InvalidOptions {
        extension: &'static str,
        reason: String,
    },
    OptionsWithoutExtension(String),
    UnknownOptions(String),
}

impl fmt::Display for RegistrationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidExtensionName => {
                formatter.write_str("extension name must be nonempty and trimmed")
            }
            Self::DuplicateExtension(name) => {
                write!(formatter, "extension {name:?} appears more than once")
            }
            Self::UnknownExtension(name) => write!(formatter, "unknown extension {name:?}"),
            Self::DuplicateRoute(route) => write!(formatter, "conflicting IQ route {route:?}"),
            Self::InvalidQueryRoute(route) => {
                write!(formatter, "read-only IQ route {route:?} must answer a set")
            }
            Self::DuplicateIqDestinationRule(key) => {
                write!(formatter, "conflicting IQ destination rule {key:?}")
            }
            Self::DuplicatePresenceRoute(route) => {
                write!(formatter, "conflicting presence route {route:?}")
            }
            Self::DuplicatePresenceDecoration { name, namespace } => write!(
                formatter,
                "conflicting presence decorations for {name:?} in {namespace:?}"
            ),
            Self::DuplicateMessageHandler => formatter.write_str("conflicting message handlers"),
            Self::DuplicateArchiveHandler => formatter.write_str("conflicting archive handlers"),
            Self::DuplicateArchiveRetention(domain) => write!(
                formatter,
                "the retention time of archives on {domain:?} is set twice"
            ),
            Self::DuplicateAccountNodes => {
                formatter.write_str("conflicting providers of account nodes")
            }
            Self::InvalidServiceDomain(domain) => {
                write!(formatter, "invalid service domain {domain:?}")
            }
            Self::DuplicateService(domain) => {
                write!(formatter, "service domain {domain:?} is registered twice")
            }
            Self::MissingDependency {
                extension,
                dependency,
            } => write!(
                formatter,
                "extension {extension:?} requires extension {dependency:?}"
            ),
            Self::InvalidOptions { extension, reason } => {
                write!(formatter, "invalid {extension} options: {reason}")
            }
            Self::OptionsWithoutExtension(name) => {
                write!(
                    formatter,
                    "options for {name:?} require enabling that extension"
                )
            }
            Self::UnknownOptions(name) => write!(formatter, "unknown host setting {name:?}"),
        }
    }
}

impl Error for RegistrationError {}

pub type RegisteredHandler<K, H> = (K, Arc<H>);
pub type RegisteredDecoration<A, S> = (
    &'static str,
    &'static str,
    &'static str,
    Arc<dyn PresenceDecorator<A, S>>,
);

pub struct ExtensionRegistry<A: ChunkAllocator, S: Storage> {
    iq: IqRegistry<A, S>,
    presence: PresenceRegistry<A, S>,
    messages: Option<Arc<dyn MessageHandler<A, S>>>,
    archive: Option<Arc<dyn ArchiveHandler<A>>>,
    archive_retention: Vec<(String, Duration)>,
    services: Vec<RegisteredHandler<String, dyn ServiceHandler<A, S>>>,
    discovery: Arc<Discovery>,
    account_nodes: AccountNodesSlot<A, S>,
    accounts: Vec<RegisteredHandler<&'static str, dyn AccountHandler<A, S>>>,
    every_host_accounts: Vec<RegisteredHandler<&'static str, dyn AccountHandler<A, S>>>,
    message_observers: Vec<RegisteredHandler<&'static str, dyn MessageObserver<A, S>>>,
    session_observers: Vec<RegisteredHandler<&'static str, dyn SessionObserver<A, S>>>,
    contact_presence_observers:
        Vec<RegisteredHandler<&'static str, dyn ContactPresenceObserver<A, S>>>,
    presence_decorations: Vec<RegisteredDecoration<A, S>>,
    policies: Vec<RegisteredHandler<&'static str, dyn PolicyHandler<S>>>,
    stream_features: String,
    collectors: Vec<Arc<dyn CollectorSource>>,
    enabled: Vec<&'static str>,
}

impl<A: ChunkAllocator, S: Storage> Default for ExtensionRegistry<A, S> {
    fn default() -> Self {
        Self {
            iq: IqRegistry::default(),
            presence: PresenceRegistry::default(),
            messages: None,
            archive: None,
            archive_retention: Vec::new(),
            services: Vec::new(),
            discovery: Arc::new(Discovery::default()),
            account_nodes: AccountNodesSlot::default(),
            accounts: Vec::new(),
            every_host_accounts: Vec::new(),
            policies: Vec::new(),
            message_observers: Vec::new(),
            session_observers: Vec::new(),
            contact_presence_observers: Vec::new(),
            presence_decorations: Vec::new(),
            stream_features: String::new(),
            collectors: Vec::new(),
            enabled: Vec::new(),
        }
    }
}

impl<A: ChunkAllocator, S: Storage> ExtensionRegistry<A, S> {
    pub fn iq(&self) -> &IqRegistry<A, S> {
        &self.iq
    }

    pub fn presence(&self) -> &PresenceRegistry<A, S> {
        &self.presence
    }

    pub fn archive(&self) -> Option<&Arc<dyn ArchiveHandler<A>>> {
        self.archive.as_ref()
    }

    /// How long the archives of each registered domain keep an entry.
    pub fn archive_retention(&self) -> &[(String, Duration)] {
        &self.archive_retention
    }

    pub fn messages(&self) -> Option<&Arc<dyn MessageHandler<A, S>>> {
        self.messages.as_ref()
    }

    pub fn services(&self) -> &[RegisteredHandler<String, dyn ServiceHandler<A, S>>] {
        &self.services
    }

    pub fn discovery(&self) -> &Arc<Discovery> {
        &self.discovery
    }

    pub fn account_nodes(&self) -> Option<&Arc<dyn AccountNodes<A, S>>> {
        self.account_nodes.get()
    }

    /// Lists a service domain in this host's discovery items.
    pub fn add_service_item(&mut self, domain: &str) {
        Arc::make_mut(&mut self.discovery).add_service(domain);
    }

    pub fn account_handlers(&self) -> &[RegisteredHandler<&'static str, dyn AccountHandler<A, S>>] {
        &self.accounts
    }

    pub fn every_host_account_handlers(
        &self,
    ) -> &[RegisteredHandler<&'static str, dyn AccountHandler<A, S>>] {
        &self.every_host_accounts
    }

    pub fn message_observers(
        &self,
    ) -> &[RegisteredHandler<&'static str, dyn MessageObserver<A, S>>] {
        &self.message_observers
    }

    pub fn session_observers(
        &self,
    ) -> &[RegisteredHandler<&'static str, dyn SessionObserver<A, S>>] {
        &self.session_observers
    }

    pub fn contact_presence_observers(
        &self,
    ) -> &[RegisteredHandler<&'static str, dyn ContactPresenceObserver<A, S>>] {
        &self.contact_presence_observers
    }

    pub fn presence_decorations(&self) -> &[RegisteredDecoration<A, S>] {
        &self.presence_decorations
    }

    pub fn policies(&self) -> &[RegisteredHandler<&'static str, dyn PolicyHandler<S>>] {
        &self.policies
    }

    /// Hosts that share an extension instance list the same source.
    pub fn collectors(&self) -> &[Arc<dyn CollectorSource>] {
        &self.collectors
    }

    pub fn enabled(&self) -> &[&'static str] {
        &self.enabled
    }

    pub fn stream_features(&self) -> &str {
        &self.stream_features
    }
}

pub struct Extensions<A: ChunkAllocator, S: Storage> {
    available: BTreeMap<&'static str, Box<dyn ExtensionFactory<A, S>>>,
}

struct Shared<A: ChunkAllocator, S: Storage>(Arc<dyn Extension<A, S>>);

impl<A: ChunkAllocator, S: Storage> ExtensionFactory<A, S> for Shared<A, S> {
    fn name(&self) -> &'static str {
        self.0.name()
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        if let Some(host) = hosts.iter().find(|host| host.options.is_some()) {
            return Err(OptionsError {
                domain: host.domain.into(),
                reason: "this extension has no options".into(),
            });
        }
        Ok(Arc::clone(&self.0))
    }
}

/// `server_version` is the release that software version replies report.
pub fn builtin<A: ChunkAllocator + Clone, S: Storage>(
    server_version: &'static str,
) -> [Box<dyn ExtensionFactory<A, S>>; 12] {
    let bookmarks = Arc::<bookmarks::Link<A, S>>::default();
    let avatars = Arc::<avatar::AvatarLink<A, S>>::default();
    [
        Box::new(roster::RosterFactory),
        Box::new(vcard::VCardFactory::linked(Arc::clone(&avatars))),
        Box::new(offline::OfflineFactory),
        Box::new(Shared(Arc::new(disco::Disco))),
        Box::new(Shared(Arc::new(ping::Ping))),
        Box::new(Shared(Arc::new(carbons::Carbons))),
        Box::new(version::VersionFactory::new(server_version)),
        Box::new(private::PrivateFactory::linked(Arc::clone(&bookmarks))),
        Box::new(Shared(Arc::new(blocking::Blocking))),
        Box::new(muc::MucFactory),
        Box::new(pep::PepFactory::linked(bookmarks, avatars)),
        Box::new(mam::MamFactory),
    ]
}

impl<A: ChunkAllocator, S: Storage> Default for Extensions<A, S> {
    fn default() -> Self {
        Self {
            available: BTreeMap::new(),
        }
    }
}

impl<A: ChunkAllocator, S: Storage> Extensions<A, S> {
    pub fn register(
        &mut self,
        extension: Arc<dyn Extension<A, S>>,
    ) -> Result<(), RegistrationError> {
        self.register_factory(Box::new(Shared(extension)))
    }

    pub fn register_factory(
        &mut self,
        factory: Box<dyn ExtensionFactory<A, S>>,
    ) -> Result<(), RegistrationError> {
        let name = factory.name();
        if name.is_empty() || name.trim() != name {
            return Err(RegistrationError::InvalidExtensionName);
        }
        if self.available.contains_key(name) {
            return Err(RegistrationError::DuplicateExtension(name));
        }
        self.available.insert(name, factory);
        Ok(())
    }

    pub fn enable(
        &self,
        hosts: &[HostSelection<'_>],
    ) -> Result<BTreeMap<String, ExtensionRegistry<A, S>>, EnableError> {
        for host in hosts {
            for name in host.options.keys() {
                let source = if !self.available.contains_key(name.as_str()) {
                    RegistrationError::UnknownOptions(name.clone())
                } else if !host.extensions.contains(name) {
                    RegistrationError::OptionsWithoutExtension(name.clone())
                } else {
                    continue;
                };
                return Err(EnableError {
                    host: host.domain.into(),
                    source,
                });
            }
        }
        let names = hosts
            .iter()
            .flat_map(|host| host.extensions.iter().map(String::as_str))
            .collect::<BTreeSet<_>>();
        let mut built = BTreeMap::new();
        for name in names {
            let selected = hosts
                .iter()
                .filter(|host| host.extensions.iter().any(|enabled| enabled == name))
                .map(|host| HostOptions {
                    domain: host.domain,
                    options: host.options.get(name),
                })
                .collect::<Vec<_>>();
            let (name, factory) =
                self.available
                    .get_key_value(name)
                    .ok_or_else(|| EnableError {
                        host: selected[0].domain.into(),
                        source: RegistrationError::UnknownExtension(name.into()),
                    })?;
            let extension = factory.build(&selected).map_err(|error| EnableError {
                host: error.domain,
                source: RegistrationError::InvalidOptions {
                    extension: name,
                    reason: error.reason,
                },
            })?;
            built.insert(*name, extension);
        }
        hosts
            .iter()
            .map(|host| {
                enable_host(
                    &built,
                    host.domain,
                    host.extensions.iter().map(String::as_str),
                )
                .map(|registry| (host.domain.into(), registry))
                .map_err(|source| EnableError {
                    host: host.domain.into(),
                    source,
                })
            })
            .collect()
    }

    pub fn enable_host<'a>(
        &self,
        host: &str,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<ExtensionRegistry<A, S>, RegistrationError> {
        let names = names.into_iter().map(str::to_owned).collect::<Vec<_>>();
        let mut enabled = self
            .enable(&[HostSelection {
                domain: host,
                extensions: &names,
                options: &BTreeMap::new(),
            }])
            .map_err(|error| error.source)?;
        Ok(enabled.remove(host).unwrap_or_default())
    }
}

fn enable_host<'a, A: ChunkAllocator, S: Storage>(
    available: &BTreeMap<&'static str, Arc<dyn Extension<A, S>>>,
    host: &str,
    names: impl IntoIterator<Item = &'a str>,
) -> Result<ExtensionRegistry<A, S>, RegistrationError> {
    let mut selected = Vec::new();
    let mut selected_names = BTreeSet::new();
    for name in names {
        let (name, extension) = available
            .get_key_value(name)
            .ok_or_else(|| RegistrationError::UnknownExtension(name.into()))?;
        if !selected_names.insert(*name) {
            return Err(RegistrationError::DuplicateExtension(name));
        }
        selected.push(extension);
    }
    for extension in &selected {
        for dependency in extension.depends() {
            if !selected_names.contains(dependency) {
                return Err(RegistrationError::MissingDependency {
                    extension: extension.name(),
                    dependency,
                });
            }
        }
    }
    let mut registry = ExtensionRegistry::default();
    for extension in selected {
        Arc::clone(extension).register(host, &mut Slots::new(&mut registry, extension.name()))?;
        registry.enabled.push(extension.name());
    }
    Ok(registry)
}

#[cfg(test)]
mod tests;
