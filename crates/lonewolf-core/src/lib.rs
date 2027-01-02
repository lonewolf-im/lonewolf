// SPDX-License-Identifier: Apache-2.0

#![cfg_attr(
    test,
    expect(
        clippy::cognitive_complexity,
        reason = "Keep each test scenario and its assertions together."
    )
)]

#[cfg(not(unix))]
compile_error!("Lonewolf supports Unix targets only.");

use std::collections::BTreeMap;
use std::env;
use std::future::{Future, pending};
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use futures_channel::oneshot;
use futures_util::FutureExt as _;
use futures_util::future::{Either, join, join3, select};
use lonewolf_extension::{Extensions, HostSelection};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_util::core_dispatcher::CoreDispatcher;
use lonewolf_util::pool::PooledChunkAllocator;
use prometheus_client::registry::Registry;

mod account_deletion;
mod acme;
mod admission;
mod archive_expiry;
#[cfg(test)]
mod archive_fixtures;
mod c2s;
mod clock;
mod component;
pub mod config;
mod connection;
mod delivery;
mod error;
pub mod hosts;
mod lifecycle;
mod logging;
mod metrics;
mod node_admin;
mod order;
mod panic;
mod readiness;
#[cfg(test)]
mod retention_fixtures;
mod room_admin;
pub(crate) mod router;
mod s2s;
mod shutdown;
mod stages;
mod storage;
#[cfg(test)]
mod test_allocator;
#[cfg(test)]
mod test_ports;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod test_support;
#[cfg(test)]
mod test_time;
mod xml_stream;

use config::Config;
pub use error::RunError;
use hosts::Hosts;
use lifecycle::{ServiceJoin, Serving};
pub use router::RouterFailure;
use router::local::LocalRouter;
use router::{Router, ServiceRoute};
use storage::StoreRegistry;

const DISPATCH_QUEUE_CAPACITY: NonZeroUsize = NonZeroUsize::new(256).unwrap();
const WORKER_SHUTDOWN_GRACE: Duration = Duration::from_secs(30);
const SERVICE_CLOSE_GRACE: Duration = Duration::from_secs(5);
/// Bounds the time each stream has to write its queued stanzas when the server stops.
const STOP_FLUSH_GRACE: Duration = Duration::from_secs(2);

pub struct BuildInfo {
    pub version: &'static str,
    pub branch: &'static str,
    pub commit: &'static str,
}

/// Runs until SIGINT, SIGTERM, or a service failure.
///
/// Replaces the process panic hook and installs global logging. Worker threads
/// are joined and buffered logs are flushed before returning. Configuration
/// paths follow [`Config::load`]. `LONEWOLF_WORKER_COUNT` overrides the detected
/// parallelism and must be a positive integer.
///
/// # Errors
///
/// Returns [`RunError`] for invalid configuration, startup, service, or shutdown
/// failures. If service execution and worker shutdown both fail, the service
/// error wins.
///
/// # Panics
///
/// Panics if called from a panicking thread while installing the panic hook.
pub fn run(config_path: Option<&Path>, build: BuildInfo) -> Result<(), RunError> {
    run_with_extensions(config_path, build, Extensions::default())
}

/// Enabled extensions must have disjoint stanza routes.
pub fn run_with_extensions(
    config_path: Option<&Path>,
    build: BuildInfo,
    extensions: Extensions<Arc<PooledChunkAllocator>, RedbStorage>,
) -> Result<(), RunError> {
    run_internal(
        config_path,
        build,
        extensions,
        acme::LoadOptions::default(),
        #[cfg(feature = "test-support")]
        None,
    )
}

#[cfg(feature = "test-support")]
pub fn run_with_acme_clock(
    config_path: Option<&Path>,
    build: BuildInfo,
    clock: lonewolf_acme::test_support::TestClock,
) -> Result<(), RunError> {
    run_internal(
        config_path,
        build,
        Extensions::default(),
        acme::LoadOptions { clock: Some(clock) },
        None,
    )
}

fn run_internal(
    config_path: Option<&Path>,
    build: BuildInfo,
    mut extensions: Extensions<Arc<PooledChunkAllocator>, RedbStorage>,
    acme_options: acme::LoadOptions,
    #[cfg(feature = "test-support")] runtime_shutdown_state: Option<
        &mut test_support::RuntimeShutdownState,
    >,
) -> Result<(), RunError> {
    panic::init(&build);

    let config = Config::load(config_path).map_err(RunError::Config)?;
    let hosts =
        Hosts::new(&config.hosts, config.xmpp.default_host.as_deref()).map_err(RunError::Hosts)?;
    let worker_count = worker_count().map_err(RunError::WorkerCount)?;

    let (_logging_guard, dropped_logs) =
        logging::init(config.logging.level).map_err(RunError::Logging)?;
    let effective_uid = nix::unistd::geteuid();
    if effective_uid.is_root() {
        tracing::warn!(
            effective_uid = effective_uid.as_raw(),
            "lonewolf is running as root; use an unprivileged user"
        );
    }
    tracing::info!(
        version = build.version,
        branch = build.branch,
        commit = build.commit,
        "lonewolf is starting..."
    );
    let stanza_pool = Arc::new(
        PooledChunkAllocator::try_new(
            config
                .xmpp
                .stanza_pool_config(worker_count)
                .map_err(RunError::StanzaPool)?,
        )
        .map_err(RunError::StanzaPool)?,
    );
    tracing::info!(
        reserved_bytes = stanza_pool.config().total_bytes.get(),
        "stanza arena pool initialized"
    );

    {
        let mut stores = StoreRegistry::new(&config.storage);
        let account_store = config
            .account
            .storage
            .as_deref()
            .unwrap_or(&config.storage.default);
        let runtime = Runtime::new().map_err(RunError::Runtime)?;
        let dispatcher = CoreDispatcher::new(worker_count, DISPATCH_QUEUE_CAPACITY)
            .map_err(RunError::Dispatcher)?;
        tracing::info!(worker_count = worker_count.get(), "core dispatcher started");
        runtime.block_on(async {
            let mut stop_signal = pin!(shutdown::wait());
            let mut acme = None;
            let mut serving = Serving::new();
            #[cfg(feature = "test-support")]
            let mut observed_s2s_metrics = None;
            #[cfg(feature = "test-support")]
            let mut observed_component_metrics = None;
            #[cfg(feature = "test-support")]
            let mut observed_registry = None;
            let mut shutdown_deadline = None;
            let result = async {
                for factory in lonewolf_extension::builtin(build.version) {
                    extensions
                        .register_factory(factory)
                        .map_err(RunError::ExtensionCatalog)?;
                }
                let selections: Vec<HostSelection<'_>> = config
                    .hosts
                    .iter()
                    .map(|(domain, host)| HostSelection {
                        domain,
                        extensions: &host.extensions,
                        options: &host.options,
                    })
                    .collect();
                let mut enabled_extensions =
                    extensions
                        .enable(&selections)
                        .map_err(|error| RunError::Extensions {
                            host: error.host,
                            source: error.source,
                        })?;
                let mut services = BTreeMap::new();
                let mut service_owners = BTreeMap::new();
                for (owner, registry) in &enabled_extensions {
                    for (domain, handler) in registry.services() {
                        if hosts.is_local_host(domain) || services.contains_key(domain) {
                            return Err(RunError::ServiceDomain {
                                domain: domain.clone(),
                            });
                        }
                        if config.s2s.routes.contains_key(domain) {
                            return Err(RunError::ServiceRoute {
                                domain: domain.clone(),
                            });
                        }
                        services.insert(
                            domain.clone(),
                            ServiceRoute::extension(
                                Arc::from(domain.as_str()),
                                Arc::clone(handler),
                            ),
                        );
                        service_owners.insert(domain.clone(), owner.clone());
                        tracing::info!(service_domain = %domain, "service registered");
                    }
                }
                hosts.set_service_owners(service_owners);
                match startup_until_signal(
                    acme::supervise("load", acme_options.load(&config, hosts.clone())),
                    stop_signal.as_mut(),
                    &mut shutdown_deadline,
                )
                .await?
                {
                    Some(loaded) => acme = loaded,
                    None => return Ok(None),
                }
                let storage = stores.storage(account_store)?;
                for registry in enabled_extensions.values() {
                    for (_, observer) in registry.session_observers() {
                        observer.start(&storage);
                    }
                    for (domain, handler) in registry.services() {
                        handler.start(domain, &storage).await.map_err(|source| {
                            RunError::ServiceStart {
                                domain: domain.clone(),
                                source,
                            }
                        })?;
                    }
                }
                let mut server_metrics = metrics::ServerMetrics::new(&build, dropped_logs);
                let mut collected = Vec::new();
                for (_, handler) in enabled_extensions.values().flat_map(|registry| registry.services()) {
                    if collected.iter().any(|seen| Arc::ptr_eq(*seen, handler)) {
                        continue;
                    }
                    collected.push(handler);
                    if let Some(collector) = handler.collector() {
                        server_metrics.registry().register_collector(collector);
                    }
                }
                let mut collected = Vec::new();
                for source in enabled_extensions
                    .values()
                    .flat_map(|registry| registry.collectors())
                {
                    if collected.iter().any(|seen| Arc::ptr_eq(*seen, source)) {
                        continue;
                    }
                    collected.push(source);
                    server_metrics.registry().register_collector(source.collector());
                }
                server_metrics.registry().register_collector(Box::new(
                    metrics::StorageCollector::new(
                        stores
                            .opened()
                            .map(|(name, storage)| (name.to_owned(), storage.clone()))
                            .collect(),
                    ),
                ));
                server_metrics.registry().register_collector(Box::new(
                    metrics::StanzaPoolCollector::new(Arc::clone(&stanza_pool)),
                ));
                let expiry_metrics = metrics::ExpiryMetrics::default();
                expiry_metrics.register(server_metrics.registry());
                let retention = enabled_extensions
                    .values()
                    .flat_map(|registry| registry.archive_retention())
                    .cloned()
                    .collect::<archive_expiry::RetentionTimes>();
                if let Some(acme) = &acme {
                    server_metrics
                        .registry()
                        .register_collector(Box::new(metrics::AcmeCollector::new(acme.status())));
                }
                let s2s_metrics = if config.s2s.enabled
                    && config.hosts.keys().any(|domain| hosts.federates(domain))
                {
                    let metrics = s2s::metrics::S2sMetrics::new(config.s2s.listeners.len());
                    metrics.register(server_metrics.registry());
                    Some(metrics)
                } else {
                    tracing::info!(
                        reason = if config.s2s.enabled {
                            "no_federating_host"
                        } else {
                            "disabled"
                        },
                        "s2s federation inactive"
                    );
                    None
                };
                let s2s_connections = s2s_metrics
                    .as_ref()
                    .map(|_| Arc::new(s2s::connections::ConnectionRegistry::default()));
                let component_metrics = if !config.components.domains.is_empty() {
                    let metrics = component::metrics::ComponentMetrics::new(
                        config.components.listeners.len(),
                        config.components.domains.len(),
                    );
                    metrics.register(server_metrics.registry());
                    Some(metrics)
                } else {
                    None
                };
                if let Some(metrics) = &component_metrics {
                    let secrets = component::credentials::load(&config.components)?;
                    let registry = component::registry::ComponentRegistry::new(
                        &config.components,
                        secrets,
                        &config.limits.components,
                        Arc::clone(metrics),
                    );
                    for (domain, configured) in &config.components.domains {
                        if hosts.is_local_host(domain) || services.contains_key(domain) {
                            return Err(RunError::ServiceDomain { domain: domain.clone() });
                        }
                        services.insert(
                            domain.clone(),
                            ServiceRoute::component(Arc::from(domain.as_str()), registry.clone()),
                        );
                        if configured.discoverable {
                            let parent = component::service::discovery_parent(domain, config.hosts.keys().map(String::as_str));
                            if let Some(parent) = parent
                                && let Some(extensions) = enabled_extensions.get_mut(parent)
                            {
                                extensions.add_service_item(domain);
                            }
                        }
                        tracing::info!(component_domain = %domain, "component domain registered");
                    }
                    serving.components = Some(registry);
                }
                #[cfg(feature = "test-support")]
                if runtime_shutdown_state.is_some() {
                    observed_s2s_metrics = s2s_metrics.as_ref().map(Arc::clone);
                    observed_component_metrics = component_metrics.as_ref().map(Arc::clone);
                }
                let metrics_server = if config.metrics.enabled {
                    Some(
                        lonewolf_metrics::MetricsServer::bind(config.metrics.address)
                            .await
                            .map_err(RunError::Metrics)?,
                    )
                } else {
                    None
                };
                let (deleter, deletions) = account_deletion::channel();
                let (rooms, room_requests) = room_admin::channel();
                let (nodes, node_requests) = node_admin::channel();
                let admin = if config.admin.enabled {
                    Some(
                        lonewolf_admin::Server::bind(
                            &config.admin.socket_path,
                            storage.clone(),
                            deleter,
                            s2s_connections.clone().map(|registry| {
                                registry as Arc<dyn lonewolf_admin::S2sConnections>
                            }),
                            Some(rooms as Arc<dyn lonewolf_admin::ConferenceRooms>),
                            Some(nodes as Arc<dyn lonewolf_admin::EventingNodes>),
                        )
                        .map_err(RunError::Admin)?,
                    )
                } else {
                    None
                };
                let s2s_peers = if let (Some(metrics), Some(connections)) =
                    (&s2s_metrics, &s2s_connections)
                {
                    let trust = hosts::peer_identity::PeerTrust::load(
                        &config.s2s.tls,
                        hosts.crypto_provider(),
                    )
                    .map_err(|error| RunError::S2s(io::Error::other(error)))?;
                    let resolver = Arc::new(s2s::dns::Resolver::new(&config.s2s).map_err(RunError::S2s)?);
                    let recheck_interval = hosts::revocation::RECHECK_INTERVAL;
                    #[cfg(feature = "test-support")]
                    let recheck_interval = test_support::s2s_revalidation_interval().unwrap_or(recheck_interval);
                    let peers = s2s::revocation::PeerVerification {
                        trust: Arc::clone(&trust),
                        revocation: s2s::revocation::PeerRevocation::new(&config.s2s, &config.limits.s2s, trust, Arc::clone(&resolver), Arc::clone(metrics), recheck_interval).map_err(|error| RunError::S2s(io::Error::other(error)))?,
                    };
                    serving.remote = Some(s2s::outbound::RemoteRouter::new(
                        hosts.clone(),
                        peers.clone(),
                        resolver,
                        &config.limits.s2s,
                        Arc::clone(&stanza_pool),
                        Arc::clone(metrics),
                        Arc::clone(connections),
                        config.s2s.bidirectional.then(|| s2s::outbound::BidiIngress {
                            storage: storage.clone(),
                        }),
                    ));
                    Some(peers)
                } else {
                    None
                };
                for domain in services.keys() {
                    let remote = serving.remote.is_some();
                    if remote && hosts.certificate_host_for(domain).is_some() {
                        tracing::info!(service_domain = %domain, "s2s service domain federates");
                    } else if remote && hosts.managed_services().any(|managed| managed == domain) {
                        tracing::info!(service_domain = %domain, "s2s service domain waits for its certificate");
                    } else {
                        tracing::info!(service_domain = %domain, "s2s service domain cannot federate");
                    }
                }
                let local = LocalRouter::with_options(
                    Arc::clone(&stanza_pool),
                    config
                        .limits
                        .c2s
                        .max_directed_presence_recipients_per_resource,
                    worker_count,
                );
                let serving_router = Router::new(hosts.clone(), local)
                    .with_extensions(enabled_extensions)
                    .with_services(services);
                let serving_router = if let Some(remote) = &serving.remote {
                    serving_router.with_remote(remote.clone())
                } else {
                    serving_router
                };
                let serving_router = serving.router.insert(serving_router);
                serving_router.register_metrics(server_metrics.registry());
                let router_handle = serving_router.handle();
                let deletion_router = router_handle.clone();
                let deletion_storage = storage.clone();
                let room_router = router_handle.clone();
                let room_storage = storage.clone();
                let node_router = router_handle.clone();
                let node_storage = storage.clone();
                let expiry_storage = storage.clone();
                serving.c2s = Some(
                    c2s::Listeners::start(
                        &config.c2s,
                        &config.limits.c2s,
                        hosts.clone(),
                        storage.clone(),
                        router_handle.clone(),
                        &dispatcher.handle(),
                        Arc::clone(&stanza_pool),
                        server_metrics.registry(),
                    )
                    .await
                    .map_err(|failure| {
                        shutdown_deadline = Some(failure.deadline);
                        RunError::C2s(failure.error)
                    })?.into_inner(),
                );
                if let (Some(metrics), Some(peers), Some(connections)) =
                    (s2s_metrics, s2s_peers, s2s_connections)
                {
                    serving.s2s = Some(
                        s2s::inbound::S2sListeners::start(
                            &config.s2s,
                            &config.limits.s2s,
                            hosts.clone(),
                            peers,
                            &dispatcher.handle(),
                            s2s::ingress::IngressServices {
                                router: router_handle.clone(),
                                storage: storage.clone(),
                                allocator: Arc::clone(&stanza_pool),
                            },
                            metrics,
                            connections,
                        )
                        .await
                        .map_err(|failure| {
                            shutdown_deadline = Some(failure.deadline);
                            RunError::S2s(failure.error)
                        })?.into_inner(),
                    );
                }
                if let (Some(metrics), Some(registry)) = (component_metrics, serving.components.as_ref()) {
                    serving.component = Some(component::ComponentListeners::start(
                        &config.components, &config.limits.components, hosts, registry.clone(), &dispatcher.handle(),
                        component::ComponentServices { router: router_handle, storage, allocator: Arc::clone(&stanza_pool) }, metrics,
                    ).await.map_err(|failure| {
                        shutdown_deadline = Some(failure.deadline);
                        RunError::Component(failure.error)
                    })?);
                }
                let registry = server_metrics.into_registry();
                #[cfg(feature = "test-support")]
                if runtime_shutdown_state.is_some() {
                    observed_registry = Some(Arc::clone(&registry));
                }
                Ok(Some(Box::pin(run_services(
                    BackgroundServices {
                        admin,
                        metrics: metrics_server.map(|server| (server, registry)),
                        acme: acme.as_mut(),
                        expiry: Some((expiry_storage, retention, expiry_metrics)),
                    },
                    &mut serving,
                    &mut shutdown_deadline,
                    stop_signal.as_mut(),
                    join3(
                        account_deletion::run(
                            deletions,
                            &deletion_storage,
                            &deletion_router,
                            &stanza_pool,
                        ),
                        room_admin::run(room_requests, &room_storage, &room_router),
                        node_admin::run(
                            node_requests,
                            &node_storage,
                            &node_router,
                            &stanza_pool,
                        ),
                    )
                    .map(|((), (), ())| ()),
                ))
                .await))
            }
            .await;
            let deadline =
                shutdown_deadline.unwrap_or_else(|| Instant::now() + WORKER_SHUTDOWN_GRACE);
            let failure = match &result {
                Err(error) => Some(error),
                Ok(Some(services)) => services.primary.as_ref().err(),
                Ok(None) => None,
            };
            if let Some(RunError::Acme { phase, .. }) = failure {
                tracing::error!(phase, "ACME service failed");
            }
            serving.stop(deadline);
            let joined = serving.join(deadline, async {
                match acme.as_mut() {
                    Some(acme) => acme.drain(deadline).await,
                    None => Ok(()),
                }
            }).await;
            if let Ok(Some(services)) = &result
                && let Some(phase) = joined.acme_service_failure_phase(services)
            {
                tracing::error!(phase, "ACME service failed");
            }
            let stopped = dispatcher
                .shutdown_at(deadline)
                .await
                .map_err(RunError::DispatcherShutdown);
            if stopped.is_ok() {
                tracing::info!("core dispatcher stopped");
            }
            match result {
                Ok(Some(services)) => joined.normal(services, stopped),
                other => joined.startup(other.map(|_| ()), stopped),
            }?;
            #[cfg(feature = "test-support")]
            if let Some(destination) = runtime_shutdown_state {
                if let Some(metrics) = observed_s2s_metrics {
                    let mut state = metrics.shutdown_state();
                    if let Some(registry) = observed_registry {
                        let [connections, unauthenticated, sessions] = test_support::shutdown_gauges(&registry).map_err(RunError::Metrics)?;
                        state.c2s_connections = connections;
                        state.c2s_unauthenticated = unauthenticated;
                        state.router_sessions = sessions;
                    }
                    destination.s2s = Some(state);
                }
                destination.component = observed_component_metrics.map(|metrics| metrics.shutdown_state());
            }
            Ok(())
        })?;
    }

    tracing::info!("heading back to the den");
    Ok(())
}

async fn startup_until_signal<T>(
    load: impl Future<Output = Result<T, RunError>>,
    signal: impl Future<Output = io::Result<()>>,
    shutdown_deadline: &mut Option<Instant>,
) -> Result<Option<T>, RunError> {
    match select(pin!(signal), pin!(load)).await {
        Either::Left((result, _)) => {
            *shutdown_deadline = Some(Instant::now() + WORKER_SHUTDOWN_GRACE);
            result.map_err(RunError::Signal)?;
            Ok(None)
        }
        Either::Right((result, _)) => result.map(Some),
    }
}

struct BackgroundServices<'a> {
    admin: Option<lonewolf_admin::Server>,
    metrics: Option<(lonewolf_metrics::MetricsServer, Arc<Registry>)>,
    acme: Option<&'a mut acme::AcmeServices>,
    expiry: Option<(
        RedbStorage,
        archive_expiry::RetentionTimes,
        metrics::ExpiryMetrics,
    )>,
}

async fn run_services<A: ChunkAllocator + Clone>(
    background: BackgroundServices<'_>,
    serving: &mut Serving<A>,
    shutdown_deadline: &mut Option<Instant>,
    stop_signal: impl Future<Output = io::Result<()>>,
    admin_tasks: impl Future<Output = ()>,
) -> ServiceJoin {
    let BackgroundServices {
        admin,
        metrics,
        acme,
        expiry,
    } = background;
    let (stop_expiry, expiry_stopped) = oneshot::channel::<()>();
    let expiry_task = expiry.map(|(storage, retention, metrics)| {
        compio::runtime::spawn(archive_expiry::run(
            storage,
            retention,
            metrics,
            expiry_stopped.map(drop),
        ))
    });
    let readiness = readiness::message(
        serving
            .c2s
            .as_ref()
            .map_or(&[], |listeners| listeners.addresses()),
        serving.s2s.as_ref().map(|listeners| listeners.addresses()),
        serving
            .component
            .as_ref()
            .map(|listeners| listeners.addresses()),
        metrics.as_ref().map(|(server, _)| server.local_addr()),
    );
    let (stop_metrics, metrics_stopped) = oneshot::channel::<()>();
    let metrics_task = metrics.map(|(server, registry)| {
        compio::runtime::spawn(server.run(registry, async move {
            let _ = metrics_stopped.await;
        }))
    });
    let admin_enabled = admin.is_some();
    let (stop_admin, stopped) = oneshot::channel::<()>();
    // The admin service can wait for accepted deletions and room requests while it drains.
    let mut services = pin!(async move {
        let server = async move {
            match admin {
                Some(server) => server
                    .run(async move {
                        let _ = stopped.await;
                        Ok(())
                    })
                    .await
                    .map_err(RunError::Admin),
                None => pending().await,
            }
        };
        let (result, ()) = join(server, admin_tasks).await;
        result
    });
    let acme_enabled = acme.is_some();
    let (stop_acme, acme_stopped) = oneshot::channel::<Instant>();
    let acme_done = std::cell::Cell::new(false);
    let signalled = std::cell::Cell::new(false);
    let mut acme_service = pin!(async {
        match acme {
            Some(acme) => {
                let result = acme
                    .run(async { acme_stopped.await.unwrap_or_else(|_| Instant::now()) })
                    .await;
                acme_done.set(true);
                result
            }
            None => pending().await,
        }
    });
    let (primary, services_done) = {
        let router = &mut serving.router;
        let listeners = &mut serving.c2s;
        let s2s_listeners = &mut serving.s2s;
        let component_listeners = &mut serving.component;
        let external_shutdown = async {
            readiness::notify(&readiness);
            tracing::info!("waiting for stop signal... (press Ctrl+C to stop the server)");
            let external = async {
                let listener_failure = async {
                    let s2s_failure = async {
                        match s2s_listeners.as_mut() {
                            Some(listeners) => listeners.failure().await,
                            None => pending().await,
                        }
                    };
                    let c2s_failure = async {
                        match listeners.as_mut() {
                            Some(listeners) => listeners.failure().await,
                            None => pending().await,
                        }
                    };
                    let component_failure = async {
                        match component_listeners.as_mut() {
                            Some(listeners) => listeners.failure().await,
                            None => pending().await,
                        }
                    };
                    match select(
                        pin!(component_failure),
                        pin!(select(pin!(c2s_failure), pin!(s2s_failure))),
                    )
                    .await
                    {
                        Either::Left((error, _)) => RunError::Component(error),
                        Either::Right((Either::Left((error, _)), _)) => RunError::C2s(error),
                        Either::Right((Either::Right((error, _)), _)) => RunError::S2s(error),
                    }
                };
                match select(pin!(stop_signal), pin!(listener_failure)).await {
                    Either::Left((result, _)) => {
                        signalled.set(result.is_ok());
                        result.map_err(RunError::Signal)
                    }
                    Either::Right((error, _)) => Err(error),
                }
            };
            let router_failure = async {
                match router.as_mut() {
                    Some(router) => router.failure().await,
                    None => pending().await,
                }
            };
            match select(pin!(router_failure), pin!(external)).await {
                Either::Left((failure, _)) => {
                    tracing::error!(
                        component = "router",
                        shard_id = failure.shard_id,
                        reason = "panicked",
                        "router service failed"
                    );
                    Err(RunError::RouterFailed(failure))
                }
                Either::Right((result, _)) => result,
            }
        };
        let shutdown = async {
            match select(pin!(external_shutdown), acme_service.as_mut()).await {
                Either::Left((result, _)) | Either::Right((result, _)) => result,
            }
        };
        match select(services.as_mut(), pin!(shutdown)).await {
            Either::Left((result, _)) => (result, true),
            Either::Right((result, _)) => (result, false),
        }
    };
    drop(stop_expiry);
    let router_failure = serving.router_failure();
    let deadline = Instant::now() + WORKER_SHUTDOWN_GRACE;
    *shutdown_deadline = Some(deadline);
    if signalled.get() && router_failure.is_none() {
        serving.close_services(deadline).await;
    }
    serving.stop(deadline);
    let _ = stop_acme.send(deadline);
    drop(stop_admin);
    drop(stop_metrics);
    let mut outcome = ServiceJoin {
        primary,
        admin: Ok(()),
        metrics: Ok(()),
        acme: Ok(()),
        drain: Ok(()),
        router_failure,
    };
    let drain = async {
        let services = async {
            if !services_done && admin_enabled {
                services.await
            } else {
                Ok(())
            }
        };
        let metrics = async {
            match metrics_task {
                Some(task) => task
                    .await
                    .map_err(|_| RunError::Metrics(io::Error::other("metrics service panicked"))),
                None => Ok(()),
            }
        };
        let acme = async {
            if acme_enabled && !acme_done.get() {
                acme_service.await
            } else {
                Ok(())
            }
        };
        let expiry = async {
            if let Some(task) = expiry_task {
                // The panic hook has reported a panic of the task.
                let _ = task.await;
            }
        };
        let (((admin, metrics), acme), ()) =
            join(join(join(services, metrics), acme), expiry).await;
        outcome.admin = admin;
        outcome.metrics = metrics;
        outcome.acme = acme;
        Ok(())
    };
    outcome.drain = drain_services_until(deadline, router_failure, drain).await;
    outcome
}

async fn drain_services_until(
    deadline: Instant,
    router_failure: Option<router::RouterFailure>,
    drain: impl Future<Output = Result<(), RunError>>,
) -> Result<(), RunError> {
    shutdown::until_deadline(deadline, drain)
        .await
        .unwrap_or_else(|| {
            Err(match router_failure {
                Some(failure) => RunError::RouterFailed(failure),
                None => RunError::DispatcherShutdown(shutdown_timeout()),
            })
        })
}

fn shutdown_timeout() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "services exceeded shutdown deadline",
    )
}

fn worker_count() -> io::Result<NonZeroUsize> {
    match env::var("LONEWOLF_WORKER_COUNT") {
        Ok(value) => value.parse().map_err(|_| invalid_worker_count()),
        Err(env::VarError::NotPresent) => thread::available_parallelism(),
        Err(env::VarError::NotUnicode(_)) => Err(invalid_worker_count()),
    }
}

fn invalid_worker_count() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "LONEWOLF_WORKER_COUNT must be a positive integer",
    )
}

#[cfg(test)]
mod supervision_tests {
    use super::*;
    use router::RouterFailure;

    #[test]
    fn primary_acme_failure_survives_a_cleanup_deadline() -> io::Result<()> {
        Runtime::new()?.block_on(async {
            let primary = Err::<(), _>(RunError::Acme {
                phase: "manager",
                source: Box::new(lonewolf_acme::ManagerError::State(
                    lonewolf_acme::StateError::StateUncertain,
                )),
            });
            let result = primary.and(drain_services_until(Instant::now(), None, pending()).await);
            assert!(matches!(
                result,
                Err(RunError::Acme {
                    phase: "manager",
                    ..
                })
            ));
        });
        Ok(())
    }

    #[test]
    fn bounded_service_drain_keeps_observed_router_failure_primary() -> io::Result<()> {
        Runtime::new()?.block_on(async {
            let failure = RouterFailure { shard_id: 2 };
            let result = drain_services_until(Instant::now(), Some(failure), pending()).await;
            assert!(matches!(result, Err(RunError::RouterFailed(actual)) if actual == failure));
            let result = drain_services_until(Instant::now(), None, pending()).await;
            assert!(matches!(result, Err(RunError::DispatcherShutdown(error)) if error.kind() == io::ErrorKind::TimedOut));
        });
        Ok(())
    }

    #[test]
    fn bounded_service_drain_reports_a_ready_drain_as_finished_after_the_deadline() -> io::Result<()>
    {
        Runtime::new()?.block_on(async {
            let deadline = Instant::now();
            // An unbiased race reports a ready drain as late about half the time.
            for _ in 0..64 {
                let result = drain_services_until(deadline, None, std::future::ready(Ok(()))).await;
                assert!(result.is_ok(), "{result:?}");
            }
        });
        Ok(())
    }
}
