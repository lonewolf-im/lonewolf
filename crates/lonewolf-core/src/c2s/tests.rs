// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::future::Future;
use std::net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr};
use std::num::NonZeroUsize;
use std::os::fd::AsRawFd;
use std::thread;

use compio::io::AsyncRead;
use compio::runtime::Runtime;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_util::core_dispatcher::CoreDispatcher;
use socket2::{Domain, Protocol, Socket, Type};

use super::*;
use crate::config::limits::{C2sLimitProfile, C2sLimits};
use crate::config::{AuthMechanisms, Config, TcpListenerConfig};
use crate::connection::{ListenerControl, bind, run_listener};
use crate::hosts::HostsError;
use crate::router::Router;
use crate::router::local::LocalRouter;
use crate::test_ports::{bind_released_listener, reserve_listener_address};
use crate::test_time::timeout;
use compio::net::TcpSocket;
use futures_channel::oneshot;
use futures_util::FutureExt as _;
use futures_util::stream::StreamExt as _;
use socket2::SockRef;
use std::future::pending;

type TestResult = Result<(), Box<dyn Error>>;
const TIMEOUT: Duration = Duration::from_secs(5);

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(timeout(TIMEOUT, test))?
}

fn dispatcher() -> io::Result<CoreDispatcher> {
    let two = NonZeroUsize::MIN.saturating_add(1);
    match CoreDispatcher::new(two, two) {
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => {
            CoreDispatcher::new(NonZeroUsize::MIN, two)
        }
        result => result,
    }
}

fn hosts() -> Result<Hosts, HostsError> {
    let config = Config::default();
    Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())
}

async fn router(hosts: &Hosts) -> io::Result<Router<GlobalChunkAllocator>> {
    let local = LocalRouter::new(GlobalChunkAllocator);
    Ok(Router::new(hosts.clone(), local))
}

fn auth() -> Result<(Arc<AuthService>, tempfile::TempDir), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("accounts.redb"))?;
    Ok((Arc::new(AuthService { storage }), directory))
}

async fn rejected_connection_metrics(
    admission: AdmissionLimits,
) -> Result<Vec<String>, Box<dyn Error>> {
    let dispatcher = dispatcher()?;
    let hosts = hosts()?;
    let router = router(&hosts).await?;
    let (auth, _directory) = auth()?;
    let metrics = crate::c2s::metrics::C2sMetrics::detached();
    let worker = metrics.worker(0, 0);
    let (ready, readiness) = oneshot::channel();
    let (stop, stopped) = oneshot::channel::<()>();
    let router_handle = router.handle();
    let task = dispatcher
        .handle()
        .dispatch_at(0, move |context| async move {
            let listener = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
            let _ = ready.send(listener.local_addr()?);
            let profile = C2sLimitProfile::default();
            run_listener(
                listener,
                context,
                ListenerControl {
                    stop: async move {
                        let _ = stopped.await;
                        Instant::now() + TIMEOUT
                    }
                    .boxed()
                    .shared(),
                    report_failure: async_channel::bounded(1).0,
                },
                ListenerKind::C2s,
                7,
                C2sAcceptor {
                    admission,
                    services: StreamServices {
                        hosts,
                        auth,
                        router: router_handle,
                    },
                    settings: StreamSettings::new(
                        AuthMechanisms::ALL,
                        &profile,
                        StreamTimeouts {
                            establishment: TIMEOUT,
                            authentication: TIMEOUT,
                            binding: TIMEOUT,
                        },
                        NonZeroUsize::MIN,
                        GlobalChunkAllocator,
                        worker.clone(),
                    ),
                    metrics: worker,
                },
            )
            .await
            .result
        })
        .await?;
    let mut client = TcpStream::connect(readiness.await?).await?;
    match client.read([0; 1]).await.0 {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ) => {}
        other => return Err(format!("rejected connection remained open: {other:?}").into()),
    }
    drop(stop);
    task.await??;
    dispatcher.shutdown(TIMEOUT).await?;
    router.shutdown().await?;
    Ok(metrics
        .render()?
        .lines()
        .filter(|line| line.starts_with("lonewolf_c2s_connections_rejected_total{"))
        .map(str::to_owned)
        .collect())
}

fn rejection_limits() -> AdmissionLimits {
    AdmissionLimits {
        attempts: Arc::new(AttemptLimiter::new(
            &C2sLimitProfile::default().connection_attempts_per_ip,
        )),
        connections: Arc::new(ConnectionLimiter::new(0)),
        unauthenticated: Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN)),
    }
}

#[test]
fn attempt_rejection_precedes_both_capacity_limits() -> TestResult {
    run_test(async {
        let admission = rejection_limits();
        let future = Instant::now() + Duration::from_secs(3600);
        for _ in 0..C2sLimitProfile::default()
            .connection_attempts_per_ip
            .burst
            .get()
        {
            assert!(matches!(
                admission
                    .attempts
                    .admit(Ipv4Addr::LOCALHOST.into(), future)
                    .await,
                Admission::Allowed
            ));
        }
        let UnauthenticatedAdmission::Allowed(_permit) =
            admission.unauthenticated.reserve(Instant::now()).await
        else {
            return Err("unauthenticated capacity unavailable".into());
        };
        assert_eq!(
            rejected_connection_metrics(admission).await?,
            [
                "lonewolf_c2s_connections_rejected_total{listener=\"0\",reason=\"connection_attempts_per_ip\"} 1"
            ]
        );
        Ok(())
    })
}

#[test]
fn unauthenticated_rejection_precedes_per_ip_capacity() -> TestResult {
    run_test(async {
        let admission = rejection_limits();
        let UnauthenticatedAdmission::Allowed(_permit) =
            admission.unauthenticated.reserve(Instant::now()).await
        else {
            return Err("unauthenticated capacity unavailable".into());
        };
        assert_eq!(
            rejected_connection_metrics(admission).await?,
            [
                "lonewolf_c2s_connections_rejected_total{listener=\"0\",reason=\"max_unauthenticated_connections\"} 1"
            ]
        );
        Ok(())
    })
}

#[test]
fn per_ip_rejection_releases_unauthenticated_permit() -> TestResult {
    run_test(async {
        let admission = rejection_limits();
        let unauthenticated = Arc::clone(&admission.unauthenticated);
        assert_eq!(
            rejected_connection_metrics(admission).await?,
            [
                "lonewolf_c2s_connections_rejected_total{listener=\"0\",reason=\"max_connections_per_ip\"} 1"
            ]
        );
        assert_eq!(unauthenticated.active_count(), 0);
        Ok(())
    })
}

#[test]
fn workers_own_distinct_sockets_on_the_same_port() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let handle = dispatcher.handle();
        let mut address = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let mut tasks = Vec::with_capacity(handle.worker_count());
        let mut descriptors = Vec::with_capacity(handle.worker_count());
        let mut threads = Vec::with_capacity(handle.worker_count());
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let hosts = hosts()?;
        let router = router(&hosts).await?;
        let (auth, _directory) = auth()?;
        for index in 0..handle.worker_count() {
            let (ready, readiness) = oneshot::channel();
            let unauthenticated = Arc::clone(&unauthenticated);
            let hosts = hosts.clone();
            let auth = Arc::clone(&auth);
            let router_handle = router.handle();
            let task = handle
                .dispatch_at(index, move |context| async move {
                    let listener = bind(address).await?;
                    let _ = ready.send((
                        listener.local_addr()?,
                        listener.as_raw_fd(),
                        thread::current().id(),
                    ));
                    let profile = C2sLimitProfile::default();
                    let admission = AdmissionLimits {
                        attempts: Arc::new(AttemptLimiter::new(
                            &profile.connection_attempts_per_ip,
                        )),
                        connections: Arc::new(ConnectionLimiter::new(
                            profile.max_connections_per_ip.get(),
                        )),
                        unauthenticated,
                    };
                    run_listener(
                        listener,
                        context,
                        ListenerControl {
                            stop: pending().boxed().shared(),
                            report_failure: async_channel::bounded(1).0,
                        },
                        ListenerKind::C2s,
                        0,
                        C2sAcceptor {
                            admission,
                            services: StreamServices {
                                hosts,
                                auth,
                                router: router_handle,
                            },
                            settings: StreamSettings::new(
                                AuthMechanisms::ALL,
                                &profile,
                                StreamTimeouts {
                                    establishment: Duration::from_secs(
                                        profile.connection_establishment_timeout_secs.get(),
                                    ),
                                    authentication: Duration::from_secs(
                                        profile.authentication_timeout_secs.get(),
                                    ),
                                    binding: Duration::from_secs(
                                        profile.resource_binding_timeout_secs.get(),
                                    ),
                                },
                                NonZeroUsize::new(10).unwrap(),
                                GlobalChunkAllocator,
                                C2sWorkerMetrics::detached(),
                            ),
                            metrics: C2sWorkerMetrics::detached(),
                        },
                    )
                    .await
                    .result
                })
                .await?;
            let (bound, descriptor, owner) = readiness.await?;
            if index == 0 {
                address = bound;
            }
            assert_eq!(bound, address);
            assert!(!descriptors.contains(&descriptor));
            assert_ne!(owner, thread::current().id());
            assert!(!threads.contains(&owner));
            descriptors.push(descriptor);
            threads.push(owner);
            tasks.push(task);
        }
        for _ in 0..16 {
            let mut client = TcpStream::connect(address).await?;
            SockRef::from(&client).shutdown(Shutdown::Write)?;
            assert_eq!(client.read([0; 1]).await.0?, 0);
        }
        dispatcher.shutdown(TIMEOUT).await?;
        for task in tasks {
            task.await??;
        }
        router.shutdown().await?;
        let rebound = bind(address).await?;
        rebound.close().await?;
        Ok(())
    })
}

#[test]
fn unauthenticated_capacity_is_shared_across_listeners() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let handle = dispatcher.handle();
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let hosts = hosts()?;
        let router = router(&hosts).await?;
        let (auth, _directory) = auth()?;
        let mut addresses = Vec::with_capacity(2);
        let mut tasks = Vec::with_capacity(2);
        for listener_id in 0..2 {
            let (ready, readiness) = oneshot::channel();
            let unauthenticated = Arc::clone(&unauthenticated);
            let hosts = hosts.clone();
            let auth = Arc::clone(&auth);
            let router_handle = router.handle();
            let task = handle
                .dispatch_at(
                    listener_id % handle.worker_count(),
                    move |context| async move {
                        let listener = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
                        let _ = ready.send(listener.local_addr()?);
                        let profile = C2sLimitProfile::default();
                        let admission = AdmissionLimits {
                            attempts: Arc::new(AttemptLimiter::new(
                                &profile.connection_attempts_per_ip,
                            )),
                            connections: Arc::new(ConnectionLimiter::new(
                                profile.max_connections_per_ip.get(),
                            )),
                            unauthenticated,
                        };
                        run_listener(
                            listener,
                            context,
                            ListenerControl {
                                stop: pending().boxed().shared(),
                                report_failure: async_channel::bounded(1).0,
                            },
                            ListenerKind::C2s,
                            listener_id,
                            C2sAcceptor {
                                admission,
                                services: StreamServices {
                                    hosts,
                                    auth,
                                    router: router_handle,
                                },
                                settings: StreamSettings::new(
                                    AuthMechanisms::ALL,
                                    &profile,
                                    StreamTimeouts {
                                        establishment: Duration::from_secs(
                                            profile.connection_establishment_timeout_secs.get(),
                                        ),
                                        authentication: Duration::from_secs(
                                            profile.authentication_timeout_secs.get(),
                                        ),
                                        binding: Duration::from_secs(
                                            profile.resource_binding_timeout_secs.get(),
                                        ),
                                    },
                                    NonZeroUsize::new(10).unwrap(),
                                    GlobalChunkAllocator,
                                    C2sWorkerMetrics::detached(),
                                ),
                                metrics: C2sWorkerMetrics::detached(),
                            },
                        )
                        .await
                        .result
                    },
                )
                .await?;
            addresses.push(readiness.await?);
            tasks.push(task);
        }
        let first = TcpStream::connect(addresses[0]).await?;
        while unauthenticated.active_count() != 1 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let mut second = TcpStream::connect(addresses[1]).await?;
        match second.read([0; 1]).await.0 {
            Ok(0) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
                ) => {}
            other => return Err(format!("rejected connection remained open: {other:?}").into()),
        }
        assert_eq!(unauthenticated.active_count(), 1);
        drop(first);
        while unauthenticated.active_count() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        let third = TcpStream::connect(addresses[1]).await?;
        while unauthenticated.active_count() != 1 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
        dispatcher.shutdown(TIMEOUT).await?;
        for task in tasks {
            task.await??;
        }
        router.shutdown().await?;
        assert_eq!(unauthenticated.active_count(), 0);
        drop(third);
        Ok(())
    })
}

#[test]
fn explicit_stop_closes_all_listeners_without_stopping_workers() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let handle = dispatcher.handle();
        let config = C2sConfig {
            listeners: vec![
                TcpListenerConfig {
                    address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                    ..TcpListenerConfig::default()
                },
                TcpListenerConfig {
                    address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                    ..TcpListenerConfig::default()
                },
            ],
        };
        let (auth, _directory) = auth()?;
        let hosts = hosts()?;
        let router = router(&hosts).await?;
        let mut listeners = Listeners::start(
            &config,
            &C2sLimits::default(),
            hosts,
            auth.storage.clone(),
            router.handle(),
            &handle,
            GlobalChunkAllocator,
            &mut Registry::default(),
        )
        .await?;
        assert_eq!(
            listeners.0.test_tasks().len(),
            config.listeners.len() * handle.worker_count()
        );
        listeners.stop(Instant::now() + TIMEOUT);
        while let Some(result) = listeners.0.test_tasks().next().await {
            result?.result?;
        }
        for index in 0..handle.worker_count() {
            let task = handle
                .dispatch_at(index, |context| async move { context.worker.index })
                .await?;
            assert_eq!(task.await?, index);
        }
        dispatcher.shutdown(TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn failed_start_releases_previously_bound_endpoints() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let (_reservation, first) = reserve_listener_address()?;
        let occupied = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let config = C2sConfig {
            listeners: vec![
                TcpListenerConfig {
                    address: first,
                    ..TcpListenerConfig::default()
                },
                TcpListenerConfig {
                    address: occupied.local_addr()?,
                    ..TcpListenerConfig::default()
                },
            ],
        };
        let (auth, _directory) = auth()?;
        let hosts = hosts()?;
        let router = router(&hosts).await?;
        let error = Listeners::start(
            &config,
            &C2sLimits::default(),
            hosts,
            auth.storage.clone(),
            router.handle(),
            &dispatcher.handle(),
            GlobalChunkAllocator,
            &mut Registry::default(),
        )
        .await
        .err()
        .ok_or("startup succeeded")?;
        assert_eq!(error.error.kind(), io::ErrorKind::AddrInUse);
        assert!(error.to_string().contains("listener 1 on worker 0"));
        dispatcher.shutdown_at(error.deadline).await?;
        router.shutdown().await?;
        let _rebound =
            bind_released_listener(first, Instant::now() + Duration::from_secs(2)).await?;
        Ok(())
    })
}

#[test]
fn ipv6_and_ipv4_wildcards_can_use_the_same_port() -> TestResult {
    run_test(async {
        let reservation = TcpSocket::new_v6().await?;
        SockRef::from(&reservation).set_only_v6(false)?;
        reservation.set_reuseaddr(true)?;
        reservation.set_reuseport(true)?;
        reservation
            .bind(SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)))
            .await?;
        let port = reservation.local_addr()?.port();
        let ipv6_address = SocketAddr::from((Ipv6Addr::UNSPECIFIED, port));
        let ipv4_address = SocketAddr::from((Ipv4Addr::UNSPECIFIED, port));
        for address in [ipv6_address, ipv4_address] {
            let socket = Socket::new(
                Domain::for_address(address),
                Type::STREAM,
                Some(Protocol::TCP),
            )?;
            if address.is_ipv6() {
                socket.set_only_v6(true)?;
            }
            assert_eq!(
                socket.bind(&address.into()).unwrap_err().kind(),
                io::ErrorKind::AddrInUse
            );
        }
        let ipv6 = bind(ipv6_address).await?;
        assert!(SockRef::from(&ipv6).only_v6()?);
        let ipv4 = bind(ipv4_address).await?;
        assert_eq!(ipv6.local_addr()?.port(), port);
        assert_eq!(ipv4.local_addr()?.port(), port);
        ipv4.close().await?;
        ipv6.close().await?;
        drop(reservation);
        Ok(())
    })
}

#[test]
fn listener_failures_reach_the_supervisor() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let (stop, _stopped) = oneshot::channel();
        let mut listeners = Listeners(ListenerSet::with_test_channels(
            ListenerKind::C2s,
            stop,
            async_channel::bounded(1).1,
            dispatcher.handle().worker_count(),
        ));
        listeners.0.test_tasks().push(
            dispatcher
                .handle()
                .dispatch_at(0, |_| async {
                    crate::connection::ListenerOutcome::from(Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "listener failed",
                    )))
                })
                .await?,
        );
        assert_eq!(listeners.failure().await.kind(), io::ErrorKind::BrokenPipe);
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn fatal_listener_notification_precedes_connection_drain() -> TestResult {
    run_test(async {
        let dispatcher = dispatcher()?;
        let (stop, stopped) = oneshot::channel();
        let (report, failures) = async_channel::bounded(1);
        let mut listeners = Listeners(ListenerSet::with_test_channels(
            ListenerKind::C2s,
            stop,
            failures,
            dispatcher.handle().worker_count(),
        ));
        let (drained, complete) = oneshot::channel();
        listeners.0.test_tasks().push(
            dispatcher
                .handle()
                .dispatch_at(0, move |_| async move {
                    let result = async {
                        report
                            .try_send(io::Error::new(io::ErrorKind::BrokenPipe, "listener failed"))
                            .map_err(io::Error::other)?;
                        let _ = stopped.await;
                        let _ = drained.send(());
                        Ok(())
                    }
                    .await;
                    crate::connection::ListenerOutcome::from(result)
                })
                .await?,
        );
        assert_eq!(listeners.failure().await.kind(), io::ErrorKind::BrokenPipe);
        assert!(complete.now_or_never().is_none());
        listeners.stop(Instant::now() + TIMEOUT);
        listeners.join().await?;
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn admission_rejection_reasons_follow_the_configuration_limits() -> TestResult {
    run_test(async {
        for (rejection, reason) in [
            (
                AdmissionRejection::Attempt {
                    outcome: "rate_limited",
                    report_count: None,
                },
                RejectReason::ConnectionAttemptsPerIp,
            ),
            (
                AdmissionRejection::Attempt {
                    outcome: "source_tracking_full",
                    report_count: None,
                },
                RejectReason::AttemptTrackingFull,
            ),
            (
                AdmissionRejection::Unauthenticated { report_count: None },
                RejectReason::MaxUnauthenticatedConnections,
            ),
        ] {
            assert_eq!(rejection_reason(&rejection), reason);
        }
        let limiter = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        for (outcome, reason) in [
            ("connection_limit", RejectReason::MaxConnectionsPerIp),
            ("source_tracking_full", RejectReason::ConnectionTrackingFull),
        ] {
            let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
                limiter.reserve(Instant::now()).await
            else {
                return Err("unauthenticated permit denied".into());
            };
            let rejection = AdmissionRejection::PerIp {
                outcome,
                report_count: None,
                unauthenticated_permit,
            };
            assert_eq!(rejection_reason(&rejection), reason);
        }
        Ok(())
    })
}
