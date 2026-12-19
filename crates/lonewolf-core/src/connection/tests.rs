// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::io::Read as _;
use std::net::{Ipv4Addr, TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::num::NonZeroUsize;
use std::os::fd::OwnedFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use compio::buf::BufResult;
use compio::io::{AsyncRead as _, AsyncReadExt as _, AsyncWrite as _, AsyncWriteExt as _};
use compio::runtime::Runtime;
use futures_util::poll;
use lonewolf_util::core_dispatcher::CoreDispatcher;
use nix::errno::Errno;
use parking_lot::Mutex as PlMutex;

use super::*;

type TestResult = Result<(), Box<dyn std::error::Error>>;
const TIMEOUT: Duration = Duration::from_secs(5);
const RETRY_AFTER_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Debug)]
enum Event {
    Served(ListenerSlot),
    Rejected(ListenerSlot, bool),
}

struct RejectionCheck {
    gate: async_channel::Receiver<()>,
    peer: Arc<PlMutex<Option<StdTcpStream>>>,
}

struct FakeHandler {
    events: async_channel::Sender<Event>,
    reject: Option<RejectionCheck>,
    hold: bool,
}

impl AcceptHandler for FakeHandler {
    type Permit = ();
    type Rejection = ();
    async fn admit(&self, _: IpAddr) -> Result<(), ()> {
        if let Some(check) = &self.reject {
            check.gate.recv().await.map_err(|_| ())?;
            Err(())
        } else {
            Ok(())
        }
    }
    fn rejected(&self, slot: ListenerSlot, _: ()) {
        let mut socket = self.reject.as_ref().unwrap().peer.lock().take().unwrap();
        let closed = match socket.read(&mut [0; 1]) {
            Ok(0) => true,
            Err(error) => matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ),
            _ => false,
        };
        assert!(self.events.try_send(Event::Rejected(slot, closed)).is_ok());
    }
    fn serve(
        &self,
        slot: ListenerSlot,
        socket: TcpStream,
        _: (),
        _: ShutdownSignal,
    ) -> impl Future<Output = ()> + 'static {
        assert!(socket.nodelay().unwrap());
        assert!(self.events.try_send(Event::Served(slot)).is_ok());
        let hold = self.hold;
        async move {
            let _socket = socket;
            if hold {
                pending::<()>().await;
            }
        }
    }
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

#[test]
fn port_zero_reports_each_listener_after_every_worker_binds() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let dispatcher = dispatcher()?;
        let (events, observed) = async_channel::bounded(8);
        let specs = (0..2)
            .map(|_| ListenerSpec {
                address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
                handler: {
                    let events = events.clone();
                    move |_| FakeHandler {
                        events: events.clone(),
                        reject: None,
                        hold: false,
                    }
                },
            })
            .collect();
        let mut listeners =
            ListenerSet::start(ListenerKind::C2s, &dispatcher.handle(), specs).await?;
        assert_eq!(listeners.addresses().len(), 2);
        assert_ne!(listeners.addresses()[0], listeners.addresses()[1]);
        assert_eq!(
            listeners.test_tasks().len(),
            2 * dispatcher.handle().worker_count()
        );
        for (listener_id, address) in listeners.addresses().iter().enumerate() {
            assert_ne!(address.port(), 0);
            let mut client = TcpStream::connect(*address).await?;
            let Event::Served(slot) = observed.recv().await? else {
                return Err("unexpected rejection".into());
            };
            assert_eq!(slot.listener_id, listener_id);
            assert!(slot.worker_id < dispatcher.handle().worker_count());
            assert_eq!(client.read([0; 1]).await.0?, 0);
        }
        listeners.stop(Instant::now() + TIMEOUT);
        listeners.join().await?;
        listeners.join().await?;
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }))?
}

#[test]
fn rejection_callback_observes_the_peer_socket_already_closed() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let dispatcher = dispatcher()?;
        let (events, observed) = async_channel::bounded(1);
        let (release, gate) = async_channel::bounded(1);
        let client = Arc::new(PlMutex::new(None));
        let specs = vec![ListenerSpec {
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            handler: {
                let client = Arc::clone(&client);
                move |_| FakeHandler {
                    events: events.clone(),
                    reject: Some(RejectionCheck {
                        gate: gate.clone(),
                        peer: Arc::clone(&client),
                    }),
                    hold: false,
                }
            },
        }];
        let mut listeners =
            ListenerSet::start(ListenerKind::S2s, &dispatcher.handle(), specs).await?;
        let socket = StdTcpStream::connect(listeners.addresses()[0])?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        *client.lock() = Some(socket);
        release.send(()).await?;
        let Event::Rejected(slot, closed) = observed.recv().await? else {
            return Err("unexpected acceptance".into());
        };
        assert_eq!(slot.listener_id, 0);
        assert!(closed);
        listeners.stop(Instant::now() + TIMEOUT);
        listeners.join().await?;
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }))?
}

#[test]
fn fatal_accept_is_reported_before_a_pending_connection_drains() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let dispatcher = dispatcher()?;
        let (ready, readiness) = oneshot::channel();
        let (stop, stopped) = oneshot::channel();
        let (report_failure, failures) = async_channel::bounded(1);
        let (events, observed) = async_channel::bounded(1);
        let task = dispatcher
            .handle()
            .dispatch_at(0, move |context| async move {
                let listener = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
                let _ = ready.send(listener.local_addr()?);
                let failed = Cell::new(false);
                let result = run_listener_with_accept(
                    &listener,
                    context,
                    ListenerControl {
                        stop: async move { stopped.await.unwrap() }.boxed().shared(),
                        report_failure,
                    },
                    ListenerKind::C2s,
                    0,
                    FakeHandler {
                        events,
                        reject: None,
                        hold: true,
                    },
                    |_| {
                        let failed = failed.replace(true);
                        let listener = &listener;
                        async move {
                            if failed {
                                Err(io::Error::new(
                                    io::ErrorKind::BrokenPipe,
                                    "injected fatal accept",
                                ))
                            } else {
                                listener.accept().await
                            }
                        }
                    },
                )
                .await;
                let closed = listener.close().await;
                Ok::<_, io::Error>(ListenerOutcome {
                    result: result.result.and(closed),
                    drain_deadline_exceeded: result.drain_deadline_exceeded,
                })
            })
            .await?;
        let address = readiness.await?;
        let _client = TcpStream::connect(address).await?;
        assert!(matches!(observed.recv().await?, Event::Served(_)));
        assert_eq!(failures.recv().await?.kind(), io::ErrorKind::BrokenPipe);
        let mut task = Box::pin(task);
        assert!(poll!(task.as_mut()).is_pending());
        stop.send(Instant::now()).map_err(|_| "stop dropped")?;
        let outcome = task.await??;
        assert!(outcome.drain_deadline_exceeded);
        assert_eq!(
            outcome.result.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }))?
}

async fn assert_only_the_first_connection_closes<F>(
    first: impl FnOnce() -> F + Send + 'static,
    mut first_client: UnixStream,
) -> TestResult
where
    F: Future<Output = io::Result<(TcpStream, SocketAddr)>> + 'static,
{
    // macOS refuses socket options once the peer has closed the connection.
    first_client.set_read_timeout(Some(TIMEOUT))?;
    let dispatcher = dispatcher()?;
    let (ready, readiness) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let (report_failure, failures) = async_channel::bounded(1);
    let (events, observed) = async_channel::bounded(2);
    let task = dispatcher
        .handle()
        .dispatch_at(0, move |context| async move {
            let listener = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
            let _ = ready.send(listener.local_addr()?);
            let mut first = Some(first);
            let outcome = run_listener_with_accept(
                &listener,
                context,
                ListenerControl {
                    stop: async move { stopped.await.unwrap() }.boxed().shared(),
                    report_failure,
                },
                ListenerKind::C2s,
                0,
                FakeHandler {
                    events,
                    reject: None,
                    hold: false,
                },
                |retry_delay| {
                    assert_eq!(retry_delay, None);
                    let first = first.take();
                    let listener = &listener;
                    async move {
                        match first {
                            Some(first) => first().await,
                            None => listener.accept().await,
                        }
                    }
                },
            )
            .await;
            outcome.result
        })
        .await?;
    let _client = TcpStream::connect(readiness.await?).await?;
    assert!(matches!(observed.recv().await?, Event::Served(_)));
    assert_eq!(first_client.read(&mut [0; 1])?, 0);
    stop.send(Instant::now() + TIMEOUT)
        .map_err(|_| "stop dropped")?;
    task.await??;
    assert!(observed.recv().await.is_err());
    assert!(failures.recv().await.is_err());
    dispatcher.shutdown(TIMEOUT).await?;
    Ok(())
}

#[test]
fn socket_that_refuses_tcp_options_closes_only_that_connection() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let (client, socket) = UnixStream::pair()?;
        let first = move || async move {
            let stream = TcpStream::from_std(StdTcpStream::from(OwnedFd::from(socket)))?;
            Ok((stream, SocketAddr::from((Ipv4Addr::LOCALHOST, 0))))
        };
        assert_only_the_first_connection_closes(first, client).await
    }))?
}

#[test]
fn connection_without_a_peer_address_closes_only_that_connection() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("listener");
        let listener = UnixListener::bind(&path)?;
        let client = UnixStream::connect(&path)?;
        let first = move || async move {
            let listener = TcpListener::from_std(StdTcpListener::from(OwnedFd::from(listener)))?;
            accept_with_checked_peer(&listener).await
        };
        assert_only_the_first_connection_closes(first, client).await
    }))?
}

struct EchoHandler {
    active: async_channel::Sender<usize>,
}

impl AcceptHandler for EchoHandler {
    type Permit = ();
    type Rejection = ();
    async fn admit(&self, _: IpAddr) -> Result<(), ()> {
        Ok(())
    }
    fn rejected(&self, _: ListenerSlot, _: ()) {
        panic!("unexpected rejection");
    }
    fn serve(
        &self,
        _: ListenerSlot,
        socket: TcpStream,
        _: (),
        _: ShutdownSignal,
    ) -> impl Future<Output = ()> + 'static {
        serve_echo(socket)
    }
    fn active_connections(&self, count: usize) {
        assert!(self.active.try_send(count).is_ok());
    }
}

async fn serve_echo(mut socket: TcpStream) {
    while let BufResult(Ok(1), byte) = socket.read([0; 1]).await {
        socket.write_all(byte).await.0.unwrap();
    }
}

async fn echo(client: &mut TcpStream) -> TestResult {
    client.write_all(*b"x").await.0?;
    let BufResult(read, byte) = client.read_exact([0; 1]).await;
    read?;
    assert_eq!(byte, *b"x");
    Ok(())
}

struct ExhaustedListener {
    dispatcher: CoreDispatcher,
    address: SocketAddr,
    accepts: Arc<AtomicUsize>,
    exhausted: async_channel::Receiver<()>,
    active: async_channel::Receiver<usize>,
    stop: oneshot::Sender<Instant>,
    task: Task<io::Result<()>>,
}

impl ExhaustedListener {
    /// Descriptors run out once, after `connections` accepts.
    async fn start(
        connections: usize,
        retry_after: Duration,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let dispatcher = dispatcher()?;
        let (ready, readiness) = oneshot::channel();
        let (stop, stopped) = oneshot::channel();
        let (report_failure, _) = async_channel::bounded(1);
        let (report_exhausted, exhausted) = async_channel::bounded(1);
        let (report_active, active) = async_channel::bounded(8);
        let accepts = Arc::new(AtomicUsize::new(0));
        let polled = Arc::clone(&accepts);
        let task = dispatcher
            .handle()
            .dispatch_at(0, move |context| async move {
                let listener = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
                let _ = ready.send(listener.local_addr()?);
                run_listener_with_accept(
                    &listener,
                    context,
                    ListenerControl {
                        stop: async move { stopped.await.unwrap() }.boxed().shared(),
                        report_failure,
                    },
                    ListenerKind::C2s,
                    0,
                    EchoHandler {
                        active: report_active,
                    },
                    |retry_delay| {
                        let retry_delay = retry_delay.map(|delay| {
                            assert_eq!(delay, ACCEPT_RETRY_DELAY);
                            retry_after
                        });
                        accept_after(retry_delay, async {
                            if polled.fetch_add(1, Ordering::SeqCst) == connections {
                                assert!(report_exhausted.try_send(()).is_ok());
                                return Err(Errno::EMFILE.into());
                            }
                            listener.accept().await
                        })
                    },
                )
                .await
                .result
            })
            .await?;
        Ok(Self {
            address: readiness.await?,
            dispatcher,
            accepts,
            exhausted,
            active,
            stop,
            task,
        })
    }

    fn accepts(&self) -> usize {
        self.accepts.load(Ordering::SeqCst)
    }

    async fn stop(self) -> TestResult {
        self.stop
            .send(Instant::now() + TIMEOUT)
            .map_err(|_| "stop dropped")?;
        self.task.await??;
        self.dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }
}

#[test]
fn open_sessions_exchange_data_while_accepting_waits_for_descriptors() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = ExhaustedListener::start(1, RETRY_AFTER_TIMEOUT).await?;
        let mut client = TcpStream::connect(listener.address).await?;
        listener.exhausted.recv().await?;
        for _ in 0..3 {
            echo(&mut client).await?;
        }
        assert_eq!(listener.accepts(), 2);
        drop(client);
        listener.stop().await
    }))?
}

#[test]
fn session_that_ends_while_accepting_waits_for_descriptors_is_released() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = ExhaustedListener::start(2, RETRY_AFTER_TIMEOUT).await?;
        let mut first = TcpStream::connect(listener.address).await?;
        assert_eq!(listener.active.recv().await?, 1);
        let second = TcpStream::connect(listener.address).await?;
        assert_eq!(listener.active.recv().await?, 2);
        listener.exhausted.recv().await?;
        echo(&mut first).await?;
        first.shutdown().await?;
        assert_eq!(first.read([0; 1]).await.0?, 0);
        assert_eq!(listener.active.recv().await?, 1);
        assert_eq!(listener.accepts(), 3);
        drop(second);
        listener.stop().await
    }))?
}

#[test]
fn shutdown_does_not_wait_for_descriptors() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = ExhaustedListener::start(0, RETRY_AFTER_TIMEOUT).await?;
        let _client = TcpStream::connect(listener.address).await?;
        listener.exhausted.recv().await?;
        let accepts = Arc::clone(&listener.accepts);
        listener.stop().await?;
        assert_eq!(accepts.load(Ordering::SeqCst), 1);
        Ok(())
    }))?
}

#[test]
fn listener_accepts_again_after_descriptors_run_out() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = ExhaustedListener::start(1, Duration::from_millis(10)).await?;
        let mut first = TcpStream::connect(listener.address).await?;
        listener.exhausted.recv().await?;
        let mut second = TcpStream::connect(listener.address).await?;
        echo(&mut second).await?;
        echo(&mut first).await?;
        drop((first, second));
        listener.stop().await
    }))?
}

#[test]
fn deadline_errors_keep_each_protocols_exact_text() -> TestResult {
    Runtime::new()?.block_on(async {
        for (kind, message) in [
            (
                ListenerKind::C2s,
                "c2s connections exceeded shutdown deadline",
            ),
            (ListenerKind::S2s, "s2s listener shutdown timed out"),
        ] {
            let active = FuturesUnordered::new();
            active.push(ConnectionTask {
                _socket: (),
                future: Box::pin(pending::<()>()),
            });
            let error = drain_connections(active, Instant::now(), kind, |_| {})
                .await
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::TimedOut);
            assert_eq!(error.to_string(), message);
            assert!(is_drain_deadline(&error));
        }
        Ok(())
    })
}

#[test]
fn connections_that_finish_after_the_deadline_are_drained() -> TestResult {
    Runtime::new()?.block_on(async {
        let deadline = Instant::now();
        // An unbiased race reports a finished drain as late about half the time.
        for _ in 0..64 {
            let active = FuturesUnordered::new();
            active.push(ConnectionTask {
                _socket: (),
                future: Box::pin(std::future::ready(())),
            });
            drain_connections(active, deadline, ListenerKind::C2s, |_| {}).await?;
        }
        Ok(())
    })
}

#[test]
fn stop_keeps_the_first_deadline_and_is_idempotent() -> TestResult {
    Runtime::new()?.block_on(async {
        let (stop, stopped) = oneshot::channel();
        let mut listeners = ListenerSet::with_test_channels(
            ListenerKind::S2s,
            stop,
            async_channel::bounded(1).1,
            1,
        );
        let first = Instant::now();
        listeners.stop(first);
        listeners.stop(first + TIMEOUT);
        assert_eq!(stopped.await?, first);
        listeners.join().await?;
        listeners.join().await?;
        Ok(())
    })
}

struct BoundHandler(Arc<[std::sync::atomic::AtomicUsize; 2]>);
struct BoundGuard {
    counts: Arc<[std::sync::atomic::AtomicUsize; 2]>,
    listener: usize,
}
impl Drop for BoundGuard {
    fn drop(&mut self) {
        self.counts[self.listener].fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}
impl AcceptHandler for BoundHandler {
    type Permit = ();
    type Rejection = ();
    fn listener_bound(&self, slot: ListenerSlot) -> impl Sized + 'static {
        self.0[slot.listener_id].fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        BoundGuard {
            counts: Arc::clone(&self.0),
            listener: slot.listener_id,
        }
    }
    async fn admit(&self, _: IpAddr) -> Result<(), ()> {
        Ok(())
    }
    fn rejected(&self, _: ListenerSlot, _: ()) {
        panic!("unexpected rejection");
    }
    fn serve(
        &self,
        _: ListenerSlot,
        socket: TcpStream,
        _: (),
        _: ShutdownSignal,
    ) -> impl Future<Output = ()> + 'static {
        drop(socket);
        std::future::ready(())
    }
}
fn bound_specs(
    addresses: [SocketAddr; 2],
    counts: &Arc<[std::sync::atomic::AtomicUsize; 2]>,
) -> Vec<ListenerSpec<impl FnMut(ListenerSlot) -> BoundHandler>> {
    addresses
        .into_iter()
        .map(|address| ListenerSpec {
            address,
            handler: {
                let counts = Arc::clone(counts);
                move |_| BoundHandler(Arc::clone(&counts))
            },
        })
        .collect()
}
#[test]
fn bound_registrations_follow_worker_bind_close_and_startup_rollback() -> TestResult {
    use std::sync::atomic::{AtomicUsize, Ordering};
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT * 2, async {
        for kind in [ListenerKind::C2s, ListenerKind::S2s] {
            let dispatcher = dispatcher()?;
            let counts = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
            let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
            let mut listeners =
                ListenerSet::start(kind, &dispatcher.handle(), bound_specs([any, any], &counts))
                    .await?;
            for count in counts.iter() {
                assert_eq!(
                    count.load(Ordering::SeqCst),
                    dispatcher.handle().worker_count()
                );
            }
            listeners.stop(Instant::now() + TIMEOUT);
            listeners.join().await?;
            for count in counts.iter() {
                assert_eq!(count.load(Ordering::SeqCst), 0);
            }
            let occupied = std::net::TcpListener::bind(any)?;
            let result = ListenerSet::start(
                kind,
                &dispatcher.handle(),
                bound_specs([any, occupied.local_addr()?], &counts),
            )
            .await;
            assert!(result.is_err());
            for count in counts.iter() {
                assert_eq!(count.load(Ordering::SeqCst), 0);
            }
            dispatcher.shutdown(TIMEOUT).await?;
        }
        Ok(())
    }))?
}

#[test]
fn ordinary_timeouts_do_not_claim_listener_drain_exhaustion() {
    for message in [
        "c2s connections exceeded shutdown deadline",
        "s2s listener shutdown timed out",
    ] {
        let error = io::Error::new(io::ErrorKind::TimedOut, message);
        assert!(!is_drain_deadline(&error));
    }
}

#[test]
fn later_worker_deadline_survives_an_earlier_join_error() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let dispatcher = dispatcher()?;
        let (stop, _stopped) = oneshot::channel();
        let mut listeners = ListenerSet::with_test_channels(
            ListenerKind::C2s,
            stop,
            async_channel::bounded(1).1,
            1,
        );
        let (first, ready) = oneshot::channel();
        let (release, released) = oneshot::channel();
        listeners.test_tasks().push(
            dispatcher
                .handle()
                .dispatch_at(0, move |_| async move {
                    let _ = first.send(());
                    ListenerOutcome::from(Err(io::Error::other("earlier worker error")))
                })
                .await?,
        );
        listeners.test_tasks().push(
            dispatcher
                .handle()
                .dispatch_at(0, move |_| async move {
                    let _ = released.await;
                    ListenerOutcome {
                        result: Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            DrainDeadline(ListenerKind::C2s),
                        )),
                        drain_deadline_exceeded: true,
                    }
                })
                .await?,
        );
        {
            let mut joined = pin!(listeners.join());
            assert!(poll!(joined.as_mut()).is_pending());
            ready.await?;
            release.send(()).map_err(|_| "worker gate dropped")?;
            assert_eq!(
                joined.await.unwrap_err().to_string(),
                "earlier worker error"
            );
        }
        assert!(listeners.drain_deadline_exceeded());
        listeners.join().await?;
        assert!(listeners.drain_deadline_exceeded());
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }))?
}

#[test]
fn failure_consumption_preserves_deadline_metadata_for_join() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let dispatcher = dispatcher()?;
        for marked in [false, true] {
            let (stop, _stopped) = oneshot::channel();
            let mut listeners = ListenerSet::with_test_channels(
                ListenerKind::S2s,
                stop,
                async_channel::bounded(1).1,
                1,
            );
            listeners.test_tasks().push(
                dispatcher
                    .handle()
                    .dispatch_at(0, move |_| async move {
                        ListenerOutcome {
                            result: Err(io::Error::new(
                                io::ErrorKind::TimedOut,
                                "s2s listener shutdown timed out",
                            )),
                            drain_deadline_exceeded: marked,
                        }
                    })
                    .await?,
            );
            assert_eq!(listeners.failure().await.kind(), io::ErrorKind::TimedOut);
            assert_eq!(listeners.drain_deadline_exceeded(), marked);
            listeners.join().await?;
            listeners.join().await?;
            assert_eq!(listeners.drain_deadline_exceeded(), marked);
        }
        dispatcher.shutdown(TIMEOUT).await?;
        Ok(())
    }))?
}
