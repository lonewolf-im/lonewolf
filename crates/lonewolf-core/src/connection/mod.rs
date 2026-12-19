// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::fmt;
use std::future::{Future, pending, poll_fn};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::pin;
use std::task::Poll;
use std::time::{Duration, Instant};

use compio::buf::{BufResult, IntoInner as _};
use compio::driver::{ToSharedFd as _, op::Accept};
use compio::net::{TcpListener, TcpSocket, TcpStream};
use futures_channel::oneshot;
use futures_util::FutureExt as _;
use futures_util::future::{BoxFuture, Either, LocalBoxFuture, Shared, select};
use futures_util::stream::{FuturesUnordered, StreamExt as _};
use futures_util::task::AtomicWaker;
use lonewolf_util::core_dispatcher::{DispatchHandle, Task, WorkerContext};
use nix::errno::Errno;
use socket2::SockRef;

use crate::shutdown::until_deadline;

pub(crate) mod socket;
use socket::{ConnectionSocket, ConnectionTask};

const BACKLOG: i32 = 128;
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);
type Stop = Shared<BoxFuture<'static, Instant>>;
pub(crate) type ShutdownSignal = Shared<LocalBoxFuture<'static, Instant>>;

/// Only one task may wait for this request at a time.
#[derive(Default)]
pub(crate) struct StopRequest {
    requested: Cell<bool>,
    waker: AtomicWaker,
}

impl StopRequest {
    pub(crate) fn request(&self) {
        self.requested.set(true);
        self.waker.wake();
    }

    pub(crate) fn is_requested(&self) -> bool {
        self.requested.get()
    }

    pub(crate) async fn wait(&self) {
        poll_fn(|cx| {
            self.waker.register(cx.waker());
            if self.is_requested() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

pub(crate) struct ListenerControl {
    pub(crate) stop: Stop,
    pub(crate) report_failure: async_channel::Sender<io::Error>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ListenerKind {
    C2s,
    S2s,
    Component,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ListenerSlot {
    pub(crate) listener_id: usize,
    pub(crate) worker_id: usize,
}

pub(crate) trait AcceptHandler: 'static {
    type Permit: 'static;
    type Rejection;
    /// Keep the returned guard until the bound listener closes.
    fn listener_bound(&self, _slot: ListenerSlot) -> impl Sized + 'static {}
    async fn admit(&self, peer: IpAddr) -> Result<Self::Permit, Self::Rejection>;
    fn rejected(&self, slot: ListenerSlot, rejection: Self::Rejection);
    fn serve(
        &self,
        slot: ListenerSlot,
        socket: TcpStream,
        permit: Self::Permit,
        shutdown: ShutdownSignal,
    ) -> impl Future<Output = ()> + 'static;
    fn active_connections(&self, _count: usize) {}
}

pub(crate) struct ListenerSpec<F> {
    pub(crate) address: SocketAddr,
    pub(crate) handler: F,
}

#[derive(Debug)]
pub(crate) struct StartError {
    pub(crate) error: io::Error,
    pub(crate) deadline: Instant,
}

impl std::fmt::Display for StartError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for StartError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

#[derive(Debug)]
pub(crate) struct ListenerOutcome {
    pub(crate) result: io::Result<()>,
    pub(crate) drain_deadline_exceeded: bool,
}

impl From<io::Result<()>> for ListenerOutcome {
    fn from(result: io::Result<()>) -> Self {
        Self {
            result,
            drain_deadline_exceeded: false,
        }
    }
}

#[derive(Debug)]
struct DrainDeadline(ListenerKind);

impl fmt::Display for DrainDeadline {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self.0 {
            ListenerKind::C2s => "c2s connections exceeded shutdown deadline",
            ListenerKind::S2s => "s2s listener shutdown timed out",
            ListenerKind::Component => "component connections exceeded shutdown deadline",
        })
    }
}
impl std::error::Error for DrainDeadline {}

fn is_drain_deadline(error: &io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<DrainDeadline>())
}

pub(crate) struct ListenerSet {
    kind: ListenerKind,
    stop: Option<oneshot::Sender<Instant>>,
    tasks: FuturesUnordered<Task<ListenerOutcome>>,
    failures: async_channel::Receiver<io::Error>,
    addresses: Vec<SocketAddr>,
    listener_count: usize,
    worker_count: usize,
    drain_deadline_exceeded: bool,
}

impl ListenerSet {
    pub(crate) async fn start<F, H>(
        kind: ListenerKind,
        dispatcher: &DispatchHandle,
        specs: Vec<ListenerSpec<F>>,
    ) -> Result<Self, StartError>
    where
        F: FnMut(ListenerSlot) -> H,
        H: AcceptHandler + Send,
    {
        let (stop, stopped) = oneshot::channel();
        let (report_failure, failures) = async_channel::bounded(1);
        let stopped = async move {
            stopped
                .await
                .unwrap_or_else(|_| Instant::now() + crate::WORKER_SHUTDOWN_GRACE)
        }
        .boxed()
        .shared();
        let mut listeners = Self {
            kind,
            stop: Some(stop),
            tasks: FuturesUnordered::new(),
            failures,
            addresses: Vec::with_capacity(specs.len()),
            listener_count: specs.len(),
            worker_count: dispatcher.worker_count(),
            drain_deadline_exceeded: false,
        };
        let started: io::Result<()> = async {
            for (listener_id, mut spec) in specs.into_iter().enumerate() {
                let mut address = spec.address;
                for worker_id in 0..dispatcher.worker_count() {
                    let (ready, readiness) = oneshot::channel();
                    let control = ListenerControl {
                        stop: stopped.clone(),
                        report_failure: report_failure.clone(),
                    };
                    let handler = (spec.handler)(ListenerSlot {
                        listener_id,
                        worker_id,
                    });
                    let task = dispatcher
                        .dispatch_at(worker_id, move |context| async move {
                            let result: io::Result<ListenerOutcome> = async {
                                let listener = bind(address).await?;
                                let bound = listener.local_addr()?;
                                let _registration = handler.listener_bound(ListenerSlot {
                                    listener_id,
                                    worker_id,
                                });
                                if ready.send(bound).is_err() {
                                    return Ok(ListenerOutcome::from(Ok(())));
                                }
                                Ok(run_listener(
                                    listener,
                                    context,
                                    control,
                                    kind,
                                    listener_id,
                                    handler,
                                )
                                .await)
                            }
                            .await;
                            let mut outcome = match result {
                                Ok(outcome) => outcome,
                                Err(error) => ListenerOutcome::from(Err(error)),
                            };
                            outcome.result = outcome
                                .result
                                .map_err(|error| listener_error(listener_id, worker_id, error));
                            outcome
                        })
                        .await
                        .map_err(|error| listener_error(listener_id, worker_id, error))?;
                    match readiness.await {
                        Ok(bound) => address = bound,
                        Err(_) => {
                            task.await.map_err(io::Error::other)?.result?;
                            return Err(io::Error::other(match kind {
                                ListenerKind::C2s => {
                                    "c2s listener stopped before reporting readiness"
                                }
                                ListenerKind::S2s => {
                                    "s2s listener stopped before reporting readiness"
                                }
                                ListenerKind::Component => {
                                    "component listener stopped before reporting readiness"
                                }
                            }));
                        }
                    }
                    listeners.tasks.push(task);
                }
                match kind {
                    ListenerKind::C2s => tracing::info!(
                        listener_id,
                        worker_count = dispatcher.worker_count(),
                        port = address.port(),
                        "c2s TCP listener started"
                    ),
                    ListenerKind::S2s => tracing::info!(
                        listener_id,
                        worker_count = dispatcher.worker_count(),
                        port = address.port(),
                        "s2s TCP listener started"
                    ),
                    ListenerKind::Component => tracing::info!(
                        listener_id,
                        worker_count = dispatcher.worker_count(),
                        port = address.port(),
                        "component TCP listener started"
                    ),
                }
                listeners.addresses.push(address);
            }
            Ok(())
        }
        .await;
        if let Err(error) = started {
            let deadline = Instant::now() + crate::WORKER_SHUTDOWN_GRACE;
            listeners.stop(deadline);
            let _ = compio::time::timeout_at(deadline, listeners.join()).await;
            return Err(StartError { error, deadline });
        }
        Ok(listeners)
    }
    /// Bound addresses in configuration order.
    pub(crate) fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    pub(crate) fn stop(&mut self, deadline: Instant) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(deadline);
        }
    }

    pub(crate) async fn failure(&mut self) -> io::Error {
        let task = match select(pin!(self.failures.recv()), pin!(self.tasks.next())).await {
            Either::Left((Ok(error), _)) => return error,
            Either::Left((Err(_), _)) => self.tasks.next().await,
            Either::Right((task, _)) => task,
        };
        match task {
            Some(Ok(outcome)) => {
                self.drain_deadline_exceeded |= outcome.drain_deadline_exceeded;
                match outcome.result {
                    Err(error) => error,
                    Ok(()) => io::Error::other(match self.kind {
                        ListenerKind::C2s => "c2s listener stopped unexpectedly",
                        ListenerKind::S2s => "s2s listener stopped unexpectedly",
                        ListenerKind::Component => "component listener stopped unexpectedly",
                    }),
                }
            }
            Some(Err(error)) => io::Error::other(error),
            None => pending().await,
        }
    }

    pub(crate) async fn join(&mut self) -> io::Result<()> {
        let mut result = Ok(());
        while let Some(task) = self.tasks.next().await {
            let current = match task {
                Ok(outcome) => {
                    self.drain_deadline_exceeded |= outcome.drain_deadline_exceeded;
                    outcome.result
                }
                Err(error) => Err(io::Error::other(error)),
            };
            result = result.and(current);
        }
        for listener_id in 0..std::mem::take(&mut self.listener_count) {
            match self.kind {
                ListenerKind::C2s => tracing::info!(
                    listener_id,
                    worker_count = self.worker_count,
                    "c2s TCP listener stopped"
                ),
                ListenerKind::S2s => tracing::info!(
                    listener_id,
                    worker_count = self.worker_count,
                    "s2s TCP listener stopped"
                ),
                ListenerKind::Component => tracing::info!(
                    listener_id,
                    worker_count = self.worker_count,
                    "component TCP listener stopped"
                ),
            }
        }
        result
    }
    pub(crate) fn drain_deadline_exceeded(&self) -> bool {
        self.drain_deadline_exceeded
    }
    #[cfg(test)]
    pub(crate) fn with_test_channels(
        kind: ListenerKind,
        stop: oneshot::Sender<Instant>,
        failures: async_channel::Receiver<io::Error>,
        worker_count: usize,
    ) -> Self {
        Self {
            kind,
            stop: Some(stop),
            tasks: FuturesUnordered::new(),
            failures,
            addresses: Vec::new(),
            listener_count: 0,
            worker_count,
            drain_deadline_exceeded: false,
        }
    }
    #[cfg(test)]
    pub(crate) fn test_tasks(&mut self) -> &mut FuturesUnordered<Task<ListenerOutcome>> {
        &mut self.tasks
    }
}
pub(crate) async fn bind(address: SocketAddr) -> io::Result<TcpListener> {
    let socket = if address.is_ipv4() {
        TcpSocket::new_v4().await?
    } else {
        let socket = TcpSocket::new_v6().await?;
        SockRef::from(&socket).set_only_v6(true)?;
        socket
    };
    socket.set_reuseaddr(true)?;
    socket.set_reuseport(true)?;
    socket.bind(address).await?;
    socket.listen(BACKLOG).await
}

pub(crate) async fn run_listener<H: AcceptHandler>(
    listener: TcpListener,
    context: WorkerContext,
    control: ListenerControl,
    kind: ListenerKind,
    listener_id: usize,
    handler: H,
) -> ListenerOutcome {
    let worker_id = context.worker.index;
    let result = run_listener_with_accept(
        &listener,
        context,
        control,
        kind,
        listener_id,
        handler,
        || accept(&listener),
    )
    .await;
    let closed = listener.close().await;
    match kind {
        ListenerKind::C2s => {
            tracing::debug!(listener_id, worker_id, "c2s TCP worker listener stopped")
        }
        ListenerKind::S2s => {
            tracing::debug!(listener_id, worker_id, "s2s TCP worker listener stopped")
        }
        ListenerKind::Component => {
            tracing::debug!(
                listener_id,
                worker_id,
                "component TCP worker listener stopped"
            )
        }
    }
    ListenerOutcome {
        result: result.result.and(closed),
        drain_deadline_exceeded: result.drain_deadline_exceeded,
    }
}

async fn accept(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    if cfg!(target_vendor = "apple") {
        accept_with_checked_peer(listener).await
    } else {
        listener.accept().await
    }
}

/// On Apple systems a connection reset before it is accepted can have no peer address, and compio's
/// own accept panics on it.
async fn accept_with_checked_peer(listener: &TcpListener) -> io::Result<(TcpStream, SocketAddr)> {
    let operation = Accept::new(listener.to_shared_fd());
    let BufResult(accepted, operation) = compio::runtime::submit(operation).await;
    accepted?;
    let (socket, peer) = operation.into_inner();
    let peer = peer.as_socket().ok_or(io::ErrorKind::ConnectionAborted)?;
    Ok((TcpStream::from_std(socket.into())?, peer))
}

async fn run_listener_with_accept<H, F>(
    listener: &TcpListener,
    context: WorkerContext,
    control: ListenerControl,
    kind: ListenerKind,
    listener_id: usize,
    handler: H,
    mut accept_next: impl FnMut() -> F,
) -> ListenerOutcome
where
    H: AcceptHandler,
    F: Future<Output = io::Result<(TcpStream, SocketAddr)>>,
{
    let ListenerControl {
        stop,
        report_failure,
    } = control;
    let worker_id = context.worker.index;
    let slot = ListenerSlot {
        listener_id,
        worker_id,
    };
    if let Err(error) = log_listener_started(kind, listener, listener_id, worker_id) {
        return ListenerOutcome::from(Err(error));
    }
    let shutdown = async move {
        match select(pin!(context.shutdown_requested()), pin!(stop)).await {
            Either::Left((deadline, _)) | Either::Right((deadline, _)) => deadline,
        }
    }
    .boxed_local()
    .shared();
    let mut shutdown_wait = Box::pin(shutdown.clone());
    let mut active = FuturesUnordered::new();
    let mut accept = Box::pin(accept_next());
    let result = loop {
        let next = async {
            if active.is_empty() {
                ListenerEvent::Accepted(accept.as_mut().await)
            } else {
                match select(pin!(active.next()), accept.as_mut()).await {
                    Either::Left((_, _)) => ListenerEvent::Closed,
                    Either::Right((result, _)) => ListenerEvent::Accepted(result),
                }
            }
        };
        let event = match select(shutdown_wait.as_mut(), pin!(next)).await {
            Either::Left(_) => break Ok(()),
            Either::Right((event, _)) => event,
        };
        match event {
            ListenerEvent::Accepted(Ok((stream, peer))) => {
                accept.as_mut().set(accept_next());
                if let Err(error) = stream.set_nodelay(true) {
                    drop(stream);
                    log_connection_closed(kind, listener_id, worker_id, &error);
                    continue;
                }
                match handler.admit(peer.ip()).await {
                    Ok(permit) => {
                        let owner = ConnectionSocket(stream.clone());
                        active.push(ConnectionTask {
                            _socket: owner,
                            future: Box::pin(handler.serve(slot, stream, permit, shutdown.clone())),
                        });
                        handler.active_connections(active.len());
                    }
                    Err(rejection) => {
                        drop(stream);
                        handler.rejected(slot, rejection);
                    }
                }
            }
            ListenerEvent::Closed => handler.active_connections(active.len()),
            ListenerEvent::Accepted(Err(error)) => {
                accept.as_mut().set(accept_next());
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::ConnectionAborted | io::ErrorKind::ConnectionReset => {
                        log_connection_closed(kind, listener_id, worker_id, &error);
                        continue;
                    }
                    _ => {}
                }
                if resource_exhausted(&error) {
                    log_accept_delayed(kind, listener_id, worker_id, &error);
                    if let Either::Left(_) = select(
                        shutdown_wait.as_mut(),
                        pin!(compio::time::sleep(ACCEPT_RETRY_DELAY)),
                    )
                    .await
                    {
                        break Ok(());
                    }
                } else {
                    break Err(error);
                }
            }
        }
    };
    drop(accept);
    if let Err(error) = &result {
        let _ = report_failure.try_send(io::Error::new(error.kind(), error.to_string()));
    }
    let deadline = shutdown.await;
    let drained = drain_connections(active, deadline, kind, |count| {
        handler.active_connections(count)
    })
    .await;
    handler.active_connections(0);
    let drain_deadline_exceeded = drained.as_ref().err().is_some_and(is_drain_deadline);
    ListenerOutcome {
        result: result.and(drained),
        drain_deadline_exceeded,
    }
}

fn log_listener_started(
    kind: ListenerKind,
    listener: &TcpListener,
    listener_id: usize,
    worker_id: usize,
) -> io::Result<()> {
    match kind {
        ListenerKind::C2s => tracing::debug!(
            listener_id,
            worker_id,
            port = listener.local_addr()?.port(),
            "c2s TCP worker listener started"
        ),
        ListenerKind::S2s => tracing::debug!(
            listener_id,
            worker_id,
            port = listener.local_addr()?.port(),
            "s2s TCP worker listener started"
        ),
        ListenerKind::Component => tracing::debug!(
            listener_id,
            worker_id,
            port = listener.local_addr()?.port(),
            "component TCP worker listener started"
        ),
    }
    Ok(())
}

fn log_connection_closed(
    kind: ListenerKind,
    listener_id: usize,
    worker_id: usize,
    error: &io::Error,
) {
    match kind {
        ListenerKind::C2s => {
            tracing::debug!(listener_id, worker_id, error_kind = ?error.kind(), "c2s connection closed before admission")
        }
        ListenerKind::S2s => {
            tracing::debug!(listener_id, worker_id, error_kind = ?error.kind(), "s2s connection closed before admission")
        }
        ListenerKind::Component => {
            tracing::debug!(listener_id, worker_id, error_kind = ?error.kind(), "component connection closed before admission")
        }
    }
}

fn log_accept_delayed(kind: ListenerKind, listener_id: usize, worker_id: usize, error: &io::Error) {
    match kind {
        ListenerKind::C2s => {
            tracing::warn!(listener_id, worker_id, error_kind = ?error.kind(), "c2s accept delayed by resource exhaustion")
        }
        ListenerKind::S2s => {
            tracing::warn!(listener_id, worker_id, error_kind = ?error.kind(), "s2s accept delayed by resource exhaustion")
        }
        ListenerKind::Component => {
            tracing::warn!(listener_id, worker_id, error_kind = ?error.kind(), "component accept delayed by resource exhaustion")
        }
    }
}

pub(crate) async fn drain_connections<F: Future<Output = ()>, S: Unpin>(
    mut active: FuturesUnordered<ConnectionTask<F, S>>,
    deadline: Instant,
    kind: ListenerKind,
    mut closed: impl FnMut(usize),
) -> io::Result<()> {
    until_deadline(deadline, async {
        while active.next().await.is_some() {
            closed(active.len());
        }
    })
    .await
    .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, DrainDeadline(kind)))
}

enum ListenerEvent {
    Accepted(io::Result<(TcpStream, SocketAddr)>),
    Closed,
}
fn resource_exhausted(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::OutOfMemory
        || matches!(
            error.raw_os_error().map(Errno::from_raw),
            Some(Errno::EMFILE | Errno::ENFILE | Errno::ENOBUFS | Errno::ENOMEM)
        )
}

fn listener_error(listener_id: usize, worker_id: usize, error: io::Error) -> io::Error {
    io::Error::new(
        error.kind(),
        format!("listener {listener_id} on worker {worker_id}: {error}"),
    )
}

#[cfg(test)]
mod tests;
