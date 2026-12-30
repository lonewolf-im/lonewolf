// SPDX-License-Identifier: Apache-2.0

use std::cmp::Reverse;
use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use async_channel::{Receiver, Sender};
use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Either, Shared};
use futures_util::io::{ReadHalf, WriteHalf};
use futures_util::task::AtomicWaker;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_util::race::race;
use lonewolf_xmpp::parser::{MAX_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};
use lonewolf_xmpp::stanza::{RoutedStanza, StanzaNamespace};
use parking_lot::Mutex as PlMutex;
use rustls::pki_types::CertificateDer;
use tokio::io::BufReader;
use tokio_util::compat::Compat;

use super::ConnectionSocket;
use super::connections::{ConnectionRegistry, ConnectionTraffic, TlsSummary};
use super::dns::Resolver;
use super::log_domain;
use super::metrics::{
    AdmissionReason, ConnectionGauge, DropReason, LinkEviction, LinkSnapshot, LinkStats, S2sMetrics,
};
use super::revocation::{PeerRevocation, PeerVerification, RevocationVerdict};
use super::stream::traffic::{ConnectionActivity, S2sByteObserver};
use super::stream::{S2sReader, S2sWriter};
use crate::config::{TlsMode, limits::S2sLimits};
use crate::delivery::{WorkGroup, WorkGuard, WorkHandle};
use crate::hosts::{Hosts, peer_identity::PeerTrust};
use crate::router::RouterHandle;
use crate::shutdown::until_deadline;
use crate::xml_stream::traffic::ObservedIo;
use crate::xml_stream::{charged_extent, compact, is_notification, refusal_of_answer, with_queued};

mod bidi;
pub(crate) mod connect;
pub(crate) mod duplex;
pub(crate) use bidi::BidiRegistration;

type ClientTlsTransport = ObservedIo<
    futures_rustls::client::TlsStream<
        Pin<Box<AsyncStream<ObservedIo<TcpStream, S2sByteObserver>>>>,
    >,
    ConnectionActivity,
>;
type ClientTlsInput = BufReader<Compat<ReadHalf<ClientTlsTransport>>>;
type ClientTlsOutput = WriteHalf<ClientTlsTransport>;

pub(crate) struct OutboundStream<A: ChunkAllocator> {
    pub(crate) bidi: bool,
    _socket: ConnectionSocket,
    pub(crate) reader: S2sReader<A, ClientTlsInput>,
    pub(crate) writer: S2sWriter<ClientTlsOutput>,
    pub(crate) valid_until: SystemTime,
    pub(crate) chain: Arc<[CertificateDer<'static>]>,
    pub(crate) revocation: Option<RevocationVerdict>,
    pub(crate) connection_id: u64,
    tls_mode: TlsMode,
    remote_address: SocketAddr,
    tls: TlsSummary,
    traffic: Arc<ConnectionTraffic>,
    _connection_gauge: ConnectionGauge,
}

#[cfg(test)]
mod bidi_tests;
pub(crate) mod bounce;
mod link;
#[cfg(test)]
mod manager_tests;
#[cfg(test)]
pub(crate) mod test_support;
pub(crate) use bounce::bounce;

type Pair = (Box<str>, Box<str>);
/// Resolves when the router stops, to the instant when links must stop writing.
type Stop = Shared<BoxFuture<'static, Instant>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RemoteFailure {
    NotFound,
    Timeout,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RemoteError {
    Busy,
    Stopped,
    TooManyNamespaces,
    Backoff(RemoteFailure),
}

pub(crate) struct RemoteRouter<A: ChunkAllocator> {
    inner: Arc<Inner<A>>,
}

#[derive(Clone)]
pub(crate) struct BidiIngress {
    pub(crate) storage: RedbStorage,
}

impl<A: ChunkAllocator> Clone for RemoteRouter<A> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct Inner<A: ChunkAllocator> {
    hosts: Hosts,
    trust: Arc<PeerTrust>,
    revocation: Arc<PeerRevocation>,
    resolver: Arc<Resolver>,
    limits: S2sLimits,
    allocator: A,
    metrics: Arc<S2sMetrics>,
    connections: Arc<ConnectionRegistry>,
    bidi: Option<BidiIngress>,
    next_standby: AtomicU64,
    state: PlMutex<State<A>>,
    work: WorkHandle,
    group: async_lock::Mutex<WorkGroup>,
    stopped: Stop,
}

struct Launch<A: ChunkAllocator> {
    guard: WorkGuard,
    queue: LinkQueue<A>,
    failures: u32,
}

pub(crate) struct LinkQueue<A: ChunkAllocator> {
    pair: Pair,
    counters: Arc<QueueCounters>,
    receiver: QueueReceiver<A>,
    current: Option<Queued<A>>,
}

enum FailureDisposition<A: ChunkAllocator> {
    HandedOff,
    Bounce(LinkQueue<A>),
    Shutdown(LinkQueue<A>),
}

impl<A: ChunkAllocator> LinkQueue<A> {
    fn is_drained(&self) -> bool {
        self.receiver.is_empty() && self.current.is_none()
    }
}

struct State<A: ChunkAllocator> {
    entries: HashMap<Pair, Entry<A>>,
    standby: HashMap<Pair, Vec<Standby<A>>>,
    /// Evicted established links that are still closing their stream in order.
    closing: Arc<AtomicUsize>,
    stopped: bool,
    flush_until: Option<Instant>,
    stop: Option<oneshot::Sender<Instant>>,
}

struct Standby<A: ChunkAllocator> {
    id: u64,
    sender: Sender<LinkQueue<A>>,
}

enum Entry<A: ChunkAllocator> {
    Link(LinkHandle<A>),
    Backoff {
        started_at: Instant,
        delay: Duration,
        condition: RemoteFailure,
        failures: u32,
    },
}

struct LinkHandle<A: ChunkAllocator> {
    sender: Sender<Queued<A>>,
    counters: Arc<QueueCounters>,
    phase: Phase,
    /// When a stanza was last admitted for the pair; nothing the peer sends counts.
    last_used: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    Dialing(Instant),
    Established(IpAddr),
    Inbound,
}

fn new_link<A: ChunkAllocator>(
    pair: Pair,
    capacity: usize,
    now: Instant,
) -> (LinkHandle<A>, LinkQueue<A>) {
    let (sender, receiver) = async_channel::bounded(capacity);
    let counters = Arc::new(QueueCounters::default());
    (
        LinkHandle {
            sender,
            counters: Arc::clone(&counters),
            phase: Phase::Dialing(now),
            last_used: now,
        },
        LinkQueue {
            pair,
            counters,
            receiver: QueueReceiver(receiver),
            current: None,
        },
    )
}

/// Variant order is the eviction priority: expired failures, most overdue first, then the failure that expires first.
#[derive(Eq, Ord, PartialEq, PartialOrd)]
enum FailureOrder {
    Expired(Reverse<Duration>),
    Cached(Duration),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Eviction {
    Close,
    Abort,
}

#[derive(Clone, Copy)]
struct TableLimits {
    capacity: usize,
    connect_timeout: Duration,
}

impl TableLimits {
    fn of(limits: &S2sLimits) -> Self {
        Self {
            capacity: limits.max_outbound_links.get(),
            connect_timeout: Duration::from_secs(limits.connect_timeout_secs.get()),
        }
    }

    /// The share of the table one remote address may hold, that connection attempts may hold
    /// before established links stop giving way to them, and that evicted links may spend closing.
    fn share(self) -> usize {
        (self.capacity / 16).max(1)
    }
}

/// Groups links by the operator behind their remote address: an IPv6 host usually holds a whole /64,
/// and IPv4-mapped and well-known NAT64 addresses carry the IPv4 address of the real peer.
fn address_group(address: IpAddr) -> IpAddr {
    const NAT64_PREFIX: u128 = 0x0064_ff9b_0000_0000_0000_0000;
    match address {
        IpAddr::V4(address) => IpAddr::V4(address),
        IpAddr::V6(address) => {
            if let Some(mapped) = address.to_ipv4_mapped() {
                return IpAddr::V4(mapped);
            }
            let bits = u128::from(address);
            if bits >> 32 == NAT64_PREFIX {
                return IpAddr::V4(Ipv4Addr::from(bits as u32));
            }
            IpAddr::V6(Ipv6Addr::from(bits & !u128::from(u64::MAX)))
        }
    }
}

fn keep_min<T: Ord>(slot: &mut Option<T>, candidate: T) {
    if slot.as_ref().is_none_or(|current| candidate < *current) {
        *slot = Some(candidate);
    }
}

const KEPT: u8 = 0;
const CLOSE: u8 = 1;
const ABORT: u8 = 2;

#[derive(Default)]
struct QueueCounters {
    count: AtomicUsize,
    bytes: AtomicUsize,
    ready: AtomicBool,
    eviction: AtomicU8,
    eviction_waker: AtomicWaker,
}

impl QueueCounters {
    fn evict(&self, eviction: Eviction) {
        let value = match eviction {
            Eviction::Close => CLOSE,
            Eviction::Abort => ABORT,
        };
        self.eviction.store(value, Ordering::Release);
        self.eviction_waker.wake();
    }

    fn eviction(&self) -> Option<Eviction> {
        match self.eviction.load(Ordering::Acquire) {
            KEPT => None,
            CLOSE => Some(Eviction::Close),
            _ => Some(Eviction::Abort),
        }
    }

    /// Resolves once the link has left the table to make room for another pair.
    fn evicted(&self) -> impl std::future::Future<Output = Eviction> + '_ {
        self.evicted_when(|_| true)
    }

    /// Resolves once the link has left the table and must drop its transport without closing it.
    fn aborted(&self) -> impl std::future::Future<Output = Eviction> + '_ {
        self.evicted_when(|eviction| eviction == Eviction::Abort)
    }

    fn evicted_when(
        &self,
        wanted: fn(Eviction) -> bool,
    ) -> impl std::future::Future<Output = Eviction> + '_ {
        std::future::poll_fn(move |cx| {
            self.eviction_waker.register(cx.waker());
            match self.eviction().filter(|eviction| wanted(*eviction)) {
                Some(eviction) => std::task::Poll::Ready(eviction),
                None => std::task::Poll::Pending,
            }
        })
    }
}

/// Releases the closing share an evicted established link took, once its task ends.
struct ClosingShare {
    closing: Arc<AtomicUsize>,
    counters: Arc<QueueCounters>,
    released: bool,
}

impl ClosingShare {
    /// Gives the share back once the link's transport is gone; later calls and the drop do nothing.
    fn release(&mut self) {
        if !self.released && self.counters.eviction() == Some(Eviction::Close) {
            self.released = true;
            self.closing.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl Drop for ClosingShare {
    fn drop(&mut self) {
        self.release();
    }
}

struct QueueReceiver<A: ChunkAllocator>(Receiver<Queued<A>>);

impl<A: ChunkAllocator> std::ops::Deref for QueueReceiver<A> {
    type Target = Receiver<Queued<A>>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl<A: ChunkAllocator> Drop for QueueReceiver<A> {
    fn drop(&mut self) {
        // The sender can retain buffered stanzas after the receiver is dropped.
        self.0.close();
        while let Ok(queued) = self.0.try_recv() {
            drop(queued);
        }
    }
}

struct Reservation {
    counters: Arc<QueueCounters>,
    bytes: usize,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.counters.count.fetch_sub(1, Ordering::Relaxed);
        self.counters.bytes.fetch_sub(self.bytes, Ordering::Relaxed);
    }
}

struct Queued<A: ChunkAllocator> {
    stanza: RoutedStanza<A>,
    reservation: Option<Reservation>,
    write_outcome_recorded: bool,
}

impl<A: ChunkAllocator> Queued<A> {
    fn into_stanza(self) -> RoutedStanza<A> {
        drop(self.reservation);
        self.stanza
    }
}

impl<A: ChunkAllocator> LinkHandle<A> {
    fn enqueue(
        &self,
        stanza: RoutedStanza<A>,
        bytes: usize,
        limits: &S2sLimits,
    ) -> Result<(), RemoteError> {
        let is_notification = is_notification(&stanza);
        self.counters
            .count
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let limit = limits.max_queued_stanzas_per_link.get();
                with_queued(used, 1, limit, is_notification)
            })
            .map_err(|_| RemoteError::Busy)?;
        if self
            .counters
            .bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let limit = limits.max_queued_bytes_per_link.get();
                with_queued(used, bytes, limit, is_notification)
            })
            .is_err()
        {
            self.counters.count.fetch_sub(1, Ordering::Relaxed);
            return Err(RemoteError::Busy);
        }
        let queued = Queued {
            write_outcome_recorded: false,
            stanza,
            reservation: Some(Reservation {
                counters: Arc::clone(&self.counters),
                bytes,
            }),
        };
        self.sender.try_send(queued).map_err(|_| RemoteError::Busy)
    }
}

impl<A: ChunkAllocator> State<A> {
    fn find(&self, local: &str, remote: &str) -> Option<&Entry<A>> {
        self.entries
            .iter()
            .find(|((l, r), _)| l.as_ref() == local && r.as_ref() == remote)
            .map(|(_, entry)| entry)
    }

    fn find_mut(&mut self, local: &str, remote: &str) -> Option<&mut Entry<A>> {
        self.entries
            .iter_mut()
            .find(|((l, r), _)| l.as_ref() == local && r.as_ref() == remote)
            .map(|(_, entry)| entry)
    }

    fn active_backoff(&self, local: &str, remote: &str, now: Instant) -> Option<RemoteFailure> {
        match self.find(local, remote) {
            Some(Entry::Backoff {
                started_at,
                delay,
                condition,
                ..
            }) if now.saturating_duration_since(*started_at) < *delay => Some(*condition),
            _ => None,
        }
    }

    /// Returns the failures recorded for the pair, and the kind of entry that left the table to make room for it.
    fn retry_count(
        &mut self,
        local: &str,
        remote: &str,
        now: Instant,
        table: TableLimits,
    ) -> Result<(u32, Option<LinkEviction>), RemoteError> {
        if let Some(condition) = self.active_backoff(local, remote, now) {
            return Err(RemoteError::Backoff(condition));
        }
        match self.find(local, remote) {
            Some(Entry::Backoff { failures, .. }) => return Ok((*failures, None)),
            Some(Entry::Link(_)) => return Ok((0, None)),
            None => {}
        }
        if self.entries.len() < table.capacity {
            return Ok((0, None));
        }
        let Some(victim) = self.eviction_victim(now, table) else {
            return Err(RemoteError::Busy);
        };
        let evicted = match self.entries.remove(&victim) {
            Some(Entry::Link(link)) => match link.phase {
                Phase::Established(_) => {
                    let eviction = if self.closing.load(Ordering::Acquire) < table.share() {
                        self.closing.fetch_add(1, Ordering::AcqRel);
                        Eviction::Close
                    } else {
                        Eviction::Abort
                    };
                    link.counters.evict(eviction);
                    LinkEviction::Established
                }
                Phase::Dialing(_) | Phase::Inbound => {
                    link.counters.evict(Eviction::Abort);
                    LinkEviction::Attempt
                }
            },
            _ => LinkEviction::CachedFailure,
        };
        Ok((0, Some(evicted)))
    }

    /// Picks the entry that gives way to a new pair when the table is full, or none when every
    /// entry must keep its place.
    ///
    /// Cached failures go first, then attempts older than the connect timeout, then established
    /// links of a remote address above its share. Established links within their share go next,
    /// but only while attempts hold less than their share, so a flood of attempts cannot push
    /// out live links. The oldest attempt goes last. A queue carried by an inbound stream never
    /// gives way.
    fn eviction_victim(&self, now: Instant, table: TableLimits) -> Option<Pair> {
        let mut failure = None;
        let mut stalled = None;
        let mut oldest = None;
        let mut attempts = 0;
        let mut established = false;
        for (pair, entry) in &self.entries {
            match entry {
                Entry::Backoff {
                    started_at, delay, ..
                } => {
                    let elapsed = now.saturating_duration_since(*started_at);
                    let order = match elapsed.checked_sub(*delay) {
                        Some(overdue) => FailureOrder::Expired(Reverse(overdue)),
                        None => FailureOrder::Cached(delay.saturating_sub(elapsed)),
                    };
                    keep_min(&mut failure, (order, pair));
                }
                Entry::Link(link) => match link.phase {
                    Phase::Dialing(since) => {
                        attempts += 1;
                        if now.saturating_duration_since(since) > table.connect_timeout {
                            keep_min(&mut stalled, (since, pair));
                        }
                        keep_min(&mut oldest, (since, pair));
                    }
                    Phase::Established(_) => established = true,
                    Phase::Inbound => {}
                },
            }
        }
        if let Some((_, pair)) = failure {
            return Some(pair.clone());
        }
        if let Some((_, pair)) = stalled {
            return Some(pair.clone());
        }
        if established {
            let share = table.share();
            let mut groups: HashMap<IpAddr, usize> = HashMap::new();
            for entry in self.entries.values() {
                if let Entry::Link(LinkHandle {
                    phase: Phase::Established(group),
                    ..
                }) = entry
                {
                    *groups.entry(*group).or_default() += 1;
                }
            }
            let mut crowded = None;
            let mut quiet = None;
            for (pair, entry) in &self.entries {
                let Entry::Link(link) = entry else { continue };
                let Phase::Established(group) = link.phase else {
                    continue;
                };
                let size = groups.get(&group).copied().unwrap_or_default();
                let queued = link.counters.count.load(Ordering::Relaxed) > 0;
                if size > share {
                    keep_min(&mut crowded, (Reverse(size), queued, link.last_used, pair));
                } else if attempts < share {
                    keep_min(&mut quiet, (queued, link.last_used, pair));
                }
            }
            if let Some((.., pair)) = crowded {
                return Some(pair.clone());
            }
            if let Some((.., pair)) = quiet {
                return Some(pair.clone());
            }
        }
        oldest.map(|(_, pair)| pair.clone())
    }

    fn owns(&self, pair: &Pair, counters: &Arc<QueueCounters>) -> bool {
        matches!(self.entries.get(pair), Some(Entry::Link(link)) if Arc::ptr_eq(&link.counters, counters))
    }

    /// Returns whether the router stopped and its links have no time left to write.
    fn flush_expired(&self) -> bool {
        self.flush_until
            .is_some_and(|until| crate::clock::now() >= until)
    }

    /// Returns whether the link still holds its slot.
    fn set_phase(&mut self, pair: &Pair, counters: &Arc<QueueCounters>, phase: Phase) -> bool {
        match self.entries.get_mut(pair) {
            Some(Entry::Link(link)) if Arc::ptr_eq(&link.counters, counters) => {
                link.phase = phase;
                true
            }
            _ => false,
        }
    }
}

impl<A: ChunkAllocator + Clone> RemoteRouter<A> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The router takes ownership of the services shared by its workers."
    )]
    pub(crate) fn new(
        hosts: Hosts,
        peers: PeerVerification,
        resolver: Arc<Resolver>,
        limits: &S2sLimits,
        allocator: A,
        metrics: Arc<S2sMetrics>,
        connections: Arc<ConnectionRegistry>,
        bidi: Option<BidiIngress>,
    ) -> Self {
        let group = WorkGroup::new();
        let work = group.handle();
        let (stop, stopped) = oneshot::channel();
        let inner = Arc::new(Inner {
            hosts,
            trust: peers.trust,
            revocation: peers.revocation,
            resolver,
            limits: limits.clone(),
            allocator,
            metrics,
            connections,
            bidi,
            next_standby: AtomicU64::new(0),
            state: PlMutex::new(State {
                entries: HashMap::new(),
                standby: HashMap::new(),
                closing: Arc::default(),
                stopped: false,
                flush_until: None,
                stop: Some(stop),
            }),
            work,
            group: async_lock::Mutex::new(group),
            stopped: async move { stopped.await.unwrap_or_else(|_| crate::clock::now()) }
                .boxed()
                .shared(),
        });
        let source: Arc<dyn LinkStats> = inner.clone();
        inner.metrics.set_link_source(Arc::downgrade(&source));
        Self { inner }
    }

    pub(crate) fn bidirectional(&self) -> bool {
        self.inner.bidi.is_some()
    }

    /// Lets the next stanza for the pair connect at once, and keeps the failure count so that a further failure waits longer.
    /// Call this once for each new stream that the peer authenticates for this domain pair.
    pub(crate) fn end_backoff(&self, local: &str, remote: &str) {
        let ended = match self.inner.state.lock().find_mut(local, remote) {
            Some(Entry::Backoff { delay, .. }) => {
                *delay = Duration::ZERO;
                true
            }
            _ => false,
        };
        if ended {
            tracing::debug!(local_domain = %log_domain(local), remote_domain = %log_domain(remote), "s2s retry wait ended");
        }
    }

    /// Admits `stanza`, and an IQ answer that is refused for its namespaces is replaced by an error to the same peer.
    pub(crate) fn route(
        &self,
        router: &RouterHandle<A>,
        local: &str,
        remote: &str,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RemoteError> {
        let (task, result) = self.admit_or_refuse(local, remote, stanza);
        if let Some(task) = task {
            self.launch(router, task);
        }
        result
    }

    fn admit_or_refuse(
        &self,
        local: &str,
        remote: &str,
        stanza: RoutedStanza<A>,
    ) -> (Option<Launch<A>>, Result<(), RemoteError>) {
        let source = stanza.clone();
        match self.admit(local, remote, stanza) {
            Ok(task) => (task, Ok(())),
            Err(RemoteError::TooManyNamespaces) => {
                let task = refusal_of_answer(&source)
                    .and_then(|refusal| self.admit(local, remote, refusal).ok().flatten());
                (task, Err(RemoteError::TooManyNamespaces))
            }
            Err(error) => (None, Err(error)),
        }
    }

    fn launch(&self, router: &RouterHandle<A>, task: Launch<A>) {
        let inner = Arc::clone(&self.inner);
        let router = router.clone();
        compio::runtime::spawn(link::task(
            task.guard,
            inner,
            router,
            task.queue,
            task.failures,
        ))
        .detach();
    }

    fn admit(
        &self,
        local: &str,
        remote: &str,
        stanza: RoutedStanza<A>,
    ) -> Result<Option<Launch<A>>, RemoteError> {
        {
            let state = self.inner.state.lock();
            let refusal = if state.stopped {
                Some((RemoteError::Stopped, AdmissionReason::Stopped))
            } else {
                state
                    .active_backoff(local, remote, crate::clock::now())
                    .map(|condition| (RemoteError::Backoff(condition), AdmissionReason::Backoff))
            };
            if let Some((error, reason)) = refusal {
                self.inner.metrics.admission_rejected(reason);
                return Err(error);
            }
        }
        let stanza = compact(stanza);
        let extent = charged_extent(
            &stanza,
            StanzaNamespace::Server,
            self.inner.limits.max_queued_bytes_per_link.get(),
        );
        let bytes = extent.map(|(bytes, _)| bytes);
        if extent.is_some_and(|(_, declarations)| {
            declarations + STREAM_HEADER_NAMESPACE_BINDINGS > MAX_NAMESPACE_BINDINGS
        }) {
            self.inner
                .metrics
                .admission_rejected(AdmissionReason::NamespaceLimit);
            return Err(RemoteError::TooManyNamespaces);
        }
        let mut state = self.inner.state.lock();
        if state.stopped {
            self.inner
                .metrics
                .admission_rejected(AdmissionReason::Stopped);
            return Err(RemoteError::Stopped);
        }
        let Some(bytes) = bytes else {
            self.inner
                .metrics
                .admission_rejected(AdmissionReason::QueueFull);
            return Err(RemoteError::Busy);
        };
        let now = crate::clock::now();
        let failures =
            match state.retry_count(local, remote, now, TableLimits::of(&self.inner.limits)) {
                Ok((failures, evicted)) => {
                    if let Some(evicted) = evicted {
                        self.inner.metrics.link_evicted(evicted);
                    }
                    failures
                }
                Err(error) => {
                    self.inner.metrics.admission_rejected(
                        if matches!(error, RemoteError::Backoff(_)) {
                            AdmissionReason::Backoff
                        } else {
                            AdmissionReason::LinkLimit
                        },
                    );
                    return Err(error);
                }
            };
        if let Some(Entry::Link(handle)) = state.find_mut(local, remote) {
            if let Err(error) = handle.enqueue(stanza, bytes, &self.inner.limits) {
                self.inner
                    .metrics
                    .admission_rejected(AdmissionReason::QueueFull);
                return Err(error);
            }
            handle.last_used = now;
            return Ok(None);
        }
        let (handle, queue) = new_link(
            (local.into(), remote.into()),
            self.inner.limits.max_queued_stanzas_per_link.get(),
            now,
        );
        if let Err(error) = handle.enqueue(stanza, bytes, &self.inner.limits) {
            self.inner
                .metrics
                .admission_rejected(AdmissionReason::QueueFull);
            return Err(error);
        }
        state
            .entries
            .insert(queue.pair.clone(), Entry::Link(handle));
        let guard = self.inner.work.start();
        Ok(Some(Launch {
            guard,
            queue,
            failures,
        }))
    }

    pub(crate) fn stop(&self) {
        let mut state = self.inner.state.lock();
        state.stopped = true;
        state.standby.clear();
        state
            .entries
            .retain(|_, entry| matches!(entry, Entry::Link(_)));
        if let Some(stop) = state.stop.take() {
            let flush_until = crate::clock::now() + crate::STOP_FLUSH_GRACE;
            state.flush_until = Some(flush_until);
            let _ = stop.send(flush_until);
        }
    }

    pub(crate) async fn join(&self, deadline: Instant) -> io::Result<()> {
        self.stop();
        until_deadline(deadline, async {
            self.inner.group.lock().await.drain().await;
        })
        .await
        .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "s2s outbound shutdown timed out"))
    }

    fn register(&self) -> Option<WorkGuard> {
        let state = self.inner.state.lock();
        (!state.stopped).then(|| self.inner.work.start())
    }

    pub(crate) fn bounce(
        &self,
        router: &RouterHandle<A>,
        stanza: RoutedStanza<A>,
        condition: lonewolf_xmpp::stanza::StanzaErrorCondition,
    ) -> Result<(), RemoteError> {
        let Some(guard) = self.register() else {
            self.inner.metrics.dropped(DropReason::Shutdown, 1);
            self.inner
                .metrics
                .admission_rejected(AdmissionReason::Stopped);
            return Err(RemoteError::Stopped);
        };
        let router = router.clone();
        compio::runtime::spawn(guard.run(async move {
            bounce(&router, &stanza, condition).await;
        }))
        .detach();
        Ok(())
    }

    pub(crate) fn unsupported(&self) {
        self.inner
            .metrics
            .admission_rejected(AdmissionReason::Unsupported);
    }
}

impl<A: ChunkAllocator> LinkStats for Inner<A> {
    fn snapshot(&self) -> LinkSnapshot {
        let state = self.state.lock();
        let mut snapshot = LinkSnapshot::default();
        for entry in state.entries.values() {
            match entry {
                Entry::Backoff { .. } => snapshot.backoff += 1,
                Entry::Link(handle) => {
                    if handle.counters.ready.load(Ordering::Relaxed) {
                        snapshot.ready += 1;
                    } else {
                        snapshot.connecting += 1;
                    }
                    snapshot.queued_stanzas += handle.counters.count.load(Ordering::Relaxed) as u64;
                    snapshot.queued_bytes += handle.counters.bytes.load(Ordering::Relaxed) as u64;
                }
            }
        }
        snapshot
    }
}

fn backoff_delay(limits: &S2sLimits, failures: u32, jitter: u16) -> Duration {
    let maximum = u128::from(limits.failure_backoff_max_secs.get()) * 1_000_000_000;
    let initial = u128::from(limits.failure_backoff_initial_secs.get()) * 1_000_000_000;
    let nominal = 1_u128
        .checked_shl(failures.saturating_sub(1))
        .and_then(|factor| initial.checked_mul(factor))
        .unwrap_or(maximum)
        .min(maximum);
    let nanos = (nominal * u128::from(jitter) / 1000).min(maximum);
    Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    )
}

fn jitter() -> u16 {
    draw_jitter(|bytes| aws_lc_rs::rand::fill(bytes).is_ok())
}

fn draw_jitter(mut fill: impl FnMut(&mut [u8]) -> bool) -> u16 {
    const RANGE: u32 = 401;
    const CEILING: u32 = (u16::MAX as u32 + 1) / RANGE * RANGE;
    loop {
        let mut bytes = [0; 2];
        if !fill(&mut bytes) {
            return 1000;
        }
        let value = u32::from(u16::from_ne_bytes(bytes));
        if value < CEILING {
            return 800 + (value % RANGE) as u16;
        }
    }
}

fn stopping<F: std::future::Future>(
    stop: impl std::future::Future,
    work: F,
) -> impl std::future::Future<Output = Option<F::Output>> {
    race(stop, work).map(|result| match result {
        Either::Left(_) => None,
        Either::Right(value) => Some(value),
    })
}

impl<A: ChunkAllocator> Inner<A> {
    fn remove(&self, pair: &Pair, counters: &Arc<QueueCounters>) {
        let mut state = self.state.lock();
        if state.owns(pair, counters) {
            state.entries.remove(pair);
        }
    }

    fn dialing(&self, queue: &LinkQueue<A>) {
        self.state.lock().set_phase(
            &queue.pair,
            &queue.counters,
            Phase::Dialing(crate::clock::now()),
        );
    }

    /// Returns false when the attempt lost its slot before it could be marked established.
    fn established(&self, queue: &LinkQueue<A>, remote_address: IpAddr) -> bool {
        self.state.lock().set_phase(
            &queue.pair,
            &queue.counters,
            Phase::Established(address_group(remote_address)),
        )
    }

    fn closing_share(&self, queue: &LinkQueue<A>) -> ClosingShare {
        ClosingShare {
            closing: Arc::clone(&self.state.lock().closing),
            counters: Arc::clone(&queue.counters),
            released: false,
        }
    }

    fn failed(
        &self,
        queue: LinkQueue<A>,
        failures: u32,
        condition: RemoteFailure,
        now: Instant,
        jitter: u16,
    ) -> FailureDisposition<A> {
        let mut state = self.state.lock();
        let owns = state.owns(&queue.pair, &queue.counters);
        if state.stopped {
            if owns {
                state.entries.remove(&queue.pair);
            }
            return FailureDisposition::Shutdown(queue);
        }
        if !owns {
            // Another pair took the slot, so the failure is not remembered.
            return FailureDisposition::Bounce(queue);
        }
        let queue = match state.offer_standby(queue, &self.metrics) {
            Ok(()) => return FailureDisposition::HandedOff,
            Err(queue) => queue,
        };
        let failures = failures.saturating_add(1);
        state.entries.insert(
            queue.pair.clone(),
            Entry::Backoff {
                started_at: now,
                delay: backoff_delay(&self.limits, failures, jitter),
                condition,
                failures,
            },
        );
        FailureDisposition::Bounce(queue)
    }
}

fn ready(counters: &QueueCounters, failures: &mut u32) {
    *failures = 0;
    counters.ready.store(true, Ordering::Relaxed);
}
