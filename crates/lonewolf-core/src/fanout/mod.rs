// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::io;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::Poll;
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Either, Shared};
use futures_util::stream::{FuturesUnordered, StreamExt};
use lonewolf_extension::delivery::DeliveryError;
use lonewolf_extension::service::{
    FanOut, LaneId, Outgoing, Reservation, StanzaSource, Undeliverable, UndeliverableReport,
};
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_util::core_dispatcher::{DispatchHandle, Task, current_worker_index};
use lonewolf_util::race::race;
use lonewolf_xmpp::jid::Jid;

use crate::delivery::WorkGroup;
use crate::router::metrics::{BestEffortDrop, DropReason, ParkTrigger, ServiceMetrics};
use crate::router::{Destination, RoutedStanza, RouterHandle};
use crate::stages::Stage;
use crate::stages::service::{
    Admitted, LaneDelivery, ServiceDelivery, report_undeliverable, route_from_service,
    write_admitted,
};
use parking::{Cause, Entry, Front, Held, KeyRef, Limits, Parking, Seen, measure, owner_of};

mod parking;

pub(crate) const LANE_BUDGET_STANZAS: u32 = 16_384;

/// Buffered per parked recipient; its admitted head, a carried stanza and a held source are not counted.
pub(crate) const PARKED_STANZAS: usize = 64;

/// Parked recipients per lane. With a full buffer each, they hold as many stanzas as the lane budget admits.
pub(crate) const MAX_PARKED_RECIPIENTS: usize = 256;

/// Serialized bytes buffered per parked recipient, counted like the s2s link queue counts them.
pub(crate) const PARKED_BYTES: usize = 1 << 20;

/// Serialized bytes parked on one lane.
pub(crate) const LANE_PARKED_BYTES: usize = 64 << 20;

/// Serialized bytes an owner may hold before others can evict its entries to make room.
pub(crate) const OWNER_PARKED_BYTES: usize = LANE_PARKED_BYTES / PARKED_PER_OWNER;

/// Parked recipients per owner once the lane is at its limit.
pub(crate) const PARKED_PER_OWNER: usize = 16;

/// A recipient that makes no progress for this long is given up on. A tombstone lives as long.
pub(crate) const PARK_TIMEOUT: Duration = Duration::from_secs(15);

/// Bounds the total time a recipient stays parked, however slowly it progresses.
pub(crate) const PARK_CEILING: Duration = Duration::from_secs(60);

pub(crate) const PARK_RETRY_MIN: Duration = Duration::from_millis(5);
pub(crate) const PARK_RETRY_MAX: Duration = Duration::from_millis(250);

/// Given-up recipients remembered per lane so their late stanzas are dropped without a second report.
pub(crate) const MAX_TOMBSTONES: usize = 4_096;

/// Caps queued unmetered sources per lane so a misbehaving extension cannot grow the queue without bound.
pub(crate) const UNMETERED_SOURCES_PER_LANE: u32 = 65_536;

type Stop = Shared<BoxFuture<'static, Instant>>;
#[cfg(test)]
type Consumer = std::pin::Pin<Box<dyn std::future::Future<Output = ()>>>;

struct Queued<A: ChunkAllocator> {
    source: Box<dyn StanzaSource<A>>,
    domain: Arc<str>,
    admission: Admission,
}

/// Returns the metered weight, or the unmetered slot, to the lane when the source ends or is dropped.
enum Admission {
    Metered {
        weight: u32,
        _reservation: Reservation,
    },
    Unmetered {
        _slot: UnmeteredSlot,
    },
}

struct UnmeteredSlot {
    metrics: Arc<ServiceMetrics>,
    lane: usize,
}

impl Drop for UnmeteredSlot {
    fn drop(&mut self) {
        if let Some(slot) = self.metrics.unmetered_lane(self.lane) {
            slot.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

struct Core<A: ChunkAllocator> {
    inboxes: Box<[async_channel::Sender<Queued<A>>]>,
    metrics: Arc<ServiceMetrics>,
    release: Arc<dyn Fn(LaneId, u32) + Send + Sync>,
}

impl<A: ChunkAllocator> Core<A> {
    fn lane(&self, lane: LaneId) -> Option<&AtomicU32> {
        self.metrics.lane(usize::from(lane.get()))
    }

    fn acquire(&self, lanes: &[(LaneId, u32)]) -> bool {
        if lanes.iter().any(|(lane, _)| self.lane(*lane).is_none()) {
            return false;
        }
        for (index, (lane, weight)) in lanes.iter().enumerate() {
            let reserved = self.lane(*lane).is_some_and(|slot| {
                slot.try_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                    queued
                        .checked_add(*weight)
                        .filter(|total| *total <= LANE_BUDGET_STANZAS)
                })
                .is_ok()
            });
            if !reserved {
                for (lane, weight) in &lanes[..index] {
                    (self.release)(*lane, *weight);
                }
                return false;
            }
        }
        true
    }

    fn send(&self, lane: LaneId, queued: Queued<A>) {
        if let Some(inbox) = self.inboxes.get(usize::from(lane.get())) {
            let _ = inbox.try_send(queued);
        }
    }

    fn unmetered_slot(&self, lane: LaneId) -> Result<UnmeteredSlot, DropReason> {
        let index = usize::from(lane.get());
        self.metrics
            .unmetered_lane(index)
            .ok_or(DropReason::UnknownLane)?
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |queued| {
                (queued < UNMETERED_SOURCES_PER_LANE).then_some(queued + 1)
            })
            .map_err(|_| DropReason::UnmeteredLimit)?;
        Ok(UnmeteredSlot {
            metrics: Arc::clone(&self.metrics),
            lane: index,
        })
    }
}

fn merged(lanes: &[(LaneId, u32)]) -> Option<Cow<'_, [(LaneId, u32)]>> {
    let distinct = lanes
        .iter()
        .enumerate()
        .all(|(index, (lane, _))| lanes[..index].iter().all(|(other, _)| other != lane));
    if distinct {
        return Some(Cow::Borrowed(lanes));
    }
    let mut totals: Vec<(LaneId, u32)> = Vec::with_capacity(lanes.len());
    for &(lane, weight) in lanes {
        match totals.iter_mut().find(|(other, _)| *other == lane) {
            Some((_, total)) => *total = total.checked_add(weight)?,
            None => totals.push((lane, weight)),
        }
    }
    Some(Cow::Owned(totals))
}

struct Handle<A: ChunkAllocator> {
    core: Arc<Core<A>>,
    domain: Arc<str>,
    allocator: A,
}

impl<A: ChunkAllocator + Clone> FanOut<A> for Handle<A> {
    fn lanes(&self) -> usize {
        self.core.inboxes.len()
    }

    fn current(&self) -> LaneId {
        let lane = current_worker_index()
            .filter(|index| *index < self.core.inboxes.len())
            .and_then(|index| u16::try_from(index).ok())
            .unwrap_or(0);
        LaneId::new(lane)
    }

    fn arena(&self) -> Result<Arena<A>, DeliveryError> {
        Ok(Arena::try_new_in(
            Default::default(),
            self.allocator.clone(),
        )?)
    }

    fn reserve(&self, lanes: &[(LaneId, u32)]) -> Option<Reservation> {
        let reserved = merged(lanes)
            .filter(|lanes| self.core.acquire(lanes))
            .map(|lanes| Reservation::new(&lanes, Arc::clone(&self.core.release)));
        if reserved.is_none() {
            self.core.metrics.refused();
        }
        reserved
    }

    fn submit(
        &self,
        reservation: &mut Reservation,
        lane: LaneId,
        weight: u32,
        source: Box<dyn StanzaSource<A>>,
    ) {
        let Some(held) = reservation.split(lane, weight) else {
            panic!("the reservation holds less than the submitted weight");
        };
        if weight == 0 {
            self.core.metrics.dropped(DropReason::Weight);
            return;
        }
        self.core.send(
            lane,
            Queued {
                source,
                domain: Arc::clone(&self.domain),
                admission: Admission::Metered {
                    weight,
                    _reservation: held,
                },
            },
        );
    }

    fn submit_unmetered(&self, lane: LaneId, source: Box<dyn StanzaSource<A>>) {
        let slot = match self.core.unmetered_slot(lane) {
            Ok(slot) => slot,
            Err(reason) => {
                self.core.metrics.dropped(reason);
                return;
            }
        };
        self.core.send(
            lane,
            Queued {
                source,
                domain: Arc::clone(&self.domain),
                admission: Admission::Unmetered { _slot: slot },
            },
        );
    }
}

pub(crate) struct LaneHub<A: ChunkAllocator> {
    core: Arc<Core<A>>,
    handles: BTreeMap<Arc<str>, Arc<Handle<A>>>,
}

impl<A: ChunkAllocator + Clone> LaneHub<A> {
    pub(crate) fn metrics(&self) -> Arc<ServiceMetrics> {
        Arc::clone(&self.core.metrics)
    }

    pub(crate) fn fan_out(&self, domain: &str) -> Option<Arc<dyn FanOut<A>>> {
        let handle: Arc<dyn FanOut<A>> = Arc::clone(self.handles.get(domain)?) as _;
        Some(handle)
    }
}

pub(crate) struct Lanes<A: ChunkAllocator> {
    hub: Arc<LaneHub<A>>,
    allocator: A,
    inboxes: Vec<async_channel::Receiver<Queued<A>>>,
    stop: Option<oneshot::Sender<Instant>>,
    stopped: Stop,
    tasks: FuturesUnordered<Task<()>>,
    limits: Limits,
}

impl<A: ChunkAllocator + Clone> Lanes<A> {
    pub(crate) fn new<'d>(
        workers: NonZeroUsize,
        domains: impl IntoIterator<Item = &'d str>,
        allocator: &A,
    ) -> Self {
        let metrics = Arc::new(ServiceMetrics::new(workers));
        let (senders, inboxes): (Vec<_>, Vec<_>) = (0..workers.get())
            .map(|_| async_channel::unbounded())
            .unzip();
        let release_metrics = Arc::clone(&metrics);
        let core = Arc::new(Core {
            inboxes: senders.into_boxed_slice(),
            metrics,
            release: Arc::new(move |lane, weight| {
                if let Some(slot) = release_metrics.lane(usize::from(lane.get())) {
                    slot.fetch_sub(weight, Ordering::Relaxed);
                }
            }),
        });
        let handles = domains
            .into_iter()
            .map(|domain| {
                let domain: Arc<str> = Arc::from(domain);
                let handle = Arc::new(Handle {
                    core: Arc::clone(&core),
                    domain: Arc::clone(&domain),
                    allocator: allocator.clone(),
                });
                (domain, handle)
            })
            .collect();
        let (stop, stopped) = oneshot::channel();
        Self {
            hub: Arc::new(LaneHub { core, handles }),
            allocator: allocator.clone(),
            inboxes,
            stop: Some(stop),
            stopped: async move {
                stopped
                    .await
                    .unwrap_or_else(|_| Instant::now() + crate::WORKER_SHUTDOWN_GRACE)
            }
            .boxed()
            .shared(),
            tasks: FuturesUnordered::new(),
            limits: Limits::PRODUCTION,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_limits(&mut self, limits: Limits) {
        self.limits = limits;
    }

    fn lane(&self, index: usize, router: &RouterHandle<A>, storage: &RedbStorage) -> Lane<A> {
        Lane {
            index,
            limits: self.limits,
            router: router.clone(),
            storage: storage.clone(),
            allocator: self.allocator.clone(),
            metrics: self.hub.metrics(),
        }
    }

    pub(crate) fn hub(&self) -> Arc<LaneHub<A>> {
        Arc::clone(&self.hub)
    }

    #[cfg(test)]
    pub(crate) fn inline(
        &mut self,
        router: &RouterHandle<A>,
        storage: &RedbStorage,
    ) -> Vec<Consumer> {
        let inboxes = std::mem::take(&mut self.inboxes);
        inboxes
            .into_iter()
            .enumerate()
            .map(|(index, inbox)| {
                let lane = self.lane(index, router, storage);
                Box::pin(consume(inbox, lane, self.stopped.clone())) as Consumer
            })
            .collect()
    }

    pub(crate) async fn start(
        &mut self,
        dispatcher: &DispatchHandle,
        router: &RouterHandle<A>,
        storage: &RedbStorage,
    ) -> io::Result<()> {
        let inboxes = std::mem::take(&mut self.inboxes);
        for (worker, inbox) in inboxes.into_iter().enumerate() {
            let lane = self.lane(worker, router, storage);
            let stopped = self.stopped.clone();
            let task = dispatcher
                .dispatch_at(worker, move |_| consume(inbox, lane, stopped))
                .await?;
            self.tasks.push(task);
        }
        Ok(())
    }

    pub(crate) fn stop(&mut self, deadline: Instant) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(deadline);
        }
    }

    pub(crate) async fn join(&mut self) -> io::Result<()> {
        let mut result = Ok(());
        while let Some(task) = self.tasks.next().await {
            if let Err(error) = task {
                result = result.and(Err(io::Error::other(error)));
            }
        }
        result
    }
}

struct Lane<A: ChunkAllocator> {
    index: usize,
    limits: Limits,
    router: RouterHandle<A>,
    storage: RedbStorage,
    allocator: A,
    metrics: Arc<ServiceMetrics>,
}

async fn consume<A: ChunkAllocator + Clone + 'static>(
    inbox: async_channel::Receiver<Queued<A>>,
    lane: Lane<A>,
    stopped: Stop,
) {
    let mut group = WorkGroup::new();
    let deadline = {
        let work = group.handle();
        let stage = Stage {
            router: &lane.router,
            storage: &lane.storage,
            allocator: &lane.allocator,
            work: &work,
        };
        let ctx = Ctx {
            stage: &stage,
            metrics: &lane.metrics,
            lane: lane.index,
        };
        let mut parking = Parking::new(Arc::clone(&lane.metrics), lane.index, lane.limits);
        let deliver = async {
            loop {
                retry(&ctx, &mut parking).await;
                let received = match parking.next_due() {
                    None => inbox.recv().await,
                    Some(at) => match race(inbox.recv(), crate::clock::sleep_until(at)).await {
                        Either::Left(received) => received,
                        Either::Right(()) => continue,
                    },
                };
                let Ok(queued) = received else {
                    break;
                };
                if let Some(run) = Run::new(queued, &lane.metrics) {
                    drive(&ctx, &mut parking, run).await;
                }
                yield_to_runtime().await;
            }
        };
        match race(pin!(deliver), stopped).await {
            Either::Left(()) => None,
            Either::Right(deadline) => Some(deadline),
        }
    };
    inbox.close();
    while inbox.try_recv().is_ok() {}
    match deadline {
        Some(deadline) => {
            let _ = compio::time::timeout_at(deadline, group.drain()).await;
        }
        None => group.drain().await,
    }
}

struct Ctx<'a, A: ChunkAllocator> {
    stage: &'a Stage<'a, A>,
    metrics: &'a ServiceMetrics,
    lane: usize,
}

async fn caught<T>(metrics: &ServiceMetrics, work: impl Future<Output = T>) -> Option<T> {
    match AssertUnwindSafe(work).catch_unwind().await {
        Ok(output) => Some(output),
        Err(_) => {
            metrics.dropped(DropReason::Panic);
            tracing::error!("service lane work panicked");
            None
        }
    }
}

fn caught_sync<T>(metrics: &ServiceMetrics, work: impl FnOnce() -> T) -> Option<T> {
    match std::panic::catch_unwind(AssertUnwindSafe(work)) {
        Ok(output) => Some(output),
        Err(_) => {
            metrics.dropped(DropReason::Panic);
            tracing::error!("service lane work panicked");
            None
        }
    }
}

fn parts<A: ChunkAllocator, R>(
    stanza: &RoutedStanza<A>,
    inspect: impl FnOnce(&str, &str) -> R,
) -> Option<R> {
    let view = stanza.resolve().ok()?;
    let from = view.from().ok()??.as_str();
    let to = view.to().ok()??.as_str();
    let bare = from.split_once('/').map_or(from, |(bare, _)| bare);
    Some(inspect(bare, to))
}

struct Pinned {
    from: Box<str>,
    to: Box<str>,
    recipient: u64,
}

struct Run<A: ChunkAllocator> {
    source: Box<dyn StanzaSource<A>>,
    domain: Arc<str>,
    remaining: u32,
    exhausted: bool,
    declared: bool,
    best_effort: bool,
    pinned: Option<Pinned>,
    admission: Option<Admission>,
}

impl<A: ChunkAllocator> Run<A> {
    /// A source whose declaration panics is dropped.
    fn new(queued: Queued<A>, metrics: &ServiceMetrics) -> Option<Self> {
        let remaining = match &queued.admission {
            Admission::Metered { weight, .. } => *weight,
            Admission::Unmetered { .. } => u32::MAX,
        };
        let declared = caught_sync(metrics, || queued.source.single_recipient())?;
        let best_effort = !declared && caught_sync(metrics, || queued.source.best_effort())?;
        Some(Self {
            source: queued.source,
            domain: queued.domain,
            remaining,
            exhausted: false,
            declared,
            best_effort,
            pinned: None,
            admission: Some(queued.admission),
        })
    }

    fn release_budget(&mut self) {
        self.admission = None;
    }

    fn pull(&mut self, metrics: &ServiceMetrics) -> Option<Outgoing<A>> {
        while !self.exhausted {
            let source = &mut self.source;
            let Some(next) = caught_sync(metrics, || source.next()).flatten() else {
                self.exhausted = true;
                break;
            };
            let Some(left) = self.remaining.checked_sub(1) else {
                metrics.dropped(DropReason::OverYield);
                self.exhausted = true;
                break;
            };
            self.remaining = left;
            match next {
                Ok(out) => return Some(out),
                Err(_) => metrics.failed(),
            }
        }
        None
    }

    /// The first stanza of a declared source fixes the key and the recipient number.
    fn conforms(&mut self, from: &str, to: &str, recipient: u64) -> bool {
        match &self.pinned {
            Some(pinned) => {
                pinned.recipient == recipient && *pinned.from == *from && *pinned.to == *to
            }
            None => {
                self.pinned = Some(Pinned {
                    from: Box::from(from),
                    to: Box::from(to),
                    recipient,
                });
                true
            }
        }
    }

    /// Pulls the next stanza of a source that is held; a stanza that strays stops the source.
    fn next_declared(&mut self, metrics: &ServiceMetrics) -> Option<Outgoing<A>> {
        loop {
            let out = self.pull(metrics)?;
            let conforming = parts(&out.stanza, |from, to| {
                self.conforms(from, to, out.recipient)
            });
            match conforming {
                Some(true) => return Some(out),
                Some(false) => {
                    metrics.dropped(DropReason::Mismatch);
                    self.exhausted = true;
                    return None;
                }
                None => metrics.failed(),
            }
        }
    }
}

struct Lost {
    key: KeyRef,
    recipient: u64,
    from: Box<str>,
    cause: Undeliverable,
    trigger: Option<ParkTrigger>,
}

impl Lost {
    fn of<A: ChunkAllocator>(
        entry: &mut Entry<A>,
        cause: Undeliverable,
        trigger: Option<ParkTrigger>,
    ) -> Self {
        Self {
            key: entry.key().clone(),
            recipient: entry.recipient,
            from: entry.take_from(),
            cause,
            trigger,
        }
    }
}

/// Removes the entry or never creates it, writes the tombstone, then awaits the one report.
async fn give_up<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    lost: Lost,
) {
    parking.tombstone(
        lost.key.clone(),
        lost.recipient,
        crate::clock::now() + PARK_TIMEOUT,
    );
    ctx.metrics.undeliverable(lost.cause);
    if let Some(trigger) = lost.trigger {
        ctx.metrics.parked_overflow(trigger);
    }
    tracing::debug!(
        service_domain = %lost.key.domain(),
        lane = ctx.lane,
        cause = ?lost.cause,
        trigger = lost.trigger.map(ParkTrigger::label),
        "service recipient given up"
    );
    caught(
        ctx.metrics,
        notify_parsed(
            ctx,
            lost.key.domain(),
            &lost.from,
            lost.key.to(),
            lost.recipient,
            lost.cause,
        ),
    )
    .await;
}

enum Written<A: ChunkAllocator> {
    Delivered,
    Skipped,
    Busy(Admitted<A>),
    Lost(Undeliverable),
}

fn written<A: ChunkAllocator>(metrics: &ServiceMetrics, delivery: LaneDelivery<A>) -> Written<A> {
    match delivery {
        LaneDelivery::Busy(admitted) => Written::Busy(admitted),
        LaneDelivery::Done(ServiceDelivery::Delivered) => Written::Delivered,
        LaneDelivery::Done(ServiceDelivery::Filtered) => Written::Skipped,
        LaneDelivery::Done(ServiceDelivery::Gone) => Written::Lost(Undeliverable::Gone),
        LaneDelivery::Done(ServiceDelivery::Unroutable) => Written::Lost(Undeliverable::Unroutable),
        LaneDelivery::Done(ServiceDelivery::Failed | ServiceDelivery::Busy) => {
            metrics.failed();
            Written::Skipped
        }
    }
}

async fn route<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    domain: &str,
    stanza: RoutedStanza<A>,
) -> Written<A> {
    match caught(ctx.metrics, route_from_service(ctx.stage, domain, stanza)).await {
        Some(delivery) => written(ctx.metrics, delivery),
        None => Written::Skipped,
    }
}

async fn write<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    admitted: Admitted<A>,
) -> Written<A> {
    match caught(ctx.metrics, write_admitted(ctx.stage, admitted)).await {
        Some(delivery) => written(ctx.metrics, delivery),
        None => Written::Skipped,
    }
}

enum Verdict {
    Unreadable,
    Mismatch,
    Seen(Seen),
}

async fn drive<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    mut run: Run<A>,
) {
    while let Some(mut out) = run.pull(ctx.metrics) {
        // Buffering charges a stanza for the whole arena it keeps alive, so a stanza must be compact before it is placed.
        out.stanza = crate::xml_stream::compact(out.stanza);
        let verdict = if run.declared || !parking.is_idle() {
            let now = crate::clock::now();
            parts(&out.stanza, |from, to| {
                if run.declared && !run.conforms(from, to, out.recipient) {
                    Verdict::Mismatch
                } else if parking.is_idle() {
                    Verdict::Seen(Seen::Free)
                } else {
                    Verdict::Seen(parking.lookup(now, &run.domain, from, to, out.recipient))
                }
            })
            .unwrap_or(Verdict::Unreadable)
        } else {
            Verdict::Seen(Seen::Free)
        };
        match verdict {
            Verdict::Unreadable => ctx.metrics.failed(),
            Verdict::Mismatch => {
                ctx.metrics.dropped(DropReason::Mismatch);
                return;
            }
            Verdict::Seen(Seen::Tombstone) => {
                if run.declared {
                    return;
                }
            }
            Verdict::Seen(Seen::Entry) => match place(ctx, parking, run, out).await {
                Some(next) => run = next,
                None => return,
            },
            Verdict::Seen(Seen::Free) => {
                let original = out.stanza.clone();
                match route(ctx, &run.domain, out.stanza).await {
                    Written::Delivered | Written::Skipped => {}
                    Written::Lost(cause) => {
                        ctx.metrics.undeliverable(cause);
                        if run.declared {
                            ctx.metrics.dropped(DropReason::Lost);
                            let key =
                                parts(&original, |from, to| KeyRef::new(&run.domain, from, to));
                            if let Some(key) = key {
                                let until = crate::clock::now() + PARK_TIMEOUT;
                                parking.tombstone(key, out.recipient, until);
                            }
                        }
                        caught(
                            ctx.metrics,
                            notify(ctx.stage, &run.domain, &original, out.recipient, cause),
                        )
                        .await;
                        if run.declared {
                            return;
                        }
                    }
                    Written::Busy(admitted) => {
                        yield_to_runtime().await;
                        let parked = park(
                            ctx,
                            parking,
                            &run.domain,
                            out.recipient,
                            &original,
                            admitted,
                            run.best_effort,
                        )
                        .await;
                        if let (true, Some(key)) = (run.declared, parked) {
                            if let Some(entry) = parking.entry_mut(&key) {
                                entry.hold(Held { run, carried: None }, 0);
                            }
                            return;
                        }
                    }
                }
            }
        }
    }
}

/// Buffers a stanza for a parked recipient, or holds its source. Returns the source when it keeps running.
async fn place<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    run: Run<A>,
    out: Outgoing<A>,
) -> Option<Run<A>> {
    let found = parts(&out.stanza, |from, to| {
        parking.lookup_key(&run.domain, from, to).map(|entry| {
            (
                entry.key().clone(),
                entry.holds_source(),
                entry.buffered(),
                entry.bytes(),
            )
        })
    })
    .flatten();
    let Some((key, holds, buffered, held_bytes)) = found else {
        ctx.metrics.failed();
        return Some(run);
    };
    let bytes = measure(&out.stanza);
    let holding = run.declared && !holds;
    let max_stanzas = if holding { usize::MAX } else { PARKED_STANZAS };
    let max_bytes = parking.limits().entry_bytes;
    let fits = |buffered: usize, held: usize| {
        buffered < max_stanzas && held.saturating_add(bytes) <= max_bytes
    };
    if run.best_effort {
        if !fits(buffered, held_bytes) {
            ctx.metrics.best_effort_dropped(BestEffortDrop::Buffer);
            return Some(run);
        }
        let Some(owner) = parking.entry_owner(&key) else {
            return Some(run);
        };
        if !matches!(parking.plan(&owner, bytes, false), Ok(victims) if victims.is_empty()) {
            ctx.metrics.best_effort_dropped(BestEffortDrop::Quota);
            return Some(run);
        }
    } else {
        let mut room = fits(buffered, held_bytes);
        if !room {
            let shed = parking.entry_mut(&key).map_or(0, |entry| {
                entry.shed_best_effort(max_stanzas, max_bytes, bytes)
            });
            for _ in 0..shed {
                ctx.metrics.best_effort_dropped(BestEffortDrop::Displaced);
            }
            room = parking
                .entry_mut(&key)
                .is_some_and(|entry| fits(entry.buffered(), entry.bytes()));
        }
        let refused = if !room {
            Some(ParkTrigger::Buffer)
        } else if let Some(owner) = parking.entry_owner(&key) {
            evict(ctx, parking, &owner, bytes, false).await
        } else {
            None
        };
        if let Some(trigger) = refused {
            give_up_entry(ctx, parking, &key, trigger).await;
            return Some(run);
        }
    }
    let Some(entry) = parking.entry_mut(&key) else {
        return Some(run);
    };
    if holding {
        entry.hold(
            Held {
                run,
                carried: Some(out),
            },
            bytes,
        );
        return None;
    }
    entry.buffer(out, bytes, run.best_effort);
    Some(run)
}

fn trigger_for(cause: Cause) -> ParkTrigger {
    match cause {
        Cause::Quota => ParkTrigger::Quota,
        Cause::Cap => ParkTrigger::Cap,
    }
}

async fn give_up_entry<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    key: &KeyRef,
    trigger: ParkTrigger,
) {
    if let Some(mut entry) = parking.take(key) {
        let lost = Lost::of(&mut entry, Undeliverable::Overflow, Some(trigger));
        drop(entry);
        give_up(ctx, parking, lost).await;
    }
}

/// Makes room for `bytes` (and an entry when `slot` is set) by giving up entries of other owners.
/// Returns the trigger when `owner` has to give up instead.
async fn evict<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    owner: &str,
    bytes: usize,
    slot: bool,
) -> Option<ParkTrigger> {
    match parking.plan(owner, bytes, slot) {
        Err(cause) => Some(trigger_for(cause)),
        Ok(victims) => {
            for victim in victims {
                give_up_entry(ctx, parking, &victim, ParkTrigger::Quota).await;
            }
            None
        }
    }
}

/// Returns the key when the recipient is parked, and `None` when it was given up.
async fn park<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    parking: &mut Parking<A>,
    domain: &Arc<str>,
    recipient: u64,
    original: &RoutedStanza<A>,
    admitted: Admitted<A>,
    best_effort: bool,
) -> Option<KeyRef> {
    let key = parts(original, |from, to| KeyRef::new(domain, from, to));
    let from = full_from(original);
    let remote = remote_target(ctx.stage.router, original);
    let (Some(key), Some(from), Some(remote)) = (key, from, remote) else {
        ctx.metrics.failed();
        return None;
    };
    let bytes = measure(admitted.stanza());
    let owner = owner_of(key.to(), remote);
    let slot = parking.slots_full();
    if best_effort {
        if !matches!(parking.plan(owner, bytes, slot), Ok(victims) if victims.is_empty()) {
            ctx.metrics.best_effort_dropped(BestEffortDrop::Quota);
            return None;
        }
    } else if let Some(trigger) = evict(ctx, parking, owner, bytes, slot).await {
        let lost = Lost {
            key,
            recipient,
            from,
            cause: Undeliverable::Overflow,
            trigger: Some(trigger),
        };
        give_up(ctx, parking, lost).await;
        return None;
    }
    let entry = parking.create(
        key.clone(),
        recipient,
        owner,
        from,
        (admitted, bytes),
        crate::clock::now(),
    );
    parking.insert(entry);
    Some(key)
}

fn full_from<A: ChunkAllocator>(stanza: &RoutedStanza<A>) -> Option<Box<str>> {
    let view = stanza.resolve().ok()?;
    let from = view.from().ok()??;
    Some(Box::from(from.as_str()))
}

fn remote_target<A: ChunkAllocator + Clone>(
    router: &RouterHandle<A>,
    stanza: &RoutedStanza<A>,
) -> Option<bool> {
    let view = stanza.resolve().ok()?;
    let to = view.to().ok()??;
    Some(router.destination(to) == Destination::Remote)
}

enum Advance {
    Drained,
    Lost(Undeliverable),
    Busy { progress: bool },
}

/// Writes the head, then the backlog in order, until the recipient's queue is full again.
async fn advance<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    entry: &mut Entry<A>,
) -> Advance {
    let mut progress = false;
    if let Some((head, bytes)) = entry.take_head() {
        match write(ctx, head).await {
            Written::Delivered => progress = true,
            Written::Skipped => {}
            Written::Busy(admitted) => {
                entry.set_head(admitted, bytes);
                return Advance::Busy { progress };
            }
            Written::Lost(cause) => return Advance::Lost(cause),
        }
    }
    let domain = Arc::clone(entry.key().domain());
    loop {
        let taken = match entry.front() {
            Front::Empty => return Advance::Drained,
            Front::Stanza => entry.pop_stanza().map(|(out, bytes)| (out, Some(bytes))),
            Front::Source => entry.source_next(ctx.metrics),
        };
        let Some((out, bytes)) = taken else {
            continue;
        };
        match route(ctx, &domain, out.stanza).await {
            Written::Delivered => progress = true,
            Written::Skipped => {}
            Written::Busy(admitted) => {
                let bytes = bytes.unwrap_or_else(|| measure(admitted.stanza()));
                entry.set_head(admitted, bytes);
                return Advance::Busy { progress };
            }
            Written::Lost(cause) => return Advance::Lost(cause),
        }
    }
}

/// Advances every entry that is due, earliest first, and touches no other entry.
async fn retry<A: ChunkAllocator + Clone + 'static>(ctx: &Ctx<'_, A>, parking: &mut Parking<A>) {
    let due = crate::clock::now();
    parking.prune(due);
    while let Some(mut entry) = parking.detach_due(due) {
        let advanced = advance(ctx, &mut entry).await;
        let progress = match advanced {
            Advance::Drained => continue,
            Advance::Lost(cause) => {
                let lost = Lost::of(&mut entry, cause, None);
                drop(entry);
                give_up(ctx, parking, lost).await;
                continue;
            }
            Advance::Busy { progress } => progress,
        };
        yield_to_runtime().await;
        let limits = parking.limits();
        let over = if entry.bytes() > limits.entry_bytes {
            Some(ParkTrigger::Buffer)
        } else if parking.lane_bytes() > limits.lane_bytes {
            evict(ctx, parking, entry.owner(), 0, false).await
        } else {
            None
        };
        let now = crate::clock::now();
        if progress {
            entry.progress_at = now;
        }
        let trigger = if over.is_some() {
            over
        } else if now.saturating_duration_since(entry.parked_at) >= PARK_CEILING {
            Some(ParkTrigger::Ceiling)
        } else if now.saturating_duration_since(entry.progress_at) >= PARK_TIMEOUT {
            Some(ParkTrigger::Timeout)
        } else {
            None
        };
        if let Some(trigger) = trigger {
            let lost = Lost::of(&mut entry, Undeliverable::Overflow, Some(trigger));
            drop(entry);
            give_up(ctx, parking, lost).await;
            continue;
        }
        entry.backoff = if progress {
            PARK_RETRY_MIN
        } else {
            (entry.backoff * 2).min(PARK_RETRY_MAX)
        };
        entry.next_at = now + entry.backoff;
        parking.insert(entry);
    }
}

async fn notify<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    domain: &str,
    stanza: &RoutedStanza<A>,
    recipient: u64,
    cause: Undeliverable,
) {
    let Ok(view) = stanza.resolve() else {
        return;
    };
    let (Ok(Some(from)), Ok(Some(to))) = (view.from(), view.to()) else {
        return;
    };
    report_undeliverable(
        stage,
        domain,
        UndeliverableReport {
            from,
            to,
            recipient,
            cause,
        },
    )
    .await;
}

/// Rebuilds the addresses from their stored text, so the report names exactly what the stanza did.
async fn notify_parsed<A: ChunkAllocator + Clone + 'static>(
    ctx: &Ctx<'_, A>,
    domain: &str,
    from: &str,
    to: &str,
    recipient: u64,
    cause: Undeliverable,
) {
    let built = Arena::try_new_in(Default::default(), ctx.stage.allocator.clone())
        .ok()
        .and_then(|mut arena| {
            let from = trusted_jid(from, &mut arena)?;
            let to = trusted_jid(to, &mut arena)?;
            Some((arena, from, to))
        });
    let Some((arena, from, to)) = built else {
        tracing::error!(service_domain = %domain, lane = ctx.lane, "service report could not be built");
        return;
    };
    let (Ok(from), Ok(to)) = (from.resolve(&arena), to.resolve(&arena)) else {
        tracing::error!(service_domain = %domain, lane = ctx.lane, "service report could not be built");
        return;
    };
    report_undeliverable(
        ctx.stage,
        domain,
        UndeliverableReport {
            from,
            to,
            recipient,
            cause,
        },
    )
    .await;
}

fn trusted_jid<A: ChunkAllocator>(text: &str, arena: &mut Arena<A>) -> Option<Jid> {
    let (bare, resource) = match text.split_once('/') {
        Some((bare, resource)) => (bare, Some(resource)),
        None => (text, None),
    };
    let (local, domain) = match bare.split_once('@') {
        Some((local, domain)) => (Some(local), domain),
        None => (None, bare),
    };
    Jid::from_trusted_parts_in(local, domain, resource, arena).ok()
}

async fn yield_to_runtime() {
    let mut yielded = false;
    poll_fn(|context| {
        if std::mem::replace(&mut yielded, true) {
            Poll::Ready(())
        } else {
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod tests;
