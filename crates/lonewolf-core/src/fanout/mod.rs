// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::io;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::Poll;
use std::time::Instant;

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

use crate::delivery::WorkGroup;
use crate::router::RoutedStanza;
use crate::router::RouterHandle;
use crate::router::metrics::{DropReason, ServiceMetrics};
use crate::stages::Stage;
use crate::stages::service::{ServiceDelivery, report_undeliverable, route_from_service};

pub(crate) const LANE_BUDGET_STANZAS: u32 = 16_384;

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
        }
    }

    fn lane(&self, router: &RouterHandle<A>, storage: &RedbStorage) -> Lane<A> {
        Lane {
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
            .map(|inbox| {
                let lane = self.lane(router, storage);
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
            let lane = self.lane(router, storage);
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
    router: RouterHandle<A>,
    storage: RedbStorage,
    allocator: A,
    metrics: Arc<ServiceMetrics>,
}

async fn consume<A: ChunkAllocator + Clone>(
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
        let deliver = async {
            while let Ok(queued) = inbox.recv().await {
                let delivery = AssertUnwindSafe(deliver_source(&stage, &lane.metrics, queued));
                if delivery.catch_unwind().await.is_err() {
                    lane.metrics.dropped(DropReason::Panic);
                    tracing::error!("service lane source panicked");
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

async fn deliver_source<A: ChunkAllocator + Clone + 'static>(
    stage: &Stage<'_, A>,
    metrics: &ServiceMetrics,
    queued: Queued<A>,
) {
    let Queued {
        mut source,
        domain,
        admission,
    } = queued;
    let mut remaining = match &admission {
        Admission::Metered { weight, .. } => *weight,
        Admission::Unmetered { .. } => u32::MAX,
    };
    while let Some(next) = source.next() {
        let Some(left) = remaining.checked_sub(1) else {
            metrics.dropped(DropReason::OverYield);
            return;
        };
        remaining = left;
        let Ok(Outgoing { stanza, recipient }) = next else {
            metrics.failed();
            continue;
        };
        let report = stanza.clone();
        let cause = match route_from_service(stage, &domain, stanza).await {
            ServiceDelivery::Delivered | ServiceDelivery::Filtered => continue,
            ServiceDelivery::Failed => {
                metrics.failed();
                continue;
            }
            ServiceDelivery::Busy => {
                yield_to_runtime().await;
                Undeliverable::Overflow
            }
            ServiceDelivery::Gone => Undeliverable::Gone,
            ServiceDelivery::Unroutable => Undeliverable::Unroutable,
        };
        metrics.undeliverable(cause);
        notify(stage, &domain, &report, recipient, cause).await;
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
