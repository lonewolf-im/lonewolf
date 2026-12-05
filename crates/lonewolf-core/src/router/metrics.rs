// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use lonewolf_extension::service::Undeliverable;
use lonewolf_metrics::PerWorker;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::{MetricType, counter::ConstCounter, gauge::ConstGauge};
use prometheus_client::registry::Unit;

use super::{DetachedWork, MAX_DETACHED};
use crate::fanout::{
    LANE_BUDGET_STANZAS, LANE_PARKED_BYTES, MAX_PARKED_RECIPIENTS, UNMETERED_SOURCES_PER_LANE,
};
use crate::order::Order;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MessageOutcome {
    Routed,
    Stored,
    Discarded,
    Rejected,
    Failed,
}

impl MessageOutcome {
    pub(crate) const ALL: [Self; 5] = [
        Self::Routed,
        Self::Stored,
        Self::Discarded,
        Self::Rejected,
        Self::Failed,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Routed => "routed",
            Self::Stored => "stored",
            Self::Discarded => "discarded",
            Self::Rejected => "rejected",
            Self::Failed => "failed",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ServiceStanzaOutcome {
    Delivered,
    Filtered,
    Busy,
    Gone,
    Unroutable,
    Failed,
}

impl ServiceStanzaOutcome {
    pub(crate) const ALL: [Self; 6] = [
        Self::Delivered,
        Self::Filtered,
        Self::Busy,
        Self::Gone,
        Self::Unroutable,
        Self::Failed,
    ];

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::Filtered => "filtered",
            Self::Busy => "busy",
            Self::Gone => "gone",
            Self::Unroutable => "unroutable",
            Self::Failed => "failed",
        }
    }
}

/// What happened to a stanza that a resource's storage budget would not take as usual.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MailboxOutcome {
    /// The delivery reported a full mailbox to its caller.
    Refused,
    /// A best-effort stanza was discarded and the resource kept.
    Dropped,
    /// A state-bearing stanza was queued above the normal budget.
    OverBudget,
}

impl MailboxOutcome {
    const ALL: [Self; 3] = [Self::Refused, Self::Dropped, Self::OverBudget];

    fn as_str(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Dropped => "dropped",
            Self::OverBudget => "over_budget",
        }
    }
}

pub(crate) struct RouterMetrics {
    sessions: Box<[CachePadded<AtomicU64>]>,
    messages: PerWorker<[AtomicU64; MessageOutcome::ALL.len()]>,
    service_stanzas: PerWorker<[AtomicU64; ServiceStanzaOutcome::ALL.len()]>,
    mailbox_refused: AtomicU64,
    mailbox_dropped: AtomicU64,
    mailbox_over_budget: AtomicU64,
}

impl RouterMetrics {
    pub(crate) fn new(shards: usize, workers: NonZeroUsize) -> Self {
        Self {
            sessions: (0..shards)
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            messages: PerWorker::new(workers),
            service_stanzas: PerWorker::new(workers),
            mailbox_refused: AtomicU64::new(0),
            mailbox_dropped: AtomicU64::new(0),
            mailbox_over_budget: AtomicU64::new(0),
        }
    }

    /// The caller holds the shard's lock or exclusively owns its teardown.
    pub(in crate::router) fn publish_sessions(&self, shard: usize, sessions: usize) {
        self.sessions[shard].store(sessions as u64, Ordering::Relaxed);
    }

    pub(crate) fn message(&self, outcome: MessageOutcome) {
        self.messages.current()[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn service_stanza(&self, outcome: ServiceStanzaOutcome) {
        self.service_stanzas.current()[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mailbox_rejection(&self, outcome: MailboxOutcome) {
        self.mailbox_slot(outcome).fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn mailbox_rejections(&self, outcome: MailboxOutcome) -> u64 {
        self.mailbox_slot(outcome).load(Ordering::Relaxed)
    }

    fn mailbox_slot(&self, outcome: MailboxOutcome) -> &AtomicU64 {
        match outcome {
            MailboxOutcome::Refused => &self.mailbox_refused,
            MailboxOutcome::Dropped => &self.mailbox_dropped,
            MailboxOutcome::OverBudget => &self.mailbox_over_budget,
        }
    }

    pub(crate) fn sessions(&self) -> u64 {
        self.sessions.iter().fold(0u64, |sum, sessions| {
            sum.saturating_add(sessions.load(Ordering::Relaxed))
        })
    }

    pub(crate) fn messages(&self, outcome: MessageOutcome) -> u64 {
        self.messages
            .sum(|slot| slot[outcome as usize].load(Ordering::Relaxed))
    }

    pub(crate) fn service_stanzas(&self, outcome: ServiceStanzaOutcome) -> u64 {
        self.service_stanzas
            .sum(|slot| slot[outcome as usize].load(Ordering::Relaxed))
    }
}

const UNDELIVERABLE_CAUSES: [Undeliverable; 3] = [
    Undeliverable::Overflow,
    Undeliverable::Gone,
    Undeliverable::Unroutable,
];

fn cause_index(cause: Undeliverable) -> usize {
    match cause {
        Undeliverable::Overflow => 0,
        Undeliverable::Gone => 1,
        Undeliverable::Unroutable => 2,
    }
}

fn cause_label(cause: Undeliverable) -> &'static str {
    match cause {
        Undeliverable::Overflow => "overflow",
        Undeliverable::Gone => "gone",
        Undeliverable::Unroutable => "unroutable",
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum DropReason {
    UnmeteredLimit,
    Weight,
    OverYield,
    Panic,
    UnknownLane,
    Mismatch,
    Lost,
}

impl DropReason {
    const ALL: [Self; 7] = [
        Self::UnmeteredLimit,
        Self::Weight,
        Self::OverYield,
        Self::Panic,
        Self::UnknownLane,
        Self::Mismatch,
        Self::Lost,
    ];

    fn label(self) -> &'static str {
        match self {
            Self::UnmeteredLimit => "unmetered_limit",
            Self::Weight => "weight",
            Self::OverYield => "over_yield",
            Self::Panic => "panic",
            Self::UnknownLane => "unknown_lane",
            Self::Mismatch => "mismatch",
            Self::Lost => "lost",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParkTrigger {
    Timeout,
    Ceiling,
    Buffer,
    Quota,
    Cap,
}

impl ParkTrigger {
    const ALL: [Self; 5] = [
        Self::Timeout,
        Self::Ceiling,
        Self::Buffer,
        Self::Quota,
        Self::Cap,
    ];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Ceiling => "ceiling",
            Self::Buffer => "buffer",
            Self::Quota => "quota",
            Self::Cap => "cap",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BestEffortDrop {
    Buffer,
    Displaced,
    Quota,
}

impl BestEffortDrop {
    const ALL: [Self; 3] = [Self::Buffer, Self::Displaced, Self::Quota];

    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Buffer => "buffer",
            Self::Displaced => "displaced",
            Self::Quota => "quota",
        }
    }
}

/// The per-lane slots count both the stanzas queued and those reserved for submission.
pub(crate) struct ServiceMetrics {
    queued: Box<[CachePadded<AtomicU32>]>,
    unmetered: Box<[CachePadded<AtomicU32>]>,
    parked: Box<[CachePadded<AtomicU32>]>,
    parked_stanzas: Box<[CachePadded<AtomicU32>]>,
    parked_bytes: Box<[CachePadded<AtomicU64>]>,
    parked_overflows: PerWorker<[AtomicU64; ParkTrigger::ALL.len()]>,
    dropped: PerWorker<[AtomicU64; DropReason::ALL.len()]>,
    best_effort_dropped: PerWorker<[AtomicU64; BestEffortDrop::ALL.len()]>,
    refused: PerWorker<AtomicU64>,
    undeliverable: PerWorker<[AtomicU64; UNDELIVERABLE_CAUSES.len()]>,
    failed: PerWorker<AtomicU64>,
}

impl ServiceMetrics {
    pub(crate) fn new(workers: NonZeroUsize) -> Self {
        Self {
            queued: (0..workers.get())
                .map(|_| CachePadded::new(AtomicU32::new(0)))
                .collect(),
            unmetered: (0..workers.get())
                .map(|_| CachePadded::new(AtomicU32::new(0)))
                .collect(),
            parked: (0..workers.get())
                .map(|_| CachePadded::new(AtomicU32::new(0)))
                .collect(),
            parked_stanzas: (0..workers.get())
                .map(|_| CachePadded::new(AtomicU32::new(0)))
                .collect(),
            parked_bytes: (0..workers.get())
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            parked_overflows: PerWorker::new(workers),
            dropped: PerWorker::new(workers),
            best_effort_dropped: PerWorker::new(workers),
            refused: PerWorker::new(workers),
            undeliverable: PerWorker::new(workers),
            failed: PerWorker::new(workers),
        }
    }

    pub(crate) fn lane(&self, lane: usize) -> Option<&AtomicU32> {
        self.queued.get(lane).map(|slot| &**slot)
    }

    pub(crate) fn unmetered_lane(&self, lane: usize) -> Option<&AtomicU32> {
        self.unmetered.get(lane).map(|slot| &**slot)
    }

    pub(crate) fn parked_lane(&self, lane: usize) -> Option<&AtomicU32> {
        self.parked.get(lane).map(|slot| &**slot)
    }

    pub(crate) fn parked_stanzas_lane(&self, lane: usize) -> Option<&AtomicU32> {
        self.parked_stanzas.get(lane).map(|slot| &**slot)
    }

    pub(crate) fn parked_bytes_lane(&self, lane: usize) -> Option<&AtomicU64> {
        self.parked_bytes.get(lane).map(|slot| &**slot)
    }

    pub(crate) fn parked_overflow(&self, trigger: ParkTrigger) {
        self.parked_overflows.current()[trigger as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn parked_overflows(&self, trigger: ParkTrigger) -> u64 {
        self.parked_overflows
            .sum(|slot| slot[trigger as usize].load(Ordering::Relaxed))
    }

    pub(crate) fn dropped(&self, reason: DropReason) {
        self.dropped.current()[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn drops(&self, reason: DropReason) -> u64 {
        self.dropped
            .sum(|slot| slot[reason as usize].load(Ordering::Relaxed))
    }

    pub(crate) fn best_effort_dropped(&self, reason: BestEffortDrop) {
        self.best_effort_dropped.current()[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn best_effort_drops(&self, reason: BestEffortDrop) -> u64 {
        self.best_effort_dropped
            .sum(|slot| slot[reason as usize].load(Ordering::Relaxed))
    }

    pub(crate) fn refused(&self) {
        self.refused.current().fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn undeliverable(&self, cause: Undeliverable) {
        self.undeliverable.current()[cause_index(cause)].fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn failed(&self) {
        self.failed.current().fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn refusals(&self) -> u64 {
        self.refused.sum(|slot| slot.load(Ordering::Relaxed))
    }

    pub(crate) fn undeliverables(&self, cause: Undeliverable) -> u64 {
        self.undeliverable
            .sum(|slot| slot[cause_index(cause)].load(Ordering::Relaxed))
    }

    pub(crate) fn failures(&self) -> u64 {
        self.failed.sum(|slot| slot.load(Ordering::Relaxed))
    }
}

pub(in crate::router) struct RouterCollector {
    metrics: Arc<RouterMetrics>,
    detached: DetachedWork,
    service_tasks: DetachedWork,
    service: Option<Arc<ServiceMetrics>>,
    order: Arc<Order>,
}

impl RouterCollector {
    pub(in crate::router) fn new(
        metrics: Arc<RouterMetrics>,
        detached: DetachedWork,
        service_tasks: DetachedWork,
        service: Option<Arc<ServiceMetrics>>,
        order: Arc<Order>,
    ) -> Self {
        Self {
            metrics,
            detached,
            service_tasks,
            service,
            order,
        }
    }
}

impl fmt::Debug for RouterCollector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("RouterCollector")
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct MailboxLabels {
    reason: &'static str,
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct OutcomeLabels {
    outcome: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct LaneLabels {
    lane: usize,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonLabels {
    reason: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct CauseLabels {
    cause: &'static str,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TriggerLabels {
    trigger: &'static str,
}

impl RouterCollector {
    fn encode_service(&self, encoder: &mut DescriptorEncoder) -> Result<(), fmt::Error> {
        let service = self.service.as_deref();
        {
            let mut family = encoder.encode_descriptor(
                "router_service_lane_queued_stanzas",
                "Stanzas reserved or queued on a service delivery lane, by worker index.",
                None,
                MetricType::Gauge,
            )?;
            for (lane, slot) in service
                .iter()
                .flat_map(|service| service.queued.iter().enumerate())
            {
                ConstGauge::new(u64::from(slot.load(Ordering::Relaxed)))
                    .encode(family.encode_family(&LaneLabels { lane })?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_lane_queued_unmetered_sources",
                "Unmetered sources queued on a service delivery lane, by worker index.",
                None,
                MetricType::Gauge,
            )?;
            for (lane, slot) in service
                .iter()
                .flat_map(|service| service.unmetered.iter().enumerate())
            {
                ConstGauge::new(u64::from(slot.load(Ordering::Relaxed)))
                    .encode(family.encode_family(&LaneLabels { lane })?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_lane_parked_recipients",
                "Recipients parked on a service delivery lane because their queue is full, by worker index.",
                None,
                MetricType::Gauge,
            )?;
            for (lane, slot) in service
                .iter()
                .flat_map(|service| service.parked.iter().enumerate())
            {
                ConstGauge::new(u64::from(slot.load(Ordering::Relaxed)))
                    .encode(family.encode_family(&LaneLabels { lane })?)?;
            }
        }
        ConstGauge::new(MAX_PARKED_RECIPIENTS as u64).encode(encoder.encode_descriptor(
            "router_service_lane_parked_recipients_limit",
            "Recipients one service delivery lane parks before giving up on new ones.",
            None,
            MetricType::Gauge,
        )?)?;
        {
            let mut family = encoder.encode_descriptor(
                "router_service_lane_parked_stanzas",
                "Built stanzas held for parked recipients on a service delivery lane, by worker index.",
                None,
                MetricType::Gauge,
            )?;
            for (lane, slot) in service
                .iter()
                .flat_map(|service| service.parked_stanzas.iter().enumerate())
            {
                ConstGauge::new(u64::from(slot.load(Ordering::Relaxed)))
                    .encode(family.encode_family(&LaneLabels { lane })?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_lane_parked_bytes",
                "Serialized bytes of the built stanzas held for parked recipients on a service delivery lane, by worker index.",
                None,
                MetricType::Gauge,
            )?;
            for (lane, slot) in service
                .iter()
                .flat_map(|service| service.parked_bytes.iter().enumerate())
            {
                ConstGauge::new(slot.load(Ordering::Relaxed))
                    .encode(family.encode_family(&LaneLabels { lane })?)?;
            }
        }
        ConstGauge::new(LANE_PARKED_BYTES as u64).encode(encoder.encode_descriptor(
            "router_service_lane_parked_bytes_limit",
            "Serialized bytes one service delivery lane holds for parked recipients before refusing new ones.",
            None,
            MetricType::Gauge,
        )?)?;
        {
            let mut family = encoder.encode_descriptor(
                "router_service_parked_overflows",
                "Parked recipients given up on with an overflow, by trigger. Each also counts once as an overflow in undeliverable.",
                None,
                MetricType::Counter,
            )?;
            for trigger in ParkTrigger::ALL {
                let count = service.map_or(0, |service| service.parked_overflows(trigger));
                ConstCounter::new(count).encode(family.encode_family(&TriggerLabels {
                    trigger: trigger.label(),
                })?)?;
            }
        }
        ConstGauge::new(u64::from(UNMETERED_SOURCES_PER_LANE)).encode(
            encoder.encode_descriptor(
                "router_service_lane_queued_unmetered_sources_limit",
                "Unmetered sources one service delivery lane accepts before dropping new ones.",
                None,
                MetricType::Gauge,
            )?,
        )?;
        ConstGauge::new(u64::from(LANE_BUDGET_STANZAS)).encode(encoder.encode_descriptor(
            "router_service_lane_queued_stanzas_limit",
            "Stanzas one service delivery lane accepts before refusing reservations.",
            None,
            MetricType::Gauge,
        )?)?;
        ConstCounter::new(service.map_or(0, ServiceMetrics::refusals)).encode(
            encoder.encode_descriptor(
                "router_service_lane_reservations_refused",
                "Service lane reservations refused for lack of budget.",
                None,
                MetricType::Counter,
            )?,
        )?;
        {
            let mut family = encoder.encode_descriptor(
                "router_service_undeliverable",
                "Service stanzas that could not be delivered, by cause.",
                None,
                MetricType::Counter,
            )?;
            for cause in UNDELIVERABLE_CAUSES {
                let count = service.map_or(0, |service| service.undeliverables(cause));
                ConstCounter::new(count).encode(family.encode_family(&CauseLabels {
                    cause: cause_label(cause),
                })?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_sources_dropped",
                "Service stanza sources dropped as a whole, by reason.",
                None,
                MetricType::Counter,
            )?;
            for reason in DropReason::ALL {
                let count = service.map_or(0, |service| service.drops(reason));
                ConstCounter::new(count).encode(family.encode_family(&ReasonLabels {
                    reason: reason.label(),
                })?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_best_effort_dropped",
                "Best-effort service stanzas dropped for a recipient that could not keep up, by reason.",
                None,
                MetricType::Counter,
            )?;
            for reason in BestEffortDrop::ALL {
                let count = service.map_or(0, |service| service.best_effort_drops(reason));
                ConstCounter::new(count).encode(family.encode_family(&ReasonLabels {
                    reason: reason.label(),
                })?)?;
            }
        }
        ConstCounter::new(service.map_or(0, ServiceMetrics::failures)).encode(
            encoder.encode_descriptor(
                "router_service_stanzas_failed",
                "Service stanzas dropped after an internal failure.",
                None,
                MetricType::Counter,
            )?,
        )?;
        ConstGauge::new(self.service_tasks.active() as u64).encode(encoder.encode_descriptor(
            "router_service_tasks",
            "Service tasks currently running.",
            None,
            MetricType::Gauge,
        )?)?;
        ConstGauge::new(self.service_tasks.limit() as u64).encode(encoder.encode_descriptor(
            "router_service_tasks_limit",
            "Service tasks allowed before new tasks are refused.",
            None,
            MetricType::Gauge,
        )?)
    }
}

impl Collector for RouterCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        ConstGauge::new(self.metrics.sessions()).encode(encoder.encode_descriptor(
            "router_sessions",
            "Bound client sessions registered in the router.",
            None,
            MetricType::Gauge,
        )?)?;
        {
            let mut family = encoder.encode_descriptor(
                "router_messages",
                "Messages handled by the delivery stage, by outcome.",
                None,
                MetricType::Counter,
            )?;
            for outcome in MessageOutcome::ALL {
                ConstCounter::new(self.metrics.messages(outcome)).encode(family.encode_family(
                    &OutcomeLabels {
                        outcome: outcome.as_str(),
                    },
                )?)?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_mailbox_rejections",
                "Stanzas that a resource's mailbox did not take as usual, by reason and outcome: refused (reported as full), dropped (available presence discarded), over_budget (state-bearing stanza queued above the usual budget).",
                None,
                MetricType::Counter,
            )?;
            for outcome in MailboxOutcome::ALL {
                ConstCounter::new(self.metrics.mailbox_rejections(outcome)).encode(
                    family.encode_family(&MailboxLabels {
                        reason: "storage",
                        outcome: outcome.as_str(),
                    })?,
                )?;
            }
        }
        {
            let mut family = encoder.encode_descriptor(
                "router_service_stanzas",
                "Stanzas sent by service extensions, by outcome.",
                None,
                MetricType::Counter,
            )?;
            for outcome in ServiceStanzaOutcome::ALL {
                ConstCounter::new(self.metrics.service_stanzas(outcome)).encode(
                    family.encode_family(&OutcomeLabels {
                        outcome: outcome.as_str(),
                    })?,
                )?;
            }
        }
        ConstGauge::new(self.detached.active() as u64).encode(encoder.encode_descriptor(
            "router_detached_tasks",
            "Detached delivery tasks currently running.",
            None,
            MetricType::Gauge,
        )?)?;
        ConstGauge::new(MAX_DETACHED as u64).encode(encoder.encode_descriptor(
            "router_detached_tasks_limit",
            "Detached delivery tasks allowed before new work is refused.",
            None,
            MetricType::Gauge,
        )?)?;
        self.encode_service(&mut encoder)?;
        self.order
            .wait_duration()
            .encode(encoder.encode_descriptor(
                "router_order_lock_wait_duration",
                "Time ordered commits and snapshots wait for the server-wide ordering lock.",
                Some(&Unit::Seconds),
                MetricType::Histogram,
            )?)?;
        self.order.hold_duration().encode(encoder.encode_descriptor(
            "router_order_lock_hold_duration",
            "Time ordered commits and snapshots hold the server-wide ordering lock.",
            Some(&Unit::Seconds),
            MetricType::Histogram,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use prometheus_client::encoding::text::encode;
    use prometheus_client::registry::Registry;

    use super::super::MAX_SERVICE_TASKS;
    use super::*;

    #[test]
    fn router_collector_encodes_sessions_messages_detached_work_and_order_lock()
    -> Result<(), Box<dyn std::error::Error>> {
        let metrics = Arc::new(RouterMetrics::new(4, NonZeroUsize::MIN));
        metrics.message(MessageOutcome::Routed);
        metrics.message(MessageOutcome::Routed);
        metrics.message(MessageOutcome::Failed);
        metrics.service_stanza(ServiceStanzaOutcome::Delivered);
        metrics.service_stanza(ServiceStanzaOutcome::Delivered);
        metrics.service_stanza(ServiceStanzaOutcome::Delivered);
        metrics.service_stanza(ServiceStanzaOutcome::Busy);
        metrics.service_stanza(ServiceStanzaOutcome::Busy);
        metrics.service_stanza(ServiceStanzaOutcome::Failed);
        metrics.mailbox_rejection(MailboxOutcome::Refused);
        metrics.mailbox_rejection(MailboxOutcome::Dropped);
        metrics.mailbox_rejection(MailboxOutcome::Dropped);
        metrics.mailbox_rejection(MailboxOutcome::OverBudget);
        metrics.publish_sessions(0, 3);
        metrics.publish_sessions(3, 1);
        let detached = DetachedWork::default();
        let guard = detached.try_start().ok_or("available detached slot")?;
        let service_tasks = DetachedWork::with_limit(8);
        let task = service_tasks
            .try_start()
            .ok_or("available service task slot")?;
        let service = Arc::new(ServiceMetrics::new(NonZeroUsize::MIN.saturating_add(1)));
        service
            .lane(0)
            .ok_or("lane 0")?
            .fetch_add(5, Ordering::Relaxed);
        service
            .lane(1)
            .ok_or("lane 1")?
            .fetch_add(7, Ordering::Relaxed);
        service.refused();
        service.undeliverable(Undeliverable::Overflow);
        service.undeliverable(Undeliverable::Overflow);
        service.undeliverable(Undeliverable::Gone);
        service.failed();
        service
            .parked_lane(1)
            .ok_or("lane 1")?
            .fetch_add(2, Ordering::Relaxed);
        service
            .parked_stanzas_lane(1)
            .ok_or("lane 1")?
            .fetch_add(9, Ordering::Relaxed);
        service.parked_overflow(ParkTrigger::Timeout);
        service.parked_overflow(ParkTrigger::Buffer);
        service.parked_overflow(ParkTrigger::Buffer);
        service.parked_overflow(ParkTrigger::Ceiling);
        service.parked_overflow(ParkTrigger::Quota);
        service.parked_overflow(ParkTrigger::Quota);
        service.parked_overflow(ParkTrigger::Quota);
        service.parked_overflow(ParkTrigger::Cap);
        service.dropped(DropReason::Mismatch);
        service.dropped(DropReason::Lost);
        service.dropped(DropReason::Lost);
        service
            .parked_bytes_lane(1)
            .ok_or("lane 1")?
            .fetch_add(4096, Ordering::Relaxed);
        service.dropped(DropReason::Panic);
        service.dropped(DropReason::OverYield);
        service.dropped(DropReason::OverYield);
        service
            .unmetered_lane(1)
            .ok_or("lane 1")?
            .fetch_add(3, Ordering::Relaxed);
        let order = Order::new();
        order.wait_duration().observe(0.002);
        order.hold_duration().observe(0.003);
        let mut registry = Registry::default();
        registry
            .sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(RouterCollector::new(
                metrics,
                detached,
                service_tasks,
                Some(service),
                order,
            )));
        let mut output = String::new();
        encode(&mut output, &registry)?;
        for sample in [
            "lonewolf_router_sessions 4",
            "lonewolf_router_messages_total{outcome=\"routed\"} 2",
            "lonewolf_router_messages_total{outcome=\"stored\"} 0",
            "lonewolf_router_messages_total{outcome=\"discarded\"} 0",
            "lonewolf_router_messages_total{outcome=\"rejected\"} 0",
            "lonewolf_router_messages_total{outcome=\"failed\"} 1",
            "lonewolf_router_mailbox_rejections_total{reason=\"storage\",outcome=\"refused\"} 1",
            "lonewolf_router_mailbox_rejections_total{reason=\"storage\",outcome=\"dropped\"} 2",
            "lonewolf_router_mailbox_rejections_total{reason=\"storage\",outcome=\"over_budget\"} 1",
            "lonewolf_router_service_stanzas_total{outcome=\"delivered\"} 3",
            "lonewolf_router_service_stanzas_total{outcome=\"filtered\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"busy\"} 2",
            "lonewolf_router_service_stanzas_total{outcome=\"gone\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"unroutable\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"failed\"} 1",
            "lonewolf_router_detached_tasks 1",
            "lonewolf_router_detached_tasks_limit 4096",
            "lonewolf_router_service_lane_queued_stanzas{lane=\"0\"} 5",
            "lonewolf_router_service_lane_queued_stanzas{lane=\"1\"} 7",
            "lonewolf_router_service_lane_queued_stanzas_limit 16384",
            "lonewolf_router_service_lane_reservations_refused_total 1",
            "lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 2",
            "lonewolf_router_service_undeliverable_total{cause=\"gone\"} 1",
            "lonewolf_router_service_undeliverable_total{cause=\"unroutable\"} 0",
            "lonewolf_router_service_stanzas_failed_total 1",
            "lonewolf_router_service_lane_parked_recipients{lane=\"0\"} 0",
            "lonewolf_router_service_lane_parked_recipients{lane=\"1\"} 2",
            "lonewolf_router_service_lane_parked_recipients_limit 256",
            "lonewolf_router_service_lane_parked_stanzas{lane=\"0\"} 0",
            "lonewolf_router_service_lane_parked_stanzas{lane=\"1\"} 9",
            "lonewolf_router_service_lane_parked_bytes{lane=\"0\"} 0",
            "lonewolf_router_service_lane_parked_bytes{lane=\"1\"} 4096",
            "lonewolf_router_service_lane_parked_bytes_limit 67108864",
            "lonewolf_router_service_sources_dropped_total{reason=\"lost\"} 2",
            "lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 1",
            "lonewolf_router_service_parked_overflows_total{trigger=\"ceiling\"} 1",
            "lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 2",
            "lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 3",
            "lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 1",
            "lonewolf_router_service_sources_dropped_total{reason=\"mismatch\"} 1",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"buffer\"} 0",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"displaced\"} 0",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"quota\"} 0",
            "lonewolf_router_service_lane_queued_unmetered_sources{lane=\"0\"} 0",
            "lonewolf_router_service_lane_queued_unmetered_sources{lane=\"1\"} 3",
            "lonewolf_router_service_lane_queued_unmetered_sources_limit 65536",
            "lonewolf_router_service_sources_dropped_total{reason=\"unmetered_limit\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"weight\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"over_yield\"} 2",
            "lonewolf_router_service_sources_dropped_total{reason=\"panic\"} 1",
            "lonewolf_router_service_sources_dropped_total{reason=\"unknown_lane\"} 0",
            "lonewolf_router_service_tasks 1",
            "lonewolf_router_service_tasks_limit 8",
            "lonewolf_router_order_lock_wait_duration_seconds_count 1",
            "lonewolf_router_order_lock_wait_duration_seconds_bucket{le=\"0.0025\"} 1",
            "lonewolf_router_order_lock_hold_duration_seconds_count 1",
            "lonewolf_router_order_lock_hold_duration_seconds_bucket{le=\"0.0025\"} 0",
        ] {
            assert!(output.lines().any(|line| line == sample), "{output}");
        }
        drop(guard);
        drop(task);
        output.clear();
        encode(&mut output, &registry)?;
        for sample in [
            "lonewolf_router_detached_tasks 0",
            "lonewolf_router_service_tasks 0",
        ] {
            assert!(output.lines().any(|line| line == sample), "{output}");
        }
        Ok(())
    }

    #[test]
    fn service_families_are_encoded_without_registered_services()
    -> Result<(), Box<dyn std::error::Error>> {
        let metrics = Arc::new(RouterMetrics::new(1, NonZeroUsize::MIN));
        let mut registry = Registry::default();
        registry
            .sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(RouterCollector::new(
                metrics,
                DetachedWork::default(),
                DetachedWork::with_limit(MAX_SERVICE_TASKS),
                None,
                Order::new(),
            )));
        let mut output = String::new();
        encode(&mut output, &registry)?;
        for sample in [
            "lonewolf_router_service_stanzas_total{outcome=\"delivered\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"filtered\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"busy\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"gone\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"unroutable\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"failed\"} 0",
            "# TYPE lonewolf_router_service_lane_queued_stanzas gauge",
            "lonewolf_router_service_lane_queued_stanzas_limit 16384",
            "lonewolf_router_service_lane_reservations_refused_total 0",
            "lonewolf_router_service_undeliverable_total{cause=\"overflow\"} 0",
            "lonewolf_router_service_undeliverable_total{cause=\"gone\"} 0",
            "lonewolf_router_service_undeliverable_total{cause=\"unroutable\"} 0",
            "lonewolf_router_service_stanzas_failed_total 0",
            "# TYPE lonewolf_router_service_lane_parked_recipients gauge",
            "lonewolf_router_service_lane_parked_recipients_limit 256",
            "# TYPE lonewolf_router_service_lane_parked_stanzas gauge",
            "# TYPE lonewolf_router_service_lane_parked_bytes gauge",
            "lonewolf_router_service_lane_parked_bytes_limit 67108864",
            "lonewolf_router_service_sources_dropped_total{reason=\"lost\"} 0",
            "lonewolf_router_service_parked_overflows_total{trigger=\"timeout\"} 0",
            "lonewolf_router_service_parked_overflows_total{trigger=\"ceiling\"} 0",
            "lonewolf_router_service_parked_overflows_total{trigger=\"buffer\"} 0",
            "lonewolf_router_service_parked_overflows_total{trigger=\"quota\"} 0",
            "lonewolf_router_service_parked_overflows_total{trigger=\"cap\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"mismatch\"} 0",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"buffer\"} 0",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"displaced\"} 0",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"quota\"} 0",
            "# TYPE lonewolf_router_service_lane_queued_unmetered_sources gauge",
            "lonewolf_router_service_lane_queued_unmetered_sources_limit 65536",
            "lonewolf_router_service_sources_dropped_total{reason=\"unmetered_limit\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"weight\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"over_yield\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"panic\"} 0",
            "lonewolf_router_service_sources_dropped_total{reason=\"unknown_lane\"} 0",
            "lonewolf_router_service_tasks 0",
            "lonewolf_router_service_tasks_limit 4096",
        ] {
            assert!(output.lines().any(|line| line == sample), "{output}");
        }
        Ok(())
    }

    #[test]
    fn best_effort_drops_are_encoded_per_reason() -> Result<(), Box<dyn std::error::Error>> {
        let metrics = Arc::new(RouterMetrics::new(1, NonZeroUsize::MIN));
        let service = Arc::new(ServiceMetrics::new(NonZeroUsize::MIN));
        service.best_effort_dropped(BestEffortDrop::Buffer);
        service.best_effort_dropped(BestEffortDrop::Displaced);
        service.best_effort_dropped(BestEffortDrop::Displaced);
        for _ in 0..3 {
            service.best_effort_dropped(BestEffortDrop::Quota);
        }
        let mut registry = Registry::default();
        registry
            .sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(RouterCollector::new(
                metrics,
                DetachedWork::default(),
                DetachedWork::with_limit(MAX_SERVICE_TASKS),
                Some(service),
                Order::new(),
            )));
        let mut output = String::new();
        encode(&mut output, &registry)?;
        for sample in [
            "lonewolf_router_service_best_effort_dropped_total{reason=\"buffer\"} 1",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"displaced\"} 2",
            "lonewolf_router_service_best_effort_dropped_total{reason=\"quota\"} 3",
        ] {
            assert!(output.lines().any(|line| line == sample), "{output}");
        }
        Ok(())
    }

    #[test]
    fn message_outcome_indexes_follow_the_all_order() {
        for (index, outcome) in MessageOutcome::ALL.into_iter().enumerate() {
            assert_eq!(outcome as usize, index);
        }
    }

    #[test]
    fn message_counts_sum_worker_and_shared_slots() {
        let metrics = RouterMetrics::new(1, NonZeroUsize::MIN.saturating_add(1));
        metrics.messages.slot(0)[MessageOutcome::Routed as usize].store(1, Ordering::Relaxed);
        metrics.messages.slot(1)[MessageOutcome::Routed as usize].store(2, Ordering::Relaxed);
        metrics.message(MessageOutcome::Routed);
        assert_eq!(metrics.messages(MessageOutcome::Routed), 4);
    }
}
