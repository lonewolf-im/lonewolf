// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use crossbeam_utils::CachePadded;
use lonewolf_metrics::PerWorker;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeLabelSet, EncodeMetric};
use prometheus_client::metrics::{MetricType, counter::ConstCounter, gauge::ConstGauge};
use prometheus_client::registry::Unit;

use super::{DetachedWork, MAX_DETACHED};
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

pub(in crate::router) struct RouterCollector {
    metrics: Arc<RouterMetrics>,
    detached: DetachedWork,
    service_tasks: DetachedWork,
    order: Arc<Order>,
}

impl RouterCollector {
    pub(in crate::router) fn new(
        metrics: Arc<RouterMetrics>,
        detached: DetachedWork,
        service_tasks: DetachedWork,
        order: Arc<Order>,
    ) -> Self {
        Self {
            metrics,
            detached,
            service_tasks,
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

impl RouterCollector {
    fn encode_service(&self, encoder: &mut DescriptorEncoder) -> Result<(), fmt::Error> {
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
    fn router_collector_reports_only_the_kept_service_families()
    -> Result<(), Box<dyn std::error::Error>> {
        let metrics = Arc::new(RouterMetrics::new(1, NonZeroUsize::MIN));
        let mut registry = Registry::default();
        registry
            .sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(RouterCollector::new(
                metrics,
                DetachedWork::default(),
                DetachedWork::with_limit(MAX_SERVICE_TASKS),
                Order::new(),
            )));
        let mut output = String::new();
        encode(&mut output, &registry)?;
        let families: Vec<&str> = output
            .lines()
            .filter_map(|line| line.strip_prefix("# TYPE lonewolf_router_service"))
            .collect();
        assert_eq!(
            families,
            ["_stanzas counter", "_tasks gauge", "_tasks_limit gauge"],
            "{output}"
        );
        for sample in [
            "lonewolf_router_service_stanzas_total{outcome=\"delivered\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"filtered\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"busy\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"gone\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"unroutable\"} 0",
            "lonewolf_router_service_stanzas_total{outcome=\"failed\"} 0",
            "lonewolf_router_service_tasks 0",
            "lonewolf_router_service_tasks_limit 4096",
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
