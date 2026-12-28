// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use lonewolf_storage::bookmarks::BookmarkSource;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::gauge::ConstGauge;

use crate::metrics::{encode_counter, label};
use crate::service::Sent;

label! {
    pub(super) Operation {
        Publish => "publish",
        Retract => "retract",
        Items => "items",
        Create => "create",
        Configure => "configure",
        Default => "default",
        Delete => "delete",
        Purge => "purge",
        Subscribe => "subscribe",
        Unsubscribe => "unsubscribe",
        Other => "other",
    }
}

label! {
    pub(super) RequestOutcome {
        Ok => "ok",
        /// The requester may not do this, or the node is not in the state that the request needs.
        Refused => "refused",
        /// The requester was told that there is no such service.
        Hidden => "hidden",
        /// The request goes over a size, count or byte limit.
        Limit => "limit",
        /// The request is malformed or asks for something that the service does not support.
        Invalid => "invalid",
        Failed => "failed",
    }
}

label! {
    pub(super) NotificationKind {
        Item => "item",
        LastItem => "last_item",
        Retract => "retract",
        Delete => "delete",
        Purge => "purge",
        /// All bookmarks of the account in one item.
        BookmarkList => "bookmark_list",
    }
}

label! {
    pub(super) NotificationOutcome {
        Delivered => "delivered",
        Filtered => "filtered",
        Gone => "gone",
        Busy => "busy",
        Unroutable => "unroutable",
        Failed => "failed",
    }
}

impl From<Sent> for NotificationOutcome {
    fn from(sent: Sent) -> Self {
        match sent {
            Sent::Delivered => Self::Delivered,
            Sent::Filtered => Self::Filtered,
            Sent::Gone => Self::Gone,
            Sent::Busy => Self::Busy,
            Sent::Unroutable => Self::Unroutable,
            Sent::Failed => Self::Failed,
        }
    }
}

label! {
    pub(super) QueryOutcome {
        Verified => "verified",
        Mismatch => "mismatch",
        Malformed => "malformed",
        UnsupportedHash => "unsupported_hash",
        Error => "error",
        Timeout => "timeout",
        Skipped => "skipped",
    }
}

label! {
    pub(super) Origin {
        Local => "local",
        Remote => "remote",
    }
}

label! {
    pub(super) EvictionReason {
        Contact => "contact_limit",
        Account => "account_limit",
        Server => "server_limit",
    }
}

label! {
    /// How a client keeps its bookmarks in the format of XEP-0048.
    pub(super) Method {
        PrivateXml => "private_xml",
        LegacyNode => "legacy_node",
    }
}

impl From<BookmarkSource> for Method {
    fn from(source: BookmarkSource) -> Self {
        match source {
            BookmarkSource::PrivateXml => Self::PrivateXml,
            BookmarkSource::LegacyNode => Self::LegacyNode,
        }
    }
}

label! {
    pub(super) LegacyOperation {
        Read => "read",
        Write => "write",
        Notify => "notify",
    }
}

label! {
    pub(super) LegacyOutcome {
        Ok => "ok",
        Invalid => "invalid",
        Limit => "limit",
        Failed => "failed",
    }
}

impl From<RequestOutcome> for LegacyOutcome {
    fn from(outcome: RequestOutcome) -> Self {
        match outcome {
            RequestOutcome::Ok => Self::Ok,
            RequestOutcome::Invalid => Self::Invalid,
            RequestOutcome::Limit => Self::Limit,
            RequestOutcome::Refused | RequestOutcome::Hidden | RequestOutcome::Failed => {
                Self::Failed
            }
        }
    }
}

label! {
    pub(super) ChangeSource {
        PrivateXml => "private_xml",
        LegacyNode => "legacy_node",
        Import => "import",
    }
}

impl From<BookmarkSource> for ChangeSource {
    fn from(source: BookmarkSource) -> Self {
        match source {
            BookmarkSource::PrivateXml => Self::PrivateXml,
            BookmarkSource::LegacyNode => Self::LegacyNode,
        }
    }
}

label! {
    pub(super) BookmarkChange {
        Added => "added",
        Replaced => "replaced",
        Removed => "removed",
        Unchanged => "unchanged",
        /// The import left out the room.
        Skipped => "skipped",
    }
}

label! {
    pub(super) ImportOutcome {
        Imported => "imported",
        /// The list held no room that the account lacked.
        Nothing => "nothing",
        /// A limit left out at least one room.
        Limit => "limit",
        Failed => "failed",
    }
}

/// The samples of every host of the server together.
#[derive(Default)]
pub(super) struct PepMetrics {
    requests: [[AtomicU64; RequestOutcome::ALL.len()]; Operation::ALL.len()],
    notifications: [[AtomicU64; NotificationOutcome::ALL.len()]; NotificationKind::ALL.len()],
    capability_queries: [AtomicU64; QueryOutcome::ALL.len()],
    capability_cache_entries: AtomicU64,
    tracked_resources: [AtomicU64; Origin::ALL.len()],
    tracking_evictions: [AtomicU64; EvictionReason::ALL.len()],
    legacy_requests:
        [[[AtomicU64; LegacyOutcome::ALL.len()]; LegacyOperation::ALL.len()]; Method::ALL.len()],
    bookmark_changes: [[AtomicU64; BookmarkChange::ALL.len()]; ChangeSource::ALL.len()],
    bookmark_imports: [[AtomicU64; ImportOutcome::ALL.len()]; Method::ALL.len()],
}

impl PepMetrics {
    pub(super) fn request(&self, operation: Operation, outcome: RequestOutcome) {
        self.requests[operation as usize][outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn notification(&self, kind: NotificationKind, outcome: NotificationOutcome) {
        self.notifications[kind as usize][outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn query(&self, outcome: QueryOutcome) {
        self.capability_queries[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn eviction(&self, reason: EvictionReason) {
        self.tracking_evictions[reason as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn legacy_request(
        &self,
        source: BookmarkSource,
        operation: LegacyOperation,
        outcome: LegacyOutcome,
    ) {
        self.legacy_requests[Method::from(source) as usize][operation as usize][outcome as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn bookmark_changes(
        &self,
        source: ChangeSource,
        change: BookmarkChange,
        rooms: usize,
    ) {
        self.bookmark_changes[source as usize][change as usize]
            .fetch_add(rooms as u64, Ordering::Relaxed);
    }

    pub(super) fn bookmark_import(&self, source: BookmarkSource, outcome: ImportOutcome) {
        self.bookmark_imports[Method::from(source) as usize][outcome as usize]
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn set_tracked(&self, origin: Origin, resources: usize) {
        self.tracked_resources[origin as usize].store(resources as u64, Ordering::Relaxed);
    }

    pub(super) fn set_cached(&self, entries: usize) {
        self.capability_cache_entries
            .store(entries as u64, Ordering::Relaxed);
    }
}

pub(super) struct PepCollector(pub(super) Arc<PepMetrics>);

impl fmt::Debug for PepCollector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PepCollector")
            .finish_non_exhaustive()
    }
}

impl Collector for PepCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let metrics = &self.0;
        encode_counter(
            &mut encoder,
            "pep_requests",
            "Personal eventing requests that the server answered, by operation and outcome.",
            Operation::ALL.into_iter().flat_map(|operation| {
                RequestOutcome::ALL.map(|outcome| {
                    (
                        [
                            ("operation", operation.as_str()),
                            ("outcome", outcome.as_str()),
                        ],
                        metrics.requests[operation as usize][outcome as usize]
                            .load(Ordering::Relaxed),
                    )
                })
            }),
        )?;
        encode_counter(
            &mut encoder,
            "pep_notifications",
            "Personal eventing notifications, by kind and outcome.",
            NotificationKind::ALL.into_iter().flat_map(|kind| {
                NotificationOutcome::ALL.map(|outcome| {
                    (
                        [("kind", kind.as_str()), ("outcome", outcome.as_str())],
                        metrics.notifications[kind as usize][outcome as usize]
                            .load(Ordering::Relaxed),
                    )
                })
            }),
        )?;
        encode_counter(
            &mut encoder,
            "pep_capability_queries",
            "Requests for the capabilities of a resource, by outcome.",
            QueryOutcome::ALL.map(|outcome| {
                (
                    [("outcome", outcome.as_str())],
                    metrics.capability_queries[outcome as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        ConstGauge::new(metrics.capability_cache_entries.load(Ordering::Relaxed)).encode(
            encoder.encode_descriptor(
                "pep_capability_cache_entries",
                "Capability sets in the cache.",
                None,
                MetricType::Gauge,
            )?,
        )?;
        let mut tracked = encoder.encode_descriptor(
            "pep_tracked_resources",
            "Resources whose interest in notifications is tracked, by origin.",
            None,
            MetricType::Gauge,
        )?;
        for origin in Origin::ALL {
            ConstGauge::new(metrics.tracked_resources[origin as usize].load(Ordering::Relaxed))
                .encode(tracked.encode_family(&[("origin", origin.as_str())])?)?;
        }
        encode_counter(
            &mut encoder,
            "pep_tracking_evictions",
            "Tracked resources that a limit dropped or refused, by limit.",
            EvictionReason::ALL.map(|reason| {
                (
                    [("reason", reason.as_str())],
                    metrics.tracking_evictions[reason as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "pep_bookmark_legacy_requests",
            "Reads, writes and notifications of a bookmark list in the format of XEP-0048, by method, operation and outcome.",
            Method::ALL.into_iter().flat_map(|method| {
                LegacyOperation::ALL.into_iter().flat_map(move |operation| {
                    LegacyOutcome::ALL.map(|outcome| {
                        (
                            [
                                ("method", method.as_str()),
                                ("operation", operation.as_str()),
                                ("outcome", outcome.as_str()),
                            ],
                            metrics.legacy_requests[method as usize][operation as usize]
                                [outcome as usize]
                                .load(Ordering::Relaxed),
                        )
                    })
                })
            }),
        )?;
        encode_counter(
            &mut encoder,
            "pep_bookmark_changes",
            "Bookmarks that a list or an import compared with the native ones, by source and change.",
            ChangeSource::ALL.into_iter().flat_map(|source| {
                BookmarkChange::ALL.map(|change| {
                    (
                        [("source", source.as_str()), ("change", change.as_str())],
                        metrics.bookmark_changes[source as usize][change as usize]
                            .load(Ordering::Relaxed),
                    )
                })
            }),
        )?;
        encode_counter(
            &mut encoder,
            "pep_bookmark_imports",
            "Imports of a stored bookmark list, by source and outcome.",
            Method::ALL.into_iter().flat_map(|source| {
                ImportOutcome::ALL.map(|outcome| {
                    (
                        [("source", source.as_str()), ("outcome", outcome.as_str())],
                        metrics.bookmark_imports[source as usize][outcome as usize]
                            .load(Ordering::Relaxed),
                    )
                })
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use prometheus_client::encoding::text::encode;
    use prometheus_client::registry::Registry;

    use super::*;

    const GAUGES: &str = concat!(
        "# HELP lonewolf_pep_capability_cache_entries Capability sets in the cache.\n",
        "# TYPE lonewolf_pep_capability_cache_entries gauge\n",
        "lonewolf_pep_capability_cache_entries 0\n",
        "# HELP lonewolf_pep_tracked_resources Resources whose interest in notifications is tracked, by origin.\n",
        "# TYPE lonewolf_pep_tracked_resources gauge\n",
        "lonewolf_pep_tracked_resources{origin=\"local\"} 0\n",
        "lonewolf_pep_tracked_resources{origin=\"remote\"} 0\n",
    );

    fn render(metrics: &Arc<PepMetrics>) -> String {
        let mut root = Registry::default();
        root.sub_registry_with_prefix("lonewolf")
            .register_collector(Box::new(PepCollector(Arc::clone(metrics))));
        let mut output = String::new();
        encode(&mut output, &root).unwrap();
        output
    }

    #[test]
    fn an_unused_service_exports_only_its_gauges() {
        assert_eq!(render(&Arc::default()), format!("{GAUGES}# EOF\n"));
    }

    #[test]
    fn requests_are_exported_by_operation_and_outcome() {
        let metrics = Arc::<PepMetrics>::default();
        for (times, operation) in (1..).zip(Operation::ALL) {
            for outcome in RequestOutcome::ALL {
                for _ in 0..times {
                    metrics.request(operation, outcome);
                }
            }
        }

        let mut expected = String::from(concat!(
            "# HELP lonewolf_pep_requests Personal eventing requests that the server answered, by operation and outcome.\n",
            "# TYPE lonewolf_pep_requests counter\n",
        ));
        for (times, operation) in (1..).zip([
            "publish",
            "retract",
            "items",
            "create",
            "configure",
            "default",
            "delete",
            "purge",
            "subscribe",
            "unsubscribe",
            "other",
        ]) {
            for outcome in ["ok", "refused", "hidden", "limit", "invalid", "failed"] {
                expected.push_str(&format!(
                    "lonewolf_pep_requests_total{{operation=\"{operation}\",outcome=\"{outcome}\"}} {times}\n"
                ));
            }
        }
        assert_eq!(render(&metrics), format!("{expected}{GAUGES}# EOF\n"));
    }
}
