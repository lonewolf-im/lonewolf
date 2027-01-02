// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::DescriptorEncoder;
use prometheus_client::registry::Registry;

use super::encode_counter;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RemovalReason {
    Expired,
    /// The account or the room of the archive does not exist anymore.
    Orphaned,
}

impl RemovalReason {
    const ALL: [Self; 2] = [Self::Expired, Self::Orphaned];

    fn as_str(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::Orphaned => "orphaned",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PassOutcome {
    Completed,
    Failed,
}

impl PassOutcome {
    const ALL: [Self; 2] = [Self::Completed, Self::Failed];

    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

#[derive(Default)]
struct Counters {
    removed_entries: [AtomicU64; RemovalReason::ALL.len()],
    passes: [AtomicU64; PassOutcome::ALL.len()],
}

#[derive(Clone, Default)]
pub(crate) struct ExpiryMetrics(Arc<Counters>);

impl ExpiryMetrics {
    pub(crate) fn register(&self, registry: &mut Registry) {
        registry.register_collector(Box::new(self.clone()));
    }

    pub(crate) fn removed(&self, reason: RemovalReason, entries: u32) {
        self.0.removed_entries[reason as usize].fetch_add(entries.into(), Ordering::Relaxed);
    }

    pub(crate) fn passed(&self, outcome: PassOutcome) {
        self.0.passes[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }
}

impl fmt::Debug for ExpiryMetrics {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExpiryMetrics")
            .finish_non_exhaustive()
    }
}

impl Collector for ExpiryMetrics {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        encode_counter(
            &mut encoder,
            "archive_expiry_removed_entries",
            "Entries that the expiry task removed from message archives, by reason.",
            RemovalReason::ALL.map(|reason| {
                let entries = &self.0.removed_entries[reason as usize];
                (
                    [("reason", reason.as_str())],
                    entries.load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "archive_expiry_passes",
            "Passes of the expiry task over all message archives, by outcome.",
            PassOutcome::ALL.map(|outcome| {
                let passes = &self.0.passes[outcome as usize];
                (
                    [("outcome", outcome.as_str())],
                    passes.load(Ordering::Relaxed),
                )
            }),
        )
    }
}
