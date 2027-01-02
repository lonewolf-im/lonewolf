// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use lonewolf_xmpp::stanza::StanzaErrorCondition;
use prometheus_client::collector::Collector;
use prometheus_client::encoding::DescriptorEncoder;

use crate::delivery::HandlerError;
use crate::metrics::{encode_counter, label};

label! {
    pub(super) Outcome {
        Stored => "stored",
        /// A processing hint asked not to store the message.
        Hinted => "hinted",
        /// The message is too large for an entry, or its content cannot be encoded.
        NotKept => "not_kept",
        NoAccount => "no_account",
        Failed => "failed",
    }
}

label! {
    pub(super) QueryKind {
        Page => "page",
        Ids => "ids",
        Metadata => "metadata",
        Form => "form",
    }
}

label! {
    pub(super) QueryOutcome {
        Ok => "ok",
        Forbidden => "forbidden",
        NotFound => "not_found",
        Invalid => "invalid",
        Unsupported => "unsupported",
        Failed => "failed",
    }
}

label! {
    pub(super) RemovalReason {
        Quota => "quota",
    }
}

impl From<&HandlerError> for QueryOutcome {
    fn from(error: &HandlerError) -> Self {
        match error.condition() {
            StanzaErrorCondition::Forbidden => Self::Forbidden,
            StanzaErrorCondition::ItemNotFound => Self::NotFound,
            StanzaErrorCondition::BadRequest | StanzaErrorCondition::PolicyViolation => {
                Self::Invalid
            }
            StanzaErrorCondition::FeatureNotImplemented => Self::Unsupported,
            _ => Self::Failed,
        }
    }
}

const NO_LABELS: [(&str, &str); 0] = [];

/// The samples of every host of the server together.
#[derive(Default)]
pub(super) struct MamMetrics {
    messages: [AtomicU64; Outcome::ALL.len()],
    queries: [[AtomicU64; QueryOutcome::ALL.len()]; QueryKind::ALL.len()],
    results: AtomicU64,
    removed_entries: [AtomicU64; RemovalReason::ALL.len()],
}

impl MamMetrics {
    pub(super) fn message(&self, outcome: Outcome) {
        self.messages[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn query(&self, kind: QueryKind, outcome: QueryOutcome) {
        self.queries[kind as usize][outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn returned(&self, results: usize) {
        self.results.fetch_add(results as u64, Ordering::Relaxed);
    }

    pub(super) fn removed(&self, reason: RemovalReason, entries: u32) {
        self.removed_entries[reason as usize].fetch_add(entries.into(), Ordering::Relaxed);
    }
}

pub(super) struct MamCollector(pub(super) Arc<MamMetrics>);

impl fmt::Debug for MamCollector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MamCollector")
            .finish_non_exhaustive()
    }
}

impl Collector for MamCollector {
    fn encode(&self, mut encoder: DescriptorEncoder) -> Result<(), fmt::Error> {
        let metrics = &self.0;
        encode_counter(
            &mut encoder,
            "mam_messages",
            "Archiving decisions for account archives, by outcome.",
            Outcome::ALL.map(|outcome| {
                (
                    [("outcome", outcome.as_str())],
                    metrics.messages[outcome as usize].load(Ordering::Relaxed),
                )
            }),
        )?;
        encode_counter(
            &mut encoder,
            "mam_queries",
            "Requests to account archives that the server answered, by kind and outcome.",
            QueryKind::ALL.into_iter().flat_map(|kind| {
                QueryOutcome::ALL.map(|outcome| {
                    (
                        [("kind", kind.as_str()), ("outcome", outcome.as_str())],
                        metrics.queries[kind as usize][outcome as usize].load(Ordering::Relaxed),
                    )
                })
            }),
        )?;
        encode_counter(
            &mut encoder,
            "mam_results",
            "Messages returned from account archives.",
            [(NO_LABELS, metrics.results.load(Ordering::Relaxed))],
        )?;
        encode_counter(
            &mut encoder,
            "mam_removed_entries",
            "Entries removed from account archives, by reason.",
            RemovalReason::ALL.map(|reason| {
                (
                    [("reason", reason.as_str())],
                    metrics.removed_entries[reason as usize].load(Ordering::Relaxed),
                )
            }),
        )
    }
}
