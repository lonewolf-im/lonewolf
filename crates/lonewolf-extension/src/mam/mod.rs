// SPDX-License-Identifier: Apache-2.0

mod entry;
mod metrics;
pub(crate) mod select;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{StanzaErrorCondition, StanzaType};
use prometheus_client::collector::Collector;
use serde::Deserialize;

use crate::archive::{
    ArchiveHandler, ArchiveReport, ArchiveRequest, PrepareFuture, PreparedEntry,
    STANZA_ID_NAMESPACE,
};
use crate::delivery::{DeliveryError, Failure, FailureKind, HandlerError};
use crate::discovery::DiscoScope;
use crate::retained::RetainError;
use crate::{
    CollectorSource, Extension, ExtensionFactory, HostOptions, OptionsError, RegistrationError,
    Slots,
};
use entry::AccountMeta;
use metrics::{MamCollector, MamMetrics, Outcome, RemovalReason};
use select::{Selection, select};

pub const NAME: &str = "mam";
pub const STANZA_ID_FEATURE: &str = STANZA_ID_NAMESPACE;
const DEFAULT_MAX_ARCHIVE_BYTES: NonZeroU64 = NonZeroU64::new(16_777_216).unwrap();
const MIN_ARCHIVE_BYTES: u64 = 1_048_576;
const MAX_ARCHIVE_BYTES: u64 = 1_073_741_824;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MamLimits {
    pub max_archive_bytes: NonZeroU64,
}

impl Default for MamLimits {
    fn default() -> Self {
        Self {
            max_archive_bytes: DEFAULT_MAX_ARCHIVE_BYTES,
        }
    }
}

pub struct MamFactory;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MamOptions {
    max_archive_bytes: NonZeroU64,
}

impl Default for MamOptions {
    fn default() -> Self {
        Self {
            max_archive_bytes: MamLimits::default().max_archive_bytes,
        }
    }
}

impl MamOptions {
    fn limits(&self) -> Result<MamLimits, String> {
        if !(MIN_ARCHIVE_BYTES..=MAX_ARCHIVE_BYTES).contains(&self.max_archive_bytes.get()) {
            return Err(format!(
                "max_archive_bytes must be between {MIN_ARCHIVE_BYTES} and {MAX_ARCHIVE_BYTES}"
            ));
        }
        Ok(MamLimits {
            max_archive_bytes: self.max_archive_bytes,
        })
    }
}

impl<A: ChunkAllocator + Clone, S: Storage> ExtensionFactory<A, S> for MamFactory {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, hosts: &[HostOptions<'_>]) -> Result<Arc<dyn Extension<A, S>>, OptionsError> {
        let mut limits = BTreeMap::new();
        for host in hosts {
            if let Some(options) = host.parse::<MamOptions>()? {
                let host_limits = options.limits().map_err(|reason| OptionsError {
                    domain: host.domain.into(),
                    reason,
                })?;
                limits.insert(host.domain.into(), host_limits);
            }
        }
        Ok(Arc::new(Mam::new(limits)))
    }
}

pub struct Mam {
    limits: BTreeMap<Box<str>, MamLimits>,
    metrics: Arc<MamMetrics>,
}

impl Mam {
    /// Hosts without a limits entry use the default.
    pub fn new(limits: BTreeMap<Box<str>, MamLimits>) -> Self {
        Self {
            limits,
            metrics: Arc::default(),
        }
    }

    fn record(&self, owner: &AccountKey, outcome: Outcome) {
        self.metrics.message(outcome);
        tracing::debug!(
            account_jid = ?owner.as_str(),
            outcome = outcome.as_str(),
            "message archiving decided"
        );
    }

    async fn entry<A: ChunkAllocator + Clone>(
        &self,
        request: &ArchiveRequest<'_, A>,
        scratch: &mut Arena<A>,
    ) -> Result<Option<PreparedEntry>, RetainError> {
        let view = request.stanza.resolve().map_err(DeliveryError::from)?;
        let StanzaType::Message(kind) = view.stanza_type() else {
            return Ok(None);
        };
        match select(&view).map_err(DeliveryError::from)? {
            Selection::Store => {}
            Selection::Hinted => {
                self.record(request.owner, Outcome::Hinted);
                return Ok(None);
            }
            Selection::Skip => return Ok(None),
        }
        let payload = entry::payload(request, scratch).await?;
        let mut meta = Vec::new();
        AccountMeta {
            direction: request.direction,
            kind,
            from: view
                .from()
                .map_err(DeliveryError::from)?
                .ok_or(DeliveryError)?
                .as_str(),
            to: view
                .to()
                .map_err(DeliveryError::from)?
                .ok_or(DeliveryError)?
                .as_str(),
            id: view.id().map_err(DeliveryError::from)?,
            lang: view.lang().map_err(DeliveryError::from)?,
        }
        .encode(&mut meta);
        let limits = self.limits.get(request.owner.domain());
        Ok(Some(PreparedEntry {
            peer: request.peer.bare().as_str().into(),
            meta: meta.into(),
            payload: payload.into_bytes().into(),
            max_bytes: limits.copied().unwrap_or_default().max_archive_bytes,
        }))
    }
}

impl CollectorSource for Mam {
    fn collector(&self) -> Box<dyn Collector> {
        Box::new(MamCollector(Arc::clone(&self.metrics)))
    }
}

impl<A: ChunkAllocator + Clone, S: Storage> Extension<A, S> for Mam {
    fn name(&self) -> &'static str {
        NAME
    }

    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        slots.disco_feature(DiscoScope::Account, STANZA_ID_FEATURE);
        slots.collector(self.clone());
        slots.archive(self)
    }
}

impl<A: ChunkAllocator + Clone> ArchiveHandler<A> for Mam {
    fn prepare<'a>(
        &'a self,
        request: ArchiveRequest<'a, A>,
        scratch: &'a mut Arena<A>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            match self.entry(&request, scratch).await {
                Ok(entry) => Ok(entry),
                Err(
                    RetainError::TooLarge
                    | RetainError::TooManyDeclarations
                    | RetainError::BadRequest
                    | RetainError::StanzaLimit,
                ) => {
                    self.record(request.owner, Outcome::NotKept);
                    Ok(None)
                }
                Err(RetainError::Internal) => {
                    self.record(request.owner, Outcome::Failed);
                    Err(HandlerError::Internal {
                        condition: StanzaErrorCondition::InternalServerError,
                        failure: Failure {
                            kind: FailureKind::Delivery,
                            operation: "archive_prepare",
                        },
                    })
                }
            }
        })
    }

    fn report(&self, owner: &AccountKey, report: ArchiveReport) {
        let outcome = match report {
            ArchiveReport::Stored { evicted } => {
                self.metrics.removed(RemovalReason::Quota, evicted);
                Outcome::Stored
            }
            ArchiveReport::NoAccount => Outcome::NoAccount,
            ArchiveReport::TooLarge => Outcome::NotKept,
            ArchiveReport::Failed => Outcome::Failed,
        };
        self.record(owner, outcome);
    }
}
