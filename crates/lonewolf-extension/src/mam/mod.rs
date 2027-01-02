// SPDX-License-Identifier: Apache-2.0

mod entry;
mod metrics;
mod query;
pub(crate) mod select;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::num::{NonZeroU32, NonZeroU64};
use std::sync::Arc;
use std::time::{Duration, Instant};

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ArenaConfig, ChunkAllocator, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::{StanzaErrorCondition, StanzaType};
use prometheus_client::collector::Collector;
use serde::Deserialize;

use crate::archive::{
    ArchiveHandler, ArchiveReport, ArchiveRequest, PrepareFuture, PreparedEntry,
    STANZA_ID_NAMESPACE, oldest_position,
};
use crate::delivery::{DeliveryError, Failure, FailureKind, HandlerError};
use crate::discovery::DiscoScope;
use crate::iq::{
    IqDestinationRule, IqError, IqFuture, IqHandler, IqReply, IqRequest, IqRequestKey,
    IqRequestType, IqRoute, IqScope, Requester,
};
use crate::retained::RetainError;
use crate::{
    CollectorSource, Effects, Extension, ExtensionFactory, HostOptions, OptionsError,
    RegistrationError, Slots,
};
use entry::{AccountMeta, AccountRenderer};
use metrics::{MamCollector, MamMetrics, Outcome, QueryKind, QueryOutcome, RemovalReason};
use query::Scope;
use select::{Selection, select};

pub const NAME: &str = "mam";
pub const STANZA_ID_FEATURE: &str = STANZA_ID_NAMESPACE;
const DEFAULT_MAX_ARCHIVE_BYTES: NonZeroU64 = NonZeroU64::new(16_777_216).unwrap();
const MIN_ARCHIVE_BYTES: u64 = 1_048_576;
const MAX_ARCHIVE_BYTES: u64 = 1_073_741_824;
const DEFAULT_RETENTION_DAYS: NonZeroU32 = NonZeroU32::new(30).unwrap();
const MAX_RETENTION_DAYS: u32 = 3_650;
const QUERY: &str = "query";
const METADATA: &str = "metadata";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MamLimits {
    pub max_archive_bytes: NonZeroU64,
    /// Older messages do not exist for a query, and the server removes them later.
    pub retention_days: NonZeroU32,
}

impl Default for MamLimits {
    fn default() -> Self {
        Self {
            max_archive_bytes: DEFAULT_MAX_ARCHIVE_BYTES,
            retention_days: DEFAULT_RETENTION_DAYS,
        }
    }
}

impl MamLimits {
    fn retention(&self) -> Duration {
        Duration::from_secs(u64::from(self.retention_days.get()) * 86_400)
    }
}

pub struct MamFactory;

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
struct MamOptions {
    max_archive_bytes: NonZeroU64,
    retention_days: NonZeroU32,
}

impl Default for MamOptions {
    fn default() -> Self {
        let MamLimits {
            max_archive_bytes,
            retention_days,
        } = MamLimits::default();
        Self {
            max_archive_bytes,
            retention_days,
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
        if self.retention_days.get() > MAX_RETENTION_DAYS {
            return Err(format!(
                "retention_days must be between 1 and {MAX_RETENTION_DAYS}"
            ));
        }
        Ok(MamLimits {
            max_archive_bytes: self.max_archive_bytes,
            retention_days: self.retention_days,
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
    query_time: Duration,
}

impl Mam {
    /// Hosts without a limits entry use the default.
    pub fn new(limits: BTreeMap<Box<str>, MamLimits>) -> Self {
        Self {
            limits,
            metrics: Arc::default(),
            query_time: query::QUERY_TIME,
        }
    }

    fn limits(&self, domain: &str) -> MamLimits {
        self.limits.get(domain).copied().unwrap_or_default()
    }

    /// The archive of the target account, which only its owner may read, without the messages that have expired.
    fn scope<'a, A: ChunkAllocator>(
        &self,
        request: &IqRequest<'a, A>,
    ) -> Result<Scope<'a>, HandlerError> {
        let deadline = Instant::now() + self.query_time;
        if request
            .requester
            .is_some_and(|requester| requester != Requester::Owner)
            || request.target != request.sender.bare()
            || request.sender.is_bare()
        {
            return Err(StanzaErrorCondition::Forbidden.into());
        }
        let retention = self.limits(request.target.domainpart()).retention();
        Ok(Scope {
            archive: request.target,
            oldest: oldest_position(request.received_at, retention),
            with_allowed: true,
            groupchat_field: true,
            max_examined: query::MAX_EXAMINED_ENTRIES,
            deadline,
        })
    }

    fn record(&self, owner: &AccountKey, outcome: Outcome) {
        self.metrics.message(outcome);
        tracing::debug!(
            account_jid = ?owner.as_str(),
            outcome = outcome.as_str(),
            "message archiving decided"
        );
    }

    fn answered<T>(&self, kind: QueryKind, answer: &Result<T, HandlerError>) {
        let outcome = answer
            .as_ref()
            .map_or_else(QueryOutcome::from, |_| QueryOutcome::Ok);
        self.metrics.query(kind, outcome);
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
        let meta = AccountMeta {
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
        };
        Ok(Some(PreparedEntry {
            peer: request.peer.bare().as_str().into(),
            meta: meta.encode().into(),
            payload: payload.into_bytes().into(),
            max_bytes: self.limits(request.owner.domain()).max_archive_bytes,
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
        host: &str,
        slots: &mut Slots<'_, A, S>,
    ) -> Result<(), RegistrationError> {
        slots.archive_retention(host, self.limits(host).retention())?;
        for feature in [
            STANZA_ID_FEATURE,
            query::NAMESPACE,
            query::EXTENDED_FEATURE,
            query::GROUPCHAT_FIELD_FEATURE,
        ] {
            slots.disco_feature(DiscoScope::Account, feature);
        }
        for (kind, name) in [
            (IqRequestType::Set, QUERY),
            (IqRequestType::Get, QUERY),
            (IqRequestType::Get, METADATA),
        ] {
            let route = IqRoute {
                scope: IqScope::Account,
                kind,
                namespace: query::NAMESPACE,
                name,
            };
            match kind {
                IqRequestType::Get => slots.iq(route, self.clone())?,
                IqRequestType::Set => slots.iq_query(route, self.clone())?,
            }
            let key = IqRequestKey {
                kind,
                namespace: query::NAMESPACE,
                name,
            };
            slots.iq_destination(key, IqDestinationRule::OwnAccount)?;
        }
        slots.collector(self.clone());
        slots.archive(self)
    }
}

impl<A: ChunkAllocator, S: Storage> IqHandler<A, S> for Mam {
    fn get<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            let kind = if request.payload.name() == METADATA {
                QueryKind::Metadata
            } else {
                QueryKind::Form
            };
            let answer = async {
                let scope = self.scope(&request)?;
                match kind {
                    QueryKind::Metadata => query::metadata(transaction, &scope, response).await,
                    _ => query::form(scope.groupchat_field, response)
                        .map_err(|_| StanzaErrorCondition::InternalServerError.into()),
                }
            }
            .await;
            self.answered(kind, &answer);
            answer
                .map(|payload| IqReply::new(Some(payload), Effects::none()))
                .map_err(IqError::without_payload)
        })
    }

    fn query<'a>(
        &'a self,
        request: IqRequest<'a, A>,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> IqFuture<'a, A> {
        Box::pin(async move {
            // A request that does not parse counts as a page.
            let mut kind = QueryKind::Page;
            let answer = async {
                let scope = self.scope(&request)?;
                let mut names = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())
                    .map_err(|_| StanzaErrorCondition::InternalServerError)?;
                let query = query::parse(&request.payload, &mut names)?;
                if !query.ids.is_empty() {
                    kind = QueryKind::Ids;
                }
                let render = &AccountRenderer;
                query::run(
                    transaction,
                    &scope,
                    &query,
                    request.sender,
                    render,
                    response,
                )
                .await
            }
            .await;
            self.answered(kind, &answer);
            let answer = answer.map_err(IqError::without_payload)?;
            self.metrics.returned(answer.results.len());
            Ok(IqReply::new(Some(answer.fin), Effects::none()).with_results(answer.results))
        })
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
