// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::pin;
use std::time::{Duration, Instant, SystemTime};

use futures_util::future::{Either, select};
use lonewolf_extension::archive::oldest_position;
use lonewolf_storage::archive::{
    ArchiveError, ArchiveGuard, ArchiveReads, ArchiveUsage, ArchiveWrites, TrimLimits,
};
use lonewolf_storage::{Storage, WriteTransaction};

use crate::clock;
use crate::metrics::{ExpiryMetrics, PassOutcome, RemovalReason};

/// Applies to the archives of a domain that registered no retention time, such as a host that turned archiving off.
pub(crate) const DEFAULT_RETENTION: Duration = Duration::from_secs(30 * 86_400);
pub(crate) const PASS_INTERVAL: Duration = Duration::from_secs(3_600);
/// Gives the clock of a machine that has just started time to synchronize, because nothing brings an entry back.
const FIRST_PASS_DELAY: Duration = Duration::from_secs(60);
pub(crate) const ARCHIVES_PER_READ: NonZeroUsize = NonZeroUsize::new(256).unwrap();

// Every other write of the server waits while a batch runs.
pub(crate) const BATCH_ENTRIES: NonZeroUsize = NonZeroUsize::new(1_024).unwrap();
const BATCH_BYTES: NonZeroU64 = NonZeroU64::new(4_194_304).unwrap();
/// Ends a batch early when its entries are not in memory, or when their contacts are spread over the index.
const BATCH_TIME: Duration = Duration::from_millis(25);

pub(crate) struct RetentionTimes(BTreeMap<String, Duration>);

impl FromIterator<(String, Duration)> for RetentionTimes {
    fn from_iter<I: IntoIterator<Item = (String, Duration)>>(times: I) -> Self {
        Self(times.into_iter().collect())
    }
}

impl RetentionTimes {
    /// The entries of the guard's archive below this position have expired.
    fn cutoff(&self, guard: &ArchiveGuard, now: SystemTime) -> u64 {
        let domain = match guard {
            ArchiveGuard::Account(account) => account.domain(),
            ArchiveGuard::MucRoom { service, .. } => service,
        };
        let retention = self.0.get(domain).copied().unwrap_or(DEFAULT_RETENTION);
        oldest_position(now, retention)
    }
}

/// Runs passes until `shutdown` resolves, and then ends after the transaction that is open.
pub(crate) async fn run<S: Storage>(
    storage: S,
    retention: RetentionTimes,
    metrics: ExpiryMetrics,
    shutdown: impl Future<Output = ()>,
) {
    let mut shutdown = pin!(shutdown);
    let stopped = Cell::new(false);
    let mut wait = FIRST_PASS_DELAY;
    while let Either::Right(_) = select(shutdown.as_mut(), pin!(clock::sleep(wait))).await {
        let now = clock::wall_now();
        let pass = pin!(pass(&storage, &retention, now, &metrics, &stopped));
        let result = match select(shutdown.as_mut(), pass).await {
            Either::Left(((), pass)) => {
                stopped.set(true);
                pass.await
            }
            Either::Right((result, _)) => result,
        };
        if let Err(failure) = result {
            tracing::error!(
                archive_jid = ?failure.archive,
                removed_entries = failure.removed,
                error = ?failure.error,
                "archive expiry pass failed"
            );
        }
        if stopped.get() {
            return;
        }
        wait = PASS_INTERVAL;
    }
}

#[derive(Debug)]
pub(crate) struct PassFailure {
    /// `None` when the pass could not read which archives exist.
    archive: Option<Box<str>>,
    removed: u64,
    error: ArchiveError,
}

/// Goes over every archive once. Ends early, and counts no outcome, when `stopped` becomes true.
pub(crate) async fn pass<S: Storage>(
    storage: &S,
    retention: &RetentionTimes,
    now: SystemTime,
    metrics: &ExpiryMetrics,
    stopped: &Cell<bool>,
) -> Result<(), PassFailure> {
    let mut pass = Pass {
        storage,
        retention,
        now,
        metrics,
        stopped,
        removed: 0,
    };
    let result = pass.run().await;
    match &result {
        Ok(()) if stopped.get() => {}
        Ok(()) => metrics.passed(PassOutcome::Completed),
        Err(_) => metrics.passed(PassOutcome::Failed),
    }
    result
}

#[derive(Clone, Copy)]
enum Removal {
    Expired { before: u64 },
    Orphaned,
}

struct Pass<'a, S> {
    storage: &'a S,
    retention: &'a RetentionTimes,
    now: SystemTime,
    metrics: &'a ExpiryMetrics,
    stopped: &'a Cell<bool>,
    removed: u64,
}

impl<S: Storage> Pass<'_, S> {
    fn failure(&self, archive: Option<Box<str>>, error: impl Into<ArchiveError>) -> PassFailure {
        PassFailure {
            archive,
            removed: self.removed,
            error: error.into(),
        }
    }

    async fn run(&mut self) -> Result<(), PassFailure> {
        let mut after = None;
        loop {
            let archives = self
                .archives_after(after.as_deref())
                .await
                .map_err(|error| self.failure(None, error))?;
            let more = archives.len() == ARCHIVES_PER_READ.get();
            for (archive, usage) in archives {
                if self.stopped.get() {
                    return Ok(());
                }
                if let Err(error) = self.expire(&archive, &usage.guard).await {
                    return Err(self.failure(Some(archive), error));
                }
                after = Some(archive);
            }
            if !more {
                return Ok(());
            }
        }
    }

    /// The snapshot ends with the read, because the store keeps every page that an open snapshot can reach.
    async fn archives_after(
        &self,
        after: Option<&str>,
    ) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError> {
        let reader = self.storage.begin_read().await?;
        reader.archives_after(after, ARCHIVES_PER_READ).await
    }

    async fn expire(&mut self, archive: &str, guard: &ArchiveGuard) -> Result<(), ArchiveError> {
        match self.find_removal(archive, guard).await? {
            Some(removal) => self.remove(archive, removal).await,
            None => Ok(()),
        }
    }

    /// Looks before it takes the writer, because most archives have nothing to remove.
    async fn find_removal(
        &self,
        archive: &str,
        guard: &ArchiveGuard,
    ) -> Result<Option<Removal>, ArchiveError> {
        let reader = self.storage.begin_read().await?;
        if !reader.archive_guard_exists(archive).await? {
            return Ok(Some(Removal::Orphaned));
        }
        let before = self.retention.cutoff(guard, self.now);
        let bounds = reader.archive_bounds(archive, 0).await?;
        Ok(bounds
            .filter(|(oldest, _)| oldest.position() < before)
            .map(|_| Removal::Expired { before }))
    }

    async fn remove(&mut self, archive: &str, removal: Removal) -> Result<(), ArchiveError> {
        let (before, reason, orphaned) = match removal {
            Removal::Expired { before } => (before, RemovalReason::Expired, false),
            Removal::Orphaned => (u64::MAX, RemovalReason::Orphaned, true),
        };
        while !self.stopped.get() {
            let mut transaction = self.storage.begin_write().await?;
            let started = Instant::now();
            // Since the read, the account can have been created again and have new entries.
            if orphaned && transaction.archive_guard_exists(archive).await? {
                return Ok(());
            }
            let limits = TrimLimits {
                entries: BATCH_ENTRIES,
                bytes: BATCH_BYTES,
                deadline: started + BATCH_TIME,
            };
            let trim = transaction.trim_archive(archive, before, limits).await?;
            if orphaned && trim.complete {
                transaction.clear_archive(archive).await?;
            }
            transaction.commit().await?;
            self.metrics.removed(reason, trim.removed);
            self.removed += u64::from(trim.removed);
            // Leaves the writer to the rest of the server for as long as this batch held it, whatever clock a test sets.
            compio::time::sleep(started.elapsed()).await;
            if trim.complete {
                return Ok(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
