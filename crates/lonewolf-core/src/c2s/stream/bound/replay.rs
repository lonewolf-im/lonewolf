// SPDX-License-Identifier: Apache-2.0

use std::cell::{Cell, RefCell};
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lonewolf_extension::message::{Backlog, MessageHandler};
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::offline::{OfflinePage, OfflineSequence};
use lonewolf_storage::{RedbStorage, Storage};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidRef};

use super::{
    CloseOutcome, Outbox, OutboxWriter, Outgoing, Release, ReplayKind, ReplayOutcome, StoredKind,
    StoredRecordError, acknowledge_backlog, acknowledge_messages, close_storage_failure,
};
use crate::delivery::report_handler_failure;
use crate::router::{Destination, MailboxCharge, RoutedStanza, RouterHandle};
use crate::stages::policy::{self, ReplayDisposition, Selection};
use crate::xml_stream::retained_charge;

pub(super) struct ReplayPolicy<A: ChunkAllocator> {
    pub(super) router: RouterHandle<A>,
    pub(super) resource: Box<str>,
}

/// Bounds the charged bytes of replayed records that wait to be written.
pub(super) const REPLAY_BYTES: usize = 4 * 1024 * 1024;

/// Tracks the charged bytes of replayed records that wait to be written.
#[derive(Default)]
pub(super) struct ReplayBudget(Arc<AtomicUsize>);

#[derive(Default)]
pub(super) struct ReplayCounts {
    pub(super) written: usize,
    pub(super) skipped: usize,
}

impl<A: ChunkAllocator + Clone, W: OutboxWriter<A>> Outbox<'_, A, W> {
    /// Waits for earlier records to be written once the unwritten ones would keep too much storage.
    pub(super) async fn write_replayed(
        &mut self,
        stanza: RoutedStanza<A>,
        budget: &ReplayBudget,
    ) -> Result<(), CloseOutcome> {
        let bytes = retained_charge(&stanza);
        loop {
            let used = budget.0.load(Ordering::Relaxed);
            if used == 0 || used.saturating_add(bytes) <= REPLAY_BYTES {
                break;
            }
            self.writer.flush(self.written).await?;
            if budget.0.load(Ordering::Relaxed) >= used {
                break;
            }
        }
        let charge = MailboxCharge::attached(Arc::clone(&budget.0), bytes);
        self.written = self.written.next();
        self.writer
            .write(Outgoing::Delivered { stanza, charge })
            .await
    }

    pub(super) async fn write_offline(
        &mut self,
        backlog: Backlog,
        handler: Arc<dyn MessageHandler<A, RedbStorage>>,
        policy: Option<ReplayPolicy<A>>,
    ) -> Result<ReplayCounts, CloseOutcome> {
        self.settle_selective_acknowledgement().await?;
        let recipient = policy
            .as_ref()
            .map(|policy| {
                let mut arena = Arena::try_new_in(Default::default(), self.allocator.clone())?;
                let jid = Jid::from_trusted_parts_in(
                    Some(self.account.username()),
                    self.account.domain(),
                    Some(&policy.resource),
                    &mut arena,
                )?;
                Ok::<_, CloseOutcome>((policy, jid, arena))
            })
            .transpose()?;
        let recipient = recipient
            .as_ref()
            .map(|(policy, jid, arena)| jid.resolve(arena).map(|jid| (&policy.router, jid)))
            .transpose()?;
        let Backlog { through, mut page } = backlog;
        let kind = ReplayKind::OfflineMessage;
        let mut counts = ReplayCounts::default();
        let budget = ReplayBudget::default();
        let mut deferred = false;
        let mut acknowledged = Vec::new();
        'pages: loop {
            for (entry, bytes) in page.iter() {
                if !self.liveness.is_alive() {
                    break 'pages;
                }
                let record = self
                    .admit_offline(entry.sequence, bytes, &*handler, recipient)
                    .await;
                if !self.liveness.is_alive() {
                    break 'pages;
                }
                match record {
                    Ok(None) => continue,
                    Ok(Some((stanza, ReplayDisposition::Deliver))) => {
                        self.write_replayed(stanza, &budget).await?;
                        self.metrics
                            .replay_records(kind, ReplayOutcome::Delivered, 1);
                        counts.written += 1;
                    }
                    Ok(Some((_, ReplayDisposition::Discard))) => {
                        self.metrics.replay_records(kind, ReplayOutcome::Blocked, 1);
                        counts.skipped += 1;
                    }
                    Ok(Some((_, ReplayDisposition::DeferForOtherResource))) => {
                        self.metrics.replay_records(kind, ReplayOutcome::Blocked, 1);
                        counts.skipped += 1;
                        if !deferred {
                            // A cumulative acknowledgement would remove this record.
                            acknowledged.extend(
                                page.iter()
                                    .map(|(earlier, _)| earlier.sequence)
                                    .take_while(|sequence| *sequence < entry.sequence),
                            );
                            deferred = true;
                        }
                        continue;
                    }
                    Err(StoredRecordError::InvalidContent) => {
                        self.metrics.replay_records(kind, ReplayOutcome::Invalid, 1);
                        counts.skipped += 1;
                        tracing::error!(
                            sequence = entry.sequence.get(),
                            "stored offline message rejected"
                        );
                    }
                    Err(StoredRecordError::ReplayFailure) => {
                        return Err(CloseOutcome::InternalError);
                    }
                }
                if deferred {
                    acknowledged.push(entry.sequence);
                }
            }
            let Some(last) = page.resume_after().map(|entry| entry.sequence) else {
                break;
            };
            if page.is_complete() {
                let release = if deferred {
                    (!acknowledged.is_empty()).then_some(Release::BacklogMessages {
                        handler,
                        sequences: acknowledged,
                    })
                } else {
                    Some(Release::Backlog {
                        handler,
                        through: last,
                    })
                };
                if let Some(release) = release {
                    self.releases.push_back((self.written, release));
                }
                break;
            }
            let selective = if deferred {
                Some(mem::take(&mut acknowledged))
            } else {
                None
            };
            let Some(next) = self
                .next_offline_page(&*handler, last, through, selective, page)
                .await?
            else {
                break;
            };
            page = next;
        }
        Ok(counts)
    }

    async fn settle_selective_acknowledgement(&mut self) -> Result<(), CloseOutcome> {
        // Bound the pending selective acknowledgement to one replay page.
        if self
            .releases
            .iter()
            .any(|(_, release)| matches!(release, Release::BacklogMessages { .. }))
        {
            self.writer.flush(self.written).await?;
            self.release_through(self.written);
        }
        if let Some(task) = self.selective_acknowledgement.as_mut() {
            task.await.map_err(|_| CloseOutcome::InternalError)?;
            self.selective_acknowledgement = None;
        }
        Ok(())
    }

    async fn next_offline_page(
        &mut self,
        handler: &dyn MessageHandler<A, RedbStorage>,
        last: OfflineSequence,
        through: OfflineSequence,
        selective: Option<Vec<OfflineSequence>>,
        page: OfflinePage,
    ) -> Result<Option<OfflinePage>, CloseOutcome> {
        self.writer.flush(self.written).await?;
        self.release_through(self.written);
        // Commit this page before a later transport failure can retire the session.
        if let Some(sequences) = selective {
            self.acknowledge_replay_sequences(handler, sequences)
                .await?;
        } else {
            acknowledge_backlog(
                &self.storage,
                &self.account,
                &self.liveness,
                handler,
                &Cell::new(last),
            )
            .await
            .map_err(|error| {
                report_handler_failure(&error, &self.account);
                CloseOutcome::InternalError
            })?;
        }
        let transaction = self.storage.begin_read().await.map_err(|error| {
            close_storage_failure(error, "offline_replay_begin_read", &self.account)
        })?;
        if !self.liveness.is_alive() {
            return Ok(None);
        }
        let page = handler
            .backlog_page(&self.account, &transaction, last, through, page)
            .await
            .map_err(|error| {
                report_handler_failure(&error, &self.account);
                CloseOutcome::InternalError
            })?;
        drop(transaction);
        self.metrics
            .replay_page_read(ReplayKind::OfflineMessage, page.byte_len());
        Ok(Some(page))
    }

    pub(super) fn release_replay_sequences(
        &mut self,
        handler: Arc<dyn MessageHandler<A, RedbStorage>>,
        sequences: Vec<OfflineSequence>,
    ) {
        let storage = self.storage.clone();
        let account = self.account.clone();
        let liveness = self.liveness.clone();
        self.selective_acknowledgement =
            Some(compio::runtime::spawn(self.work.start().run(async move {
                if let Err(error) = acknowledge_messages(
                    &storage,
                    &account,
                    &liveness,
                    &*handler,
                    &RefCell::new(sequences),
                )
                .await
                {
                    report_handler_failure(&error, &account);
                }
            })));
    }

    async fn acknowledge_replay_sequences(
        &self,
        handler: &dyn MessageHandler<A, RedbStorage>,
        sequences: Vec<OfflineSequence>,
    ) -> Result<(), CloseOutcome> {
        acknowledge_messages(
            &self.storage,
            &self.account,
            &self.liveness,
            handler,
            &RefCell::new(sequences),
        )
        .await
        .map_err(|error| {
            report_handler_failure(&error, &self.account);
            CloseOutcome::InternalError
        })
    }

    async fn admit_offline(
        &self,
        sequence: OfflineSequence,
        bytes: &[u8],
        handler: &dyn MessageHandler<A, RedbStorage>,
        recipient: Option<(&RouterHandle<A>, JidRef<'_>)>,
    ) -> Result<Option<(RoutedStanza<A>, ReplayDisposition)>, StoredRecordError> {
        let record = self.parse_stored(bytes, StoredKind::Message).await;
        let Some((router, to)) = recipient else {
            return record.map(|stanza| Some((stanza, ReplayDisposition::Deliver)));
        };
        let view = match &record {
            Ok(stanza) => Some(stanza.resolve()?),
            Err(StoredRecordError::InvalidContent) => None,
            Err(StoredRecordError::ReplayFailure) => return Err(StoredRecordError::ReplayFailure),
        };
        let from = view.as_ref().map(|view| view.from()).transpose()?.flatten();
        let sender = from
            .filter(|from| {
                from.bare() != to.bare()
                    && matches!(
                        router.destination(*from),
                        Destination::Account | Destination::Resource
                    )
                    && Selection::Explicit.configured(router, from.domainpart())
            })
            .map(|from| AccountKey::try_from(from.bare()))
            .transpose()
            .map_err(|_| StoredRecordError::ReplayFailure)?;
        let owner_policy = Selection::Explicit.configured(router, self.account.domain());
        if !owner_policy && sender.is_none() {
            return record.map(|stanza| Some((stanza, ReplayDisposition::Deliver)));
        }
        let mut accounts = Vec::with_capacity(1 + usize::from(sender.is_some()));
        accounts.push(self.account.clone());
        accounts.extend(sender.iter().cloned());
        let (snapshot, mut ticket) = router
            .order()
            .fix(accounts, self.storage.begin_read())
            .await
            .map_err(|error| {
                close_storage_failure(error, "offline_replay_policy_begin_read", &self.account);
                StoredRecordError::ReplayFailure
            })?;
        ticket.turn().await;
        if !handler
            .replay_contains(&self.account, sequence, &snapshot)
            .await
            .map_err(|error| {
                report_handler_failure(&error, &self.account);
                StoredRecordError::ReplayFailure
            })?
        {
            return Ok(None);
        }
        let view = view.ok_or(StoredRecordError::InvalidContent)?;
        let disposition = if let Some(from) = from {
            policy::check_offline_replay(
                router,
                &snapshot,
                &self.account,
                sender.as_ref(),
                from,
                to,
                view.stanza_type(),
            )
            .await
            .map_err(|_| StoredRecordError::ReplayFailure)?
        } else {
            return Err(StoredRecordError::InvalidContent);
        };
        Ok(Some((record?, disposition)))
    }
}
