// SPDX-License-Identifier: Apache-2.0

use std::collections::VecDeque;
use std::mem;
use std::sync::Arc;
use std::time::Instant;

use async_lock::{MutexGuardArc, Semaphore, SemaphoreGuardArc};
use futures_channel::oneshot;
use parking_lot::Mutex;

use super::{Inner, begin_write};
use crate::archive::redb::{PreparedAppend, Removal};
use crate::archive::{ArchiveAppend, ArchiveError};
use crate::metrics::StoreOperation;
use crate::storage::NoObserver;
use crate::{StorageError, StorageErrorKind};

/// Limits the calls that wait or are being committed. The callers of any others wait with their own entries.
const MAX_CALLS: usize = 1_024;
const MAX_BATCH_CALLS: usize = 256;
/// Bounds how long a batch holds the writer, because remote users choose the size of messages.
const MAX_BATCH_BYTES: usize = 1_048_576;
/// Ends a batch early, because removing an old entry can read all of it from a slow disk. A batch usually removes as
/// much as it adds, so this is well above the limit for new entries.
const MAX_BATCH_REMOVED_BYTES: u64 = 4_194_304;

pub(super) type AppendResult = Result<Vec<ArchiveAppend>, ArchiveError>;

pub(super) enum Turn {
    /// The caller takes the writer and commits the batch that starts with its own call.
    Lead,
    Done(AppendResult),
}

pub(super) struct Call {
    ticket: u64,
    entries: Vec<PreparedAppend>,
    bytes: usize,
    /// `None` when the caller leads, because it gets its result from the batch.
    turn: Option<oneshot::Sender<Turn>>,
    _slot: SemaphoreGuardArc,
}

impl Call {
    fn finish(self, result: AppendResult, leader: &mut AppendResult) {
        match self.turn {
            Some(turn) => drop(turn.send(Turn::Done(result))),
            None => *leader = result,
        }
    }
}

/// Archive appends that wait for a shared commit. The caller of the first one leads when no batch is open.
pub(super) struct AppendQueue {
    slots: Arc<Semaphore>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// In the order of their tickets.
    calls: VecDeque<Call>,
    next_ticket: u64,
    /// Nobody leads meanwhile, because the batch can still give calls back, and the first of them leads next.
    batch_open: bool,
}

impl State {
    /// Tell the new leader only after the lock is released, because waking it can run other code.
    fn appoint_leader(&mut self) -> Option<oneshot::Sender<Turn>> {
        self.calls.front_mut()?.turn.take()
    }
}

fn notify_leader(leader: Option<oneshot::Sender<Turn>>) {
    if let Some(leader) = leader {
        // A caller that stopped waiting passes the lead on when its place is dropped.
        let _ = leader.send(Turn::Lead);
    }
}

impl AppendQueue {
    pub(super) fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_CALLS)),
            state: Mutex::default(),
        }
    }

    pub(super) async fn join(&self, entries: Vec<PreparedAppend>) -> Place<'_> {
        let slot = self.slots.acquire_arc().await;
        let bytes = entries.iter().map(PreparedAppend::row_bytes).sum();
        let mut state = self.state.lock();
        let ticket = state.next_ticket;
        state.next_ticket += 1;
        let (sender, receiver) = if state.calls.is_empty() && !state.batch_open {
            (None, None)
        } else {
            let (sender, receiver) = oneshot::channel();
            (Some(sender), Some(receiver))
        };
        state.calls.push_back(Call {
            ticket,
            entries,
            bytes,
            turn: sender,
            _slot: slot,
        });
        Place {
            queue: self,
            ticket,
            turn: receiver,
        }
    }

    /// Takes nothing when `leader` does not lead anymore.
    pub(super) fn take_batch(&self, leader: u64) -> Batch<'_> {
        let mut batch = Batch {
            queue: self,
            calls: Vec::new(),
            open: false,
        };
        let mut state = self.state.lock();
        if state.calls.front().map(|call| call.ticket) != Some(leader) {
            return batch;
        }
        let mut bytes = 0;
        let fitting = state
            .calls
            .iter()
            .take(MAX_BATCH_CALLS)
            .take_while(|call| {
                bytes += call.bytes;
                bytes <= MAX_BATCH_BYTES
            })
            .count();
        batch.calls.extend(state.calls.drain(..fitting.max(1)));
        batch.open = true;
        state.batch_open = true;
        batch
    }
}

pub(super) struct Batch<'a> {
    queue: &'a AppendQueue,
    pub(super) calls: Vec<Call>,
    open: bool,
}

impl Batch<'_> {
    /// Gives back the calls after the first `kept`, and lets the next caller lead.
    pub(super) fn settle(&mut self, kept: usize) {
        if !mem::take(&mut self.open) {
            return;
        }
        let mut withdrawn = Vec::new();
        let mut state = self.queue.state.lock();
        for call in self.calls.drain(kept..).rev() {
            if call.turn.as_ref().is_some_and(oneshot::Sender::is_canceled) {
                withdrawn.push(call);
            } else {
                state.calls.push_front(call);
            }
        }
        state.batch_open = false;
        let next = state.appoint_leader();
        drop(state);
        notify_leader(next);
    }
}

impl Drop for Batch<'_> {
    fn drop(&mut self) {
        self.settle(self.calls.len());
    }
}

/// Withdraws the call when it is dropped, unless a batch has taken it.
pub(super) struct Place<'a> {
    queue: &'a AppendQueue,
    ticket: u64,
    turn: Option<oneshot::Receiver<Turn>>,
}

impl Place<'_> {
    pub(super) fn ticket(&self) -> u64 {
        self.ticket
    }

    pub(super) async fn turn(&mut self) -> Turn {
        match &mut self.turn {
            None => Turn::Lead,
            // Only a panic drops a call without a result, and it can happen during the commit.
            Some(turn) => turn.await.unwrap_or_else(|oneshot::Canceled| {
                Turn::Done(Err(
                    StorageError::new(StorageErrorKind::CommitUnknown).into()
                ))
            }),
        }
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        // A batch that holds the call must see this before it gives the call back.
        if let Some(turn) = &mut self.turn {
            turn.close();
        }
        let mut state = self.queue.state.lock();
        let Ok(index) = state
            .calls
            .binary_search_by_key(&self.ticket, |call| call.ticket)
        else {
            return;
        };
        let withdrawn = state.calls.remove(index);
        let next = if withdrawn.as_ref().is_some_and(|call| call.turn.is_none()) {
            state.appoint_leader()
        } else {
            None
        };
        drop(state);
        drop(withdrawn);
        notify_leader(next);
    }
}

enum BatchError {
    /// Only the call at this index failed.
    Call(usize, ArchiveError),
    Store(StorageError),
}

impl Inner {
    /// Commits a batch of calls and returns the result of its first one, which is the leader's.
    ///
    /// Run it as one job, so that the other calls of the batch complete also when the leader stops waiting.
    pub(super) fn append_batch(
        &self,
        leader: u64,
        writer: MutexGuardArc<()>,
        requested: Instant,
    ) -> AppendResult {
        let mut result = Err(StorageError::new(StorageErrorKind::Other).into());
        let mut batch = self.appends.take_batch(leader);
        let mut requested = Some(requested);
        while !batch.calls.is_empty() {
            match self.store_calls(&mut batch, &mut requested) {
                Ok(outcomes) => {
                    for (call, outcomes) in batch.calls.drain(..).zip(outcomes) {
                        call.finish(Ok(outcomes), &mut result);
                    }
                }
                // The others try again without it, so that one damaged archive does not fail the messages of other accounts.
                Err(BatchError::Call(index, error)) => {
                    batch.calls.remove(index).finish(Err(error), &mut result);
                }
                Err(BatchError::Store(error)) => {
                    let error = Arc::new(error);
                    for call in batch.calls.drain(..) {
                        let error = StorageError::with_source(error.kind(), Arc::clone(&error));
                        call.finish(Err(error.into()), &mut result);
                    }
                }
            }
        }
        drop(batch);
        drop(writer);
        result
    }

    /// Settles the batch before the commit, so that the next leader waits for the writer in time.
    fn store_calls(
        &self,
        batch: &mut Batch<'_>,
        requested: &mut Option<Instant>,
    ) -> Result<Vec<Vec<ArchiveAppend>>, BatchError> {
        let transaction = begin_write(&self.database).map_err(|error| {
            self.metrics
                .record_failure(StoreOperation::BeginWrite, error.kind());
            BatchError::Store(error)
        })?;
        if let Some(requested) = requested.take() {
            self.metrics
                .write_wait_duration()
                .observe(requested.elapsed().as_secs_f64());
        }
        let mut removal = Removal::default();
        let mut outcomes = Vec::with_capacity(batch.calls.len());
        for (index, call) in batch.calls.iter().enumerate() {
            if removal.bytes() >= MAX_BATCH_REMOVED_BYTES {
                break;
            }
            let stored = call
                .entries
                .iter()
                .map(|entry| entry.store(&transaction, &mut removal))
                .collect::<AppendResult>()
                .map_err(|error| BatchError::Call(index, error))?;
            outcomes.push(stored);
        }
        batch.settle(outcomes.len());
        if outcomes
            .iter()
            .flatten()
            .any(|outcome| matches!(outcome, ArchiveAppend::Stored { .. }))
        {
            let started = Instant::now();
            let result = self.commit(transaction, &mut NoObserver);
            self.metrics
                .commit_duration()
                .observe(started.elapsed().as_secs_f64());
            result.map_err(|error| {
                self.metrics
                    .record_failure(StoreOperation::Commit, error.kind());
                BatchError::Store(error)
            })?;
        }
        Ok(outcomes)
    }
}
