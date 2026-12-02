// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use lonewolf_util::arena::ChunkAllocator;

use super::{CloseOutcome, Outbox, OutboxWriter, Outgoing};
use crate::router::{MailboxCharge, RoutedStanza};
use crate::xml_stream::retained_charge;

/// Bounds the charged bytes of replayed records that wait to be written.
pub(super) const REPLAY_BYTES: usize = 4 * 1024 * 1024;

/// Tracks the charged bytes of replayed records that wait to be written.
#[derive(Default)]
pub(super) struct ReplayBudget(Arc<AtomicUsize>);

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
}
