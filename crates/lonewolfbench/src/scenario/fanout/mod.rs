// SPDX-License-Identifier: Apache-2.0

use crate::{
    error::BenchResult,
    measurement::{LatencyHistogram, MeasurementResult},
    report::{LatencyKind, ReasonCode, RunReason},
    run::failure,
};
use std::{collections::HashMap, time::Duration};
use tokio::time::Instant;

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    /// Something of this operation is still to come.
    Counted,
    /// Nothing else is to come. Holds the time of the last copy, or of the reply when that was late.
    Complete(Instant),
    /// This member already had its copy, or the sender its reply.
    Duplicate,
    /// The server refused this operation, so there should be no copy.
    Refused,
    /// The operation is over already or was never sent. The ledger knows which.
    Untracked,
}

/// Counts the copies of each group operation until every member has one and the sender has its reply, if it gets one.
pub(crate) struct Fanout {
    members: u32,
    timeout: Duration,
    pending: HashMap<u64, Pending>,
    copies: Tally,
    expected: u64,
    /// `None` when the server does not reply to the sender.
    replies: Option<Tally>,
}

struct Tally {
    kind: LatencyKind,
    histogram: LatencyHistogram,
    on_time: u64,
    late: u64,
}

struct Pending {
    scheduled_at: Instant,
    seen: Places,
    missing: u32,
    last: Option<Instant>,
    replied_at: Option<Instant>,
    refused: bool,
}

/// One bit for each place.
pub(crate) struct Places(Box<[u64]>);

impl Places {
    pub(crate) fn new(count: usize) -> Self {
        Self(vec![0; count.div_ceil(u64::BITS as usize)].into_boxed_slice())
    }

    /// Returns false when the place was taken.
    pub(crate) fn take(&mut self, place: usize) -> bool {
        let bit = 1 << (place % u64::BITS as usize);
        let word = &mut self.0[place / u64::BITS as usize];
        let free = *word & bit == 0;
        *word |= bit;
        free
    }
}

impl Tally {
    fn new(kind: LatencyKind, longest: Duration) -> BenchResult<Self> {
        Ok(Self {
            kind,
            histogram: LatencyHistogram::new(longest)?,
            on_time: 0,
            late: 0,
        })
    }

    fn count(&mut self, latency: Duration, timeout: Duration) -> BenchResult<()> {
        if latency <= timeout {
            self.histogram.record(latency)?;
            self.on_time += 1;
        } else {
            self.late += 1;
        }
        Ok(())
    }
}

impl Pending {
    fn latency(&self, at: Instant) -> BenchResult<Duration> {
        at.checked_duration_since(self.scheduled_at)
            .ok_or_else(|| failure("negative_delivery_latency"))
    }
}

impl Fanout {
    pub(crate) fn messages(
        members: u32,
        timeout: Duration,
        longest: Duration,
    ) -> BenchResult<Self> {
        Ok(Self {
            members,
            timeout,
            pending: HashMap::new(),
            copies: Tally::new(LatencyKind::MessageScheduleToOccupant, longest)?,
            expected: 0,
            replies: None,
        })
    }

    pub(crate) fn publishes(
        members: u32,
        timeout: Duration,
        longest: Duration,
    ) -> BenchResult<Self> {
        Ok(Self {
            copies: Tally::new(LatencyKind::PublishScheduleToNotification, longest)?,
            replies: Some(Tally::new(LatencyKind::PublishScheduleToReply, longest)?),
            ..Self::messages(members, timeout, longest)?
        })
    }

    pub(crate) fn members(&self) -> u32 {
        self.members
    }

    pub(crate) fn dispatched(&mut self, sequence: u64, scheduled_at: Instant) {
        self.expected += u64::from(self.members);
        self.pending.insert(
            sequence,
            Pending {
                scheduled_at,
                seen: Places::new(self.members as usize),
                missing: self.members,
                last: None,
                replied_at: None,
                refused: false,
            },
        );
    }

    pub(crate) fn deliver(
        &mut self,
        sequence: u64,
        place: u32,
        at: Instant,
    ) -> BenchResult<Delivery> {
        let Some(pending) = self.pending.get_mut(&sequence) else {
            return Ok(Delivery::Untracked);
        };
        if place >= self.members {
            return Err(failure("group_place"));
        }
        if pending.refused {
            return Ok(Delivery::Refused);
        }
        if !pending.seen.take(place as usize) {
            return Ok(Delivery::Duplicate);
        }
        pending.missing -= 1;
        pending.last = Some(pending.last.map_or(at, |last| last.max(at)));
        self.copies.count(pending.latency(at)?, self.timeout)?;
        self.progress(sequence)
    }

    /// The server accepted the operation.
    pub(crate) fn reply(&mut self, sequence: u64, at: Instant) -> BenchResult<Delivery> {
        let (Some(replies), Some(pending)) = (&mut self.replies, self.pending.get_mut(&sequence))
        else {
            return Ok(Delivery::Untracked);
        };
        if pending.refused || pending.replied_at.is_some() {
            return Ok(Delivery::Duplicate);
        }
        pending.replied_at = Some(at);
        replies.count(pending.latency(at)?, self.timeout)?;
        self.progress(sequence)
    }

    /// The server answered with an error, so no more copies are expected.
    pub(crate) fn refuse(&mut self, sequence: u64) -> Delivery {
        let Some(pending) = self.pending.get_mut(&sequence) else {
            return Delivery::Untracked;
        };
        if pending.refused || pending.replied_at.is_some() {
            return Delivery::Duplicate;
        }
        pending.refused = true;
        self.expected -= u64::from(std::mem::take(&mut pending.missing));
        Delivery::Counted
    }

    /// Whether the server replies to the sender of an operation.
    pub(crate) fn has_replies(&self) -> bool {
        self.replies.is_some()
    }

    fn progress(&mut self, sequence: u64) -> BenchResult<Delivery> {
        let Some(pending) = self.pending.get(&sequence) else {
            return Ok(Delivery::Untracked);
        };
        let (0, Some(last)) = (pending.missing, pending.last) else {
            return Ok(Delivery::Counted);
        };
        let end = match pending.replied_at {
            Some(at) if pending.latency(at)? > self.timeout => at,
            None if self.replies.is_some() => return Ok(Delivery::Counted),
            _ => last,
        };
        self.pending.remove(&sequence);
        Ok(Delivery::Complete(end))
    }

    pub(crate) fn finish(self, result: &mut MeasurementResult) {
        let missing = self
            .pending
            .values()
            .map(|pending| u64::from(pending.missing))
            .sum::<u64>();
        let counters = &mut result.counters;
        counters.deliveries_expected = self.expected;
        counters.deliveries_on_time = self.copies.on_time;
        counters.deliveries_late = self.copies.late;
        counters.deliveries_missing = missing;
        let mut balanced = self.expected == self.copies.on_time + self.copies.late + missing;
        if let Some(replies) = &self.replies {
            let count = |refused| {
                self.pending
                    .values()
                    .filter(|pending| pending.refused == refused && pending.replied_at.is_none())
                    .count() as u64
            };
            counters.replies_on_time = replies.on_time;
            counters.replies_late = replies.late;
            counters.replies_missing = count(false);
            balanced &= counters.dispatched
                == counters.replies_on_time
                    + counters.replies_late
                    + counters.replies_missing
                    + count(true);
        }
        for tally in [Some(self.copies), self.replies].into_iter().flatten() {
            result
                .latencies
                .insert(tally.kind, tally.histogram.report());
        }
        if !balanced
            && !result
                .reasons
                .iter()
                .any(|reason| reason.code == ReasonCode::AccountingError)
        {
            result.reasons.push(RunReason {
                code: ReasonCode::AccountingError,
                context: None,
            });
        }
    }
}

#[cfg(test)]
mod tests;
