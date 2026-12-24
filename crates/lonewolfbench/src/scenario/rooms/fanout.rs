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
    /// Other occupants still miss their copy.
    Counted,
    /// Every occupant has its copy. Holds the time of the last one.
    Complete(Instant),
    /// This occupant already had its copy.
    Duplicate,
    /// The message is complete already or was never sent. The ledger knows which.
    Untracked,
}

/// Counts the copies of each room message until every occupant has one.
pub(crate) struct Fanout {
    occupants: u32,
    timeout: Duration,
    pending: HashMap<u64, Pending>,
    histogram: LatencyHistogram,
    expected: u64,
    on_time: u64,
    late: u64,
}

struct Pending {
    scheduled_at: Instant,
    /// One bit for each place.
    seen: Box<[u64]>,
    missing: u32,
    last: Option<Instant>,
}

impl Fanout {
    pub(crate) fn new(occupants: u32, timeout: Duration, longest: Duration) -> BenchResult<Self> {
        Ok(Self {
            occupants,
            timeout,
            pending: HashMap::new(),
            histogram: LatencyHistogram::new(longest)?,
            expected: 0,
            on_time: 0,
            late: 0,
        })
    }

    pub(crate) fn occupants(&self) -> u32 {
        self.occupants
    }

    pub(crate) fn dispatched(&mut self, sequence: u64, scheduled_at: Instant) {
        self.expected += u64::from(self.occupants);
        self.pending.insert(
            sequence,
            Pending {
                scheduled_at,
                seen: vec![0; self.occupants.div_ceil(u64::BITS) as usize].into_boxed_slice(),
                missing: self.occupants,
                last: None,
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
        if place >= self.occupants {
            return Err(failure("room_place"));
        }
        let bit = 1 << (place % u64::BITS);
        let seen = &mut pending.seen[(place / u64::BITS) as usize];
        if *seen & bit != 0 {
            return Ok(Delivery::Duplicate);
        }
        *seen |= bit;
        pending.missing -= 1;
        let last = pending.last.map_or(at, |last| last.max(at));
        pending.last = Some(last);
        let latency = at
            .checked_duration_since(pending.scheduled_at)
            .ok_or_else(|| failure("negative_delivery_latency"))?;
        let complete = pending.missing == 0;
        if latency <= self.timeout {
            self.histogram.record(latency)?;
            self.on_time += 1;
        } else {
            self.late += 1;
        }
        if complete {
            self.pending.remove(&sequence);
            Ok(Delivery::Complete(last))
        } else {
            Ok(Delivery::Counted)
        }
    }

    pub(crate) fn finish(self, result: &mut MeasurementResult) {
        let missing = self
            .pending
            .values()
            .map(|pending| u64::from(pending.missing))
            .sum::<u64>();
        let counters = &mut result.counters;
        counters.deliveries_expected = self.expected;
        counters.deliveries_on_time = self.on_time;
        counters.deliveries_late = self.late;
        counters.deliveries_missing = missing;
        result.latencies.insert(
            LatencyKind::MessageScheduleToOccupant,
            self.histogram.report(),
        );
        if self.expected != self.on_time + self.late + missing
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
