// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use parking_lot::Mutex as PlMutex;

use super::{FanOut, LaneId, Outgoing, Reservation, StanzaSource};
use crate::delivery::DeliveryError;

type TestResult = Result<(), Box<dyn Error>>;

type Submitted = (u32, Box<dyn StanzaSource<GlobalChunkAllocator>>);

struct Budget {
    limit: u32,
    used: PlMutex<Vec<u32>>,
}

impl Budget {
    fn release(&self, lane: LaneId, weight: u32) {
        self.used.lock()[lane.get() as usize] -= weight;
    }
}

pub(crate) struct RecordingFanOut {
    budget: Arc<Budget>,
    submissions: PlMutex<Vec<Vec<Submitted>>>,
}

impl RecordingFanOut {
    pub(crate) fn new(lanes: usize, limit: u32) -> Self {
        Self {
            budget: Arc::new(Budget {
                limit,
                used: PlMutex::new(vec![0; lanes]),
            }),
            submissions: PlMutex::new((0..lanes).map(|_| Vec::new()).collect()),
        }
    }

    /// Removes the submissions recorded on `lane` in submission order and releases their weight.
    pub(crate) fn take_submissions(&self, lane: LaneId) -> Vec<Submitted> {
        let submissions = std::mem::take(&mut self.submissions.lock()[lane.get() as usize]);
        for (weight, _) in &submissions {
            self.budget.release(lane, *weight);
        }
        submissions
    }
}

impl FanOut<GlobalChunkAllocator> for RecordingFanOut {
    fn lanes(&self) -> usize {
        self.budget.used.lock().len()
    }

    fn current(&self) -> LaneId {
        LaneId::new(0)
    }

    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    }

    fn reserve(&self, lanes: &[(LaneId, u32)]) -> Option<Reservation> {
        let mut held: Vec<(LaneId, u32)> = Vec::with_capacity(lanes.len());
        for &(lane, weight) in lanes {
            match held.iter_mut().find(|(held_lane, _)| *held_lane == lane) {
                Some((_, total)) => *total = total.saturating_add(weight),
                None => held.push((lane, weight)),
            }
        }

        let mut used = self.budget.used.lock();
        let fits = held.iter().all(|&(lane, weight)| {
            used.get(lane.get() as usize)
                .and_then(|count| count.checked_add(weight))
                .is_some_and(|total| total <= self.budget.limit)
        });
        if !fits {
            return None;
        }
        for &(lane, weight) in &held {
            used[lane.get() as usize] += weight;
        }
        drop(used);

        let budget = Arc::clone(&self.budget);
        Some(Reservation::new(
            held,
            Box::new(move |lane, weight| budget.release(lane, weight)),
        ))
    }

    fn submit(
        &self,
        reservation: &mut Reservation,
        lane: LaneId,
        weight: u32,
        source: Box<dyn StanzaSource<GlobalChunkAllocator>>,
    ) {
        assert!(
            reservation.take(lane, weight),
            "submitted weight exceeds the reservation"
        );
        self.submissions.lock()[lane.get() as usize].push((weight, source));
    }

    fn submit_unmetered(&self, lane: LaneId, source: Box<dyn StanzaSource<GlobalChunkAllocator>>) {
        self.submissions.lock()[lane.get() as usize].push((0, source));
    }
}

struct NoStanzas;

impl StanzaSource<GlobalChunkAllocator> for NoStanzas {
    fn next(&mut self) -> Option<Result<Outgoing<GlobalChunkAllocator>, DeliveryError>> {
        None
    }
}

#[test]
fn reservation_returns_unused_weight_on_drop() -> TestResult {
    let lane = LaneId::new(0);
    let fan_out = RecordingFanOut::new(1, 4);
    let mut reservation = fan_out.reserve(&[(lane, 4)]).ok_or("reservation refused")?;
    fan_out.submit(&mut reservation, lane, 1, Box::new(NoStanzas));
    drop(reservation);

    assert!(
        fan_out.reserve(&[(lane, 4)]).is_none(),
        "submitted weight stays reserved"
    );
    assert!(
        fan_out.reserve(&[(lane, 3)]).is_some(),
        "unused weight returns on drop"
    );
    fan_out.take_submissions(lane);
    assert!(
        fan_out.reserve(&[(lane, 4)]).is_some(),
        "released submission weight is available again"
    );
    Ok(())
}

#[test]
fn reserve_is_all_or_nothing() {
    let (first, second) = (LaneId::new(0), LaneId::new(1));
    let fan_out = RecordingFanOut::new(2, 4);

    assert!(fan_out.reserve(&[(first, 2), (second, 5)]).is_none());
    assert!(fan_out.reserve(&[(first, 3), (first, 2)]).is_none());
    assert!(
        fan_out
            .reserve(&[(first, 1), (LaneId::new(2), 1)])
            .is_none()
    );
    assert!(
        fan_out.reserve(&[(first, 4), (second, 4)]).is_some(),
        "refused reservations left weight behind"
    );
}

#[test]
fn submissions_are_recorded_per_lane_in_order() -> TestResult {
    let (first, second) = (LaneId::new(0), LaneId::new(1));
    let fan_out = RecordingFanOut::new(2, 8);
    let mut reservation = fan_out
        .reserve(&[(first, 4), (second, 4)])
        .ok_or("reservation refused")?;

    fan_out.submit(&mut reservation, first, 1, Box::new(NoStanzas));
    fan_out.submit(&mut reservation, second, 3, Box::new(NoStanzas));
    fan_out.submit(&mut reservation, first, 2, Box::new(NoStanzas));
    fan_out.submit_unmetered(first, Box::new(NoStanzas));

    let first_weights: Vec<u32> = fan_out
        .take_submissions(first)
        .into_iter()
        .map(|(weight, _)| weight)
        .collect();
    let second_weights: Vec<u32> = fan_out
        .take_submissions(second)
        .into_iter()
        .map(|(weight, _)| weight)
        .collect();
    assert_eq!(first_weights, [1, 2, 0]);
    assert_eq!(second_weights, [3]);
    Ok(())
}
