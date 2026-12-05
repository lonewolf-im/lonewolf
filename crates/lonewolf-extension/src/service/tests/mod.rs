// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::stanza::RoutedStanza;
use parking_lot::Mutex as PlMutex;

use super::{FanOut, LaneId, Outgoing, Reservation, ServiceOutbound, StanzaSource};
use crate::delivery::{DeliveryError, DeliveryFuture, HostLookup};

type TestResult = Result<(), Box<dyn Error>>;

pub(crate) struct Submission {
    pub(crate) weight: Option<u32>,
    pub(crate) source: Box<dyn StanzaSource<GlobalChunkAllocator>>,
    _hold: Option<Reservation>,
}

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
    release: Arc<dyn Fn(LaneId, u32) + Send + Sync>,
    current: AtomicU16,
    submissions: PlMutex<Vec<Vec<Submission>>>,
}

impl RecordingFanOut {
    pub(crate) fn new(lanes: usize, limit: u32) -> Self {
        let budget = Arc::new(Budget {
            limit,
            used: PlMutex::new(vec![0; lanes]),
        });
        let release_budget = Arc::clone(&budget);
        Self {
            budget,
            release: Arc::new(move |lane, weight| release_budget.release(lane, weight)),
            current: AtomicU16::new(0),
            submissions: PlMutex::new((0..lanes).map(|_| Vec::new()).collect()),
        }
    }

    pub(crate) fn set_current(&self, lane: LaneId) {
        self.current.store(lane.get(), Ordering::Relaxed);
    }

    /// Removes the submissions recorded on `lane` in order. Dropping them releases their weight.
    pub(crate) fn take_submissions(&self, lane: LaneId) -> Vec<Submission> {
        std::mem::take(&mut self.submissions.lock()[lane.get() as usize])
    }
}

impl FanOut<GlobalChunkAllocator> for RecordingFanOut {
    fn lanes(&self) -> usize {
        self.budget.used.lock().len()
    }

    fn current(&self) -> LaneId {
        LaneId::new(self.current.load(Ordering::Relaxed))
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

        Some(Reservation::new(&held, Arc::clone(&self.release)))
    }

    fn submit(
        &self,
        reservation: &mut Reservation,
        lane: LaneId,
        weight: u32,
        source: Box<dyn StanzaSource<GlobalChunkAllocator>>,
    ) {
        let Some(hold) = reservation.split(lane, weight) else {
            panic!("submitted weight exceeds the reservation");
        };
        self.submissions.lock()[lane.get() as usize].push(Submission {
            weight: Some(weight),
            source,
            _hold: Some(hold),
        });
    }

    fn submit_unmetered(&self, lane: LaneId, source: Box<dyn StanzaSource<GlobalChunkAllocator>>) {
        self.submissions.lock()[lane.get() as usize].push(Submission {
            weight: None,
            source,
            _hold: None,
        });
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
    assert!(fan_out.reserve(&[]).is_some());
}

#[test]
fn submissions_are_recorded_per_lane_in_order() -> TestResult {
    let (first, second) = (LaneId::new(0), LaneId::new(1));
    let fan_out = RecordingFanOut::new(2, 8);
    fan_out.set_current(second);
    assert_eq!(fan_out.current(), second);
    let mut reservation = fan_out
        .reserve(&[(first, 4), (second, 4)])
        .ok_or("reservation refused")?;

    fan_out.submit(&mut reservation, first, 1, Box::new(NoStanzas));
    fan_out.submit(&mut reservation, second, 3, Box::new(NoStanzas));
    fan_out.submit(&mut reservation, first, 2, Box::new(NoStanzas));
    fan_out.submit_unmetered(first, Box::new(NoStanzas));

    let mut first_submissions = fan_out.take_submissions(first);
    assert!(
        first_submissions
            .iter_mut()
            .all(|submission| submission.source.next().is_none())
    );
    let first_weights: Vec<Option<u32>> = first_submissions
        .iter()
        .map(|submission| submission.weight)
        .collect();
    let second_weights: Vec<Option<u32>> = fan_out
        .take_submissions(second)
        .iter()
        .map(|submission| submission.weight)
        .collect();
    assert_eq!(first_weights, [Some(1), Some(2), None]);
    assert_eq!(second_weights, [Some(3)]);
    Ok(())
}

#[test]
fn split_refuses_unheld_or_excess_weight_without_changing_the_reservation() -> TestResult {
    let (first, second) = (LaneId::new(0), LaneId::new(1));
    let fan_out = RecordingFanOut::new(2, 4);
    let mut reservation = fan_out
        .reserve(&[(first, 4)])
        .ok_or("reservation refused")?;

    assert!(reservation.split(second, 1).is_none());
    assert!(reservation.split(first, 5).is_none());
    let part = reservation.split(first, 4);
    assert!(part.is_some(), "refused splits changed the reservation");
    drop(reservation);
    drop(part);

    assert!(
        fan_out.reserve(&[(first, 4)]).is_some(),
        "dropped weight is available again"
    );
    Ok(())
}

#[test]
fn reservation_is_send() {
    fn assert_send<T: Send>() {}
    assert_send::<Reservation>();
}

struct MinimalOutbound;

impl HostLookup for MinimalOutbound {
    fn is_local_host(&self, _domain: &str) -> bool {
        false
    }
}

impl ServiceOutbound<GlobalChunkAllocator> for MinimalOutbound {
    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    }

    fn route<'a>(&'a self, _stanza: RoutedStanza<GlobalChunkAllocator>) -> DeliveryFuture<'a> {
        Box::pin(async { Err(DeliveryError) })
    }
}

#[test]
fn sender_defaults_to_none() {
    assert!(MinimalOutbound.sender().is_none());
}
