// SPDX-License-Identifier: Apache-2.0

use super::{fanout::Delivery, *};
use crate::{
    client::{ReceivedEvent, ReceivedKind},
    measurement::{Ledger, LedgerContext, RouteIdentity},
    report::{CounterReport, LatencyKind},
    run::{events::RunEvent, tests::context},
};
use std::collections::{BTreeMap, VecDeque};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const RUN_ID: &str = "07070707070707070707070707070707";
const TIMEOUT: Duration = Duration::from_millis(20);

fn fanout(occupants: u32) -> BenchResult<Fanout> {
    Fanout::new(occupants, TIMEOUT, TIMEOUT * 2)
}

fn finished(fanout: Fanout) -> MeasurementResult {
    let mut result = MeasurementResult {
        counters: CounterReport::default(),
        latencies: BTreeMap::new(),
        reasons: Vec::new(),
    };
    fanout.finish(&mut result);
    result
}

fn deliveries(result: &MeasurementResult) -> (u64, u64, u64, u64) {
    let c = &result.counters;
    (
        c.deliveries_expected,
        c.deliveries_on_time,
        c.deliveries_late,
        c.deliveries_missing,
    )
}

fn samples(result: &MeasurementResult) -> u64 {
    result.latencies[&LatencyKind::MessageScheduleToOccupant].count
}

#[test]
fn accounts_fill_rooms_in_order_and_messages_rotate_rooms_then_senders() -> TestResult {
    let layout = RoomLayout::new(2, 3, RUN_ID, "localhost");
    let places: Vec<_> = (0..6)
        .map(|account| (layout.room_of(account), layout.place_of(account)))
        .collect();
    assert_eq!(places, [(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2)]);
    assert_eq!(layout.account(1, 2), 5);
    assert_eq!(
        layout.room_jid(1),
        format!("bench-{RUN_ID}-1@conference.localhost")
    );
    assert_eq!(RoomLayout::nickname(17), "o17");

    let start = Instant::now();
    let ledger = Ledger::new(
        7,
        8,
        TIMEOUT,
        LedgerContext {
            run_nonce: [7; 16],
            phase: TrafficPhase::Measurement,
            start,
            end: start + TIMEOUT,
            shutdown_timeout: TIMEOUT,
            topology: LedgerTopology::Rooms {
                rooms: NonZeroU32::new(2).ok_or("rooms")?,
                occupants: NonZeroU32::new(3).ok_or("occupants")?,
            },
        },
    )?;
    for (sequence, (room, sender_index)) in [(0, 0), (1, 3), (0, 1), (1, 4), (0, 2), (1, 5), (0, 0)]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            ledger.expected_route(sequence as u64)?,
            RouteIdentity::Room { room, sender_index }
        );
    }
    Ok(())
}

#[test]
fn a_message_completes_at_its_latest_copy_in_any_consumption_order() -> TestResult {
    let start = Instant::now();
    let at = |ms| start + Duration::from_millis(ms);
    let mut fanout = fanout(3)?;
    fanout.dispatched(0, start);
    assert_eq!(fanout.deliver(0, 2, at(9))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 0, at(4))?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 1, at(5))?, Delivery::Complete(at(9)));
    assert_eq!(fanout.deliver(0, 1, at(10))?, Delivery::Untracked);
    assert_eq!(fanout.deliver(1, 0, at(10))?, Delivery::Untracked);
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 3, 0, 0));
    assert_eq!(samples(&result), 3);
    assert!(result.reasons.is_empty());
    Ok(())
}

#[test]
fn duplicate_late_and_missing_copies_are_counted_apart() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(3)?;
    fanout.dispatched(0, start);
    assert_eq!(fanout.deliver(0, 0, start + TIMEOUT)?, Delivery::Counted);
    assert_eq!(fanout.deliver(0, 0, start + TIMEOUT)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 1, start)?, Delivery::Counted);
    assert!(fanout.deliver(0, 3, start).is_err());
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 2, 0, 1));
    assert_eq!(samples(&result), 2);
    assert!(result.reasons.is_empty());

    let mut fanout = self::fanout(3)?;
    fanout.dispatched(0, start);
    fanout.deliver(0, 0, start)?;
    fanout.deliver(0, 1, start + TIMEOUT + Duration::from_nanos(1))?;
    let result = finished(fanout);
    assert_eq!(deliveries(&result), (3, 1, 1, 1));
    assert_eq!(samples(&result), 1);
    Ok(())
}

#[test]
fn copies_before_their_schedule_are_refused() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(2)?;
    fanout.dispatched(0, start + TIMEOUT);
    assert!(fanout.deliver(0, 0, start).is_err());
    Ok(())
}

#[test]
fn rooms_larger_than_one_word_track_every_place() -> TestResult {
    let start = Instant::now();
    let mut fanout = fanout(65)?;
    fanout.dispatched(0, start);
    for place in 0..64 {
        assert_eq!(fanout.deliver(0, place, start)?, Delivery::Counted);
    }
    assert_eq!(fanout.deliver(0, 0, start)?, Delivery::Duplicate);
    assert_eq!(fanout.deliver(0, 64, start)?, Delivery::Complete(start));
    assert_eq!(deliveries(&finished(fanout)), (65, 65, 0, 0));
    Ok(())
}

fn received(index: u32, kind: ReceivedKind) -> RunEvent {
    RunEvent::Received {
        index,
        event: ReceivedEvent {
            at: Instant::now(),
            kind,
        },
    }
}

fn joined(index: u32, created: bool) -> RunEvent {
    received(index, ReceivedKind::RoomJoined { created })
}

fn configured(index: u32) -> RunEvent {
    received(index, ReceivedKind::RoomConfigured)
}

#[test]
fn owners_open_their_rooms_before_others_join_with_bounded_joins_in_flight() -> TestResult {
    for occupants in [2, 17, 40] {
        let layout = Arc::new(RoomLayout::new(2, occupants, RUN_ID, "localhost"));
        let mut setup = RoomSetup::new(layout.clone());
        let mut actions = Vec::new();
        setup.begin(&mut actions);
        assert_eq!(actions, [(0, Action::Join), (occupants, Action::Join)]);
        let mut pending: VecDeque<_> = actions.drain(..).collect();
        let (mut open, mut joins, mut peak) = ([false; 2], 0, 0);
        while let Some((account, action)) = pending.pop_front() {
            assert!(!setup.is_done());
            let room = layout.room_of(account) as usize;
            let owner = layout.place_of(account) == 0;
            let event = match action {
                Action::Join => {
                    assert_eq!(open[room], !owner);
                    joins += 1;
                    joined(account, owner)
                }
                Action::Configure => {
                    assert!(owner);
                    open[room] = true;
                    configured(account)
                }
            };
            setup.observe(&event, &mut actions)?;
            pending.extend(actions.drain(..));
            let in_flight = pending
                .iter()
                .filter(|(account, _)| layout.room_of(*account) == 0)
                .count();
            peak = peak.max(in_flight);
        }
        assert!(setup.is_done());
        assert_eq!(joins, occupants * 2);
        assert_eq!(peak, (occupants - 1).min(16) as usize);
    }
    Ok(())
}

#[test]
fn every_setup_failure_has_its_own_context() -> TestResult {
    let layout = Arc::new(RoomLayout::new(1, 3, RUN_ID, "localhost"));
    let filling = [joined(0, true), configured(0)];
    for (prepare, event, context) in [
        (&filling[..0], joined(0, false), "room_exists"),
        (&filling[..], joined(1, true), "room_recreated"),
        (
            &filling[..0],
            received(
                0,
                ReceivedKind::StanzaError {
                    correlation: None,
                    condition: "forbidden",
                },
            ),
            "room_setup_refused",
        ),
        (
            &filling[..],
            RunEvent::ConnectionClosed {
                index: 1,
                at: Instant::now(),
            },
            "room_setup_disconnected",
        ),
        (
            &filling[..],
            received(1, ReceivedKind::StreamError),
            "room_setup_disconnected",
        ),
        (
            &filling[..],
            received(1, ReceivedKind::Unexpected),
            "room_setup_unexpected",
        ),
        (
            &filling[..],
            RunEvent::Invalid {
                index: 1,
                at: Instant::now(),
            },
            "room_setup_unexpected",
        ),
        (&filling[..0], joined(1, false), "room_setup_unexpected"),
        (&filling[..0], configured(0), "room_setup_unexpected"),
        (&filling[..1], joined(0, true), "room_setup_unexpected"),
        (&filling[..1], configured(1), "room_setup_unexpected"),
        (&filling[..], joined(0, false), "room_setup_unexpected"),
        (&filling[..], configured(0), "room_setup_unexpected"),
    ] {
        let mut setup = RoomSetup::new(layout.clone());
        let mut actions = Vec::new();
        setup.begin(&mut actions);
        for event in prepare {
            setup.observe(event, &mut actions)?;
        }
        let failure = setup.observe(&event, &mut actions).err();
        assert_eq!(failure.map(|error| error.context()), Some(context));
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_room_that_never_answers_fails_at_the_setup_deadline() -> TestResult {
    let (mut context, _signal) = context(2)?;
    for _ in 0..2 {
        context.connections.simulated_messages();
    }
    let layout = Arc::new(RoomLayout::new(1, 2, RUN_ID, "localhost"));
    let failure = fill(&mut context, layout, false).await.err();
    assert_eq!(
        failure.map(|error| error.context()),
        Some("room_setup_deadline")
    );
    Ok(())
}
