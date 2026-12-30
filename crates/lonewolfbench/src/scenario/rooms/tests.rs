// SPDX-License-Identifier: Apache-2.0

use super::{super::setup::Setup, *};
use crate::{
    client::{ReceivedEvent, ReceivedKind, TrafficPhase},
    measurement::{Ledger, LedgerContext, LedgerTopology, RouteIdentity},
    run::{events::RunEvent, tests::context},
};
use std::{collections::VecDeque, time::Duration};
use tokio::time::Instant;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const RUN_ID: &str = "07070707070707070707070707070707";
const TIMEOUT: Duration = Duration::from_millis(20);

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
            topology: LedgerTopology::Groups {
                groups: NonZeroU32::new(2).ok_or("rooms")?,
                members: NonZeroU32::new(3).ok_or("occupants")?,
            },
        },
    )?;
    for (sequence, (group, sender_index)) in
        [(0, 0), (1, 3), (0, 1), (1, 4), (0, 2), (1, 5), (0, 0)]
            .into_iter()
            .enumerate()
    {
        assert_eq!(
            ledger.expected_route(sequence as u64)?,
            RouteIdentity::Group {
                group,
                sender_index
            }
        );
    }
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
