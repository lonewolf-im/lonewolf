// SPDX-License-Identifier: Apache-2.0

//! Plays random orders of events for one client of a node, and compares what it gets with what a small model expects.
//!
//! - Every announced change comes, in order, to a client that asks for the node or is subscribed without a break.
//! - The last item is the newest one of the node, and the client hears of no earlier change after it.
//! - When nothing waits anymore, no older item has replaced the newest one that the client got, and the client does not
//!   keep the last one that it got if a last item came to it after that one was gone.
//! - A contact only gets what both the settings of the change and the present ones let it read. A group counts for the
//!   settings of the change only if the contact has been in it since then without a break.
//! - For the notice that items of a deleted node are gone, the settings right before the deletion count as the present
//!   ones. A group counts for them only if the contact has been in it since the deletion.
//! - A contact gets nothing from before its approval, except the last item.
//! - A client that neither asks nor is subscribed gets nothing.
//! - A client that got an item hears of its announced removal, also when the node is deleted right after.

mod events;
mod model;
mod runner;

use std::fmt::Write as _;

use proptest::prelude::*;
use proptest::sample::select;

use super::{BOB_DESK, CAROL_DESK, PHONE, TestResult};
use events::Follower::{self, Changes, Moves, Stays, Subscribes};
use model::Fault;
use runner::Pace::{self, Steps, Whole};
use runner::{Played, Round};

/// The client of the owner, one of a contact on this server, and one of a contact on another server.
const PAIRS: [(Follower, &str); 11] = [
    (Stays, PHONE),
    (Stays, CAROL_DESK),
    (Stays, BOB_DESK),
    (Subscribes, PHONE),
    (Subscribes, CAROL_DESK),
    (Subscribes, BOB_DESK),
    (Changes, PHONE),
    (Changes, CAROL_DESK),
    (Changes, BOB_DESK),
    (Moves, CAROL_DESK),
    (Moves, BOB_DESK),
];
/// For each pair.
const ROUNDS: u64 = 100;

struct Found {
    round: Round,
    /// The lines of its log that make it find the fault, with all messages that the client gets.
    shows: &'static [&'static str],
}

/// Rounds that found a fault, or would find one if the service had one rule less. To play a failed round alone, add it
/// here and run `rounds_that_found_a_fault_pass`.
const FOUND: [Found; 14] = [
    Found {
        round: round(Changes, PHONE, Whole, 33),
        shows: &[
            "effects of change 5",
            "change 6: publish 6",
            "asked for n+3",
            "[News { change: 5, kind: Deletion }]",
            r#"[News { change: 6, kind: Item { id: "6", is_last: false } }]"#,
            r#"[News { change: 6, kind: Item { id: "6", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Subscribes, PHONE, Whole, 1515),
        shows: &[
            "subscribe",
            "change 2: delete",
            "change 4: publish a",
            "subscribe",
            "[News { change: 2, kind: Deletion }]",
            r#"[News { change: 4, kind: Item { id: "a", is_last: false } }]"#,
            r#"[News { change: 4, kind: Item { id: "a", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Stays, BOB_DESK, Whole, 521),
        shows: &["change 2: delete", "[News { change: 2, kind: Deletion }]"],
    },
    Found {
        round: round(Changes, PHONE, Whole, 782),
        shows: &[
            "subscribe",
            "change 2: publish a",
            "unsubscribe",
            "effects of change 2",
            "asked for n+3",
            r#"[News { change: 2, kind: Item { id: "a", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Changes, BOB_DESK, Whole, 905),
        shows: &["asked for n+3", "leave", "change 2: publish b"],
    },
    Found {
        round: round(Subscribes, BOB_DESK, Steps, 740),
        shows: &[
            "subscribe",
            "change 5: publish a",
            "change 7: publish 7",
            "unsubscribe",
            "subscribe",
            r#"[News { change: 4, kind: Item { id: "4", is_last: false } }]"#,
            r#"[News { change: 5, kind: Item { id: "a", is_last: false } }]"#,
            r#"[News { change: 6, kind: Item { id: "a", is_last: false } }]"#,
            r#"[News { change: 7, kind: Item { id: "7", is_last: false } }]"#,
            r#"[News { change: 7, kind: Item { id: "7", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Changes, BOB_DESK, Steps, 3403),
        shows: &[
            "change 2: publish a",
            "change 3: purge",
            "subscribe",
            "leave",
            r#"[News { change: 2, kind: Item { id: "a", is_last: false } }]"#,
            "[News { change: 3, kind: Purge }]",
        ],
    },
    Found {
        round: round(Changes, CAROL_DESK, Steps, 632),
        shows: &[
            "change 4: publish b",
            "subscribe",
            "change 5: publish b",
            "unsubscribe",
            "change 6: publish b",
            "subscribe",
            r#"announce ["2"]"#,
            "leave",
            r#"[News { change: 3, kind: Item { id: "3", is_last: false } }]"#,
            r#"[News { change: 4, kind: Item { id: "b", is_last: false } }]"#,
            r#"[News { change: 5, kind: Item { id: "b", is_last: false } }]"#,
            r#"[News { change: 6, kind: Item { id: "b", is_last: false } }]"#,
            r#"[News { change: 7, kind: Item { id: "7", is_last: false } }]"#,
            r#"[News { change: 8, kind: Retraction(["7"]) }]"#,
            r#"[News { change: 9, kind: Item { id: "a", is_last: false } }]"#,
            r#"[News { change: 10, kind: Retraction(["a"]) }]"#,
        ],
    },
    Found {
        round: round(Changes, CAROL_DESK, Steps, 4628),
        shows: &[
            "change 2: purge",
            "subscribe",
            "leave",
            "[News { change: 2, kind: Purge }]",
            r#"[News { change: 3, kind: Item { id: "b", is_last: false } }]"#,
            "[News { change: 4, kind: Purge }]",
        ],
    },
    Found {
        round: round(Stays, BOB_DESK, Whole, 16035),
        shows: &[
            "change 5: Access(Nobody)",
            "change 6: publish b",
            "change 7: delete",
            "change 8: publish a",
            r#"[News { change: 8, kind: Item { id: "a", is_last: false } }]"#,
        ],
    },
    Found {
        round: round(Stays, BOB_DESK, Whole, 294),
        shows: &[
            "change 3: publish 3",
            "change 5: delete",
            "effects of change 4",
            r#"[News { change: 4, kind: Retraction(["3"]) }]"#,
            "effects of change 5",
            "[News { change: 5, kind: Deletion }]",
        ],
    },
    Found {
        round: round(Subscribes, PHONE, Whole, 50199),
        shows: &[
            "subscribe",
            "change 3: publish a",
            "effects of a subscription",
            "effects of change 3",
            r#"[News { change: 3, kind: Item { id: "a", is_last: false } }]"#,
            r#"[News { change: 3, kind: Item { id: "a", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Moves, BOB_DESK, Steps, 50110),
        shows: &[
            "effects of a subscription",
            "change 3: publish 3",
            "effects of change 3",
            r#"[News { change: 3, kind: Item { id: "3", is_last: false } }]"#,
            r#"[News { change: 3, kind: Item { id: "3", is_last: true } }]"#,
        ],
    },
    Found {
        round: round(Moves, CAROL_DESK, Steps, 43225),
        shows: &[
            r#"[News { change: 2, kind: Item { id: "2", is_last: false } }]"#,
            "change 3: delete",
            "is in the group: true",
            "change 6: publish 6",
            "subscribe",
            "is in the group: false",
            "is in the group: true",
            "[News { change: 3, kind: Deletion }]",
            r#"[News { change: 6, kind: Item { id: "6", is_last: true } }]"#,
        ],
    },
];

const fn round(follower: Follower, client: &'static str, pace: Pace, seed: u64) -> Round {
    Round {
        follower,
        client,
        pace,
        has_crowd: false,
        seed,
    }
}

/// Fails with the shortest of the rounds that have a fault.
fn check(rounds: impl IntoIterator<Item = Round>) -> TestResult {
    let mut failed: Vec<(Round, Played)> = Vec::new();
    for round in rounds {
        let played = round.play();
        if !played.faults.is_empty() {
            failed.push((round, played));
        }
    }
    let shortest = failed.iter().min_by_key(|(_, played)| played.log.len());
    if let Some((round, Played { faults, log })) = shortest {
        let mut report = format!(
            "{} rounds failed. This is the shortest. Add it to `FOUND` to play it alone.\n{round:?}\n",
            failed.len()
        );
        for Fault { kind, change } in faults {
            writeln!(report, "  fault: {kind:?} of change {change}")?;
        }
        for line in log {
            writeln!(report, "  {line}")?;
        }
        panic!("{report}");
    }
    Ok(())
}

fn fixed_rounds(pace: Pace) -> impl Iterator<Item = Round> {
    PAIRS.into_iter().flat_map(move |(follower, client)| {
        (0..ROUNDS).map(move |seed| Round {
            has_crowd: seed % 2 == 1,
            ..round(follower, client, pace, seed)
        })
    })
}

#[test]
fn a_client_hears_of_a_node_in_any_order_of_events() -> TestResult {
    check(fixed_rounds(Whole))
}

#[test]
fn a_client_hears_of_a_node_while_pieces_of_work_take_turns() -> TestResult {
    check(fixed_rounds(Steps))
}

#[test]
fn rounds_that_found_a_fault_pass() -> TestResult {
    check(FOUND.map(|found| found.round))?;
    for Found { round, shows } in FOUND {
        let log = round.play().log;
        let mut shown = log.clone();
        shown.retain(|line| line.starts_with('[') || shows.contains(&line.as_str()));
        assert_eq!(shown, shows, "{round:?} is another round now: {log:#?}");
    }
    Ok(())
}

#[test]
#[ignore = "runs in the XMPP property workflow"]
fn property_a_client_hears_of_a_node_in_any_order_of_events() {
    let parts = (
        select(&PAIRS),
        select(&[Whole, Steps]),
        any::<bool>(),
        any::<u64>(),
    );
    let rounds = parts.prop_map(|((follower, client), pace, has_crowd, seed)| Round {
        has_crowd,
        ..round(follower, client, pace, seed)
    });
    proptest!(|(round in rounds.no_shrink())| {
        check([round]).expect("play the round");
    });
}
