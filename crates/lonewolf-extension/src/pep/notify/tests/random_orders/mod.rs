// SPDX-License-Identifier: Apache-2.0

//! Plays random orders of events for one client of a node, and compares what it gets with what a small model expects.
//!
//! - Every announced change comes, in order, to a client that asks for the node or is subscribed without a break.
//! - When nothing waits anymore, no older item has replaced the newest announced one that the client got.
//! - A contact only gets what both the settings of the change and those of now let it read. For the notice that items of a
//!   deleted node are gone, the settings right before the deletion count as those of now.
//! - A contact gets nothing from before its approval, except the last item.
//! - A client that neither asks nor is subscribed gets nothing. Only a change that waited when it stopped asking still
//!   comes.
//! - A client that got an item hears of its announced removal, also when the node is deleted right after.

mod events;
mod model;
mod runner;

use std::fmt::Write as _;

use proptest::prelude::*;
use proptest::sample::select;

use super::{BOB_DESK, CAROL_DESK, PHONE, TestResult};
use events::Follower::{self, Changes, Stays, Subscribes};
use model::{Circumstance, Fault};
use runner::Pace::{self, Steps, Whole};
use runner::{Played, Round};

const FOLLOWERS: [Follower; 3] = [Stays, Subscribes, Changes];
/// One of the owner, one of a contact on this server, and one of a contact on another server.
const CLIENTS: [&str; 3] = [PHONE, CAROL_DESK, BOB_DESK];
/// For each follower and each client.
const ROUNDS: u64 = 100;

/// A fault that the service still has.
struct Known {
    circumstance: Circumstance,
    reason: &'static str,
    example: Round,
}

const KNOWN: [Known; 5] = [
    Known {
        circumstance: Circumstance::Overtaken,
        reason: "after a last item, the changes that it already shows are left out if they still wait",
        example: round(Subscribes, PHONE, Whole, 113_398),
    },
    Known {
        circumstance: Circumstance::HeardOtherwise,
        reason: "a change that waits is lost when the client begins to hear of the node in another way",
        example: round(Changes, PHONE, Whole, 112_559),
    },
    Known {
        circumstance: Circumstance::RemovedBefore,
        reason: "an item that waits comes to a client that asks again, but the notice of its removal does not",
        example: round(Changes, PHONE, Whole, 110_317),
    },
    Known {
        circumstance: Circumstance::AfterLastItem,
        reason: "a change that waits comes after a newer last item to a client that asks again or just subscribed",
        example: round(Changes, PHONE, Whole, 107_820),
    },
    Known {
        circumstance: Circumstance::WithItemOfDeletedNode,
        reason: "with the item of a deleted node, the notice of the items that it displaced is left out",
        example: round(Stays, BOB_DESK, Whole, 101_558),
    },
];

struct Found {
    round: Round,
    /// The lines of its log that make it find the fault, with all messages that the client gets.
    shows: &'static [&'static str],
}

/// Rounds that found a fault, or would find one if the service had one rule less. To play a failed round alone, add it
/// here and run `rounds_that_found_a_fault_pass`.
const FOUND: [Found; 6] = [
    Found {
        round: round(Changes, PHONE, Whole, 33),
        shows: &[
            "effects of change 5",
            "change 6: publish 6",
            "asked for n+3",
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
            r#"[News { change: 6, kind: Item { id: "a", is_last: true } }]"#,
            "change 7: publish 7",
            "unsubscribe",
            "subscribe",
            r#"[News { change: 7, kind: Item { id: "7", is_last: true } }]"#,
        ],
    },
];

const fn round(follower: Follower, client: &'static str, pace: Pace, seed: u64) -> Round {
    Round {
        follower,
        client,
        pace,
        seed,
    }
}

fn is_known(fault: &Fault) -> bool {
    let mut known = KNOWN.iter();
    known.any(|known| fault.circumstances.contains(&known.circumstance))
}

/// Fails with the shortest of the rounds that have a fault that is not known.
fn check(rounds: impl IntoIterator<Item = Round>) -> TestResult {
    let mut failed: Vec<(Round, Played)> = Vec::new();
    for round in rounds {
        let mut played = round.play();
        played.faults.retain(|fault| !is_known(fault));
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
        for Fault { kind, change, .. } in faults {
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
    let pairs = FOLLOWERS.map(|follower| CLIENTS.map(|client| (follower, client)));
    let pairs = pairs.into_iter().flatten();
    pairs.flat_map(move |(follower, client)| {
        (0..ROUNDS).map(move |seed| round(follower, client, pace, seed))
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
fn known_faults_still_happen() {
    for Known {
        circumstance,
        reason,
        example,
    } in KNOWN
    {
        let faults = example.play().faults;
        let mut faults = faults.iter();
        assert!(
            faults.any(|fault| fault.circumstances.contains(&circumstance)),
            "{example:?} does not show anymore that {reason}"
        );
    }
}

#[test]
#[ignore = "runs in the XMPP property workflow"]
fn property_a_client_hears_of_a_node_in_any_order_of_events() {
    let parts = (
        select(&FOLLOWERS),
        select(&CLIENTS),
        select(&[Whole, Steps]),
        any::<u64>(),
    );
    let rounds =
        parts.prop_map(|(follower, client, pace, seed)| round(follower, client, pace, seed));
    proptest!(|(round in rounds.no_shrink())| {
        check([round]).expect("play the round");
    });
}
