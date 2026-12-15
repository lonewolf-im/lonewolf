// SPDX-License-Identifier: Apache-2.0

use super::affiliations::{affiliate, ban, forgotten, set};
use super::members_only::members_only;
use super::{
    ALICE, ALICE_PHONE, BOB, CAROL, Ended, HAG, ROOM, Rig, WITCH, World, bounced, destroy, join,
    join_from, join_giving, joined, leave, persistence, protect, roles, submit, undeliverable,
    unlock,
};
use crate::muc::metrics::{DepartureReason, JoinOutcome, MucMetrics, RefusalReason};
use crate::muc::room::Affiliation;

const DAVE: &str = "dave@localhost/desk";
const ERIN: &str = "erin@localhost/desk";
const FRANK: &str = "frank@localhost/desk";
const GINA: &str = "gina@localhost/desk";
const TREASON: &str = "Treason";

fn joins(metrics: &MucMetrics) -> Vec<(JoinOutcome, u64)> {
    JoinOutcome::ALL
        .into_iter()
        .map(|outcome| (outcome, metrics.joins(outcome)))
        .filter(|(_, count)| *count != 0)
        .collect()
}

fn departures(metrics: &MucMetrics) -> Vec<(DepartureReason, u64)> {
    DepartureReason::ALL
        .into_iter()
        .map(|reason| (reason, metrics.departures(reason)))
        .filter(|(_, count)| *count != 0)
        .collect()
}

fn gauges(metrics: &MucMetrics) -> (u64, u64) {
    (metrics.rooms(), metrics.occupants())
}

#[test]
fn each_refused_new_join_counts_its_outcome() {
    let mut rig = Rig::with(2);
    rig.apply(join(ALICE, "alice"));
    rig.apply(join(BOB, "bob"));
    rig.apply(submit(ALICE, protect("cauldron")));
    rig.apply(set(ALICE, vec![ban("carol@localhost", TREASON)]));
    rig.apply(join_giving(CAROL, "carol", "cauldron"));
    rig.apply(join(BOB, "bob"));
    rig.apply(join_giving(BOB, "alice", "cauldron"));
    rig.apply(join_giving(BOB, "bob", "cauldron"));
    rig.apply(join_giving(DAVE, "dave", "cauldron"));
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(join_giving(DAVE, "dave", "cauldron"));

    assert_eq!(
        joins(&rig.metrics),
        [
            (JoinOutcome::Admitted, 2),
            (JoinOutcome::Banned, 1),
            (JoinOutcome::MembersOnly, 1),
            (JoinOutcome::Password, 1),
            (JoinOutcome::NicknameConflict, 1),
            (JoinOutcome::RoomFull, 1),
            (JoinOutcome::Locked, 1),
        ]
    );
}

#[test]
fn a_join_past_the_visit_cap_counts_visit_limit() {
    let mut rig = Rig::with_visitors(256, 1, 1);
    rig.apply(join(ALICE, "alice"));

    rig.apply(join(ALICE_PHONE, "phone"));

    assert_eq!(
        joins(&rig.metrics),
        [(JoinOutcome::Admitted, 1), (JoinOutcome::VisitLimit, 1)]
    );
    assert_eq!(rig.metrics.occupants(), 1);
}

#[test]
fn a_resync_or_a_nickname_change_is_not_a_join() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));

    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB, "robert"));
    rig.apply(join(BOB, "alice"));

    assert_eq!(joins(&rig.metrics), [(JoinOutcome::Admitted, 2)]);
    assert_eq!(rig.metrics.occupants(), 2);
}

#[test]
fn each_ended_visit_counts_its_reason_and_leaves_the_occupant_gauge() {
    let mut rig = Rig::new();
    rig.open_room();
    let mut visits = Vec::new();
    for (real, nick) in [
        (BOB, "bob"),
        (CAROL, "carol"),
        (DAVE, "dave"),
        (ERIN, "erin"),
        (FRANK, "frank"),
        (GINA, "gina"),
    ] {
        let outcome = rig.apply(join(real, nick));
        visits.push(joined(&outcome.output).0.visit);
    }
    rig.apply(affiliate(
        ALICE,
        "frank@localhost",
        Some(Affiliation::Member),
    ));
    rig.apply(affiliate(
        ALICE,
        "gina@localhost",
        Some(Affiliation::Member),
    ));
    assert_eq!(rig.metrics.occupants(), 7);

    rig.apply(leave(BOB));
    rig.apply(undeliverable(CAROL, visits[1]));
    rig.apply(join(CAROL, "carol"));
    rig.apply(bounced(CAROL));
    rig.apply(roles(ALICE, &[("dave", None)]));
    rig.apply(set(ALICE, vec![ban("erin@localhost", TREASON)]));
    rig.apply(join(BOB, "bob"));
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(affiliate(ALICE, "frank@localhost", None));
    forgotten(&mut rig, &["gina@localhost"]);
    assert_eq!(rig.metrics.occupants(), 1);

    rig.apply(destroy(ALICE, None, None));

    assert_eq!(
        departures(&rig.metrics),
        [
            (DepartureReason::Left, 1),
            (DepartureReason::Kicked, 1),
            (DepartureReason::Banned, 1),
            (DepartureReason::Unaffiliated, 2),
            (DepartureReason::MembersOnly, 1),
            (DepartureReason::Destroyed, 1),
            (DepartureReason::Undeliverable, 1),
            (DepartureReason::ErrorReply, 1),
        ]
    );
    assert_eq!(rig.metrics.occupants(), 0);
}

#[test]
fn a_temporary_room_counts_until_its_last_visit_ends() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    assert_eq!(gauges(&world.metrics), (1, 2));

    world.send(leave(BOB)).unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();

    assert_eq!(gauges(&world.metrics), (0, 0));
    assert_eq!(departures(&world.metrics), [(DepartureReason::Left, 2)]);
}

#[test]
fn a_dormant_room_counts_until_the_operator_ends_it() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(gauges(&world.metrics), (1, 0));

    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    assert_eq!(gauges(&world.metrics), (1, 1));
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert!(world.registry.is_dormant(ROOM));

    assert!(matches!(world.registry.end(ROOM, None), Ended::Removed));
    assert_eq!(gauges(&world.metrics), (0, 0));
}

#[test]
fn a_destroyed_room_ends_every_visit() {
    let world = World::new(8, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();

    world.send(destroy(ALICE, None, None)).unwrap();
    world.step();

    assert_eq!(gauges(&world.metrics), (0, 0));
    assert_eq!(
        departures(&world.metrics),
        [(DepartureReason::Destroyed, 3)]
    );
}

#[test]
fn deleting_the_owner_ends_its_running_and_dormant_rooms() {
    let world = World::new(32, 8);
    world.send_to("running", join(ALICE, "alice")).unwrap();
    world.send_to("running", unlock(ALICE)).unwrap();
    world.send_to("running", join(BOB, "bob")).unwrap();
    world.send_to("dormant", join(ALICE, "alice")).unwrap();
    world
        .send_to("dormant", submit(ALICE, persistence(true)))
        .unwrap();
    world.send_to("dormant", leave(ALICE)).unwrap();
    world.step();
    assert_eq!(gauges(&world.metrics), (2, 2));

    world.registry.forget("alice@localhost");
    world.step();

    assert_eq!(gauges(&world.metrics), (0, 0));
    assert_eq!(
        departures(&world.metrics),
        [(DepartureReason::Left, 1), (DepartureReason::Destroyed, 2)]
    );
}

#[test]
fn a_creation_refused_halfway_leaves_no_room_and_no_visit() {
    let world = World::new(8, 2);
    world.outbound.accepting.set(false);
    assert!(world.send_to("first", join(ALICE, "alice")).is_err());
    assert_eq!(gauges(&world.metrics), (0, 0));
    world.outbound.accepting.set(true);

    world.send_to("first", join(ALICE, "alice")).unwrap();
    world.send_to("first", unlock(ALICE)).unwrap();
    world
        .send_to("first", join_from(WITCH, "witch", true))
        .unwrap();
    world.step();
    world
        .send_to("second", join_from(HAG, "hag", true))
        .unwrap();
    assert_eq!(gauges(&world.metrics), (2, 2));
    world.step();
    assert_eq!(gauges(&world.metrics), (1, 2));
    assert_eq!(
        joins(&world.metrics),
        [(JoinOutcome::Admitted, 2), (JoinOutcome::VisitLimit, 1)]
    );

    world.outbound.kill();
    assert_eq!(gauges(&world.metrics), (0, 0));
}

#[test]
fn a_recreating_join_beyond_its_creators_share_counts_a_room_limit_refusal() {
    let world = World::new(16, 8);
    world.send_to("b", join(BOB, "bob")).unwrap();
    world.send_to("a", join(ALICE, "alice")).unwrap();
    world.step();
    world.send_to("a", destroy(ALICE, None, None)).unwrap();
    world.send_to("a", join(BOB, "bob")).unwrap();
    world.step();

    assert_eq!(world.metrics.refusals(RefusalReason::RoomLimit), 1);
    assert_eq!(joins(&world.metrics), [(JoinOutcome::Admitted, 2)]);
    assert_eq!(gauges(&world.metrics), (1, 1));
}
