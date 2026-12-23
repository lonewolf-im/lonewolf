// SPDX-License-Identifier: Apache-2.0

use super::affiliations::{ban, forgotten, grant, listed_in, set, stored, whole_list};
use super::members_only::{members_only, moderated};
use super::{
    ALICE, BOB, CAROL, ROOM, Rig, Stored, World, assert_invariants, join, leave, moderation, owner,
    persistence, record_owner, role_of, submit, unlock,
};
use crate::muc::room::facts::Facts;
use crate::muc::room::registry::Refusal;
use crate::muc::room::rows::Listed;
use crate::muc::room::{
    Affiliation, AffiliationItem, MAX_OWNER_BYTES, MAX_OWNERS, OwnerRequest, Phase, RefusedItem,
    Removal, Reply, Role, RoomConfig, RoomRecord, StoredLists,
};
use crate::test_allocator::allocations_during;

const ERIN: &str = "erin@localhost/desk";
const ROMEO: &str = "romeo@montague.lit/garden";
const WORTHY: &str = "A worthy witch indeed!";

fn owners(rig: &Rig) -> Vec<(String, bool)> {
    rig.room
        .kept
        .affiliations
        .owner_flags()
        .into_iter()
        .map(|(jid, local)| (jid.into(), local))
        .collect()
}

fn local(jids: &[&str]) -> Vec<(String, bool)> {
    jids.iter().map(|jid| ((*jid).to_owned(), true)).collect()
}

fn owner_of(jid: &str) -> AffiliationItem {
    grant(jid, Some(Affiliation::Owner))
}

/// Alice opens the room, and bob and carol join it.
fn room_with_bob_and_carol() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig
}

/// As `room_with_bob_and_carol`, and alice makes bob an owner.
fn room_of_alice_and_bob() -> Rig {
    let mut rig = room_with_bob_and_carol();
    assert_eq!(
        rig.reply(set(ALICE, vec![owner_of("bob@localhost")])),
        Some(Reply::Done)
    );
    rig
}

fn affiliation_of(rig: &Rig, real: &str) -> Option<Affiliation> {
    rig.room
        .members
        .iter()
        .find(|member| &*member.real == real)
        .and_then(|member| member.affiliation)
}

#[test]
fn an_owner_grants_owner_status_and_the_new_owners_visit_becomes_a_moderator() {
    let mut rig = room_with_bob_and_carol();
    let item = AffiliationItem {
        reason: Some(WORTHY.into()),
        ..owner_of("bob@localhost")
    };

    let outcome = rig.apply(set(ALICE, vec![item]));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let (removed, regraded, actor) = moderated(outcome.output.event.as_ref());
    assert!(removed.is_empty());
    assert_eq!((regraded, actor), (vec![BOB], Some("alice")));
    let Some(super::Event::Moderated { regraded, .. }) = &outcome.output.event else {
        panic!("expected an affiliation change");
    };
    assert_eq!(regraded[0].reason.as_deref(), Some(WORTHY));
    assert_eq!(
        (affiliation_of(&rig, BOB), role_of(&rig.room, BOB)),
        (Some(Affiliation::Owner), Some(Role::Moderator))
    );
    assert_eq!(owners(&rig), local(&["alice@localhost", "bob@localhost"]));
    assert!(matches!(
        rig.reply(owner(BOB, OwnerRequest::Get)),
        Some(Reply::Configuration { .. })
    ));
    assert_eq!(rig.room.holder(), "alice@localhost");
    assert_invariants(&rig.room);
}

#[test]
fn a_former_owners_visit_gets_the_role_of_its_new_affiliation() {
    for (moderated_room, affiliation, role) in [
        (false, Some(Affiliation::Admin), Role::Moderator),
        (false, Some(Affiliation::Member), Role::Participant),
        (false, None, Role::Participant),
        (true, None, Role::Visitor),
    ] {
        let mut rig = room_of_alice_and_bob();
        if moderated_room {
            rig.apply(submit(ALICE, moderation(true)));
        }

        let outcome = rig.apply(set(ALICE, vec![grant("bob@localhost", affiliation)]));

        assert_eq!(outcome.output.reply, Some(Reply::Done));
        let (removed, regraded, _) = moderated(outcome.output.event.as_ref());
        assert!(removed.is_empty());
        assert_eq!(regraded, [BOB]);
        assert_eq!(
            (affiliation_of(&rig, BOB), role_of(&rig.room, BOB)),
            (affiliation, Some(role)),
            "{affiliation:?} in a moderated room: {moderated_room}"
        );
        assert_eq!(owners(&rig), local(&["alice@localhost"]));
        assert_eq!(
            rig.reply(owner(BOB, OwnerRequest::Get)),
            Some(Reply::Forbidden)
        );
        assert_invariants(&rig.room);
    }
}

#[test]
fn a_former_owner_is_removed_when_banned_or_left_without_affiliation_in_a_members_only_room() {
    for (closed, item, removal) in [
        (false, ban("bob@localhost", "Treason"), Removal::Banned),
        (true, grant("bob@localhost", None), Removal::Unaffiliated),
    ] {
        let mut rig = room_of_alice_and_bob();
        if closed {
            rig.apply(submit(ALICE, members_only(true)));
        }

        let outcome = rig.apply(set(ALICE, vec![item]));

        assert_eq!(outcome.output.reply, Some(Reply::Done));
        let (removed, _, _) = moderated(outcome.output.event.as_ref());
        assert_eq!(removed.len(), 1);
        assert_eq!((removed[0].0, removed[0].1), (BOB, removal));
        assert!(!rig.room.visits.contains_key(BOB));
        assert_eq!(owners(&rig), local(&["alice@localhost"]));
        assert_invariants(&rig.room);
    }
}

#[test]
fn an_owner_who_steps_down_in_a_members_only_room_is_removed_by_its_own_request() {
    let mut rig = room_of_alice_and_bob();
    rig.apply(submit(ALICE, members_only(true)));

    let outcome = rig.apply(set(BOB, vec![grant("bob@localhost", None)]));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let (removed, _, actor) = moderated(outcome.output.event.as_ref());
    assert_eq!(removed, [(BOB, Removal::Unaffiliated, None)]);
    assert_eq!(
        actor,
        Some("bob"),
        "the actor is named from before the removal"
    );
    assert_eq!(owners(&rig), local(&["alice@localhost"]));
}

/// Alice creates the room and makes bob an owner, and bob joins it while it is still locked.
fn locked_room_of_alice_and_bob() -> Rig {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(set(ALICE, vec![owner_of("bob@localhost")])),
        Some(Reply::Done)
    );
    rig.apply(join(BOB, "bob"));
    assert_eq!(rig.room.phase, Phase::Locked);
    assert!(rig.room.visits.contains_key(BOB));
    rig
}

#[test]
fn a_locked_room_removes_whoever_loses_owner_status_and_ends_when_that_empties_it() {
    let mut rig = locked_room_of_alice_and_bob();

    let outcome = rig.apply(set(
        ALICE,
        vec![grant("bob@localhost", Some(Affiliation::Admin))],
    ));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let (removed, regraded, _) = moderated(outcome.output.event.as_ref());
    assert_eq!(removed, [(BOB, Removal::Unaffiliated, None)]);
    assert!(regraded.is_empty());
    assert_invariants(&rig.room);

    rig.apply(set(ALICE, vec![owner_of("bob@localhost")]));
    let outcome = rig.apply(set(ALICE, vec![grant("alice@localhost", None)]));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let (removed, _, _) = moderated(outcome.output.event.as_ref());
    assert_eq!(removed, [(ALICE, Removal::Unaffiliated, None)]);
    assert_eq!(rig.room.phase, Phase::Absent);
}

#[test]
fn a_deleted_co_owner_leaves_a_locked_room() {
    let mut rig = locked_room_of_alice_and_bob();

    let output = forgotten(&mut rig, &["bob@localhost"]);

    let (removed, _, actor) = moderated(output.event.as_ref());
    assert_eq!(removed, [(BOB, Removal::Unaffiliated, None)]);
    assert_eq!(actor, None);
    assert_eq!(rig.room.phase, Phase::Locked);
    assert_eq!(owners(&rig), local(&["alice@localhost"]));
    assert_invariants(&rig.room);
}

#[test]
fn the_last_owner_cannot_step_down_but_one_of_two_owners_can() {
    let mut rig = room_with_bob_and_carol();
    let before = rig.snapshot();
    for affiliation in [Some(Affiliation::Admin), Some(Affiliation::Member), None] {
        let refused = rig.apply(set(ALICE, vec![grant("alice@localhost", affiliation)]));
        assert_eq!(
            refused.output.reply,
            Some(Reply::Conflict),
            "{affiliation:?}"
        );
        assert_eq!(refused.output.refused, None, "the conflict names no item");
        assert_eq!(rig.snapshot(), before);
    }

    rig.apply(set(ALICE, vec![owner_of("bob@localhost")]));
    let outcome = rig.apply(set(
        ALICE,
        vec![grant("alice@localhost", Some(Affiliation::Admin))],
    ));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    assert_eq!(
        (affiliation_of(&rig, ALICE), role_of(&rig.room, ALICE)),
        (Some(Affiliation::Admin), Some(Role::Moderator))
    );
    assert_eq!(owners(&rig), local(&["bob@localhost"]));
    assert_eq!(
        rig.room.holder(),
        "alice@localhost",
        "the creator still holds the room"
    );
    assert_invariants(&rig.room);
}

#[test]
fn one_set_hands_the_room_over_in_either_order_but_cannot_leave_it_without_an_owner() {
    for items in [
        vec![owner_of("bob@localhost"), grant("alice@localhost", None)],
        vec![grant("alice@localhost", None), owner_of("bob@localhost")],
    ] {
        let mut rig = room_with_bob_and_carol();
        assert_eq!(rig.reply(set(ALICE, items)), Some(Reply::Done));
        assert_eq!(owners(&rig), local(&["bob@localhost"]));
        assert_eq!(
            (affiliation_of(&rig, ALICE), role_of(&rig.room, ALICE)),
            (None, Some(Role::Participant))
        );
    }

    let mut rig = room_of_alice_and_bob();
    let before = rig.snapshot();
    let refused = rig.apply(set(
        ALICE,
        vec![
            grant("bob@localhost", Some(Affiliation::Admin)),
            grant("alice@localhost", None),
        ],
    ));
    assert_eq!(refused.output.reply, Some(Reply::Conflict));
    assert_eq!(refused.output.refused, None);
    assert!(refused.output.event.is_none());
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn of_two_owners_revoking_each_other_the_second_is_forbidden() {
    for affiliation in [Some(Affiliation::Admin), None] {
        let mut rig = room_of_alice_and_bob();
        let first = set(ALICE, vec![grant("bob@localhost", affiliation)]);
        let second_item = grant("alice@localhost", affiliation);

        assert_eq!(rig.reply(first), Some(Reply::Done));
        let refused = rig.apply(set(BOB, vec![second_item.clone()]));

        assert_eq!(refused.output.reply, Some(Reply::Forbidden));
        assert_eq!(
            refused.output.refused,
            Some(RefusedItem::Affiliation(second_item))
        );
        assert_eq!(owners(&rig), local(&["alice@localhost"]));
    }
}

#[test]
fn of_two_owners_stepping_down_together_the_second_gets_a_conflict() {
    let mut rig = room_of_alice_and_bob();
    let step_down = |real: &str| {
        set(
            real,
            vec![grant(super::bare_jid(real), Some(Affiliation::Admin))],
        )
    };

    assert_eq!(rig.reply(step_down(ALICE)), Some(Reply::Done));
    let refused = rig.apply(step_down(BOB));

    assert_eq!(refused.output.reply, Some(Reply::Conflict));
    assert_eq!(refused.output.refused, None);
    assert_eq!(owners(&rig), local(&["bob@localhost"]));
}

#[test]
fn an_admin_cannot_grant_demote_or_ban_an_owner() {
    let mut rig = room_with_bob_and_carol();
    rig.apply(set(
        ALICE,
        vec![grant("erin@localhost", Some(Affiliation::Admin))],
    ));
    rig.apply(join(ERIN, "erin"));
    let before = rig.snapshot();
    for (item, reply) in [
        (owner_of("bob@localhost"), Reply::Forbidden),
        (owner_of("erin@localhost"), Reply::Forbidden),
        (
            grant("alice@localhost", Some(Affiliation::Admin)),
            Reply::Forbidden,
        ),
        (
            grant("alice@localhost", Some(Affiliation::Member)),
            Reply::Forbidden,
        ),
        (grant("alice@localhost", None), Reply::Forbidden),
        (ban("alice@localhost", "Treason"), Reply::NotAllowed),
    ] {
        let refused = rig.apply(set(ERIN, vec![item.clone()]));
        assert_eq!(refused.output.reply, Some(reply), "{item:?}");
        assert_eq!(refused.output.refused, Some(RefusedItem::Affiliation(item)));
        assert_eq!(rig.snapshot(), before);
    }
}

#[test]
fn an_owner_bans_another_owner_who_is_then_refused() {
    let mut rig = room_of_alice_and_bob();
    let refused = rig.apply(set(BOB, vec![ban("bob@localhost", "Treason")]));
    assert_eq!(
        refused.output.reply,
        Some(Reply::Conflict),
        "a self-ban stays refused"
    );

    let outcome = rig.apply(set(ALICE, vec![ban("bob@localhost", "Treason")]));

    let (removed, _, _) = moderated(outcome.output.event.as_ref());
    assert_eq!(removed, [(BOB, Removal::Banned, Some("Treason"))]);
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::Forbidden));
    assert_eq!(owners(&rig), local(&["alice@localhost"]));
}

#[test]
fn a_seventeenth_owner_is_refused_without_naming_an_item() {
    let mut rig = room_with_bob_and_carol();
    let granted: Vec<AffiliationItem> = (1..MAX_OWNERS)
        .map(|index| owner_of(&format!("o{index:02}@localhost")))
        .collect();
    assert_eq!(rig.reply(set(ALICE, granted)), Some(Reply::Done));
    assert_eq!(owners(&rig).len(), MAX_OWNERS);
    let before = rig.snapshot();

    let refused = rig.apply(set(ALICE, vec![owner_of("bob@localhost")]));

    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(refused.output.refused, None);
    assert_eq!(rig.snapshot(), before);
    let swapped = vec![owner_of("bob@localhost"), grant("o01@localhost", None)];
    assert_eq!(
        rig.reply(set(ALICE, swapped)),
        Some(Reply::Done),
        "the limit counts the owners the whole set leaves"
    );
}

#[test]
fn owners_past_their_address_bytes_are_refused() {
    let mut rig = room_with_bob_and_carol();
    let long = |index: usize| format!("{index}{}@localhost", "o".repeat(1_022));
    let granted: Vec<AffiliationItem> = (0..3).map(|index| owner_of(&long(index))).collect();
    assert_eq!(rig.reply(set(ALICE, granted)), Some(Reply::Done));
    assert!("alice@localhost".len() + 4 * long(3).len() > MAX_OWNER_BYTES);

    let refused = rig.apply(set(ALICE, vec![owner_of(&long(3))]));

    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(refused.output.refused, None);
    assert_eq!(owners(&rig).len(), 4);
}

#[test]
fn a_persistent_room_takes_only_local_owners() {
    let mut rig = room_with_bob_and_carol();
    let romeo = owner_of("romeo@montague.lit");
    assert!(!romeo.local);
    assert_eq!(
        rig.reply(set(ALICE, vec![romeo.clone()])),
        Some(Reply::Done)
    );
    assert_eq!(
        owners(&rig),
        [
            ("alice@localhost".to_owned(), true),
            ("romeo@montague.lit".to_owned(), false)
        ]
    );
    assert_eq!(
        rig.reply(submit(ALICE, persistence(true))),
        Some(Reply::NotAcceptable),
        "an owner of another server keeps the room temporary"
    );

    rig.apply(set(
        ALICE,
        vec![grant("romeo@montague.lit", Some(Affiliation::Admin))],
    ));
    assert_eq!(
        rig.reply(submit(ALICE, persistence(true))),
        Some(Reply::Done)
    );
    assert!(rig.room.is_persistent());
    let before = rig.snapshot();
    let refused = rig.apply(set(ALICE, vec![romeo.clone()]));
    assert_eq!(refused.output.reply, Some(Reply::NotAllowed));
    assert_eq!(
        refused.output.refused,
        Some(RefusedItem::Affiliation(romeo))
    );
    assert_eq!(rig.snapshot(), before);
}

#[test]
fn a_room_held_by_a_remote_domain_cannot_be_made_persistent() {
    let mut rig = Rig::new();
    rig.apply(join(ROMEO, "romeo"));
    rig.apply(unlock(ROMEO));
    rig.apply(set(
        ROMEO,
        vec![
            owner_of("alice@localhost"),
            grant("romeo@montague.lit", None),
        ],
    ));
    rig.apply(join(ALICE, "alice"));
    assert_eq!(owners(&rig), local(&["alice@localhost"]));
    assert_eq!(rig.room.holder(), "montague.lit");

    assert_eq!(
        rig.reply(submit(ALICE, persistence(true))),
        Some(Reply::NotAcceptable)
    );
    assert!(!rig.room.is_persistent());
}

#[test]
fn a_deleted_co_owner_leaves_the_room_to_the_other_owners() {
    let mut rig = room_of_alice_and_bob();

    let output = forgotten(&mut rig, &["alice@localhost"]);

    assert_eq!(owners(&rig), local(&["bob@localhost"]));
    assert_eq!(rig.room.holder(), "bob@localhost");
    let (removed, regraded, actor) = moderated(output.event.as_ref());
    assert!(removed.is_empty());
    assert_eq!((regraded, actor), (vec![ALICE], None));
    assert_eq!(
        (affiliation_of(&rig, ALICE), role_of(&rig.room, ALICE)),
        (None, Some(Role::Participant))
    );
    assert!(rig.room.is_owned_only_by_any(&["bob@localhost".into()]));
    assert!(
        !rig.room
            .is_owned_only_by_any(&["alice@localhost".into(), "carol@localhost".into()])
    );
}

#[test]
fn a_deleted_holder_moves_the_room_to_the_first_owner_of_another_server() {
    let mut rig = room_with_bob_and_carol();
    rig.apply(set(
        ALICE,
        vec![
            owner_of("romeo@montague.lit"),
            owner_of("zed@localhost"),
            grant("alice@localhost", None),
        ],
    ));

    forgotten(&mut rig, &["alice@localhost"]);

    assert_eq!(rig.room.holder(), "montague.lit");
    assert_eq!(
        rig.reply(submit(ROMEO, persistence(true))),
        Some(Reply::NotAcceptable)
    );
}

/// Alice creates the room and makes bob and carol owners, then makes the room persistent when `persistent`.
fn co_owned(world: &World, persistent: bool) {
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world
        .send(set(
            ALICE,
            vec![owner_of("bob@localhost"), owner_of("carol@localhost")],
        ))
        .unwrap();
    if persistent {
        world.send(submit(ALICE, persistence(true))).unwrap();
    }
    world.step();
    world.outputs();
    world.store.take();
}

#[test]
fn a_room_counts_against_its_creator_after_the_creator_stops_owning_it() {
    let world = World::new(16, 8);
    co_owned(&world, false);
    world
        .send(set(ALICE, vec![grant("alice@localhost", None)]))
        .unwrap();
    world.step();
    assert_eq!(world.outputs()[0].reply, Some(Reply::Done));

    assert_eq!(world.registry.held_by("alice@localhost"), [ROOM.into()]);
    assert_eq!(world.registry.creator_rooms("bob@localhost"), 0);
    let Err(refused) = world.send_to("other", join(ALICE, "alice")) else {
        panic!("a creator at its share created another room");
    };
    assert_eq!(refused.refusal, Refusal::Exhausted);
    assert!(world.send_to("other", join(BOB, "bob")).is_ok());
}

#[test]
fn a_restored_room_counts_against_its_stored_holder() {
    let world = World::new(16, 8);
    let record = RoomRecord {
        owners: vec![
            record_owner("bob@localhost", None),
            record_owner("carol@localhost", None),
        ],
        holder: "alice@localhost".into(),
        config: RoomConfig {
            persistent: true,
            ..RoomConfig::default()
        },
        subject: None,
    };

    world.registry.restore(ROOM, record, Vec::new());

    assert_eq!(world.registry.held_by("alice@localhost"), [ROOM.into()]);
    assert_eq!(world.registry.creator_rooms("bob@localhost"), 0);
    world.send(whole_list(BOB, Affiliation::Owner)).unwrap();
    world.step();
    assert_eq!(
        listed_in(&world.outputs()[0]),
        ["bob@localhost", "carol@localhost"]
    );
}

#[test]
fn a_deleted_holder_moves_a_running_room_to_the_first_remaining_owner_beyond_its_share() {
    let world = World::new(16, 8);
    world.send_to("bobs", join(BOB, "bob")).unwrap();
    co_owned(&world, true);
    assert_eq!(world.registry.held_by("bob@localhost"), ["bobs".into()]);

    world.registry.forget("alice@localhost");
    world.step();

    assert_eq!(
        world.registry.held_by("bob@localhost"),
        ["bobs".into(), ROOM.into()]
    );
    assert_eq!(world.registry.creator_rooms("alice@localhost"), 0);
    let writes = world.store.take();
    let [Stored::Put(room, record, None)] = &writes[..] else {
        panic!("the running room stores its record again: {writes:?}");
    };
    assert_eq!(&**room, ROOM);
    assert_eq!(
        (&record.owners[..], &*record.holder),
        (
            &["bob@localhost", "carol@localhost"].map(|jid| record_owner(jid, None))[..],
            "bob@localhost"
        )
    );
}

#[test]
fn a_running_persistent_room_stores_its_record_again_without_a_deleted_co_owner() {
    let world = World::new(16, 8);
    co_owned(&world, true);

    world.registry.forget("carol@localhost");
    world.registry.forget("dave@localhost");
    world.step();

    let writes = world.store.take();
    let [Stored::Put(_, record, None)] = &writes[..] else {
        panic!("one record write for the account the record named: {writes:?}");
    };
    assert_eq!(
        (&record.owners[..], &*record.holder),
        (
            &["alice@localhost", "bob@localhost"].map(|jid| record_owner(jid, None))[..],
            "alice@localhost"
        )
    );
    assert_eq!(world.registry.held_by("alice@localhost"), [ROOM.into()]);
}

#[test]
fn a_failed_record_write_after_a_deletion_keeps_the_owner_removed() {
    let world = World::new(16, 8);
    co_owned(&world, true);
    world
        .store
        .failing
        .store(true, std::sync::atomic::Ordering::Relaxed);

    world.registry.forget("carol@localhost");
    world.send(whole_list(ALICE, Affiliation::Owner)).unwrap();
    world.step();

    assert!(world.store.take().is_empty());
    assert_eq!(
        listed_in(&world.outputs()[0]),
        ["alice@localhost", "bob@localhost"]
    );
}

#[test]
fn a_room_without_occupants_is_fixed_in_place_when_its_holder_is_deleted() {
    let world = World::new(16, 8);
    world.send_to("bobs", join(BOB, "bob")).unwrap();
    co_owned(&world, true);
    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));
    let launched = world.outbound.detached.get();

    world.registry.forget("alice@localhost");

    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.outbound.detached.get(), launched, "no actor started");
    assert!(
        world.store.take().is_empty(),
        "the deletion itself rewrote the record"
    );
    assert_eq!(
        world.registry.held_by("bob@localhost"),
        ["bobs".into(), ROOM.into()]
    );
    world.send(whole_list(BOB, Affiliation::Owner)).unwrap();
    world.step();
    assert_eq!(
        listed_in(&world.outputs()[0]),
        ["bob@localhost", "carol@localhost"]
    );

    world.registry.forget("bob@localhost");
    world.registry.forget("carol@localhost");
    world.step();
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn an_owner_change_in_a_persistent_room_is_one_write_of_record_and_rows() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world
        .send(set(
            ALICE,
            vec![grant("erin@localhost", Some(Affiliation::Admin))],
        ))
        .unwrap();
    world.step();
    world.outputs();
    world.store.take();

    world
        .send(set(
            ALICE,
            vec![
                owner_of("erin@localhost"),
                ban("dave@localhost", "Treason"),
                grant("alice@localhost", Some(Affiliation::Member)),
            ],
        ))
        .unwrap();
    world.step();

    assert_eq!(world.outputs()[0].reply, Some(Reply::Done));
    let writes = world.store.take();
    let [Stored::Put(_, record, Some(lists))] = &writes[..] else {
        panic!("one write of record and rows: {writes:?}");
    };
    assert_eq!(
        (&record.owners[..], &*record.holder),
        (
            &[record_owner("erin@localhost", None)][..],
            "alice@localhost"
        )
    );
    assert_eq!(
        lists,
        &StoredLists::Change {
            put: vec![
                stored("dave@localhost", Listed::Outcast, Some("Treason")),
                stored("alice@localhost", Listed::Member, None),
            ],
            delete: vec!["erin@localhost".into()],
        }
    );
}

#[test]
fn a_failed_owner_change_changes_no_owner_and_answers_an_error() {
    let world = World::new(16, 8);
    co_owned(&world, true);
    world
        .store
        .failing
        .store(true, std::sync::atomic::Ordering::Relaxed);

    world
        .send(set(ALICE, vec![grant("bob@localhost", None)]))
        .unwrap();
    world.send(whole_list(ALICE, Affiliation::Owner)).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(outputs[0].event.is_none());
    assert_eq!(
        listed_in(&outputs[1]),
        ["alice@localhost", "bob@localhost", "carol@localhost"]
    );
}

#[test]
fn a_temporary_room_stores_no_owner_change() {
    let world = World::new(16, 8);
    co_owned(&world, false);
    world
        .send(set(ALICE, vec![grant("bob@localhost", None)]))
        .unwrap();
    world.step();
    assert_eq!(world.outputs()[0].reply, Some(Reply::Done));
    assert!(world.store.take().is_empty());
}

fn published_owners(facts: &Facts) -> Option<Vec<String>> {
    facts
        .get()
        .map(|facts| facts.owners.iter().map(|owner| owner.to_string()).collect())
}

#[test]
fn publishing_facts_again_without_an_owner_change_allocates_nothing() {
    let mut rig = room_of_alice_and_bob();
    let facts = Facts::default();
    facts.publish(&rig.room);

    assert_eq!(allocations_during(|| facts.publish(&rig.room)), 0);
    assert_eq!(
        published_owners(&facts),
        Some(vec!["alice@localhost".into(), "bob@localhost".into()])
    );

    assert_eq!(
        rig.reply(set(ALICE, vec![grant("bob@localhost", None)])),
        Some(Reply::Done)
    );
    facts.publish(&rig.room);
    assert_eq!(
        published_owners(&facts),
        Some(vec!["alice@localhost".into()])
    );
}
