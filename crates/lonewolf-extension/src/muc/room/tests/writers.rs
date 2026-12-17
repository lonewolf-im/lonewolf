// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::Ordering;
use std::time::Duration;

use super::affiliations::{forgotten, grant, set};
use super::nicknames::{done, named, nick_of, open, persistent_world, row};
use super::registration::{ask, release, reserve};
use super::registration_requests::approve;
use super::{
    A, ALICE, ALICE_PHONE, BOB, CAROL, ROOM, Rig, Stored, World, change_subject, destroy, join,
    leave, persistence, subject_changes, submit,
};
use crate::muc::room::rows::Listed;
use crate::muc::room::writers::{
    MAX_RECENT_MANAGER_BYTES, MAX_RECENT_MANAGERS, MAX_RECENT_WRITER_BYTES, MAX_RECENT_WRITERS,
    OWN_WRITE_INTERVAL, Place, Writers,
};
use crate::muc::room::{Affiliation, Command, CommandKind, Event, Reply, bare_jid};

const BOB_BARE: &str = "bob@localhost";
const CAROL_BARE: &str = "carol@localhost";
const DAVE: &str = "dave@localhost/desk";
const DAVE_BARE: &str = "dave@localhost";
const HAG: &str = "hag66@x.lit/pda";
const HAG_BARE: &str = "hag66@x.lit";
const TOIL: &str = "<subject>Toil</subject>";
const ADMIN: Option<Affiliation> = Some(Affiliation::Admin);
const MEMBER: Option<Affiliation> = Some(Affiliation::Member);

const REGISTERED: (Option<Reply>, bool) = (Some(Reply::Done), true);
const SUBJECT_SET: (Option<Reply>, bool) = (None, true);
const REFUSED: (Option<Reply>, bool) = (Some(Reply::ResourceConstraint), false);

/// Applies `kind` and returns its reply, with whether the actor would store a write for it first.
fn applied(rig: &mut Rig, kind: CommandKind<A>) -> (Option<Reply>, bool) {
    let command = Command {
        request: None,
        kind,
        charge: None,
    };
    let writes = rig
        .room
        .pending_write(&command, &rig.limits, 0, rig.wall, rig.now)
        .is_some();
    let outcome = rig.room.apply(command, &rig.limits, 0, rig.wall, rig.now);
    (outcome.output.reply, writes)
}

fn persistent() -> Rig {
    let mut rig = open();
    rig.apply(submit(ALICE, persistence(true)));
    assert!(rig.room.is_persistent());
    rig
}

fn joined_changer(rig: &mut Rig, real: &str, nick: &str) -> (Option<Reply>, bool) {
    rig.apply(join(real, nick));
    applied(rig, change_subject(real, TOIL))
}

fn sent(world: &World, kind: CommandKind<A>) -> (Option<Reply>, Vec<Stored>) {
    world.send(kind).unwrap();
    world.step();
    (world.outputs()[0].reply.clone(), world.store.take())
}

fn member_row(jid: &str, nick: Option<&str>) -> Vec<Stored> {
    let rows = vec![row(jid, Listed::Member, nick)];
    vec![Stored::Affiliations(ROOM.into(), rows, Vec::new())]
}

/// A bare JID of `len` bytes, with at most 1,023 bytes in each part.
fn address(tag: char, len: usize) -> String {
    let local = (len - 2).min(1_023);
    let domain = len - local - 1;
    format!("{}@{}", tag.to_string().repeat(local), "d".repeat(domain))
}

#[test]
fn a_member_who_registers_again_within_the_interval_is_refused_and_nothing_is_stored() {
    let world = persistent_world();
    done(
        &world,
        vec![grant(BOB_BARE, MEMBER), grant(CAROL_BARE, MEMBER)],
    );
    world.store.take();
    let refused = (Some(Reply::ResourceConstraint), Vec::new());

    assert_eq!(
        sent(&world, reserve(BOB, "thirdwitch")),
        (Some(Reply::Done), member_row(BOB_BARE, Some("thirdwitch")))
    );
    for kind in [
        reserve(BOB, "hag"),
        release(BOB),
        reserve("bob@localhost/phone", "hag"),
    ] {
        assert_eq!(sent(&world, kind), refused);
    }
    assert_eq!(
        sent(&world, ask(BOB)),
        (Some(Reply::Registered("thirdwitch".into())), Vec::new())
    );
    assert_eq!(
        sent(&world, reserve(CAROL, "hag")),
        (Some(Reply::Done), member_row(CAROL_BARE, Some("hag"))),
        "another user registers"
    );

    world.sender.advance(Duration::from_millis(9_999));
    assert_eq!(sent(&world, release(BOB)), refused);
    world.sender.advance(Duration::from_millis(1));
    assert_eq!(
        sent(&world, release(BOB)),
        (Some(Reply::Done), member_row(BOB_BARE, None))
    );
}

#[test]
fn a_subject_change_within_the_interval_is_refused_and_nothing_is_stored() {
    let world = persistent_world();
    done(&world, vec![grant(BOB_BARE, ADMIN)]);
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    let change = |real, subject| {
        world.send(change_subject(real, subject)).unwrap();
        world.step();
        let outputs = world.outputs();
        let told = matches!(outputs[0].event, Some(Event::Message { .. }));
        let stored: Vec<_> = world
            .store
            .take()
            .into_iter()
            .map(|write| match write {
                Stored::Put(_, record, None) => record.subject.unwrap().xml,
                write => panic!("expected the record, got {write:?}"),
            })
            .collect();
        (outputs[0].reply.clone(), told, stored)
    };
    let refused = (Some(Reply::ResourceConstraint), false, Vec::new());
    let trouble = "<subject>Trouble</subject>";

    assert_eq!(change(ALICE, TOIL), (None, true, vec![TOIL.into()]));
    assert_eq!(change(ALICE, trouble), refused);
    assert_eq!(
        change(BOB, trouble),
        (None, true, vec![trouble.into()]),
        "another moderator changes it"
    );

    world.sender.advance(OWN_WRITE_INTERVAL);
    assert_eq!(
        change(ALICE, trouble),
        (None, true, vec![trouble.into()]),
        "the same subject gets a new time"
    );
    assert_eq!(change(ALICE, trouble), refused);
}

#[test]
fn a_change_that_could_not_be_stored_starts_the_interval_too() {
    let world = persistent_world();
    done(&world, vec![grant(BOB_BARE, MEMBER)]);
    world.store.take();

    world.store.failing.store(true, Ordering::Relaxed);
    for kind in [reserve(BOB, "thirdwitch"), change_subject(ALICE, TOIL)] {
        assert_eq!(sent(&world, kind), (Some(Reply::StorageFailed), Vec::new()));
    }
    world.store.failing.store(false, Ordering::Relaxed);
    for kind in [reserve(BOB, "thirdwitch"), change_subject(ALICE, TOIL)] {
        assert_eq!(
            sent(&world, kind),
            (Some(Reply::ResourceConstraint), Vec::new())
        );
    }

    world.sender.advance(OWN_WRITE_INTERVAL);
    assert_eq!(
        sent(&world, reserve(BOB, "thirdwitch")),
        (Some(Reply::Done), member_row(BOB_BARE, Some("thirdwitch")))
    );
}

#[test]
fn a_registration_and_a_subject_change_share_the_interval_of_a_bare_jid() {
    let mut rig = persistent();
    rig.apply(join(ALICE_PHONE, "phone"));
    assert_eq!(applied(&mut rig, reserve(ALICE, "firstwitch")), REGISTERED);
    assert_eq!(
        applied(&mut rig, change_subject(ALICE_PHONE, TOIL)),
        REFUSED
    );

    rig.now += OWN_WRITE_INTERVAL;
    assert_eq!(applied(&mut rig, change_subject(ALICE, TOIL)), SUBJECT_SET);
    assert_eq!(applied(&mut rig, release(ALICE_PHONE)), REFUSED);
    assert_eq!(nick_of(&rig, "alice@localhost"), Some("firstwitch"));
}

#[test]
fn a_room_takes_writes_from_at_most_64_users_within_the_interval() {
    let guest = |index: usize| format!("guest{index}@x.lit/pda");
    let late = guest(MAX_RECENT_WRITERS);
    let mut rig = persistent();
    rig.apply(submit(ALICE, subject_changes()));
    rig.apply(set(ALICE, vec![grant(HAG_BARE, MEMBER)]));
    assert_eq!(joined_changer(&mut rig, &guest(0), "guest0"), SUBJECT_SET);
    rig.now += Duration::from_secs(1);
    for index in 1..MAX_RECENT_WRITERS {
        let nick = format!("guest{index}");
        assert_eq!(joined_changer(&mut rig, &guest(index), &nick), SUBJECT_SET);
    }
    assert_eq!(joined_changer(&mut rig, &late, "late"), REFUSED);
    assert_eq!(applied(&mut rig, reserve(HAG, "hag")), REFUSED);
    assert_eq!(nick_of(&rig, HAG_BARE), None);

    rig.now += Duration::from_secs(9);
    assert_eq!(
        applied(&mut rig, reserve(HAG, "hag")),
        REGISTERED,
        "the oldest place is free"
    );
    assert_eq!(applied(&mut rig, change_subject(&late, TOIL)), REFUSED);
    assert_eq!(rig.room.writers.held().len(), MAX_RECENT_WRITERS);

    rig.now += Duration::from_secs(1);
    assert_eq!(applied(&mut rig, change_subject(&late, TOIL)), SUBJECT_SET);
    assert_eq!(rig.room.writers.held(), [HAG_BARE, bare_jid(&late)]);
}

#[test]
fn remote_users_who_fill_their_places_leave_local_users_theirs() {
    let mut rig = persistent();
    rig.apply(submit(ALICE, subject_changes()));
    rig.apply(set(
        ALICE,
        vec![grant(BOB_BARE, MEMBER), grant(HAG_BARE, MEMBER)],
    ));
    for index in 0..MAX_RECENT_WRITERS {
        let real = format!("guest{index}@x.lit/pda");
        assert_eq!(
            joined_changer(&mut rig, &real, &format!("guest{index}")),
            SUBJECT_SET
        );
    }
    assert_eq!(applied(&mut rig, reserve(HAG, "hag")), REFUSED);
    assert_eq!(applied(&mut rig, reserve(BOB, "thirdwitch")), REGISTERED);
    assert_eq!(joined_changer(&mut rig, DAVE, "dave"), SUBJECT_SET);

    rig.now += OWN_WRITE_INTERVAL;
    for tag in ['a', 'b', 'c', 'e', 'f', 'g', 'h'] {
        let real = format!("{}/pda", address(tag, 1_170));
        assert_eq!(
            joined_changer(&mut rig, &real, &tag.to_string()),
            SUBJECT_SET
        );
    }
    assert_eq!(applied(&mut rig, reserve(HAG, "hag")), REFUSED);
    assert_eq!(applied(&mut rig, reserve(BOB, "crone")), REGISTERED);
    assert_eq!(applied(&mut rig, change_subject(DAVE, TOIL)), SUBJECT_SET);
}

#[test]
fn local_users_who_fill_their_places_leave_remote_users_theirs() {
    let mut rig = persistent();
    rig.apply(submit(ALICE, subject_changes()));
    rig.apply(set(
        ALICE,
        vec![grant(BOB_BARE, MEMBER), grant(HAG_BARE, MEMBER)],
    ));
    for index in 0..MAX_RECENT_WRITERS {
        let real = format!("local{index}@localhost/desk");
        assert_eq!(
            joined_changer(&mut rig, &real, &format!("local{index}")),
            SUBJECT_SET
        );
    }
    assert_eq!(applied(&mut rig, reserve(BOB, "thirdwitch")), REFUSED);
    assert_eq!(applied(&mut rig, reserve(HAG, "hag")), REGISTERED);
    assert_eq!(
        joined_changer(&mut rig, "guest@x.lit/pda", "guest"),
        SUBJECT_SET
    );

    rig.now += OWN_WRITE_INTERVAL;
    let account = |tag: char, len: usize| format!("{}@localhost", tag.to_string().repeat(len - 10));
    let longest = 1_023 + 10;
    let last = MAX_RECENT_WRITER_BYTES - 7 * longest;
    let tags = ['a', 'b', 'c', 'e', 'f', 'g', 'h'];
    let lens = tags
        .map(|tag| (tag, longest))
        .into_iter()
        .chain([('i', last)]);
    for (tag, len) in lens {
        let real = format!("{}/desk", account(tag, len));
        assert_eq!(
            joined_changer(&mut rig, &real, &tag.to_string()),
            SUBJECT_SET
        );
    }
    assert_eq!(applied(&mut rig, reserve(BOB, "thirdwitch")), REFUSED);
    assert_eq!(applied(&mut rig, reserve(HAG, "crone")), REGISTERED);
    assert_eq!(
        applied(&mut rig, change_subject("guest@x.lit/pda", TOIL)),
        SUBJECT_SET
    );
}

#[test]
fn the_recent_writers_are_bounded_in_address_bytes() {
    let mut rig = persistent();
    rig.apply(submit(ALICE, subject_changes()));
    let longest = 2 * 1_023 + 1;
    let last = MAX_RECENT_WRITER_BYTES - 20 - 3 * longest;
    for (tag, len) in [('a', longest), ('b', longest), ('c', longest), ('e', last)] {
        let real = format!("{}/pda", address(tag, len));
        assert_eq!(
            joined_changer(&mut rig, &real, &tag.to_string()),
            SUBJECT_SET
        );
    }
    let beyond = format!("{}/pda", address('f', 21));
    assert_eq!(joined_changer(&mut rig, &beyond, "f"), REFUSED);
    let within = format!("{}/pda", address('g', 20));
    assert_eq!(joined_changer(&mut rig, &within, "g"), SUBJECT_SET);
}

#[test]
fn changes_that_store_nothing_are_not_limited_and_start_no_interval() {
    let mut rig = open();
    rig.apply(set(ALICE, vec![grant(BOB_BARE, MEMBER)]));
    for _ in 0..2 {
        assert_eq!(
            applied(&mut rig, change_subject(ALICE, TOIL)),
            (None, false)
        );
    }
    for nick in ["thirdwitch", "hag"] {
        assert_eq!(
            applied(&mut rig, reserve(BOB, nick)),
            (Some(Reply::Done), false)
        );
    }
    assert!(rig.room.writers.held().is_empty(), "a temporary room");

    let mut rig = persistent();
    rig.apply(set(
        ALICE,
        vec![grant(BOB_BARE, MEMBER), named(CAROL_BARE, MEMBER, "crone")],
    ));
    rig.apply(join(DAVE, "dave"));
    for (kind, reply) in [
        (ask(BOB), Reply::RegistrationForm),
        (release(BOB), Reply::RegistrationRequired),
        (reserve(BOB, "crone"), Reply::Conflict),
        (reserve(CAROL, "crone"), Reply::Done),
        (change_subject(DAVE, TOIL), Reply::Forbidden),
    ] {
        assert_eq!(applied(&mut rig, kind), (Some(reply), false));
    }
    assert!(rig.room.writers.held().is_empty());
    for (real, nick) in [(BOB, "thirdwitch"), (CAROL, "hag")] {
        assert_eq!(applied(&mut rig, reserve(real, nick)), REGISTERED);
    }
}

#[test]
fn a_room_made_temporary_no_longer_limits_its_recent_writers() {
    let mut rig = persistent();
    assert_eq!(applied(&mut rig, change_subject(ALICE, TOIL)), SUBJECT_SET);
    rig.apply(submit(ALICE, persistence(false)));
    assert!(!rig.room.is_persistent());
    for _ in 0..2 {
        assert_eq!(
            applied(&mut rig, change_subject(ALICE, TOIL)),
            (None, false)
        );
    }
}

#[test]
fn owners_and_admins_manage_the_room_without_a_limit_but_not_their_own_changes() {
    let mut rig = persistent();
    let listed = (Some(Reply::Done), true);
    for item in [
        grant(BOB_BARE, ADMIN),
        grant(CAROL_BARE, MEMBER),
        grant(CAROL_BARE, None),
    ] {
        assert_eq!(applied(&mut rig, set(ALICE, vec![item])), listed);
    }
    for name in ["The Coven", "The Heath"] {
        assert!(applied(&mut rig, submit(ALICE, super::named(name))).1);
    }
    for (real, jid, nick) in [
        (ALICE, CAROL_BARE, "crone"),
        (BOB, DAVE_BARE, "dave"),
        (BOB, HAG_BARE, "hag"),
    ] {
        assert_eq!(applied(&mut rig, approve(real, jid, nick)), (None, true));
    }
    for item in [grant(DAVE_BARE, None), grant(HAG_BARE, None)] {
        assert_eq!(applied(&mut rig, set(BOB, vec![item])), listed);
    }
    assert!(rig.room.writers.held().is_empty());

    rig.apply(join(BOB, "bob"));
    for (real, nick) in [(ALICE, "firstwitch"), (BOB, "secondwitch")] {
        assert_eq!(applied(&mut rig, reserve(real, nick)), REGISTERED);
        assert_eq!(
            applied(&mut rig, change_subject(real, TOIL)),
            REFUSED,
            "{real}"
        );
    }
}

#[test]
fn an_empty_persistent_room_keeps_its_recent_writers() {
    let mut rig = persistent();
    rig.apply(set(ALICE, vec![grant(BOB_BARE, MEMBER)]));
    assert_eq!(applied(&mut rig, reserve(BOB, "thirdwitch")), REGISTERED);
    rig.apply(leave(ALICE));
    assert!(rig.sleep_and_wake());
    assert_eq!(applied(&mut rig, reserve(BOB, "hag")), REFUSED);
}

#[test]
fn a_room_that_goes_dormant_drops_the_writes_whose_interval_ended() {
    let world = persistent_world();
    done(
        &world,
        vec![grant(BOB_BARE, MEMBER), grant(CAROL_BARE, MEMBER)],
    );
    world.store.take();
    assert_eq!(
        sent(&world, reserve(BOB, "thirdwitch")).0,
        Some(Reply::Done)
    );
    world.sender.advance(Duration::from_secs(5));
    assert_eq!(sent(&world, reserve(CAROL, "hag")).0, Some(Reply::Done));
    world.sender.advance(Duration::from_secs(5));

    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.registry.dormant_writers(ROOM), [CAROL_BARE.into()]);
}

#[test]
fn a_room_forgets_its_recent_writers_when_it_ends_and_those_whose_account_is_deleted() {
    let mut rig = persistent();
    rig.apply(set(
        ALICE,
        vec![grant(BOB_BARE, MEMBER), grant(DAVE_BARE, MEMBER)],
    ));
    for (real, nick) in [(BOB, "thirdwitch"), (DAVE, "dave")] {
        assert_eq!(applied(&mut rig, reserve(real, nick)), REGISTERED);
    }
    forgotten(&mut rig, &[DAVE_BARE]);
    assert_eq!(rig.room.writers.held(), [BOB_BARE]);
    rig.apply(destroy(ALICE, None, None));
    assert!(rig.room.writers.held().is_empty());

    let mut rig = persistent();
    rig.apply(set(
        ALICE,
        vec![grant(BOB_BARE, MEMBER), grant(HAG_BARE, MEMBER)],
    ));
    for (real, nick) in [(BOB, "thirdwitch"), (HAG, "hag")] {
        assert_eq!(applied(&mut rig, reserve(real, nick)), REGISTERED);
    }
    rig.apply(leave(ALICE));
    let mut dormant = rig.room.take_dormant(rig.now).unwrap();
    dormant.forget(BOB_BARE);
    assert_eq!(dormant.writers.held(), [HAG_BARE]);
}

#[test]
fn owners_and_admins_still_write_while_other_users_fill_the_table() {
    let members = ['a', 'b', 'c', 'e', 'f', 'g', 'h'].map(|tag| address(tag, 1_170));
    let mut items: Vec<_> = members.iter().map(|jid| grant(jid, MEMBER)).collect();
    items.extend([grant(BOB_BARE, ADMIN), grant(HAG_BARE, MEMBER)]);
    let mut rig = persistent();
    rig.apply(set(ALICE, items));
    rig.apply(join(BOB, "bob"));
    for round in 0..3 {
        for (index, jid) in members.iter().enumerate() {
            let real = format!("{jid}/pda");
            let nick = format!("witch{round}{index}");
            assert_eq!(applied(&mut rig, reserve(&real, &nick)), REGISTERED);
        }
        assert_eq!(
            applied(&mut rig, reserve(HAG, &format!("hag{round}"))),
            REFUSED,
            "the places of other remote users are full"
        );
        for (real, nick) in [(ALICE, "crone"), (BOB, "hecate")] {
            assert_eq!(applied(&mut rig, change_subject(real, TOIL)), SUBJECT_SET);
            assert_eq!(
                applied(&mut rig, reserve(real, &format!("{nick}{round}"))),
                REFUSED,
                "{real} still waits for their own interval"
            );
        }
        rig.now += OWN_WRITE_INTERVAL;
    }
}

#[test]
fn a_demoted_admin_keeps_the_place_of_an_admin_until_the_interval_ends() {
    let guest = |index: usize| format!("guest{index}@localhost/pda");
    let mut rig = persistent();
    rig.apply(submit(ALICE, subject_changes()));
    rig.apply(set(ALICE, vec![grant(BOB_BARE, ADMIN)]));
    rig.apply(join(BOB, "bob"));
    assert_eq!(applied(&mut rig, change_subject(BOB, TOIL)), SUBJECT_SET);
    rig.apply(set(ALICE, vec![grant(BOB_BARE, MEMBER)]));

    for index in 0..MAX_RECENT_WRITERS {
        let nick = format!("guest{index}");
        assert_eq!(joined_changer(&mut rig, &guest(index), &nick), SUBJECT_SET);
    }
    assert_eq!(joined_changer(&mut rig, DAVE, "dave"), REFUSED);
    assert_eq!(applied(&mut rig, change_subject(BOB, TOIL)), REFUSED);
    assert_eq!(rig.room.writers.held().len(), MAX_RECENT_WRITERS + 1);
}

#[test]
fn the_places_of_owners_and_admins_hold_as_many_as_a_room_can() {
    let now = std::time::Instant::now();
    let mut writers = Writers::default();
    for index in 0..MAX_RECENT_MANAGERS {
        writers.note(&format!("{index}@localhost"), Place::Managing, now);
    }
    assert!(!writers.admits(BOB_BARE, Place::Managing, now));
    assert!(writers.admits(BOB_BARE, Place::Local, now));
    assert!(writers.admits(HAG_BARE, Place::Remote, now));

    let longest = 2 * 1_023 + 1;
    let filled = MAX_RECENT_MANAGER_BYTES / longest;
    let mut writers = Writers::default();
    for index in 0..filled {
        let jid = address('h', longest);
        writers.note(&format!("{index:04}{}", &jid[4..]), Place::Managing, now);
    }
    let left = MAX_RECENT_MANAGER_BYTES - filled * longest;
    assert!(!writers.admits(&address('a', left + 1), Place::Managing, now));
    assert!(writers.admits(&address('a', left), Place::Managing, now));
    assert!(writers.admits(&address('a', longest), Place::Remote, now));
}
