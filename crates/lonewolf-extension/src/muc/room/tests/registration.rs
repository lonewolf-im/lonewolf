// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;

use super::affiliations::{ban, grant, set};
use super::nicknames::{done, named, nick_of, open, persistent_world, row};
use super::{
    A, ALICE, ALICE_PHONE, BOB, CAROL, ROOM, Rig, Stored, World, assert_invariants, is_remote,
    join, leave, persistence, record_owner, submit, unlock, was_admitted,
};
use crate::muc::metrics::RegistrationOutcome;
use crate::muc::register::RegisterRequest;
use crate::muc::room::budget::COMMAND_BYTES;
use crate::muc::room::rows::Listed;
use crate::muc::room::writers::OWN_WRITE_INTERVAL;
use crate::muc::room::{
    AFFILIATION_BYTES_PER_ENTRY, Affiliation, AffiliationItem, Command, CommandKind,
    MAX_OWNER_BYTES, MAX_RESERVED_NICK_BYTES, Reply, StoredLists,
};

const BOB_BARE: &str = "bob@localhost";
const CAROL_BARE: &str = "carol@localhost";
const DAVE: &str = "dave@localhost/desk";
const ERIN: &str = "erin@localhost/desk";
const HAG: &str = "hag66@x.lit/pda";
const OWNER: Option<Affiliation> = Some(Affiliation::Owner);
const ADMIN: Option<Affiliation> = Some(Affiliation::Admin);
const MEMBER: Option<Affiliation> = Some(Affiliation::Member);

fn register(real: &str, request: RegisterRequest) -> CommandKind<A> {
    CommandKind::Register {
        real: real.into(),
        remote: is_remote(real),
        request,
    }
}

pub(super) fn ask(real: &str) -> CommandKind<A> {
    register(real, RegisterRequest::Requirements)
}

pub(super) fn reserve(real: &str, nick: &str) -> CommandKind<A> {
    register(real, RegisterRequest::Reserve { nick: nick.into() })
}

pub(super) fn release(real: &str) -> CommandKind<A> {
    register(real, RegisterRequest::Release)
}

fn open_with(items: Vec<AffiliationItem>) -> Rig {
    let mut rig = open();
    assert_eq!(rig.reply(set(ALICE, items)), Some(Reply::Done));
    rig
}

fn assert_accepted(rig: &mut Rig, request: CommandKind<A>) {
    let visits = rig.snapshot();
    let outcome = rig.apply(request);
    assert_eq!(outcome.output.reply, Some(Reply::Done));
    assert!(outcome.output.event.is_none(), "no occupant is told");
    assert_eq!(rig.snapshot(), visits, "no occupant is renamed");
    assert_invariants(&rig.room);
}

fn assert_refused(rig: &mut Rig, request: CommandKind<A>, reply: Reply) {
    let before = (rig.snapshot(), format!("{:?}", rig.room.affiliations));
    let outcome = rig.apply(request);
    assert_eq!(outcome.output.reply, Some(reply));
    assert!(outcome.output.event.is_none());
    let after = (rig.snapshot(), format!("{:?}", rig.room.affiliations));
    assert_eq!(after, before);
}

fn counted(rig: &Rig) -> (u64, u64) {
    (
        rig.metrics.registrations(RegistrationOutcome::Reserved),
        rig.metrics.registrations(RegistrationOutcome::Released),
    )
}

#[test]
fn the_requirements_are_a_form_or_the_registered_nickname_but_not_for_the_banned_or_a_domain() {
    let mut rig = open_with(vec![
        grant(BOB_BARE, MEMBER),
        named(CAROL_BARE, ADMIN, "thirdwitch"),
        ban("dave@localhost", "Treason"),
        ban("x.lit", "Treason"),
    ]);
    for real in [ALICE, ALICE_PHONE, BOB, BOB_BARE, ERIN] {
        assert_refused(&mut rig, ask(real), Reply::RegistrationForm);
    }
    for real in [CAROL, CAROL_BARE] {
        assert_refused(&mut rig, ask(real), Reply::Registered("thirdwitch".into()));
    }
    for real in [DAVE, HAG, "x.lit", "remote.example"] {
        assert_refused(&mut rig, ask(real), Reply::NotAllowed);
        assert_refused(&mut rig, reserve(real, "hag"), Reply::NotAllowed);
    }
    for real in [DAVE, HAG, ERIN, "x.lit", "remote.example"] {
        assert_refused(&mut rig, release(real), Reply::RegistrationRequired);
    }
    assert_eq!(counted(&rig), (0, 0));
}

#[test]
fn a_locked_room_registers_only_its_owner() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(set(ALICE, vec![grant(BOB_BARE, MEMBER)]));
    for request in [ask(BOB), reserve(BOB, "thirdwitch"), release(BOB)] {
        assert_refused(&mut rig, request, Reply::ItemNotFound);
    }
    assert_refused(&mut rig, ask(ALICE), Reply::RegistrationForm);
    assert_accepted(&mut rig, reserve(ALICE, "firstwitch"));
    assert_eq!(nick_of(&rig, "alice@localhost"), Some("firstwitch"));
}

#[test]
fn every_affiliated_user_reserves_replaces_and_releases_one_nickname() {
    for (affiliation, listed) in [(MEMBER, 1), (ADMIN, 1), (OWNER, 0)] {
        let mut rig = open_with(vec![grant(BOB_BARE, affiliation)]);
        rig.apply(join(BOB, "bob"));
        for (nick, reserved) in [("thirdwitch", 1), ("thirdwitch", 1), ("hag", 2)] {
            assert_accepted(&mut rig, reserve(BOB, nick));
            assert_eq!(nick_of(&rig, BOB_BARE), Some(nick));
            assert_eq!(counted(&rig), (reserved, 0), "{nick}");
        }
        assert_eq!(rig.room.affiliations.reserved_by("thirdwitch"), None);
        assert_eq!(
            rig.room.affiliations.totals(),
            (listed, listed * (BOB_BARE.len() + "hag".len()))
        );

        assert_accepted(&mut rig, release(BOB));
        assert_eq!(nick_of(&rig, BOB_BARE), None);
        assert_eq!(rig.room.affiliations.own(BOB_BARE), affiliation);
        assert_refused(&mut rig, release(BOB), Reply::RegistrationRequired);
        assert_refused(&mut rig, ask(BOB), Reply::RegistrationForm);
        assert_eq!(counted(&rig), (2, 1));
    }
}

#[test]
fn a_nickname_that_another_user_reserved_or_uses_is_a_conflict() {
    let mut rig = open_with(vec![
        grant(BOB_BARE, MEMBER),
        named(CAROL_BARE, MEMBER, "thirdwitch"),
    ]);
    rig.apply(join(BOB, "bob"));
    rig.apply(join(DAVE, "dave"));
    assert_accepted(&mut rig, reserve(BOB, "hag"));
    for nick in ["thirdwitch", "dave", "alice"] {
        assert_refused(&mut rig, reserve(BOB, nick), Reply::Conflict);
    }
    assert_eq!(counted(&rig), (1, 0));

    assert_accepted(&mut rig, reserve(BOB, "bob"));
    assert_accepted(&mut rig, release(CAROL));
    assert_accepted(&mut rig, reserve(BOB, "thirdwitch"));
    assert_eq!(rig.reply(join(CAROL, "thirdwitch")), Some(Reply::Conflict));
    assert_accepted(&mut rig, release(BOB));
    assert!(was_admitted(&rig.apply(join(CAROL, "thirdwitch"))));
}

#[test]
fn a_registration_stays_within_the_byte_budget_of_the_lists() {
    let mut rig = open_with(vec![grant(BOB_BARE, MEMBER)]);
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(2).unwrap();
    let nick = "n".repeat(2 * AFFILIATION_BYTES_PER_ENTRY - BOB_BARE.len());
    let beyond = format!("{nick}n");
    assert_refused(&mut rig, reserve(BOB, &beyond), Reply::ResourceConstraint);
    assert_accepted(&mut rig, reserve(BOB, &nick));
    assert_refused(&mut rig, reserve(BOB, &beyond), Reply::ResourceConstraint);

    rig.limits.max_affiliations_per_room = NonZeroUsize::MIN;
    assert_accepted(&mut rig, reserve(BOB, &nick[1..]));
    assert_refused(&mut rig, reserve(BOB, &nick), Reply::ResourceConstraint);
    assert_accepted(&mut rig, release(BOB));
}

#[test]
fn an_owners_registration_stays_within_the_owner_bytes() {
    let jid = |index: usize| format!("{index:02}{}@localhost", "o".repeat(244));
    let nick = |index: usize, len: usize| format!("{index:02}{}", "n".repeat(len - 2));
    let mut items: Vec<_> = (0..7)
        .map(|index| named(&jid(index), OWNER, &nick(index, MAX_RESERVED_NICK_BYTES)))
        .collect();
    items.push(grant(&jid(7), OWNER));
    let used = "alice@localhost".len() + 8 * jid(0).len() + 7 * MAX_RESERVED_NICK_BYTES;
    let left = MAX_OWNER_BYTES - used;
    let mut rig = open_with(items);

    let beyond = reserve(&jid(7), &nick(7, left + 1));
    assert_refused(&mut rig, beyond, Reply::ResourceConstraint);
    assert_accepted(&mut rig, reserve(&jid(7), &nick(7, left)));
    assert_refused(&mut rig, reserve(ALICE, "a"), Reply::ResourceConstraint);
    assert_accepted(&mut rig, release(&jid(7)));
    assert_accepted(&mut rig, reserve(ALICE, "a"));
}

#[test]
fn a_persistent_room_stores_a_registration_before_it_answers() {
    let world = persistent_world();
    let member = |nick| {
        let rows = vec![row(BOB_BARE, Listed::Member, nick)];
        vec![Stored::Affiliations(ROOM.into(), rows, Vec::new())]
    };
    let register = |request, reply: Reply| {
        world.sender.advance(OWN_WRITE_INTERVAL);
        world.send(request).unwrap();
        world.step();
        assert_eq!(world.outputs()[0].reply, Some(reply));
        world.store.take()
    };
    done(&world, vec![grant(BOB_BARE, MEMBER)]);
    world.store.take();

    assert_eq!(
        register(reserve(BOB, "thirdwitch"), Reply::Done),
        member(Some("thirdwitch"))
    );
    for (request, reply) in [
        (reserve(BOB, "thirdwitch"), Reply::Done),
        (ask(BOB), Reply::Registered("thirdwitch".into())),
        (reserve(BOB, "alice"), Reply::Conflict),
    ] {
        assert_eq!(register(request, reply), [], "nothing changed");
    }
    assert_eq!(register(release(BOB), Reply::Done), member(None));
    assert_eq!(register(release(BOB), Reply::RegistrationRequired), []);

    for (request, nick) in [
        (reserve(ALICE, "firstwitch"), Some("firstwitch")),
        (release(ALICE), None),
    ] {
        let writes = register(request, Reply::Done);
        let [Stored::Put(_, record, Some(StoredLists::Change { put, delete }))] = &writes[..]
        else {
            panic!("expected one record, got {writes:?}");
        };
        assert_eq!(record.owners, [record_owner("alice@localhost", nick)]);
        assert!(put.is_empty() && delete.is_empty(), "{writes:?}");
    }
}

#[test]
fn a_registration_that_could_not_be_stored_changes_nothing() {
    let world = persistent_world();
    done(&world, vec![named(BOB_BARE, MEMBER, "thirdwitch")]);
    world.store.failing.store(true, Ordering::Relaxed);
    for request in [reserve(BOB, "hag"), release(BOB), reserve(ALICE, "hag")] {
        world.sender.advance(OWN_WRITE_INTERVAL);
        world.send(request).unwrap();
        world.step();
        assert_eq!(world.outputs()[0].reply, Some(Reply::StorageFailed));
    }
    for (real, reply) in [
        (BOB, Reply::Registered("thirdwitch".into())),
        (ALICE, Reply::RegistrationForm),
    ] {
        world.send(ask(real)).unwrap();
        world.step();
        assert_eq!(world.outputs()[0].reply, Some(reply));
    }
}

#[test]
fn an_empty_persistent_room_keeps_a_registration_made_from_outside() {
    let world = persistent_world();
    done(&world, vec![grant(BOB_BARE, MEMBER)]);
    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));

    for (request, reply) in [
        (reserve(BOB, "thirdwitch"), Reply::Done),
        (ask(BOB), Reply::Registered("thirdwitch".into())),
    ] {
        world.send(request).unwrap();
        world.step();
        assert_eq!(world.outputs()[0].reply, Some(reply));
        assert!(world.registry.is_dormant(ROOM));
    }
    world.send(join(CAROL, "thirdwitch")).unwrap();
    world.step();
    assert_eq!(world.outputs()[0].reply, Some(Reply::Conflict));
}

#[test]
fn a_room_made_persistent_stores_the_registrations_made_before() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world
        .send(set(ALICE, vec![grant(BOB_BARE, MEMBER)]))
        .unwrap();
    world.send(reserve(BOB, "thirdwitch")).unwrap();
    world.step();
    assert!(
        world.store.take().is_empty(),
        "a temporary room stores nothing"
    );
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    let writes = world.store.take();
    let [Stored::Put(_, _, Some(StoredLists::Replace(rows)))] = &writes[..] else {
        panic!("expected one record with its lists, got {writes:?}");
    };
    assert_eq!(rows, &[row(BOB_BARE, Listed::Member, Some("thirdwitch"))]);
}

#[test]
fn a_queued_registration_is_charged_its_nickname() {
    let queued = |kind| {
        Command::<A> {
            request: None,
            kind,
            charge: None,
        }
        .queued_bytes()
    };
    let bare = COMMAND_BYTES + BOB.len();
    assert_eq!(queued(ask(BOB)), bare);
    assert_eq!(queued(release(BOB)), bare);
    assert_eq!(queued(reserve(BOB, "thirdwitch")), bare + 10);
}
