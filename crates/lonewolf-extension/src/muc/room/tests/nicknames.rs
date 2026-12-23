// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::affiliations::{affiliate, ban, forgotten, grant, set, stored, whole_list};
use super::members_only::members_only;
use super::{
    ALICE, ALICE_PHONE, BOB, CAROL, ROOM, Rig, Stored, World, assert_invariants, change_subject,
    command, info, join, join_giving, joined, leave, persistence, presence, protect, record_owner,
    submit, unlock, was_admitted,
};
use crate::muc::metrics::JoinOutcome;
use crate::muc::room::budget::COMMAND_BYTES;
use crate::muc::room::rows::Listed;
use crate::muc::room::{
    AFFILIATION_BYTES_PER_ENTRY, Affiliation, AffiliationItem, CommandKind, Event, InfoTarget,
    MAX_OWNER_BYTES, MAX_RESERVED_NICK_BYTES, RefusedItem, Reply, RoomConfig, RoomRecord,
    StoredAffiliation, StoredLists, Submission,
};

const BOB_PHONE: &str = "bob@localhost/phone";
const DAVE: &str = "dave@localhost/desk";
const TREASON: &str = "Treason";
const OWNER: Option<Affiliation> = Some(Affiliation::Owner);
const ADMIN: Option<Affiliation> = Some(Affiliation::Admin);
const MEMBER: Option<Affiliation> = Some(Affiliation::Member);

pub(super) fn named(jid: &str, affiliation: Option<Affiliation>, nick: &str) -> AffiliationItem {
    AffiliationItem {
        nick: Some(Some(Arc::from(nick)).filter(|nick: &Arc<str>| !nick.is_empty())),
        ..grant(jid, affiliation)
    }
}

pub(super) fn open() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig
}

pub(super) fn nick_of<'a>(rig: &'a Rig, jid: &str) -> Option<&'a str> {
    rig.room.kept.affiliations.nick_of(jid).map(|nick| &**nick)
}

fn nicknames(rig: &mut Rig, affiliation: Affiliation) -> Vec<(String, Option<String>)> {
    let Some(Reply::AffiliationList { page, .. }) = rig.reply(whole_list(ALICE, affiliation))
    else {
        panic!("expected an affiliation list");
    };
    page.items
        .iter()
        .map(|entry| (entry.jid.to_string(), entry.nick.as_deref().map(Into::into)))
        .collect()
}

fn assert_accepted(rig: &mut Rig, items: Vec<AffiliationItem>) {
    assert_eq!(rig.reply(set(ALICE, items)), Some(Reply::Done));
    assert_invariants(&rig.room);
}

fn assert_refused(
    rig: &mut Rig,
    real: &str,
    items: &[AffiliationItem],
    reply: Reply,
    refused: Option<usize>,
) {
    let before = (rig.snapshot(), format!("{:?}", rig.room.kept.affiliations));
    let outcome = rig.apply(set(real, items.to_vec()));
    assert_eq!(outcome.output.reply, Some(reply), "{items:?}");
    assert_eq!(
        outcome.output.refused,
        refused.map(|index| RefusedItem::Affiliation(items[index].clone())),
        "{items:?}"
    );
    assert!(outcome.output.event.is_none());
    let after = (rig.snapshot(), format!("{:?}", rig.room.kept.affiliations));
    assert_eq!(after, before, "{items:?}");
}

#[test]
fn a_nickname_is_set_kept_replaced_and_released_at_every_affiliation_that_holds_one() {
    for (held, affiliation) in [
        (Affiliation::Member, MEMBER),
        (Affiliation::Admin, ADMIN),
        (Affiliation::Owner, OWNER),
    ] {
        let mut rig = open();
        let bob = "bob@localhost";
        let counted = |nick: &str| match held {
            Affiliation::Owner => (0, 0),
            _ => (1, bob.len() + nick.len()),
        };
        for (item, nick) in [
            (named(bob, affiliation, "thirdwitch"), "thirdwitch"),
            (grant(bob, affiliation), "thirdwitch"),
            (named(bob, affiliation, "thirdwitch"), "thirdwitch"),
            (named(bob, affiliation, "hag"), "hag"),
            (named(bob, affiliation, ""), ""),
            (named(bob, affiliation, ""), ""),
        ] {
            let outcome = rig.apply(set(ALICE, vec![item]));
            assert_eq!(outcome.output.reply, Some(Reply::Done));
            assert!(outcome.output.event.is_none(), "bob is not in the room");
            assert_invariants(&rig.room);
            let expected = Some(nick).filter(|nick| !nick.is_empty());
            assert_eq!(nick_of(&rig, bob), expected, "{held:?}");
            assert_eq!(
                rig.room.kept.affiliations.totals(),
                counted(nick),
                "{held:?}"
            );
            assert!(
                nicknames(&mut rig, held).contains(&(bob.to_owned(), expected.map(str::to_owned))),
                "{held:?}"
            );
        }
        assert_eq!(rig.room.kept.affiliations.reserved_by("thirdwitch"), None);
        assert_eq!(rig.room.kept.affiliations.reserved_by("hag"), None);
    }
}

#[test]
fn a_nickname_change_alone_tells_the_occupants_nothing() {
    let mut rig = open();
    rig.apply(join(BOB, "bob"));
    assert_accepted(&mut rig, vec![grant("bob@localhost", MEMBER)]);

    let outcome = rig.apply(set(
        ALICE,
        vec![named("bob@localhost", MEMBER, "thirdwitch")],
    ));

    assert_eq!(outcome.output.reply, Some(Reply::Done));
    assert!(outcome.output.event.is_none());
}

#[test]
fn a_nickname_that_another_user_reserved_or_uses_or_that_goes_to_two_users_is_a_conflict() {
    let mut rig = open();
    rig.apply(join(BOB, "bob"));
    assert_accepted(
        &mut rig,
        vec![named("carol@localhost", ADMIN, "thirdwitch")],
    );
    let dave = |nick: &str| named("dave@localhost", MEMBER, nick);
    let erin = |nick: &str| named("erin@localhost", OWNER, nick);

    for (items, refused) in [
        (vec![dave("thirdwitch")], 0),
        (vec![dave("bob")], 0),
        (vec![dave("alice")], 0),
        (vec![dave("hag"), erin("hag")], 1),
        (
            vec![dave("thirdwitch"), named("carol@localhost", ADMIN, "")],
            0,
        ),
        (vec![ban("bob@localhost", TREASON), dave("bob")], 1),
    ] {
        assert_refused(&mut rig, ALICE, &items, Reply::Conflict, Some(refused));
    }
    assert_accepted(&mut rig, vec![named("bob@localhost", MEMBER, "bob")]);
    assert_eq!(nick_of(&rig, "bob@localhost"), Some("bob"));
}

#[test]
fn a_request_can_release_a_nickname_and_then_give_it_to_another_user() {
    let (bob, carol) = ("bob@localhost", "carol@localhost");
    for release in [
        named(bob, MEMBER, ""),
        named(bob, MEMBER, "hag"),
        grant(bob, None),
        ban(bob, TREASON),
    ] {
        let mut rig = open();
        assert_accepted(&mut rig, vec![named(bob, MEMBER, "thirdwitch")]);
        assert_accepted(&mut rig, vec![release, named(carol, OWNER, "thirdwitch")]);
        assert_eq!(nick_of(&rig, carol), Some("thirdwitch"));
    }

    let mut rig = open();
    assert_accepted(
        &mut rig,
        vec![named(bob, MEMBER, "first"), named(carol, OWNER, "second")],
    );
    assert_accepted(
        &mut rig,
        vec![
            named(bob, MEMBER, ""),
            named(carol, OWNER, "first"),
            named(bob, MEMBER, "second"),
        ],
    );
    assert_eq!(
        (nick_of(&rig, bob), nick_of(&rig, carol)),
        (Some("second"), Some("first"))
    );
}

#[test]
fn the_last_item_with_a_nickname_decides_it_unless_the_affiliation_ended_since() {
    let bob = "bob@localhost";
    for (items, nick) in [
        (
            vec![named(bob, MEMBER, "first"), named(bob, MEMBER, "second")],
            Some("second"),
        ),
        (
            vec![named(bob, MEMBER, "first"), grant(bob, ADMIN)],
            Some("first"),
        ),
        (
            vec![
                named(bob, MEMBER, "first"),
                grant(bob, None),
                grant(bob, MEMBER),
            ],
            None,
        ),
    ] {
        let mut rig = open();
        assert_accepted(&mut rig, items);
        assert_eq!(nick_of(&rig, bob), nick);
    }
}

#[test]
fn a_nickname_outlives_changes_between_member_admin_and_owner_and_ends_with_the_affiliation() {
    let mut rig = open();
    let bob = "bob@localhost";
    assert_accepted(&mut rig, vec![named(bob, MEMBER, "thirdwitch")]);
    for affiliation in [ADMIN, OWNER, ADMIN, MEMBER, OWNER, MEMBER] {
        assert_accepted(&mut rig, vec![grant(bob, affiliation)]);
        assert_eq!(nick_of(&rig, bob), Some("thirdwitch"), "{affiliation:?}");
    }

    for affiliation in [MEMBER, ADMIN, OWNER] {
        for item in [
            grant(bob, None),
            named(bob, None, "thirdwitch"),
            ban(bob, TREASON),
            named(bob, Some(Affiliation::Outcast), "thirdwitch"),
        ] {
            assert_accepted(&mut rig, vec![named(bob, affiliation, "thirdwitch")]);
            assert_accepted(&mut rig, vec![item]);
            assert_eq!(nick_of(&rig, bob), None);
            assert_eq!(rig.room.kept.affiliations.reserved_by("thirdwitch"), None);
        }
        assert_accepted(&mut rig, vec![named(bob, affiliation, "thirdwitch")]);
        forgotten(&mut rig, &[bob]);
        assert_eq!(rig.room.kept.affiliations.reserved_by("thirdwitch"), None);
    }
}

#[test]
fn a_ban_of_the_holders_domain_does_not_release_the_nickname() {
    let mut rig = open();
    assert_accepted(&mut rig, vec![named("hag66@x.lit", MEMBER, "thirdwitch")]);
    assert_accepted(&mut rig, vec![ban("x.lit", TREASON)]);
    assert_eq!(nick_of(&rig, "hag66@x.lit"), Some("thirdwitch"));
    assert_eq!(rig.reply(join(BOB, "thirdwitch")), Some(Reply::Conflict));
    assert!(was_admitted(
        &rig.apply(join("hag66@x.lit/pda", "thirdwitch"))
    ));
}

#[test]
fn only_the_holder_joins_under_a_reserved_nickname_or_changes_to_it() {
    let mut rig = open();
    assert_accepted(&mut rig, vec![named("bob@localhost", MEMBER, "thirdwitch")]);
    let before = rig.snapshot();
    assert_eq!(rig.reply(join(CAROL, "thirdwitch")), Some(Reply::Conflict));
    assert_eq!(rig.snapshot(), before);
    assert_eq!(rig.metrics.joins(JoinOutcome::NicknameConflict), 1);

    rig.apply(join(CAROL, "carol"));
    let before = rig.snapshot();
    for change in [presence(CAROL, "thirdwitch"), join(CAROL, "thirdwitch")] {
        assert_eq!(rig.reply(change), Some(Reply::Conflict));
    }
    assert_eq!(rig.snapshot(), before);

    assert!(was_admitted(&rig.apply(join(BOB, "hag"))));
    assert!(was_admitted(&rig.apply(join(BOB_PHONE, "thirdwitch"))));
    let moved = rig.apply(presence(BOB, "thirdwitch"));
    assert!(
        matches!(moved.output.event, Some(Event::Moved { vacated: true, .. })),
        "the holder's sessions share the nickname"
    );
    assert_invariants(&rig.room);
    rig.apply(leave(BOB_PHONE));
    let renamed = rig.apply(presence(BOB, "hag"));
    assert!(matches!(renamed.output.event, Some(Event::Renamed { .. })));
    assert_invariants(&rig.room);
}

#[test]
fn a_refused_joiner_learns_of_no_reservation() {
    let mut rig = open();
    assert_accepted(
        &mut rig,
        vec![
            named("bob@localhost", MEMBER, "thirdwitch"),
            ban("dave@localhost", TREASON),
        ],
    );
    rig.apply(submit(ALICE, protect("cauldronburn")));
    for nick in ["thirdwitch", "free"] {
        assert_eq!(rig.reply(join(DAVE, nick)), Some(Reply::Forbidden));
        assert_eq!(rig.reply(join(CAROL, nick)), Some(Reply::NotAuthorized));
    }
    assert_eq!(
        rig.reply(join_giving(CAROL, "thirdwitch", "cauldronburn")),
        Some(Reply::Conflict)
    );
    rig.apply(submit(ALICE, members_only(true)));
    for nick in ["thirdwitch", "free"] {
        assert_eq!(
            rig.reply(join_giving(CAROL, nick, "cauldronburn")),
            Some(Reply::MembersOnly)
        );
    }
}

#[test]
fn a_nickname_needs_the_standing_that_grants_the_affiliation() {
    let mut rig = open();
    assert_accepted(
        &mut rig,
        vec![
            grant("bob@localhost", ADMIN),
            grant("carol@localhost", ADMIN),
            grant("dave@localhost", MEMBER),
        ],
    );
    for (real, jid, affiliation) in [
        (BOB, "alice@localhost", OWNER),
        (BOB, "bob@localhost", ADMIN),
        (BOB, "carol@localhost", ADMIN),
        (DAVE, "dave@localhost", MEMBER),
    ] {
        let items = [named(jid, affiliation, "alice")];
        assert_refused(&mut rig, real, &items, Reply::Forbidden, Some(0));
    }
    assert_eq!(
        rig.reply(set(
            BOB,
            vec![named("dave@localhost", MEMBER, "thirdwitch")]
        )),
        Some(Reply::Done)
    );
    assert_accepted(
        &mut rig,
        vec![
            named("alice@localhost", OWNER, "firstwitch"),
            named("bob@localhost", ADMIN, "secondwitch"),
        ],
    );
}

#[test]
fn a_members_nickname_counts_against_the_byte_budget_of_the_lists() {
    let mut rig = open();
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(2).unwrap();
    let jid = "bob@localhost";
    let nick = "n".repeat(2 * AFFILIATION_BYTES_PER_ENTRY - jid.len());
    assert_accepted(&mut rig, vec![named(jid, MEMBER, &nick)]);
    assert_refused(
        &mut rig,
        ALICE,
        &[named(jid, MEMBER, &format!("{nick}n"))],
        Reply::ResourceConstraint,
        None,
    );
    assert_refused(
        &mut rig,
        ALICE,
        &[grant("dave@localhost", MEMBER)],
        Reply::ResourceConstraint,
        None,
    );
    assert_accepted(
        &mut rig,
        vec![named(jid, ADMIN, ""), grant("dave@localhost", MEMBER)],
    );
}

#[test]
fn an_owners_nickname_counts_against_the_owner_bytes() {
    let mut rig = open();
    let nick = |index: usize, len: usize| format!("{index:02}{}", "n".repeat(len - 2));
    let jid = |index: usize| format!("{index:02}{}@localhost", "o".repeat(244));
    let (owner, longest) = (jid(0).len(), MAX_RESERVED_NICK_BYTES);
    let items = (0..7)
        .map(|index| named(&jid(index), OWNER, &nick(index, longest)))
        .collect();
    assert_accepted(&mut rig, items);
    let left = MAX_OWNER_BYTES - "alice@localhost".len() - 7 * (owner + longest) - owner;

    assert_refused(
        &mut rig,
        ALICE,
        &[named(&jid(7), OWNER, &nick(7, left + 1))],
        Reply::ResourceConstraint,
        None,
    );
    assert_accepted(&mut rig, vec![named(&jid(7), OWNER, &nick(7, left))]);
    let one = [named("alice@localhost", OWNER, "a")];
    assert_refused(&mut rig, ALICE, &one, Reply::ResourceConstraint, None);
    assert_accepted(
        &mut rig,
        vec![
            named(&jid(7), OWNER, ""),
            named("alice@localhost", OWNER, "alice"),
        ],
    );
}

#[test]
fn every_user_finds_only_their_own_reserved_nickname() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    let ask = |real: &str| info(real, InfoTarget::ReservedNick);
    assert_accepted(
        &mut rig,
        vec![
            named("alice@localhost", OWNER, "firstwitch"),
            named("bob@localhost", MEMBER, "thirdwitch"),
            ban("dave@localhost", TREASON),
        ],
    );
    assert_eq!(
        rig.reply(ask(BOB)),
        Some(Reply::ItemNotFound),
        "a locked room exists only for its owner"
    );
    rig.apply(unlock(ALICE));
    let reserved = |nick: &str| Some(Reply::ReservedNick(Some(nick.into())));
    for real in [ALICE, ALICE_PHONE] {
        assert_eq!(rig.reply(ask(real)), reserved("firstwitch"));
    }
    for real in [BOB, "bob@localhost"] {
        assert_eq!(rig.reply(ask(real)), reserved("thirdwitch"));
    }
    rig.apply(join(BOB, "hag"));
    assert_eq!(rig.reply(ask(BOB)), reserved("thirdwitch"));
    for real in [CAROL, DAVE] {
        assert_eq!(rig.reply(ask(real)), Some(Reply::ReservedNick(None)));
    }
    rig.apply(leave(ALICE));
    rig.apply(leave(BOB));
    assert_eq!(rig.reply(ask(ALICE)), Some(Reply::ItemNotFound));
}

#[test]
fn a_room_that_ends_releases_every_nickname() {
    let mut rig = open();
    assert_accepted(&mut rig, vec![named("bob@localhost", MEMBER, "thirdwitch")]);
    rig.apply(leave(ALICE));
    assert!(joined(&rig.apply(join(CAROL, "thirdwitch")).output).1);
    assert_invariants(&rig.room);
}

#[test]
fn a_queued_item_is_charged_its_nickname() {
    let queued = |item: AffiliationItem| {
        let kind = CommandKind::Affiliations {
            remote: false,
            items: vec![item],
        };
        command(ALICE, kind).queued_bytes()
    };
    let bob = "bob@localhost";
    let bare = COMMAND_BYTES + ALICE.len() + size_of::<AffiliationItem>() + bob.len();
    assert_eq!(queued(grant(bob, MEMBER)), bare);
    assert_eq!(queued(named(bob, MEMBER, "")), bare);
    assert_eq!(queued(named(bob, MEMBER, "thirdwitch")), bare + 10);
}

pub(super) fn row(jid: &str, affiliation: Listed, nick: Option<&str>) -> StoredAffiliation {
    StoredAffiliation {
        nick: nick.map(Into::into),
        ..stored(jid, affiliation, None)
    }
}

pub(super) fn persistent_world() -> World {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    world
}

pub(super) fn done(world: &World, items: Vec<AffiliationItem>) {
    world.send(set(ALICE, items)).unwrap();
    world.step();
    assert_eq!(world.outputs()[0].reply, Some(Reply::Done));
}

#[test]
fn a_persistent_room_stores_a_nickname_in_the_row_or_in_the_record_before_it_answers() {
    let world = persistent_world();
    let (alice, bob) = ("alice@localhost", "bob@localhost");
    let affiliations = |put| [Stored::Affiliations(ROOM.into(), put, Vec::new())];

    done(&world, vec![named(bob, MEMBER, "thirdwitch")]);
    assert_eq!(
        world.store.take(),
        affiliations(vec![row(bob, Listed::Member, Some("thirdwitch"))])
    );
    done(&world, vec![named(bob, MEMBER, "thirdwitch")]);
    done(&world, vec![grant(bob, MEMBER)]);
    assert!(world.store.take().is_empty(), "nothing changed");
    for nick in ["hag", "", "thirdwitch"] {
        done(&world, vec![named(bob, MEMBER, nick)]);
        let kept = Some(nick).filter(|nick| !nick.is_empty());
        assert_eq!(
            world.store.take(),
            affiliations(vec![row(bob, Listed::Member, kept)])
        );
    }
    done(&world, vec![grant(bob, ADMIN)]);
    assert_eq!(
        world.store.take(),
        affiliations(vec![row(bob, Listed::Admin, Some("thirdwitch"))])
    );

    let owners_and_lists = |world: &World| {
        let mut writes = world.store.take();
        assert_eq!(writes.len(), 1, "{writes:?}");
        match writes.pop() {
            Some(Stored::Put(_, record, Some(StoredLists::Change { put, delete }))) => {
                (record.owners, put, delete)
            }
            other => panic!("expected a record with its lists, got {other:?}"),
        }
    };
    done(&world, vec![named(alice, OWNER, "firstwitch")]);
    assert_eq!(
        owners_and_lists(&world),
        (
            vec![record_owner(alice, Some("firstwitch"))],
            Vec::new(),
            Vec::new()
        )
    );
    done(&world, vec![grant(bob, OWNER)]);
    assert_eq!(
        owners_and_lists(&world),
        (
            vec![
                record_owner(alice, Some("firstwitch")),
                record_owner(bob, Some("thirdwitch"))
            ],
            Vec::new(),
            vec![bob.into()]
        )
    );
    world
        .send(change_subject(ALICE, "<subject>Toil</subject>"))
        .unwrap();
    world.step();
    let writes = world.store.take();
    assert!(
        matches!(&writes[..], [Stored::Put(_, record, None)] if record.owners.len() == 2
            && record.owners.iter().all(|owner| owner.nick.is_some())),
        "another change keeps the nicknames: {writes:?}"
    );
    world.outputs();
    done(&world, vec![grant(bob, MEMBER)]);
    assert_eq!(
        owners_and_lists(&world),
        (
            vec![record_owner(alice, Some("firstwitch"))],
            vec![row(bob, Listed::Member, Some("thirdwitch"))],
            Vec::new()
        )
    );
}

#[test]
fn a_nickname_that_could_not_be_stored_is_not_reserved() {
    let world = persistent_world();
    world.store.failing.store(true, Ordering::Relaxed);
    world
        .send(set(
            ALICE,
            vec![named("bob@localhost", MEMBER, "thirdwitch")],
        ))
        .unwrap();
    world.send(join(CAROL, "thirdwitch")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(matches!(outputs[1].event, Some(Event::Joined { .. })));
}

#[test]
fn a_room_that_becomes_persistent_stores_every_nickname() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world
        .send(set(
            ALICE,
            vec![
                named("alice@localhost", OWNER, "firstwitch"),
                named("bob@localhost", ADMIN, "secondwitch"),
                grant("carol@localhost", MEMBER),
            ],
        ))
        .unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    let writes = world.store.take();
    let [Stored::Put(_, record, Some(StoredLists::Replace(rows)))] = &writes[..] else {
        panic!("expected one record with its lists: {writes:?}");
    };
    assert_eq!(
        record.owners,
        [record_owner("alice@localhost", Some("firstwitch"))]
    );
    assert_eq!(
        rows,
        &[
            row("bob@localhost", Listed::Admin, Some("secondwitch")),
            row("carol@localhost", Listed::Member, None),
        ]
    );
}

#[test]
fn a_restored_room_keeps_the_nicknames_of_its_record_and_rows() {
    let world = World::new(16, 8);
    let record = RoomRecord {
        owners: vec![
            record_owner("alice@localhost", Some("firstwitch")),
            record_owner("erin@localhost", None),
        ],
        holder: "alice@localhost".into(),
        config: RoomConfig {
            persistent: true,
            ..RoomConfig::default()
        },
        subject: None,
    };
    let lists = vec![
        row("bob@localhost", Listed::Member, Some("thirdwitch")),
        row("dave@localhost", Listed::Admin, Some("firstwitch")),
    ];
    world.registry.restore(ROOM, record, lists);

    for real in [ALICE, BOB, DAVE] {
        world.send(info(real, InfoTarget::ReservedNick)).unwrap();
    }
    world.send(join(CAROL, "thirdwitch")).unwrap();
    world.send(submit(ALICE, Submission::default())).unwrap();
    world.step();

    let outputs = world.outputs();
    let replies: Vec<_> = outputs.iter().map(|output| output.reply.clone()).collect();
    assert_eq!(
        replies,
        [
            Some(Reply::ReservedNick(Some("firstwitch".into()))),
            Some(Reply::ReservedNick(Some("thirdwitch".into()))),
            Some(Reply::ReservedNick(None)),
            Some(Reply::Conflict),
            Some(Reply::Done),
        ],
        "the first address with a repeated nickname keeps it"
    );
}

#[test]
fn a_deleted_account_releases_its_nickname_in_running_and_dormant_rooms() {
    for dormant in [false, true] {
        let world = persistent_world();
        done(
            &world,
            vec![
                named("bob@localhost", MEMBER, "thirdwitch"),
                named("carol@localhost", OWNER, "secondwitch"),
            ],
        );
        if dormant {
            world.send(leave(ALICE)).unwrap();
            world.step();
            world.outputs();
            assert!(world.registry.is_dormant(ROOM));
        }

        world.registry.forget("bob@localhost");
        world.registry.forget("carol@localhost");
        world.send(join(DAVE, "thirdwitch")).unwrap();
        world.send(presence(DAVE, "secondwitch")).unwrap();
        world.step();

        let outputs = world.outputs();
        assert!(
            outputs.iter().all(|output| output.reply.is_none()),
            "dormant: {dormant}"
        );
        assert!(
            outputs
                .iter()
                .any(|output| matches!(output.event, Some(Event::Renamed { .. }))),
            "dormant: {dormant}"
        );
    }
}

#[test]
fn revoking_the_holder_lets_another_user_take_the_nickname() {
    let mut rig = open();
    assert_accepted(&mut rig, vec![named("bob@localhost", MEMBER, "thirdwitch")]);
    rig.apply(join(CAROL, "carol"));
    rig.apply(affiliate(ALICE, "bob@localhost", None));
    assert_eq!(rig.reply(presence(CAROL, "thirdwitch")), None);
    assert_refused(
        &mut rig,
        ALICE,
        &[named("bob@localhost", MEMBER, "thirdwitch")],
        Reply::Conflict,
        Some(0),
    );
}
