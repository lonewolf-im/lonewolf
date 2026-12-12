// SPDX-License-Identifier: Apache-2.0

use super::affiliations::{affiliate, ban, forgotten, grant, set};
use super::{
    A, ALICE, BOB, CAROL, Rig, assert_invariants, forward_as, join, join_giving, leave, protect,
    reals, role_of, roles, submit, was_admitted,
};
use crate::muc::room::{
    Affiliation, AffiliationItem, Change, Event, Lapse, Outcome, Phase, Removal, Removed, Reply,
    Role, Submission,
};

const BOB_PHONE: &str = "bob@localhost/phone";
const DAVE: &str = "dave@localhost/desk";
const TREASON: &str = "Treason";
const NOT_WORTHY: &str = "Not so worthy";

pub(super) fn members_only(membersonly: bool) -> Submission {
    Submission {
        membersonly: Some(membersonly),
        ..Submission::default()
    }
}

fn revoke(jid: &str, reason: &str) -> AffiliationItem {
    AffiliationItem {
        reason: Some(reason.into()),
        ..grant(jid, None)
    }
}

pub(super) type Removals<'a> = Vec<(&'a str, Removal, Option<&'a str>)>;

pub(super) fn removals(removed: &[Removed]) -> Removals<'_> {
    removed
        .iter()
        .map(|removed| {
            (
                &*removed.occupant.member.real,
                removed.removal,
                removed.reason.as_deref(),
            )
        })
        .collect()
}

/// The removed visits, the regraded visits and the actor of an affiliation change.
pub(super) fn moderated(event: Option<&Event<A>>) -> (Removals<'_>, Vec<&str>, Option<&str>) {
    let Some(Event::Moderated {
        kicked,
        regraded,
        actor,
        ..
    }) = event
    else {
        panic!("expected an affiliation change");
    };
    let regraded = regraded
        .iter()
        .map(|regraded| &*regraded.occupant.member.real)
        .collect();
    (removals(kicked), regraded, actor.as_deref())
}

/// The removed visits and the remaining targets of a configuration change.
fn configured(outcome: &Outcome<A>) -> (Removals<'_>, Vec<&str>) {
    let Some(Event::Configured {
        removed, targets, ..
    }) = &outcome.output.event
    else {
        panic!("expected a configuration change");
    };
    (removals(removed), reals(targets))
}

/// Alice owns the members-only room and is in it, and bob is a member.
fn members_only_room() -> Rig {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig
}

#[test]
fn members_only_refusal_comes_after_the_ban_and_before_the_password_and_the_nick() {
    let mut rig = members_only_room();
    rig.apply(submit(ALICE, protect("cauldronburn")));
    rig.apply(set(ALICE, vec![ban("dave@localhost", TREASON)]));
    let before = rig.snapshot();
    for nick in ["carol", "alice"] {
        for password in ["wrong", "cauldronburn"] {
            assert_eq!(
                rig.reply(join_giving(CAROL, nick, password)),
                Some(Reply::RegistrationRequired),
                "{nick} {password}"
            );
            assert_eq!(
                rig.reply(join_giving(DAVE, nick, password)),
                Some(Reply::Forbidden),
                "{nick} {password}"
            );
        }
        assert_eq!(
            rig.reply(join(CAROL, nick)),
            Some(Reply::RegistrationRequired)
        );
    }
    assert_eq!(rig.snapshot(), before);
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::NotAuthorized));
    assert!(was_admitted(&rig.apply(join_giving(
        BOB,
        "bob",
        "cauldronburn"
    ))));
    assert_invariants(&rig.room);
}

#[test]
fn revoking_membership_removes_every_visit_of_the_user_with_321() {
    let mut rig = members_only_room();
    rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Member),
    ));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(BOB_PHONE, "phone"));

    let revoked = rig.apply(set(ALICE, vec![revoke("bob@localhost", NOT_WORTHY)]));
    assert_eq!(revoked.output.reply, Some(Reply::Done));
    assert_eq!(
        moderated(revoked.output.event.as_ref()),
        (
            vec![
                (BOB, Removal::Unaffiliated, Some(NOT_WORTHY)),
                (BOB_PHONE, Removal::Unaffiliated, Some(NOT_WORTHY)),
            ],
            vec![],
            Some("alice")
        )
    );
    let Some(Event::Moderated { targets, .. }) = &revoked.output.event else {
        panic!("expected an affiliation change");
    };
    assert_eq!(reals(targets), [ALICE, CAROL]);
    assert_eq!(
        rig.reply(join(BOB, "bob")),
        Some(Reply::RegistrationRequired)
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_set_that_bans_one_member_and_revokes_another_removes_each_for_its_own_cause() {
    let mut rig = members_only_room();
    rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Member),
    ));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));

    let changed = rig.apply(set(
        ALICE,
        vec![
            ban("bob@localhost", TREASON),
            grant("carol@localhost", None),
        ],
    ));
    assert_eq!(
        moderated(changed.output.event.as_ref()),
        (
            vec![
                (BOB, Removal::Banned, Some(TREASON)),
                (CAROL, Removal::Unaffiliated, None),
            ],
            vec![],
            Some("alice")
        )
    );
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::Forbidden));
    assert_eq!(
        rig.reply(join(CAROL, "carol")),
        Some(Reply::RegistrationRequired)
    );
    assert_invariants(&rig.room);
}

#[test]
fn an_admin_demoted_to_none_leaves_and_one_demoted_to_member_stays_as_participant() {
    let mut rig = members_only_room();
    rig.apply(set(
        ALICE,
        vec![
            grant("carol@localhost", Some(Affiliation::Admin)),
            grant("dave@localhost", Some(Affiliation::Admin)),
        ],
    ));
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(DAVE, "dave"));
    assert_eq!(role_of(&rig.room, DAVE), Some(Role::Moderator));

    let demoted = rig.apply(set(
        ALICE,
        vec![
            grant("carol@localhost", None),
            grant("dave@localhost", Some(Affiliation::Member)),
        ],
    ));
    assert_eq!(
        moderated(demoted.output.event.as_ref()),
        (
            vec![(CAROL, Removal::Unaffiliated, None)],
            vec![DAVE],
            Some("alice")
        )
    );
    assert_eq!(role_of(&rig.room, DAVE), Some(Role::Participant));
    assert_invariants(&rig.room);
}

#[test]
fn in_an_open_room_a_revoked_member_stays_with_updated_presence() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(join(BOB, "bob"));

    let revoked = rig.apply(set(ALICE, vec![revoke("bob@localhost", NOT_WORTHY)]));
    assert_eq!(
        moderated(revoked.output.event.as_ref()),
        (vec![], vec![BOB], Some("alice"))
    );
    let Some(Event::Moderated { regraded, .. }) = &revoked.output.event else {
        panic!("expected an affiliation change");
    };
    assert_eq!(regraded[0].occupant.member.affiliation, None);
    assert_eq!(regraded[0].reason.as_deref(), Some(NOT_WORTHY));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));
    assert_invariants(&rig.room);
}

#[test]
fn becoming_members_only_removes_every_occupant_without_an_affiliation() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(DAVE, "dave"));
    rig.apply(roles(ALICE, &[("dave", Some(Role::Moderator))]));
    assert_eq!(role_of(&rig.room, DAVE), Some(Role::Moderator));

    let closed = rig.apply(submit(ALICE, members_only(true)));
    assert_eq!(closed.output.reply, Some(Reply::Done));
    assert_eq!(closed.change, Change::Configured);
    assert_eq!(
        configured(&closed),
        (
            vec![
                (CAROL, Removal::MembersOnly, None),
                (DAVE, Removal::MembersOnly, None),
            ],
            vec![ALICE, BOB]
        )
    );
    let Some(Event::Configured { changes, .. }) = &closed.output.event else {
        panic!("expected a configuration change");
    };
    assert!(changes.closed && changes.other);
    assert_eq!(rig.room.occupants(), 2);
    assert_invariants(&rig.room);

    let reopened = rig.apply(submit(ALICE, members_only(false)));
    assert_eq!(configured(&reopened), (vec![], vec![ALICE, BOB]));
    let Some(Event::Configured { changes, .. }) = &reopened.output.event else {
        panic!("expected a configuration change");
    };
    assert!(!changes.closed && changes.other);
    assert!(was_admitted(&rig.apply(join(CAROL, "carol"))));
    assert_invariants(&rig.room);
}

#[test]
fn becoming_members_only_ends_the_forwarded_requests_of_the_removed_visits() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(forward_as(BOB, "carol", 1));
    rig.apply(forward_as(CAROL, "bob", 2));
    rig.apply(forward_as(ALICE, "bob", 3));

    let closed = rig.apply(submit(ALICE, members_only(true)));
    let Some(lapsed) = closed.output.lapsed else {
        panic!("expected lapsed requests");
    };
    assert_eq!(lapsed.cause, Lapse::Withdrawn);
    let requesters: Vec<&str> = lapsed
        .entries
        .iter()
        .map(|entry| &*entry.requester)
        .collect();
    assert_eq!(requesters, [BOB]);
    assert_eq!(rig.pending.lock().requesters(), [ALICE]);
    assert_invariants(&rig.room);
}

#[test]
fn a_switch_by_an_owner_outside_the_room_can_empty_and_end_a_temporary_room() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(CAROL, "carol"));
    rig.apply(leave(ALICE));

    let closed = rig.apply(submit(ALICE, members_only(true)));
    assert_eq!(closed.output.reply, Some(Reply::Done));
    assert_eq!(
        configured(&closed),
        (vec![(CAROL, Removal::MembersOnly, None)], vec![])
    );
    assert_eq!(rig.room.phase, Phase::Absent);
    assert_invariants(&rig.room);
}

#[test]
fn a_deleted_members_visits_are_removed_with_321_and_no_actor_in_a_members_only_room() {
    let mut rig = members_only_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB_PHONE, "phone"));

    let output = forgotten(&mut rig, &["bob@localhost"]);
    assert_eq!(
        moderated(output.event.as_ref()),
        (
            vec![
                (BOB, Removal::Unaffiliated, None),
                (BOB_PHONE, Removal::Unaffiliated, None),
            ],
            vec![],
            None
        )
    );
    assert_eq!(rig.room.occupants(), 1);
    assert_eq!(
        rig.reply(join(BOB, "bob")),
        Some(Reply::RegistrationRequired)
    );
}
