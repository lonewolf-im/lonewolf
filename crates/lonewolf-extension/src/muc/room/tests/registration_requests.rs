// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::affiliations::{affiliate, ban, forgotten, grant, set};
use super::members_only::{members_only, moderated};
use super::nicknames::{done, named, nick_of, open, persistent_world, row};
use super::{
    A, ALICE, ALICE_PHONE, BOB, CAROL, ROOM, Rig, Stored, World, assert_invariants, is_remote,
    join, leave, persistence, protect, reals, role_of, submit,
};
use crate::muc::metrics::RegistrationOutcome;
use crate::muc::register::{Decision, RegisterRequest};
use crate::muc::room::budget::COMMAND_BYTES;
use crate::muc::room::requesters::{
    MAX_REGISTRATION_REQUESTER_BYTES, MAX_REGISTRATION_REQUESTERS, REGISTRATION_REQUEST_INTERVAL,
};
use crate::muc::room::rows::Listed;
use crate::muc::room::{
    Affiliation, Change, Command, CommandKind, Event, Outcome, Reply, Role, Submission,
};

const DAVE: &str = "dave@localhost/desk";
const ERIN: &str = "erin@localhost/desk";
const HAG: &str = "hag66@x.lit/pda";
const HAG_BARE: &str = "hag66@x.lit";
const MEMBER: Option<Affiliation> = Some(Affiliation::Member);
const ADMIN: Option<Affiliation> = Some(Affiliation::Admin);

fn request(real: &str, nick: &str) -> CommandKind<A> {
    CommandKind::Register {
        real: real.into(),
        remote: is_remote(real),
        request: RegisterRequest::Reserve { nick: nick.into() },
    }
}

fn decide(real: &str, jid: &str, nick: &str, allow: bool) -> CommandKind<A> {
    CommandKind::RegisterDecision {
        real: real.into(),
        remote: is_remote(real),
        decision: Decision {
            jid: jid.into(),
            nick: nick.into(),
            allow,
        },
        local: jid.ends_with("@localhost"),
    }
}

pub(super) fn approve(real: &str, jid: &str, nick: &str) -> CommandKind<A> {
    decide(real, jid, nick, true)
}

/// The nickname, the requester and the approvers of a forwarded request, None when nothing is forwarded.
fn asked(outcome: &Outcome<A>) -> Option<(&str, &str, Vec<&str>)> {
    let Some(Event::RegistrationAsked {
        nick,
        requester,
        approvers,
    }) = &outcome.output.event
    else {
        return None;
    };
    Some((nick, requester, reals(approvers)))
}

fn forwards(rig: &mut Rig, real: &str, nick: &str) -> bool {
    let outcome = rig.apply(request(real, nick));
    assert_eq!(outcome.output.reply, Some(Reply::Done), "{real}");
    asked(&outcome).is_some()
}

/// Forwarded, dropped and rate-limited requests.
fn counted(rig: &Rig) -> [u64; 3] {
    [
        RegistrationOutcome::Forwarded,
        RegistrationOutcome::Dropped,
        RegistrationOutcome::RateLimited,
    ]
    .map(|outcome| rig.metrics.registrations(outcome))
}

fn guest(index: usize) -> String {
    format!("guest{index}@x.lit/pda")
}

fn fill(rig: &mut Rig) {
    for index in 0..MAX_REGISTRATION_REQUESTERS {
        assert!(forwards(rig, &guest(index), "hag"), "{index}");
    }
}

/// Applies `kind`, which must change neither the visits nor the lists, and returns its outcome.
fn unchanged(rig: &mut Rig, kind: CommandKind<A>) -> Outcome<A> {
    let before = (rig.snapshot(), format!("{:?}", rig.room.affiliations));
    let outcome = rig.apply(kind);
    let after = (rig.snapshot(), format!("{:?}", rig.room.affiliations));
    assert_eq!(after, before);
    outcome
}

/// Alice owns the room and is in it twice, bob is an admin, carol a member and dave a participant.
fn attended() -> Rig {
    let mut rig = open();
    rig.apply(set(
        ALICE,
        vec![
            grant("bob@localhost", ADMIN),
            grant("carol@localhost", MEMBER),
        ],
    ));
    for (real, nick) in [
        (ALICE_PHONE, "phone"),
        (BOB, "bob"),
        (CAROL, "carol"),
        (DAVE, "dave"),
    ] {
        rig.apply(join(real, nick));
    }
    rig
}

#[test]
fn a_request_reaches_every_owner_and_admin_session_and_nobody_else() {
    let mut rig = attended();
    for (real, bare) in [
        (HAG, HAG_BARE),
        (DAVE, "dave@localhost"),
        (ERIN, "erin@localhost"),
    ] {
        let outcome = unchanged(&mut rig, request(real, "thirdwitch"));
        assert_eq!(outcome.output.reply, Some(Reply::Done));
        assert_eq!(outcome.change, Change::None);
        assert_eq!(
            asked(&outcome),
            Some(("thirdwitch", bare, vec![ALICE, ALICE_PHONE, BOB])),
            "the request reserves nothing, so each user may ask for the same nickname"
        );
    }
    assert_eq!(counted(&rig), [3, 0, 0]);
}

#[test]
fn a_request_without_an_owner_or_admin_in_the_room_is_answered_alike_and_dropped() {
    let mut rig = attended();
    for real in [ALICE, ALICE_PHONE, BOB] {
        rig.apply(leave(real));
    }
    for index in 0..MAX_REGISTRATION_REQUESTERS {
        assert!(!forwards(&mut rig, &guest(index), "hag"));
    }
    assert!(!forwards(&mut rig, &guest(0), "hag"), "a repeat");
    assert_eq!(
        rig.reply(request(HAG, "hag")),
        Some(Reply::ResourceConstraint),
        "dropped requests take a place, or the refusal would tell that nobody is there"
    );
    assert_eq!(counted(&rig), [0, 8, 2]);
}

#[test]
fn a_user_is_forwarded_once_per_interval_whatever_the_session_or_the_nickname() {
    let mut rig = attended();
    assert!(forwards(&mut rig, HAG, "thirdwitch"));
    rig.now += Duration::from_millis(59_999);
    assert!(!forwards(&mut rig, HAG, "thirdwitch"));
    assert!(!forwards(&mut rig, "hag66@x.lit/laptop", "hag"));
    assert!(!forwards(&mut rig, HAG_BARE, "hag"));
    assert_eq!(counted(&rig), [1, 0, 3]);

    rig.now += Duration::from_millis(1);
    assert!(
        forwards(&mut rig, HAG, "thirdwitch"),
        "a repeat extends nothing"
    );
    assert_eq!(counted(&rig), [2, 0, 3]);
}

#[test]
fn a_ninth_user_within_the_interval_is_refused_until_a_place_is_free() {
    let mut rig = attended();
    assert!(forwards(&mut rig, &guest(0), "hag"));
    rig.now += Duration::from_secs(1);
    for index in 1..MAX_REGISTRATION_REQUESTERS {
        assert!(forwards(&mut rig, &guest(index), "hag"));
    }
    let ninth = rig.apply(request(HAG, "hag"));
    assert_eq!(ninth.output.reply, Some(Reply::ResourceConstraint));
    assert!(ninth.output.event.is_none());
    assert!(
        !forwards(&mut rig, &guest(1), "hag"),
        "a repeat is no refusal"
    );
    assert_eq!(counted(&rig), [8, 0, 2]);

    rig.now += Duration::from_secs(59);
    assert!(forwards(&mut rig, HAG, "hag"), "the oldest place is free");
    assert_eq!(
        rig.reply(request(ERIN, "hag")),
        Some(Reply::ResourceConstraint)
    );
    assert_eq!(
        rig.room.requesters.held().len(),
        MAX_REGISTRATION_REQUESTERS
    );

    rig.now += REGISTRATION_REQUEST_INTERVAL;
    assert!(forwards(&mut rig, ERIN, "hag"));
    assert_eq!(rig.room.requesters.held(), ["erin@localhost"]);
}

#[test]
fn the_recent_requesters_are_bounded_in_address_bytes() {
    let of = |len: usize| format!("{}@x.lit", "h".repeat(len - "@x.lit".len()));
    let mut rig = attended();
    assert!(forwards(
        &mut rig,
        &of(MAX_REGISTRATION_REQUESTER_BYTES - 20),
        "hag"
    ));
    assert_eq!(
        rig.reply(request(&of(21), "hag")),
        Some(Reply::ResourceConstraint)
    );
    assert!(forwards(&mut rig, &of(20), "hag"));
}

#[test]
fn a_nickname_reserved_for_another_user_is_a_conflict_and_takes_no_place() {
    let mut rig = attended();
    rig.apply(set(
        ALICE,
        vec![
            named("erin@localhost", MEMBER, "hag"),
            named("carol@localhost", MEMBER, "carol"),
        ],
    ));
    for nick in ["hag", "carol"] {
        let outcome = unchanged(&mut rig, request(HAG, nick));
        assert_eq!(outcome.output.reply, Some(Reply::Conflict), "{nick}");
        assert!(outcome.output.event.is_none(), "{nick}");
    }
    assert!(rig.room.requesters.held().is_empty());
    assert_eq!(counted(&rig), [0, 0, 0]);
}

#[test]
fn a_nickname_in_use_is_forwarded_like_a_free_one_and_refused_only_to_the_approver() {
    let mut rig = attended();
    rig.apply(submit(ALICE, members_only(true)));
    assert!(role_of(&rig.room, CAROL).is_some());
    for (real, nick) in [(HAG, "carol"), (ERIN, "free")] {
        let outcome = unchanged(&mut rig, request(real, nick));
        assert_eq!(outcome.output.reply, Some(Reply::Done), "{nick}");
        assert!(asked(&outcome).is_some(), "{nick}");
    }
    assert_eq!(counted(&rig), [2, 0, 0]);
    assert_eq!(
        unchanged(&mut rig, approve(ALICE, HAG_BARE, "carol"))
            .output
            .reply,
        Some(Reply::Conflict)
    );
    rig.apply(leave(CAROL));
    assert!(
        rig.apply(approve(ALICE, HAG_BARE, "carol"))
            .output
            .reply
            .is_none()
    );
    assert_eq!(nick_of(&rig, HAG_BARE), Some("carol"));
}

#[test]
fn an_empty_persistent_room_keeps_its_recent_requesters() {
    let mut rig = open();
    rig.apply(submit(ALICE, persistence(true)));
    fill(&mut rig);
    rig.apply(leave(ALICE));
    assert!(rig.sleep_and_wake());
    assert!(!forwards(&mut rig, &guest(0), "hag"));
    assert_eq!(
        rig.reply(request(HAG, "hag")),
        Some(Reply::ResourceConstraint)
    );
}

#[test]
fn a_room_forgets_its_recent_requesters_when_it_ends_and_those_whose_account_is_deleted() {
    let mut rig = open();
    for real in [DAVE, HAG] {
        assert!(forwards(&mut rig, real, "hag"));
    }
    forgotten(&mut rig, &["dave@localhost"]);
    assert_eq!(rig.room.requesters.held(), [HAG_BARE]);
    rig.apply(leave(ALICE));
    assert!(rig.room.requesters.held().is_empty());

    let mut rig = open();
    rig.apply(submit(ALICE, persistence(true)));
    for real in [DAVE, HAG] {
        assert!(forwards(&mut rig, real, "hag"));
    }
    rig.apply(leave(ALICE));
    let mut dormant = rig.room.take_dormant(rig.now).unwrap();
    dormant.forget("dave@localhost");
    assert_eq!(dormant.requesters.held(), [HAG_BARE]);
}

#[test]
fn only_an_owner_or_admin_decides_whether_or_not_in_the_room() {
    let mut rig = Rig::new();
    assert_eq!(
        rig.reply(approve(ALICE, HAG_BARE, "thirdwitch")),
        Some(Reply::ItemNotFound),
        "no room"
    );
    rig.apply(join(ALICE, "alice"));
    rig.apply(set(ALICE, vec![grant("bob@localhost", ADMIN)]));
    for real in [BOB, CAROL] {
        for allow in [true, false] {
            assert_eq!(
                rig.reply(decide(real, HAG_BARE, "thirdwitch", allow)),
                Some(Reply::ItemNotFound),
                "{real} must not learn of a locked room"
            );
        }
    }

    let mut rig = attended();
    for real in [CAROL, DAVE, ERIN, HAG] {
        for allow in [true, false] {
            let outcome = unchanged(&mut rig, decide(real, HAG_BARE, "thirdwitch", allow));
            assert_eq!(outcome.output.reply, Some(Reply::Forbidden), "{real}");
            assert!(outcome.output.event.is_none());
        }
    }
    rig.apply(leave(BOB));
    for (approver, jid, nick) in [
        (ALICE, HAG_BARE, "thirdwitch"),
        (BOB, "erin@localhost", "fourthwitch"),
    ] {
        assert!(rig.apply(approve(approver, jid, nick)).output.is_empty());
        assert_eq!(rig.room.affiliations.own(jid), MEMBER);
        assert_eq!(nick_of(&rig, jid), Some(nick));
        assert_invariants(&rig.room);
    }
}

#[test]
fn a_decision_is_judged_by_the_affiliation_held_when_it_arrives() {
    let mut rig = attended();
    assert!(forwards(&mut rig, HAG, "thirdwitch"));
    rig.apply(affiliate(ALICE, "bob@localhost", None));
    let late = unchanged(&mut rig, approve(BOB, HAG_BARE, "thirdwitch"));
    assert_eq!(late.output.reply, Some(Reply::Forbidden));
}

#[test]
fn a_denial_changes_and_sends_nothing() {
    let mut rig = attended();
    assert!(forwards(&mut rig, DAVE, "thirdwitch"));
    let denied = unchanged(
        &mut rig,
        decide(ALICE, "dave@localhost", "thirdwitch", false),
    );
    assert!(denied.output.is_empty());
}

#[test]
fn an_approval_of_a_user_with_an_affiliation_or_under_a_ban_changes_and_sends_nothing() {
    let mut rig = attended();
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(approve(ALICE, HAG_BARE, "thirdwitch"));
    rig.apply(set(
        ALICE,
        vec![
            ban("erin@localhost", "Treason"),
            ban("montague.lit", "Treason"),
        ],
    ));
    for (case, jid) in [
        ("a second approval", HAG_BARE),
        ("the owner", "alice@localhost"),
        ("an admin", "bob@localhost"),
        ("a member", "carol@localhost"),
        ("a banned user", "erin@localhost"),
        ("a user of a banned domain", "romeo@montague.lit"),
    ] {
        let outcome = unchanged(&mut rig, approve(BOB, jid, "hag"));
        assert!(outcome.output.is_empty(), "{case}");
    }
}

#[test]
fn an_approval_refused_like_a_member_list_change_names_no_item() {
    let mut rig = attended();
    rig.apply(set(ALICE, vec![named("erin@localhost", MEMBER, "hag")]));
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(3).unwrap();
    for (nick, reply) in [
        ("hag", Reply::Conflict),
        ("dave", Reply::Conflict),
        ("thirdwitch", Reply::ResourceConstraint),
    ] {
        let outcome = unchanged(&mut rig, approve(ALICE, HAG_BARE, nick));
        assert_eq!(outcome.output.reply, Some(reply), "{nick}");
        assert_eq!(outcome.output.refused, None, "{nick}");
        assert!(outcome.output.event.is_none(), "{nick}");
    }
}

#[test]
fn an_approved_occupant_is_regraded_before_every_occupant() {
    let mut rig = attended();
    rig.apply(submit(
        ALICE,
        Submission {
            moderated: Some(true),
            ..Submission::default()
        },
    ));
    rig.apply(join(ERIN, "erin"));
    assert_eq!(role_of(&rig.room, ERIN), Some(Role::Visitor));

    let outcome = rig.apply(approve(BOB, "erin@localhost", "erin"));
    assert_eq!(outcome.output.reply, None);
    assert_eq!(outcome.change, Change::Moderated);
    assert_eq!(
        moderated(outcome.output.event.as_ref()),
        (Vec::new(), vec![ERIN], Some("bob"))
    );
    let Some(Event::Moderated { targets, .. }) = &outcome.output.event else {
        unreachable!();
    };
    assert_eq!(reals(targets), [ALICE, ALICE_PHONE, BOB, CAROL, DAVE, ERIN]);
    assert_eq!(role_of(&rig.room, ERIN), Some(Role::Participant));
    assert!(outcome.output.invited.is_none(), "an open room");
    assert_invariants(&rig.room);
}

#[test]
fn a_members_only_room_invites_the_approved_user_in_the_name_of_the_approver() {
    let mut rig = attended();
    rig.apply(submit(
        ALICE,
        Submission {
            membersonly: Some(true),
            ..protect("cauldronburn")
        },
    ));
    rig.apply(leave(BOB));
    let outcome = rig.apply(approve(BOB, HAG_BARE, "thirdwitch"));
    assert_eq!(outcome.output.reply, None);
    assert!(outcome.output.event.is_none(), "no occupant is told");
    let invited = outcome.output.invited.as_ref().unwrap();
    assert_eq!(&*invited.inviter, "bob@localhost");
    assert_eq!(
        invited
            .invites
            .iter()
            .map(|invite| (&*invite.to, invite.local, invite.reason.as_deref()))
            .collect::<Vec<_>>(),
        [(HAG_BARE, false, None)]
    );
    assert_eq!(
        invited.password.as_ref().map(|password| password.as_str()),
        Some("cauldronburn")
    );
}

fn step(world: &World, kind: CommandKind<A>) -> (Option<Option<Reply>>, Vec<Stored>) {
    world.send(kind).unwrap();
    world.step();
    let replies = world.outputs();
    (
        replies.first().map(|output| output.reply.clone()),
        world.store.take(),
    )
}

#[test]
fn a_persistent_room_stores_an_approved_member_and_nothing_else() {
    let world = persistent_world();
    done(&world, vec![named("bob@localhost", MEMBER, "hag")]);
    world.store.take();
    for (case, kind, reply) in [
        (
            "a request",
            request(HAG, "thirdwitch"),
            Some(Some(Reply::Done)),
        ),
        (
            "a denial",
            decide(ALICE, HAG_BARE, "thirdwitch", false),
            None,
        ),
        (
            "a stranger's approval",
            approve(CAROL, HAG_BARE, "thirdwitch"),
            Some(Some(Reply::Forbidden)),
        ),
        (
            "a taken nickname",
            approve(ALICE, HAG_BARE, "hag"),
            Some(Some(Reply::Conflict)),
        ),
        (
            "a member",
            approve(ALICE, "bob@localhost", "thirdwitch"),
            None,
        ),
    ] {
        assert_eq!(step(&world, kind), (reply, Vec::new()), "{case}");
    }

    let approval = || approve(ALICE, HAG_BARE, "thirdwitch");
    let rows = vec![row(HAG_BARE, Listed::Member, Some("thirdwitch"))];
    assert_eq!(
        step(&world, approval()),
        (
            None,
            vec![Stored::Affiliations(ROOM.into(), rows, Vec::new())]
        )
    );
    assert_eq!(step(&world, approval()), (None, Vec::new()), "a second one");
}

#[test]
fn an_approval_that_could_not_be_stored_changes_nothing() {
    let world = persistent_world();
    world.send(submit(ALICE, members_only(true))).unwrap();
    world.step();
    world.outputs();
    world.store.failing.store(true, Ordering::Relaxed);
    world.send(approve(ALICE, HAG_BARE, "thirdwitch")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(outputs[0].invited.is_none(), "nobody is invited");

    world.store.failing.store(false, Ordering::Relaxed);
    let (reply, _) = step(&world, join(HAG, "thirdwitch"));
    assert_eq!(reply, Some(Some(Reply::RegistrationRequired)));
}

#[test]
fn a_queued_decision_is_charged_its_nickname_and_address() {
    let command = Command::<A> {
        request: None,
        kind: approve(ALICE, HAG_BARE, "thirdwitch"),
        charge: None,
    };
    assert_eq!(
        command.queued_bytes(),
        COMMAND_BYTES + ALICE.len() + HAG_BARE.len() + "thirdwitch".len()
    );
}
