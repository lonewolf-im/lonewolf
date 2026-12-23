// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use super::affiliations::{affiliate, ban, forgotten, grant, set};
use super::members_only::{members_only, moderated};
use super::{
    A, ALICE, BOB, CAROL, Rig, Stored, World, assert_invariants, command, is_remote, join, leave,
    limits, persistence, protect, submit, unlock,
};
use crate::muc::invite::Invitation;
use crate::muc::metrics::InvitationOutcome;
use crate::muc::room::budget::COMMAND_BYTES;
use crate::muc::room::invitations::{
    INVITATION_BUDGET, INVITATION_REFILL, MAX_REMEMBERED_INVITATION_BYTES,
    MAX_REMEMBERED_INVITATIONS,
};
use crate::muc::room::rows::Listed;
use crate::muc::room::{
    Affiliation, AffiliationItem, Command, CommandKind, Event, Invited, Outcome, Phase, Removal,
    Reply, StoredAffiliation, Submission,
};

pub(super) const DAVE: &str = "dave@localhost";
const ERIN: &str = "erin@localhost";
const HECATE: &str = "hecate@shakespeare.lit";
const TREASON: &str = "Treason";

fn invitee(to: &str) -> Invitation {
    Invitation {
        to: to.into(),
        local: to.ends_with("@localhost"),
        reason: None,
        continues: None,
    }
}

pub(super) fn invite(real: &str, to: &[&str]) -> Command<A> {
    let kind = CommandKind::Invite {
        remote: is_remote(real),
        invites: to.iter().map(|to| invitee(to)).collect(),
    };
    command(real, kind)
}

fn decline(real: &str, to: &str) -> Command<A> {
    let kind = CommandKind::Decline {
        to: to.into(),
        reason: None,
    };
    command(real, kind)
}

pub(super) fn invites_allowed(allowinvites: bool) -> Submission {
    Submission {
        allowinvites: Some(allowinvites),
        ..Submission::default()
    }
}

/// The inviter, the invitees and the password of the invitations an outcome sends.
pub(super) fn invited(outcome: &Outcome<A>) -> Option<(&str, Vec<&str>, Option<&str>)> {
    let Invited {
        inviter,
        invites,
        password,
    } = outcome.output.invited.as_ref()?;
    Some((
        inviter,
        invites.iter().map(|invite| &*invite.to).collect(),
        password.as_ref().map(|password| password.as_str()),
    ))
}

fn declined(outcome: &Outcome<A>) -> Option<(&str, &str)> {
    let Some(Event::Declined {
        invitee, inviter, ..
    }) = &outcome.output.event
    else {
        return None;
    };
    Some((invitee, inviter))
}

/// Alice owns the open room and is in it, and bob is a participant.
fn room_with_bob() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig
}

#[test]
fn an_invitation_needs_an_open_room_and_a_visit() {
    let mut rig = Rig::new();
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE])),
        Some(Reply::ItemNotFound),
        "no room"
    );
    rig.apply(join(ALICE, "alice"));
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE])),
        Some(Reply::ItemNotFound),
        "a locked room"
    );
    rig.apply(unlock(ALICE));
    assert_eq!(rig.reply(invite(BOB, &[DAVE])), Some(Reply::NotOccupant));
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Admin)));
    assert_eq!(
        rig.reply(invite(BOB, &[DAVE])),
        Some(Reply::NotOccupant),
        "an admin outside the room"
    );
    assert!(rig.room.kept.invitations.remembered().is_empty());
}

#[test]
fn only_owners_and_admins_invite_until_the_room_allows_every_occupant() {
    let mut rig = room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Admin),
    ));
    assert_eq!(rig.reply(invite(BOB, &[DAVE])), Some(Reply::Forbidden));
    assert!(rig.room.kept.invitations.remembered().is_empty());

    let by_owner = rig.apply(invite(ALICE, &[DAVE]));
    assert_eq!(by_owner.output.reply, None, "the inviter gets no answer");
    assert_eq!(
        invited(&by_owner),
        Some(("alice@localhost", vec![DAVE], None))
    );
    let by_admin = rig.apply(invite(CAROL, &[ERIN]));
    assert_eq!(
        invited(&by_admin),
        Some(("carol@localhost", vec![ERIN], None))
    );

    rig.apply(submit(ALICE, invites_allowed(true)));
    let by_participant = rig.apply(invite(BOB, &[HECATE]));
    assert_eq!(by_participant.output.reply, None);
    assert_eq!(
        invited(&by_participant),
        Some(("bob@localhost", vec![HECATE], None))
    );
    assert_eq!(
        rig.room.kept.invitations.remembered(),
        [
            (DAVE, "alice@localhost"),
            (ERIN, "carol@localhost"),
            (HECATE, "bob@localhost"),
        ]
    );
    assert_invariants(&rig.room);
}

#[test]
fn the_budget_refuses_a_request_it_cannot_cover_whole_and_regains_one_invitation_per_period() {
    let mut rig = room_with_bob();
    let invitees: Vec<String> = (0..=INVITATION_BUDGET)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    let names: Vec<&str> = invitees.iter().map(String::as_str).collect();
    let (first, rest) = names.split_at(16);
    assert!(invited(&rig.apply(invite(ALICE, first))).is_some());
    rig.now += INVITATION_REFILL / 2;
    let (second, extra) = rest.split_at(16);
    assert!(invited(&rig.apply(invite(ALICE, second))).is_some());
    let remembered = rig.room.kept.invitations.remembered().len();

    let refused = rig.apply(invite(ALICE, extra));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(invited(&refused), None);
    assert_eq!(rig.room.kept.invitations.remembered().len(), remembered);
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 32);
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 1);

    rig.now += INVITATION_REFILL / 2;
    assert!(
        invited(&rig.apply(invite(ALICE, extra))).is_some(),
        "the first invitation is regained a period after it was taken"
    );
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE])),
        Some(Reply::ResourceConstraint)
    );
    rig.now += INVITATION_REFILL
        .checked_sub(Duration::from_nanos(1))
        .unwrap();
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE])),
        Some(Reply::ResourceConstraint)
    );
    rig.now += Duration::from_nanos(1);
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE, ERIN])),
        Some(Reply::ResourceConstraint),
        "one period regains one invitation"
    );
    assert!(invited(&rig.apply(invite(ALICE, &[DAVE]))).is_some());

    rig.now += INVITATION_REFILL * INVITATION_BUDGET;
    assert!(invited(&rig.apply(invite(ALICE, first))).is_some());
    assert!(invited(&rig.apply(invite(ALICE, second))).is_some());
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 66);
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 5);
}

#[test]
fn a_members_only_room_makes_each_invitee_a_member_and_an_open_room_changes_no_list() {
    let mut rig = room_with_bob();
    let before = rig.room.kept.affiliations.entries();
    assert!(invited(&rig.apply(invite(ALICE, &[DAVE, HECATE]))).is_some());
    assert_eq!(rig.room.kept.affiliations.entries(), before);

    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Admin),
    ));
    let outcome = rig.apply(invite(ALICE, &[DAVE, HECATE, DAVE, "carol@localhost"]));
    assert_eq!(
        invited(&outcome),
        Some((
            "alice@localhost",
            vec![DAVE, HECATE, DAVE, "carol@localhost"],
            None
        ))
    );
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
    assert_eq!(
        rig.room.kept.affiliations.of(HECATE),
        Some(Affiliation::Member)
    );
    assert_eq!(
        rig.room.kept.affiliations.of("carol@localhost"),
        Some(Affiliation::Admin),
        "an invitation never lowers an affiliation"
    );
    assert_eq!(
        rig.room
            .kept
            .invitations
            .remembered()
            .iter()
            .filter(|(invitee, _)| *invitee == DAVE)
            .count(),
        1,
        "an invitee is remembered once"
    );
    assert!(super::was_admitted(
        &rig.apply(join("dave@localhost/desk", "dave"))
    ));
    assert_invariants(&rig.room);
}

#[test]
fn a_full_member_list_refuses_the_whole_request() {
    let mut rig = Rig::new();
    rig.limits = super::Limits {
        max_affiliations_per_room: 1.try_into().unwrap(),
        ..limits(16, 256)
    };
    rig.open_room();
    rig.apply(submit(ALICE, members_only(true)));
    let before = rig.snapshot();
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE, ERIN])),
        Some(Reply::ResourceConstraint)
    );
    assert_eq!(rig.snapshot(), before);
    assert!(rig.room.kept.invitations.remembered().is_empty());
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 0);
    assert!(invited(&rig.apply(invite(ALICE, &[DAVE, DAVE]))).is_some());
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
}

#[test]
fn a_full_member_list_refuses_banned_and_affiliated_invitees_like_anyone_else() {
    let mut rig = Rig::new();
    rig.limits = super::Limits {
        max_affiliations_per_room: 2.try_into().unwrap(),
        ..limits(16, 256)
    };
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(set(
        ALICE,
        vec![
            ban(DAVE, TREASON),
            grant("bob@localhost", Some(Affiliation::Member)),
        ],
    ));
    rig.apply(submit(
        ALICE,
        Submission {
            membersonly: Some(true),
            ..invites_allowed(true)
        },
    ));
    for invitee in [DAVE, "bob@localhost", "alice@localhost", ERIN] {
        assert_eq!(
            rig.reply(invite(BOB, &[invitee])),
            Some(Reply::ResourceConstraint),
            "{invitee}"
        );
    }
}

#[test]
fn a_banned_invitee_gets_nothing_and_the_inviter_no_error() {
    let mut rig = room_with_bob();
    rig.apply(set(
        ALICE,
        vec![
            ban(DAVE, TREASON),
            ban("shakespeare.lit", TREASON),
            grant("witch@shakespeare.lit", Some(Affiliation::Member)),
        ],
    ));
    rig.apply(submit(ALICE, members_only(true)));
    let before = rig.snapshot();
    let all_banned = rig.apply(invite(ALICE, &[DAVE, HECATE]));
    assert_eq!(all_banned.output.reply, None);
    assert_eq!(invited(&all_banned), None);
    assert_eq!(rig.snapshot(), before);
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 0);
    for real in ["dave@localhost/desk", "hecate@shakespeare.lit/torch"] {
        assert_eq!(
            rig.reply(decline(real, "alice@localhost")),
            Some(Reply::ItemNotFound),
            "{real} was sent nothing to decline"
        );
    }

    let mixed = rig.apply(invite(ALICE, &[DAVE, ERIN, "witch@shakespeare.lit"]));
    assert_eq!(mixed.output.reply, None);
    assert_eq!(
        invited(&mixed),
        Some(("alice@localhost", vec![ERIN, "witch@shakespeare.lit"], None))
    );
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Outcast)
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 2);
}

#[test]
fn a_banned_invitee_takes_from_the_budget_like_any_other() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, invites_allowed(true)));
    rig.apply(set(ALICE, vec![ban(DAVE, TREASON)]));
    let invitees: Vec<String> = (1..INVITATION_BUDGET)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    for batch in invitees.chunks(16) {
        let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
        assert!(invited(&rig.apply(invite(BOB, &batch))).is_some());
    }
    let banned = rig.apply(invite(BOB, &[DAVE]));
    assert_eq!(banned.output.reply, None);
    assert_eq!(invited(&banned), None);
    for inviter in [BOB, ALICE] {
        for invitee in [DAVE, ERIN] {
            assert_eq!(
                rig.reply(invite(inviter, &[invitee])),
                Some(Reply::ResourceConstraint),
                "{inviter} {invitee}"
            );
        }
    }
    assert_eq!(
        rig.metrics.invited(InvitationOutcome::Sent),
        u64::from(INVITATION_BUDGET - 1)
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 4);
}

#[test]
fn a_protected_room_sends_its_password_with_each_invitation() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, protect("cauldronburn")));
    assert_eq!(
        invited(&rig.apply(invite(ALICE, &[DAVE, ERIN]))),
        Some(("alice@localhost", vec![DAVE, ERIN], Some("cauldronburn")))
    );
}

#[test]
fn a_decline_is_relayed_once_and_only_to_the_inviter_the_room_remembers() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, invites_allowed(true)));
    rig.apply(invite(ALICE, &[DAVE]));
    rig.apply(invite(BOB, &[ERIN]));

    assert_eq!(
        rig.reply(decline("dave@localhost/desk", "bob@localhost")),
        Some(Reply::ItemNotFound),
        "bob did not invite dave"
    );
    assert_eq!(
        rig.reply(decline("hecate@shakespeare.lit/torch", "alice@localhost")),
        Some(Reply::ItemNotFound),
        "nobody invited hecate"
    );
    let relayed = rig.apply(decline("dave@localhost/phone", "alice@localhost"));
    assert_eq!(relayed.output.reply, None);
    assert_eq!(declined(&relayed), Some((DAVE, "alice@localhost")));
    assert_eq!(
        rig.reply(decline("dave@localhost/desk", "alice@localhost")),
        Some(Reply::ItemNotFound),
        "a decline is relayed once"
    );
    assert_eq!(
        rig.room.kept.invitations.remembered(),
        [(ERIN, "bob@localhost")]
    );
    assert_eq!(
        declined(&rig.apply(decline("erin@localhost/desk", "bob@localhost"))),
        Some((ERIN, "bob@localhost"))
    );
}

#[test]
fn a_decline_keeps_the_membership_the_invitation_gave() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(invite(ALICE, &[DAVE]));
    assert!(declined(&rig.apply(decline("dave@localhost/desk", "alice@localhost"))).is_some());
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
}

#[test]
fn a_later_invitation_replaces_the_earlier_one_and_the_oldest_is_forgotten_beyond_the_bound() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, invites_allowed(true)));
    rig.apply(invite(ALICE, &[DAVE]));
    rig.apply(invite(BOB, &[DAVE]));
    assert_eq!(
        rig.room.kept.invitations.remembered(),
        [(DAVE, "bob@localhost")]
    );
    assert_eq!(
        rig.reply(decline("dave@localhost/desk", "alice@localhost")),
        Some(Reply::ItemNotFound)
    );

    let invitees: Vec<String> = (0..MAX_REMEMBERED_INVITATIONS)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    for batch in invitees.chunks(16) {
        rig.now += INVITATION_REFILL * INVITATION_BUDGET;
        let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
        assert!(invited(&rig.apply(invite(ALICE, &batch))).is_some());
    }
    let remembered = rig.room.kept.invitations.remembered();
    assert_eq!(remembered.len(), MAX_REMEMBERED_INVITATIONS);
    assert_eq!(remembered[0].0, "guest0@localhost");
    assert!(!remembered.iter().any(|(invitee, _)| *invitee == DAVE));
    assert_eq!(
        rig.reply(decline("dave@localhost/desk", "bob@localhost")),
        Some(Reply::ItemNotFound)
    );
}

#[test]
fn a_banned_invitee_pushes_out_an_older_invitation_like_any_other() {
    let helper = "witch@shakespeare.lit";
    let invitees: Vec<String> = (1..MAX_REMEMBERED_INVITATIONS)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    let mut replies = Vec::new();
    for banned in [false, true] {
        let mut rig = room_with_bob();
        rig.apply(submit(ALICE, invites_allowed(true)));
        if banned {
            rig.apply(set(ALICE, vec![ban(DAVE, TREASON)]));
        }
        rig.apply(invite(BOB, &[helper]));
        for batch in invitees.chunks(16) {
            rig.now += INVITATION_REFILL * INVITATION_BUDGET;
            let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
            rig.apply(invite(BOB, &batch));
        }
        rig.apply(invite(BOB, &[DAVE]));
        assert_eq!(
            rig.room.kept.invitations.remembered().len(),
            MAX_REMEMBERED_INVITATIONS
        );
        replies.push(rig.reply(decline("witch@shakespeare.lit/broom", "bob@localhost")));
    }
    assert_eq!(
        replies,
        [Some(Reply::ItemNotFound), Some(Reply::ItemNotFound)]
    );
}

#[test]
fn the_remembered_invitations_are_bounded_by_their_bytes() {
    let mut rig = room_with_bob();
    let invitees: Vec<String> = (0..16)
        .map(|index| format!("{index:0>1000}@localhost"))
        .collect();
    let names: Vec<&str> = invitees.iter().map(String::as_str).collect();
    assert!(invited(&rig.apply(invite(ALICE, &names))).is_some());
    let entry = names[0].len() + "alice@localhost".len();
    let kept = MAX_REMEMBERED_INVITATION_BYTES / entry;
    let remembered = rig.room.kept.invitations.remembered();
    assert_eq!(remembered.len(), kept);
    assert_eq!(remembered[0].0, names[16 - kept]);
    assert_eq!(rig.room.kept.invitations.bytes(), kept * entry);

    let latest = format!("{}/desk", names[15]);
    assert!(declined(&rig.apply(decline(&latest, "alice@localhost"))).is_some());
    assert_eq!(rig.room.kept.invitations.bytes(), (kept - 1) * entry);
}

#[test]
fn a_deleted_account_takes_the_invitations_to_and_from_it_away() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, invites_allowed(true)));
    rig.apply(invite(BOB, &[DAVE]));
    rig.apply(invite(ALICE, &[ERIN, HECATE]));
    forgotten(&mut rig, &["bob@localhost", ERIN]);
    assert_eq!(
        rig.room.kept.invitations.remembered(),
        [(HECATE, "alice@localhost")]
    );
    assert_eq!(
        rig.room.kept.invitations.bytes(),
        HECATE.len() + "alice@localhost".len()
    );
    assert_eq!(
        rig.reply(decline("dave@localhost/desk", "bob@localhost")),
        Some(Reply::ItemNotFound)
    );
}

#[test]
fn invitations_and_the_budget_of_the_room_end_with_it_but_not_the_budget_of_the_sender() {
    let mut rig = room_with_bob();
    let invitees: Vec<String> = (0..INVITATION_BUDGET)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    for batch in invitees.chunks(16) {
        let batch: Vec<&str> = batch.iter().map(String::as_str).collect();
        rig.apply(invite(ALICE, &batch));
    }
    rig.apply(leave(BOB));
    rig.apply(leave(ALICE));
    rig.open_room();
    rig.apply(submit(ALICE, invites_allowed(true)));
    rig.apply(join(BOB, "bob"));
    assert!(rig.room.kept.invitations.remembered().is_empty());
    let refused = rig.apply(invite(ALICE, &[DAVE]));
    assert_eq!(refused.output.reply, Some(Reply::ResourceConstraint));
    assert_eq!(invited(&refused), None);
    assert!(invited(&rig.apply(invite(BOB, &[DAVE]))).is_some());
    assert_eq!(
        rig.reply(decline("guest0@localhost/desk", "alice@localhost")),
        Some(Reply::ItemNotFound)
    );
}

pub(super) fn member(jid: &str, reason: Option<&str>) -> AffiliationItem {
    AffiliationItem {
        reason: reason.map(Arc::from),
        ..grant(jid, Some(Affiliation::Member))
    }
}

/// Alice owns the persistent members-only room, which is empty.
fn empty_members_only_room() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(
        ALICE,
        Submission {
            membersonly: Some(true),
            ..persistence(true)
        },
    ));
    rig.apply(leave(ALICE));
    rig
}

#[test]
fn a_dormant_room_keeps_its_invitations_and_their_budget() {
    let mut rig = empty_members_only_room();
    rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Admin),
    ));
    let invitees: Vec<String> = (1..INVITATION_BUDGET)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    let items = invitees.iter().map(|jid| member(jid, None)).collect();
    assert!(invited(&rig.apply(set(ALICE, items))).is_some());
    assert!(rig.sleep_and_wake());

    let outcome = rig.apply(set(CAROL, vec![member(DAVE, None), member(ERIN, None)]));
    assert_eq!(
        invited(&outcome),
        Some(("carol@localhost", vec![DAVE], None)),
        "one invitation was left"
    );
    assert!(rig.sleep_and_wake());
    assert_eq!(
        declined(&rig.apply(decline("dave@localhost/desk", "carol@localhost"))),
        Some((DAVE, "carol@localhost"))
    );
}

#[test]
fn a_deleted_account_takes_the_invitations_of_a_dormant_room_away() {
    let mut rig = empty_members_only_room();
    rig.apply(set(ALICE, vec![member(DAVE, None), member(ERIN, None)]));
    let mut dormant = rig.room.take_dormant(rig.now).unwrap();
    dormant.forget(&[DAVE]);
    assert_eq!(
        dormant.invitations.remembered(),
        [(ERIN, "alice@localhost")]
    );
}

#[test]
fn a_members_only_room_invites_each_new_member_from_the_bare_address_of_the_requester() {
    let mut rig = room_with_bob();
    rig.apply(submit(
        ALICE,
        Submission {
            membersonly: Some(true),
            ..protect("cauldronburn")
        },
    ));
    rig.apply(set(
        ALICE,
        vec![
            grant("carol@localhost", Some(Affiliation::Admin)),
            ban("shakespeare.lit", TREASON),
        ],
    ));

    let outcome = rig.apply(set(
        CAROL,
        vec![
            member(DAVE, Some("Invitation from the Bard.")),
            member(HECATE, None),
        ],
    ));
    assert_eq!(outcome.output.reply, Some(Reply::Done));
    assert_eq!(
        invited(&outcome),
        Some(("carol@localhost", vec![DAVE, HECATE], Some("cauldronburn"))),
        "a grant exempts hecate from the ban of its domain"
    );
    let invites = &outcome.output.invited.as_ref().unwrap().invites;
    assert_eq!(
        invites
            .iter()
            .map(|invite| invite.reason.as_deref())
            .collect::<Vec<_>>(),
        [Some("Invitation from the Bard."), None]
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 2);
    assert_eq!(
        declined(&rig.apply(decline("dave@localhost/desk", "carol@localhost"))),
        Some((DAVE, "carol@localhost"))
    );
    assert_invariants(&rig.room);
}

#[test]
fn only_a_first_affiliation_as_member_of_a_members_only_room_is_invited() {
    let mut rig = room_with_bob();
    assert_eq!(
        invited(&rig.apply(set(ALICE, vec![member(DAVE, None)]))),
        None,
        "an open room"
    );
    rig.apply(submit(ALICE, members_only(true)));
    for (case, items) in [
        ("already a member", vec![member(DAVE, None)]),
        (
            "revoked and granted again",
            vec![grant(DAVE, None), member(DAVE, None)],
        ),
        (
            "granted and revoked",
            vec![member(ERIN, None), grant(ERIN, None)],
        ),
        ("an admin", vec![grant(ERIN, Some(Affiliation::Admin))]),
        ("no longer an admin", vec![member(ERIN, None)]),
        ("an owner", vec![grant(HECATE, Some(Affiliation::Owner))]),
        ("a ban", vec![ban(DAVE, TREASON)]),
        ("no longer banned", vec![member(DAVE, None)]),
        ("a revocation", vec![grant(DAVE, None)]),
    ] {
        let outcome = rig.apply(set(ALICE, items));
        assert_eq!(outcome.output.reply, Some(Reply::Done), "{case}");
        assert_eq!(invited(&outcome), None, "{case}");
    }
    assert!(rig.room.kept.invitations.remembered().is_empty());
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 0);

    let last_item_decides = vec![
        ban(DAVE, TREASON),
        member(DAVE, Some("Forgiven")),
        member("frank@localhost", None),
    ];
    let outcome = rig.apply(set(ALICE, last_item_decides));
    assert_eq!(
        invited(&outcome),
        Some(("alice@localhost", vec![DAVE, "frank@localhost"], None))
    );
}

#[test]
fn a_member_list_change_beyond_the_budget_applies_and_invites_as_many_as_it_can() {
    let mut rig = room_with_bob();
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(invite(ALICE, &[ERIN]));
    let members: Vec<String> = (0..64)
        .map(|index| format!("guest{index}@localhost"))
        .collect();
    let left = INVITATION_BUDGET as usize - 1;

    let outcome = rig.apply(set(
        ALICE,
        members.iter().map(|jid| member(jid, None)).collect(),
    ));
    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let first: Vec<&str> = members[..left].iter().map(String::as_str).collect();
    assert_eq!(invited(&outcome), Some(("alice@localhost", first, None)));
    assert!(
        members
            .iter()
            .all(|jid| rig.room.kept.affiliations.of(jid) == Some(Affiliation::Member))
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::Sent), 32);
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 33);
    assert_eq!(
        rig.reply(decline("guest31@localhost/desk", "alice@localhost")),
        Some(Reply::ItemNotFound),
        "a member who was not invited has nothing to decline"
    );

    let empty = rig.apply(set(ALICE, vec![member(DAVE, None)]));
    assert_eq!(empty.output.reply, Some(Reply::Done));
    assert_eq!(invited(&empty), None);
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 34);
}

#[test]
fn one_change_removes_an_occupant_and_invites_a_member_unless_it_ends_the_room() {
    let mut rig = room_with_bob();
    rig.apply(set(
        ALICE,
        vec![
            member("bob@localhost", None),
            grant("carol@localhost", Some(Affiliation::Admin)),
        ],
    ));
    rig.apply(submit(ALICE, members_only(true)));
    let outcome = rig.apply(set(
        CAROL,
        vec![grant("bob@localhost", None), member(DAVE, None)],
    ));
    let (removed, _, _) = moderated(outcome.output.event.as_ref());
    assert_eq!(removed, [(BOB, Removal::Unaffiliated, None)]);
    assert_eq!(
        invited(&outcome),
        Some(("carol@localhost", vec![DAVE], None))
    );

    rig.apply(affiliate(ALICE, "erin@localhost", Some(Affiliation::Owner)));
    let last = rig.apply(set(
        "erin@localhost/desk",
        vec![grant("alice@localhost", None), member(HECATE, None)],
    ));
    assert_eq!(last.output.reply, Some(Reply::Done));
    assert_eq!(rig.room.phase, Phase::Absent);
    assert_eq!(invited(&last), None);
}

#[test]
fn a_persistent_members_only_room_stores_new_members_before_it_sends() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world
        .send(submit(
            ALICE,
            Submission {
                membersonly: Some(true),
                ..persistence(true)
            },
        ))
        .unwrap();
    world
        .send(affiliate(ALICE, ERIN, Some(Affiliation::Member)))
        .unwrap();
    world.step();
    world.outputs();
    world.store.take();
    let sent = world.metrics.invited(InvitationOutcome::Sent);

    world.store.failing.store(true, Ordering::Relaxed);
    world.send(invite(ALICE, &[DAVE])).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(outputs[0].invited.is_none());
    assert_eq!(world.metrics.invited(InvitationOutcome::Sent), sent);

    world.store.failing.store(false, Ordering::Relaxed);
    world.send(invite(ALICE, &[DAVE, ERIN])).unwrap();
    world.step();
    assert_eq!(
        world.store.take(),
        [Stored::Affiliations(
            super::ROOM.into(),
            vec![StoredAffiliation {
                jid: DAVE.into(),
                affiliation: Listed::Member,
                reason: None,
                nick: None,
            }],
            vec![],
        )]
    );
    let outputs = world.outputs();
    let invited = outputs[0].invited.as_ref();
    assert_eq!(
        invited.map(|invited| invited.invites.len()),
        Some(2),
        "the invitations follow the stored members"
    );

    world.send(invite(ALICE, &[ERIN])).unwrap();
    world.step();
    assert!(
        world.store.take().is_empty(),
        "an invitation that adds no member writes nothing"
    );
}

#[test]
fn the_queued_bytes_of_an_invitation_and_a_decline_include_their_strings() {
    let invites = vec![
        Invitation {
            reason: Some(Arc::from("Join us")),
            continues: Some(Some(Arc::from("e0ffe42b28561960c6b12b944a092794b9683a38"))),
            ..invitee(DAVE)
        },
        Invitation {
            continues: Some(None),
            ..invitee(HECATE)
        },
    ];
    assert_eq!(
        command(
            ALICE,
            CommandKind::Invite {
                remote: false,
                invites,
            }
        )
        .queued_bytes(),
        COMMAND_BYTES
            + ALICE.len()
            + 2 * size_of::<Invitation>()
            + DAVE.len()
            + "Join us".len()
            + 40
            + HECATE.len()
    );
    assert_eq!(
        command(
            BOB,
            CommandKind::Decline {
                to: "alice@localhost".into(),
                reason: Some("Sorry".into()),
            }
        )
        .queued_bytes(),
        COMMAND_BYTES + BOB.len() + "alice@localhost".len() + "Sorry".len()
    );
}
