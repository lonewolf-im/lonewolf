// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::affiliations::{ban, grant, listed_in, set, whole_list};
use super::invitations::{DAVE, invite, invited, invites_allowed, member};
use super::members_only::members_only;
use super::registration_requests::approve;
use super::{
    A, ALICE, ALICE_PHONE, BOB, CAROL, Rig, Stored, World, join, leave, limits, persistence,
    submit, unlock,
};
use crate::muc::metrics::InvitationOutcome;
use crate::muc::room::invitations::{INVITATION_BUDGET, INVITATION_REFILL};
use crate::muc::room::senders::{
    InvitationSenders, MAX_INVITATION_SENDER_BYTES, MAX_INVITATION_SENDERS,
};
use crate::muc::room::{Affiliation, AffiliationItem, Command, Phase, Reply, Submission};

const HAG: &str = "hag66@shakespeare.lit/pda";
const WITCH: &str = "witch@shakespeare.lit/broom";
const CAULDRON: &str = "cauldron";
const BUDGET: usize = INVITATION_BUDGET as usize;

fn guests(count: usize) -> Vec<String> {
    (0..count)
        .map(|index| format!("guest{index}@localhost"))
        .collect()
}

fn names(guests: &[String]) -> Vec<&str> {
    guests.iter().map(String::as_str).collect()
}

/// Sends `count` invitations from `real`, which the room accepts.
fn spend(rig: &mut Rig, real: &str, count: usize) {
    let guests = guests(count);
    for batch in names(&guests).chunks(16) {
        assert!(
            invited(&rig.apply(invite(real, batch))).is_some(),
            "{real} {count}"
        );
    }
}

fn is_refused(rig: &mut Rig, real: &str) -> bool {
    let outcome = rig.apply(invite(real, &[DAVE]));
    let sent = invited(&outcome).is_some();
    assert_eq!(
        outcome.output.reply,
        (!sent).then_some(Reply::ResourceConstraint)
    );
    !sent
}

/// A new room, with a budget of its own, that alice owns and where she and `others` may invite.
fn new_room(rig: &mut Rig, others: &[&str]) {
    let occupants: Vec<Box<str>> = rig.room.visits.keys().cloned().collect();
    for real in occupants {
        rig.apply(leave(&real));
    }
    assert_eq!(rig.room.phase, Phase::Absent);
    rig.open_room();
    rig.apply(submit(ALICE, invites_allowed(true)));
    for (index, real) in others.iter().enumerate() {
        rig.apply(join(real, &format!("guest{index}")));
    }
}

#[test]
fn local_accounts_have_a_budget_each_and_a_remote_domain_shares_one() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[BOB, HAG]);
    spend(&mut rig, BOB, BUDGET);
    new_room(&mut rig, &[BOB, HAG, WITCH]);
    assert!(is_refused(&mut rig, BOB));
    spend(&mut rig, HAG, BUDGET);

    new_room(&mut rig, &[ALICE_PHONE, WITCH, "puck@x.lit/desk"]);
    assert!(is_refused(&mut rig, WITCH), "another user of the domain");
    assert!(!is_refused(&mut rig, "puck@x.lit/desk"), "another domain");
    spend(&mut rig, ALICE, BUDGET - 1);

    new_room(&mut rig, &[ALICE_PHONE]);
    assert!(!is_refused(&mut rig, ALICE));
    assert!(
        is_refused(&mut rig, ALICE_PHONE),
        "another session of the account"
    );
}

#[test]
fn a_request_that_one_budget_refuses_takes_nothing_from_the_other() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[BOB, CAROL]);
    spend(&mut rig, BOB, BUDGET);
    assert!(is_refused(&mut rig, CAROL), "the room has nothing left");
    new_room(&mut rig, &[BOB, CAROL]);
    assert!(is_refused(&mut rig, BOB), "bob has nothing left");
    spend(&mut rig, CAROL, BUDGET - 1);
    new_room(&mut rig, &[CAROL]);
    assert_eq!(
        rig.reply(invite(CAROL, &[DAVE, "erin@localhost"])),
        Some(Reply::ResourceConstraint),
        "carol has one invitation left"
    );
    assert!(!is_refused(&mut rig, CAROL));
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 4);
}

#[test]
fn a_request_that_the_room_refuses_for_another_reason_takes_nothing_from_the_sender() {
    let mut rig = Rig::new();
    rig.limits = super::Limits {
        max_affiliations_per_room: 1.try_into().unwrap(),
        ..limits(16, 256)
    };
    new_room(&mut rig, &[BOB]);
    rig.apply(submit(ALICE, invites_allowed(false)));
    assert_eq!(rig.reply(invite(BOB, &[DAVE])), Some(Reply::Forbidden));
    rig.apply(submit(ALICE, members_only(true)));
    let too_many = [member(DAVE, None), member("erin@localhost", None)];
    assert_eq!(
        rig.reply(invite(ALICE, &[DAVE, "erin@localhost"])),
        Some(Reply::ResourceConstraint),
        "more members than the list takes"
    );
    assert_eq!(
        rig.reply(set(ALICE, too_many.into())),
        Some(Reply::ResourceConstraint)
    );
    assert_eq!(
        rig.reply(set(CAROL, vec![member(DAVE, None)])),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(approve(CAROL, DAVE, "dave")),
        Some(Reply::Forbidden)
    );
    assert_eq!(rig.senders.held(), (vec![], vec![]));
}

#[test]
fn a_member_list_change_that_invites_nobody_takes_nothing_from_the_sender() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[]);
    rig.apply(set(ALICE, vec![member(DAVE, None)]));
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
    rig.apply(submit(ALICE, members_only(true)));
    rig.apply(set(
        ALICE,
        vec![
            member(DAVE, None),
            grant("erin@localhost", Some(Affiliation::Admin)),
            ban("hecate@shakespeare.lit", "Treason"),
        ],
    ));
    assert_eq!(rig.senders.held(), (vec![], vec![]));
}

#[test]
fn a_sender_beyond_its_budget_adds_members_whom_the_room_does_not_invite() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[]);
    spend(&mut rig, ALICE, BUDGET - 2);
    new_room(&mut rig, &[]);
    rig.apply(submit(ALICE, members_only(true)));

    let guests = guests(64);
    let items = guests.iter().map(|jid| member(jid, None)).collect();
    let outcome = rig.apply(set(ALICE, items));
    assert_eq!(outcome.output.reply, Some(Reply::Done));
    assert_eq!(
        invited(&outcome),
        Some(("alice@localhost", names(&guests[..2]), None))
    );
    assert!(
        guests
            .iter()
            .all(|jid| rig.room.kept.affiliations.of(jid) == Some(Affiliation::Member))
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 62);

    let outcome = rig.apply(approve(ALICE, DAVE, "dave"));
    assert_eq!(outcome.output.reply, None);
    assert_eq!(invited(&outcome), None);
    assert_eq!(
        rig.room.kept.affiliations.of(DAVE),
        Some(Affiliation::Member)
    );
    assert_eq!(rig.metrics.invited(InvitationOutcome::RateLimited), 63);
}

#[test]
fn an_approval_takes_from_the_budget_of_the_approver() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[]);
    rig.apply(submit(ALICE, members_only(true)));
    assert!(invited(&rig.apply(approve(ALICE, DAVE, "dave"))).is_some());
    new_room(&mut rig, &[]);
    spend(&mut rig, ALICE, BUDGET - 1);
    assert!(is_refused(&mut rig, ALICE));
}

#[test]
fn a_banned_invitee_takes_from_the_budget_of_the_sender_like_any_other() {
    let mut rig = Rig::new();
    new_room(&mut rig, &[BOB]);
    rig.apply(set(ALICE, vec![ban(DAVE, "Treason")]));
    spend(&mut rig, BOB, BUDGET - 1);
    let banned = rig.apply(invite(BOB, &[DAVE]));
    assert_eq!(banned.output.reply, None);
    assert_eq!(invited(&banned), None);
    new_room(&mut rig, &[BOB]);
    assert!(is_refused(&mut rig, BOB));
}

/// Alice owns the persistent members-only room [`super::ROOM`] and the temporary room [`CAULDRON`], and is in both.
fn two_rooms() -> World {
    let world = World::new(32, 8);
    let stored = Submission {
        membersonly: Some(true),
        ..persistence(true)
    };
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, stored)).unwrap();
    world.send_to(CAULDRON, join(ALICE, "alice")).unwrap();
    world.send_to(CAULDRON, unlock(ALICE)).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    world
}

/// The reply to `command` in `room` and how many invitations it sends.
fn answered(world: &World, room: &str, command: Command<A>) -> (Option<Reply>, usize) {
    world.send_to(room, command).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    let sent = outputs[0].invited.as_ref();
    (
        outputs[0].reply.clone(),
        sent.map_or(0, |sent| sent.invites.len()),
    )
}

#[test]
fn stored_members_are_invited_when_another_room_spends_the_budget_during_the_store() {
    let guests = guests(16);
    let invitation = || invite(ALICE, &names(&guests));
    let change = || {
        let items: Vec<AffiliationItem> = guests.iter().map(|jid| member(jid, None)).collect();
        set(ALICE, items)
    };
    let cases: [(Command<A>, Option<Reply>); 2] =
        [(invitation(), None), (change(), Some(Reply::Done))];
    for (command, reply) in cases {
        let world = two_rooms();
        let (release, gate) = async_channel::bounded(1);
        *world.store.gate.lock() = Some(gate);
        world.send(command).unwrap();
        world.step();
        assert!(world.outputs().is_empty(), "the store is pending");
        assert_eq!(answered(&world, CAULDRON, invitation()), (None, 16));
        assert_eq!(
            answered(&world, CAULDRON, invite(ALICE, &[DAVE])),
            (Some(Reply::ResourceConstraint), 0)
        );

        drop(release);
        world.step();
        let outputs = world.outputs();
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].reply, reply);
        let sent = outputs[0].invited.as_ref();
        assert_eq!(sent.map(|sent| sent.invites.len()), Some(16));
        let Some(Stored::Affiliations(_, put, deleted)) = world.store.take().pop() else {
            panic!("the new members are stored");
        };
        assert!(deleted.is_empty());
        let mut stored: Vec<String> = put.iter().map(|entry| entry.jid.to_string()).collect();
        stored.sort();
        world.send(whole_list(ALICE, Affiliation::Member)).unwrap();
        world.step();
        assert_eq!(listed_in(&world.outputs()[0]), stored);
        assert_eq!(stored.len(), 16);
    }
}

#[test]
fn a_failed_store_gives_no_invitation_back() {
    let world = two_rooms();
    let guests = guests(16);
    world.store.failing.store(true, Ordering::Relaxed);
    for _ in 0..2 {
        assert_eq!(
            answered(&world, super::ROOM, invite(ALICE, &names(&guests))),
            (Some(Reply::StorageFailed), 0)
        );
    }
    assert_eq!(
        answered(&world, CAULDRON, invite(ALICE, &[DAVE])),
        (Some(Reply::ResourceConstraint), 0)
    );
}

#[test]
fn a_deleted_account_leaves_the_table() {
    let world = two_rooms();
    world
        .send_to(CAULDRON, submit(ALICE, invites_allowed(true)))
        .unwrap();
    for real in [BOB, HAG] {
        let nick = super::bare_jid(real);
        world.send_to(CAULDRON, join(real, nick)).unwrap();
        world.send_to(CAULDRON, invite(real, &[DAVE])).unwrap();
    }
    world.step();
    let domains = vec![Box::from("shakespeare.lit")];
    assert_eq!(
        world.registry.invitation_senders(),
        (vec!["bob@localhost".into()], domains.clone())
    );
    world.registry.forget("bob@localhost");
    assert_eq!(world.registry.invitation_senders(), (vec![], domains));
}

#[test]
fn a_full_table_refuses_new_senders_of_its_kind_and_keeps_the_others() {
    let senders = InvitationSenders::default();
    let start = Instant::now();
    let remote = |index: usize| format!("puck@x{index}.lit/desk");
    for index in 0..MAX_INVITATION_SENDERS {
        assert_eq!(senders.take(&remote(index), true, 1, 2, start), 2);
    }
    assert_eq!(senders.take("puck@late.lit/desk", true, 1, 1, start), 0);
    assert_eq!(senders.take(ALICE, false, 1, 1, start), 1);
    assert_eq!(
        senders.take(&remote(0), true, 1, BUDGET, start),
        BUDGET - 2,
        "a sender in the table keeps its budget"
    );

    let full = start + INVITATION_REFILL * 2;
    let before = full.checked_sub(Duration::from_nanos(1)).unwrap();
    assert_eq!(senders.take("puck@late.lit/desk", true, 1, 1, before), 0);
    assert_eq!(senders.take("puck@late.lit/desk", true, 1, 1, full), 1);
    assert_eq!(
        senders.held(),
        (
            vec!["alice@localhost".into()],
            vec!["late.lit".into(), "x0.lit".into()]
        ),
        "only the senders without a full budget stay"
    );
}

#[test]
fn the_table_is_bounded_in_address_bytes() {
    let senders = InvitationSenders::default();
    let now = Instant::now();
    let account = |index: usize| format!("{index:0>1000}@localhost");
    let fitting = MAX_INVITATION_SENDER_BYTES / account(0).len();
    assert!(fitting < MAX_INVITATION_SENDERS);
    for index in 0..fitting {
        assert_eq!(senders.take(&account(index), false, 1, 1, now), 1);
    }
    assert_eq!(senders.take(&account(fitting), false, 1, 1, now), 0);
    senders.forget(&account(0));
    assert_eq!(senders.take(&account(fitting), false, 1, 1, now), 1);
    assert_eq!(senders.take(&account(0), false, 1, 1, now), 0);
}
