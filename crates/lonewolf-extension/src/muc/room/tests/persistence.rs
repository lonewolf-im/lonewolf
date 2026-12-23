// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, UNIX_EPOCH};

use futures_executor::block_on;
use lonewolf_storage::muc::{
    MAX_MUC_AFFILIATION_BYTES, MucRoomError, MucRoomReads, StoredMucAffiliation,
};
use lonewolf_storage::{RedbStorage, Storage};
use parking_lot::Mutex as PlMutex;
use tempfile::TempDir;
use zeroize::Zeroizing;

use super::super::forgotten::Forgotten;
use super::super::rows::Listed;
use super::super::store::StoreError;
use super::{
    ALICE, BOB, CAROL, DOMAIN, ROOM, Rig, Stored, TestOutbound, World, budgets, change_subject,
    destroy, forward_as, info, join, join_with, joined, kept, leave, listed_in, named, owner,
    persistence, public, record_owner, roles, submit, unused_store,
};
use crate::muc::admin::{MAX_ADMIN_REASON_BYTES, MAX_BARE_JID_BYTES};
use crate::muc::room::{
    Affiliation, Event, InfoTarget, MAX_RESERVED_NICK_BYTES, Output, OwnerRequest, Reply, Role,
    RoomConfig, RoomRecord, RoomStore, RoomWrite, StoredAffiliation, StoredLists, StoredRooms,
    Submission,
};
use crate::service::RoomFacts;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const TREASON: &str = "Treason";

const ROMEO: &str = "romeo@montague.lit/garden";

/// A public room named "The Coven" that alice owns and made persistent, with alice's visit ended.
fn dormant_room(world: &World) {
    world.send(join(ALICE, "alice")).unwrap();
    world
        .send(submit(
            ALICE,
            Submission {
                name: Some("The Coven".into()),
                ..persistence_and(public(true))
            },
        ))
        .unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    assert!(world.registry.is_dormant(ROOM));
}

fn persistence_and(submission: Submission) -> Submission {
    Submission {
        persistent: Some(true),
        ..submission
    }
}

fn configuration(output: &Output<super::A>) -> &RoomConfig {
    let Some(Reply::Configuration { config, .. }) = &output.reply else {
        panic!("expected the configuration form, got {:?}", output.reply);
    };
    config
}

fn current_config(world: &World) -> RoomConfig {
    world.send(owner(ALICE, OwnerRequest::Get)).unwrap();
    world.step();
    let outputs = world.outputs();
    configuration(&outputs[0]).clone()
}

fn replies(outputs: &[Arc<Output<super::A>>]) -> Vec<Option<Reply>> {
    outputs.iter().map(|output| output.reply.clone()).collect()
}

#[test]
fn persistent_room_becomes_dormant_after_the_last_leave_and_keeps_its_slot() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    let Some(Stored::Put(room, record, _)) = world.store.take().pop() else {
        panic!("making the room persistent stores it");
    };
    assert_eq!(
        (&*room, &record.owners[..]),
        (ROOM, &[record_owner("alice@localhost", None)][..])
    );
    assert_eq!(&*record.holder, "alice@localhost");
    world.outputs();

    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.outbound.live(), 0, "the actor ends");
    assert_eq!(world.registry.rooms(), 1, "the room keeps its slot");
    assert_eq!(world.registry.creator_rooms("alice@localhost"), 1);
    assert!(world.store.take().is_empty(), "a leave stores nothing");
    let Err(refused) = world.send_to("other", join(ALICE, "alice")) else {
        panic!("the dormant room still counts against its creator");
    };
    assert_eq!(refused.refusal, super::Refusal::Exhausted);

    world.send(owner(ALICE, OwnerRequest::Get)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert!(
        configuration(&outputs[0]).persistent,
        "R61: alice still owns it"
    );
}

#[test]
fn any_command_wakes_a_dormant_room_and_racing_commands_share_one_actor() {
    let world = World::new(16, 8);
    dormant_room(&world);
    let detached = world.outbound.detached.get();

    world.send(info(BOB, InfoTarget::Room)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    assert_eq!(world.outbound.detached.get(), detached + 1, "one actor");
    assert_eq!(world.registry.queued(ROOM), Some(2));
    world.step();
    let outputs = world.outputs();
    assert!(matches!(outputs[0].reply, Some(Reply::RoomInfo(_))));
    let (joiner, created, members, _) = joined(&outputs[1]);
    assert!(!created);
    assert_eq!(joiner.member.role, Role::Participant);
    assert!(members.is_empty(), "a woken room has no occupants");
    world.send(leave(BOB)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));

    for (command, reply) in [
        (info(CAROL, InfoTarget::RoomItems), Some(Reply::RoomItems)),
        (super::chat(CAROL), Some(Reply::NotAcceptable)),
        (owner(CAROL, OwnerRequest::Get), Some(Reply::Forbidden)),
        (super::private(CAROL, "alice"), Some(Reply::NotOccupant)),
    ] {
        let detached = world.outbound.detached.get();
        world.send(command).unwrap();
        world.step();
        assert_eq!(world.outbound.detached.get(), detached + 1);
        assert_eq!(replies(&world.outputs()), [reply]);
        assert!(world.registry.is_dormant(ROOM), "the room sleeps again");
        assert_eq!(world.outbound.live(), 0);
    }
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn woken_room_is_listed_before_its_first_command() {
    let world = World::new(16, 8);
    dormant_room(&world);

    world.send(join(BOB, "bob")).unwrap();
    assert!(!world.registry.is_dormant(ROOM));
    assert_eq!(
        world.registry.queued(ROOM),
        Some(1),
        "the actor has not run"
    );
    let facts = RoomFacts {
        owners: Box::new(["alice@localhost".into()]),
        persistent: true,
        public: true,
        occupants: 0,
    };
    assert_eq!(
        world.registry.census(None, NonZeroUsize::MIN),
        [(ROOM.into(), facts)]
    );
}

#[test]
fn delivered_commands_leave_a_dormant_room_asleep() {
    let world = World::new(16, 8);
    dormant_room(&world);
    let detached = world.outbound.detached.get();
    futures_executor::block_on(world.registry.deliver(ROOM, leave(BOB)));
    futures_executor::block_on(world.registry.deliver(ROOM, super::undeliverable(ALICE, 0)));
    assert_eq!(world.outbound.detached.get(), detached);
    assert!(world.registry.is_dormant(ROOM));
    assert!(world.registry.claim(ROOM, "id", "alice", ALICE).is_none());
}

fn assert_still_dormant(world: &World) {
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.registry.rooms(), 1);
    assert_eq!(
        listed_in(world.registry.listing()),
        super::row(Some("The Coven"))
    );

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert!(!joined(&outputs[0]).1, "the room kept its state");
}

#[test]
fn a_dormant_room_that_cannot_start_stays_dormant() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.outbound.accepting.set(false);
    let Err(refused) = world.send(join(BOB, "bob")) else {
        panic!("a refused actor admitted a join");
    };
    assert_eq!(refused.refusal, super::Refusal::Unavailable);

    world.outbound.accepting.set(true);
    assert_still_dormant(&world);
}

#[test]
fn a_dormant_room_without_a_sender_stays_dormant() {
    let world = World::new(16, 8);
    dormant_room(&world);
    let unbound = TestOutbound::new(None);
    let command = join(BOB, "bob");
    let Err(refused) = world
        .registry
        .enqueue(ROOM, command, &unbound, &unused_store)
    else {
        panic!("a service without a sender woke a room");
    };
    assert_eq!(refused.refusal, super::Refusal::Unavailable);
    assert_eq!(world.outbound.detached.get(), 1, "no actor started");

    assert_still_dormant(&world);
}

#[test]
fn a_dormant_room_over_the_domain_budget_stays_dormant() {
    let budget = 4096;
    let world = World::with_budgets(16, 8, budgets(1 << 20, budget));
    dormant_room(&world);
    let Err(refused) = world.send(join_with(BOB, "bob", &"x".repeat(budget))) else {
        panic!("a full conference domain woke a room");
    };
    assert_eq!(refused.refusal, super::Refusal::Full);
    assert_eq!(world.registry.service_queued_bytes(), 0);
    assert_eq!(world.outbound.detached.get(), 1, "no actor started");

    assert_still_dormant(&world);
}

#[test]
fn a_dormant_room_wakes_when_the_service_holds_its_room_limit() {
    let world = World::new(1, 8);
    dormant_room(&world);
    let Err(refused) = world.send_to("other", join(BOB, "bob")) else {
        panic!("a new room passed the room limit");
    };
    assert_eq!(refused.refusal, super::Refusal::Exhausted);

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert!(!joined(&outputs[0]).1, "the room kept its state");
    assert_eq!(world.registry.rooms(), 1);
}

#[test]
fn join_to_a_dormant_room_has_no_201_and_the_owner_is_a_moderator() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.send(join(BOB, "bob")).unwrap();
    world.send(join(ALICE, "alice")).unwrap();
    world.send(leave(BOB)).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    let (bob, created, _, _) = joined(&outputs[0]);
    assert!(!created, "P29: no 201");
    assert_eq!(
        (bob.member.affiliation, bob.member.role),
        (None, Role::Participant)
    );
    let (alice, created, _, _) = joined(&outputs[1]);
    assert!(!created);
    assert_eq!(
        (alice.member.affiliation, alice.member.role),
        (Some(Affiliation::Owner), Role::Moderator),
        "M13: the affiliation outlives every visit"
    );
    let (bob, _, _, _) = joined(&outputs[3]);
    assert_eq!(
        bob.member.role,
        Role::Participant,
        "roles end with the visit"
    );
}

#[test]
fn dormant_room_keeps_its_history_while_the_server_runs() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world
        .send(kept(ALICE, "<body>Fair is foul</body>"))
        .unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert!(world.registry.is_dormant(ROOM));
    world.outputs();

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    let Some(Event::Joined { view, .. }) = &outputs[0].event else {
        panic!("expected a join");
    };
    let kept: Vec<&str> = view.history.iter().map(|entry| &*entry.xml).collect();
    assert_eq!(kept, ["<body>Fair is foul</body>"]);
    assert!(
        world.store.take().iter().all(|write| match write {
            Stored::Put(_, record, _) => record.subject.is_none(),
            Stored::Affiliations(..) | Stored::DeleteAffiliation(..) | Stored::Delete(_) => true,
        }),
        "D5: history is never stored"
    );
}

#[test]
fn dormant_room_keeps_its_remembered_roles_for_the_next_visit() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world
        .send(submit(
            ALICE,
            Submission {
                moderated: Some(true),
                ..persistence(true)
            },
        ))
        .unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world
        .send(roles(ALICE, &[("bob", Some(Role::Participant))]))
        .unwrap();
    world.send(leave(BOB)).unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();
    assert!(world.registry.is_dormant(ROOM));
    world.outputs();

    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world.step();
    let roles: Vec<Role> = world
        .outputs()
        .iter()
        .map(|output| joined(output).0.member.role)
        .collect();
    assert_eq!(roles, [Role::Participant, Role::Visitor]);
}

#[test]
fn account_deletion_forgets_only_that_accounts_role_in_a_dormant_room() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world
        .send(submit(
            ALICE,
            Submission {
                moderated: Some(true),
                ..persistence(true)
            },
        ))
        .unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world
        .send(roles(
            ALICE,
            &[
                ("bob", Some(Role::Participant)),
                ("carol", Some(Role::Participant)),
            ],
        ))
        .unwrap();
    for real in [BOB, CAROL, ALICE] {
        world.send(leave(real)).unwrap();
    }
    world.step();
    assert!(world.registry.is_dormant(ROOM));
    world.outputs();

    world.registry.forget("bob@localhost");
    assert!(world.registry.is_dormant(ROOM), "alice still owns the room");

    world.send(join(BOB, "bob")).unwrap();
    world.send(join(CAROL, "carol")).unwrap();
    world.step();
    let roles: Vec<Role> = world
        .outputs()
        .iter()
        .map(|output| joined(output).0.member.role)
        .collect();
    assert_eq!(roles, [Role::Visitor, Role::Participant]);
}

#[test]
fn storage_failure_leaves_the_configuration_unchanged_and_answers_an_error() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    world.store.failing.store(true, Ordering::Relaxed);
    world
        .send(submit(ALICE, persistence_and(named("The Coven"))))
        .unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    assert_eq!(
        replies(&world.outputs()),
        [Some(Reply::StorageFailed), Some(Reply::ItemNotFound)],
        "the room is still locked"
    );
    assert_eq!(current_config(&world), RoomConfig::default());

    world.store.failing.store(false, Ordering::Relaxed);
    world
        .send(submit(ALICE, persistence_and(named("The Coven"))))
        .unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    world.store.failing.store(true, Ordering::Relaxed);
    let before = current_config(&world);

    world.send(submit(ALICE, persistence(false))).unwrap();
    world
        .send(change_subject(ALICE, "<subject>Toil</subject>"))
        .unwrap();
    world.send(destroy(ALICE, None, None)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(replies(&outputs), vec![Some(Reply::StorageFailed); 3]);
    assert!(outputs.iter().all(|output| output.event.is_none()));
    assert_eq!(current_config(&world), before);
    assert!(world.store.take().is_empty());

    world.send(join(CAROL, "carol")).unwrap();
    world.step();
    let outputs = world.outputs();
    let Some(Event::Joined { view, .. }) = &outputs[0].event else {
        panic!("the room still exists");
    };
    assert!(view.subject.is_none(), "the subject did not change");
    assert_eq!(view.members.len(), 2);
}

#[test]
fn a_switch_to_members_only_is_stored_first_and_removes_nobody_when_the_write_fails() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    world.store.take();
    let members_only = || {
        submit(
            ALICE,
            Submission {
                membersonly: Some(true),
                ..Submission::default()
            },
        )
    };

    world.store.failing.store(true, Ordering::Relaxed);
    world.send(members_only()).unwrap();
    world.send(info(ALICE, InfoTarget::Room)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(outputs[0].event.is_none() && outputs[0].lapsed.is_none());
    let Some(Reply::RoomInfo(room)) = &outputs[1].reply else {
        panic!("expected the room information");
    };
    assert!(!room.membersonly);
    assert_eq!(room.occupants, Some(2), "bob is still in the room");
    assert!(world.store.take().is_empty());

    world.store.failing.store(false, Ordering::Relaxed);
    world.send(members_only()).unwrap();
    world.step();
    let Some(Stored::Put(_, record, _)) = world.store.take().pop() else {
        panic!("the switch is stored");
    };
    assert!(record.config.membersonly);
    let outputs = world.outputs();
    let Some(Event::Configured { removed, .. }) = &outputs[0].event else {
        panic!("expected a configuration change");
    };
    assert_eq!(removed.len(), 1);
}

#[test]
fn result_is_sent_after_the_record_is_stored() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();
    let render = Arc::clone(&world.render);
    let seen = Arc::new(PlMutex::new(Vec::new()));
    let observed = Arc::clone(&seen);
    *world.store.observe.lock() = Some(Box::new(move || {
        observed.lock().push(render.captured.lock().len());
    }));

    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    world
        .send(change_subject(ALICE, "<subject>Toil</subject>"))
        .unwrap();
    world.step();
    world.send(destroy(ALICE, None, None)).unwrap();
    world.step();
    assert_eq!(
        *seen.lock(),
        [0, 1, 2],
        "each write happens before its command's output and after the previous outputs"
    );
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 3);
    assert_eq!(
        outputs[1].event.as_ref().map(|_| ()),
        Some(()),
        "the subject is reflected"
    );
    let writes = world.store.take();
    assert!(
        matches!(&writes[1], Stored::Put(_, RoomRecord { subject: Some(subject), .. }, _) if &*subject.xml == "<subject>Toil</subject>")
    );
    assert_eq!(writes[2], Stored::Delete(ROOM.into()));
}

#[test]
fn remote_owner_cannot_make_a_room_persistent() {
    let world = World::new(16, 8);
    world.send(join(ROMEO, "romeo")).unwrap();
    world.send(submit(ROMEO, persistence(true))).unwrap();
    world.send(submit(ROMEO, persistence(false))).unwrap();
    world.send(owner(ROMEO, OwnerRequest::Get)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[1].reply, Some(Reply::NotAcceptable));
    assert_eq!(outputs[2].reply, Some(Reply::Done), "creation stays open");
    assert!(!configuration(&outputs[3]).persistent);
    assert!(world.store.take().is_empty());
}

#[test]
fn a_refused_form_stores_nothing_for_a_persistent_room() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.step();
    world.outputs();
    assert!(!world.store.take().is_empty());

    world
        .send(owner(ALICE, OwnerRequest::Submit(None)))
        .unwrap();
    world.step();
    assert_eq!(replies(&world.outputs()), [Some(Reply::NotAcceptable)]);
    assert!(world.store.take().is_empty());
}

#[test]
fn unpersisting_an_empty_room_removes_it_and_its_record() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.send(submit(ALICE, persistence(false))).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::Done));
    assert_eq!(world.store.take(), [Stored::Delete(ROOM.into())]);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert!(listed_in(world.registry.listing()).is_empty());
    let Err(refused) = world.send(info(ALICE, InfoTarget::Room)) else {
        panic!("the room still exists");
    };
    assert_eq!(refused.refusal, super::Refusal::Absent);
}

#[test]
fn unpersisting_an_occupied_room_keeps_it_until_the_last_leave() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.send(join(BOB, "bob")).unwrap();
    world.send(submit(ALICE, persistence(false))).unwrap();
    world.step();
    assert_eq!(world.store.take(), [Stored::Delete(ROOM.into())]);
    assert_eq!(world.outbound.live(), 1);
    world.send(leave(BOB)).unwrap();
    world.step();
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert!(world.store.take().is_empty());
}

#[test]
fn destroying_a_dormant_room_deletes_the_record_before_the_result() {
    let world = World::new(16, 8);
    dormant_room(&world);
    let render = Arc::clone(&world.render);
    let seen = Arc::new(PlMutex::new(Vec::new()));
    let observed = Arc::clone(&seen);
    *world.store.observe.lock() = Some(Box::new(move || {
        observed.lock().push(render.captured.lock().len());
    }));
    world.send(destroy(ALICE, None, Some("Gone"))).unwrap();
    world.step();
    assert_eq!(*seen.lock(), [0]);
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::Done));
    assert_eq!(world.store.take(), [Stored::Delete(ROOM.into())]);
    assert_eq!((world.registry.entries(), world.registry.rooms()), (0, 0));
    assert!(listed_in(world.registry.listing()).is_empty());

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    assert!(
        joined(&world.outputs()[0]).1,
        "the room ID is reusable at once"
    );
}

#[test]
fn owner_configures_an_empty_persistent_room_without_joining() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world.send(submit(ALICE, named("A Dark Cave"))).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::Done));
    let Some(Stored::Put(_, record, _)) = world.store.take().pop() else {
        panic!("the change is stored");
    };
    assert_eq!(&*record.config.name, "A Dark Cave");
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(
        listed_in(world.registry.listing()),
        super::row(Some("A Dark Cave"))
    );

    world.send(submit(ALICE, named("A Dark Cave"))).unwrap();
    world.step();
    assert!(
        world.store.take().is_empty(),
        "an unchanged room stores nothing"
    );
}

#[test]
fn moderation_is_stored_and_a_woken_room_admits_newcomers_as_visitors() {
    let world = World::new(16, 8);
    dormant_room(&world);
    world
        .send(submit(
            ALICE,
            Submission {
                moderated: Some(true),
                ..Submission::default()
            },
        ))
        .unwrap();
    world.step();
    let Some(Stored::Put(_, record, _)) = world.store.take().pop() else {
        panic!("the change is stored");
    };
    assert!(record.config.moderated);
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));

    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(joined(&outputs[0]).0.member.role, Role::Visitor);
}

#[test]
fn subject_change_is_stored_with_its_setter_and_time() {
    let world = World::new(16, 8);
    world.sender.set_wall(Duration::from_secs(1_765_000_000));
    dormant_room(&world);
    world.send(join(ALICE, "crone")).unwrap();
    world
        .send(change_subject(ALICE, "<subject>Toil</subject>"))
        .unwrap();
    world.step();
    let Some(Stored::Put(_, record, _)) = world.store.take().pop() else {
        panic!("the subject is stored");
    };
    let subject = record.subject.unwrap();
    assert_eq!(
        (&*subject.xml, &*subject.nick),
        ("<subject>Toil</subject>", "crone")
    );
    assert_eq!(
        subject.stamp,
        UNIX_EPOCH + Duration::from_secs(1_765_000_000)
    );
    let outputs = world.outputs();
    assert_eq!(outputs[1].reply, None);
    assert!(matches!(outputs[1].event, Some(Event::Message { .. })));

    world.send(join(BOB, "bob")).unwrap();
    world
        .send(change_subject(BOB, "<subject>Trouble</subject>"))
        .unwrap();
    world.step();
    assert!(
        world.store.take().is_empty(),
        "a refused change stores nothing"
    );
}

#[test]
fn restored_limits_apply_within_the_service_limits_and_the_next_submission_stores_them() {
    let world = World::new(16, 8);
    let record = RoomRecord {
        owners: vec![record_owner("alice@localhost", None)],
        holder: "alice@localhost".into(),
        config: RoomConfig {
            persistent: true,
            maxusers: std::num::NonZeroUsize::new(500),
            maxhistoryfetch: Some(50),
            ..RoomConfig::default()
        },
        subject: None,
    };
    world.registry.restore(ROOM, record, Vec::new());
    let shown = current_config(&world);
    assert_eq!(shown.maxusers, std::num::NonZeroUsize::new(8));
    assert_eq!(shown.maxhistoryfetch, None, "the service limit");
    assert!(
        world.store.take().is_empty(),
        "a restored record is not rewritten"
    );

    world.send(submit(ALICE, Submission::default())).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::Done));
    assert!(
        outputs[0].event.is_none(),
        "nothing changed that occupants see"
    );
    let Some(Stored::Put(_, stored, _)) = world.store.take().pop() else {
        panic!("the effective limits are stored");
    };
    assert_eq!(stored.config.maxusers, std::num::NonZeroUsize::new(8));
    assert_eq!(stored.config.maxhistoryfetch, None);
    assert_eq!(world.outbound.live(), 0);
}

#[test]
fn record_never_contains_occupants_history_or_pending_iqs() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(ALICE, persistence(true)));
    rig.apply(join(BOB, "secondwitch"));
    rig.apply(kept(BOB, "<body>Fair is foul</body>"));
    rig.apply(forward_as(BOB, "alice", 0x5eed));
    assert_eq!(rig.pending.lock().requesters(), [BOB]);

    let command = change_subject(ALICE, "<subject>Toil</subject>");
    let Some(RoomWrite::Put {
        record: bytes,
        lists: None,
    }) = rig
        .room
        .pending_write(&command, &rig.limits, 0, rig.wall, rig.now)
    else {
        panic!("a subject change in a persistent room is stored");
    };
    let record = RoomRecord::decode(&bytes).unwrap();
    assert_eq!(record.owners, [record_owner("alice@localhost", None)]);
    assert_eq!(&*record.holder, "alice@localhost");
    assert_eq!(record.config, rig.room.kept.config);
    assert_eq!(
        record.subject.map(|subject| subject.nick),
        Some("alice".into())
    );
    let text = String::from_utf8_lossy(&bytes);
    for absent in [
        "bob@localhost",
        "secondwitch",
        "Fair is foul",
        "urn:xmpp:ping",
    ] {
        assert!(!text.contains(absent), "{absent} is stored");
    }
}

#[test]
fn an_entry_value_round_trips_each_affiliation_with_its_nickname_or_reason() {
    let longest = "&".repeat(MAX_ADMIN_REASON_BYTES);
    let longest_nick = "n".repeat(MAX_RESERVED_NICK_BYTES);
    let entries = [
        (Listed::Admin, None, None),
        (Listed::Admin, None, Some("firstwitch")),
        (Listed::Member, None, None),
        (Listed::Member, None, Some("thirdwitch")),
        (Listed::Member, None, Some(longest_nick.as_str())),
        (Listed::Outcast, None, None),
        (Listed::Outcast, Some(TREASON), None),
        (Listed::Outcast, Some(longest.as_str()), None),
    ];
    let mut value = Vec::new();
    for (affiliation, reason, nick) in entries {
        let entry = StoredAffiliation {
            jid: "witch@shakespeare.lit".into(),
            affiliation,
            reason: reason.map(Into::into),
            nick: nick.map(Into::into),
        };
        entry.encode(&mut value);
        assert_eq!(
            entry.bytes(),
            entry.jid.len() + value.len() - 1,
            "{value:?}"
        );
        assert!(value.len() <= MAX_MUC_AFFILIATION_BYTES);
        assert_eq!(
            StoredAffiliation::decode(&entry.jid, &value),
            Some(entry),
            "{value:?}"
        );
    }
    assert_eq!(value[0], 3);
    assert_eq!(&value[1..], longest.as_bytes());
}

#[test]
fn an_admin_or_member_value_of_one_byte_decodes_without_a_nickname() {
    for (value, affiliation) in [(b"\x01", Listed::Admin), (b"\x02", Listed::Member)] {
        let entry = StoredAffiliation::decode("witch@shakespeare.lit", value).unwrap();
        assert_eq!((entry.affiliation, entry.nick), (affiliation, None));
    }
}

#[test]
fn an_entry_value_this_codec_did_not_write_is_refused() {
    let jid = "witch@shakespeare.lit";
    let [long_reason, long_nick] = [
        (3, MAX_ADMIN_REASON_BYTES + 1),
        (2, MAX_RESERVED_NICK_BYTES + 1),
    ]
    .map(|(code, length)| [&[code][..], &b"r".repeat(length)].concat());
    for value in [
        &b""[..],
        b"\x00",
        b"\x04",
        b"\x02\xff",
        b"\x03\xff",
        &long_reason,
        &long_nick,
    ] {
        assert_eq!(StoredAffiliation::decode(jid, value), None, "{value:?}");
    }
    assert_eq!(StoredAffiliation::decode("", b"\x02"), None);
    let longest = "a".repeat(MAX_BARE_JID_BYTES);
    assert!(StoredAffiliation::decode(&longest, b"\x02").is_some());
    assert_eq!(
        StoredAffiliation::decode(&format!("{longest}a"), b"\x02"),
        None
    );
}

fn store() -> TestResult<(
    TempDir,
    RedbStorage,
    Arc<Forgotten>,
    StoredRooms<RedbStorage>,
)> {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
    let forgotten = Arc::<Forgotten>::default();
    let store = StoredRooms::new(storage.clone(), DOMAIN.into(), Arc::clone(&forgotten));
    Ok((directory, storage, forgotten, store))
}

fn stored_rows(storage: &RedbStorage) -> TestResult<Vec<StoredMucAffiliation>> {
    block_on(async {
        let read = storage.begin_read().await?;
        Ok(read
            .muc_affiliations_after(DOMAIN, ROOM, None, NonZeroUsize::MAX)
            .await?)
    })
}

fn stored_records(storage: &RedbStorage) -> TestResult<usize> {
    block_on(async {
        let read = storage.begin_read().await?;
        Ok(read
            .muc_rooms_after(DOMAIN, None, NonZeroUsize::MAX)
            .await?
            .len())
    })
}

fn ban_of(index: usize, reason: &str) -> StoredAffiliation {
    StoredAffiliation {
        jid: format!("m{index:02}@localhost").into(),
        affiliation: Listed::Outcast,
        reason: Some(reason.into()),
        nick: None,
    }
}

fn put_entries(
    store: &impl RoomStore,
    put: &[StoredAffiliation],
    delete: &[Arc<str>],
) -> Result<(), StoreError> {
    let change = RoomWrite::Affiliations {
        put: put.to_vec(),
        delete: delete.to_vec(),
    };
    block_on(store.write(ROOM, change))
}

fn put_record(
    store: &impl RoomStore,
    record: &[u8],
    lists: Option<&StoredLists>,
) -> Result<(), StoreError> {
    let change = RoomWrite::Put {
        record: Zeroizing::new(record.to_vec()),
        lists: lists.cloned(),
    };
    block_on(store.write(ROOM, change))
}

#[test]
fn a_set_is_stored_in_one_transaction_or_not_at_all() -> TestResult {
    let (_directory, storage, _, store) = store()?;
    let mut rows: Vec<_> = (0..64).map(|index| ban_of(index, TREASON)).collect();
    rows[63] = ban_of(63, &"r".repeat(MAX_MUC_AFFILIATION_BYTES));

    let failed = put_entries(&store, &rows, &[]);
    assert!(matches!(
        failed,
        Err(StoreError::Room(MucRoomError::TooLarge))
    ));
    assert!(stored_rows(&storage)?.is_empty());

    rows[63] = ban_of(63, TREASON);
    put_entries(&store, &rows, &[]).map_err(|error| format!("{error:?}"))?;
    assert_eq!(stored_rows(&storage)?.len(), 64);
    let removed: Vec<Arc<str>> = rows.iter().map(|row| Arc::clone(&row.jid)).collect();
    put_entries(&store, &[], &removed).map_err(|error| format!("{error:?}"))?;
    assert!(stored_rows(&storage)?.is_empty());
    Ok(())
}

fn alice_record() -> Vec<u8> {
    super::super::record::encode(
        [("alice@localhost", None)].into_iter(),
        "alice@localhost",
        &RoomConfig::default(),
        None,
    )
}

#[test]
fn a_write_that_names_an_account_being_deleted_is_refused_and_changes_nothing() -> TestResult {
    let (_directory, storage, forgotten, store) = store()?;
    let record = alice_record();
    let bob = StoredAffiliation {
        jid: "bob@localhost".into(),
        affiliation: Listed::Member,
        reason: None,
        nick: None,
    };
    let carol = StoredAffiliation {
        jid: "carol@localhost".into(),
        ..bob.clone()
    };

    let guard = forgotten.insert("bob@localhost");
    let rows = [carol.clone(), bob.clone()];
    let lists = StoredLists::Replace(rows.to_vec());
    for refused in [
        put_entries(&store, &rows, &[]),
        put_record(&store, &record, Some(&lists)),
    ] {
        assert!(matches!(refused, Err(StoreError::AccountForgotten)));
    }
    put_entries(
        &store,
        std::slice::from_ref(&carol),
        std::slice::from_ref(&bob.jid),
    )
    .map_err(|error| format!("{error:?}"))?;
    drop(guard);
    assert_eq!(stored_records(&storage)?, 0);
    assert_eq!(stored_rows(&storage)?.len(), 1);

    let fence = forgotten.fence_room(DOMAIN, ROOM);
    assert!(matches!(
        put_entries(&store, std::slice::from_ref(&bob), &[]),
        Err(StoreError::RoomDestroyed)
    ));
    drop(fence);
    put_record(&store, &record, Some(&lists)).map_err(|error| format!("{error:?}"))?;
    assert_eq!(stored_records(&storage)?, 1);
    assert_eq!(stored_rows(&storage)?.len(), 2);
    Ok(())
}

#[test]
fn a_record_that_names_a_co_owner_or_holder_being_deleted_is_refused() -> TestResult {
    let (_directory, storage, forgotten, store) = store()?;
    let config = RoomConfig::default();
    let co_owned = super::super::record::encode(
        [("alice@localhost", None), ("bob@localhost", None)].into_iter(),
        "alice@localhost",
        &config,
        None,
    );
    let held = super::super::record::encode(
        [("alice@localhost", None)].into_iter(),
        "bob@localhost",
        &config,
        None,
    );

    let guard = forgotten.insert("bob@localhost");
    for record in [&co_owned, &held] {
        assert!(matches!(
            put_record(&store, record, None),
            Err(StoreError::AccountForgotten)
        ));
    }
    let change = StoredLists::Change {
        put: Vec::new(),
        delete: vec!["bob@localhost".into()],
    };
    put_record(&store, &alice_record(), Some(&change)).map_err(|error| format!("{error:?}"))?;
    drop(guard);
    assert_eq!(stored_records(&storage)?, 1);
    Ok(())
}

#[test]
fn becoming_persistent_replaces_every_entry_left_under_the_room() -> TestResult {
    let (_directory, storage, _, store) = store()?;
    let record = alice_record();
    let left: Vec<_> = (0..3).map(|index| ban_of(index, "left")).collect();
    put_entries(&store, &left, &[]).map_err(|error| format!("{error:?}"))?;

    let lists = StoredLists::Replace(vec![ban_of(1, TREASON), ban_of(7, TREASON)]);
    put_record(&store, &record, Some(&lists)).map_err(|error| format!("{error:?}"))?;
    let rows = stored_rows(&storage)?;
    let jids: Vec<&str> = rows.iter().map(|row| &*row.jid).collect();
    assert_eq!(jids, ["m01@localhost", "m07@localhost"]);

    put_record(&store, &record, None).map_err(|error| format!("{error:?}"))?;
    assert_eq!(
        stored_rows(&storage)?.len(),
        2,
        "a record alone keeps the lists"
    );
    assert!(block_on(store.delete(ROOM))?);
    assert!(stored_rows(&storage)?.is_empty());
    Ok(())
}
