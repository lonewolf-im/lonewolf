// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, UNIX_EPOCH};

use parking_lot::Mutex as PlMutex;

use super::{
    ALICE, BOB, CAROL, ROOM, Rig, Stored, World, change_subject, destroy, forward_as, info, join,
    joined, kept, leave, listed_in, named, owner, persistence, public, roles, submit,
};
use crate::muc::room::{
    Affiliation, Command, Event, InfoTarget, Output, OwnerRequest, Reply, Role, RoomConfig,
    RoomRecord, RoomWrite, Submission,
};
use crate::service::RoomFacts;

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
    let Some(Stored::Put(room, record)) = world.store.take().pop() else {
        panic!("making the room persistent stores it");
    };
    assert_eq!((&*room, &*record.owner), (ROOM, "alice@localhost"));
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
        owner: "alice@localhost".into(),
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
    futures_executor::block_on(world.registry.deliver(ROOM, world.command(leave(BOB))));
    futures_executor::block_on(
        world
            .registry
            .deliver(ROOM, world.command(super::undeliverable(ALICE, 0))),
    );
    assert_eq!(world.outbound.detached.get(), detached);
    assert!(world.registry.is_dormant(ROOM));
    assert!(world.registry.claim(ROOM, "id", "alice", ALICE).is_none());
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
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.registry.rooms(), 1);
    assert_eq!(
        listed_in(world.registry.listing()),
        super::row(Some("The Coven"))
    );

    world.outbound.accepting.set(true);
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    let outputs = world.outputs();
    assert!(!joined(&outputs[0]).1, "the room kept its state");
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
    let Some(Event::Joined { history, .. }) = &outputs[0].event else {
        panic!("expected a join");
    };
    let kept: Vec<&str> = history.iter().map(|entry| &*entry.xml).collect();
    assert_eq!(kept, ["<body>Fair is foul</body>"]);
    assert!(
        world.store.take().iter().all(|write| match write {
            Stored::Put(_, record) => record.subject.is_none(),
            Stored::Delete(_) => true,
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
    let Some(Event::Joined {
        subject, members, ..
    }) = &outputs[0].event
    else {
        panic!("the room still exists");
    };
    assert!(subject.is_none(), "the subject did not change");
    assert_eq!(members.len(), 2);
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
        matches!(&writes[1], Stored::Put(_, RoomRecord { subject: Some(subject), .. }) if &*subject.xml == "<subject>Toil</subject>")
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
    let Some(Stored::Put(_, record)) = world.store.take().pop() else {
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
    let Some(Stored::Put(_, record)) = world.store.take().pop() else {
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
    let Some(Stored::Put(_, record)) = world.store.take().pop() else {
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
        owner: "alice@localhost".into(),
        config: RoomConfig {
            persistent: true,
            maxusers: std::num::NonZeroUsize::new(500),
            maxhistoryfetch: Some(50),
            ..RoomConfig::default()
        },
        subject: None,
    };
    world.registry.restore(ROOM, record);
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
    let Some(Stored::Put(_, stored)) = world.store.take().pop() else {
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

    let command = Command {
        request: None,
        kind: change_subject(ALICE, "<subject>Toil</subject>"),
        charge: None,
    };
    let Some(RoomWrite::Put(bytes)) = rig.room.pending_write(&command, &rig.limits, rig.wall)
    else {
        panic!("a subject change in a persistent room is stored");
    };
    let record = RoomRecord::decode(&bytes).unwrap();
    assert_eq!(&*record.owner, "alice@localhost");
    assert_eq!(record.config, rig.room.config);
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
