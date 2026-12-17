// SPDX-License-Identifier: Apache-2.0

use async_channel::TryRecvError;

use super::super::registry::Ended;
use super::{A, ALICE, BOB, ROOM, World, change_subject, join, persistence, submit, unlock};
use crate::muc::room::{Event, Output};

fn closed_targets(output: &Output<A>) -> Vec<&str> {
    let Some(Event::Closed { targets, .. }) = &output.event else {
        panic!("expected the close event");
    };
    targets.iter().map(|target| &*target.real).collect()
}

#[test]
fn closing_persistent_room_writes_nothing_and_turns_dormant() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world.send(change_subject(ALICE, "Fire Burn")).unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    assert!(!world.store.take().is_empty());

    let closing = world.registry.close();
    world.step();

    assert!(world.store.take().is_empty(), "closing stores nothing");
    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1);
    assert_eq!(closed_targets(&outputs[0]), [ALICE, BOB]);
    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.registry.rooms(), 1, "the room keeps its slot");
    assert_eq!(world.outbound.live(), 0);
    assert_eq!(closing.len(), 1);
    assert_eq!(closing[0].try_recv(), Err(TryRecvError::Closed));
}

#[test]
fn commands_queued_before_the_close_are_dropped() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.step();
    world.outputs();
    world.send(join(BOB, "bob")).unwrap();

    let closing = world.registry.close();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1, "the queued join is not applied");
    assert_eq!(closed_targets(&outputs[0]), [ALICE]);
    assert_eq!(world.registry.entries(), 0);
    assert_eq!(world.registry.rooms(), 0);
    assert_eq!(world.registry.service_queued_bytes(), 0);
    assert_eq!(closing[0].try_recv(), Err(TryRecvError::Closed));
}

#[test]
fn operator_verdict_that_arrives_with_the_close_is_answered_first() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.step();
    world.outputs();

    let Ended::Condemned(verdict) = world.registry.end(ROOM, None) else {
        panic!("the room is not running");
    };
    let closing = world.registry.close();
    world.step();

    assert_eq!(verdict.try_recv(), Ok(true));
    let outputs = world.outputs();
    assert!(matches!(outputs[0].event, Some(Event::Destroyed { .. })));
    assert!(closed_targets(&outputs[1]).is_empty());
    assert_eq!(closing[0].try_recv(), Err(TryRecvError::Closed));
}
