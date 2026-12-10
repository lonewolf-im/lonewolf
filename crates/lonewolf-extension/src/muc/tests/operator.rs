// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use futures_executor::block_on;
use lonewolf_storage::RedbStorage;

use super::persistence::{create, destroy, persistent_room, submit};
use super::rooms::{ALICE, BOB, CAROL, SECONDWITCH, enter, join, leave, room_with_bob};
use super::support::{G, Harness, SERVICE, record};
use crate::muc::{Muc, stored_rooms};
use crate::service::{RoomFacts, ServiceHandler, ServiceRoom, ServiceRoomState};

const UNCONFIGURED: &str = "conference.gone.localhost";

fn limit(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).unwrap()
}

fn rooms_of(
    h: &Harness,
    domain: &str,
    after: Option<&str>,
    count: usize,
) -> Option<Vec<ServiceRoom>> {
    <Muc<G> as ServiceHandler<G, RedbStorage>>::rooms(
        &h.muc,
        domain,
        &h.storage,
        after,
        limit(count),
    )
    .map(|listing| block_on(listing).unwrap())
}

fn rooms(h: &Harness, after: Option<&str>, count: usize) -> Vec<ServiceRoom> {
    rooms_of(h, SERVICE, after, count).unwrap()
}

fn facts(owner: &str, persistent: bool, public: bool, occupants: usize) -> RoomFacts {
    RoomFacts {
        owner: owner.into(),
        persistent,
        public,
        occupants,
    }
}

fn live(owner: &str, persistent: bool, public: bool, occupants: usize) -> ServiceRoomState {
    ServiceRoomState::Live(facts(owner, persistent, public, occupants))
}

fn row(room: &str, state: ServiceRoomState) -> ServiceRoom {
    ServiceRoom {
        room: room.into(),
        state,
    }
}

fn ids(rows: &[ServiceRoom]) -> Vec<&str> {
    rows.iter().map(|row| &*row.room).collect()
}

fn occupants(h: &Harness) -> usize {
    match &rooms(h, None, 10)[..] {
        [
            ServiceRoom {
                state: ServiceRoomState::Live(facts),
                ..
            },
        ] => facts.occupants,
        other => panic!("expected one live room, got {other:?}"),
    }
}

fn dormant(h: &Harness, real: &str, room: &str) {
    persistent_room(h, real, room);
    leave(h, real, room, "owner");
    assert!(h.registry().is_dormant(room));
}

#[test]
fn rooms_lists_running_dormant_stored_and_undecodable_rooms_in_byte_order() {
    let h = Harness::new(None);
    h.store_record(SERVICE, "c", &[0xff]);
    h.start().unwrap();
    persistent_room(&h, ALICE, "a");
    let answer = submit(&h, ALICE, "a", &[("muc#roomconfig_publicroom", "1")]);
    assert!(answer.contains("type=\"result\""), "{answer}");
    leave(&h, ALICE, "a", "owner");
    assert!(h.registry().is_dormant("a"));
    assert!(create(&h, ALICE, "b"));
    submit(&h, ALICE, "b", &[]);
    enter(&h, BOB, "b", "bob");
    h.store_record(SERVICE, "d", &record("carol@localhost"));

    assert_eq!(
        rooms(&h, None, 10),
        [
            row("a", live("alice@localhost", true, true, 0)),
            row("b", live("alice@localhost", false, false, 2)),
            row("c", ServiceRoomState::Undecodable),
            row(
                "d",
                ServiceRoomState::Stored(facts("carol@localhost", true, false, 0))
            ),
        ]
    );
}

#[test]
fn live_room_is_listed_once_over_its_record() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    assert_eq!(h.stored(SERVICE).len(), 1);

    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live("alice@localhost", true, false, 1))]
    );
}

#[test]
fn rooms_pages_with_after_and_limit_across_both_sources() {
    let h = Harness::new(None);
    assert!(create(&h, ALICE, "a"));
    dormant(&h, BOB, "b");
    h.store_record(SERVICE, "c", &[0xff]);
    assert!(create(&h, CAROL, "d"));
    dormant(&h, ALICE, "e");
    let all = rooms(&h, None, 10);
    assert_eq!(ids(&all), ["a", "b", "c", "d", "e"]);

    let first = rooms(&h, None, 2);
    let second = rooms(&h, Some(&first[1].room), 2);
    let third = rooms(&h, Some(&second[1].room), 2);
    assert_eq!((first.len(), second.len(), third.len()), (2, 2, 1));
    assert_eq!([first, second, third].concat(), all);
    assert_eq!(rooms(&h, Some("bb"), 10), all[2..]);
}

#[test]
fn occupant_count_follows_joins_and_leaves() {
    let h = Harness::new(None);
    room_with_bob(&h);
    assert_eq!(occupants(&h), 2);

    h.outbound.sender.hold(CAROL);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.poll();
    assert_eq!(occupants(&h), 3, "published before the join is delivered");
    h.outbound.sender.release();
    h.delivered();

    h.outbound.sender.hold(ALICE);
    leave(&h, CAROL, "room", "secondwitch");
    assert_eq!(occupants(&h), 2, "published before the leave is delivered");
    h.outbound.sender.release();
    h.delivered();
}

#[test]
fn locked_room_is_listed_and_destroyed_room_is_not() {
    let h = Harness::new(None);
    assert!(create(&h, ALICE, "room"));
    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live("alice@localhost", false, false, 1))]
    );

    destroy(&h, ALICE, "room");
    assert!(rooms(&h, None, 10).is_empty());
}

#[test]
fn room_ended_by_deleting_its_owner_is_unlisted_before_its_notices_are_delivered() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.hold(BOB);

    h.delete_account("alice@localhost");
    h.sends_until_one_to(BOB);
    assert_eq!(
        rooms(&h, None, 10),
        [],
        "unlisted while bob's destroy notice is pending"
    );
}

#[test]
fn listing_does_not_wake_a_dormant_room() {
    let h = Harness::new(None);
    dormant(&h, ALICE, "a");

    assert_eq!(ids(&rooms(&h, None, 10)), ["a"]);
    assert!(h.registry().is_dormant("a"));
    assert_eq!(h.live_rooms(), 0, "no actor was detached");
}

#[test]
fn rooms_of_a_domain_the_muc_does_not_serve_is_none() {
    let h = Harness::new(None);
    h.store_record(UNCONFIGURED, "coven", &record("alice@localhost"));

    assert!(rooms_of(&h, UNCONFIGURED, None, 10).is_none());
}

#[test]
fn stored_rooms_lists_an_unconfigured_domain_from_storage() {
    let h = Harness::new(None);
    h.store_record(UNCONFIGURED, "coven", &record("alice@localhost"));
    h.store_record(UNCONFIGURED, "heath", &[0xff]);
    let stored = h.stored(UNCONFIGURED);

    let listed = block_on(stored_rooms(&h.storage, UNCONFIGURED, None, limit(10))).unwrap();
    assert_eq!(
        listed,
        [
            row(
                "coven",
                ServiceRoomState::Stored(facts("alice@localhost", true, false, 0))
            ),
            row("heath", ServiceRoomState::Undecodable),
        ]
    );
    let next = block_on(stored_rooms(
        &h.storage,
        UNCONFIGURED,
        Some("coven"),
        limit(1),
    ))
    .unwrap();
    assert_eq!(ids(&next), ["heath"]);
    assert_eq!(h.stored(UNCONFIGURED), stored);
}
