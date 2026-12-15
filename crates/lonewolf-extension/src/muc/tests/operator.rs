// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use futures_executor::block_on;
use lonewolf_storage::{RedbStorage, StorageError};
use lonewolf_xmpp::stanza::{IqType, PresenceType};

use super::affiliations::{item, query};
use super::persistence::{create, destroy, listed, persistent_room, submit};
use super::rooms::{
    ALICE, BOB, CAROL, OWNER, ROOM, SECONDWITCH, change_subject, enter, error_of, iq, join, leave,
    occupant, presence, room_with_bob,
};
use super::support::{G, Harness, Out, SERVICE, assert_destroy_notice, el, record};
use crate::ExtensionFuture;
use crate::muc::room::{Ended, RELIABLE_HEADROOM, ROOM_MAILBOX};
use crate::muc::{Muc, delete_stored_room, stored_rooms};
use crate::service::{RoomDestruction, RoomFacts, ServiceHandler, ServiceRoom, ServiceRoomState};

const UNCONFIGURED: &str = "conference.gone.localhost";
const REASON: &str = "Closed by the operator";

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

fn facts(owners: &[&str], persistent: bool, public: bool, occupants: usize) -> RoomFacts {
    RoomFacts {
        owners: owners.iter().copied().map(Box::from).collect(),
        persistent,
        public,
        occupants,
    }
}

fn live(owners: &[&str], persistent: bool, public: bool, occupants: usize) -> ServiceRoomState {
    ServiceRoomState::Live(facts(owners, persistent, public, occupants))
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

fn affiliate(h: &Harness, affiliation: &str, jid: &str) {
    h.send(iq(
        IqType::Set,
        ALICE,
        ROOM,
        query(vec![item(affiliation, jid)]),
    ))
    .unwrap();
    let answer = &h.sends_until_one_to(ALICE)[0].xml;
    assert!(answer.contains("type=\"result\""), "{answer}");
}

pub(super) fn dormant(h: &Harness, real: &str, room: &str) {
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
            row("a", live(&["alice@localhost"], true, true, 0)),
            row("b", live(&["alice@localhost"], false, false, 2)),
            row("c", ServiceRoomState::Undecodable),
            row(
                "d",
                ServiceRoomState::Stored(facts(&["carol@localhost"], true, false, 0))
            ),
        ]
    );
}

#[test]
fn every_owner_is_listed_while_running_dormant_and_stored() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    affiliate(&h, "owner", "bob@localhost");
    let owners = ["alice@localhost", "bob@localhost"];

    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live(&owners, true, false, 1))]
    );
    leave(&h, ALICE, "room", "owner");
    assert!(h.registry().is_dormant("room"));
    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live(&owners, true, false, 0))]
    );
    assert_eq!(
        block_on(stored_rooms(&h.storage, SERVICE, None, limit(10))).unwrap(),
        [row(
            "room",
            ServiceRoomState::Stored(facts(&owners, true, false, 0))
        )]
    );
}

#[test]
fn revoked_owner_leaves_the_listing() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    affiliate(&h, "owner", "bob@localhost");
    assert_eq!(
        rooms(&h, None, 10),
        [row(
            "room",
            live(&["alice@localhost", "bob@localhost"], true, false, 1)
        )]
    );

    affiliate(&h, "none", "bob@localhost");
    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live(&["alice@localhost"], true, false, 1))]
    );
}

#[test]
fn live_room_is_listed_once_over_its_record() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    assert_eq!(h.stored(SERVICE).len(), 1);

    assert_eq!(
        rooms(&h, None, 10),
        [row("room", live(&["alice@localhost"], true, false, 1))]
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
        [row("room", live(&["alice@localhost"], false, false, 1))]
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
                ServiceRoomState::Stored(facts(&["alice@localhost"], true, false, 0))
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

fn destroying<'a>(
    h: &'a Harness,
    room: &'a str,
    reason: Option<&'a str>,
) -> ExtensionFuture<'a, Result<RoomDestruction, StorageError>> {
    <Muc<G> as ServiceHandler<G, RedbStorage>>::destroy_room(
        &h.muc, SERVICE, &h.storage, room, reason,
    )
    .unwrap()
}

fn destroy_room(h: &Harness, room: &str, reason: Option<&str>) -> RoomDestruction {
    block_on(destroying(h, room, reason)).unwrap()
}

fn outcome(destruction: &RoomDestruction) -> &'static str {
    match destruction {
        RoomDestruction::Absent => "absent",
        RoomDestruction::Destroyed => "destroyed",
        RoomDestruction::Ending(_) => "ending",
    }
}

fn ending(destruction: RoomDestruction) -> ExtensionFuture<'static, Option<bool>> {
    match destruction {
        RoomDestruction::Ending(ending) => ending,
        other => panic!("expected ending, got {}", outcome(&other)),
    }
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn answered(ending: &mut ExtensionFuture<'static, Option<bool>>) -> Option<bool> {
    match poll_once(ending) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("the room's actor has not answered"),
    }
}

fn coven_with_bob(h: &Harness) {
    assert!(create(h, ALICE, "coven"));
    let answer = submit(h, ALICE, "coven", &[]);
    assert!(answer.contains("type=\"result\""), "{answer}");
    enter(h, BOB, "coven", "bob");
}

fn by_recipient(mut sent: Vec<Out>) -> Vec<Out> {
    sent.sort_by(|a, b| a.to.cmp(&b.to));
    sent
}

#[test]
fn operator_destroys_a_running_room_and_every_occupant_is_told_the_reason() {
    let h = Harness::new(None);
    coven_with_bob(&h);

    let mut ending = ending(destroy_room(&h, "coven", Some(REASON)));
    let sent = by_recipient(h.delivered());
    assert_eq!(answered(&mut ending), Some(true));

    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_destroy_notice(&sent[0], ALICE, &occupant("coven", "owner"), Some(REASON));
    assert_destroy_notice(&sent[1], BOB, &occupant("coven", "bob"), Some(REASON));
    assert!(h.routed().is_empty(), "nobody gets an IQ result");
    assert!(rooms(&h, None, 10).is_empty());
    h.poll();
    assert_eq!(h.registry().entries(), 0);
    assert!(h.registry().held_by("alice@localhost").is_empty());
}

#[test]
fn operator_destroy_without_a_reason_sends_an_empty_destroy() {
    let h = Harness::new(None);
    coven_with_bob(&h);

    let mut ending = ending(destroy_room(&h, "coven", None));
    let sent = by_recipient(h.delivered());
    assert_eq!(answered(&mut ending), Some(true));

    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_destroy_notice(&sent[0], ALICE, &occupant("coven", "owner"), None);
    assert_destroy_notice(&sent[1], BOB, &occupant("coven", "bob"), None);
}

#[test]
fn operator_destroys_a_dormant_room_at_once() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    let answer = submit(&h, ALICE, "coven", &[("muc#roomconfig_publicroom", "1")]);
    assert!(answer.contains("type=\"result\""), "{answer}");
    leave(&h, ALICE, "coven", "owner");
    assert!(h.registry().is_dormant("coven"));
    assert!(listed(&h).contains("coven@"));
    let held = h.registry().rooms();

    assert_eq!(
        outcome(&destroy_room(&h, "coven", Some(REASON))),
        "destroyed"
    );
    assert!(h.sends().is_empty());
    assert!(h.stored(SERVICE).is_empty());
    assert!(!listed(&h).contains("coven@"));
    assert_eq!(h.registry().rooms(), held - 1);
    assert!(h.registry().held_by("alice@localhost").is_empty());
    assert_eq!(h.live_rooms(), 0, "no actor was started");

    let h = h.restarted(None).unwrap();
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn operator_destroys_a_running_persistent_room_and_its_record() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    assert_eq!(h.stored(SERVICE).len(), 1);

    let mut ending = ending(destroy_room(&h, "coven", None));
    let sent = h.sends_until_one_to(ALICE);
    assert_eq!(answered(&mut ending), Some(true));
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_destroy_notice(&sent[0], ALICE, &occupant("coven", "owner"), None);
    assert!(h.stored(SERVICE).is_empty());

    drop(ending);
    let h = h.restarted(None).unwrap();
    assert!(h.stored(SERVICE).is_empty());
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn operator_destroy_of_an_unknown_room_is_absent() {
    let h = Harness::new(None);

    assert_eq!(outcome(&destroy_room(&h, "coven", None)), "absent");
    assert!(h.sends().is_empty());
    assert!(h.routed().is_empty());
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn operator_destroy_deletes_an_undecodable_record() {
    let h = Harness::new(None);
    h.store_record(SERVICE, "bad", &[0xff]);
    h.start().unwrap();

    assert_eq!(outcome(&destroy_room(&h, "bad", None)), "destroyed");
    assert!(h.stored(SERVICE).is_empty());
}

#[test]
fn delete_stored_room_removes_a_record_of_an_unconfigured_domain() {
    let h = Harness::new(None);
    h.store_record(UNCONFIGURED, "coven", &record("alice@localhost"));

    assert!(block_on(delete_stored_room(&h.storage, UNCONFIGURED, "coven")).unwrap());
    assert!(h.stored(UNCONFIGURED).is_empty());
    assert!(!block_on(delete_stored_room(&h.storage, UNCONFIGURED, "coven")).unwrap());
}

#[test]
fn room_id_is_reusable_once_the_destroy_has_answered() {
    let h = Harness::new(None);
    coven_with_bob(&h);
    let mut ending = ending(destroy_room(&h, "coven", None));
    h.delivered();
    assert_eq!(answered(&mut ending), Some(true));

    let created = enter(&h, CAROL, "coven", "carol");
    assert!(
        created.iter().any(|out| out.to == CAROL
            && out.xml.contains("<status code=\"201\"/>")
            && out.xml.contains("affiliation=\"owner\"")),
        "{created:?}"
    );
}

#[test]
fn store_queued_behind_an_operator_destroy_is_refused() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    let write = h.begin_write();
    change_subject(&h, ALICE, "coven");
    h.poll();
    assert!(h.sends().is_empty(), "the store waits for the writer");

    let mut destroying = destroying(&h, "coven", None);
    assert!(
        poll_once(&mut destroying).is_pending(),
        "the destroy fenced the room and waits for the writer"
    );
    drop(write);
    let mut ending = ending(h.alongside(&mut destroying).unwrap());

    let sent = h.sends_until(2);
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(
        error_of(&sent[0].xml),
        ("cancel".into(), "internal-server-error".into())
    );
    assert_destroy_notice(&sent[1], ALICE, &occupant("coven", "owner"), None);
    assert_eq!(answered(&mut ending), Some(true));
    assert!(h.stored(SERVICE).is_empty());
}

#[test]
fn owner_destroy_before_an_operator_destroy_leaves_nothing_to_destroy() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    destroy(&h, ALICE, "coven");
    h.poll();

    assert_eq!(outcome(&destroy_room(&h, "coven", Some(REASON))), "absent");
    assert!(h.sends().is_empty());
}

#[test]
fn operator_destroy_overtakes_a_queued_owner_destroy() {
    let h = Harness::new(None);
    coven_with_bob(&h);
    h.send(iq(
        IqType::Set,
        ALICE,
        &format!("coven@{SERVICE}"),
        el("query", OWNER).child(el("destroy", OWNER).child(el("reason", OWNER).text("mine"))),
    ))
    .unwrap();

    let mut ending = ending(destroy_room(&h, "coven", Some("ops")));
    let sent = h.delivered();
    assert_eq!(answered(&mut ending), Some(true));

    let (answers, notices): (Vec<_>, Vec<_>) =
        sent.into_iter().partition(|out| out.xml.starts_with("<iq"));
    let notices = by_recipient(notices);
    assert_eq!(notices.len(), 2, "{notices:?}");
    assert_destroy_notice(&notices[0], ALICE, &occupant("coven", "owner"), Some("ops"));
    assert_destroy_notice(&notices[1], BOB, &occupant("coven", "bob"), Some("ops"));
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].to, ALICE);
    assert_eq!(
        error_of(&answers[0].xml),
        ("cancel".into(), "item-not-found".into())
    );
}

#[test]
fn account_deletion_racing_an_operator_destroy() {
    let h = Harness::new(None);
    coven_with_bob(&h);

    h.delete_account("alice@localhost");
    let mut ending = ending(destroy_room(&h, "coven", Some(REASON)));
    let sent = by_recipient(h.delivered());
    assert_eq!(answered(&mut ending), Some(true));

    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_destroy_notice(&sent[0], ALICE, &occupant("coven", "owner"), Some(REASON));
    assert_destroy_notice(&sent[1], BOB, &occupant("coven", "bob"), Some(REASON));
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn operator_destroy_reaches_a_room_whose_mailbox_is_full() {
    let h = Harness::new(None);
    assert!(create(&h, ALICE, "coven"));
    submit(&h, ALICE, "coven", &[]);
    let owner = occupant("coven", "owner");
    for _ in 0..ROOM_MAILBOX {
        h.send(presence(
            ALICE,
            &owner,
            "keep",
            PresenceType::Available,
            &[],
        ))
        .unwrap();
    }
    for _ in 0..RELIABLE_HEADROOM {
        h.send(presence(
            BOB,
            &occupant("coven", "bob"),
            "leave",
            PresenceType::Unavailable,
            &[],
        ))
        .unwrap();
    }
    let full = Some(ROOM_MAILBOX + RELIABLE_HEADROOM);
    assert_eq!(h.registry().queued("coven"), full);

    let mut ending = ending(destroy_room(&h, "coven", None));
    assert_eq!(
        h.registry().queued("coven"),
        full,
        "the destroy queued nothing"
    );
    let sent = h.delivered();
    assert_eq!(answered(&mut ending), Some(true));
    assert_destroy_notice(&sent[0], ALICE, &owner, None);
    assert_eq!(
        sent.iter()
            .filter(|out| out.xml.contains("<destroy"))
            .count(),
        1
    );
}

#[test]
fn operator_ending_a_dormant_room_just_woken_by_a_join() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    leave(&h, ALICE, "coven", "owner");
    assert!(h.registry().is_dormant("coven"));
    h.send(join(BOB, &occupant("coven", "bob"))).unwrap();

    let Ended::Condemned(receiver) = h.registry().end("coven", None) else {
        panic!("the woken room was not condemned");
    };
    let sent = h.sends_until_one_to(BOB);
    assert_eq!(receiver.try_recv(), Ok(true));
    assert!(
        sent.iter().all(|out| !out.xml.contains("<destroy")),
        "{sent:?}"
    );
    assert!(
        sent.iter().any(|out| out.to == BOB
            && out.xml.contains("<status code=\"201\"/>")
            && out.xml.contains("affiliation=\"owner\"")),
        "{sent:?}"
    );
    assert!(h.stored(SERVICE).is_empty());
}
