// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use lonewolf_storage::RedbStorage;
use lonewolf_xmpp::stanza::IqType;

use super::iq::{answer, forwarded, relayed, version};
use super::persistence::persistent_room;
use super::rooms::{
    ALICE, BOB, CAROL, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, assert_refused, enter, groupchat,
    iq, join, leave, open_room, room_with_bob,
};
use super::support::{G, Harness, SERVICE, el};
use crate::ExtensionFuture;
use crate::muc::Muc;
use crate::muc::metrics::{DepartureReason, RefusalReason};
use crate::service::ServiceHandler;

const INFO: &str = "http://jabber.org/protocol/disco#info";

fn close(h: &Harness) -> ExtensionFuture<'_, ()> {
    <Muc<G> as ServiceHandler<G, RedbStorage>>::close(&h.muc)
}

fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

fn notice(from: &str, to: &str, affiliation: &str, jid: Option<&str>) -> String {
    let jid = jid.map_or(String::new(), |jid| format!(" jid=\"{jid}\""));
    format!(
        "<presence xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" type=\"unavailable\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><item affiliation=\"{affiliation}\" role=\"none\"{jid}/><status code=\"110\"/><status code=\"332\"/></x></presence>"
    )
}

#[test]
fn closing_room_sends_each_visit_only_its_own_notice() {
    let h = Harness::new(None);
    open_room(&h);
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();

    h.alongside(close(&h));

    let sent = h.sends();
    let xml: Vec<(&str, &str, &str)> = sent
        .iter()
        .map(|out| (out.to.as_str(), out.from.as_str(), out.xml.as_str()))
        .collect();
    assert_eq!(
        xml,
        [
            (
                ALICE,
                FIRSTWITCH,
                notice(FIRSTWITCH, ALICE, "owner", Some(ALICE)).as_str()
            ),
            (
                BOB,
                THIRDWITCH,
                notice(THIRDWITCH, BOB, "none", None).as_str()
            ),
            (
                CAROL,
                SECONDWITCH,
                notice(SECONDWITCH, CAROL, "none", None).as_str()
            ),
        ]
    );
    assert!(h.routed().is_empty());
    assert_eq!(h.live_rooms(), 0);
    assert_eq!(h.registry().rooms(), 0, "a temporary room ends");
    let metrics = &h.muc.metrics;
    assert_eq!(metrics.departures(DepartureReason::Shutdown), 3);
    assert_eq!(metrics.departures(DepartureReason::Destroyed), 0);
    assert_eq!(metrics.occupants(), 0);
}

#[test]
fn closing_service_refuses_a_join_a_message_and_a_discovery_request_and_creates_no_room() {
    let h = Harness::new(None);
    open_room(&h);
    let closing = close(&h);
    let rejoin = h.send(join(BOB, THIRDWITCH));
    assert_refused(&h, rejoin, BOB, ("wait", "resource-constraint"));
    h.alongside(closing);
    h.sends();

    for (from, stanza) in [
        (ALICE, join(ALICE, FIRSTWITCH)),
        (ALICE, groupchat(ALICE, ROOM)),
        (BOB, iq(IqType::Get, BOB, ROOM, el("query", INFO))),
        (CAROL, join(CAROL, "heath@conference.localhost/secondwitch")),
    ] {
        let result = h.send(stanza);
        assert_refused(&h, result, from, ("wait", "resource-constraint"));
    }
    assert!(h.sends().is_empty());
    assert_eq!(h.live_rooms(), 0);
    assert_eq!(h.registry().rooms(), 0);
    let metrics = &h.muc.metrics;
    assert_eq!(metrics.refusals(RefusalReason::Unavailable), 5);
    assert_eq!(metrics.rooms(), 0);
}

#[test]
fn closing_service_wakes_no_dormant_room() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");
    leave(&h, ALICE, "coven", "owner");
    let stored = h.stored(SERVICE);
    assert_eq!(h.live_rooms(), 0);

    let mut closing = close(&h);
    assert_eq!(poll_once(&mut closing), Poll::Ready(()));
    let coven = format!("coven@{SERVICE}");
    let result = h.send(iq(IqType::Get, BOB, &coven, el("query", INFO)));
    assert_refused(&h, result, BOB, ("wait", "resource-constraint"));
    let result = h.send(join(ALICE, &format!("{coven}/owner")));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));

    assert_eq!(h.live_rooms(), 0);
    assert_eq!(h.registry().rooms(), 1, "the dormant room keeps its slot");
    assert_eq!(h.stored(SERVICE), stored);
}

#[test]
fn closing_phase_ends_when_every_room_has_closed() {
    let h = Harness::new(None);
    open_room(&h);
    enter(&h, BOB, "heath", "thirdwitch");
    h.outbound.sender.hold(BOB);

    let mut closing = close(&h);
    h.poll();
    assert_eq!(poll_once(&mut closing), Poll::Pending);
    assert_eq!(
        h.live_rooms(),
        1,
        "the room of the held visit has not closed"
    );

    h.outbound.sender.release();
    h.alongside(closing);
    assert_eq!(h.live_rooms(), 0);
}

#[test]
fn closing_service_without_running_rooms_ends_at_once() {
    let h = Harness::new(None);
    let mut closing = close(&h);
    assert_eq!(poll_once(&mut closing), Poll::Ready(()));
}

#[test]
fn answer_that_arrives_while_the_room_closes_is_not_relayed() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, THIRDWITCH, "v1")).unwrap();
    let (_, id) = forwarded(&h);
    h.outbound.sender.hold(BOB);
    let mut closing = close(&h);
    h.poll();
    assert_eq!(poll_once(&mut closing), Poll::Pending);

    let _ = h.send(answer(BOB, FIRSTWITCH, &id));

    assert!(relayed(&h).is_empty());
    h.outbound.sender.release();
    h.alongside(closing);
}
