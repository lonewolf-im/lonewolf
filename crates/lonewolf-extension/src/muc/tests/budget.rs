// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::stanza::{IqType, MessageType, PresenceType, RoutedStanza, StanzaType};

use super::rooms::{
    ALICE, BOB, CLIENT, OWNER, ROOM, THIRDWITCH, join, open_room, presence, report, visit_of,
};
use super::support::{G, Harness, Out, el, stanza};
use crate::delivery::HandlerError;
use crate::muc::message::groupchat_copy;
use crate::muc::room::QueueBudgets;
use crate::service::{LaneId, Undeliverable};

const LIMIT: &str = "max_message_bytes = 65536";
const MAX_MESSAGE_BYTES: usize = 65_536;
const BODY_BYTES: usize = 60_000;
const ROOM_BUDGET: usize = 1 << 20;
const SERVICE_BUDGET: usize = 64 << 20;
const MAX_SENDS: usize = 32;
const CAROL: &str = "carol@localhost/tablet";
const SECONDWITCH: &str = "room@conference.localhost/secondwitch";
// Bounds the fixed command charge plus the request's id and JIDs, beyond the queued copy.
const MAX_CHARGE_BEYOND_COPY: usize = 1_280;

fn big_groupchat(from: &str, room: &str, id: &str) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Groupchat),
        from,
        room,
        Some(id),
        &[el("body", CLIENT).text(&"x".repeat(BODY_BYTES))],
    )
}

fn copy_bytes(message: &RoutedStanza<G>) -> usize {
    let arena = Arena::try_new(ArenaConfig::default()).unwrap();
    groupchat_copy(&message.resolve().unwrap(), MAX_MESSAGE_BYTES, arena)
        .unwrap()
        .reserved_bytes()
}

fn condition(result: &Result<(), HandlerError>) -> Option<(String, String)> {
    result.as_ref().err().map(|error| {
        let condition = error.condition();
        (
            condition.error_type().to_owned(),
            condition.as_str().to_owned(),
        )
    })
}

fn assert_resource_constraint(result: &Result<(), HandlerError>, what: &str) {
    assert_eq!(
        condition(result),
        Some(("wait".to_owned(), "resource-constraint".to_owned())),
        "{what}"
    );
}

fn send_until_refused(h: &Harness, from: &str, room: &str, prefix: &str) -> Vec<String> {
    let mut accepted = Vec::new();
    for index in 0..MAX_SENDS {
        let id = format!("{prefix}{index:02}");
        let result = h.send(0, big_groupchat(from, room, &id));
        if result.is_err() {
            assert_resource_constraint(&result, &id);
            return accepted;
        }
        accepted.push(id);
    }
    panic!("no groupchat to {room} was refused within {MAX_SENDS} sends");
}

fn assert_fills_budget(accepted: usize, copy: usize, budget: usize) {
    assert!(
        accepted * copy <= budget,
        "{accepted} copies of {copy} bytes exceed {budget} bytes"
    );
    assert!(
        (accepted + 1) * (copy + MAX_CHARGE_BEYOND_COPY) > budget,
        "refused after {accepted} copies of {copy} bytes, below {budget} bytes"
    );
}

fn reflected_ids(delivered: &[Out], to: &str) -> Vec<String> {
    delivered
        .iter()
        .filter(|out| out.to == to && out.xml.starts_with("<message"))
        .map(|out| {
            let start = out.xml.find(" id=\"").expect(&out.xml) + " id=\"".len();
            let end = start + out.xml[start..].find('"').unwrap();
            out.xml[start..end].to_owned()
        })
        .collect()
}

fn room_on_two_lanes(h: &Harness) {
    open_room(h);
    h.send(1, join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
}

pub(super) fn unlock(owner: &str, room: &str) -> RoutedStanza<G> {
    stanza(
        StanzaType::Iq(IqType::Set),
        owner,
        room,
        Some("unlock"),
        &[el("query", OWNER).child(el("x", "jabber:x:data").attr("type", "submit"))],
    )
}

#[test]
fn a_room_refuses_groupchats_beyond_one_mebibyte_of_queued_bytes_and_changes_nothing() {
    let h = Harness::new(2, 10_000, Some(LIMIT));
    room_on_two_lanes(&h);
    let copy = copy_bytes(&big_groupchat(ALICE, ROOM, "m00"));

    let accepted = send_until_refused(&h, ALICE, ROOM, "m");
    assert_fills_budget(accepted.len(), copy, ROOM_BUDGET);

    let delivered = h.delivered();
    assert_eq!(reflected_ids(&delivered, ALICE), accepted);
    assert_eq!(reflected_ids(&delivered, BOB), accepted);
    assert_eq!(delivered.len(), 2 * accepted.len(), "nothing else was sent");

    h.send(0, big_groupchat(ALICE, ROOM, "after"))
        .expect("delivered groupchats release their charge");
}

#[test]
fn a_groupchat_keeps_its_queue_charge_until_its_last_lane_source_drops() {
    let h = Harness::new(2, 10_000, Some(LIMIT));
    room_on_two_lanes(&h);

    let accepted = send_until_refused(&h, ALICE, ROOM, "a");
    h.poll();
    assert_resource_constraint(
        &h.send(0, big_groupchat(ALICE, ROOM, "applied")),
        "applied groupchats stay charged while their lane sources hold them",
    );

    drop(h.outbound.fan_out.take_submissions(LaneId::new(0)));
    assert_resource_constraint(
        &h.send(0, big_groupchat(ALICE, ROOM, "one-lane")),
        "a copy stays charged while another lane still holds it",
    );

    drop(h.outbound.fan_out.take_submissions(LaneId::new(1)));
    let refilled = send_until_refused(&h, ALICE, ROOM, "b");
    assert_eq!(
        refilled.len(),
        accepted.len(),
        "each charge is released exactly once"
    );
}

#[test]
fn leaves_and_undeliverable_reports_are_applied_when_the_room_queue_is_full() {
    let h = Harness::new(1, 10_000, Some(LIMIT));
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.send(0, join(CAROL, SECONDWITCH)).unwrap();
    let carol = visit_of(&h.delivered(), CAROL);

    let accepted = send_until_refused(&h, ALICE, ROOM, "m");
    h.send(
        0,
        presence(BOB, THIRDWITCH, "leave", PresenceType::Unavailable, &[]),
    )
    .unwrap();
    report(&h, CAROL, carol, Undeliverable::Gone);

    let delivered = h.delivered();
    assert_eq!(reflected_ids(&delivered, ALICE), accepted);
    let departures: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == ALICE && out.xml.contains("type=\"unavailable\""))
        .map(|out| out.from.as_str())
        .collect();
    assert_eq!(departures, [THIRDWITCH, SECONDWITCH], "{delivered:?}");
}

#[test]
fn rooms_share_a_sixty_four_mebibyte_queue_budget_per_conference_domain() {
    let rooms = 80;
    let h = Harness::new(1, 100_000, Some(LIMIT));
    let owner = |index: usize| format!("owner{index}@localhost/desk");
    let room = |index: usize| format!("r{index}@conference.localhost");
    for index in 0..rooms {
        h.send(0, join(&owner(index), &format!("{}/owner", room(index))))
            .unwrap();
        h.send(0, unlock(&owner(index), &room(index))).unwrap();
        h.delivered();
    }
    let copy = copy_bytes(&big_groupchat(&owner(0), &room(0), "m00"));

    let first = send_until_refused(&h, &owner(0), &room(0), "m");
    assert_fills_budget(first.len(), copy, ROOM_BUDGET);
    let mut total = first.len();
    let fresh = (1..rooms)
        .find(|&index| {
            let accepted = send_until_refused(&h, &owner(index), &room(index), "m").len();
            total += accepted;
            accepted == 0
        })
        .expect("the conference domain budget refuses a room before the rooms run out");
    assert_fills_budget(total, copy, SERVICE_BUDGET);

    h.delivered();
    h.send(0, big_groupchat(&owner(fresh), &room(fresh), "after"))
        .expect("delivered groupchats release the domain charge");
}

const SMALL_BODY_BYTES: usize = 6_000;
const SMALL_ROOM_BUDGET: usize = 64 << 10;

fn small_budgets() -> QueueBudgets {
    QueueBudgets {
        room: SMALL_ROOM_BUDGET,
        service: 1 << 20,
    }
}

fn small_groupchat(from: &str, room: &str, id: &str) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Groupchat),
        from,
        room,
        Some(id),
        &[el("body", CLIENT).text(&"x".repeat(SMALL_BODY_BYTES))],
    )
}

fn send_small_until_refused(
    h: &Harness,
    from: &str,
    room: &str,
    local: &str,
    budgets: QueueBudgets,
) -> Vec<String> {
    let mut accepted = Vec::new();
    for index in 0..MAX_SENDS {
        let id = format!("{local}{index:02}");
        let result = h.send(0, small_groupchat(from, room, &id));
        assert!(h.queued_bytes(local).unwrap() <= budgets.room);
        assert!(h.service_queued_bytes() <= budgets.service);
        if result.is_err() {
            assert_resource_constraint(&result, &id);
            return accepted;
        }
        accepted.push(id);
    }
    panic!("no groupchat to {room} was refused within {MAX_SENDS} sends");
}

#[test]
fn a_room_over_its_queue_bytes_refuses_and_changes_nothing() {
    let budgets = small_budgets();
    let h = Harness::with_budgets(1, 10_000, Some(LIMIT), budgets);
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.delivered();

    let mut accepted = Vec::new();
    loop {
        let id = format!("m{:02}", accepted.len());
        let before = h.queued_bytes("room").unwrap();
        let result = h.send(0, small_groupchat(ALICE, ROOM, &id));
        let after = h.queued_bytes("room").unwrap();
        assert!(after <= budgets.room, "{after} bytes queued");
        if result.is_err() {
            assert_resource_constraint(&result, &id);
            assert_eq!(after, before, "a refusal charges nothing");
            break;
        }
        assert!(accepted.len() < MAX_SENDS);
        accepted.push(id);
    }
    assert!(!accepted.is_empty());

    let delivered = h.delivered();
    assert_eq!(reflected_ids(&delivered, ALICE), accepted);
    assert_eq!(reflected_ids(&delivered, BOB), accepted);
    assert_eq!(delivered.len(), 2 * accepted.len(), "nothing else was sent");
    assert_eq!(h.queued_bytes("room"), Some(0));
}

#[test]
fn a_payload_held_by_a_lane_source_keeps_its_charge() {
    let h = Harness::with_budgets(1, 10_000, Some(LIMIT), small_budgets());
    open_room(&h);
    h.send(0, small_groupchat(ALICE, ROOM, "held")).unwrap();
    h.poll();
    assert!(
        h.queued_bytes("room").unwrap() > 0,
        "the lane source still holds the payload"
    );

    h.delivered();
    assert_eq!(h.queued_bytes("room"), Some(0));
    assert_eq!(h.service_queued_bytes(), 0);
    h.send(0, small_groupchat(ALICE, ROOM, "next")).unwrap();
}

#[test]
fn the_service_queue_budget_is_shared_by_its_rooms() {
    let budgets = QueueBudgets {
        room: SMALL_ROOM_BUDGET,
        service: SMALL_ROOM_BUDGET * 3 / 2,
    };
    let h = Harness::with_budgets(1, 10_000, Some(LIMIT), budgets);
    let owner = "owner@localhost/desk";
    let second = "second@conference.localhost";
    open_room(&h);
    h.send(0, join(owner, &format!("{second}/owner"))).unwrap();
    h.send(0, unlock(owner, second)).unwrap();
    h.delivered();

    let first = send_small_until_refused(&h, ALICE, ROOM, "room", budgets);
    assert!(!first.is_empty());
    let queued = h.queued_bytes("room").unwrap();
    assert!(queued <= budgets.room);

    let mut accepted = 0;
    loop {
        let id = format!("s{accepted:02}");
        let result = h.send(0, small_groupchat(owner, second, &id));
        assert!(h.service_queued_bytes() <= budgets.service);
        if result.is_err() {
            assert_resource_constraint(&result, &id);
            break;
        }
        accepted += 1;
        assert!(accepted < MAX_SENDS);
    }
    assert!(
        h.queued_bytes("second").unwrap() < budgets.room,
        "the second room is refused below its own budget"
    );
    assert!(h.service_queued_bytes() > h.queued_bytes("room").unwrap());

    h.delivered();
    assert_eq!(h.service_queued_bytes(), 0);
}

#[test]
fn leaves_and_reports_are_charged_but_never_refused() {
    let h = Harness::with_budgets(1, 10_000, Some(LIMIT), small_budgets());
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.send(0, join(CAROL, SECONDWITCH)).unwrap();
    let carol = visit_of(&h.delivered(), CAROL);
    send_small_until_refused(&h, ALICE, ROOM, "room", small_budgets());
    let full = h.queued_bytes("room").unwrap();

    h.send(
        0,
        presence(BOB, THIRDWITCH, "leave", PresenceType::Unavailable, &[]),
    )
    .unwrap();
    assert!(h.queued_bytes("room").unwrap() > full, "a leave is charged");
    let after_leave = h.queued_bytes("room").unwrap();
    report(&h, CAROL, carol, Undeliverable::Gone);
    assert!(
        h.queued_bytes("room").unwrap() > after_leave,
        "a report is charged"
    );

    let delivered = h.delivered();
    let departures: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == ALICE && out.xml.contains("type=\"unavailable\""))
        .map(|out| out.from.as_str())
        .collect();
    assert_eq!(departures, [THIRDWITCH, SECONDWITCH], "{delivered:?}");
    assert_eq!(h.queued_bytes("room"), Some(0));
}

#[test]
fn service_charges_return_after_every_room_is_destroyed() {
    let h = Harness::with_budgets(1, 10_000, Some(LIMIT), small_budgets());
    open_room(&h);
    h.send(0, small_groupchat(ALICE, ROOM, "last")).unwrap();
    h.send(
        0,
        presence(
            ALICE,
            "room@conference.localhost/firstwitch",
            "bye",
            PresenceType::Unavailable,
            &[],
        ),
    )
    .unwrap();
    h.delivered();
    assert_eq!(h.live_rooms(), 0);
    assert_eq!(h.queued_bytes("room"), None);
    assert_eq!(h.service_queued_bytes(), 0);
}
