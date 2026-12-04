// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{INGRESS_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};
use lonewolf_xmpp::stanza::{
    IqType, MessageType, PresenceType, RoutedStanza, StanzaNamespace, StanzaType,
};

use super::support::{
    El, G, Harness, Out, crowded, describe, el, stanza, stanza_in, stanza_scoped,
};
use crate::delivery::HandlerError;
use crate::service::{Undeliverable, UndeliverableReport};

const MUC: &str = "http://jabber.org/protocol/muc";
pub(super) const OWNER: &str = "http://jabber.org/protocol/muc#owner";
const INFO: &str = "http://jabber.org/protocol/disco#info";
pub(super) const CLIENT: &str = "jabber:client";
pub(super) const ROOM: &str = "room@conference.localhost";
const FIRSTWITCH: &str = "room@conference.localhost/firstwitch";
pub(super) const THIRDWITCH: &str = "room@conference.localhost/thirdwitch";
pub(super) const ALICE: &str = "alice@localhost/desk";
pub(super) const BOB: &str = "bob@localhost/phone";
const BODY: &str = "Harpier cries: 'tis time, 'tis time.";

pub(super) fn presence(
    from: &str,
    to: &str,
    id: &str,
    kind: PresenceType,
    children: &[El],
) -> RoutedStanza<G> {
    stanza(StanzaType::Presence(kind), from, to, Some(id), children)
}

pub(super) fn join(from: &str, to: &str) -> RoutedStanza<G> {
    presence(from, to, "join1", PresenceType::Available, &[el("x", MUC)])
}

pub(super) fn iq(kind: IqType, from: &str, to: &str, child: El) -> RoutedStanza<G> {
    stanza(StanzaType::Iq(kind), from, to, Some("iq1"), &[child])
}

fn message(kind: MessageType, from: &str, to: &str, children: &[El]) -> RoutedStanza<G> {
    stanza(StanzaType::Message(kind), from, to, Some("msg1"), children)
}

fn groupchat(from: &str, to: &str) -> RoutedStanza<G> {
    message(
        MessageType::Groupchat,
        from,
        to,
        &[el("body", CLIENT).text(BODY)],
    )
}

fn keepalive(from: &str, to: &str) -> RoutedStanza<G> {
    presence(from, to, "keepalive", PresenceType::Available, &[])
}

fn unlock_request(from: &str) -> RoutedStanza<G> {
    iq(
        IqType::Set,
        from,
        ROOM,
        el("query", OWNER).child(el("x", "jabber:x:data").attr("type", "submit")),
    )
}

fn harness() -> Harness {
    Harness::new(2, 10_000, None)
}

pub(super) fn open_room(h: &Harness) {
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    h.send(0, unlock_request(ALICE)).unwrap();
    h.delivered();
}

fn error_of(xml: &str) -> (String, String) {
    let start = xml.find("<error type=\"").expect(xml) + "<error type=\"".len();
    let end = start + xml[start..].find('"').unwrap();
    let condition = &xml[xml[end..].find("><").unwrap() + end + 2..];
    let name = condition.split([' ', '/', '>']).next().unwrap();
    (xml[start..end].to_owned(), name.to_owned())
}

/// The condition and error type the sender receives, from whichever path answered it.
fn refusal(h: &Harness, result: Result<(), HandlerError>, to: &str) -> (String, String) {
    if let Err(error) = result {
        let condition = error.condition();
        return (
            condition.error_type().to_owned(),
            condition.as_str().to_owned(),
        );
    }
    let routed = h.routed();
    if let Some(xml) = routed.last() {
        return error_of(xml);
    }
    let delivered: Vec<Out> = h
        .delivered()
        .into_iter()
        .filter(|out| out.to == to)
        .collect();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    error_of(&delivered[0].xml)
}

pub(super) fn assert_refused(
    h: &Harness,
    result: Result<(), HandlerError>,
    to: &str,
    expected: (&str, &str),
) {
    let (error_type, condition) = refusal(h, result, to);
    assert_eq!((error_type.as_str(), condition.as_str()), expected);
}

#[test]
fn join_to_the_room_jid_is_jid_malformed_modify() {
    let h = harness();
    let result = h.send(0, join(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("modify", "jid-malformed"));
}

#[test]
fn presence_without_the_muc_element_to_the_room_jid_is_dropped() {
    let h = harness();
    open_room(&h);
    for kind in [PresenceType::Available, PresenceType::Unavailable] {
        h.send(0, presence(ALICE, ROOM, "p1", kind, &[])).unwrap();
    }
    assert!(h.routed().is_empty());
    assert!(h.delivered().is_empty());
}

#[test]
fn nick_with_no_visible_character_is_jid_malformed_modify() {
    let h = harness();
    let result = h.send(0, join(ALICE, "room@conference.localhost/ "));
    assert_refused(&h, result, ALICE, ("modify", "jid-malformed"));
}

#[test]
fn oversized_retained_presence_is_not_acceptable_modify() {
    let h = harness();
    let status = el("status", CLIENT).text(&"a".repeat(4_096));
    let join = presence(
        ALICE,
        FIRSTWITCH,
        "join1",
        PresenceType::Available,
        &[status, el("x", MUC)],
    );
    let result = h.send(0, join);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert_eq!(h.live_rooms(), 0, "nothing was enqueued");
}

#[test]
fn max_rooms_reached_is_resource_constraint_wait() {
    let h = Harness::new(1, 10_000, Some("max_rooms = 1"));
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    let result = h.send(0, join(BOB, "heath@conference.localhost/thirdwitch"));
    assert_refused(&h, result, BOB, ("wait", "resource-constraint"));
}

#[test]
fn full_room_mailbox_is_resource_constraint_wait() {
    let h = harness();
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    for _ in 1..super::super::room::ROOM_MAILBOX {
        h.send(0, keepalive(ALICE, FIRSTWITCH)).unwrap();
    }
    let result = h.send(0, groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));
}

#[test]
fn missing_reply_slot_is_resource_constraint_wait() {
    let h = Harness::new(1, 0, None);
    let result = h.send(0, iq(IqType::Get, ALICE, ROOM, el("query", INFO)));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));
}

#[test]
fn nick_conflict_is_conflict_cancel() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, join(BOB, FIRSTWITCH));
    assert_refused(&h, result, BOB, ("cancel", "conflict"));
}

#[test]
fn locked_room_refuses_a_non_owner_with_item_not_found_cancel() {
    let h = harness();
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(0, join(BOB, THIRDWITCH));
    assert_refused(&h, result, BOB, ("cancel", "item-not-found"));
}

#[test]
fn full_room_is_service_unavailable_wait() {
    let h = Harness::new(1, 10_000, Some("max_occupants_per_room = 1"));
    open_room(&h);
    let result = h.send(0, join(BOB, THIRDWITCH));
    assert_refused(&h, result, BOB, ("wait", "service-unavailable"));
}

#[test]
fn failed_lane_admission_is_resource_constraint_wait() {
    let h = Harness::new(1, 1, None);
    let result = h.send(0, join(ALICE, FIRSTWITCH));
    assert!(result.is_ok());
    assert_refused(&h, Ok(()), ALICE, ("wait", "resource-constraint"));
}

#[test]
fn nick_change_is_not_acceptable_cancel() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, join(ALICE, "room@conference.localhost/oldhag"));
    assert_refused(&h, result, ALICE, ("cancel", "not-acceptable"));
    let result = h.send(
        0,
        presence(
            ALICE,
            "room@conference.localhost/oldhag",
            "p1",
            PresenceType::Available,
            &[el("show", CLIENT).text("xa")],
        ),
    );
    assert_refused(&h, result, ALICE, ("cancel", "not-acceptable"));
}

#[test]
fn groupchat_to_a_locked_or_absent_room_is_item_not_found() {
    let h = harness();
    let result = h.send(0, groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(0, groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
}

#[test]
fn groupchat_from_a_non_occupant_is_not_acceptable_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, groupchat(BOB, ROOM));
    assert_refused(&h, result, BOB, ("modify", "not-acceptable"));
}

#[test]
fn subject_without_a_body_is_forbidden() {
    let h = harness();
    open_room(&h);
    let subject = message(
        MessageType::Groupchat,
        ALICE,
        ROOM,
        &[el("subject", CLIENT).text("Fire Burn and Cauldron Bubble!")],
    );
    let result = h.send(0, subject);
    assert_refused(&h, result, ALICE, ("auth", "forbidden"));
}

#[test]
fn groupchat_to_an_occupant_is_bad_request_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, groupchat(ALICE, FIRSTWITCH));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
}

#[test]
fn other_message_types_are_service_unavailable_cancel() {
    let h = harness();
    open_room(&h);
    for kind in [
        MessageType::Chat,
        MessageType::Normal,
        MessageType::Headline,
    ] {
        for to in [ROOM, FIRSTWITCH] {
            let result = h.send(
                0,
                message(kind, ALICE, to, &[el("body", CLIENT).text(BODY)]),
            );
            assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));
        }
    }
}

#[test]
fn owner_request_from_a_non_owner_of_an_open_room_is_forbidden_auth() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, iq(IqType::Get, BOB, ROOM, el("query", OWNER)));
    assert_refused(&h, result, BOB, ("auth", "forbidden"));
}

#[test]
fn submitting_fields_is_not_acceptable_modify() {
    let h = harness();
    h.send(0, join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let form = el("x", "jabber:x:data").attr("type", "submit").child(
        el("field", "jabber:x:data")
            .attr("var", "muc#roomconfig_roomname")
            .child(el("value", "jabber:x:data").text("A Dark Cave")),
    );
    let result = h.send(
        0,
        iq(IqType::Set, ALICE, ROOM, el("query", OWNER).child(form)),
    );
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
}

#[test]
fn occupant_discovery_from_a_non_occupant_is_bad_request_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, iq(IqType::Get, BOB, FIRSTWITCH, el("query", INFO)));
    assert_refused(&h, result, BOB, ("modify", "bad-request"));
}

#[test]
fn other_iq_requests_are_service_unavailable_cancel() {
    let h = harness();
    open_room(&h);
    for (kind, child) in [
        (IqType::Get, el("query", "jabber:iq:version")),
        (IqType::Get, el("ping", "urn:xmpp:ping")),
        (IqType::Set, el("query", INFO)),
        (
            IqType::Get,
            el("query", "http://jabber.org/protocol/muc#admin"),
        ),
    ] {
        let result = h.send(0, iq(kind, ALICE, ROOM, child));
        assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));
    }
}

#[test]
fn overlong_request_id_is_refused() {
    let h = harness();
    open_room(&h);
    let long = "a".repeat(1_025);
    let limit = "a".repeat(1_024);

    let join = presence(
        BOB,
        THIRDWITCH,
        &long,
        PresenceType::Available,
        &[el("x", MUC)],
    );
    let result = h.send(0, join);
    assert_refused(&h, result, BOB, ("modify", "not-acceptable"));
    let request = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        ROOM,
        Some(&long),
        &[el("query", INFO)],
    );
    let result = h.send(0, request);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    let chat = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some(&long),
        &[el("body", CLIENT).text(BODY)],
    );
    let result = h.send(0, chat);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert!(h.delivered().is_empty(), "nothing was enqueued");

    let request = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        ROOM,
        Some(&limit),
        &[el("query", INFO)],
    );
    h.send(0, request).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1);
    assert!(delivered[0].xml.contains(&format!("id=\"{limit}\"")));
}

#[test]
fn join_order_is_occupants_self_subject_then_live() {
    let h = harness();
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.send(0, groupchat(ALICE, ROOM)).unwrap();

    let delivered = h.delivered();
    let kinds: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == BOB)
        .map(|out| {
            if out.xml.contains("code=\"110\"") {
                "self"
            } else if out.xml.starts_with("<presence") {
                "occupant"
            } else if out.xml.contains("<subject/>") {
                "subject"
            } else {
                "live"
            }
        })
        .collect();
    assert_eq!(kinds, ["occupant", "self", "subject", "live"]);
    let to_alice: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == ALICE)
        .map(|out| {
            if out.xml.starts_with("<presence") {
                "join"
            } else {
                "live"
            }
        })
        .collect();
    assert_eq!(to_alice, ["join", "live"]);
}

pub(super) fn visit_of(delivered: &[Out], real: &str) -> u64 {
    delivered
        .iter()
        .find(|out| out.to == real)
        .expect(real)
        .recipient
}

fn with_report<T>(
    real: &str,
    visit: u64,
    cause: Undeliverable,
    send: impl FnOnce(UndeliverableReport<'_>) -> T,
) -> T {
    let mut arena: Arena<G> = Arena::try_new(ArenaConfig::default()).unwrap();
    let from = Jid::parse_in(ROOM, &mut arena).unwrap();
    let to = Jid::parse_in(real, &mut arena).unwrap();
    send(UndeliverableReport {
        from: from.resolve(&arena).unwrap(),
        to: to.resolve(&arena).unwrap(),
        recipient: visit,
        cause,
    })
}

pub(super) fn report(h: &Harness, real: &str, visit: u64, cause: Undeliverable) {
    with_report(real, visit, cause, |report| h.report(0, report));
}

fn assert_removed_by_report(cause: Undeliverable) {
    let h = harness();
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    let visit = visit_of(&h.delivered(), BOB);

    report(&h, BOB, visit + 1_000, cause);
    assert!(h.delivered().is_empty(), "a stale number is ignored");

    report(&h, BOB, visit, cause);
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, ALICE);
    assert!(delivered[0].xml.contains("type=\"unavailable\""));
    assert!(delivered[0].xml.contains("role=\"none\""));

    h.send(0, groupchat(BOB, ROOM)).unwrap();
    let after = h.delivered();
    assert_eq!(after.len(), 1, "the removed visit is not an occupant");
    assert!(after[0].xml.contains("not-acceptable"));
}

#[test]
fn undeliverable_report_reaches_the_room_named_by_from() {
    assert_removed_by_report(Undeliverable::Gone);
}

#[test]
fn an_unroutable_report_removes_the_occupant() {
    assert_removed_by_report(Undeliverable::Unroutable);
}

#[test]
fn an_overflow_report_keeps_the_occupant() {
    let h = harness();
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    let visit = visit_of(&h.delivered(), BOB);

    report(&h, BOB, visit, Undeliverable::Overflow);
    h.poll();
    let delivered = h.delivered();
    assert!(
        delivered.is_empty(),
        "no unavailable presence: {delivered:?}"
    );

    h.send(0, groupchat(BOB, ROOM)).unwrap();
    let mut after = h.delivered();
    after.sort_by(|left, right| left.to.cmp(&right.to));
    let recipients: Vec<&str> = after.iter().map(|out| out.to.as_str()).collect();
    assert_eq!(recipients, [ALICE, BOB], "{after:?}");
    for out in &after {
        assert!(out.xml.contains("type=\"groupchat\""), "{}", out.xml);
        assert!(out.xml.contains(BODY), "{}", out.xml);
        assert_eq!(out.from, THIRDWITCH);
    }
}

#[test]
fn an_overflow_report_never_waits_for_room_mailbox_space() {
    let h = harness();
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    let visit = visit_of(&h.delivered(), BOB);
    for _ in 0..super::super::room::ROOM_MAILBOX {
        h.send(0, keepalive(ALICE, FIRSTWITCH)).unwrap();
    }
    for _ in 0..super::super::room::RELIABLE_HEADROOM {
        report(&h, BOB, visit + 1_000, Undeliverable::Gone);
    }
    assert!(
        with_report(BOB, visit + 1_000, Undeliverable::Gone, |report| {
            h.try_report(0, report)
        })
        .is_pending(),
        "the room mailbox is full"
    );

    assert!(
        with_report(BOB, visit, Undeliverable::Overflow, |report| {
            h.try_report(0, report)
        })
        .is_ready(),
        "an overflow report does not wait for the room"
    );
}

#[test]
fn leave_from_a_sender_without_a_visit_is_ignored() {
    let h = harness();
    open_room(&h);
    h.send(
        0,
        presence(BOB, THIRDWITCH, "p1", PresenceType::Unavailable, &[]),
    )
    .unwrap();
    h.send(
        0,
        presence(
            BOB,
            "absent@conference.localhost/thirdwitch",
            "p2",
            PresenceType::Unavailable,
            &[],
        ),
    )
    .unwrap();
    assert!(h.delivered().is_empty());
    assert!(h.routed().is_empty());
}

#[test]
fn leave_is_never_refused_for_its_request_id() {
    let h = harness();
    open_room(&h);
    let leave = presence(
        ALICE,
        FIRSTWITCH,
        &"a".repeat(2_000),
        PresenceType::Unavailable,
        &[],
    );
    h.send(0, leave).unwrap();
    assert!(h.routed().is_empty());
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(delivered[0].xml.contains("type=\"unavailable\""));
    assert!(!delivered[0].xml.contains(" id="));
}

#[test]
fn room_discovery_answers_senders_without_a_resource() {
    let h = harness();
    open_room(&h);
    for sender in ["bob@localhost", "remote.example"] {
        for (namespace, expected) in [
            (INFO, "<identity"),
            ("http://jabber.org/protocol/disco#items", "disco#items\"/>"),
        ] {
            h.send(0, iq(IqType::Get, sender, ROOM, el("query", namespace)))
                .unwrap();
            let delivered = h.delivered();
            assert_eq!(delivered.len(), 1, "{delivered:?}");
            assert_eq!(delivered[0].to, sender);
            assert!(
                delivered[0].xml.contains("type=\"result\""),
                "{}",
                delivered[0].xml
            );
            assert!(delivered[0].xml.contains(expected), "{}", delivered[0].xml);
        }
    }
}

#[test]
fn groupchat_and_owner_requests_without_a_resource_are_bad_requests() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, groupchat("alice@localhost", ROOM));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
    let result = h.send(
        0,
        iq(IqType::Get, "alice@localhost", ROOM, el("query", OWNER)),
    );
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
}

#[test]
fn leave_language_reaches_the_other_occupants() {
    let h = harness();
    open_room(&h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
    let leave = stanza_in(
        StanzaType::Presence(PresenceType::Unavailable),
        BOB,
        THIRDWITCH,
        None,
        Some("fr"),
        &[el("status", CLIENT).text("Au revoir")],
    );
    h.send(0, leave).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 2, "{delivered:?}");
    for out in delivered {
        assert!(
            out.xml
                .contains("xml:lang=\"fr\"><status>Au revoir</status>"),
            "{}",
            out.xml
        );
    }
}

pub(super) const HEATH: &str = "heath@remote.example/laptop";
const SMALL_LIMIT: &str = "max_message_bytes = 1024";

fn written_extent(stanza: &RoutedStanza<G>) -> (usize, usize) {
    let view = stanza.resolve().unwrap();
    let extent = view
        .written_extent_as(view.namespace(), usize::MAX)
        .unwrap();
    (extent.len, extent.declarations)
}

fn groupchat_with(from: &str, id: &str, children: &[El]) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Groupchat),
        from,
        ROOM,
        Some(id),
        children,
    )
}

fn groupchat_of_body(from: &str, id: &str, body: usize) -> RoutedStanza<G> {
    groupchat_with(from, id, &[el("body", CLIENT).text(&"x".repeat(body))])
}

fn groupchat_written_as(from: &str, id: &str, len: usize) -> RoutedStanza<G> {
    let (base, _) = written_extent(&groupchat_of_body(from, id, 1));
    let message = groupchat_of_body(from, id, 1 + len - base);
    assert_eq!(written_extent(&message).0, len);
    message
}

fn groupchat_of_elements(from: &str, id: &str, count: usize) -> RoutedStanza<G> {
    let children: Vec<El> = (0..count).map(|_| el("e", CLIENT)).collect();
    groupchat_with(from, id, &children)
}

fn crowded_groupchat(namespace: StanzaNamespace, from: &str, in_scope: usize) -> RoutedStanza<G> {
    (0..in_scope)
        .map(|declarations| {
            stanza_scoped(
                StanzaType::Message(MessageType::Groupchat),
                namespace,
                from,
                ROOM,
                Some("crowded"),
                None,
                &[crowded(declarations)],
            )
        })
        .find(|message| written_extent(message).1 + STREAM_HEADER_NAMESPACE_BINDINGS == in_scope)
        .expect("a message with that many declarations in scope")
}

fn room_with_bob(h: &Harness) {
    open_room(h);
    h.send(0, join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
}

fn assert_reflected_to(h: &Harness, id: &str, occupants: &[&str]) {
    let routed = h.routed();
    assert!(routed.is_empty(), "{routed:?}");
    let delivered = h.delivered();
    let mut reflected: Vec<&str> = delivered
        .iter()
        .filter(|out| {
            out.xml.starts_with("<message")
                && out.xml.contains("type=\"groupchat\"")
                && out.xml.contains(&format!("id=\"{id}\""))
        })
        .map(|out| out.to.as_str())
        .collect();
    reflected.sort_unstable();
    let mut expected = occupants.to_vec();
    expected.sort_unstable();
    assert_eq!(reflected, expected, "{delivered:?}");
}

fn assert_policy_violation(h: &Harness, result: Result<(), HandlerError>, sender: &str, id: &str) {
    assert!(
        result.is_ok(),
        "the room answers with its own error stanza: {:?}",
        result.err().map(|error| error.condition().as_str())
    );
    let routed: Vec<(String, String, String)> = h
        .outbound
        .routed
        .borrow_mut()
        .drain(..)
        .map(|stanza| describe(&stanza))
        .collect();
    assert_eq!(routed.len(), 1, "{routed:?}");
    let (to, from, xml) = &routed[0];
    assert_eq!((to.as_str(), from.as_str()), (sender, ROOM), "{xml}");
    assert!(xml.starts_with("<message"), "{xml}");
    assert!(xml.contains(" type=\"error\""), "{xml}");
    assert!(xml.contains(&format!(" id=\"{id}\"")), "{xml}");
    assert!(
        xml.contains(
            "<error type=\"modify\"><policy-violation xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/>"
        ),
        "{xml}"
    );
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "nothing is reflected: {delivered:?}");
}

#[test]
fn groupchat_over_the_message_limit_is_refused_with_policy_violation() {
    let h = Harness::new(2, 10_000, Some(SMALL_LIMIT));
    room_with_bob(&h);
    let result = h.send(0, groupchat_of_body(ALICE, "big", 2_000));
    assert_policy_violation(&h, result, ALICE, "big");
    h.send(0, groupchat_of_body(ALICE, "small", 200)).unwrap();
    assert_reflected_to(&h, "small", &[ALICE, BOB]);
}

#[test]
fn groupchat_at_the_message_limit_is_reflected_and_one_byte_more_is_refused() {
    let h = Harness::new(2, 10_000, Some(SMALL_LIMIT));
    room_with_bob(&h);
    h.send(0, groupchat_written_as(ALICE, "limit", 1_024))
        .unwrap();
    assert_reflected_to(&h, "limit", &[ALICE, BOB]);
    let result = h.send(0, groupchat_written_as(ALICE, "over", 1_025));
    assert_policy_violation(&h, result, ALICE, "over");
}

#[test]
fn groupchat_with_too_many_elements_is_refused() {
    let h = Harness::new(2, 10_000, Some(SMALL_LIMIT));
    room_with_bob(&h);
    let result = h.send(0, groupchat_of_elements(ALICE, "many", 33));
    assert_policy_violation(&h, result, ALICE, "many");
    h.send(0, groupchat_of_elements(ALICE, "enough", 32))
        .unwrap();
    assert_reflected_to(&h, "enough", &[ALICE, BOB]);
}

#[test]
fn default_message_limit_is_8192_bytes_with_one_element_per_32_bytes() {
    let h = harness();
    room_with_bob(&h);
    h.send(0, groupchat_written_as(ALICE, "limit", 8_192))
        .unwrap();
    assert_reflected_to(&h, "limit", &[ALICE, BOB]);
    let result = h.send(0, groupchat_written_as(ALICE, "over", 8_193));
    assert_policy_violation(&h, result, ALICE, "over");
    h.send(0, groupchat_of_elements(ALICE, "enough", 256))
        .unwrap();
    assert_reflected_to(&h, "enough", &[ALICE, BOB]);
    let result = h.send(0, groupchat_of_elements(ALICE, "many", 257));
    assert_policy_violation(&h, result, ALICE, "many");
}

#[test]
fn peer_groupchat_beyond_the_client_namespace_limit_is_refused() {
    let h = harness();
    open_room(&h);
    h.send(0, join(HEATH, "room@conference.localhost/heath"))
        .unwrap();
    h.delivered();

    for (namespace, sender) in [
        (StanzaNamespace::Server, HEATH),
        (StanzaNamespace::Client, ALICE),
    ] {
        let at_limit = crowded_groupchat(namespace, sender, INGRESS_NAMESPACE_BINDINGS);
        h.send(0, at_limit).unwrap();
        assert_reflected_to(&h, "crowded", &[ALICE, HEATH]);

        let beyond = crowded_groupchat(namespace, sender, INGRESS_NAMESPACE_BINDINGS + 1);
        let result = h.send(0, beyond);
        assert_policy_violation(&h, result, sender, "crowded");
    }
}

#[test]
fn oversized_groupchat_from_a_non_occupant_is_refused_with_policy_violation() {
    let h = harness();
    open_room(&h);
    let result = h.send(0, groupchat_of_body(BOB, "big", 9_000));
    assert_policy_violation(&h, result, BOB, "big");
}

#[test]
fn earlier_groupchat_checks_take_precedence_over_the_message_limit() {
    let h = harness();
    open_room(&h);
    let body = || el("body", CLIENT).text(&"x".repeat(9_000));

    let result = h.send(0, groupchat_with("alice@localhost", "bare", &[body()]));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));

    let result = h.send(0, groupchat_with(ALICE, &"a".repeat(1_025), &[body()]));
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));

    let result = h.send(
        0,
        message(MessageType::Groupchat, ALICE, FIRSTWITCH, &[body()]),
    );
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));

    let result = h.send(0, message(MessageType::Chat, ALICE, ROOM, &[body()]));
    assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));

    let subject = el("subject", CLIENT).text(&"x".repeat(9_000));
    let result = h.send(0, groupchat_with(ALICE, "subject", &[subject]));
    assert_refused(&h, result, ALICE, ("auth", "forbidden"));
}

#[test]
fn attribute_dense_groupchat_is_refused_with_policy_violation() {
    let h = harness();
    room_with_bob(&h);
    let children: Vec<El> = (0..256)
        .map(|_| {
            ["a", "b", "c", "d", "e"]
                .into_iter()
                .fold(el("e", CLIENT), |element, name| element.attr(name, ""))
        })
        .collect();
    let message = groupchat_with(ALICE, "dense", &children);
    let view = message.resolve().unwrap();
    let extent = view
        .written_extent_as(view.namespace(), usize::MAX)
        .unwrap();
    assert!(extent.len <= 8_192, "{} written bytes", extent.len);
    assert!(view.has_at_most_descendant_elements(256).unwrap());
    assert!(!view.has_at_most_descendant_elements(255).unwrap());
    let result = h.send(0, message);
    assert_policy_violation(&h, result, ALICE, "dense");
}
