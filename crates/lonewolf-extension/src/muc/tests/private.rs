// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{MessageType, RoutedStanza, StanzaType};

use super::config::{MODERATED, configure, field, moderated_room_with_bob};
use super::rooms::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, HEATH, HEATHWITCH, SECONDWITCH, SMALL_LIMIT,
    THIRDWITCH, assert_refused, departures, error_of, join, room_with_bob,
};
use super::support::{G, Harness, describe, el, stanza};
use crate::delivery::HandlerError;
use crate::service::Sent;

const USER: &str = "http://jabber.org/protocol/muc#user";

fn private(kind: MessageType, from: &str, to: &str, id: &str, body: &str) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(kind),
        from,
        to,
        Some(id),
        &[el("body", CLIENT).text(body)],
    )
}

/// The sender, error type and condition of the one error that the handler routed to `sender`.
fn routed_error(
    h: &Harness,
    result: Result<(), HandlerError>,
    sender: &str,
) -> (String, String, String) {
    assert!(result.is_ok(), "{:?}", result.err());
    let routed: Vec<(String, String, String)> = h
        .outbound
        .routed
        .borrow_mut()
        .drain(..)
        .map(|stanza| describe(&stanza))
        .collect();
    assert_eq!(routed.len(), 1, "{routed:?}");
    let (to, from, xml) = &routed[0];
    assert_eq!(to, sender, "{xml}");
    assert!(
        xml.starts_with("<message") && xml.contains(" type=\"error\""),
        "{xml}"
    );
    let (error_type, condition) = error_of(xml);
    (from.clone(), error_type, condition)
}

fn expected(from: &str, error_type: &str, condition: &str) -> (String, String, String) {
    (from.to_owned(), error_type.to_owned(), condition.to_owned())
}

#[test]
fn chat_and_normal_messages_reach_only_the_addressed_occupant() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();

    h.send(private(MessageType::Chat, CAROL, THIRDWITCH, "p1", BODY))
        .unwrap();
    h.send(private(MessageType::Normal, CAROL, FIRSTWITCH, "p2", BODY))
        .unwrap();
    let delivered: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.from))
        .collect();
    assert_eq!(
        delivered,
        [
            (BOB.to_owned(), SECONDWITCH.to_owned()),
            (ALICE.to_owned(), SECONDWITCH.to_owned()),
        ]
    );
    assert!(h.routed().is_empty(), "the sender gets no reply");
}

#[test]
fn private_messages_for_occupants_with_voice_refuse_a_visitor_only_in_a_moderated_room() {
    let h = Harness::new(None);
    moderated_room_with_bob(&h, vec![field("muc#roomconfig_allowpm", &["participants"])]);
    h.send(private(MessageType::Chat, BOB, FIRSTWITCH, "p1", BODY))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    let refusal = &delivered[0];
    assert_eq!(
        (refusal.to.as_str(), refusal.from.as_str()),
        (BOB, FIRSTWITCH)
    );
    assert_eq!(
        error_of(&refusal.xml),
        ("auth".to_owned(), "forbidden".to_owned())
    );

    configure(&h, ALICE, vec![field(MODERATED, &["0"])]).unwrap();
    h.delivered();
    h.send(private(MessageType::Chat, BOB, FIRSTWITCH, "p2", BODY))
        .unwrap();
    let delivered: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.from))
        .collect();
    assert_eq!(delivered, [(ALICE.to_owned(), THIRDWITCH.to_owned())]);
}

#[test]
fn private_message_to_an_absent_room_is_item_not_found_from_the_occupant_jid() {
    let h = Harness::new(None);
    let result = h.send(private(MessageType::Chat, ALICE, FIRSTWITCH, "p1", BODY));
    assert_eq!(
        routed_error(&h, result, ALICE),
        expected(FIRSTWITCH, "cancel", "item-not-found")
    );
}

#[test]
fn headline_to_an_occupant_keeps_service_unavailable() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let message = private(MessageType::Headline, ALICE, THIRDWITCH, "h1", BODY);
    let result = h.send(message);
    assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "{delivered:?}");
}

#[test]
fn oversized_private_message_is_a_policy_violation() {
    let h = Harness::new(Some(SMALL_LIMIT));
    room_with_bob(&h);
    let big = "x".repeat(2_000);
    let result = h.send(private(MessageType::Chat, ALICE, THIRDWITCH, "big", &big));
    assert_eq!(
        routed_error(&h, result, ALICE),
        expected(THIRDWITCH, "modify", "policy-violation")
    );
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "{delivered:?}");

    h.send(private(MessageType::Chat, ALICE, THIRDWITCH, "small", BODY))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        (delivered[0].to.as_str(), delivered[0].from.as_str()),
        (BOB, FIRSTWITCH)
    );
    assert!(
        delivered[0]
            .xml
            .ends_with(&format!("<x xmlns=\"{USER}\"/></message>")),
        "{}",
        delivered[0].xml
    );
}

#[test]
fn gone_private_message_target_leaves_the_room() {
    for outcome in [Sent::Gone, Sent::Unroutable] {
        let h = Harness::new(None);
        room_with_bob(&h);
        h.send(join(HEATH, HEATHWITCH)).unwrap();
        h.delivered();

        h.outbound.sender.script(HEATH, outcome);
        h.send(private(MessageType::Chat, BOB, HEATHWITCH, "lost", BODY))
            .unwrap();
        let sent = h.sends();
        assert_eq!(
            (sent[0].to.as_str(), sent[0].sent),
            (HEATH, outcome),
            "{sent:?}"
        );
        assert_eq!(sent.len(), 3, "{outcome:?}: {sent:?}");
        assert_eq!(departures(&sent, ALICE), [HEATHWITCH]);
        assert_eq!(departures(&sent, BOB), [HEATHWITCH]);
        assert!(h.routed().is_empty(), "the sender is not told: {outcome:?}");
        assert_eq!(
            h.visits_held("heath@remote.example", "remote.example"),
            (0, 0),
            "{outcome:?}"
        );
    }
}
