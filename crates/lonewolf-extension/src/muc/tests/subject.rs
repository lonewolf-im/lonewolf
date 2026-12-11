// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use lonewolf_xmpp::stanza::{MessageType, RoutedStanza, StanzaNamespace, StanzaType};

use super::config::{field, moderated_room_with_bob};
use super::rooms::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, HEATH, HEATHWITCH, ROOM, SECONDWITCH,
    assert_policy_violation, assert_reflected_to, assert_refused, groupchat_with, join, open_room,
    room_with_bob, unlock_request,
};
use super::support::{El, G, Harness, Out, el, stanza_in, stanza_scoped};

const TEXT: &str = "Fire Burn and Cauldron Bubble!";
/// 2026-12-07T10:20:30Z.
const CHANGED_AT: Duration = Duration::from_secs(1_796_638_830);

fn subject(text: &str) -> El {
    el("subject", CLIENT).text(text)
}

fn reflection(to: &str, id: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{FIRSTWITCH}\" to=\"{to}\" id=\"{id}\" type=\"groupchat\"><subject>{TEXT}</subject></message>"
    )
}

fn unset_subject(to: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><subject/></message>"
    )
}

fn stored_subject(to: &str, from: &str, subjects: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" type=\"groupchat\">{subjects}<delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"2026-12-07T10:20:30Z\"/></message>"
    )
}

fn sent(delivered: &[Out]) -> Vec<(&str, &str, &str)> {
    delivered
        .iter()
        .map(|out| (out.to.as_str(), out.from.as_str(), out.xml.as_str()))
        .collect()
}

fn subject_on_join(h: &Harness) -> String {
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    let delivered = h.delivered();
    let to_carol: Vec<&Out> = delivered.iter().filter(|out| out.to == CAROL).collect();
    let last = to_carol.last().expect("the joiner receives the room state");
    assert!(last.xml.starts_with("<message"), "{delivered:?}");
    last.xml.clone()
}

#[test]
fn moderator_changes_the_subject_and_it_is_reflected_with_its_id() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(groupchat_with(ALICE, "lh2bs617", &[subject(TEXT)]))
        .unwrap();

    let delivered = h.delivered();
    let alice = reflection(ALICE, "lh2bs617");
    let bob = reflection(BOB, "lh2bs617");
    assert_eq!(
        sent(&delivered),
        [(ALICE, FIRSTWITCH, &*alice), (BOB, FIRSTWITCH, &*bob)]
    );
    assert!(h.routed().is_empty());
}

#[test]
fn participant_subject_change_is_forbidden_by_default() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(groupchat_with(BOB, "lh2bs617", &[subject(TEXT)]))
        .unwrap();

    let delivered = h.delivered();
    let error = format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{BOB}\" id=\"lh2bs617\" type=\"error\"><error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You do not have permission to perform this operation.</text></error></message>"
    );
    assert_eq!(
        sent(&delivered),
        [(BOB, ROOM, &*error)],
        "nothing is reflected"
    );
    assert_eq!(subject_on_join(&h), unset_subject(CAROL));
}

#[test]
fn visitor_subject_change_is_forbidden_when_occupants_may_change_it() {
    let h = Harness::new(None);
    moderated_room_with_bob(&h, vec![field("muc#roomconfig_changesubject", &["1"])]);
    h.send(groupchat_with(BOB, "lh2bs617", &[subject(TEXT)]))
        .unwrap();

    let delivered = h.delivered();
    let error = format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{BOB}\" id=\"lh2bs617\" type=\"error\"><error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You do not have permission to perform this operation.</text></error></message>"
    );
    assert_eq!(
        sent(&delivered),
        [(BOB, ROOM, &*error)],
        "nothing is reflected"
    );
    assert_eq!(subject_on_join(&h), unset_subject(CAROL));
}

#[test]
fn subject_change_from_a_non_occupant_is_not_acceptable() {
    let h = Harness::new(None);
    open_room(&h);
    let result = h.send(groupchat_with(CAROL, "outside", &[subject(TEXT)]));
    assert_refused(&h, result, CAROL, ("modify", "not-acceptable"));
    assert!(h.delivered().is_empty(), "nothing is reflected");
    h.send(join(BOB, SECONDWITCH)).unwrap();
    let to_bob: Vec<Out> = h
        .delivered()
        .into_iter()
        .filter(|out| out.to == BOB)
        .collect();
    assert_eq!(
        to_bob.last().map(|out| &*out.xml),
        Some(&*unset_subject(BOB))
    );
}

#[test]
fn subject_change_to_a_locked_or_absent_room_is_item_not_found() {
    let h = Harness::new(None);
    let result = h.send(groupchat_with(ALICE, "absent", &[subject(TEXT)]));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(groupchat_with(ALICE, "locked", &[subject(TEXT)]));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
}

#[test]
fn subject_with_body_or_thread_is_an_ordinary_message() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let body = el("body", CLIENT).text("Harpier cries: 'tis time, 'tis time.");
    h.send(groupchat_with(BOB, "with-body", &[subject(TEXT), body]))
        .unwrap();
    assert_reflected_to(&h, "with-body", &[ALICE, BOB]);
    let thread = el("thread", CLIENT).text("e0ffe42b28561960c6b12b944a092794b9683a38");
    h.send(groupchat_with(BOB, "with-thread", &[subject(TEXT), thread]))
        .unwrap();
    assert_reflected_to(&h, "with-thread", &[ALICE, BOB]);

    assert_eq!(subject_on_join(&h), unset_subject(CAROL));
}

#[test]
fn empty_subject_clears_and_is_sent_with_a_delay() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(groupchat_with(ALICE, "set", &[subject(TEXT)]))
        .unwrap();
    h.delivered();
    h.outbound.sender.set_wall(CHANGED_AT);
    h.send(groupchat_with(ALICE, "clear", &[el("subject", CLIENT)]))
        .unwrap();
    assert_reflected_to(&h, "clear", &[ALICE, BOB]);

    assert_eq!(
        subject_on_join(&h),
        stored_subject(CAROL, FIRSTWITCH, "<subject xmlns=\"jabber:client\"/>")
    );
}

#[test]
fn oversized_subject_is_a_policy_violation() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let result = h.send(groupchat_with(ALICE, "big", &[subject(&"x".repeat(2_048))]));
    assert_policy_violation(&h, result, ALICE, "big");
    assert_eq!(subject_on_join(&h), unset_subject(CAROL));

    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.set_wall(CHANGED_AT);
    let fits = "x".repeat(1_900);
    h.send(groupchat_with(ALICE, "fits", &[subject(&fits)]))
        .unwrap();
    assert_reflected_to(&h, "fits", &[ALICE, BOB]);
    let subjects = format!("<subject xmlns=\"jabber:client\">{fits}</subject>");
    assert_eq!(
        subject_on_join(&h),
        stored_subject(CAROL, FIRSTWITCH, &subjects)
    );
}

#[test]
fn stored_subject_keeps_every_subject_and_language() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.set_wall(CHANGED_AT);
    let change = stanza_in(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("langs"),
        Some("en"),
        &[
            subject(TEXT),
            subject("Feuer brenne").attr_in("lang", "http://www.w3.org/XML/1998/namespace", "de"),
            el("active", "http://jabber.org/protocol/chatstates"),
        ],
    );
    h.send(change).unwrap();
    assert_reflected_to(&h, "langs", &[ALICE, BOB]);

    let subjects = format!(
        "<subject xmlns=\"jabber:client\">{TEXT}</subject><subject xmlns=\"jabber:client\" xml:lang=\"de\">Feuer brenne</subject>"
    );
    let expected = stored_subject(CAROL, FIRSTWITCH, &subjects).replacen(
        " type=\"groupchat\">",
        " type=\"groupchat\" xml:lang=\"en\">",
        1,
    );
    assert_eq!(subject_on_join(&h), expected);
}

fn remote_subject_change(from: &str) -> RoutedStanza<G> {
    stanza_scoped(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Server,
        from,
        ROOM,
        Some("remote"),
        None,
        &[el("subject", "jabber:server").text(TEXT)],
    )
}

#[test]
fn remote_subject_change_is_stored_in_the_client_namespace() {
    let h = Harness::new(None);
    h.send(join(HEATH, HEATHWITCH)).unwrap();
    h.send(unlock_request(HEATH)).unwrap();
    h.delivered();
    h.outbound.sender.set_wall(CHANGED_AT);
    h.send(remote_subject_change(HEATH)).unwrap();
    assert_reflected_to(&h, "remote", &[HEATH]);

    let subjects = format!("<subject xmlns=\"jabber:client\">{TEXT}</subject>");
    assert_eq!(
        subject_on_join(&h),
        stored_subject(CAROL, HEATHWITCH, &subjects)
    );
}
