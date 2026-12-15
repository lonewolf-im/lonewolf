// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use lonewolf_xmpp::stanza::{
    IqType, MessageType, PresenceType, RoutedStanza, StanzaNamespace, StanzaType,
};

use super::budget::unlock;
use super::operator::dormant;
use super::rooms::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, HEATH, HEATHWITCH, MUC, ROOM, SECONDWITCH,
    THIRDWITCH, assert_reflected_to, groupchat_with, iq, join, open_room, presence, room_with_bob,
};
use super::support::{El, G, Harness, Out, SERVICE, el, stanza, stanza_scoped};
use crate::muc::metrics::{DepartureReason, RefusalReason};
use crate::muc::room::{BOUNCE_GRACE, ROOM_MAILBOX};
use crate::service::Sent;

const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const USER: &str = "http://jabber.org/protocol/muc#user";
const GHOST: &str = "room@conference.localhost/ghost";
const CAVE: &str = "cave@conference.localhost";
const MESSAGE: StanzaType = StanzaType::Message(MessageType::Error);
const PRESENCE: StanzaType = StanzaType::Presence(PresenceType::Error);
const DELIVERY_CONDITIONS: [&str; 7] = [
    "gone",
    "item-not-found",
    "recipient-unavailable",
    "redirect",
    "remote-server-not-found",
    "remote-server-timeout",
    "service-unavailable",
];

fn error(condition: &'static str) -> El {
    el("error", CLIENT)
        .attr("type", "cancel")
        .child(el(condition, STANZAS))
}

fn bounce(kind: StanzaType, from: &str, to: &str, condition: &'static str) -> RoutedStanza<G> {
    stanza(kind, from, to, Some("bounce1"), &[error(condition)])
}

fn unavailable(from: &str, to: &str, item: &str, codes: &str) -> (String, String) {
    (
        to.to_owned(),
        format!(
            "<presence xmlns=\"{CLIENT}\" from=\"{from}\" to=\"{to}\" type=\"unavailable\"><x xmlns=\"{USER}\"><item {item}/>{codes}</x></presence>"
        ),
    )
}

fn bob_removed() -> [(String, String); 3] {
    let gone = "affiliation=\"none\" role=\"none\"";
    let failed = "<status code=\"333\"/>";
    [
        unavailable(
            THIRDWITCH,
            BOB,
            gone,
            "<status code=\"110\"/><status code=\"333\"/>",
        ),
        unavailable(THIRDWITCH, ALICE, &format!("{gone} jid=\"{BOB}\""), failed),
        unavailable(THIRDWITCH, CAROL, gone, failed),
    ]
}

fn told(sent: Vec<Out>) -> Vec<(String, String)> {
    sent.into_iter().map(|out| (out.to, out.xml)).collect()
}

fn room_with_carol(h: &Harness) {
    room_with_bob(h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();
}

fn say(h: &Harness, from: &str, id: &str) {
    h.send(groupchat_with(from, id, &[el("body", CLIENT).text(BODY)]))
        .unwrap();
}

fn set_subject(h: &Harness, id: &str, text: &str) {
    h.send(groupchat_with(
        ALICE,
        id,
        &[el("subject", CLIENT).text(text)],
    ))
    .unwrap();
}

fn join_without_history(from: &str, to: &str) -> RoutedStanza<G> {
    let history = el("history", MUC).attr("maxstanzas", "0");
    let muc = el("x", MUC).child(history);
    presence(from, to, "join2", PresenceType::Available, &[muc])
}

fn groupchat_to_bob(sent: &[Out]) -> Vec<&str> {
    sent.iter()
        .filter(|out| out.to == BOB && out.xml.contains("type=\"groupchat\""))
        .map(|out| out.from.as_str())
        .collect()
}

fn whisper(h: &Harness, from: &str, to: &str) {
    h.send(stanza(
        StanzaType::Message(MessageType::Chat),
        from,
        to,
        Some("whisper1"),
        &[el("body", CLIENT).text(BODY)],
    ))
    .unwrap();
    h.delivered();
    h.routed();
}

fn error_replies(h: &Harness) -> u64 {
    h.muc.metrics.departures(DepartureReason::ErrorReply)
}

fn assert_ignored(h: &Harness, occupants: &[&str], what: &str) {
    let sent = h.sends();
    assert!(sent.is_empty(), "{what}: {sent:?}");
    let routed = h.routed();
    assert!(routed.is_empty(), "{what}: {routed:?}");
    say(h, ALICE, "still");
    assert_reflected_to(h, "still", occupants);
    assert_eq!(error_replies(h), 0, "{what}");
}

/// An error from Bob is ignored until the grace that starts now ends, and then removes him.
fn assert_grace_starts_now(h: &Harness, what: &str) {
    let instant = Duration::from_nanos(1);
    let removals = error_replies(h);
    for wait in [Duration::ZERO, BOUNCE_GRACE.saturating_sub(instant)] {
        h.outbound.sender.advance(wait);
        h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
            .unwrap();
        let sent = h.sends();
        assert!(sent.is_empty(), "{what} after {wait:?}: {sent:?}");
    }
    assert_eq!(error_replies(h), removals, "{what}");

    h.outbound.sender.advance(instant);
    assert_removable(h, what);
}

fn assert_removable(h: &Harness, what: &str) {
    let removals = error_replies(h);
    h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
        .unwrap();
    assert!(!h.sends().is_empty(), "{what}");
    assert_eq!(error_replies(h), removals + 1, "{what}");
}

#[test]
fn each_delivery_error_ends_the_senders_visit_with_status_333() {
    let h = Harness::new(None);
    room_with_carol(&h);
    let mut removals = 0;
    for kind in [MESSAGE, PRESENCE] {
        for to in [ROOM, FIRSTWITCH, GHOST] {
            for condition in DELIVERY_CONDITIONS {
                h.send(bounce(kind, BOB, to, condition)).unwrap();
                assert_eq!(told(h.sends()), bob_removed(), "{condition} to {to}");
                removals += 1;
                assert_eq!(error_replies(&h), removals);

                h.send(bounce(kind, BOB, THIRDWITCH, condition)).unwrap();
                let sent = h.sends();
                assert!(
                    sent.is_empty(),
                    "an error for the removal itself is ignored: {sent:?}"
                );
                assert!(h.routed().is_empty());

                h.send(join_without_history(BOB, THIRDWITCH)).unwrap();
                h.delivered();
                say(&h, ALICE, "back");
                assert_reflected_to(&h, "back", &[ALICE, BOB, CAROL]);
            }
        }
    }
    assert_eq!(error_replies(&h), removals);
}

#[test]
fn an_error_in_the_server_namespace_ends_the_senders_visit() {
    const SERVER: &str = "jabber:server";
    let h = Harness::new(None);
    open_room(&h);
    h.send(join(HEATH, HEATHWITCH)).unwrap();
    h.delivered();

    let error = el("error", SERVER)
        .attr("type", "cancel")
        .child(el("service-unavailable", STANZAS));
    h.send(stanza_scoped(
        MESSAGE,
        StanzaNamespace::Server,
        HEATH,
        FIRSTWITCH,
        None,
        None,
        &[error],
    ))
    .unwrap();

    let recipients: Vec<String> = h.sends().into_iter().map(|out| out.to).collect();
    assert_eq!(recipients, [HEATH, ALICE]);
    assert_eq!(error_replies(&h), 1);
    assert_eq!(
        h.visits_held("heath@remote.example", "remote.example"),
        (0, 0)
    );
}

#[test]
fn an_error_without_a_delivery_condition_removes_nobody() {
    let h = Harness::new(None);
    room_with_carol(&h);
    let bare = || el("error", CLIENT).attr("type", "cancel");
    let cases: Vec<(&str, Vec<El>)> = vec![
        ("forbidden", vec![error("forbidden")]),
        ("not-acceptable", vec![error("not-acceptable")]),
        (
            "feature-not-implemented",
            vec![error("feature-not-implemented")],
        ),
        ("empty error", vec![bare()]),
        (
            "text only",
            vec![bare().child(el("text", STANZAS).text("service-unavailable"))],
        ),
        (
            "other namespace",
            vec![bare().child(el("service-unavailable", "urn:lonewolf:test"))],
        ),
        (
            "nested condition",
            vec![bare().child(
                el("details", "urn:lonewolf:test").child(el("service-unavailable", STANZAS)),
            )],
        ),
        (
            "echoed condition",
            vec![el("service-unavailable", STANZAS), error("forbidden")],
        ),
        (
            "echoed error",
            vec![
                el("x", USER).child(error("service-unavailable")),
                error("forbidden"),
            ],
        ),
    ];
    for (what, children) in &cases {
        for kind in [MESSAGE, PRESENCE] {
            h.send(stanza(kind, BOB, ROOM, Some("bounce1"), children))
                .unwrap();
            assert_ignored(&h, &[ALICE, BOB, CAROL], what);
        }
    }
}

#[test]
fn an_error_removes_only_the_visit_that_its_sender_holds_in_the_addressed_room() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(join(CAROL, "cave@conference.localhost/secondwitch"))
        .unwrap();
    h.send(unlock(CAROL, CAVE)).unwrap();
    h.delivered();

    for (from, to) in [
        (CAROL, ROOM),
        (CAROL, THIRDWITCH),
        (HEATH, ROOM),
        ("bob@localhost", ROOM),
        ("bob@localhost", THIRDWITCH),
        ("bob@localhost/desk", ROOM),
        ("localhost", ROOM),
        (BOB, SERVICE),
        (BOB, CAVE),
        (BOB, "cave@conference.localhost/secondwitch"),
        (BOB, "absent@conference.localhost"),
    ] {
        for kind in [MESSAGE, PRESENCE] {
            h.send(bounce(kind, from, to, "service-unavailable"))
                .unwrap();
            assert_ignored(&h, &[ALICE, BOB], &format!("{from} to {to}"));
        }
    }
    assert_eq!(h.visits_held("carol@localhost", "localhost"), (1, 0));
}

#[test]
fn a_presence_probe_removes_nobody() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let condition = el("service-unavailable", STANZAS);
    h.send(presence(
        BOB,
        THIRDWITCH,
        "probe1",
        PresenceType::Probe,
        &[condition],
    ))
    .unwrap();
    assert_ignored(&h, &[ALICE, BOB], "probe");
}

#[test]
fn an_error_from_a_component_address_never_reaches_a_room() {
    const COMPONENT: &str = "bot@component.localhost/desk";
    let h = Harness::new(None);
    dormant(&h, ALICE, "cave");
    room_with_bob(&h);
    h.routed();
    let live = h.live_rooms();
    let idle = h.queued_bytes("room");

    for kind in [MESSAGE, PRESENCE] {
        for to in [ROOM, THIRDWITCH, CAVE, "cave@conference.localhost/owner"] {
            h.send(bounce(kind, COMPONENT, to, "service-unavailable"))
                .unwrap();
            assert_eq!(h.queued_bytes("room"), idle, "{to}");
            assert!(h.registry().is_dormant("cave"), "{to}");
            assert_eq!(h.live_rooms(), live, "{to}");
        }
    }
    assert_ignored(&h, &[ALICE, BOB], "component");
}

#[test]
fn an_iq_error_removes_nobody() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(iq(
        IqType::Get,
        ALICE,
        THIRDWITCH,
        el("query", "jabber:iq:version"),
    ))
    .unwrap();
    let forwarded = h.delivered().remove(0).xml;
    let id = forwarded
        .split_once(" id=\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .unwrap()
        .0
        .to_owned();

    for to in [FIRSTWITCH, ROOM, FIRSTWITCH] {
        h.send(stanza(
            StanzaType::Iq(IqType::Error),
            BOB,
            to,
            Some(&id),
            &[error("service-unavailable")],
        ))
        .unwrap();
    }

    let relayed = h.routed();
    assert_eq!(relayed.len(), 1, "{relayed:?}");
    assert!(
        relayed[0].starts_with("<iq") && relayed[0].contains("<service-unavailable"),
        "{relayed:?}"
    );
    assert_ignored(&h, &[ALICE, BOB], "iq error");
}

#[test]
fn an_error_to_an_absent_room_gets_no_answer_and_creates_no_room() {
    let h = Harness::new(None);
    for kind in [MESSAGE, PRESENCE] {
        for to in [ROOM, THIRDWITCH] {
            h.send(bounce(kind, BOB, to, "service-unavailable"))
                .unwrap();
            assert_eq!((h.live_rooms(), h.registry().rooms()), (0, 0));
        }
    }
    assert!(h.sends().is_empty());
    assert!(h.routed().is_empty());
}

#[test]
fn an_error_to_a_full_room_queue_is_dropped_without_an_answer() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for _ in 0..ROOM_MAILBOX {
        h.send(presence(
            ALICE,
            FIRSTWITCH,
            "keepalive",
            PresenceType::Available,
            &[],
        ))
        .unwrap();
    }

    for kind in [MESSAGE, PRESENCE] {
        let answer = h.send(bounce(kind, BOB, ROOM, "service-unavailable"));
        assert!(answer.is_ok(), "{:?}", answer.err());
    }

    assert!(h.routed().is_empty());
    assert_eq!(h.muc.metrics.refusals(RefusalReason::RoomQueue), 2);
    h.delivered();
    assert_ignored(&h, &[ALICE, BOB], "full queue");
}

#[test]
fn the_last_visit_of_a_temporary_room_removed_by_an_error_ends_the_room() {
    let h = Harness::new(None);
    open_room(&h);

    h.send(bounce(MESSAGE, ALICE, FIRSTWITCH, "service-unavailable"))
        .unwrap();

    assert_eq!(
        told(h.sends()),
        [unavailable(
            FIRSTWITCH,
            ALICE,
            &format!("affiliation=\"owner\" role=\"none\" jid=\"{ALICE}\""),
            "<status code=\"110\"/><status code=\"333\"/>",
        )]
    );
    assert_eq!((h.live_rooms(), h.registry().rooms()), (0, 0));
    assert_eq!(h.muc.metrics.rooms(), 0);
}

#[test]
fn an_error_from_the_creator_of_a_locked_room_destroys_it() {
    let h = Harness::new(None);
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();

    h.send(bounce(MESSAGE, ALICE, ROOM, "service-unavailable"))
        .unwrap();

    assert_eq!(
        told(h.sends()),
        [unavailable(
            FIRSTWITCH,
            ALICE,
            &format!("affiliation=\"none\" role=\"none\" jid=\"{ALICE}\""),
            "<destroy/><status code=\"110\"/><status code=\"333\"/>",
        )]
    );
    assert_eq!((h.live_rooms(), h.registry().rooms()), (0, 0));
}

#[test]
fn the_removal_notice_to_the_removed_session_may_fail() {
    for outcome in [Sent::Gone, Sent::Unroutable, Sent::Busy] {
        let h = Harness::new(None);
        room_with_carol(&h);
        h.outbound.sender.script(BOB, outcome);

        h.send(bounce(MESSAGE, BOB, ROOM, "service-unavailable"))
            .unwrap();

        let sent = h.sends();
        assert_eq!(sent[0].sent, outcome);
        assert_eq!(told(sent), bob_removed(), "{outcome:?}");
        let metrics = &h.muc.metrics;
        assert_eq!(error_replies(&h), 1, "{outcome:?}");
        assert_eq!(metrics.departures(DepartureReason::Undeliverable), 0);
        assert_eq!(metrics.occupants(), 2, "{outcome:?}");
    }
}

#[test]
fn a_failed_delivery_tells_only_the_others_with_status_333() {
    for outcome in [Sent::Gone, Sent::Unroutable] {
        let h = Harness::new(None);
        room_with_carol(&h);
        h.outbound.sender.script(BOB, outcome);

        say(&h, ALICE, "lost");

        let [_, to_alice, to_carol] = bob_removed();
        let departures: Vec<(String, String)> = told(h.sends())
            .into_iter()
            .filter(|(_, xml)| xml.starts_with("<presence"))
            .collect();
        assert_eq!(departures, [to_alice, to_carol], "{outcome:?}");
        let metrics = &h.muc.metrics;
        assert_eq!(metrics.departures(DepartureReason::Undeliverable), 1);
        assert_eq!(error_replies(&h), 0);
    }
}

#[test]
fn an_error_within_a_minute_of_a_private_message_removes_nobody() {
    let h = Harness::new(None);
    room_with_carol(&h);
    let instant = Duration::from_nanos(1);
    for (writer, occupant) in [(CAROL, SECONDWITCH), (ALICE, FIRSTWITCH)] {
        whisper(&h, writer, THIRDWITCH);
        for wait in [Duration::ZERO, BOUNCE_GRACE.saturating_sub(instant)] {
            h.outbound.sender.advance(wait);
            for kind in [MESSAGE, PRESENCE] {
                for to in [occupant, ROOM, FIRSTWITCH, SECONDWITCH, GHOST] {
                    h.send(bounce(kind, BOB, to, "service-unavailable"))
                        .unwrap();
                    assert_ignored(&h, &[ALICE, BOB, CAROL], &format!("{writer} {to} {wait:?}"));
                }
            }
        }
    }

    h.outbound.sender.advance(instant);
    h.send(bounce(MESSAGE, BOB, FIRSTWITCH, "service-unavailable"))
        .unwrap();
    assert_eq!(told(h.sends()), bob_removed());
}

#[test]
fn a_later_private_message_from_anyone_restarts_the_minute() {
    let h = Harness::new(None);
    room_with_carol(&h);
    whisper(&h, CAROL, THIRDWITCH);
    h.outbound.sender.advance(Duration::from_secs(50));
    whisper(&h, ALICE, THIRDWITCH);

    h.outbound.sender.advance(Duration::from_secs(50));
    h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
        .unwrap();
    assert_ignored(&h, &[ALICE, BOB, CAROL], "second private message");

    h.outbound.sender.advance(Duration::from_secs(10));
    h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
        .unwrap();
    assert_eq!(told(h.sends()), bob_removed());
}

#[test]
fn live_messages_and_private_messages_to_or_from_others_do_not_protect_an_occupant() {
    let h = Harness::new(None);
    room_with_carol(&h);
    whisper(&h, BOB, SECONDWITCH);
    whisper(&h, HEATH, THIRDWITCH);
    whisper(&h, ALICE, SECONDWITCH);
    say(&h, ALICE, "aloud");
    set_subject(&h, "subject1", BODY);
    assert_eq!(
        groupchat_to_bob(&h.delivered()),
        [FIRSTWITCH, FIRSTWITCH],
        "both reach Bob live"
    );

    h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
        .unwrap();

    assert_eq!(told(h.sends()), bob_removed());
}

#[test]
fn a_nickname_change_keeps_the_protection_of_a_private_message() {
    let h = Harness::new(None);
    room_with_carol(&h);
    whisper(&h, CAROL, THIRDWITCH);
    h.send(presence(
        BOB,
        GHOST,
        "rename1",
        PresenceType::Available,
        &[],
    ))
    .unwrap();
    h.delivered();

    h.send(bounce(MESSAGE, BOB, SECONDWITCH, "service-unavailable"))
        .unwrap();

    assert_ignored(&h, &[ALICE, BOB, CAROL], "renamed");
}

#[test]
fn a_user_removed_by_an_error_joins_again_whatever_the_room_replays() {
    let h = Harness::new(None);
    room_with_carol(&h);
    say(&h, CAROL, "once");
    h.delivered();
    assert_removable(&h, "live message");

    for attempt in 0..3 {
        h.outbound.sender.advance(BOUNCE_GRACE * 2);
        h.send(join(BOB, THIRDWITCH)).unwrap();
        assert_eq!(
            groupchat_to_bob(&h.delivered()),
            [SECONDWITCH, ROOM],
            "history, then the empty subject"
        );
        assert_grace_starts_now(&h, &format!("history, join {attempt}"));
    }
}

#[test]
fn a_stored_subject_replayed_on_join_protects_the_visit() {
    for text in [BODY, ""] {
        let h = Harness::new(None);
        room_with_carol(&h);
        set_subject(&h, "subject1", text);
        h.delivered();
        assert_removable(&h, "live subject");

        h.send(join_without_history(BOB, THIRDWITCH)).unwrap();
        assert_eq!(groupchat_to_bob(&h.delivered()), [FIRSTWITCH]);
        assert_grace_starts_now(&h, "stored subject");
    }
}

#[test]
fn a_join_by_an_occupant_protects_the_visit_only_when_it_replays_something() {
    for (what, nick) in [("resync", THIRDWITCH), ("rename", GHOST)] {
        let h = Harness::new(None);
        room_with_carol(&h);
        say(&h, CAROL, "once");
        h.delivered();
        h.send(join(BOB, nick)).unwrap();
        assert_eq!(groupchat_to_bob(&h.delivered()), [SECONDWITCH, ROOM]);
        assert_grace_starts_now(&h, &format!("{what} with history"));

        let h = Harness::new(None);
        room_with_carol(&h);
        set_subject(&h, "subject1", BODY);
        h.delivered();
        h.send(join_without_history(BOB, nick)).unwrap();
        assert_eq!(groupchat_to_bob(&h.delivered()), [FIRSTWITCH]);
        assert_grace_starts_now(&h, &format!("{what} with a stored subject"));

        let h = Harness::new(None);
        room_with_carol(&h);
        say(&h, CAROL, "once");
        h.delivered();
        h.send(join_without_history(BOB, nick)).unwrap();
        assert_eq!(groupchat_to_bob(&h.delivered()), [ROOM]);
        assert_removable(&h, &format!("{what} without a replay"));
    }
}

#[test]
fn a_join_that_replays_nothing_does_not_protect_the_visit() {
    let h = Harness::new(None);
    room_with_carol(&h);
    say(&h, CAROL, "once");
    h.delivered();
    assert_removable(&h, "live message");

    h.send(join_without_history(BOB, THIRDWITCH)).unwrap();
    assert_eq!(groupchat_to_bob(&h.delivered()), [ROOM]);
    assert_removable(&h, "no history and no stored subject");
}

#[test]
fn a_presence_change_without_a_join_does_not_protect_the_visit() {
    for nick in [THIRDWITCH, GHOST] {
        let h = Harness::new(None);
        room_with_carol(&h);
        say(&h, CAROL, "once");
        set_subject(&h, "subject1", BODY);
        h.delivered();

        let show = el("show", CLIENT).text("away");
        h.send(presence(
            BOB,
            nick,
            "away1",
            PresenceType::Available,
            &[show],
        ))
        .unwrap();
        assert!(groupchat_to_bob(&h.delivered()).is_empty());
        assert_removable(&h, nick);
    }
}
