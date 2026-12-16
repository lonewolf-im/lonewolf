// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::stanza::{IqType, MessageType, PresenceType, RoutedStanza, StanzaType};

use super::affiliations::{item, query};
use super::config::{configure, field, moderated_room_with_bob};
use super::iq::{answer, errors_to, expected, forwarded, relayed, relayed_answer, version};
use super::moderation::{decision, normal};
use super::register::{registering, reserving};
use super::rooms::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, ROOM, THIRDWITCH, error_of, groupchat, iq, join,
    open_room, presence, room_with_bob, unlock_request,
};
use super::support::{El, G, Harness, Out, el, stanza};
use crate::muc::ADMIN_NAMESPACE;
use crate::service::ServiceHandler;

const GRINNING: &str = "room@conference.localhost/\u{1f600}";
const ASKED: &str = "room@conference.localhost/\u{210c}eath";
const HEATH: &str = "room@conference.localhost/Heath";
const ASKED_NICK: &str = "\u{210c}eath";

fn malformed() -> (String, String) {
    ("modify".to_owned(), "jid-malformed".to_owned())
}

fn to_grinning(id: &str, kind: PresenceType) -> RoutedStanza<G> {
    presence(BOB, GRINNING, id, kind, &[])
}

fn addresses(h: &Harness) -> Vec<(String, String)> {
    h.delivered()
        .into_iter()
        .map(|out| (out.to, out.from))
        .collect()
}

#[test]
fn a_join_with_an_unusable_nick_gets_the_same_answer_from_every_room() {
    let h = Harness::new(None);
    let refuse = |room: &str| {
        h.send(join(BOB, GRINNING)).unwrap();
        let answered: Vec<_> = h.routed().iter().map(|xml| error_of(xml)).collect();
        assert_eq!(answered, [malformed()], "{room}");
        assert!(h.delivered().is_empty(), "{room}: the room is not asked");
    };
    refuse("absent");
    assert_eq!(h.live_rooms(), 0);

    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    refuse("locked");

    h.send(unlock_request(ALICE)).unwrap();
    h.delivered();
    refuse("open");

    configure(
        &h,
        ALICE,
        vec![
            field("muc#roomconfig_passwordprotectedroom", &["1"]),
            field("muc#roomconfig_roomsecret", &["cauldronburn"]),
            field("muc#roomconfig_membersonly", &["1"]),
        ],
    )
    .unwrap();
    h.delivered();
    refuse("members-only and protected");

    let ban = query(vec![item("outcast", "bob@localhost")]);
    h.send(iq(IqType::Set, ALICE, ROOM, ban)).unwrap();
    h.delivered();
    refuse("banned");
}

#[test]
fn an_occupant_keeps_its_nick_when_the_new_one_is_unusable() {
    let h = Harness::new(None);
    room_with_bob(&h);

    h.send(to_grinning("p1", PresenceType::Available)).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        (delivered[0].to.as_str(), delivered[0].from.as_str()),
        (BOB, GRINNING)
    );
    assert_eq!(error_of(&delivered[0].xml), malformed());

    h.send(join(BOB, GRINNING)).unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert_eq!(error_of(&routed[0]), malformed());

    let body = el("body", CLIENT).text(BODY);
    let groupchat = StanzaType::Message(MessageType::Groupchat);
    h.send(stanza(groupchat, BOB, ROOM, None, &[body])).unwrap();
    assert_eq!(
        addresses(&h),
        [ALICE, BOB].map(|to| (to.to_owned(), THIRDWITCH.to_owned()))
    );
}

#[test]
fn a_leave_addressed_to_an_unusable_nick_ends_the_visit() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(to_grinning("leave", PresenceType::Unavailable))
        .unwrap();
    assert_eq!(
        addresses(&h),
        [BOB, ALICE].map(|to| (to.to_owned(), THIRDWITCH.to_owned()))
    );
}

/// The codes of each available presence that `to` gets from `from`.
fn codes(sent: &[Out], to: &str, from: &str) -> Vec<Vec<String>> {
    sent.iter()
        .filter(|out| out.to == to && out.from == from)
        .filter(|out| out.xml.starts_with("<presence") && !out.xml.contains("unavailable"))
        .map(|out| {
            let codes = out.xml.split("<status code=\"").skip(1);
            codes.map(|code| code[..3].to_owned()).collect()
        })
        .collect()
}

#[track_caller]
fn assert_adapted(sent: &[Out], to: &str) {
    assert_eq!(codes(sent, to, HEATH), [["110", "210"]], "{sent:?}");
    assert!(
        sent.iter().all(|out| !out.xml.contains(ASKED_NICK)),
        "{sent:?}"
    );
}

/// An open room with alice as its owner and bob as `Heath`.
fn room_with_heath() -> Harness {
    let h = Harness::new(None);
    open_room(&h);
    h.send(join(BOB, ASKED)).unwrap();
    assert_adapted(&h.delivered(), BOB);
    h
}

fn available(from: &str, to: &str) -> RoutedStanza<G> {
    presence(from, to, "p1", PresenceType::Available, &[])
}

#[test]
fn a_join_gets_the_prepared_nick_and_status_210() {
    let h = Harness::new(None);
    open_room(&h);
    h.send(join(BOB, ASKED)).unwrap();
    let sent = h.delivered();
    assert_adapted(&sent, BOB);
    assert_eq!(codes(&sent, BOB, FIRSTWITCH), [Vec::<String>::new()]);
    assert_eq!(codes(&sent, ALICE, HEATH), [Vec::<String>::new()]);

    h.send(join(CAROL, THIRDWITCH)).unwrap();
    assert_eq!(codes(&h.delivered(), CAROL, THIRDWITCH), [["110"]]);
}

#[test]
fn a_room_created_with_an_adapted_nick_reports_both_codes() {
    let h = Harness::new(None);
    h.send(join(ALICE, ASKED)).unwrap();
    assert_eq!(codes(&h.delivered(), ALICE, HEATH), [["110", "201", "210"]]);
}

#[test]
fn a_second_join_reports_whether_its_own_address_has_another_form() {
    let h = room_with_heath();
    for (to, expected) in [(HEATH, vec!["110"]), (ASKED, vec!["110", "210"])] {
        h.send(join(BOB, to)).unwrap();
        let sent = h.delivered();
        assert_eq!(codes(&sent, BOB, HEATH), [expected], "{to}");
        assert!(sent.iter().all(|out| out.to == BOB), "{sent:?}");
    }
}

#[test]
fn two_forms_of_a_nick_conflict() {
    let h = room_with_heath();
    for to in [ASKED, HEATH] {
        h.send(join(CAROL, to)).unwrap();
        let sent = h.delivered();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!((sent[0].to.as_str(), sent[0].from.as_str()), (CAROL, to));
        assert_eq!(
            error_of(&sent[0].xml),
            ("cancel".to_owned(), "conflict".to_owned())
        );
    }
    h.send(available(ALICE, ASKED)).unwrap();
    let sent = h.delivered();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].from, ASKED);
    assert_eq!(
        error_of(&sent[0].xml),
        ("cancel".to_owned(), "conflict".to_owned())
    );
}

#[test]
fn a_nick_change_gets_the_prepared_nick_and_status_210() {
    for request in [available(BOB, ASKED), join(BOB, ASKED)] {
        let h = Harness::new(None);
        room_with_bob(&h);
        h.send(request).unwrap();
        let sent = h.delivered();
        assert_eq!(codes(&sent, ALICE, HEATH), [Vec::<String>::new()]);
        assert!(
            codes(&sent, BOB, HEATH)
                .iter()
                .all(|codes| *codes == ["110", "210"]),
            "{sent:?}"
        );
        let departures: Vec<_> = sent
            .iter()
            .filter(|out| out.from == THIRDWITCH && out.xml.contains("unavailable"))
            .collect();
        assert_eq!(departures.len(), 2, "{sent:?}");
        for out in departures {
            assert!(out.xml.contains("nick=\"Heath\""), "{}", out.xml);
            assert!(!out.xml.contains("code=\"210\""), "{}", out.xml);
        }
        assert!(sent.iter().all(|out| !out.xml.contains(ASKED_NICK)));
    }
}

#[test]
fn presence_to_another_form_of_the_own_nick_is_not_a_nick_change() {
    let h = room_with_heath();
    h.send(available(BOB, ASKED)).unwrap();
    let sent = h.delivered();
    assert_adapted(&sent, BOB);
    assert_eq!(codes(&sent, ALICE, HEATH), [Vec::<String>::new()]);
    assert_eq!(sent.len(), 2, "{sent:?}");

    h.send(available(BOB, HEATH)).unwrap();
    assert_eq!(codes(&h.delivered(), BOB, HEATH), [["110"]]);
}

#[test]
fn a_leave_by_either_form_ends_the_visit() {
    for to in [ASKED, HEATH] {
        let h = room_with_heath();
        h.send(presence(BOB, to, "leave", PresenceType::Unavailable, &[]))
            .unwrap();
        assert_eq!(
            addresses(&h),
            [BOB, ALICE].map(|to| (to.to_owned(), HEATH.to_owned()))
        );
    }
}

#[test]
fn a_private_message_reaches_the_occupant_by_either_form() {
    let h = room_with_heath();
    for to in [ASKED, HEATH] {
        let body = el("body", CLIENT).text(BODY);
        let chat = StanzaType::Message(MessageType::Chat);
        h.send(stanza(chat, ALICE, to, Some("pm1"), &[body]))
            .unwrap();
        let sent = h.delivered();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            (sent[0].to.as_str(), sent[0].from.as_str()),
            (BOB, FIRSTWITCH)
        );
        assert!(!sent[0].xml.contains(ASKED_NICK), "{}", sent[0].xml);
    }
}

#[test]
fn an_iq_reaches_the_occupant_by_either_form_and_is_answered_from_the_form_that_was_written() {
    let h = room_with_heath();
    for to in [ASKED, HEATH] {
        h.send(version(ALICE, to, "v1")).unwrap();
        let (out, id) = forwarded(&h);
        assert_eq!((out.to.as_str(), out.from.as_str()), (BOB, FIRSTWITCH));
        assert!(!out.xml.contains(ASKED_NICK), "{}", out.xml);
        h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
        assert_eq!(
            relayed(&h),
            [(
                ALICE.to_owned(),
                to.to_owned(),
                relayed_answer(ALICE, to, "v1")
            )]
        );
    }

    for to in [ASKED, HEATH] {
        h.send(version(BOB, FIRSTWITCH, "v2")).unwrap();
        let (out, id) = forwarded(&h);
        assert_eq!(out.from, HEATH);
        h.send(answer(ALICE, to, &id)).unwrap();
        assert_eq!(relayed(&h).len(), 1, "an answer to {to}");
    }
}

#[test]
fn an_iq_to_an_unusable_nick_is_answered_like_one_to_an_unknown_nick() {
    let h = room_with_heath();
    for to in [GRINNING, "room@conference.localhost/ghost"] {
        h.send(version(ALICE, to, "lost")).unwrap();
        assert_eq!(
            errors_to(&h.sends(), ALICE, to, "lost"),
            expected("cancel", "item-not-found")
        );
    }
}

#[test]
fn a_private_message_to_an_unusable_nick_is_answered_like_one_to_an_unknown_nick() {
    let h = room_with_heath();
    let mut answers = Vec::new();
    for to in [GRINNING, "room@conference.localhost/ghost"] {
        let body = el("body", CLIENT).text(BODY);
        let chat = StanzaType::Message(MessageType::Chat);
        h.send(stanza(chat, ALICE, to, Some("pm1"), &[body]))
            .unwrap();
        let sent = h.delivered();
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!((sent[0].to.as_str(), sent[0].from.as_str()), (ALICE, to));
        answers.push(error_of(&sent[0].xml));
    }
    assert_eq!(answers[0], answers[1]);
}

fn role_item(nick: &str) -> El {
    el("item", ADMIN_NAMESPACE)
        .attr("nick", nick)
        .attr("role", "none")
}

#[test]
fn a_kick_finds_the_occupant_by_either_form() {
    for nick in [ASKED_NICK, "Heath"] {
        let h = room_with_heath();
        h.send(iq(IqType::Set, ALICE, ROOM, query(vec![role_item(nick)])))
            .unwrap();
        let sent = h.delivered();
        let kicked = sent.iter().any(|out| {
            out.to == BOB && out.from == HEATH && out.xml.contains("<status code=\"307\"/>")
        });
        assert!(kicked, "{nick}: {sent:?}");
        assert!(sent.iter().all(|out| !out.xml.contains(ASKED_NICK)));
    }
}

#[test]
fn a_role_change_of_an_unusable_nick_is_answered_like_one_of_an_unknown_nick() {
    let h = room_with_heath();
    let mut answers = Vec::new();
    for nick in ["\u{1f600}", "ghost"] {
        h.send(iq(IqType::Set, ALICE, ROOM, query(vec![role_item(nick)])))
            .unwrap();
        let sent = h.delivered();
        assert_eq!(sent.len(), 1, "{sent:?}");
        answers.push(error_of(&sent[0].xml));
    }
    assert_eq!(answers[0], answers[1]);
}

#[test]
fn a_voice_approval_finds_the_visitor_by_either_form() {
    for nick in [ASKED_NICK, "Heath"] {
        let h = Harness::new(None);
        moderated_room_with_bob(&h, Vec::new());
        h.send(available(BOB, HEATH)).unwrap();
        h.delivered();
        h.send(normal(ALICE, &[decision(nick, BOB, "1")])).unwrap();
        let sent = h.delivered();
        let granted = |out: &Out| out.to == BOB && out.xml.contains("role=\"participant\"");
        assert!(sent.iter().any(granted), "{nick}: {sent:?}");
    }
}

#[test]
fn a_reservation_and_a_registration_hold_every_form_of_the_nick() {
    let reservation = || {
        query(vec![
            item("member", "erin@localhost").attr("nick", ASKED_NICK),
        ])
    };
    let membership = || query(vec![item("member", "erin@localhost")]);
    for requests in [
        vec![(ALICE, reservation())],
        vec![
            (ALICE, membership()),
            ("erin@localhost/desk", reserving(ASKED_NICK)),
        ],
    ] {
        let h = Harness::new(None);
        open_room(&h);
        for (from, request) in requests {
            h.send(iq(IqType::Set, from, ROOM, request)).unwrap();
            h.delivered();
        }
        for to in [ASKED, HEATH] {
            h.send(join(CAROL, to)).unwrap();
            let sent = h.delivered();
            assert_eq!(
                error_of(&sent[0].xml),
                ("cancel".to_owned(), "conflict".to_owned())
            );
        }
        let ask = iq(
            IqType::Get,
            "erin@localhost/desk",
            ROOM,
            registering(Vec::new()),
        );
        h.send(ask).unwrap();
        let sent = h.delivered();
        assert!(
            sent[0].xml.contains("<username>Heath</username>"),
            "{sent:?}"
        );
        h.send(join("erin@localhost/desk", ASKED)).unwrap();
        assert_adapted(&h.delivered(), "erin@localhost/desk");
    }
}

#[test]
fn a_join_asks_for_the_reserved_nick_in_either_form() {
    let h = Harness::new(None);
    open_room(&h);
    let reservation = query(vec![item("member", "bob@localhost").attr("nick", "Heath")]);
    h.send(iq(IqType::Set, ALICE, ROOM, reservation)).unwrap();
    h.delivered();
    h.send(join(BOB, ASKED)).unwrap();
    assert_adapted(&h.delivered(), BOB);
    h.send(groupchat(BOB, ROOM)).unwrap();
    assert!(h.delivered().iter().all(|out| out.from == HEATH));
}

fn answering_address(
    service: &impl ServiceHandler<G, RedbStorage>,
    to: JidRef<'_>,
) -> Option<String> {
    service.answering_address(to)
}

#[test]
fn only_an_adapted_nick_is_answered_from_another_address() {
    let h = Harness::new(None);
    let mut arena: Arena<G> = Arena::try_new(ArenaConfig::default()).unwrap();
    for (to, expected) in [
        (ASKED, Some(HEATH)),
        (HEATH, None),
        (GRINNING, None),
        (ROOM, None),
        ("conference.localhost", None),
        ("conference.localhost/\u{210c}eath", None),
    ] {
        let jid = Jid::parse_in(to, &mut arena).unwrap();
        let answering = answering_address(&h.muc, jid.resolve(&arena).unwrap());
        assert_eq!(answering.as_deref(), expected, "{to}");
    }
}
