// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::parser::INGRESS_NAMESPACE_BINDINGS;
use lonewolf_xmpp::stanza::{
    IqType, MessageType, PresenceType, RoutedStanza, StanzaNamespace, StanzaType,
};

use super::support::{
    El, G, Harness, Out, SERVICE, crowded, describe, el, stanza, stanza_in, stanza_scoped,
};
use crate::delivery::HandlerError;
use crate::muc::ADMIN_NAMESPACE;
use crate::service::Sent;

pub(super) const MUC: &str = "http://jabber.org/protocol/muc";
const USER: &str = "http://jabber.org/protocol/muc#user";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
pub(super) const OWNER: &str = "http://jabber.org/protocol/muc#owner";
const INFO: &str = "http://jabber.org/protocol/disco#info";
pub(super) const CLIENT: &str = "jabber:client";
pub(super) const ROOM: &str = "room@conference.localhost";
pub(super) const FIRSTWITCH: &str = "room@conference.localhost/firstwitch";
pub(super) const THIRDWITCH: &str = "room@conference.localhost/thirdwitch";
pub(super) const SECONDWITCH: &str = "room@conference.localhost/secondwitch";
pub(super) const ALICE: &str = "alice@localhost/desk";
pub(super) const BOB: &str = "bob@localhost/phone";
pub(super) const CAROL: &str = "carol@localhost/tablet";
pub(super) const HEATHWITCH: &str = "room@conference.localhost/heath";
pub(super) const BODY: &str = "Harpier cries: 'tis time, 'tis time.";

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

pub(super) fn occupant(room: &str, nick: &str) -> String {
    format!("{room}@{SERVICE}/{nick}")
}

pub(super) fn leave(h: &Harness, real: &str, room: &str, nick: &str) {
    h.send(presence(
        real,
        &occupant(room, nick),
        "leave",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    h.delivered();
}

pub(super) fn enter(h: &Harness, real: &str, room: &str, nick: &str) -> Vec<Out> {
    h.send(join(real, &occupant(room, nick))).unwrap();
    h.delivered()
}

pub(super) fn change_subject(h: &Harness, real: &str, room: &str) {
    h.send(stanza(
        StanzaType::Message(MessageType::Groupchat),
        real,
        &format!("{room}@{SERVICE}"),
        None,
        &[el("subject", CLIENT).text("Fire Burn")],
    ))
    .unwrap();
}

pub(super) fn iq(kind: IqType, from: &str, to: &str, child: El) -> RoutedStanza<G> {
    stanza(StanzaType::Iq(kind), from, to, Some("iq1"), &[child])
}

fn message(kind: MessageType, from: &str, to: &str, children: &[El]) -> RoutedStanza<G> {
    stanza(StanzaType::Message(kind), from, to, Some("msg1"), children)
}

pub(super) fn groupchat(from: &str, to: &str) -> RoutedStanza<G> {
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

pub(super) fn unlock_request(from: &str) -> RoutedStanza<G> {
    iq(
        IqType::Set,
        from,
        ROOM,
        el("query", OWNER).child(el("x", "jabber:x:data").attr("type", "submit")),
    )
}

fn harness() -> Harness {
    Harness::new(None)
}

pub(super) fn open_room(h: &Harness) {
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.send(unlock_request(ALICE)).unwrap();
    h.delivered();
}

pub(super) fn error_of(xml: &str) -> (String, String) {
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
    let result = h.send(join(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("modify", "jid-malformed"));
}

#[test]
fn presence_without_the_muc_element_to_the_room_jid_is_dropped() {
    let h = harness();
    open_room(&h);
    for kind in [PresenceType::Available, PresenceType::Unavailable] {
        h.send(presence(ALICE, ROOM, "p1", kind, &[])).unwrap();
    }
    assert!(h.routed().is_empty());
    assert!(h.delivered().is_empty());
}

#[test]
fn nick_with_no_visible_character_is_jid_malformed_modify() {
    let h = harness();
    let result = h.send(join(ALICE, "room@conference.localhost/ "));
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
    let result = h.send(join);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert_eq!(h.live_rooms(), 0, "nothing was enqueued");
}

#[test]
fn max_rooms_reached_is_resource_constraint_wait() {
    let h = Harness::new(Some("max_rooms = 1"));
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    let result = h.send(join(BOB, "heath@conference.localhost/thirdwitch"));
    assert_refused(&h, result, BOB, ("wait", "resource-constraint"));
}

#[test]
fn full_room_mailbox_is_resource_constraint_wait() {
    let h = harness();
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    for _ in 1..super::super::room::ROOM_MAILBOX {
        h.send(keepalive(ALICE, FIRSTWITCH)).unwrap();
    }
    let result = h.send(groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));
}

#[test]
fn nick_conflict_is_conflict_cancel() {
    let h = harness();
    open_room(&h);
    let result = h.send(join(BOB, FIRSTWITCH));
    assert_refused(&h, result, BOB, ("cancel", "conflict"));
}

#[test]
fn locked_room_refuses_a_non_owner_with_item_not_found_cancel() {
    let h = harness();
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(join(BOB, THIRDWITCH));
    assert_refused(&h, result, BOB, ("cancel", "item-not-found"));
}

#[test]
fn full_room_is_service_unavailable_wait() {
    let h = Harness::new(Some("max_occupants_per_room = 1"));
    open_room(&h);
    let result = h.send(join(BOB, THIRDWITCH));
    assert_refused(&h, result, BOB, ("wait", "service-unavailable"));
}

#[test]
fn availability_change_drops_client_muc_user_data() {
    let h = harness();
    room_with_bob(&h);
    let forged = el("x", USER)
        .child(
            el("item", USER)
                .attr("affiliation", "owner")
                .attr("role", "moderator")
                .attr("jid", "mallory@localhost/forged"),
        )
        .child(el("status", USER).attr("code", "201"));
    let update = presence(
        BOB,
        THIRDWITCH,
        "p1",
        PresenceType::Available,
        &[el("show", CLIENT).text("xa"), forged],
    );
    h.send(update).unwrap();

    let delivered = h.delivered();
    let recipients: Vec<&str> = delivered.iter().map(|out| out.to.as_str()).collect();
    assert_eq!(recipients, [ALICE, BOB]);
    for out in &delivered {
        assert!(out.xml.contains(">xa</show>"), "{}", out.xml);
        assert_eq!(out.xml.matches(USER).count(), 1, "{}", out.xml);
        assert!(!out.xml.contains("mallory"), "{}", out.xml);
        assert!(!out.xml.contains("code=\"201\""), "{}", out.xml);
    }
}

#[test]
fn availability_change_over_the_retained_bound_is_not_acceptable_and_keeps_the_old_presence() {
    let h = harness();
    open_room(&h);
    let chatty = presence(
        BOB,
        THIRDWITCH,
        "join1",
        PresenceType::Available,
        &[el("show", CLIENT).text("chat"), el("x", MUC)],
    );
    h.send(chatty).unwrap();
    h.delivered();

    let status = el("status", CLIENT).text(&"a".repeat(4_096));
    let oversized = presence(BOB, THIRDWITCH, "p1", PresenceType::Available, &[status]);
    let result = h.send(oversized);
    assert_refused(&h, result, BOB, ("modify", "not-acceptable"));
    assert!(h.delivered().is_empty(), "nobody is told");

    h.send(join(CAROL, SECONDWITCH)).unwrap();
    let kept: Vec<Out> = h
        .delivered()
        .into_iter()
        .filter(|out| out.to == CAROL && out.from == THIRDWITCH)
        .collect();
    assert_eq!(kept.len(), 1, "{kept:?}");
    assert!(kept[0].xml.contains(">chat</show>"), "{}", kept[0].xml);
}

#[test]
fn nick_change_to_an_invisible_nick_is_jid_malformed() {
    let h = harness();
    room_with_bob(&h);
    let invisible = "room@conference.localhost/ ";

    h.send(presence(BOB, invisible, "p1", PresenceType::Available, &[]))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        (delivered[0].to.as_str(), delivered[0].from.as_str()),
        (BOB, invisible)
    );
    assert_eq!(
        error_of(&delivered[0].xml),
        ("modify".to_owned(), "jid-malformed".to_owned())
    );

    let result = h.send(join(BOB, invisible));
    assert_refused(&h, result, BOB, ("modify", "jid-malformed"));
    h.send(groupchat(BOB, ROOM)).unwrap();
    let froms: Vec<String> = h.delivered().into_iter().map(|out| out.from).collect();
    assert_eq!(froms, [THIRDWITCH, THIRDWITCH], "the old nick is kept");
}

#[test]
fn nick_change_keeps_role_affiliation_visit_and_charges() {
    let h = harness();
    room_with_bob(&h);
    let issued = h.visits_issued();
    let held = (
        h.visits_held("alice@localhost", "localhost"),
        h.visits_held("bob@localhost", "localhost"),
    );
    let queued = (h.queued_bytes(ROOM), h.service_queued_bytes());

    for (real, nick) in [(BOB, "oldhag"), (ALICE, "crone")] {
        let to = format!("{ROOM}/{nick}");
        h.send(presence(real, &to, "p1", PresenceType::Available, &[]))
            .unwrap();
    }
    let departures: Vec<String> = h
        .delivered()
        .into_iter()
        .filter(|out| out.to == CAROL || out.xml.contains("code=\"303\""))
        .map(|out| out.xml)
        .collect();
    assert_eq!(departures.len(), 4, "{departures:?}");
    let roles = [
        "role=\"participant\"",
        "role=\"participant\"",
        "role=\"moderator\"",
        "role=\"moderator\"",
    ];
    for (xml, role) in departures.iter().zip(roles) {
        assert!(
            xml.contains(role) && !xml.contains("role=\"none\""),
            "{xml}"
        );
    }
    assert!(departures[2].contains("affiliation=\"owner\""));

    assert_eq!(h.visits_issued(), issued, "no visit number was issued");
    assert_eq!(
        (
            h.visits_held("alice@localhost", "localhost"),
            h.visits_held("bob@localhost", "localhost"),
        ),
        held
    );
    assert_eq!((h.queued_bytes(ROOM), h.service_queued_bytes()), queued);
}

#[test]
fn presence_without_muc_from_a_stranger_is_still_a_kick() {
    let h = harness();
    room_with_bob(&h);
    for occupant in [SECONDWITCH, THIRDWITCH] {
        let stranger = presence(
            CAROL,
            occupant,
            "p1",
            PresenceType::Available,
            &[el("show", CLIENT).text("away")],
        );
        h.send(stranger).unwrap();
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        let kick = &delivered[0];
        assert_eq!((kick.to.as_str(), kick.from.as_str()), (CAROL, occupant));
        assert!(kick.xml.contains("type=\"unavailable\""), "{}", kick.xml);
        for code in ["110", "307", "333"] {
            assert!(
                kick.xml.contains(&format!("code=\"{code}\"")),
                "{}",
                kick.xml
            );
        }
    }

    h.send(presence(
        CAROL,
        SECONDWITCH,
        "p2",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    assert!(h.delivered().is_empty());
    assert!(h.routed().is_empty());
}

#[test]
fn presence_of_other_types_is_neither_join_nor_leave() {
    let h = harness();
    room_with_bob(&h);
    let kinds = [
        PresenceType::Probe,
        PresenceType::Subscribe,
        PresenceType::Error,
    ];
    for kind in kinds {
        for (from, to) in [(BOB, THIRDWITCH), (BOB, FIRSTWITCH), (CAROL, SECONDWITCH)] {
            for muc in [false, true] {
                let mut children = Vec::new();
                if muc {
                    children.push(el("x", MUC));
                }
                if kind == PresenceType::Error {
                    let condition = el("not-acceptable", STANZAS);
                    children.push(el("error", CLIENT).attr("type", "cancel").child(condition));
                }
                h.send(presence(from, to, "p1", kind, &children)).unwrap();
            }
        }
    }
    assert!(h.routed().is_empty());
    assert!(h.delivered().is_empty());

    h.send(groupchat(BOB, ROOM)).unwrap();
    let reflected: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.from))
        .collect();
    assert_eq!(
        reflected,
        [
            (ALICE.to_owned(), THIRDWITCH.to_owned()),
            (BOB.to_owned(), THIRDWITCH.to_owned())
        ],
        "only the two occupants are in the room, under their nicks"
    );
}

#[test]
fn groupchat_to_a_locked_or_absent_room_is_item_not_found() {
    let h = harness();
    let result = h.send(groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(groupchat(ALICE, ROOM));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
}

#[test]
fn groupchat_from_a_non_occupant_is_not_acceptable_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(groupchat(BOB, ROOM));
    assert_refused(&h, result, BOB, ("modify", "not-acceptable"));
}

#[test]
fn groupchat_to_an_occupant_is_bad_request_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(groupchat(ALICE, FIRSTWITCH));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
}

#[test]
fn other_message_types_to_the_room_jid_are_service_unavailable_cancel() {
    let h = harness();
    open_room(&h);
    for kind in [
        MessageType::Chat,
        MessageType::Normal,
        MessageType::Headline,
    ] {
        let result = h.send(message(kind, ALICE, ROOM, &[el("body", CLIENT).text(BODY)]));
        assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));
    }
}

#[test]
fn owner_request_from_a_non_owner_of_an_open_room_is_forbidden_auth() {
    let h = harness();
    open_room(&h);
    let result = h.send(iq(IqType::Get, BOB, ROOM, el("query", OWNER)));
    assert_refused(&h, result, BOB, ("auth", "forbidden"));
}

#[test]
fn invalid_configuration_is_not_acceptable_modify() {
    let h = harness();
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let form = el("x", "jabber:x:data").attr("type", "submit").child(
        el("field", "jabber:x:data")
            .attr("var", "muc#roomconfig_maxusers")
            .child(el("value", "jabber:x:data").text("15")),
    );
    let result = h.send(iq(IqType::Set, ALICE, ROOM, el("query", OWNER).child(form)));
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
}

#[test]
fn occupant_discovery_from_a_non_occupant_is_bad_request_modify() {
    let h = harness();
    open_room(&h);
    let result = h.send(iq(IqType::Get, BOB, FIRSTWITCH, el("query", INFO)));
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
        (IqType::Get, el("x", "http://jabber.org/protocol/muc#admin")),
    ] {
        let result = h.send(iq(kind, ALICE, ROOM, child));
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
    let result = h.send(join);
    assert_refused(&h, result, BOB, ("modify", "not-acceptable"));
    let request = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        ROOM,
        Some(&long),
        &[el("query", INFO)],
    );
    let result = h.send(request);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    let chat = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some(&long),
        &[el("body", CLIENT).text(BODY)],
    );
    let result = h.send(chat);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert!(h.delivered().is_empty(), "nothing was enqueued");

    let request = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        ROOM,
        Some(&limit),
        &[el("query", INFO)],
    );
    h.send(request).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1);
    assert!(delivered[0].xml.contains(&format!("id=\"{limit}\"")));
}

#[test]
fn join_order_is_occupants_self_subject_then_live() {
    let h = harness();
    open_room(&h);
    let subject = el("subject", CLIENT).text("Fire Burn and Cauldron Bubble!");
    h.send(groupchat_with(ALICE, "subject", &[subject]))
        .unwrap();
    h.delivered();
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.send(groupchat(ALICE, ROOM)).unwrap();

    let delivered = h.delivered();
    let kinds: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == BOB)
        .map(|out| {
            if out.xml.contains("code=\"110\"") {
                "self"
            } else if out.xml.starts_with("<presence") {
                "occupant"
            } else if out.xml.contains("Cauldron Bubble!</subject><delay") {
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

fn said(from: &str, id: &str) -> RoutedStanza<G> {
    groupchat_with(from, id, &[el("body", CLIENT).text(BODY)])
}

fn id_of(out: &Out) -> &str {
    let start = out.xml.find(" id=\"").expect(&out.xml) + " id=\"".len();
    let end = start + out.xml[start..].find('"').unwrap();
    &out.xml[start..end]
}

fn messages(sent: &[Out]) -> Vec<(&str, &str, Sent)> {
    sent.iter()
        .map(|out| (out.to.as_str(), id_of(out), out.sent))
        .collect()
}

pub(super) fn departures(sent: &[Out], to: &str) -> Vec<String> {
    let mut departed: Vec<String> = sent
        .iter()
        .filter(|out| out.to == to && out.xml.contains("type=\"unavailable\""))
        .map(|out| out.from.clone())
        .collect();
    departed.sort_unstable();
    departed
}

#[test]
fn a_join_sends_the_room_state_then_tells_the_others() {
    let h = harness();
    room_with_bob(&h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();

    let shape = |out: &Out| {
        let kind = if out.xml.contains("<subject/>") {
            "subject"
        } else if out.xml.contains("code=\"110\"") {
            "self"
        } else {
            "presence"
        };
        (out.to.clone(), out.from.clone(), kind)
    };
    let sent: Vec<_> = h.sends().iter().map(shape).collect();
    let expected = [
        (CAROL, FIRSTWITCH, "presence"),
        (CAROL, THIRDWITCH, "presence"),
        (CAROL, SECONDWITCH, "self"),
        (CAROL, ROOM, "subject"),
        (ALICE, SECONDWITCH, "presence"),
        (BOB, SECONDWITCH, "presence"),
    ]
    .map(|(to, from, kind)| (to.to_owned(), from.to_owned(), kind));
    assert_eq!(sent, expected);
}

#[test]
fn a_busy_occupant_keeps_its_place() {
    let h = harness();
    room_with_bob(&h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();

    h.outbound.sender.script(BOB, Sent::Busy);
    h.send(said(ALICE, "dropped")).unwrap();
    let sent = h.sends();
    assert_eq!(
        messages(&sent),
        [
            (ALICE, "dropped", Sent::Delivered),
            (BOB, "dropped", Sent::Busy),
            (CAROL, "dropped", Sent::Delivered),
        ]
    );

    h.outbound.sender.script(BOB, Sent::Delivered);
    h.send(said(BOB, "kept")).unwrap();
    assert_reflected_to(&h, "kept", &[ALICE, BOB, CAROL]);
}

#[test]
fn a_gone_occupant_is_removed_and_the_others_are_told() {
    for outcome in [Sent::Gone, Sent::Unroutable] {
        let h = harness();
        room_with_bob(&h);
        h.send(join(HEATH, HEATHWITCH)).unwrap();
        h.delivered();
        let held = || h.visits_held("heath@remote.example", "remote.example");
        assert_eq!(held(), (1, 1));

        h.outbound.sender.script(HEATH, outcome);
        h.send(said(ALICE, "lost")).unwrap();
        let sent = h.sends();
        assert_eq!(
            messages(&sent[..3]),
            [
                (ALICE, "lost", Sent::Delivered),
                (BOB, "lost", Sent::Delivered),
                (HEATH, "lost", outcome),
            ]
        );
        assert_eq!(sent.len(), 5, "{outcome:?}: {sent:?}");
        assert_eq!(departures(&sent, ALICE), [HEATHWITCH]);
        assert_eq!(departures(&sent, BOB), [HEATHWITCH]);
        assert!(
            sent[3..].iter().all(|out| out.to != HEATH),
            "the removed occupant is not told: {sent:?}"
        );
        assert_eq!(held(), (0, 0), "{outcome:?}");

        h.send(said(ALICE, "after")).unwrap();
        let recipients: Vec<String> = h.sends().into_iter().map(|out| out.to).collect();
        assert_eq!(recipients, [ALICE, BOB], "{outcome:?}");

        h.outbound.sender.script(HEATH, Sent::Delivered);
        h.send(said(HEATH, "back")).unwrap();
        let sent = h.sends();
        assert_eq!(
            sent.len(),
            1,
            "the removed visit is not an occupant: {sent:?}"
        );
        assert!(sent[0].xml.contains("not-acceptable"), "{}", sent[0].xml);
    }
}

#[test]
fn a_gone_joiner_gets_one_stanza_of_room_state() {
    let h = harness();
    room_with_bob(&h);
    h.outbound.sender.script(CAROL, Sent::Gone);
    h.send(join(CAROL, SECONDWITCH)).unwrap();

    let sent = h.sends();
    let to_carol: Vec<&Out> = sent.iter().filter(|out| out.to == CAROL).collect();
    assert_eq!(to_carol.len(), 1, "{sent:?}");
    assert_eq!(to_carol[0].from, FIRSTWITCH);
    let to_others: Vec<(&str, &str, bool)> = sent
        .iter()
        .filter(|out| out.to != CAROL)
        .map(|out| {
            let unavailable = out.xml.contains("type=\"unavailable\"");
            (out.to.as_str(), out.from.as_str(), unavailable)
        })
        .collect();
    assert_eq!(
        to_others,
        [
            (ALICE, SECONDWITCH, false),
            (BOB, SECONDWITCH, false),
            (ALICE, SECONDWITCH, true),
            (BOB, SECONDWITCH, true),
        ]
    );
    assert_eq!(h.visits_held("carol@localhost", "localhost"), (0, 0));
}

#[test]
fn two_gone_occupants_in_one_broadcast_are_both_removed() {
    let h = harness();
    room_with_bob(&h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.send(join(HEATH, HEATHWITCH)).unwrap();
    h.delivered();

    h.outbound.sender.script(BOB, Sent::Gone);
    h.outbound.sender.script(CAROL, Sent::Gone);
    h.send(said(ALICE, "lost")).unwrap();
    let sent = h.sends();
    assert_eq!(departures(&sent, ALICE), [SECONDWITCH, THIRDWITCH]);
    assert_eq!(departures(&sent, HEATH), [SECONDWITCH, THIRDWITCH]);
    assert_eq!(h.visits_held("bob@localhost", "localhost"), (0, 0));
    assert_eq!(h.visits_held("carol@localhost", "localhost"), (0, 0));

    h.send(said(ALICE, "after")).unwrap();
    assert_reflected_to(&h, "after", &[ALICE, HEATH]);
}

#[test]
fn occupants_found_gone_in_one_broadcast_are_sent_nothing_while_they_are_removed() {
    const GONE: usize = 64;
    let h = harness();
    room_with_bob(&h);
    let gone: Vec<(String, String)> = (0..GONE)
        .map(|n| (format!("gone{n}@localhost/r"), format!("{ROOM}/gone{n}")))
        .collect();
    for (real, occupant) in &gone {
        h.send(join(real, occupant)).unwrap();
    }
    h.delivered();

    for (real, _) in &gone {
        h.outbound.sender.script(real, Sent::Gone);
    }
    h.send(said(ALICE, "lost")).unwrap();
    let sent = h.sends();
    for (real, _) in &gone {
        let to_gone: Vec<&str> = sent
            .iter()
            .filter(|out| out.to == *real)
            .map(|out| out.from.as_str())
            .collect();
        assert_eq!(to_gone, [FIRSTWITCH], "{real}");
        let account = real.split_once('/').unwrap().0;
        assert_eq!(h.visits_held(account, "localhost"), (0, 0), "{account}");
    }
    let mut departed: Vec<&str> = gone.iter().map(|(_, occupant)| occupant.as_str()).collect();
    departed.sort_unstable();
    assert_eq!(departures(&sent, ALICE), departed);
    assert_eq!(departures(&sent, BOB), departed);
    let to_bob = sent.iter().filter(|out| out.to == BOB).count();
    assert_eq!(to_bob, 1 + GONE);
    assert_eq!(sent.len(), 2 + GONE + 2 * GONE);

    h.send(said(ALICE, "after")).unwrap();
    assert_reflected_to(&h, "after", &[ALICE, BOB]);
}

#[test]
fn an_owner_found_gone_by_its_cancel_gets_no_reply() {
    let h = harness();
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();

    h.outbound.sender.script(ALICE, Sent::Gone);
    let cancel = el("query", OWNER).child(el("x", "jabber:x:data").attr("type", "cancel"));
    h.send(iq(IqType::Set, ALICE, ROOM, cancel)).unwrap();
    let sent = h.sends();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(sent[0].xml.contains("<destroy"), "{}", sent[0].xml);
}

#[test]
fn a_reply_to_a_sender_without_a_visit_removes_nobody() {
    let h = harness();
    room_with_bob(&h);
    let issued = h.visits_issued();
    h.outbound.sender.script(CAROL, Sent::Gone);

    h.send(said(CAROL, "stranger")).unwrap();
    let sent = h.sends();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].to, CAROL);
    assert!(sent[0].xml.contains("not-acceptable"), "{}", sent[0].xml);

    h.send(said(ALICE, "after")).unwrap();
    assert_reflected_to(&h, "after", &[ALICE, BOB]);
    assert_eq!(h.visits_issued(), issued);
    assert_eq!(h.visits_held("bob@localhost", "localhost"), (1, 0));
}

#[test]
fn the_next_command_waits_for_the_previous_output() {
    let h = harness();
    room_with_bob(&h);
    h.outbound.sender.hold(BOB);
    h.send(said(ALICE, "first")).unwrap();
    h.send(said(ALICE, "second")).unwrap();

    let sent = h.sends();
    assert_eq!(
        messages(&sent),
        [
            (ALICE, "first", Sent::Delivered),
            (BOB, "first", Sent::Delivered),
        ],
        "the second groupchat waits for the held send"
    );
    h.outbound.sender.release();
    let sent = h.sends();
    assert_eq!(
        messages(&sent),
        [
            (ALICE, "second", Sent::Delivered),
            (BOB, "second", Sent::Delivered),
        ]
    );
}

#[test]
fn a_room_is_retired_only_after_its_last_output_was_sent() {
    let h = harness();
    open_room(&h);
    h.outbound.sender.hold(ALICE);
    h.send(presence(
        ALICE,
        FIRSTWITCH,
        "bye",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();

    let sent = h.sends();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(h.live_rooms(), 1, "the actor waits for its last send");
    assert_eq!(h.queued_bytes("room"), Some(0), "the room keeps its entry");

    h.outbound.sender.release();
    h.poll();
    assert_eq!(h.live_rooms(), 0);
    assert_eq!(h.queued_bytes("room"), None);
}

#[test]
fn leave_from_a_sender_without_a_visit_is_ignored() {
    let h = harness();
    open_room(&h);
    h.send(presence(
        BOB,
        THIRDWITCH,
        "p1",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    h.send(presence(
        BOB,
        "absent@conference.localhost/thirdwitch",
        "p2",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    assert!(h.delivered().is_empty());
    assert!(h.routed().is_empty());
}

#[test]
fn leave_is_never_refused_for_its_request_id() {
    for (length, repeated) in [(1_024, true), (1_025, false)] {
        let h = harness();
        open_room(&h);
        let id = "a".repeat(length);
        h.send(presence(
            ALICE,
            FIRSTWITCH,
            &id,
            PresenceType::Unavailable,
            &[],
        ))
        .unwrap();
        assert!(h.routed().is_empty());
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        let xml = &delivered[0].xml;
        assert!(xml.contains("type=\"unavailable\""), "{xml}");
        assert_eq!(xml.contains(&format!(" id=\"{id}\"")), repeated, "{xml}");
        assert_eq!(xml.contains(" id="), repeated, "{xml}");
    }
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
            h.send(iq(IqType::Get, sender, ROOM, el("query", namespace)))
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
fn reserved_nickname_discovery_answers_the_sender_and_refuses_every_other_node() {
    let h = harness();
    let node = "x-roomuser-item";
    let ask = |sender, namespace, node: &str| {
        iq(
            IqType::Get,
            sender,
            ROOM,
            el("query", namespace).attr("node", node),
        )
    };
    h.send(ask(BOB, INFO, node)).unwrap();
    let absent = h.routed();
    assert_eq!(absent.len(), 1, "{absent:?}");
    assert_eq!(
        error_of(&absent[0]),
        ("cancel".into(), "item-not-found".into())
    );

    open_room(&h);
    let member = el("item", ADMIN_NAMESPACE)
        .attr("affiliation", "member")
        .attr("jid", "bob@localhost")
        .attr("nick", "<third & witch>");
    h.send(iq(
        IqType::Set,
        ALICE,
        ROOM,
        el("query", ADMIN_NAMESPACE).child(member),
    ))
    .unwrap();
    h.delivered();
    let reply = |to: &str, query: &str| {
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"iq1\" type=\"result\"><query xmlns=\"{INFO}\" node=\"{node}\"{query}</iq>"
        )
    };
    let reserved = "><identity category=\"conference\" type=\"text\" name=\"&lt;third &amp; witch&gt;\"/></query>";
    for (sender, query) in [
        (BOB, reserved),
        ("bob@localhost", reserved),
        (ALICE, "/>"),
        ("romeo@remote.example/garden", "/>"),
    ] {
        h.send(ask(sender, INFO, node)).unwrap();
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert_eq!(delivered[0].xml, reply(sender, query));
    }

    for (namespace, node) in [
        (INFO, "x-roomuser-items"),
        (INFO, ""),
        ("http://jabber.org/protocol/disco#items", node),
    ] {
        let refused = h.send(ask(BOB, namespace, node));
        assert_refused(&h, refused, BOB, ("cancel", "item-not-found"));
    }
}

#[test]
fn groupchat_and_owner_requests_without_a_resource_are_bad_requests() {
    let h = harness();
    open_room(&h);
    let result = h.send(groupchat("alice@localhost", ROOM));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
    let result = h.send(iq(IqType::Get, "alice@localhost", ROOM, el("query", OWNER)));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
}

#[test]
fn leave_language_reaches_the_other_occupants() {
    let h = harness();
    open_room(&h);
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
    let leave = stanza_in(
        StanzaType::Presence(PresenceType::Unavailable),
        BOB,
        THIRDWITCH,
        None,
        Some("fr"),
        &[el("status", CLIENT).text("Au revoir")],
    );
    h.send(leave).unwrap();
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
pub(super) const SMALL_LIMIT: &str = "max_message_bytes = 1024";

fn written_extent(stanza: &RoutedStanza<G>) -> (usize, usize) {
    let view = stanza.resolve().unwrap();
    let extent = view
        .written_extent_as(view.namespace(), usize::MAX)
        .unwrap();
    (extent.len, extent.declarations)
}

pub(super) fn groupchat_with(from: &str, id: &str, children: &[El]) -> RoutedStanza<G> {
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
        .find(|message| written_extent(message).1 == in_scope)
        .expect("a message with that many declarations in scope")
}

pub(super) fn room_with_bob(h: &Harness) {
    open_room(h);
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
}

pub(super) fn assert_reflected_to(h: &Harness, id: &str, occupants: &[&str]) {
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

pub(super) fn assert_policy_violation(
    h: &Harness,
    result: Result<(), HandlerError>,
    sender: &str,
    id: &str,
) {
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
    let h = Harness::new(Some(SMALL_LIMIT));
    room_with_bob(&h);
    let result = h.send(groupchat_of_body(ALICE, "big", 2_000));
    assert_policy_violation(&h, result, ALICE, "big");
    h.send(groupchat_of_body(ALICE, "small", 200)).unwrap();
    assert_reflected_to(&h, "small", &[ALICE, BOB]);
}

#[test]
fn groupchat_at_the_message_limit_is_reflected_and_one_byte_more_is_refused() {
    let h = Harness::new(Some(SMALL_LIMIT));
    room_with_bob(&h);
    h.send(groupchat_written_as(ALICE, "limit", 1_024)).unwrap();
    assert_reflected_to(&h, "limit", &[ALICE, BOB]);
    let result = h.send(groupchat_written_as(ALICE, "over", 1_025));
    assert_policy_violation(&h, result, ALICE, "over");
}

#[test]
fn groupchat_with_too_many_elements_is_refused() {
    let h = Harness::new(Some(SMALL_LIMIT));
    room_with_bob(&h);
    let result = h.send(groupchat_of_elements(ALICE, "many", 33));
    assert_policy_violation(&h, result, ALICE, "many");
    h.send(groupchat_of_elements(ALICE, "enough", 32)).unwrap();
    assert_reflected_to(&h, "enough", &[ALICE, BOB]);
}

#[test]
fn default_message_limit_is_8192_bytes_with_one_element_per_32_bytes() {
    let h = harness();
    room_with_bob(&h);
    h.send(groupchat_written_as(ALICE, "limit", 8_192)).unwrap();
    assert_reflected_to(&h, "limit", &[ALICE, BOB]);
    let result = h.send(groupchat_written_as(ALICE, "over", 8_193));
    assert_policy_violation(&h, result, ALICE, "over");
    h.send(groupchat_of_elements(ALICE, "enough", 256)).unwrap();
    assert_reflected_to(&h, "enough", &[ALICE, BOB]);
    let result = h.send(groupchat_of_elements(ALICE, "many", 257));
    assert_policy_violation(&h, result, ALICE, "many");
}

#[test]
fn peer_groupchat_beyond_the_client_namespace_limit_is_refused() {
    let h = harness();
    open_room(&h);
    h.send(join(HEATH, "room@conference.localhost/heath"))
        .unwrap();
    h.delivered();

    for (namespace, sender) in [
        (StanzaNamespace::Server, HEATH),
        (StanzaNamespace::Client, ALICE),
    ] {
        let at_limit = crowded_groupchat(namespace, sender, INGRESS_NAMESPACE_BINDINGS);
        h.send(at_limit).unwrap();
        assert_reflected_to(&h, "crowded", &[ALICE, HEATH]);

        let beyond = crowded_groupchat(namespace, sender, INGRESS_NAMESPACE_BINDINGS + 1);
        let result = h.send(beyond);
        assert_policy_violation(&h, result, sender, "crowded");
    }
}

#[test]
fn oversized_groupchat_from_a_non_occupant_is_refused_with_policy_violation() {
    let h = harness();
    open_room(&h);
    let result = h.send(groupchat_of_body(BOB, "big", 9_000));
    assert_policy_violation(&h, result, BOB, "big");
}

#[test]
fn earlier_groupchat_checks_take_precedence_over_the_message_limit() {
    let h = harness();
    open_room(&h);
    let body = || el("body", CLIENT).text(&"x".repeat(9_000));

    let result = h.send(groupchat_with("alice@localhost", "bare", &[body()]));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));

    let result = h.send(groupchat_with(ALICE, &"a".repeat(1_025), &[body()]));
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));

    let result = h.send(message(
        MessageType::Groupchat,
        ALICE,
        FIRSTWITCH,
        &[body()],
    ));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));

    let result = h.send(message(MessageType::Chat, ALICE, ROOM, &[body()]));
    assert_refused(&h, result, ALICE, ("cancel", "service-unavailable"));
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
    let result = h.send(message);
    assert_policy_violation(&h, result, ALICE, "dense");
}

#[test]
fn traffic_node_is_not_implemented_whether_or_not_the_room_exists() {
    let h = harness();
    let ask = |sender, namespace| {
        let node = "http://jabber.org/protocol/muc#traffic";
        iq(
            IqType::Get,
            sender,
            ROOM,
            el("query", namespace).attr("node", node),
        )
    };
    let refused = h.send(ask(BOB, INFO));
    assert_refused(&h, refused, BOB, ("cancel", "feature-not-implemented"));

    open_room(&h);
    for sender in [ALICE, BOB] {
        let refused = h.send(ask(sender, INFO));
        assert_refused(&h, refused, sender, ("cancel", "feature-not-implemented"));
        let refused = h.send(ask(sender, "http://jabber.org/protocol/disco#items"));
        assert_refused(&h, refused, sender, ("cancel", "item-not-found"));
    }
}
