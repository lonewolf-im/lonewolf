// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use lonewolf_xmpp::stanza::{MessageType, PresenceType, StanzaNamespace, StanzaType};

use super::rooms::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, HEATH, HEATHWITCH, ROOM, SECONDWITCH, THIRDWITCH,
    assert_reflected_to, assert_refused, groupchat_with, join, presence, room_with_bob,
    unlock_request,
};
use super::support::{El, Harness, Out, el, stanza_scoped};

const MUC: &str = "http://jabber.org/protocol/muc";
const BODY: &str = "Thrice the brinded cat hath mew'd.";
/// 2026-12-07T10:20:30Z.
const SAID_AT: Duration = Duration::from_secs(1_796_638_830);

fn body() -> El {
    el("body", CLIENT).text(BODY)
}

fn said(h: &Harness, from: &str, id: &str) {
    h.send(groupchat_with(from, id, &[body()])).unwrap();
}

fn history_message(from: &str, to: &str, id: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" id=\"{id}\" type=\"groupchat\"><body xmlns=\"jabber:client\">{BODY}</body><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"2026-12-07T10:20:30Z\"/></message>"
    )
}

/// Carol joins with the `<history/>` attributes `limits` and returns what she receives between her own presence and the
/// subject.
fn history_on_join(h: &Harness, limits: Option<&str>) -> Vec<String> {
    let mut muc = el("x", MUC);
    if let Some(limits) = limits {
        let history = limits
            .split(' ')
            .filter_map(|limit| limit.split_once('='))
            .fold(el("history", MUC), |history, (name, value)| match name {
                "maxchars" => history.attr("maxchars", value),
                "maxstanzas" => history.attr("maxstanzas", value),
                "seconds" => history.attr("seconds", value),
                "since" => history.attr("since", value),
                _ => unreachable!("{name}"),
            });
        muc = muc.child(history);
    }
    h.send(presence(
        CAROL,
        SECONDWITCH,
        "join1",
        PresenceType::Available,
        &[muc],
    ))
    .unwrap();
    let delivered = h.delivered();
    let to_carol: Vec<&Out> = delivered.iter().filter(|out| out.to == CAROL).collect();
    let own = to_carol
        .iter()
        .position(|out| out.xml.contains("code=\"110\""))
        .expect("the joiner receives its own presence");
    let subject = to_carol.last().expect("the joiner receives the subject");
    assert!(subject.xml.contains("<subject"), "{delivered:?}");
    to_carol[own + 1..to_carol.len() - 1]
        .iter()
        .map(|out| out.xml.clone())
        .collect()
}

fn ids(history: &[String]) -> Vec<&str> {
    history
        .iter()
        .map(|xml| {
            let start = xml.find(" id=\"").expect(xml) + " id=\"".len();
            &xml[start..start + xml[start..].find('"').unwrap()]
        })
        .collect()
}

fn leave_carol(h: &Harness) {
    h.send(presence(
        CAROL,
        SECONDWITCH,
        "leave1",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    h.delivered();
}

#[test]
fn history_keeps_only_messages_with_a_body() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let subject = || el("subject", CLIENT).text("Fire Burn and Cauldron Bubble!");
    let thread = || el("thread", CLIENT).text("e0ffe42b28561960c6b12b944a092794b9683a38");
    h.send(groupchat_with(ALICE, "subject", &[subject()]))
        .unwrap();
    h.send(groupchat_with(
        BOB,
        "subject-thread",
        &[subject(), thread()],
    ))
    .unwrap();
    h.send(groupchat_with(
        BOB,
        "chatstate",
        &[el("active", "http://jabber.org/protocol/chatstates")],
    ))
    .unwrap();
    let result = h.send(groupchat_with(CAROL, "stranger", &[body()]));
    assert_refused(&h, result, CAROL, ("modify", "not-acceptable"));
    h.send(groupchat_with(BOB, "body-thread", &[body(), thread()]))
        .unwrap();
    said(&h, ALICE, "body");
    h.delivered();

    assert_eq!(ids(&history_on_join(&h, None)), ["body-thread", "body"]);
}

#[test]
fn history_copy_has_one_room_delay_in_utc_and_keeps_id_and_extensions() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.set_wall(SAID_AT);
    let stamp = "2002-10-13T23:58:37Z";
    let message = groupchat_with(
        BOB,
        "162BEBB1-F6DB-4D9A-9BD8-CFDCC801A0B2",
        &[
            el("stanza-id", "urn:xmpp:sid:0")
                .attr("by", ROOM)
                .attr("id", "forged"),
            body(),
            el("delay", "urn:xmpp:delay")
                .attr("from", "other.example")
                .attr("stamp", stamp),
            el("x", "jabber:x:delay")
                .attr("from", "other.example")
                .attr("stamp", stamp),
            el("x", "http://jabber.org/protocol/muc#user"),
            el("active", "http://jabber.org/protocol/chatstates"),
        ],
    );
    h.send(message).unwrap();
    h.delivered();

    let history = history_on_join(&h, None);
    assert_eq!(
        history,
        [format!(
            "<message xmlns=\"jabber:client\" from=\"{THIRDWITCH}\" to=\"{CAROL}\" id=\"162BEBB1-F6DB-4D9A-9BD8-CFDCC801A0B2\" type=\"groupchat\"><body xmlns=\"jabber:client\">{BODY}</body><x xmlns=\"jabber:x:delay\" from=\"other.example\" stamp=\"{stamp}\"/><active xmlns=\"http://jabber.org/protocol/chatstates\"/><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"2026-12-07T10:20:30Z\"/></message>"
        )]
    );
    assert_eq!(history[0].matches("<delay ").count(), 1);
}

#[test]
fn an_owner_keeps_the_readable_past_time_of_its_one_delay() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.set_wall(SAID_AT);
    let delay = |stamp: &str| {
        el("delay", "urn:xmpp:delay")
            .attr("from", ALICE)
            .attr("stamp", stamp)
    };
    let of_the_room = |stamp: &str| {
        el("delay", "urn:xmpp:delay")
            .attr("from", ROOM)
            .attr("stamp", stamp)
    };
    let past = "2004-09-29T01:54:37Z";
    let reflected = "2026-12-07T10:20:30Z";

    for (id, from, delays, expected) in [
        ("example-62", ALICE, vec![delay(past)], past),
        (
            "offset",
            ALICE,
            vec![delay("2004-09-29T03:54:37.5+02:00")],
            past,
        ),
        (
            "before-1970",
            ALICE,
            vec![delay("1602-07-26T00:00:00Z")],
            "1602-07-26T00:00:00Z",
        ),
        (
            "beside-a-claim",
            ALICE,
            vec![of_the_room("2001-01-01T00:00:00Z"), delay(past)],
            past,
        ),
        ("only-a-claim", ALICE, vec![of_the_room(past)], reflected),
        ("two", ALICE, vec![delay(past), delay(past)], reflected),
        (
            "future",
            ALICE,
            vec![delay("2026-12-07T10:20:31Z")],
            reflected,
        ),
        ("unreadable", ALICE, vec![delay("yesterday")], reflected),
        (
            "before-year-0",
            ALICE,
            vec![delay("0000-01-01T00:00:00+01:00")],
            reflected,
        ),
        (
            "no-stamp",
            ALICE,
            vec![el("delay", "urn:xmpp:delay").attr("from", ALICE)],
            reflected,
        ),
        ("participant", BOB, vec![delay(past)], reflected),
    ] {
        let children: Vec<El> = [body()].into_iter().chain(delays).collect();
        h.send(groupchat_with(from, id, &children)).unwrap();
        h.delivered();
        let history = history_on_join(&h, Some("maxstanzas=1"));
        assert_eq!(ids(&history), [id]);
        assert!(
            history[0].ends_with(&format!(
                "</body><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"{expected}\"/></message>"
            )),
            "{id}: {}",
            history[0]
        );
        leave_carol(&h);
    }
}

#[test]
fn a_carried_time_leaves_the_reflection_as_it_was_sent() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let delay = el("delay", "urn:xmpp:delay")
        .attr("from", ALICE)
        .attr("stamp", "2004-09-29T01:54:37Z");
    h.send(groupchat_with(ALICE, "b4va73n0", &[body(), delay]))
        .unwrap();
    let reflected = |to: &str| {
        (
            to.to_owned(),
            format!(
                "<message xmlns=\"jabber:client\" from=\"{FIRSTWITCH}\" to=\"{to}\" id=\"b4va73n0\" type=\"groupchat\"><body>{BODY}</body><delay xmlns=\"urn:xmpp:delay\" from=\"{ALICE}\" stamp=\"2004-09-29T01:54:37Z\"/></message>"
            ),
        )
    };
    let delivered: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.xml))
        .collect();
    assert_eq!(delivered, [reflected(ALICE), reflected(BOB)]);
}

#[test]
fn remote_message_is_kept_in_the_client_namespace() {
    let h = Harness::new(None);
    h.send(join(HEATH, HEATHWITCH)).unwrap();
    h.send(unlock_request(HEATH)).unwrap();
    h.delivered();
    h.outbound.sender.set_wall(SAID_AT);
    let message = stanza_scoped(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Server,
        HEATH,
        ROOM,
        Some("remote"),
        None,
        &[
            el("stanza-id", "urn:xmpp:sid:0").attr("by", ROOM),
            el("body", "jabber:server").text(BODY),
            el("delay", "urn:xmpp:delay").attr("from", "remote.example"),
        ],
    );
    h.send(message).unwrap();
    assert_reflected_to(&h, "remote", &[HEATH]);

    assert_eq!(
        history_on_join(&h, None),
        [history_message(HEATHWITCH, CAROL, "remote")]
    );
}

#[test]
fn zero_history_setting_keeps_nothing() {
    let h = Harness::new(Some("max_history_messages = 0"));
    room_with_bob(&h);
    said(&h, ALICE, "m1");
    h.delivered();
    assert!(history_on_join(&h, None).is_empty());
}

#[test]
fn invalid_history_attributes_are_ignored() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for id in ["m1", "m2", "m3"] {
        said(&h, ALICE, id);
    }
    h.delivered();

    for (limits, expected) in [
        ("maxstanzas=x since=yesterday", &["m1", "m2", "m3"][..]),
        ("maxstanzas=2 since=yesterday seconds=-1", &["m2", "m3"]),
        ("maxstanzas=4294967296 maxchars=0", &[]),
    ] {
        assert_eq!(
            ids(&history_on_join(&h, Some(limits))),
            expected,
            "{limits}"
        );
        leave_carol(&h);
    }
}

#[test]
fn message_reflected_before_a_queued_join_is_history_and_after_it_is_live() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.outbound.sender.set_wall(SAID_AT);
    said(&h, ALICE, "before");
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    said(&h, ALICE, "after");

    let delivered = h.delivered();
    let to_carol: Vec<&str> = delivered
        .iter()
        .filter(|out| out.to == CAROL && out.xml.starts_with("<message"))
        .map(|out| out.xml.as_str())
        .collect();
    let live = format!(
        "<message xmlns=\"jabber:client\" from=\"{FIRSTWITCH}\" to=\"{CAROL}\" id=\"after\" type=\"groupchat\"><body>{BODY}</body></message>"
    );
    assert_eq!(to_carol.len(), 3, "{to_carol:?}");
    assert_eq!(to_carol[0], history_message(FIRSTWITCH, CAROL, "before"));
    assert!(to_carol[1].contains("<subject"), "{}", to_carol[1]);
    assert_eq!(to_carol[2], live);
    let to_bob = delivered
        .iter()
        .filter(|out| out.to == BOB && out.xml.starts_with("<message"))
        .count();
    assert_eq!(to_bob, 2);
}

#[test]
fn a_copy_that_cannot_be_kept_is_still_reflected() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let spaced = el("note", "urn:example:note").attr_in(
        "space",
        "http://www.w3.org/XML/1998/namespace",
        "sideways",
    );
    h.send(groupchat_with(ALICE, "unkept", &[body(), spaced]))
        .unwrap();
    assert_reflected_to(&h, "unkept", &[ALICE, BOB]);
    assert!(history_on_join(&h, None).is_empty());
}

#[test]
fn a_kept_message_charges_its_copy_while_queued() {
    let with = Harness::new(None);
    let without = Harness::new(Some("max_history_messages = 0"));
    for h in [&with, &without] {
        room_with_bob(h);
        h.outbound.sender.hold(BOB);
        said(h, ALICE, "queued");
        assert_eq!(h.sends().len(), 2, "the copy to Bob is still being sent");
    }
    let charged = with.queued_bytes("room").unwrap();
    let uncharged = without.queued_bytes("room").unwrap();
    assert!(
        charged > uncharged + BODY.len(),
        "{charged} with history, {uncharged} without"
    );
    for h in [&with, &without] {
        h.outbound.sender.release();
        h.poll();
        assert_eq!(h.queued_bytes("room"), Some(0));
    }
}

#[test]
fn a_message_within_the_limit_is_kept_although_its_copy_is_larger() {
    let h = Harness::new(Some("max_message_bytes = 1024"));
    room_with_bob(&h);
    let mut children = vec![el("body", CLIENT).text(&"x".repeat(640))];
    children.extend((0..25).map(|_| el("e", CLIENT)));
    h.send(groupchat_with(ALICE, "crowded", &children)).unwrap();
    assert_reflected_to(&h, "crowded", &[ALICE, BOB]);

    let history = history_on_join(&h, None);
    assert_eq!(ids(&history), ["crowded"]);
    assert!(history[0].len() > 1_024, "{}", history[0].len());
}
