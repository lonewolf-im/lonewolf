// SPDX-License-Identifier: Apache-2.0

use crate::support::xml::STREAM_NAMESPACE;
use crate::support::{C2sSuite, Client, TestResult};

use super::config::field;
use super::moderation::configure;
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, DELAY, DISCO_INFO, FIRSTWITCH, MUC, ROOM, SECONDWITCH,
    SERVICE, THIRDWITCH, alice, depart, enter_with_history, expect_delayed, expect_room_info,
    groupchat, item, open, presence, room_with_bob, service_info, stored_subject, subject, user,
};

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{BODY}</body></message>"
    ))
}

/// Roughly the characters of one history message with `BODY` to Carol. The server counts the stanza as it writes it,
/// namespace declarations included, so these cases only bracket that count; unit tests pin it exactly.
fn about_one_history_message() -> usize {
    format!(
        "<message xmlns='{CLIENT}' from='{FIRSTWITCH}' to='{CAROL}' id='m3' type='groupchat'><body>{BODY}</body><delay xmlns='{DELAY}' from='{ROOM}' stamp='2026-12-07T10:20:30Z'/></message>"
    )
    .len()
}

fn alice_says_three_messages(suite: &C2sSuite) -> TestResult<Client> {
    let mut alice = alice(suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    for id in ["m1", "m2", "m3"] {
        say(&mut alice, id)?;
        alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, id))?;
    }
    Ok(alice)
}

/// Carol joins with `<history/>` attributes `limits`, or without `<history/>` when `limits` is empty, expects the messages
/// `history` and leaves again.
fn carol_visits(
    carol: &mut Client,
    alice: &mut Client,
    limits: &str,
    history: &[&str],
) -> TestResult {
    let request = if limits.is_empty() {
        String::new()
    } else {
        format!("<history {limits}/>")
    };
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'>{request}</x></presence>"
    ))?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    for id in history {
        expect_delayed(carol, ROOM, &groupchat(FIRSTWITCH, CAROL, id))?;
    }
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    depart(carol, SECONDWITCH, &mut [alice])
}

#[test]
fn join_receives_occupants_self_history_subject_then_live() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    say(&mut alice, "m1")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "m1"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "m1"))?;
    say(&mut bob, "m2")?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "m2"))?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "m2"))?;
    let topic = "<subject>Fire Burn and Cauldron Bubble!</subject>";
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='topic'>{topic}</message>"
    ))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='topic' from='{FIRSTWITCH}' to='{to}'>{topic}</message>"
        ))?;
    }

    let mut carol = user(&suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    expect_delayed(&mut carol, ROOM, &groupchat(FIRSTWITCH, CAROL, "m1"))?;
    expect_delayed(&mut carol, ROOM, &groupchat(THIRDWITCH, CAROL, "m2"))?;
    expect_delayed(&mut carol, ROOM, &stored_subject(FIRSTWITCH, CAROL, topic))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    say(&mut alice, "live")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "live"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "live"))?;
    carol.expect_xml(&groupchat(FIRSTWITCH, CAROL, "live"))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_chat_that_the_owner_carries_into_the_room_keeps_its_times() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let thread = "<thread>e0ffe42b28561960c6b12b944a092794b9683a38</thread>";
    let chat = [
        (
            "b4va73n0",
            ALICE,
            "2004-09-29T01:54:37Z",
            "<body>Thrice the brinded cat hath mew'd.</body>",
        ),
        (
            "i4hs759k",
            BOB,
            "2004-09-29T01:55:21Z",
            "<body>Thrice and once the hedge-pig whined.</body>",
        ),
    ];
    for (id, said_by, stamp, body) in chat {
        let delay = format!("<delay xmlns='{DELAY}' from='{said_by}' stamp='{stamp}'/>");
        alice.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='{id}'>{thread}{body}{delay}</message>"
        ))?;
        alice.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='{id}' from='{FIRSTWITCH}' to='{ALICE}'>{thread}{body}{delay}</message>"
        ))?;
    }

    let mut carol = user(&suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    for (id, _, stamp, body) in chat {
        carol.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='{id}' from='{FIRSTWITCH}' to='{CAROL}'>{thread}{body}<delay xmlns='{DELAY}' from='{ROOM}' stamp='{stamp}'/></message>"
        ))?;
    }
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn history_limits_in_the_join_are_honored() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice_says_three_messages(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let one = about_one_history_message();

    for (limits, history) in [
        ("maxstanzas='2'", &["m2", "m3"][..]),
        ("seconds='86400'", &["m1", "m2", "m3"]),
        ("seconds='86400' maxstanzas='1'", &["m3"]),
        ("since='1970-01-01T00:00:00Z'", &["m1", "m2", "m3"]),
        ("since='2999-01-01T00:00:00Z'", &[]),
        (&format!("maxchars='{}'", one * 3 / 2), &["m3"]),
        (&format!("maxchars='{}'", one / 2), &[]),
        ("maxchars='0'", &[]),
    ] {
        carol_visits(&mut carol, &mut alice, limits, history)?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn rejoin_resends_history() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    say(&mut alice, "m1")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "m1"))?;
    let owner = [presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    )];
    let history = [groupchat(FIRSTWITCH, CAROL, "m1")];
    enter_with_history(&mut carol, CAROL, SECONDWITCH, &owner, &history)?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;

    enter_with_history(&mut carol, CAROL, SECONDWITCH, &owner, &history)?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'><history maxstanzas='0'/></x></presence>"
    ))?;
    carol.expect_xml(&owner[0])?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;

    say(&mut alice, "after-resync")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-resync"))?;
    carol.expect_xml(&groupchat(FIRSTWITCH, CAROL, "after-resync"))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn service_and_rooms_advertise_stable_id() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    service_info(&mut alice, "service-info", SERVICE, ALICE)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    alice.send(&format!(
        "<iq type='get' to='{ROOM}' id='room-info'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    expect_room_info(&mut alice, "room-info", ALICE)?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn messages_within_the_limit_are_kept_with_their_extensions() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let extensions = "<active xmlns='http://jabber.org/protocol/chatstates'/><markable xmlns='urn:xmpp:chat-markers:0'/><origin-id xmlns='urn:xmpp:sid:0' id='de305d54-75b4-431b-adb2-eb6b9e546013'/><request xmlns='urn:xmpp:receipts'/>";
    let long = format!(
        "<message type='groupchat' to='{ROOM}' id='long'><body>{}</body>{extensions}</message>",
        "x".repeat(7_680)
    );
    let crowded = format!(
        "<message type='groupchat' to='{ROOM}' id='crowded'><body>{BODY}</body>{}</message>",
        "<e/>".repeat(110)
    );
    for (id, message) in [("long", &long), ("crowded", &crowded)] {
        alice.send(message)?;
        let reflected = alice.receive()?;
        assert_eq!(
            (reflected.attribute("id"), reflected.attribute("type")),
            (Some(id), Some("groupchat")),
            "{} bytes",
            message.len()
        );
    }

    let mut carol = user(&suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    for id in ["long", "crowded"] {
        let history = carol.receive()?;
        let delays = history
            .children
            .iter()
            .filter(|child| child.namespace == DELAY && child.name == "delay")
            .count();
        assert_eq!((history.attribute("id"), delays), (Some(id), 1));
    }
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn copies_kept_by_the_room_declare_no_stream_prefix() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='topic'><subject>Fire Burn</subject></message>"
    ))?;
    alice.receive()?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='m1'><body>{BODY}</body><active xmlns='http://jabber.org/protocol/chatstates'/></message>"
    ))?;
    alice.receive()?;

    let mut carol = user(&suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><show>away</show><status>Hover through the fog</status><x xmlns='{MUC}'/></presence>"
    ))?;
    let welcome = [
        carol.receive()?,
        carol.receive()?,
        carol.receive()?,
        carol.receive()?,
    ];
    let seen = alice.receive()?;
    assert_eq!(
        welcome
            .iter()
            .chain([&seen])
            .map(|stanza| (stanza.name.as_str(), stanza.attribute("from")))
            .collect::<Vec<_>>(),
        [
            ("presence", Some(FIRSTWITCH)),
            ("presence", Some(SECONDWITCH)),
            ("message", Some(FIRSTWITCH)),
            ("message", Some(FIRSTWITCH)),
            ("presence", Some(SECONDWITCH)),
        ]
    );
    for stanza in welcome.iter().skip(1).chain([&seen]) {
        assert!(
            !stanza
                .children
                .iter()
                .any(|child| child.declares_namespace(STREAM_NAMESPACE)),
            "{stanza:?}"
        );
    }

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn history_seconds_drops_older_messages_and_the_smallest_limit_wins() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let carried =
        format!("<body>{BODY}</body><delay xmlns='{DELAY}' stamp='2004-09-29T01:54:37Z'/>");
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='m1'>{carried}</message>"
    ))?;
    alice.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='m1' from='{FIRSTWITCH}' to='{ALICE}'>{carried}</message>"
    ))?;
    for id in ["m2", "m3"] {
        say(&mut alice, id)?;
        alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, id))?;
    }

    for (limits, history) in [
        ("maxstanzas='5'", &["m1", "m2", "m3"][..]),
        ("seconds='3600'", &["m2", "m3"]),
        ("seconds='3600' maxstanzas='5'", &["m2", "m3"]),
        ("since='1970-01-01T00:00:00Z' maxstanzas='1'", &["m3"]),
    ] {
        carol_visits(&mut carol, &mut alice, limits, history)?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn history_is_bounded_by_the_service_and_room_limits() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_history_messages=2",
    )?;
    let mut alice = alice_says_three_messages(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    carol_visits(&mut carol, &mut alice, "", &["m2", "m3"])?;

    configure(
        &mut alice,
        "config1",
        &[field("muc#maxhistoryfetch", &["1"])],
    )?;
    carol_visits(&mut carol, &mut alice, "maxstanzas='10'", &["m3"])?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn room_history_size_caps_what_a_joiner_receives() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    configure(
        &mut alice,
        "config1",
        &[field("muc#maxhistoryfetch", &["1"])],
    )?;

    for id in ["m1", "m2", "m3"] {
        say(&mut alice, id)?;
        alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, id))?;
    }
    carol_visits(&mut carol, &mut alice, "", &["m3"])?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn a_delay_or_stanza_id_that_claims_the_room_is_dropped_from_reflection_and_history() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let forged = "2002-09-10T23:08:25Z";
    let foreign = "2003-09-10T23:08:25Z";
    let body = format!("<body>{BODY}</body>");
    let kept = format!("<delay xmlns='{DELAY}' from='other.example' stamp='{foreign}'/>");

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='claims'>{body}<delay xmlns='{DELAY}' from='{ROOM}' stamp='{forged}'/><stanza-id xmlns='urn:xmpp:sid:0' by='{ROOM}' id='forged'/>{kept}</message>"
    ))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='claims' from='{THIRDWITCH}' to='{to}'>{body}{kept}</message>"
        ))?;
    }

    let mut carol = user(&suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    let participant = item("none", "participant", None);
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &participant, &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &participant, &[110]))?;
    let history = carol.receive()?;
    let stamp = history
        .child(DELAY, "delay")?
        .attribute("stamp")
        .ok_or("missing delay stamp")?;
    assert!(![forged, foreign].contains(&stamp), "{history:?}");
    history.assert_xml(&format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='claims' from='{THIRDWITCH}' to='{CAROL}'>{body}<delay xmlns='{DELAY}' from='{ROOM}' stamp='{stamp}'/></message>"
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &participant, &[]))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}
