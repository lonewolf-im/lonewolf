// SPDX-License-Identifier: Apache-2.0

use crate::carbons::{copy, enable};
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::config::{field, notice_from};
use super::moderation::{configure, moderated_room_with_visitor_bob};
use super::{
    ALICE, ALICE_PHONE, BOB, CAROL, CLIENT, FIRSTWITCH, MUC_USER, ROOM, SECONDWITCH, THIRDWITCH,
    depart, enter_as_participant, expect_refusal, groupchat, item, presence, room_with_bob,
    stanza_error, user,
};

const ALLOWPM: &str = "muc#roomconfig_allowpm";
const WIND: &str = "I'll give thee a wind.";
const GHOST: &str = "room@conference.localhost/ghost";
const BOB_DESK: &str = "bob@localhost/desk";

fn private(from: &str, to: &str, kind: &str, id: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}'{kind} id='{id}' from='{from}' to='{to}'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
    )
}

fn send_private(client: &mut Client, to: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='chat' to='{to}' id='{id}'><body>{WIND}</body></message>"
    ))
}

fn forbidden(from: &str, to: &str, id: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='error' id='{id}' from='{from}' to='{to}'>{}</message>",
        stanza_error("auth", "forbidden")
    )
}

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{}</body></message>",
        super::BODY
    ))
}

fn sentinel(client: &mut Client, full: &str) -> TestResult {
    client.send(&format!("<message to='{full}' id='sentinel'/>"))?;
    client.expect_xml(&format!(
        "<message xmlns='{CLIENT}' from='{full}' to='{full}' id='sentinel'/>"
    ))
}

#[test]
fn private_messages_reach_only_the_addressed_occupant() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
    )?;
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

    carol.send(&format!(
        "<message type='chat' to='{THIRDWITCH}' id='hgn27af1'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
    ))?;
    bob.expect_xml(&private(SECONDWITCH, BOB, " type='chat'", "hgn27af1"))?;
    carol.send(&format!(
        "<message to='{FIRSTWITCH}' id='kb3jh2b8'><body>{WIND}</body><x xmlns='{MUC_USER}'><item jid='{CAROL}'/></x></message>"
    ))?;
    alice.expect_xml(&private(SECONDWITCH, ALICE, "", "kb3jh2b8"))?;
    bob.send(&format!(
        "<message type='normal' to='{SECONDWITCH}' id='n1'><body>{WIND}</body></message>"
    ))?;
    carol.expect_xml(&private(THIRDWITCH, CAROL, " type='normal'", "n1"))?;

    say(&mut alice, "after-private")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "after-private"))?;
    }

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn private_message_errors_do_not_reveal_nicknames_to_outsiders() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    for to in [THIRDWITCH, GHOST] {
        carol.send(&format!(
            "<message type='chat' to='{to}' id='probe'><body>{WIND}</body></message>"
        ))?;
        expect_refusal(
            &mut carol,
            &format!(
                "<message xmlns='{CLIENT}' type='error' id='probe' from='{to}' to='{CAROL}'>{}</message>",
                stanza_error("cancel", "not-acceptable")
            ),
        )?;
    }
    bob.send(&format!(
        "<message type='chat' to='{GHOST}' id='missing'><body>{WIND}</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='missing' from='{GHOST}' to='{BOB}'>{}</message>",
            stanza_error("cancel", "item-not-found")
        ),
    )?;

    say(&mut alice, "after-probes")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "after-probes"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn private_message_from_an_occupant_is_not_carbon_copied() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'carbons', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut alice_phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob_desk = suite.connect("bob", PASSWORD, "desk")?;
    enable(&mut alice_phone, ALICE_PHONE)?;
    enable(&mut bob_desk, BOB_DESK)?;

    bob.send(&format!(
        "<message type='chat' to='{FIRSTWITCH}' id='hgn27af1'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
    ))?;
    alice.expect_xml(&private(THIRDWITCH, ALICE, " type='chat'", "hgn27af1"))?;
    copy(
        &mut bob_desk,
        BOB_DESK,
        "sent",
        " type='chat'",
        &format!(
            "<message xmlns='{CLIENT}' type='chat' id='hgn27af1' from='{BOB}' to='{FIRSTWITCH}'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
        ),
    )?;
    sentinel(&mut alice_phone, ALICE_PHONE)?;
    sentinel(&mut bob_desk, BOB_DESK)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice_phone.close()?;
    bob_desk.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn carbons_copy_a_private_message_the_user_sends_but_no_groupchat_message() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'carbons', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut alice_phone = suite.connect("alice", PASSWORD, "phone")?;
    enable(&mut alice, ALICE)?;
    enable(&mut alice_phone, ALICE_PHONE)?;

    say(&mut bob, "from-bob")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "from-bob"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "from-bob"))?;
    say(&mut alice, "from-alice")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "from-alice"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "from-alice"))?;
    sentinel(&mut alice_phone, ALICE_PHONE)?;

    alice.send(&format!(
        "<message type='chat' to='{THIRDWITCH}' id='kb3jh2b8'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
    ))?;
    bob.expect_xml(&private(FIRSTWITCH, BOB, " type='chat'", "kb3jh2b8"))?;
    copy(
        &mut alice_phone,
        ALICE_PHONE,
        "sent",
        " type='chat'",
        &format!(
            "<message xmlns='{CLIENT}' type='chat' id='kb3jh2b8' from='{ALICE}' to='{THIRDWITCH}'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
        ),
    )?;
    sentinel(&mut alice_phone, ALICE_PHONE)?;
    sentinel(&mut alice, ALICE)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice_phone.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn visitor_sends_private_messages_until_the_owner_requires_voice() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;

    send_private(&mut bob, FIRSTWITCH, "allowed")?;
    alice.expect_xml(&private(THIRDWITCH, ALICE, " type='chat'", "allowed"))?;

    configure(&mut alice, "config1", &[field(ALLOWPM, &["participants"])])?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    send_private(&mut bob, FIRSTWITCH, "voiceless")?;
    expect_refusal(&mut bob, &forbidden(FIRSTWITCH, BOB, "voiceless"))?;
    say(&mut alice, "after-refusal")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "after-refusal"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn only_moderators_send_private_messages_when_the_owner_says_so() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    configure(&mut alice, "config1", &[field(ALLOWPM, &["moderators"])])?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    send_private(&mut bob, FIRSTWITCH, "participant")?;
    expect_refusal(&mut bob, &forbidden(FIRSTWITCH, BOB, "participant"))?;
    send_private(&mut alice, THIRDWITCH, "moderator")?;
    bob.expect_xml(&private(FIRSTWITCH, BOB, " type='chat'", "moderator"))?;

    configure(&mut alice, "config2", &[field(ALLOWPM, &["none"])])?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    send_private(&mut alice, THIRDWITCH, "nobody")?;
    expect_refusal(&mut alice, &forbidden(THIRDWITCH, ALICE, "nobody"))?;
    say(&mut alice, "after-refusals")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "after-refusals"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
