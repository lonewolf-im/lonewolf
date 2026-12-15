// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::affiliations::{admin_result, affiliate, ban, forbidden_join, grant, list_affiliation};
use super::config::result_from;
use super::moderation::{REASON, expect_item_refusal, iq_refusal, item_refusal};
use super::occupants::expect_rename;
use super::{
    ALICE, BOB, CAROL, CLIENT, DATA, DISCO_INFO, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, alice,
    depart, enter_as_participant, expect_refusal, item, join, open, presence, presence_refusal,
    refused_join, room_with_bob, stanza_error, subject, user,
};

pub(super) fn named(affiliation: &str, jid: &str, nick: &str) -> String {
    format!("<item affiliation='{affiliation}' jid='{jid}' nick='{nick}'/>")
}

pub(super) fn ask_reserved(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{room}' id='{id}'><query xmlns='{DISCO_INFO}' node='x-roomuser-item'/></iq>"
    ))
}

pub(super) fn reserved(room: &str, to: &str, id: &str, nick: Option<&str>) -> String {
    let identity = nick
        .map(|nick| format!("<identity category='conference' type='text' name='{nick}'/>"))
        .unwrap_or_default();
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{DISCO_INFO}' node='x-roomuser-item'>{identity}</query></iq>"
    )
}

pub(super) fn taken(id: &str, occupant: &str, to: &str) -> String {
    presence_refusal(id, occupant, to, &stanza_error("cancel", "conflict"))
}

fn reserve(alice: &mut Client, id: &str, items: &str) -> TestResult {
    affiliate(alice, id, items)?;
    alice.expect_xml(&result_from(ROOM, ALICE, id))
}

fn carol_enters(carol: &mut Client, alice: &mut Client, occupant: &str) -> TestResult {
    enter_as_participant(
        carol,
        CAROL,
        occupant,
        &[presence(
            FIRSTWITCH,
            CAROL,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        occupant,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))
}

#[test]
fn a_member_finds_and_uses_the_nickname_that_an_owner_reserved_until_it_is_released() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    ask_reserved(&mut bob, ROOM, "absent")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("absent", BOB, "cancel", "item-not-found"),
    )?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    let member = named("member", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &member)?;
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, &member))?;

    ask_reserved(&mut bob, ROOM, "before")?;
    bob.expect_xml(&reserved(ROOM, BOB, "before", Some("thirdwitch")))?;
    ask_reserved(&mut carol, ROOM, "stranger")?;
    carol.expect_xml(&reserved(ROOM, CAROL, "stranger", None))?;

    refused_join(&mut carol, "taken1", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken1", THIRDWITCH, CAROL))?;
    carol_enters(&mut carol, &mut alice, SECONDWITCH)?;
    carol.send(&format!("<presence to='{THIRDWITCH}' id='taken2'/>"))?;
    expect_refusal(
        &mut carol,
        &format!(
            "<presence xmlns='{CLIENT}' type='error' id='taken2' from='{THIRDWITCH}' to='{CAROL}'>{}</presence>",
            stanza_error("cancel", "conflict")
        ),
    )?;

    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("member", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    for (client, to, jid) in [(&mut alice, ALICE, Some(BOB)), (&mut carol, CAROL, None)] {
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &item("member", "participant", jid),
            &[],
        ))?;
    }
    ask_reserved(&mut bob, ROOM, "after")?;
    bob.expect_xml(&reserved(ROOM, BOB, "after", Some("thirdwitch")))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice, &mut carol])?;

    reserve(&mut alice, "release", &named("member", "bob@localhost", ""))?;
    ask_reserved(&mut bob, ROOM, "released")?;
    bob.expect_xml(&reserved(ROOM, BOB, "released", None))?;
    carol.send(&format!("<presence to='{THIRDWITCH}'/>"))?;
    let change = [SECONDWITCH, THIRDWITCH];
    expect_rename(&mut carol, change, CAROL, None, true)?;
    expect_rename(&mut alice, change, ALICE, Some(CAROL), false)?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn banning_the_holder_releases_the_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let admin = named("admin", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &admin)?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    reserve(&mut alice, "ban", &ban("bob@localhost", REASON))?;

    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    refused_join(&mut bob, "banned", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("banned", THIRDWITCH, BOB))?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_reservation_that_is_refused_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let held = named("member", "dave@localhost", "fourthwitch");
    reserve(&mut alice, "reserve", &held)?;

    let first = named("member", "carol@localhost", "secondwitch");
    for (id, nick) in [
        ("used", "thirdwitch"),
        ("reserved", "fourthwitch"),
        ("twice", "secondwitch"),
    ] {
        let second = named("admin", "erin@localhost", nick);
        affiliate(&mut alice, id, &format!("{first}{second}"))?;
        let refused = grant("admin", "erin@localhost");
        expect_item_refusal(
            &mut alice,
            &item_refusal(id, ALICE, &refused, "cancel", "conflict"),
        )?;
    }
    for (id, nick, condition) in [
        ("long", "n".repeat(257), "not-acceptable"),
        ("invisible", " ".to_owned(), "bad-request"),
    ] {
        let second = named("admin", "erin@localhost", &nick);
        affiliate(&mut alice, id, &format!("{first}{second}"))?;
        expect_refusal(&mut alice, &iq_refusal(id, ALICE, "modify", condition))?;
    }

    for (affiliation, content) in [("member", held.as_str()), ("admin", "")] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn deleting_the_holders_account_releases_the_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let owner = named("owner", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &owner)?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    suite.delete_account("bob")?;

    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    let mut bob = user(&suite, "bob", "phone")?;
    ask_reserved(&mut bob, ROOM, "again")?;
    bob.expect_xml(&reserved(ROOM, BOB, "again", None))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

const REGISTER: &str = "jabber:iq:register";

pub(super) fn ask_registration(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{room}' id='{id}'><query xmlns='{REGISTER}'/></iq>"
    ))
}

pub(super) fn register(client: &mut Client, room: &str, id: &str, nick: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{REGISTER}'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE'><value>http://jabber.org/protocol/muc#register</value></field><field var='muc#register_roomnick'><value>{nick}</value></field></x></query></iq>"
    ))
}

pub(super) fn unregister(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{REGISTER}'><remove/></query></iq>"
    ))
}

/// The answer to a registration request: the nickname that the user registered, or the form.
pub(super) fn registration(room: &str, to: &str, id: &str, nick: Option<&str>) -> String {
    let content = match nick {
        Some(nick) => format!("<registered/><username>{nick}</username>"),
        None => format!(
            "<x xmlns='{DATA}' type='form'><title>Nickname registration</title><field type='hidden' var='FORM_TYPE'><value>http://jabber.org/protocol/muc#register</value></field><field label='Desired nickname' type='text-single' var='muc#register_roomnick'><required/></field></x>"
        ),
    };
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{REGISTER}'>{content}</query></iq>"
    )
}

#[test]
fn a_member_registers_a_nickname_finds_it_in_a_later_session_and_releases_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    ask_registration(&mut bob, ROOM, "absent1")?;
    register(&mut bob, ROOM, "absent2", "thirdwitch")?;
    unregister(&mut bob, ROOM, "absent3")?;
    for id in ["absent1", "absent2", "absent3"] {
        expect_refusal(&mut bob, &iq_refusal(id, BOB, "cancel", "item-not-found"))?;
    }
    open(&mut alice, ALICE, FIRSTWITCH)?;
    reserve(&mut alice, "member", &grant("member", "bob@localhost"))?;

    ask_registration(&mut bob, ROOM, "form")?;
    bob.expect_xml(&registration(ROOM, BOB, "form", None))?;
    register(&mut bob, ROOM, "register", "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "register"))?;
    ask_registration(&mut bob, ROOM, "registered1")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered1", Some("thirdwitch")))?;
    ask_reserved(&mut bob, ROOM, "node1")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node1", Some("thirdwitch")))?;
    bob.close()?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    ask_registration(&mut bob, ROOM, "registered2")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered2", Some("thirdwitch")))?;
    ask_reserved(&mut bob, ROOM, "node2")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node2", Some("thirdwitch")))?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    unregister(&mut bob, ROOM, "release1")?;
    bob.expect_xml(&result_from(ROOM, BOB, "release1"))?;
    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    unregister(&mut bob, ROOM, "release2")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("release2", BOB, "auth", "registration-required"),
    )?;
    register(&mut bob, ROOM, "used", "thirdwitch")?;
    expect_refusal(&mut bob, &iq_refusal("used", BOB, "cancel", "conflict"))?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn a_user_without_an_affiliation_and_a_banned_user_cannot_register() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    reserve(&mut alice, "ban", &ban("carol@localhost", REASON))?;

    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        ask_registration(client, ROOM, "ask")?;
        expect_refusal(client, &iq_refusal("ask", real, "cancel", "not-allowed"))?;
        register(client, ROOM, "register", "thirdwitch")?;
        expect_refusal(
            client,
            &iq_refusal("register", real, "cancel", "not-allowed"),
        )?;
        ask_reserved(client, ROOM, "none")?;
        client.expect_xml(&reserved(ROOM, real, "none", None))?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}
