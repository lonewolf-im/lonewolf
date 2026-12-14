// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use crate::support::federation::workflow::available;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::super::offline::receive_stored;
use super::affiliations::registration_required;
use super::config::{MEMBERSONLY, PROTECTED, SECRET, field, notice_from, result_from, submit_to};
use super::{
    ALICE, CAROL, CLIENT, FIRSTWITCH, MUC, MUC_USER, ROOM, SECONDWITCH, alice, assert_refusal,
    create, depart, item, open, presence, stanza_error, subject, user,
};

const DAVE: &str = "dave@localhost/cave";
const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
const REASON: &str = "Hey Hecate, this is the place for all good witches!";
const THREAD: &str = "e0ffe42b28561960c6b12b944a092794b9683a38";
const OFFLINE: &str = "urn:lonewolf:test:offline";

pub(super) fn invite_in(client: &mut Client, room: &str, id: &str, invites: &str) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{MUC_USER}'>{invites}</x></message>"
    ))
}

pub(super) fn decline_in(
    client: &mut Client,
    room: &str,
    id: &str,
    inviter: &str,
    reason: &str,
) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{MUC_USER}'><decline to='{inviter}'><reason>{reason}</reason></decline></x></message>"
    ))
}

/// A message from `room` to a bare JID with the given `muc#user` content.
pub(super) fn from_room(room: &str, to: &str, id: &str, content: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' from='{room}' to='{to}' id='{id}'><x xmlns='{MUC_USER}'>{content}</x></message>"
    )
}

fn join_with_password(client: &mut Client, occupant: &str, id: &str, password: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}' id='{id}'><x xmlns='{MUC}'><password>{password}</password></x></presence>"
    ))
}

#[test]
fn an_invitee_enters_a_protected_members_only_room_that_refuses_others() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    available(&mut dave, "dave@localhost", "cave")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "create2",
        &[
            field(MEMBERSONLY, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;

    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &format!("<invite to='dave@localhost/cave'><reason>{REASON}</reason></invite>"),
    )?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv1",
        &format!(
            "<invite from='alice@localhost'><reason>{REASON}</reason></invite><password>cauldronburn</password>"
        ),
    ))?;

    join_with_password(&mut dave, FOURTHWITCH, "enter1", "cauldronburn")?;
    dave.expect_xml(&presence(
        FIRSTWITCH,
        DAVE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    dave.expect_xml(&presence(
        FOURTHWITCH,
        DAVE,
        &item("member", "participant", None),
        &[110],
    ))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(
        FOURTHWITCH,
        ALICE,
        &item("member", "participant", Some(DAVE)),
        &[],
    ))?;

    join_with_password(&mut carol, SECONDWITCH, "stranger1", "cauldronburn")?;
    assert_refusal(
        carol.receive()?,
        &registration_required("stranger1", SECONDWITCH, CAROL),
    )?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    dave.close()?;
    alice.close()
}

#[test]
fn one_request_invites_two_users_and_a_decline_reaches_the_inviter_once() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    available(&mut alice, "alice@localhost", "desk")?;
    available(&mut dave, "dave@localhost", "cave")?;
    available(&mut carol, "carol@localhost", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    let both = "This coven needs both dave and carol.";
    let invite = |to: &str| {
        format!("<invite to='{to}'><reason>{both}</reason><continue thread='{THREAD}'/></invite>")
    };
    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &(invite("dave@localhost") + &invite("carol@localhost/tablet")),
    )?;
    let received = format!(
        "<invite from='alice@localhost'><reason>{both}</reason><continue thread='{THREAD}'/></invite>"
    );
    dave.expect_xml(&from_room(ROOM, "dave@localhost", "inv1", &received))?;
    carol.expect_xml(&from_room(ROOM, "carol@localhost", "inv1", &received))?;

    let busy = "Sorry, too busy right now.";
    decline_in(&mut dave, ROOM, "dec1", "alice@localhost", busy)?;
    alice.expect_xml(&from_room(
        ROOM,
        "alice@localhost",
        "dec1",
        &format!("<decline from='dave@localhost'><reason>{busy}</reason></decline>"),
    ))?;
    decline_in(&mut dave, ROOM, "dec2", "alice@localhost", busy)?;
    assert_refusal(
        dave.receive()?,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='dec2' from='{ROOM}' to='{DAVE}'>{}</message>",
            stanza_error("cancel", "item-not-found")
        ),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    dave.close()?;
    alice.close()
}

fn await_stored(client: &mut Client, count: &str) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        client.send(&format!(
            "<iq type='get' id='inspect'><query xmlns='{OFFLINE}'/></iq>"
        ))?;
        let reply = client.receive()?;
        reply.assert_name(CLIENT, "iq");
        let stored = reply
            .child(OFFLINE, "query")?
            .attribute("count")
            .ok_or("missing backlog count")?;
        if stored == count {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("the offline backlog never held {count} messages").into());
        }
    }
}

#[test]
fn an_offline_invitee_receives_the_invitation_on_its_next_login() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc', 'offline', 'test-offline-inspect'")?;
    suite.create_account("dave", PASSWORD)?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    invite_in(&mut alice, ROOM, "inv1", "<invite to='dave@localhost'/>")?;

    let mut dave = suite.connect("dave", PASSWORD, "cave")?;
    await_stored(&mut dave, "1")?;
    available(&mut dave, "dave@localhost", "cave")?;
    receive_stored(
        &mut dave,
        &from_room(
            ROOM,
            "dave@localhost",
            "inv1",
            "<invite from='alice@localhost'/>",
        ),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    alice.close()
}
