// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, depart,
    enter_with_history, expect_delayed, expect_refusal, groupchat, item, presence, room_with_bob,
    stanza_error, stored_subject, user,
};

const TEXT: &str = "Fire Burn and Cauldron Bubble!";

fn change_subject(client: &mut Client, id: &str, subject: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'>{subject}</message>"
    ))
}

fn reflected(from: &str, to: &str, id: &str, payload: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='{id}' from='{from}' to='{to}'>{payload}</message>"
    )
}

fn carol_joins(
    suite: &C2sSuite,
    alice: &mut Client,
    bob: &mut Client,
    expect_history_and_subject: impl FnOnce(&mut Client) -> TestResult,
) -> TestResult<Client> {
    let mut carol = user(suite, "carol", "tablet")?;
    carol.send(&format!(
        "<presence to='{SECONDWITCH}'><x xmlns='http://jabber.org/protocol/muc'/></presence>"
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
    expect_history_and_subject(&mut carol)?;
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
    Ok(carol)
}

fn leave_all(mut alice: Client, mut bob: Client, mut carol: Client) -> TestResult {
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn subject_change_is_reflected_and_sent_to_later_joiners() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let subject = format!("<subject>{TEXT}</subject>");

    change_subject(&mut alice, "lh2bs617", &subject)?;
    alice.expect_xml(&reflected(FIRSTWITCH, ALICE, "lh2bs617", &subject))?;
    bob.expect_xml(&reflected(FIRSTWITCH, BOB, "lh2bs617", &subject))?;

    let mut carol = carol_joins(&suite, &mut alice, &mut bob, |carol| {
        expect_delayed(carol, ROOM, &stored_subject(FIRSTWITCH, CAROL, &subject))
    })?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='live'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "live"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "live"))?;
    carol.expect_xml(&groupchat(FIRSTWITCH, CAROL, "live"))?;

    leave_all(alice, bob, carol)
}

#[test]
fn participant_cannot_change_the_subject() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    change_subject(&mut bob, "lh2bs617", &format!("<subject>{TEXT}</subject>"))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='lh2bs617' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("auth", "forbidden")
        ),
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-subject'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-subject"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-subject"))?;

    let mut carol = user(&suite, "carol", "tablet")?;
    enter_with_history(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
        &[groupchat(FIRSTWITCH, CAROL, "after-subject")],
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

    leave_all(alice, bob, carol)
}

#[test]
fn subject_with_a_body_is_reflected_as_a_message() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let payload = format!("<subject>{TEXT}</subject><body>{BODY}</body>");

    change_subject(&mut bob, "with-body", &payload)?;
    alice.expect_xml(&reflected(THIRDWITCH, ALICE, "with-body", &payload))?;
    bob.expect_xml(&reflected(THIRDWITCH, BOB, "with-body", &payload))?;

    let carol = carol_joins(&suite, &mut alice, &mut bob, |carol| {
        expect_delayed(
            carol,
            ROOM,
            &reflected(THIRDWITCH, CAROL, "with-body", &payload),
        )?;
        carol.expect_xml(&super::subject(ROOM, CAROL))
    })?;
    leave_all(alice, bob, carol)
}

#[test]
fn cleared_subject_is_sent_empty_with_a_delay() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let subject = format!("<subject>{TEXT}</subject>");
    change_subject(&mut alice, "set", &subject)?;
    alice.expect_xml(&reflected(FIRSTWITCH, ALICE, "set", &subject))?;
    bob.expect_xml(&reflected(FIRSTWITCH, BOB, "set", &subject))?;

    change_subject(&mut alice, "clear", "<subject/>")?;
    alice.expect_xml(&reflected(FIRSTWITCH, ALICE, "clear", "<subject/>"))?;
    bob.expect_xml(&reflected(FIRSTWITCH, BOB, "clear", "<subject/>"))?;

    let carol = carol_joins(&suite, &mut alice, &mut bob, |carol| {
        expect_delayed(
            carol,
            ROOM,
            &stored_subject(FIRSTWITCH, CAROL, "<subject/>"),
        )
    })?;
    leave_all(alice, bob, carol)
}

#[test]
fn subject_over_the_size_limit_is_a_policy_violation() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let fits = format!("<subject>{}</subject>", "x".repeat(1_900));
    let oversized = format!("<subject>{}</subject>", "x".repeat(2_048));

    change_subject(&mut alice, "fits", &fits)?;
    alice.expect_xml(&reflected(FIRSTWITCH, ALICE, "fits", &fits))?;
    bob.expect_xml(&reflected(FIRSTWITCH, BOB, "fits", &fits))?;

    change_subject(&mut alice, "oversized", &oversized)?;
    expect_refusal(
        &mut alice,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='oversized' from='{ROOM}' to='{ALICE}'>{}</message>",
            stanza_error("modify", "policy-violation")
        ),
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-subject'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-subject"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-subject"))?;

    let carol = carol_joins(&suite, &mut alice, &mut bob, |carol| {
        expect_delayed(carol, ROOM, &groupchat(FIRSTWITCH, CAROL, "after-subject"))?;
        expect_delayed(carol, ROOM, &stored_subject(FIRSTWITCH, CAROL, &fits))
    })?;
    leave_all(alice, bob, carol)
}

#[test]
fn subject_with_a_thread_is_reflected_as_a_message() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let payload = format!(
        "<subject>{TEXT}</subject><thread>e0ffe42b28561960c6b12b944a092794b9683a38</thread>"
    );

    change_subject(&mut bob, "with-thread", &payload)?;
    alice.expect_xml(&reflected(THIRDWITCH, ALICE, "with-thread", &payload))?;
    bob.expect_xml(&reflected(THIRDWITCH, BOB, "with-thread", &payload))?;

    let carol = carol_joins(&suite, &mut alice, &mut bob, |carol| {
        carol.expect_xml(&super::subject(ROOM, CAROL))
    })?;
    leave_all(alice, bob, carol)
}
