// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::config::{MODERATEDROOM, field, notice_from, result_from, submit_to};
use super::occupants::with_show;
use super::persistence::features;
use super::{
    ALICE, BOB, BODY, CLIENT, FIRSTWITCH, ROOM, THIRDWITCH, alice, create, depart, expect_refusal,
    groupchat, item, join, presence, stanza_error, subject, user,
};

fn configure(alice: &mut Client, id: &str, fields: &[String]) -> TestResult {
    submit_to(alice, ROOM, id, fields)?;
    alice.expect_xml(&result_from(ROOM, ALICE, id))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))
}

fn enter_as_visitor(alice: &mut Client, bob: &mut Client) -> TestResult {
    join(bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "visitor", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "visitor", Some(BOB)),
        &[],
    ))
}

fn forbidden(id: &str, to: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'>{}</message>",
        stanza_error("auth", "forbidden")
    )
}

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{BODY}</body></message>"
    ))
}

fn assert_features(client: &mut Client, present: &str, absent: &str) -> TestResult {
    let features = features(client)?;
    assert!(features.iter().any(|var| var == present), "{features:?}");
    assert!(!features.iter().any(|var| var == absent), "{features:?}");
    Ok(())
}

#[test]
fn visitor_cannot_speak_in_a_moderated_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(
        &mut alice,
        "create2",
        &[
            field(MODERATEDROOM, &["1"]),
            field("muc#roomconfig_changesubject", &["1"]),
        ],
    )?;
    enter_as_visitor(&mut alice, &mut bob)?;

    say(&mut bob, "hysf1v37")?;
    expect_refusal(&mut bob, &forbidden("hysf1v37", BOB))?;
    say(&mut alice, "after-message")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-message"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-message"))?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='lh2bs617'><subject>Fire Burn and Cauldron Bubble!</subject></message>"
    ))?;
    expect_refusal(&mut bob, &forbidden("lh2bs617", BOB))?;
    say(&mut alice, "after-subject")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-subject"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-subject"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn moderation_is_advertised_and_announced() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(&mut alice, "moderate", &[field(MODERATEDROOM, &["1"])])?;
    assert_features(&mut bob, "muc_moderated", "muc_unmoderated")?;
    enter_as_visitor(&mut alice, &mut bob)?;

    configure(&mut alice, "unmoderate", &[field(MODERATEDROOM, &["0"])])?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    assert_features(&mut bob, "muc_unmoderated", "muc_moderated")?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><show>away</show></presence>"
    ))?;
    bob.expect_xml(&with_show(
        THIRDWITCH,
        BOB,
        "away",
        &item("none", "visitor", None),
        &[110],
    ))?;
    alice.expect_xml(&with_show(
        THIRDWITCH,
        ALICE,
        "away",
        &item("none", "visitor", Some(BOB)),
        &[],
    ))?;
    say(&mut bob, "heard")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "heard"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "heard"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
