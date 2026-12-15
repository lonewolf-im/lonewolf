// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::occupants::forwarded;
use super::{
    ALICE, BOB, BODY, CLIENT, FIRSTWITCH, ROOM, THIRDWITCH, alice, depart, enter_with_history,
    expect_refusal, groupchat, item, open, presence, room_with_bob, stanza_error, unavailable,
    user,
};

const VERSION: &str = "<query xmlns='jabber:iq:version'/>";

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{BODY}</body></message>"
    ))
}

fn bounce(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='error' to='{FIRSTWITCH}' id='{id}'>{}</message>",
        stanza_error("cancel", "service-unavailable")
    ))
}

#[test]
fn occupant_whose_client_answers_with_a_delivery_error_is_removed_and_joins_again() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    say(&mut alice, "unheard")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "unheard"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "unheard"))?;
    bounce(&mut bob, "unheard")?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110, 333],
    ))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[333],
    ))?;
    suite.wait_for_metric("lonewolf_muc_departures_total{reason=\"error_reply\"} 1")?;

    enter_with_history(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
        &[groupchat(FIRSTWITCH, BOB, "unheard")],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_whose_client_answers_replayed_history_with_a_delivery_error_stays() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    say(&mut alice, "earlier")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "earlier"))?;
    enter_with_history(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
        &[groupchat(FIRSTWITCH, BOB, "earlier")],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bounce(&mut bob, "earlier")?;

    say(&mut bob, "still-here")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "still-here"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_whose_client_refuses_a_request_with_service_unavailable_stays() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    alice.send(&format!(
        "<iq type='get' to='{THIRDWITCH}' id='version1'>{VERSION}</iq>"
    ))?;
    let id = forwarded(&mut bob, |id| {
        format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{FIRSTWITCH}' to='{BOB}'>{VERSION}</iq>"
        )
    })?;
    let refusal = stanza_error("cancel", "service-unavailable");
    bob.send(&format!(
        "<iq type='error' to='{FIRSTWITCH}' id='{id}'>{refusal}</iq>"
    ))?;
    expect_refusal(
        &mut alice,
        &format!(
            "<iq xmlns='{CLIENT}' type='error' id='version1' from='{THIRDWITCH}' to='{ALICE}'>{refusal}</iq>"
        ),
    )?;

    say(&mut bob, "still-here")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "still-here"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
