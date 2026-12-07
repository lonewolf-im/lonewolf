// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, MUC, MUC_USER, ROOM, SECONDWITCH, THIRDWITCH,
    alice, assert_departure, depart, enter_as_participant, expect_refusal, groupchat, item, open,
    presence, renamed_item, stanza_error, statuses, subject, unavailable, user,
};

const OLDHAG: &str = "room@conference.localhost/oldhag";

fn room_with_bob(suite: &C2sSuite) -> TestResult<(Client, Client)> {
    let mut alice = alice(suite)?;
    let mut bob = user(suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    Ok((alice, bob))
}

fn with_show(from: &str, to: &str, show: &str, item: &str, codes: &[u16]) -> String {
    let codes = statuses(codes);
    format!(
        "<presence xmlns='{CLIENT}' from='{from}' to='{to}'><show>{show}</show><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
    )
}

/// Expects the 303 exchange of a participant that sent no presence data with its nick change.
fn expect_rename(
    client: &mut Client,
    [from, into]: [&str; 2],
    to: &str,
    jid: Option<&str>,
    own: bool,
) -> TestResult {
    let (unavailable_codes, available_codes): (&[u16], &[u16]) = if own {
        (&[303, 110], &[110])
    } else {
        (&[303], &[])
    };
    let nick = into.rsplit_once('/').map_or(into, |(_, nick)| nick);
    client.expect_xml(&unavailable(
        from,
        to,
        &renamed_item("none", "participant", jid, nick),
        unavailable_codes,
    ))?;
    client.expect_xml(&presence(
        into,
        to,
        &item("none", "participant", jid),
        available_codes,
    ))
}

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{BODY}</body></message>"
    ))
}

#[test]
fn availability_change_reaches_every_occupant() -> TestResult {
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

    bob.send(&format!(
        "<presence to='{THIRDWITCH}' id='kr7v143h'><show>xa</show><status>gone where the goblins go</status></presence>"
    ))?;
    let goblins = |to: &str, item: &str, codes: &[u16]| {
        let codes = statuses(codes);
        format!(
            "<presence xmlns='{CLIENT}' from='{THIRDWITCH}' to='{to}'><show>xa</show><status>gone where the goblins go</status><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
        )
    };
    alice.expect_xml(&goblins(
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    bob.expect_xml(&goblins(BOB, &item("none", "participant", None), &[110]))?;
    carol.expect_xml(&goblins(CAROL, &item("none", "participant", None), &[]))?;

    alice.send(&format!(
        "<presence to='{FIRSTWITCH}'><show>dnd</show></presence>"
    ))?;
    alice.expect_xml(&with_show(
        FIRSTWITCH,
        ALICE,
        "dnd",
        &item("owner", "moderator", Some(ALICE)),
        &[110],
    ))?;
    bob.expect_xml(&with_show(
        FIRSTWITCH,
        BOB,
        "dnd",
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&with_show(
        FIRSTWITCH,
        CAROL,
        "dnd",
        &item("owner", "moderator", None),
        &[],
    ))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn nickname_change_exchanges_303_and_new_presence() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    bob.send(&format!("<presence to='{OLDHAG}' id='ifd1c35'/>"))?;
    expect_rename(&mut bob, [THIRDWITCH, OLDHAG], BOB, None, true)?;
    expect_rename(&mut alice, [THIRDWITCH, OLDHAG], ALICE, Some(BOB), false)?;

    say(&mut bob, "after-change")?;
    bob.expect_xml(&groupchat(OLDHAG, BOB, "after-change"))?;
    alice.expect_xml(&groupchat(OLDHAG, ALICE, "after-change"))?;

    depart(&mut bob, OLDHAG, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn nickname_change_to_a_taken_nickname_is_a_conflict() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    bob.send(&format!(
        "<presence to='{FIRSTWITCH}' id='ifd1c35'><show>xa</show></presence>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<presence xmlns='{CLIENT}' type='error' id='ifd1c35' from='{FIRSTWITCH}' to='{BOB}'>{}</presence>",
            stanza_error("cancel", "conflict")
        ),
    )?;

    say(&mut bob, "after-conflict")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "after-conflict"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "after-conflict"))?;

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

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn rejoin_with_a_new_presence_updates_the_other_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><show>away</show><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&with_show(
        THIRDWITCH,
        BOB,
        "away",
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&with_show(
        THIRDWITCH,
        ALICE,
        "away",
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn join_under_another_nickname_changes_it_and_resends_the_room_state() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    bob.send(&format!(
        "<presence to='{OLDHAG}' id='ifd1c35'><x xmlns='{MUC}'/></presence>"
    ))?;
    expect_rename(&mut bob, [THIRDWITCH, OLDHAG], BOB, None, true)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        OLDHAG,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    expect_rename(&mut alice, [THIRDWITCH, OLDHAG], ALICE, Some(BOB), false)?;

    depart(&mut bob, OLDHAG, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn session_close_after_a_nickname_change_sends_one_unavailable_for_the_new_nickname() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    bob.send(&format!("<presence to='{OLDHAG}'/>"))?;
    expect_rename(&mut bob, [THIRDWITCH, OLDHAG], BOB, None, true)?;
    expect_rename(&mut alice, [THIRDWITCH, OLDHAG], ALICE, Some(BOB), false)?;

    bob.send("</stream:stream>")?;
    bob.drain()?;
    alice.expect_xml(&unavailable(
        OLDHAG,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    say(&mut alice, "after-close")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-close"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn session_close_after_a_nickname_change_and_back_in_one_write_ends_the_visit() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    bob.send(&format!(
        "<presence to='{OLDHAG}'/><presence to='{THIRDWITCH}'/>"
    ))?;
    expect_rename(&mut bob, [THIRDWITCH, OLDHAG], BOB, None, true)?;
    expect_rename(&mut bob, [OLDHAG, THIRDWITCH], BOB, None, true)?;
    expect_rename(&mut alice, [THIRDWITCH, OLDHAG], ALICE, Some(BOB), false)?;
    expect_rename(&mut alice, [OLDHAG, THIRDWITCH], ALICE, Some(BOB), false)?;

    bob.send("</stream:stream>")?;
    bob.drain()?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    say(&mut alice, "after-close")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-close"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

fn session_close_after_rejoining_in_one_write(leave: &str, own_unavailable: bool) -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    bob.send(&format!(
        "{leave}<presence to='{THIRDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    if own_unavailable {
        assert_departure(&bob.receive()?, BOB);
    }
    assert_departure(&bob.receive()?, THIRDWITCH);
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    assert_departure(&alice.receive()?, THIRDWITCH);
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send("</stream:stream>")?;
    bob.drain()?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    say(&mut alice, "after-close")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-close"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn session_close_after_a_leave_and_rejoin_in_one_write_ends_the_visit() -> TestResult {
    session_close_after_rejoining_in_one_write(
        &format!("<presence type='unavailable' to='{THIRDWITCH}'/>"),
        false,
    )
}

#[test]
fn session_close_after_going_unavailable_and_rejoining_in_one_write_ends_the_visit() -> TestResult {
    session_close_after_rejoining_in_one_write("<presence type='unavailable'/>", true)
}
