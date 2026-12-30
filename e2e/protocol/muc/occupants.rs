// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::workflow::available;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

use super::super::offline::inspect;
use super::nicknames::room_with_adapted_bob;
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, DISCO_INFO, FIRSTWITCH, FOREIGN_DELAY, MUC, MUC_USER, ROOM,
    SECONDWITCH, SERVICE, STANZAS, THIRDWITCH, alice, assert_departure, depart,
    enter_as_participant, enter_with_history, expect_delayed, expect_refusal, forged_delays,
    groupchat, item, join, open, presence, renamed_item, room_with_bob, stanza_error, statuses,
    subject, unavailable, unlock, user,
};

pub(super) const OLDHAG: &str = "room@conference.localhost/oldhag";
const VERSION: &str = "jabber:iq:version";

/// Receives a request that the room forwarded and returns the `id` the room gave it, which `expected` must use.
pub(super) fn forwarded(
    client: &mut Client,
    expected: impl Fn(&str) -> String,
) -> TestResult<String> {
    let request = client.receive()?;
    let id = request
        .attribute("id")
        .ok_or("forwarded request without an id")?
        .to_owned();
    assert!(
        id.len() == 32
            && id
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "{request:?}"
    );
    request.assert_xml(&expected(&id))?;
    Ok(id)
}

pub(super) fn with_show(from: &str, to: &str, show: &str, item: &str, codes: &[u16]) -> String {
    let codes = statuses(codes);
    format!(
        "<presence xmlns='{CLIENT}' from='{from}' to='{to}'><show>{show}</show><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
    )
}

/// Expects the 303 exchange of a participant that sent no presence data with its nick change.
pub(super) fn expect_rename(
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
    enter_with_history(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
        &[groupchat(THIRDWITCH, CAROL, "after-conflict")],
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

fn session_close_after_rejoining_in_one_write(
    first_join: &str,
    leave: &str,
    own_unavailable: bool,
) -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = if first_join == THIRDWITCH {
        room_with_bob(&suite)?
    } else {
        room_with_adapted_bob(&suite, first_join, THIRDWITCH)?
    };
    bob.send(&format!(
        "{leave}<presence to='{THIRDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    if own_unavailable {
        assert_departure(&bob.receive()?, BOB);
    }
    assert_departure(&bob.receive()?, THIRDWITCH);
    assert_departure(&alice.receive()?, THIRDWITCH);
    session_close_after_joining_ends_the_visit(alice, bob)
}

fn session_close_after_joining_ends_the_visit(mut alice: Client, mut bob: Client) -> TestResult {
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
        THIRDWITCH,
        &format!("<presence type='unavailable' to='{THIRDWITCH}'/>"),
        false,
    )
}

#[test]
fn session_close_after_going_unavailable_and_rejoining_in_one_write_ends_the_visit() -> TestResult {
    session_close_after_rejoining_in_one_write(THIRDWITCH, "<presence type='unavailable'/>", true)
}

#[test]
fn session_close_after_rejoining_in_one_write_with_the_adapted_nickname_ends_the_visit()
-> TestResult {
    let asked = format!("{ROOM}/\u{ff54}hirdwitch");
    session_close_after_rejoining_in_one_write(
        &asked,
        &format!("<presence type='unavailable' to='{asked}'/>"),
        false,
    )?;
    session_close_after_rejoining_in_one_write(&asked, "<presence type='unavailable'/>", true)
}

#[test]
fn session_close_after_a_refused_presence_and_a_join_in_one_write_ends_the_visit() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'/><presence to='{THIRDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110, 307, 333],
    ))?;
    session_close_after_joining_ends_the_visit(alice, bob)
}

#[test]
fn occupants_exchange_iq_requests_without_real_jids() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    let query = format!("<query xmlns='{VERSION}'/>");
    alice.send(&format!(
        "<iq type='get' to='{THIRDWITCH}' id='version1'>{query}</iq>"
    ))?;
    let id = forwarded(&mut bob, |id| {
        format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{FIRSTWITCH}' to='{BOB}'>{query}</iq>"
        )
    })?;
    let version = format!("<query xmlns='{VERSION}'><name>Lonewolf</name></query>");
    bob.send(&format!(
        "<iq type='result' to='{FIRSTWITCH}' id='{id}'>{version}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='version1' from='{THIRDWITCH}' to='{ALICE}'>{version}</iq>"
    ))?;

    let info = format!("<query xmlns='{DISCO_INFO}'/>");
    bob.send(&format!(
        "<iq type='get' to='{FIRSTWITCH}' id='info1'>{info}</iq>"
    ))?;
    let id = forwarded(&mut alice, |id| {
        format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{THIRDWITCH}' to='{ALICE}'>{info}</iq>"
        )
    })?;
    let features = format!(
        "<query xmlns='{DISCO_INFO}'><identity category='client' type='pc'/><feature var='{VERSION}'/></query>"
    );
    alice.send(&format!(
        "<iq type='result' to='{THIRDWITCH}' id='{id}'>{features}</iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='info1' from='{FIRSTWITCH}' to='{BOB}'>{features}</iq>"
    ))?;

    let ping = "<ping xmlns='urn:xmpp:ping'/>";
    alice.send(&format!(
        "<iq type='get' to='{THIRDWITCH}' id='ping1'>{ping}</iq>"
    ))?;
    let id = forwarded(&mut bob, |id| {
        format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{FIRSTWITCH}' to='{BOB}'>{ping}</iq>"
        )
    })?;
    bob.send(&format!(
        "<iq type='error' to='{FIRSTWITCH}' id='{id}'>{ping}<error type='cancel' by='{BOB}'><service-unavailable xmlns='{STANZAS}'/></error></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='error' id='ping1' from='{THIRDWITCH}' to='{ALICE}'>{ping}<error type='cancel'><service-unavailable xmlns='{STANZAS}'/></error></iq>"
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_vcard_request_is_answered_by_the_targets_server() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc', 'vcard'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    bob.send(
        "<iq type='set' id='publish'><vCard xmlns='vcard-temp'><FN>Third Witch</FN></vCard></iq>",
    )?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='publish' to='{BOB}'/>"
    ))?;

    alice.send(&format!(
        "<iq type='get' to='{THIRDWITCH}' id='card1'><vCard xmlns='vcard-temp'/></iq>"
    ))?;
    let reply = alice.receive()?;
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some("card1"), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(THIRDWITCH), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(ALICE), "{reply:?}");
    let name = reply
        .child("vcard-temp", "vCard")?
        .child("vcard-temp", "FN")?;
    assert_eq!(name.text, "Third Witch");

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn an_occupant_whose_session_ended_finds_no_room_message_at_the_next_login() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc', 'offline', 'test-offline-inspect'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    bob.close()?;
    assert_departure(&alice.receive()?, THIRDWITCH);
    say(&mut alice, "missed")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "missed"))?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    inspect(&mut bob, BOB, 0, 0, None)?;
    available(&mut bob, "bob@localhost", "phone")?;
    barrier(&mut bob)?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn presence_that_is_neither_a_join_nor_an_exit_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let join = format!("<x xmlns='{MUC}'/>");

    for occupant in [SECONDWITCH, THIRDWITCH] {
        for kind in ["probe", "subscribe"] {
            for payload in ["", &join] {
                carol.send(&format!(
                    "<presence type='{kind}' to='{occupant}'>{payload}</presence>"
                ))?;
            }
        }
        carol.send(&format!("<presence type='unavailable' to='{occupant}'/>"))?;
    }
    barrier(&mut carol)?;
    for kind in ["probe", "subscribe"] {
        bob.send(&format!("<presence type='{kind}' to='{THIRDWITCH}'/>"))?;
    }
    barrier(&mut bob)?;

    say(&mut alice, "unchanged")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "unchanged"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "unchanged"))?;
    barrier(&mut carol)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn languages_of_presence_history_and_subject_reach_later_joiners() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}' xml:lang='fr'><status>Bonjour</status><x xmlns='{MUC}'/></presence>"
    ))?;
    let bonjour = |to: &str, jid, codes: &[u16]| {
        format!(
            "<presence xmlns='{CLIENT}' xml:lang='fr' from='{THIRDWITCH}' to='{to}'><status>Bonjour</status><x xmlns='{MUC_USER}'>{}{}</x></presence>",
            item("none", "participant", jid),
            statuses(codes)
        )
    };
    let owner = item("owner", "moderator", None);
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &owner, &[]))?;
    bob.expect_xml(&bonjour(BOB, None, &[110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&bonjour(ALICE, Some(BOB), &[]))?;

    for (id, lang, payload) in [
        ("greeting", "de", "<body>Guten Tag</body>"),
        ("topic", "es", "<subject>Fuego y caldero</subject>"),
    ] {
        alice.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='{id}' xml:lang='{lang}'>{payload}</message>"
        ))?;
        for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
            client.expect_xml(&format!(
                "<message xmlns='{CLIENT}' type='groupchat' id='{id}' xml:lang='{lang}' from='{FIRSTWITCH}' to='{to}'>{payload}</message>"
            ))?;
        }
    }

    join(&mut carol, SECONDWITCH)?;
    let participant = |jid| item("none", "participant", jid);
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &owner, &[]))?;
    carol.expect_xml(&bonjour(CAROL, None, &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &participant(None), &[110]))?;
    expect_delayed(
        &mut carol,
        ROOM,
        &format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='greeting' xml:lang='de' from='{FIRSTWITCH}' to='{CAROL}'><body>Guten Tag</body></message>"
        ),
    )?;
    expect_delayed(
        &mut carol,
        ROOM,
        &format!(
            "<message xmlns='{CLIENT}' type='groupchat' xml:lang='es' from='{FIRSTWITCH}' to='{CAROL}'><subject>Fuego y caldero</subject></message>"
        ),
    )?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &participant(Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &participant(None), &[]))?;

    bob.send(&format!(
        "<presence type='unavailable' to='{THIRDWITCH}' xml:lang='fr'><status>Au revoir</status></presence>"
    ))?;
    for (client, to, jid, codes) in [
        (&mut bob, BOB, None, &[110][..]),
        (&mut alice, ALICE, Some(BOB), &[]),
        (&mut carol, CAROL, None, &[]),
    ] {
        client.expect_xml(&format!(
            "<presence xmlns='{CLIENT}' type='unavailable' xml:lang='fr' from='{THIRDWITCH}' to='{to}'><status>Au revoir</status><x xmlns='{MUC_USER}'>{}{}</x></presence>",
            item("none", "none", jid),
            statuses(codes)
        ))?;
    }

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn room_data_that_an_occupant_forges_in_a_presence_change_is_not_passed_on() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let participant = item("none", "participant", None);
    let forged = forged_delays(&["localhost", SERVICE]);

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><show>away</show>{forged}{FOREIGN_DELAY}<x xmlns='{MUC_USER}'><item affiliation='owner' role='moderator'/><status code='110'/></x></presence>"
    ))?;
    let away = |to: &str, jid, codes: &[u16]| {
        format!(
            "<presence xmlns='{CLIENT}' from='{THIRDWITCH}' to='{to}'><show>away</show>{FOREIGN_DELAY}<x xmlns='{MUC_USER}'>{}{}</x></presence>",
            item("none", "participant", jid),
            statuses(codes)
        )
    };
    alice.expect_xml(&away(ALICE, Some(BOB), &[]))?;
    bob.expect_xml(&away(BOB, None, &[110]))?;

    let mut carol = user(&suite, "carol", "tablet")?;
    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            away(CAROL, None, &[]),
        ],
    )?;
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

#[test]
fn the_id_of_a_leave_comes_back_to_the_leaver_alone() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let own = unavailable(THIRDWITCH, BOB, &item("none", "none", None), &[110]);
    let others = unavailable(THIRDWITCH, ALICE, &item("none", "none", Some(BOB)), &[]);
    let to_room = format!("to='{THIRDWITCH}'");

    for (to, id) in [
        (to_room.as_str(), "id='leave1'"),
        (&to_room, "id='&lt;a&gt; &amp; &quot;b&quot; &apos;c&apos;'"),
        ("", "id='offline'"),
    ] {
        bob.send(&format!("<presence type='unavailable' {to} {id}/>"))?;
        if to.is_empty() {
            assert_departure(&bob.receive()?, BOB);
        }
        bob.expect_xml(&own.replacen("<presence ", &format!("<presence {id} "), 1))?;
        alice.expect_xml(&others)?;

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
    }

    bob.send(&format!("<presence type='unavailable' {to_room}/>"))?;
    bob.expect_xml(&own)?;
    alice.expect_xml(&others)?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn an_occupant_sees_only_the_avatar_that_everyone_may_see() -> TestResult {
    const PHOTO: &str = "<PHOTO><TYPE>image/png</TYPE><BINVAL>iVBORw0KGgo=</BINVAL></PHOTO>";
    let suite = C2sSuite::with_extensions("'roster', 'disco', 'muc', 'pep', 'vcard'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    join(&mut alice, FIRSTWITCH)?;
    while alice.receive()?.name != "message" {}
    unlock(&mut alice, ALICE)?;
    join(&mut bob, THIRDWITCH)?;
    while bob.receive()?.name != "message" {}
    assert_eq!(alice.receive()?.attribute("from"), Some(THIRDWITCH));
    bob.send(&format!(
        "<iq type='set' id='publish'><vCard xmlns='vcard-temp'><FN>Third Witch</FN>{PHOTO}</vCard></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='publish' to='{BOB}'/>"
    ))?;

    for (access_model, photo) in [("open", PHOTO), ("presence", "")] {
        super::super::pep::configure(
            &mut bob,
            "urn:xmpp:avatar:metadata",
            &[("pubsub#access_model", access_model)],
        )?;
        alice.send(&format!(
            "<iq type='get' to='{THIRDWITCH}' id='card'><vCard xmlns='vcard-temp'/></iq>"
        ))?;
        alice.expect_xml(&format!(
            "<iq xmlns='{CLIENT}' type='result' id='card' from='{THIRDWITCH}' to='{ALICE}'><vCard xmlns='vcard-temp' xml:lang='' xml:space='default'><FN>Third Witch</FN>{photo}</vCard></iq>"
        ))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
