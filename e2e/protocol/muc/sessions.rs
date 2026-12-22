// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::config::result_from;
use super::moderation::{
    REASON, changed, decide_voice, expect_item_refusal, iq_refusal, item_refusal, leave_all,
    list_roles, listed, message_refusal, role, role_because, role_list, room_with_bob_and_carol,
    say, set_roles,
};
use super::occupants::forwarded;
use super::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, MUC, MUC_USER, ROOM, SECONDWITCH, THIRDWITCH, depart,
    enter_as_participant, enter_with_history, expect_refusal, groupchat, item, presence,
    presence_refusal, refused_join, renamed_item, room_with_bob, stanza_error, subject,
    unavailable, user,
};

const BOB_DESK: &str = "bob@localhost/desk";
const WIND: &str = "I'll give thee a wind.";
const VERSION: &str = "jabber:iq:version";

fn participant(jid: Option<&str>) -> String {
    item("none", "participant", jid)
}

fn ranked(from: &str, to: &str, show: &str, priority: i8, item: &str, codes: &[u16]) -> String {
    let codes = super::statuses(codes);
    format!(
        "<presence xmlns='{CLIENT}' from='{from}' to='{to}'><show>{show}</show><priority>{priority}</priority><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
    )
}

/// Lets the first of `clients`, the room's owner, speak and expects the message at each of them next.
fn everyone_hears(clients: &mut [(&mut Client, &str)], id: &str) -> TestResult {
    say(&mut *clients[0].0, id)?;
    for (client, to) in clients.iter_mut() {
        client.expect_xml(&groupchat(FIRSTWITCH, to, id))?;
    }
    Ok(())
}

/// Opens the room with alice and lets bob's phone, then bob's desk, enter as the occupant `thirdwitch`.
fn room_with_bob_twice(suite: &C2sSuite) -> TestResult<(Client, Client, Client)> {
    let (alice, mut phone) = room_with_bob(suite)?;
    let mut desk = suite.connect("bob", PASSWORD, "desk")?;
    enter_as_participant(
        &mut desk,
        BOB_DESK,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB_DESK,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;
    Ok((alice, phone, desk))
}

fn close_all(clients: impl IntoIterator<Item = Client>) -> TestResult {
    for mut client in clients {
        client.close()?;
    }
    Ok(())
}

#[test]
fn a_second_session_of_the_user_shares_the_nickname_and_leaves_alone() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(
        &mut carol,
        &presence_refusal(
            "taken",
            THIRDWITCH,
            CAROL,
            &stanza_error("cancel", "conflict"),
        ),
    )?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "joined",
    )?;

    desk.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        THIRDWITCH,
        BOB_DESK,
        &item("none", "none", None),
        &[110],
    ))?;
    everyone_hears(&mut [(&mut alice, ALICE), (&mut phone, BOB)], "left")?;

    phone.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    phone.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk, carol])
}

#[test]
fn the_session_with_the_highest_priority_shows_the_shared_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone) = room_with_bob(&suite)?;
    let mut desk = suite.connect("bob", PASSWORD, "desk")?;

    desk.send(&format!(
        "<presence to='{THIRDWITCH}'><show>away</show><priority>5</priority><x xmlns='{MUC}'/></presence>"
    ))?;
    desk.expect_xml(&presence(
        FIRSTWITCH,
        BOB_DESK,
        &item("owner", "moderator", None),
        &[],
    ))?;
    desk.expect_xml(&ranked(
        THIRDWITCH,
        BOB_DESK,
        "away",
        5,
        &participant(None),
        &[110],
    ))?;
    desk.expect_xml(&subject(ROOM, BOB_DESK))?;
    alice.expect_xml(&ranked(
        THIRDWITCH,
        ALICE,
        "away",
        5,
        &participant(Some(BOB_DESK)),
        &[],
    ))?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;

    phone.send(&format!(
        "<presence to='{THIRDWITCH}'><show>chat</show><priority>5</priority></presence>"
    ))?;
    phone.expect_xml(&ranked(
        THIRDWITCH,
        BOB,
        "chat",
        5,
        &participant(None),
        &[110],
    ))?;
    desk.expect_xml(&ranked(
        THIRDWITCH,
        BOB_DESK,
        "away",
        5,
        &participant(None),
        &[110],
    ))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "tied",
    )?;

    let mut carol = user(&suite, "carol", "tablet")?;
    enter_with_history(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            ranked(THIRDWITCH, CAROL, "away", 5, &participant(None), &[]),
        ],
        &[groupchat(FIRSTWITCH, CAROL, "tied")],
    )?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &participant(Some(CAROL)),
        &[],
    ))?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&presence(SECONDWITCH, to, &participant(None), &[]))?;
    }
    list_roles(&mut alice, "participants", "participant", None)?;
    alice.expect_xml(&role_list(
        "participants",
        ALICE,
        &[
            listed("none", CAROL, "secondwitch", "participant"),
            listed("none", BOB_DESK, "thirdwitch", "participant"),
        ]
        .concat(),
    ))?;
    depart(
        &mut carol,
        SECONDWITCH,
        &mut [&mut alice, &mut phone, &mut desk],
    )?;

    desk.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        THIRDWITCH,
        BOB_DESK,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&ranked(
        THIRDWITCH,
        ALICE,
        "chat",
        5,
        &participant(Some(BOB)),
        &[],
    ))?;
    phone.expect_xml(&ranked(
        THIRDWITCH,
        BOB,
        "chat",
        5,
        &participant(None),
        &[110],
    ))?;

    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk, carol])
}

#[test]
fn a_session_that_changes_its_nickname_leaves_its_other_sessions_and_can_join_them_again()
-> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;

    desk.send(&format!("<presence to='{SECONDWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        THIRDWITCH,
        BOB_DESK,
        &renamed_item("none", "participant", None, "secondwitch"),
        &[303, 110],
    ))?;
    desk.expect_xml(&presence(SECONDWITCH, BOB_DESK, &participant(None), &[110]))?;
    desk.expect_xml(&presence(THIRDWITCH, BOB_DESK, &participant(None), &[]))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &participant(Some(BOB_DESK)),
        &[],
    ))?;
    phone.expect_xml(&presence(SECONDWITCH, BOB, &participant(None), &[]))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "split",
    )?;

    desk.send(&format!("<presence to='{THIRDWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        THIRDWITCH,
        BOB_DESK,
        &item("none", "none", None),
        &[],
    ))?;
    desk.expect_xml(&unavailable(
        SECONDWITCH,
        BOB_DESK,
        &renamed_item("none", "participant", None, "thirdwitch"),
        &[303, 110],
    ))?;
    desk.expect_xml(&presence(THIRDWITCH, BOB_DESK, &participant(None), &[110]))?;
    alice.expect_xml(&unavailable(
        SECONDWITCH,
        ALICE,
        &item("none", "none", Some(BOB_DESK)),
        &[],
    ))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &participant(Some(BOB)), &[]))?;
    phone.expect_xml(&unavailable(
        SECONDWITCH,
        BOB,
        &item("none", "none", None),
        &[],
    ))?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "merged",
    )?;

    phone.send(&format!("<presence to='{SECONDWITCH}'/>"))?;
    phone.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &renamed_item("none", "participant", None, "secondwitch"),
        &[303, 110],
    ))?;
    phone.expect_xml(&presence(SECONDWITCH, BOB, &participant(None), &[110]))?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[]))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &participant(Some(BOB)), &[]))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &participant(Some(BOB_DESK)),
        &[],
    ))?;
    desk.expect_xml(&presence(SECONDWITCH, BOB_DESK, &participant(None), &[]))?;
    desk.expect_xml(&presence(THIRDWITCH, BOB_DESK, &participant(None), &[110]))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "moved",
    )?;

    depart(&mut phone, SECONDWITCH, &mut [&mut alice, &mut desk])?;
    depart(&mut desk, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk])
}

#[test]
fn a_session_moving_between_two_shared_nicknames_is_seen_only_by_their_sessions() -> TestResult {
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;
    let mut tablet = suite.connect("bob", PASSWORD, "tablet")?;
    enter_as_participant(
        &mut tablet,
        BOB_TABLET,
        SECONDWITCH,
        &[
            presence(
                FIRSTWITCH,
                BOB_TABLET,
                &item("owner", "moderator", None),
                &[],
            ),
            presence(THIRDWITCH, BOB_TABLET, &participant(None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &participant(Some(BOB_TABLET)),
        &[],
    ))?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&presence(SECONDWITCH, to, &participant(None), &[]))?;
    }

    desk.send(&format!("<presence to='{SECONDWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        SECONDWITCH,
        BOB_DESK,
        &item("none", "none", None),
        &[],
    ))?;
    desk.expect_xml(&unavailable(
        THIRDWITCH,
        BOB_DESK,
        &renamed_item("none", "participant", None, "secondwitch"),
        &[303, 110],
    ))?;
    desk.expect_xml(&presence(SECONDWITCH, BOB_DESK, &participant(None), &[110]))?;
    desk.expect_xml(&presence(THIRDWITCH, BOB_DESK, &participant(None), &[]))?;
    tablet.expect_xml(&presence(
        SECONDWITCH,
        BOB_TABLET,
        &participant(None),
        &[110],
    ))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
            (&mut tablet, BOB_TABLET),
        ],
        "moved",
    )?;

    depart(&mut desk, SECONDWITCH, &mut [])?;
    depart(&mut tablet, SECONDWITCH, &mut [&mut alice, &mut phone])?;
    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk, tablet])
}

#[test]
fn session_close_after_joining_another_session_leaving_and_rejoining_in_one_write_ends_the_visit()
-> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone) = room_with_bob(&suite)?;
    let mut desk = suite.connect("bob", PASSWORD, "desk")?;
    let owner = presence(FIRSTWITCH, BOB_DESK, &item("owner", "moderator", None), &[]);
    let own = presence(THIRDWITCH, BOB_DESK, &participant(None), &[110]);
    let left = |jid| item("none", "none", jid);
    enter_as_participant(
        &mut desk,
        BOB_DESK,
        SECONDWITCH,
        &[
            owner.clone(),
            presence(THIRDWITCH, BOB_DESK, &participant(None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &participant(Some(BOB_DESK)),
        &[],
    ))?;
    phone.expect_xml(&presence(SECONDWITCH, BOB, &participant(None), &[]))?;

    desk.send(&format!(
        "<presence to='{THIRDWITCH}'/>\
         <presence to='{THIRDWITCH}' type='unavailable'/>\
         <presence to='{THIRDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    desk.expect_xml(&unavailable(THIRDWITCH, BOB_DESK, &left(None), &[]))?;
    desk.expect_xml(&unavailable(
        SECONDWITCH,
        BOB_DESK,
        &renamed_item("none", "participant", None, "thirdwitch"),
        &[303, 110],
    ))?;
    desk.expect_xml(&own)?;
    desk.expect_xml(&unavailable(THIRDWITCH, BOB_DESK, &left(None), &[110]))?;
    desk.expect_xml(&owner)?;
    desk.expect_xml(&own)?;
    desk.expect_xml(&subject(ROOM, BOB_DESK))?;
    alice.expect_xml(&unavailable(SECONDWITCH, ALICE, &left(Some(BOB_DESK)), &[]))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &participant(Some(BOB)), &[]))?;
    phone.expect_xml(&unavailable(SECONDWITCH, BOB, &left(None), &[]))?;
    for _ in 0..2 {
        phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;
    }

    phone.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    phone.expect_xml(&unavailable(THIRDWITCH, BOB, &left(None), &[110]))?;
    desk.expect_xml(&own)?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &participant(Some(BOB_DESK)),
        &[],
    ))?;

    desk.send("</stream:stream>")?;
    desk.drain()?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &left(Some(BOB_DESK)), &[]))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone])
}

#[test]
fn every_session_of_an_occupant_gets_its_messages() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;

    desk.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='from-desk'><body>{}</body></message>",
        super::BODY
    ))?;
    for (client, to) in [
        (&mut alice, ALICE),
        (&mut phone, BOB),
        (&mut desk, BOB_DESK),
    ] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "from-desk"))?;
    }

    alice.send(&format!(
        "<message type='chat' to='{THIRDWITCH}' id='hgn27af1'><body>{WIND}</body></message>"
    ))?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='chat' id='hgn27af1' from='{FIRSTWITCH}' to='{to}'><body>{WIND}</body><x xmlns='{MUC_USER}'/></message>"
        ))?;
    }
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "after-private",
    )?;

    depart(&mut desk, THIRDWITCH, &mut [])?;
    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk])
}

#[test]
fn a_request_to_a_shared_nickname_goes_to_its_shown_session() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;
    let query = format!("<query xmlns='{VERSION}'/>");
    let version = format!("<query xmlns='{VERSION}'><name>Lonewolf</name></query>");
    let raised = |to: &str, jid, codes: &[u16]| {
        format!(
            "<presence xmlns='{CLIENT}' from='{THIRDWITCH}' to='{to}'><priority>1</priority><x xmlns='{MUC_USER}'>{}{}</x></presence>",
            participant(jid),
            super::statuses(codes)
        )
    };

    desk.send(&format!(
        "<presence to='{THIRDWITCH}'><priority>1</priority></presence>"
    ))?;
    alice.expect_xml(&raised(ALICE, Some(BOB_DESK), &[]))?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;
    desk.expect_xml(&raised(BOB_DESK, None, &[110]))?;

    for (client, from, real) in [
        (&mut alice, FIRSTWITCH, ALICE),
        (&mut phone, THIRDWITCH, BOB),
    ] {
        client.send(&format!(
            "<iq type='get' to='{THIRDWITCH}' id='version1'>{query}</iq>"
        ))?;
        let id = forwarded(&mut desk, |id| {
            format!(
                "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{from}' to='{BOB_DESK}'>{query}</iq>"
            )
        })?;
        desk.send(&format!(
            "<iq type='result' to='{from}' id='{id}'>{version}</iq>"
        ))?;
        client.expect_xml(&format!(
            "<iq xmlns='{CLIENT}' type='result' id='version1' from='{THIRDWITCH}' to='{real}'>{version}</iq>"
        ))?;
    }
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "answered",
    )?;

    depart(&mut phone, THIRDWITCH, &mut [])?;
    depart(&mut desk, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk])
}

#[test]
fn the_room_answers_a_session_that_pings_its_own_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;
    let ping = |id: &str| {
        format!("<iq type='get' to='{THIRDWITCH}' id='{id}'><ping xmlns='urn:xmpp:ping'/></iq>")
    };
    let answer = |id: &str, to: &str| {
        format!("<iq xmlns='{CLIENT}' type='result' id='{id}' from='{THIRDWITCH}' to='{to}'/>")
    };

    desk.send(&ping("self1"))?;
    desk.expect_xml(&answer("self1", BOB_DESK))?;
    phone.send(&ping("self2"))?;
    phone.expect_xml(&answer("self2", BOB))?;
    everyone_hears(
        &mut [
            (&mut alice, ALICE),
            (&mut phone, BOB),
            (&mut desk, BOB_DESK),
        ],
        "pinged",
    )?;

    depart(&mut desk, THIRDWITCH, &mut [])?;
    desk.send(&ping("self3"))?;
    expect_refusal(
        &mut desk,
        &format!(
            "<iq xmlns='{CLIENT}' type='error' id='self3' from='{THIRDWITCH}' to='{BOB_DESK}'>{}</iq>",
            stanza_error("cancel", "not-acceptable")
        ),
    )?;

    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk])
}

#[test]
fn a_role_change_and_a_kick_reach_every_session_of_an_occupant() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut desk) = room_with_bob_twice(&suite)?;
    let by_firstwitch =
        |role: &str, jid, reason| changed("none", role, jid, Some("firstwitch"), reason);

    set_roles(&mut alice, "silence1", &role("thirdwitch", "visitor"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "silence1"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("visitor", Some(BOB), None),
        &[],
    ))?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &by_firstwitch("visitor", None, None),
            &[110],
        ))?;
    }

    set_roles(
        &mut alice,
        "kick1",
        &role_because("thirdwitch", "none", REASON),
    )?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&unavailable(
            THIRDWITCH,
            to,
            &by_firstwitch("none", None, Some(REASON)),
            &[110, 307],
        ))?;
    }
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("none", Some(BOB), Some(REASON)),
        &[307],
    ))?;
    everyone_hears(&mut [(&mut alice, ALICE)], "kicked")?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    close_all([alice, phone, desk])
}

#[test]
fn a_session_takes_no_moderator_role_from_its_users_other_nickname() -> TestResult {
    const BOBBY: &str = "room@conference.localhost/bobby";
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut desk = suite.connect("bob", PASSWORD, "desk")?;
    let mut tablet = suite.connect("bob", PASSWORD, "tablet")?;
    enter_as_participant(
        &mut desk,
        BOB_DESK,
        BOBBY,
        &[
            presence(FIRSTWITCH, BOB_DESK, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, BOB_DESK, &participant(None), &[]),
            presence(SECONDWITCH, BOB_DESK, &participant(None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(BOBBY, ALICE, &participant(Some(BOB_DESK)), &[]))?;
    for (client, to) in [(&mut phone, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&presence(BOBBY, to, &participant(None), &[]))?;
    }

    set_roles(&mut alice, "mod1", &role("bobby", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    let promoted = |jid| changed("none", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(BOBBY, ALICE, &promoted(Some(BOB_DESK)), &[]))?;
    desk.expect_xml(&presence(
        BOBBY,
        BOB_DESK,
        &promoted(Some(BOB_DESK)),
        &[110],
    ))?;
    for (client, to) in [(&mut phone, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&presence(BOBBY, to, &promoted(None), &[]))?;
    }

    let kick = role("secondwitch", "none");
    let silence = role("secondwitch", "visitor");
    for (client, real) in [(&mut phone, BOB), (&mut tablet, BOB_TABLET)] {
        for (id, item) in [("kick1", &kick), ("voice1", &silence)] {
            set_roles(client, id, item)?;
            expect_item_refusal(client, &item_refusal(id, real, item, "auth", "forbidden"))?;
        }
        list_roles(client, "list1", "participant", None)?;
        expect_refusal(client, &iq_refusal("list1", real, "auth", "forbidden"))?;
        decide_voice(
            client,
            ROOM,
            "allow1",
            ["participant", CAROL, "secondwitch", "true"],
        )?;
        expect_refusal(
            client,
            &message_refusal("allow1", real, "auth", "forbidden"),
        )?;
    }

    list_roles(&mut desk, "list2", "moderator", None)?;
    desk.expect_xml(&role_list(
        "list2",
        BOB_DESK,
        &[
            listed("none", BOB_DESK, "bobby", "moderator"),
            listed("owner", ALICE, "firstwitch", "moderator"),
        ]
        .concat(),
    ))?;

    depart(&mut desk, BOBBY, &mut [&mut alice, &mut phone, &mut carol])?;
    tablet.close()?;
    desk.close()?;
    leave_all(alice, phone, carol)
}
