// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::config::{
    LANG, PROTECTED, PUBLICROOM, ROOMDESC, ROOMNAME, SECRET, WHOIS, field, notice_from,
    result_from, status_notice_from, submit_to,
};
use super::moderation::say;
use super::nicknames::{ask_reserved, reserved};
use super::{
    ALICE, BOB, CAROL, CLIENT, DISCO_INFO, DISCO_ITEMS, FIRSTWITCH, MUC_OWNER, MUC_USER, ROOM,
    SECONDWITCH, SERVICE, THIRDWITCH, alice, create, depart, enter_as_participant, expect_refusal,
    expect_room_info, groupchat, item, open, presence, room_with_bob, roominfo, roominfo_field,
    stanza_error, user,
};

const COVEN: &str = "coven@conference.localhost";
const COVEN_WITCH: &str = "coven@conference.localhost/firstwitch";
const HEATH: &str = "heath@conference.localhost";
const HEATH_WITCH: &str = "heath@conference.localhost/secondwitch";
const ALTERNATE: &str = "coven@chat.shakespeare.lit";
const REASON: &str = "Macbeth doth come.";
const TRAFFIC: &str = "http://jabber.org/protocol/muc#traffic";

fn list_rooms(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{SERVICE}' id='{id}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))
}

fn room_list(to: &str, id: &str, items: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{SERVICE}' to='{to}'><query xmlns='{DISCO_ITEMS}'>{items}</query></iq>"
    )
}

fn destroy_request(room: &str, id: &str, destroy: &str) -> String {
    format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{MUC_OWNER}'>{destroy}</query></iq>"
    )
}

fn destroyed(from: &str, to: &str, jid: Option<&str>, destroy: &str) -> String {
    format!(
        "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}{destroy}<status code='110'/></x></presence>",
        item("none", "none", jid)
    )
}

#[test]
fn public_rooms_are_listed_with_their_names_and_hidden_ones_are_not() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    list_rooms(&mut bob, "empty")?;
    bob.expect_xml(&room_list(BOB, "empty", ""))?;

    open(&mut alice, ALICE, FIRSTWITCH)?;
    create(&mut bob, BOB, HEATH_WITCH)?;
    carol.send(&format!(
        "<iq type='get' to='{HEATH}' id='locked-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    expect_refusal(
        &mut carol,
        &format!(
            "<iq xmlns='{CLIENT}' type='error' id='locked-items' from='{HEATH}' to='{CAROL}'>{}</iq>",
            stanza_error("cancel", "item-not-found")
        ),
    )?;
    create(&mut carol, CAROL, COVEN_WITCH)?;
    submit_to(
        &mut carol,
        COVEN,
        "coven-config",
        &[field(ROOMNAME, &["A Dark Cave"]), field(PUBLICROOM, &["1"])],
    )?;
    carol.expect_xml(&result_from(COVEN, CAROL, "coven-config"))?;
    carol.expect_xml(&notice_from(COVEN, CAROL))?;
    list_rooms(&mut bob, "one-public")?;
    bob.expect_xml(&room_list(
        BOB,
        "one-public",
        &format!("<item jid='{COVEN}' name='A Dark Cave'/>"),
    ))?;

    submit_to(
        &mut alice,
        ROOM,
        "room-public",
        &[field(PUBLICROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "room-public"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    list_rooms(&mut bob, "two-public")?;
    bob.expect_xml(&room_list(
        BOB,
        "two-public",
        &format!("<item jid='{COVEN}' name='A Dark Cave'/><item jid='{ROOM}'/>"),
    ))?;

    bob.send(&format!(
        "<iq type='get' to='{COVEN}' id='coven-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='coven-items' from='{COVEN}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;

    submit_to(
        &mut alice,
        ROOM,
        "room-hidden",
        &[field(PUBLICROOM, &["0"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "room-hidden"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    list_rooms(&mut alice, "hidden-again")?;
    alice.expect_xml(&room_list(
        ALICE,
        "hidden-again",
        &format!("<item jid='{COVEN}' name='A Dark Cave'/>"),
    ))?;

    depart(&mut carol, COVEN_WITCH, &mut [])?;
    list_rooms(&mut alice, "after-last-leave")?;
    alice.expect_xml(&room_list(ALICE, "after-last-leave", ""))?;

    depart(&mut bob, HEATH_WITCH, &mut [])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn room_info_reports_configured_features_and_roominfo() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    bob.send(&format!(
        "<iq type='get' to='{ROOM}' id='locked-info'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<iq xmlns='{CLIENT}' type='error' id='locked-info' from='{ROOM}' to='{BOB}'>{}</iq>",
            stanza_error("cancel", "item-not-found")
        ),
    )?;

    submit_to(&mut alice, ROOM, "instant", &[])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "instant"))?;
    bob.send(&format!(
        "<iq type='get' to='{ROOM}' id='hidden-info'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    expect_room_info(&mut bob, "hidden-info", BOB)?;

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='subject1'><subject>Fire Burn and Cauldron Bubble!</subject></message>"
    ))?;
    alice.receive()?;
    submit_to(
        &mut alice,
        ROOM,
        "configure",
        &[
            field(ROOMNAME, &["A Dark Cave"]),
            field(ROOMDESC, &["The place for all good witches!"]),
            field(LANG, &["en"]),
            field(PUBLICROOM, &["1"]),
            field("muc#roomconfig_changesubject", &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
            field(WHOIS, &["anyone"]),
        ],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "configure"))?;
    alice.expect_xml(&status_notice_from(ROOM, ALICE, &[172, 104]))?;
    bob.send(&format!(
        "<iq type='get' to='{ROOM}' id='ik3vs715'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let features: String = [
        "http://jabber.org/protocol/muc",
        "http://jabber.org/protocol/muc#register",
        "http://jabber.org/protocol/muc#self-ping-optimization",
        "http://jabber.org/protocol/muc#stable_id",
        "http://jabber.org/protocol/rsm",
        "jabber:iq:register",
        "muc_public",
        "muc_temporary",
        "muc_passwordprotected",
        "muc_nonanonymous",
        "muc_open",
        "muc_unmoderated",
    ]
    .iter()
    .map(|feature| format!("<feature var='{feature}'/>"))
    .collect();
    let fields = [
        roominfo_field(
            "muc#roominfo_description",
            None,
            "Description",
            "The place for all good witches!",
        ),
        roominfo_field("muc#roominfo_lang", None, "Language of discussion", "en"),
        roominfo_field(
            "muc#roominfo_subjectmod",
            Some("boolean"),
            "Subject can be modified",
            "1",
        ),
        roominfo_field("muc#roominfo_occupants", None, "Number of occupants", "1"),
    ]
    .concat();
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='ik3vs715' from='{ROOM}' to='{BOB}'><query xmlns='{DISCO_INFO}'><identity category='conference' name='A Dark Cave' type='text'/>{features}{}</query></iq>",
        roominfo(&fields)
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_destroys_a_room_and_every_occupant_is_told() -> TestResult {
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

    alice.send(&destroy_request(
        ROOM,
        "begone",
        &format!(
            "<destroy jid='{ALTERNATE}'><password>cauldronburn</password><reason>{REASON}</reason></destroy>"
        ),
    ))?;
    let destroy = format!("<destroy jid='{ALTERNATE}'><reason>{REASON}</reason></destroy>");
    alice.expect_xml(&destroyed(FIRSTWITCH, ALICE, Some(ALICE), &destroy))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "begone"))?;
    bob.expect_xml(&destroyed(THIRDWITCH, BOB, None, &destroy))?;
    carol.expect_xml(&destroyed(SECONDWITCH, CAROL, None, &destroy))?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after'><body>Hail!</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='after' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("cancel", "item-not-found")
        ),
    )?;
    create(&mut carol, CAROL, SECONDWITCH)?;

    depart(&mut carol, SECONDWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn non_owner_cannot_destroy_a_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut carol, CAROL, HEATH_WITCH)?;

    for (room, id, error) in [
        (ROOM, "open", stanza_error("auth", "forbidden")),
        (HEATH, "locked", stanza_error("cancel", "item-not-found")),
        (COVEN, "absent", stanza_error("cancel", "item-not-found")),
    ] {
        bob.send(&destroy_request(
            room,
            id,
            &format!("<destroy><reason>{REASON}</reason></destroy>"),
        ))?;
        expect_refusal(
            &mut bob,
            &format!(
                "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{room}' to='{BOB}'>{error}</iq>"
            ),
        )?;
    }

    depart(&mut carol, HEATH_WITCH, &mut [])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn room_discovery_nodes_are_answered_by_name() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        for (id, namespace, node, condition) in [
            ("allow1", DISCO_INFO, TRAFFIC, "feature-not-implemented"),
            ("other1", DISCO_INFO, "x", "item-not-found"),
            ("items1", DISCO_ITEMS, TRAFFIC, "item-not-found"),
        ] {
            client.send(&format!(
                "<iq type='get' to='{ROOM}' id='{id}'><query xmlns='{namespace}' node='{node}'/></iq>"
            ))?;
            expect_refusal(
                client,
                &format!(
                    "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{real}'>{}</iq>",
                    stanza_error("cancel", condition)
                ),
            )?;
        }
        ask_reserved(client, ROOM, "nick1")?;
        client.expect_xml(&reserved(ROOM, real, "nick1", None))?;
    }

    say(&mut alice, "unchanged")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "unchanged"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "unchanged"))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}
