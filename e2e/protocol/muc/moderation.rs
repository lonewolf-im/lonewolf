// SPDX-License-Identifier: Apache-2.0

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, TestResult};

use super::affiliations::{affiliate, grant};
use super::config::{
    MODERATEDROOM, WHOIS, field, notice_from, result_from, status_notice_from, submit_to,
};
use super::occupants::{OLDHAG, with_show};
use super::paging::{count_only, page_set};
use super::persistence::features;
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, DATA, FIRSTWITCH, ROOM, RSM, SECONDWITCH, STANZAS, THIRDWITCH,
    alice, create, depart, enter_as_participant, expect_refusal, groupchat, item, join, open,
    presence, renamed_item, room_with_bob, stanza_error, subject, unavailable, user,
};

pub(super) const ADMIN: &str = "http://jabber.org/protocol/muc#admin";
pub(super) const REASON: &str = "Avaunt, you cullion!";
const WORTHY: &str = "A worthy fellow.";
const UNWORTHY: &str = "Not so worthy after all!";

pub(super) fn configure(alice: &mut Client, id: &str, fields: &[String]) -> TestResult {
    submit_to(alice, ROOM, id, fields)?;
    alice.expect_xml(&result_from(ROOM, ALICE, id))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))
}

pub(super) fn enter_as_visitor(alice: &mut Client, bob: &mut Client) -> TestResult {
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

pub(super) fn say(client: &mut Client, id: &str) -> TestResult {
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

pub(super) fn set_roles(client: &mut Client, id: &str, items: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'>{items}</query></iq>"
    ))
}

pub(super) fn role(nick: &str, role: &str) -> String {
    format!("<item nick='{nick}' role='{role}'/>")
}

pub(super) fn role_because(nick: &str, role: &str, reason: &str) -> String {
    format!("<item nick='{nick}' role='{role}'><reason>{reason}</reason></item>")
}

/// The `muc#user` item of an occupant whose role a moderator changed.
pub(super) fn changed(
    affiliation: &str,
    role: &str,
    jid: Option<&str>,
    actor: Option<&str>,
    reason: Option<&str>,
) -> String {
    let plain = item(affiliation, role, jid);
    if actor.is_none() && reason.is_none() {
        return plain;
    }
    let actor = actor
        .map(|nick| format!("<actor nick='{nick}'/>"))
        .unwrap_or_default();
    let reason = reason
        .map(|text| format!("<reason>{text}</reason>"))
        .unwrap_or_default();
    plain.replacen("/>", &format!(">{actor}{reason}</item>"), 1)
}

fn by_firstwitch(role: &str, jid: Option<&str>, reason: Option<&str>) -> String {
    changed("none", role, jid, Some("firstwitch"), reason)
}

pub(super) fn item_refusal(
    id: &str,
    to: &str,
    refused: &str,
    error_type: &str,
    condition: &str,
) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'><query xmlns='{ADMIN}'>{refused}</query>{}</iq>",
        stanza_error(error_type, condition)
    )
}

/// Compares an error that names the refused item, without the optional error text.
pub(super) fn expect_item_refusal(client: &mut Client, expected: &str) -> TestResult {
    let mut stanza = client.receive()?;
    for child in &mut stanza.children {
        if child.name == "error" {
            child
                .children
                .retain(|condition| !(condition.namespace == STANZAS && condition.name == "text"));
        }
    }
    stanza.assert_xml(expected)
}

pub(super) fn iq_refusal(id: &str, to: &str, error_type: &str, condition: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'>{}</iq>",
        stanza_error(error_type, condition)
    )
}

fn carol_joins(carol: &mut Client, alice: &mut Client, bob: &mut Client) -> TestResult {
    enter_as_participant(
        carol,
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
    ))
}

/// Carol joins a moderated room where bob is a visitor.
fn carol_enters_as_visitor(carol: &mut Client, alice: &mut Client, bob: &mut Client) -> TestResult {
    join(carol, SECONDWITCH)?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "visitor", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "visitor", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "visitor", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "visitor", None),
        &[],
    ))
}

pub(super) fn room_with_bob_and_carol(suite: &C2sSuite) -> TestResult<(Client, Client, Client)> {
    let (mut alice, mut bob) = room_with_bob(suite)?;
    let mut carol = user(suite, "carol", "tablet")?;
    carol_joins(&mut carol, &mut alice, &mut bob)?;
    Ok((alice, bob, carol))
}

pub(super) fn leave_all(mut alice: Client, mut bob: Client, mut carol: Client) -> TestResult {
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn moderator_kicks_an_occupant_who_can_rejoin() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    set_roles(
        &mut alice,
        "kick1",
        &role_because("thirdwitch", "none", REASON),
    )?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &by_firstwitch("none", None, Some(REASON)),
        &[110, 307],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("none", Some(BOB), Some(REASON)),
        &[307],
    ))?;
    carol.expect_xml(&unavailable(
        THIRDWITCH,
        CAROL,
        &by_firstwitch("none", None, Some(REASON)),
        &[307],
    ))?;

    say(&mut bob, "after-kick")?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='after-kick' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("modify", "not-acceptable")
        ),
    )?;

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[
            presence(FIRSTWITCH, BOB, &item("owner", "moderator", None), &[]),
            presence(SECONDWITCH, BOB, &item("none", "participant", None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    leave_all(alice, bob, carol)
}

#[test]
fn moderator_grants_and_revokes_voice() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(&mut alice, "create2", &[field(MODERATEDROOM, &["1"])])?;
    enter_as_visitor(&mut alice, &mut bob)?;

    set_roles(
        &mut alice,
        "voice1",
        &role_because("thirdwitch", "participant", WORTHY),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice1"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("participant", Some(BOB), Some(WORTHY)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch("participant", None, Some(WORTHY)),
        &[110],
    ))?;
    say(&mut bob, "heard")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "heard"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "heard"))?;

    set_roles(&mut alice, "voice2", &role("thirdwitch", "visitor"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice2"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("visitor", Some(BOB), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch("visitor", None, None),
        &[110],
    ))?;
    say(&mut bob, "silenced")?;
    expect_refusal(&mut bob, &forbidden("silenced", BOB))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_assigns_and_removes_a_moderator() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(&mut alice, "create2", &[field(MODERATEDROOM, &["1"])])?;
    enter_as_visitor(&mut alice, &mut bob)?;
    carol_enters_as_visitor(&mut carol, &mut alice, &mut bob)?;

    set_roles(&mut alice, "mod1", &role("thirdwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("moderator", Some(BOB), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch("moderator", Some(BOB), None),
        &[110],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &by_firstwitch("moderator", None, None),
        &[],
    ))?;

    let by_thirdwitch = |role, jid| changed("none", role, jid, Some("thirdwitch"), None);
    for (id, role) in [("voice1", "participant"), ("voice2", "visitor")] {
        set_roles(&mut bob, id, &self::role("secondwitch", role))?;
        bob.expect_xml(&result_from(ROOM, BOB, id))?;
        alice.expect_xml(&presence(
            SECONDWITCH,
            ALICE,
            &by_thirdwitch(role, Some(CAROL)),
            &[],
        ))?;
        bob.expect_xml(&presence(
            SECONDWITCH,
            BOB,
            &by_thirdwitch(role, Some(CAROL)),
            &[],
        ))?;
        carol.expect_xml(&presence(
            SECONDWITCH,
            CAROL,
            &by_thirdwitch(role, None),
            &[110],
        ))?;
    }

    for (id, item, error_type, condition) in [
        ("owner", role("firstwitch", "none"), "cancel", "not-allowed"),
        (
            "grant",
            role("secondwitch", "moderator"),
            "auth",
            "forbidden",
        ),
        ("itself", role("thirdwitch", "none"), "auth", "forbidden"),
    ] {
        set_roles(&mut bob, id, &item)?;
        expect_item_refusal(
            &mut bob,
            &item_refusal(id, BOB, &item, error_type, condition),
        )?;
    }

    set_roles(&mut alice, "mod2", &role("secondwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod2"))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &by_firstwitch("moderator", Some(CAROL), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &by_firstwitch("moderator", Some(CAROL), None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &by_firstwitch("moderator", Some(CAROL), None),
        &[110],
    ))?;
    for (id, item) in [
        ("demote", role("secondwitch", "participant")),
        ("kick-moderator", role("secondwitch", "none")),
    ] {
        set_roles(&mut bob, id, &item)?;
        expect_item_refusal(&mut bob, &item_refusal(id, BOB, &item, "auth", "forbidden"))?;
    }

    set_roles(&mut alice, "mod3", &role("secondwitch", "visitor"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod3"))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &by_firstwitch("visitor", Some(CAROL), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &by_firstwitch("visitor", Some(CAROL), None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &by_firstwitch("visitor", None, None),
        &[110],
    ))?;
    set_roles(&mut bob, "kick1", &role("secondwitch", "none"))?;
    carol.expect_xml(&unavailable(
        SECONDWITCH,
        CAROL,
        &changed("none", "none", None, Some("thirdwitch"), None),
        &[110, 307],
    ))?;
    bob.expect_xml(&result_from(ROOM, BOB, "kick1"))?;
    alice.expect_xml(&unavailable(
        SECONDWITCH,
        ALICE,
        &changed("none", "none", Some(CAROL), Some("thirdwitch"), None),
        &[307],
    ))?;
    bob.expect_xml(&unavailable(
        SECONDWITCH,
        BOB,
        &changed("none", "none", Some(CAROL), Some("thirdwitch"), None),
        &[307],
    ))?;

    set_roles(&mut alice, "mod4", &role("thirdwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod4"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("participant", Some(BOB), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch("participant", None, None),
        &[110],
    ))?;
    let kick = role("firstwitch", "none");
    set_roles(&mut bob, "kick2", &kick)?;
    expect_item_refusal(
        &mut bob,
        &item_refusal("kick2", BOB, &kick, "auth", "forbidden"),
    )?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_outside_the_room_changes_moderators_only() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    depart(&mut alice, FIRSTWITCH, &mut [&mut bob, &mut carol])?;

    for (id, item) in [
        ("kick1", role("thirdwitch", "none")),
        ("voice1", role("thirdwitch", "visitor")),
    ] {
        set_roles(&mut alice, id, &item)?;
        expect_item_refusal(
            &mut alice,
            &item_refusal(id, ALICE, &item, "auth", "forbidden"),
        )?;
    }

    set_roles(&mut alice, "mod1", &role("thirdwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "moderator", Some(BOB)),
        &[110],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "moderator", None),
        &[],
    ))?;

    set_roles(&mut alice, "mod2", &role("thirdwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod2"))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn role_of_an_owner_never_changes() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    set_roles(&mut alice, "mod1", &role("thirdwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("moderator", Some(BOB), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch("moderator", Some(BOB), None),
        &[110],
    ))?;

    for (requester, to) in [(&mut bob, BOB), (&mut alice, ALICE)] {
        for role in ["visitor", "participant", "none"] {
            let item = self::role("firstwitch", role);
            set_roles(requester, role, &item)?;
            expect_item_refusal(
                requester,
                &item_refusal(role, to, &item, "cancel", "not-allowed"),
            )?;
        }
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn several_roles_change_in_one_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    set_roles(&mut alice, "voice1", &role("secondwitch", "visitor"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice1"))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &by_firstwitch("visitor", Some(CAROL), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &by_firstwitch("visitor", None, None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &by_firstwitch("visitor", None, None),
        &[110],
    ))?;

    set_roles(
        &mut alice,
        "voice4",
        &[
            role("thirdwitch", "visitor"),
            role_because("secondwitch", "participant", WORTHY),
        ]
        .concat(),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice4"))?;
    let silenced = |jid| by_firstwitch("visitor", jid, None);
    let voiced = |jid| by_firstwitch("participant", jid, Some(WORTHY));
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &silenced(Some(BOB)), &[]))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &voiced(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &silenced(None), &[110]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &voiced(None), &[]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &silenced(None), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &voiced(None), &[110]))?;
    leave_all(alice, bob, carol)
}

#[test]
fn role_set_with_a_refused_item_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let refused = role("firstwitch", "visitor");
    set_roles(
        &mut alice,
        "voice4",
        &[role("thirdwitch", "visitor"), refused.clone()].concat(),
    )?;
    expect_item_refusal(
        &mut alice,
        &item_refusal("voice4", ALICE, &refused, "cancel", "not-allowed"),
    )?;

    say(&mut bob, "still-heard")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "still-heard"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "still-heard"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn malformed_role_requests_are_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    let both = "<item nick='thirdwitch' role='none' affiliation='none'/>";
    let too_many: String = (0..65)
        .map(|index| role(&format!("witch{index}"), "visitor"))
        .collect();
    let too_long = role_because("thirdwitch", "none", &"r".repeat(257));
    for (id, items, error_type, condition) in [
        ("both", both, "modify", "bad-request"),
        ("too-many", too_many.as_str(), "modify", "not-acceptable"),
        ("too-long", too_long.as_str(), "modify", "not-acceptable"),
    ] {
        set_roles(&mut alice, id, items)?;
        expect_refusal(&mut alice, &iq_refusal(id, ALICE, error_type, condition))?;
    }
    set_roles(
        &mut alice,
        "mixed",
        &format!(
            "{}<item affiliation='member' jid='{CAROL}'/>",
            role("thirdwitch", "none")
        ),
    )?;
    expect_refusal(
        &mut alice,
        &iq_refusal("mixed", ALICE, "modify", "bad-request"),
    )?;

    let unknown = role("oldhag", "none");
    set_roles(&mut alice, "unknown", &unknown)?;
    expect_item_refusal(
        &mut alice,
        &item_refusal("unknown", ALICE, &unknown, "cancel", "item-not-found"),
    )?;
    let kick = role("thirdwitch", "none");
    set_roles(&mut carol, "outsider", &kick)?;
    expect_item_refusal(
        &mut carol,
        &item_refusal("outsider", CAROL, &kick, "auth", "forbidden"),
    )?;

    say(&mut bob, "unchanged")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "unchanged"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "unchanged"))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn new_moderator_sees_real_addresses_from_then_on() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let carol_seen_by_bob =
        |bob: &mut Client, carol: &mut Client, alice: &mut Client, bob_role: &str, jid| {
            enter_as_participant(
                carol,
                CAROL,
                SECONDWITCH,
                &[
                    presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
                    presence(THIRDWITCH, CAROL, &item("none", bob_role, None), &[]),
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
                &item("none", "participant", jid),
                &[],
            ))
        };
    let regrade = |alice: &mut Client, bob: &mut Client, id: &str, role: &str| -> TestResult {
        set_roles(alice, id, &self::role("thirdwitch", role))?;
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        let jid = (role == "moderator").then_some(BOB);
        alice.expect_xml(&presence(
            THIRDWITCH,
            ALICE,
            &by_firstwitch(role, Some(BOB), None),
            &[],
        ))?;
        bob.expect_xml(&presence(
            THIRDWITCH,
            BOB,
            &by_firstwitch(role, jid, None),
            &[110],
        ))
    };

    regrade(&mut alice, &mut bob, "mod1", "moderator")?;
    carol_seen_by_bob(&mut bob, &mut carol, &mut alice, "moderator", Some(CAROL))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;

    regrade(&mut alice, &mut bob, "mod2", "participant")?;
    carol_seen_by_bob(&mut bob, &mut carol, &mut alice, "participant", None)?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;

    regrade(&mut alice, &mut bob, "mod3", "moderator")?;
    for (id, whois, code) in [("anyone", "anyone", 172), ("moderators", "moderators", 173)] {
        submit_to(&mut alice, ROOM, id, &[field(WHOIS, &[whois])])?;
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        alice.expect_xml(&status_notice_from(ROOM, ALICE, &[code]))?;
        bob.expect_xml(&status_notice_from(ROOM, BOB, &[code]))?;
    }
    carol_seen_by_bob(&mut bob, &mut carol, &mut alice, "moderator", Some(CAROL))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

pub(super) fn list_roles(
    client: &mut Client,
    id: &str,
    role: &str,
    set: Option<&str>,
) -> TestResult {
    let set = set.map_or_else(String::new, |set| format!("<set xmlns='{RSM}'>{set}</set>"));
    client.send(&format!(
        "<iq type='get' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'><item role='{role}'/>{set}</query></iq>"
    ))
}

pub(super) fn role_list(id: &str, to: &str, content: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{ROOM}' to='{to}'><query xmlns='{ADMIN}'>{content}</query></iq>"
    )
}

pub(super) fn listed(affiliation: &str, jid: &str, nick: &str, role: &str) -> String {
    format!("<item affiliation='{affiliation}' jid='{jid}' nick='{nick}' role='{role}'/>")
}

struct Guest {
    client: Client,
    real: String,
    nick: String,
    occupant: String,
}

fn assert_joined(stanza: &Element, occupant: &str) {
    stanza.assert_name(CLIENT, "presence");
    assert_eq!(stanza.attribute("type"), None, "{stanza:?}");
    assert_eq!(stanza.attribute("from"), Some(occupant), "{stanza:?}");
}

/// Lets a new account join the room under each of `nicks` in turn. Each joiner reads the room state up to the
/// subject, and everyone already in the room reads the joiner's presence.
fn join_guests(
    suite: &C2sSuite,
    nicks: &[&str],
    present: &mut [&mut Client],
) -> TestResult<Vec<Guest>> {
    let mut guests: Vec<Guest> = Vec::with_capacity(nicks.len());
    for (index, nick) in nicks.iter().enumerate() {
        let name = format!("guest{index}");
        let mut client = user(suite, &name, "inn")?;
        let occupant = format!("{ROOM}/{nick}");
        join(&mut client, &occupant)?;
        while client.receive()?.name != "message" {}
        for other in present.iter_mut() {
            assert_joined(&other.receive()?, &occupant);
        }
        for guest in &mut guests {
            assert_joined(&guest.client.receive()?, &occupant);
        }
        guests.push(Guest {
            client,
            real: format!("{name}@localhost/inn"),
            nick: (*nick).to_owned(),
            occupant,
        });
    }
    Ok(guests)
}

fn leave_guests(mut guests: Vec<Guest>, present: &mut [&mut Client]) -> TestResult {
    while let Some(mut leaver) = guests.pop() {
        let mut remaining: Vec<&mut Client> =
            present.iter_mut().map(|client| &mut **client).collect();
        remaining.extend(guests.iter_mut().map(|guest| &mut guest.client));
        depart(&mut leaver.client, &leaver.occupant, &mut remaining)?;
        leaver.client.close()?;
    }
    Ok(())
}

fn in_nick_order(guests: &[Guest]) -> Vec<&Guest> {
    let mut sorted: Vec<&Guest> = guests.iter().collect();
    sorted.sort_unstable_by(|a, b| a.nick.cmp(&b.nick));
    sorted
}

fn participants(guests: &[&Guest]) -> String {
    guests
        .iter()
        .map(|guest| listed("none", &guest.real, &guest.nick, "participant"))
        .collect()
}

#[test]
fn moderator_reads_the_role_lists() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let voiced = [
        listed("none", CAROL, "secondwitch", "participant"),
        listed("none", BOB, "thirdwitch", "participant"),
    ]
    .concat();
    let moderators = listed("owner", ALICE, "firstwitch", "moderator");
    for (id, role, content) in [
        ("voice3", "participant", voiced.as_str()),
        ("mod3", "moderator", moderators.as_str()),
        ("visitors", "visitor", ""),
    ] {
        list_roles(&mut alice, id, role, None)?;
        alice.expect_xml(&role_list(id, ALICE, content))?;
    }

    for (client, to) in [(&mut bob, BOB), (&mut dave, "dave@localhost/cave")] {
        list_roles(client, "voice3", "participant", None)?;
        expect_refusal(client, &iq_refusal("voice3", to, "auth", "forbidden"))?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [&mut bob, &mut carol])?;
    list_roles(&mut alice, "outside", "participant", None)?;
    alice.expect_xml(&role_list("outside", ALICE, &voiced))?;
    list_roles(&mut alice, "no-moderators", "moderator", None)?;
    alice.expect_xml(&role_list("no-moderators", ALICE, ""))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn role_list_requests_with_a_bad_shape_are_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    for (id, items, error_type, condition) in [
        ("role-none", "<item role='none'/>", "modify", "bad-request"),
        ("no-item", "", "modify", "bad-request"),
        (
            "two-items",
            "<item role='participant'/><item role='visitor'/>",
            "modify",
            "bad-request",
        ),
        (
            "both",
            "<item role='participant' affiliation='none'/>",
            "modify",
            "bad-request",
        ),
        (
            "affiliation-none",
            "<item affiliation='none'/>",
            "modify",
            "bad-request",
        ),
    ] {
        alice.send(&format!(
            "<iq type='get' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'>{items}</query></iq>"
        ))?;
        expect_refusal(&mut alice, &iq_refusal(id, ALICE, error_type, condition))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn role_list_is_paged_forward_backward_by_position_and_to_the_last_page() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let guests = join_guests(
        &suite,
        &["rosencrantz", "Polo", "Guildenstern", "horatio", "Hamlet"],
        &mut [&mut alice],
    )?;
    let sorted = in_nick_order(&guests);
    let nick = |index: usize| sorted[index].nick.as_str();
    assert_eq!(
        (0..5).map(nick).collect::<Vec<_>>(),
        ["Guildenstern", "Hamlet", "Polo", "horatio", "rosencrantz"]
    );

    for (id, set, shown, reply_set) in [
        (
            "first",
            "<max>2</max>",
            0..2,
            page_set(nick(0), 0, nick(1), 5),
        ),
        (
            "next",
            "<max>2</max><after>Hamlet</after>",
            2..4,
            page_set(nick(2), 2, nick(3), 5),
        ),
        (
            "one-left",
            "<max>2</max><after>horatio</after>",
            4..5,
            page_set(nick(4), 4, nick(4), 5),
        ),
        (
            "past-last",
            "<after>rosencrantz</after>",
            5..5,
            count_only(5),
        ),
        (
            "previous",
            "<max>2</max><before>Polo</before>",
            0..2,
            page_set(nick(0), 0, nick(1), 5),
        ),
        (
            "before-last",
            "<max>2</max><before>rosencrantz</before>",
            2..4,
            page_set(nick(2), 2, nick(3), 5),
        ),
        (
            "last",
            "<max>3</max><before/>",
            2..5,
            page_set(nick(2), 2, nick(4), 5),
        ),
        (
            "position",
            "<max>2</max><index>3</index>",
            3..5,
            page_set(nick(3), 3, nick(4), 5),
        ),
        ("count", "<max>0</max>", 0..0, count_only(5)),
        (
            "past-count",
            "<max>2</max><index>5</index>",
            5..5,
            count_only(5),
        ),
    ] {
        list_roles(&mut alice, id, "participant", Some(set))?;
        let content = format!("{}{reply_set}", participants(&sorted[shown]));
        alice.expect_xml(&role_list(id, ALICE, &content))?;
    }

    leave_guests(guests, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn unpaged_role_list_that_does_not_fit_gets_the_first_page_and_a_set() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let nicks: Vec<String> = (0..5)
        .map(|index| format!("{index}{}", "\"".repeat(400)))
        .collect();
    let nicks: Vec<&str> = nicks.iter().map(String::as_str).collect();
    let guests = join_guests(&suite, &nicks, &mut [&mut alice])?;
    let sorted = in_nick_order(&guests);

    list_roles(&mut alice, "unpaged", "participant", None)?;
    let first = format!(
        "{}{}",
        participants(&sorted[..3]),
        page_set(nicks[0], 0, nicks[2], 5)
    );
    alice.expect_xml_with_max_bytes(&role_list("unpaged", ALICE, &first), 10_000)?;
    let after = format!("<after>{}</after>", nicks[2]);
    list_roles(&mut alice, "rest", "participant", Some(&after))?;
    let rest = format!(
        "{}{}",
        participants(&sorted[3..]),
        page_set(nicks[3], 3, nicks[4], 5)
    );
    alice.expect_xml_with_max_bytes(&role_list("rest", ALICE, &rest), 10_000)?;
    let after = format!("<after>{}</after>", nicks[4]);
    list_roles(&mut alice, "done", "participant", Some(&after))?;
    alice.expect_xml(&role_list("done", ALICE, &count_only(5)))?;

    leave_guests(guests, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn role_list_paging_errors_follow_the_check_order() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let guests = join_guests(
        &suite,
        &["Polo", "Hamlet", "horatio"],
        &mut [&mut alice, &mut bob],
    )?;

    for (id, set) in [
        (
            "two-sets",
            format!("<max>2</max></set><set xmlns='{RSM}'><max>2</max>"),
        ),
        ("max-word", "<max>two</max>".to_owned()),
        (
            "after-and-before",
            "<after>a</after><before>b</before>".to_owned(),
        ),
        (
            "index-and-after",
            "<index>1</index><after>a</after>".to_owned(),
        ),
    ] {
        list_roles(&mut bob, id, "participant", Some(&set))?;
        expect_refusal(&mut bob, &iq_refusal(id, BOB, "modify", "bad-request"))?;
    }
    let long = format!("<after>{}</after>", "z".repeat(1_024));
    list_roles(&mut bob, "long-uid", "participant", Some(&long))?;
    expect_refusal(
        &mut bob,
        &iq_refusal("long-uid", BOB, "cancel", "item-not-found"),
    )?;
    list_roles(&mut bob, "standing", "participant", Some("<max>2</max>"))?;
    expect_refusal(&mut bob, &iq_refusal("standing", BOB, "auth", "forbidden"))?;

    let voiced = |nick: &str, jid: &str| listed("none", jid, nick, "participant");
    let (polo, hamlet, horatio) = (
        guests[0].real.clone(),
        guests[1].real.clone(),
        guests[2].real.clone(),
    );
    list_roles(
        &mut alice,
        "unused-uid",
        "participant",
        Some("<max>2</max><after>I</after>"),
    )?;
    alice.expect_xml(&role_list(
        "unused-uid",
        ALICE,
        &format!(
            "{}{}{}",
            voiced("Polo", &polo),
            voiced("horatio", &horatio),
            page_set("Polo", 1, "horatio", 4)
        ),
    ))?;

    list_roles(&mut alice, "page1", "participant", Some("<max>2</max>"))?;
    alice.expect_xml(&role_list(
        "page1",
        ALICE,
        &format!(
            "{}{}{}",
            voiced("Hamlet", &hamlet),
            voiced("Polo", &polo),
            page_set("Hamlet", 0, "Polo", 4)
        ),
    ))?;
    let mut guests = guests.into_iter();
    let (Some(mut polo_guest), Some(mut hamlet_guest), Some(mut horatio_guest)) =
        (guests.next(), guests.next(), guests.next())
    else {
        return Err("three guests joined".into());
    };
    depart(
        &mut polo_guest.client,
        &polo_guest.occupant,
        &mut [
            &mut alice,
            &mut bob,
            &mut hamlet_guest.client,
            &mut horatio_guest.client,
        ],
    )?;
    polo_guest.client.close()?;
    list_roles(
        &mut alice,
        "page2",
        "participant",
        Some("<max>2</max><after>Polo</after>"),
    )?;
    alice.expect_xml(&role_list(
        "page2",
        ALICE,
        &format!(
            "{}{}{}",
            voiced("horatio", &horatio),
            voiced("thirdwitch", BOB),
            page_set("horatio", 1, "thirdwitch", 3)
        ),
    ))?;

    leave_guests(
        vec![hamlet_guest, horatio_guest],
        &mut [&mut alice, &mut bob],
    )?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

const REQUEST: &str = "http://jabber.org/protocol/muc#request";

/// Example 79.
pub(super) fn ask_for_voice(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE'><value>{REQUEST}</value></field><field var='muc#role' type='list-single' label='Requested role'><value>participant</value></field></x></message>"
    ))
}

/// Example 108, without its instructions and with the role as an option.
pub(super) fn approval_form(room: &str, to: &str, real: &str, nick: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' from='{room}' to='{to}'><x xmlns='{DATA}' type='form'><title>Voice request</title><field var='FORM_TYPE' type='hidden'><value>{REQUEST}</value></field><field var='muc#role' type='list-single' label='Requested role'><value>participant</value><option label='Participant'><value>participant</value></option></field><field var='muc#jid' type='jid-single' label='User ID'><value>{real}</value></field><field var='muc#roomnick' type='text-single' label='Room Nickname'><value>{nick}</value></field><field var='muc#request_allow' type='boolean' label='Grant voice to this person?'><value>false</value></field></x></message>"
    )
}

/// Example 109, with `role` as the requested role.
pub(super) fn decide_voice(
    client: &mut Client,
    room: &str,
    id: &str,
    [role, jid, nick, allow]: [&str; 4],
) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE' type='hidden'><value>{REQUEST}</value></field><field var='muc#role'><value>{role}</value></field><field var='muc#jid'><value>{jid}</value></field><field var='muc#roomnick'><value>{nick}</value></field><field var='muc#request_allow'><value>{allow}</value></field></x></message>"
    ))
}

pub(super) fn message_refusal(id: &str, to: &str, error_type: &str, condition: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'>{}</message>",
        stanza_error(error_type, condition)
    )
}

pub(super) fn moderated_room_with_visitor_bob(suite: &C2sSuite) -> TestResult<(Client, Client)> {
    let mut alice = alice(suite)?;
    let mut bob = user(suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(&mut alice, "create2", &[field(MODERATEDROOM, &["1"])])?;
    enter_as_visitor(&mut alice, &mut bob)?;
    Ok((alice, bob))
}

/// Bob's role changes to `role`, which every client of `others` is told without bob's real JID.
pub(super) fn bob_regraded(
    alice: &mut Client,
    bob: &mut Client,
    others: &mut [(&mut Client, &str)],
    role: &str,
) -> TestResult {
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &by_firstwitch(role, Some(BOB), None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &by_firstwitch(role, None, None),
        &[110],
    ))?;
    for (other, to) in others {
        other.expect_xml(&presence(
            THIRDWITCH,
            to,
            &by_firstwitch(role, None, None),
            &[],
        ))?;
    }
    Ok(())
}

#[test]
fn visitor_requests_voice_and_speaks_after_approval() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    carol_enters_as_visitor(&mut carol, &mut alice, &mut bob)?;

    ask_for_voice(&mut bob, ROOM, "yd53c486")?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;
    decide_voice(
        &mut alice,
        ROOM,
        "approve",
        ["participant", BOB, "thirdwitch", "true"],
    )?;
    bob_regraded(
        &mut alice,
        &mut bob,
        &mut [(&mut carol, CAROL)],
        "participant",
    )?;

    say(&mut bob, "heard")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "heard"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "heard"))?;
    carol.expect_xml(&groupchat(THIRDWITCH, CAROL, "heard"))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn voice_request_is_forwarded_once_a_minute() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;

    ask_for_voice(&mut bob, ROOM, "ask1")?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;
    ask_for_voice(&mut bob, ROOM, "ask2")?;
    expect_refusal(
        &mut bob,
        &message_refusal("ask2", BOB, "wait", "resource-constraint"),
    )?;
    say(&mut alice, "after-requests")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-requests"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-requests"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn approval_that_does_not_match_grants_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    carol_enters_as_visitor(&mut carol, &mut alice, &mut bob)?;
    ask_for_voice(&mut bob, ROOM, "ask1")?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;

    decide_voice(
        &mut alice,
        ROOM,
        "deny",
        ["participant", BOB, "thirdwitch", "false"],
    )?;
    decide_voice(
        &mut alice,
        ROOM,
        "other",
        ["participant", CAROL, "thirdwitch", "true"],
    )?;
    expect_refusal(
        &mut alice,
        &message_refusal("other", ALICE, "cancel", "item-not-found"),
    )?;

    set_roles(&mut alice, "voice1", &role("secondwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice1"))?;
    for (client, to, jid, codes) in [
        (&mut alice, ALICE, Some(CAROL), &[][..]),
        (&mut bob, BOB, None, &[]),
        (&mut carol, CAROL, None, &[110]),
    ] {
        client.expect_xml(&presence(
            SECONDWITCH,
            to,
            &by_firstwitch("participant", jid, None),
            codes,
        ))?;
    }
    decide_voice(
        &mut carol,
        ROOM,
        "unentitled",
        ["participant", BOB, "thirdwitch", "true"],
    )?;
    expect_refusal(
        &mut carol,
        &message_refusal("unentitled", CAROL, "auth", "forbidden"),
    )?;
    decide_voice(
        &mut alice,
        ROOM,
        "promote",
        ["moderator", BOB, "thirdwitch", "true"],
    )?;
    expect_refusal(
        &mut alice,
        &message_refusal("promote", ALICE, "modify", "bad-request"),
    )?;
    alice.send(&format!(
        "<message to='{ROOM}' id='empty'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE' type='hidden'><value>{REQUEST}</value></field><field var='muc#role' type='list-single'/><field var='muc#jid'><value>{BOB}</value></field><field var='muc#roomnick'><value>thirdwitch</value></field><field var='muc#request_allow'><value>true</value></field></x></message>"
    ))?;
    expect_refusal(
        &mut alice,
        &message_refusal("empty", ALICE, "modify", "bad-request"),
    )?;

    say(&mut bob, "still-silent")?;
    expect_refusal(&mut bob, &forbidden("still-silent", BOB))?;
    say(&mut alice, "after-decisions")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-decisions"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-decisions"))?;
    carol.expect_xml(&groupchat(FIRSTWITCH, CAROL, "after-decisions"))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

pub(super) fn bob_enters_moderated_as_participant(
    alice: &mut Client,
    bob: &mut Client,
) -> TestResult {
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
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))
}

#[test]
fn voice_decisions_outlive_the_visit() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;
    ask_for_voice(&mut bob, ROOM, "ask1")?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;
    decide_voice(
        &mut alice,
        ROOM,
        "approve",
        ["participant", BOB, "thirdwitch", "1"],
    )?;
    bob_regraded(&mut alice, &mut bob, &mut [], "participant")?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    bob_enters_moderated_as_participant(&mut alice, &mut bob)?;

    set_roles(&mut alice, "revoke", &role("thirdwitch", "visitor"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke"))?;
    bob_regraded(&mut alice, &mut bob, &mut [], "visitor")?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    enter_as_visitor(&mut alice, &mut bob)?;

    set_roles(&mut alice, "grant", &role("thirdwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "grant"))?;
    bob_regraded(&mut alice, &mut bob, &mut [], "participant")?;
    set_roles(&mut alice, "kick1", &role("thirdwitch", "none"))?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &by_firstwitch("none", None, None),
        &[110, 307],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &by_firstwitch("none", Some(BOB), None),
        &[307],
    ))?;
    bob_enters_moderated_as_participant(&mut alice, &mut bob)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn participant_and_visitor_cannot_grant_voice() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    configure(&mut alice, "create2", &[field(MODERATEDROOM, &["1"])])?;
    affiliate(&mut alice, "member1", &grant("member", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;

    let owner = item("owner", "moderator", None);
    let member = |jid| item("member", "participant", jid);
    let visitor = |jid| item("none", "visitor", jid);
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &owner, &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &member(None), &[110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &member(Some(BOB)), &[]))?;
    join(&mut carol, SECONDWITCH)?;
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &owner, &[]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &member(None), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &visitor(None), &[110]))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &visitor(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &visitor(None), &[]))?;

    let voice = role("secondwitch", "participant");
    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        set_roles(client, "voice1", &voice)?;
        expect_item_refusal(
            client,
            &item_refusal("voice1", real, &voice, "auth", "forbidden"),
        )?;
    }
    say(&mut carol, "silenced")?;
    expect_refusal(&mut carol, &forbidden("silenced", CAROL))?;

    say(&mut alice, "unchanged")?;
    for (client, real) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&groupchat(FIRSTWITCH, real, "unchanged"))?;
    }
    leave_all(alice, bob, carol)
}

#[test]
fn visitor_changes_nickname_and_stays_a_visitor() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;

    bob.send(&format!("<presence to='{OLDHAG}'/>"))?;
    for (client, to, jid, left, entered) in [
        (&mut bob, BOB, None, &[303, 110][..], &[110][..]),
        (&mut alice, ALICE, Some(BOB), &[303], &[]),
    ] {
        client.expect_xml(&unavailable(
            THIRDWITCH,
            to,
            &renamed_item("none", "visitor", jid, "oldhag"),
            left,
        ))?;
        client.expect_xml(&presence(
            OLDHAG,
            to,
            &item("none", "visitor", jid),
            entered,
        ))?;
    }

    say(&mut bob, "silenced")?;
    expect_refusal(&mut bob, &forbidden("silenced", BOB))?;
    say(&mut alice, "after-change")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-change"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-change"))?;

    depart(&mut bob, OLDHAG, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn voice_and_moderator_changes_carry_their_reason() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    set_roles(
        &mut alice,
        "voice2",
        &role_because("secondwitch", "visitor", UNWORTHY),
    )?;
    let silenced = |jid| by_firstwitch("visitor", jid, Some(UNWORTHY));
    alice.expect_xml(&result_from(ROOM, ALICE, "voice2"))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &silenced(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &silenced(None), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &silenced(None), &[110]))?;

    set_roles(
        &mut alice,
        "mod1",
        &role_because("thirdwitch", "moderator", WORTHY),
    )?;
    let promoted = |jid| by_firstwitch("moderator", jid, Some(WORTHY));
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &promoted(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &promoted(None), &[]))?;

    set_roles(
        &mut alice,
        "mod2",
        &role_because("thirdwitch", "participant", UNWORTHY),
    )?;
    let demoted = |jid| by_firstwitch("participant", jid, Some(UNWORTHY));
    alice.expect_xml(&result_from(ROOM, ALICE, "mod2"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &demoted(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &demoted(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &demoted(None), &[]))?;

    leave_all(alice, bob, carol)
}

#[test]
fn a_moderator_without_an_affiliation_reads_the_role_lists() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    set_roles(&mut alice, "mod1", &role("thirdwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    let promoted = |jid| by_firstwitch("moderator", jid, None);
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &promoted(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &promoted(None), &[]))?;
    let moderators = [
        listed("owner", ALICE, "firstwitch", "moderator"),
        listed("none", BOB, "thirdwitch", "moderator"),
    ]
    .concat();
    let voiced = listed("none", CAROL, "secondwitch", "participant");
    for (id, role, content) in [
        ("mod3", "moderator", &moderators),
        ("voice3", "participant", &voiced),
    ] {
        list_roles(&mut bob, id, role, None)?;
        bob.expect_xml(&role_list(id, BOB, content))?;
    }

    set_roles(&mut alice, "mod2", &role("thirdwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod2"))?;
    bob_regraded(
        &mut alice,
        &mut bob,
        &mut [(&mut carol, CAROL)],
        "participant",
    )?;
    for (id, role) in [("mod4", "moderator"), ("voice4", "participant")] {
        list_roles(&mut bob, id, role, None)?;
        expect_refusal(&mut bob, &iq_refusal(id, BOB, "auth", "forbidden"))?;
    }

    leave_all(alice, bob, carol)
}

#[test]
fn a_voice_request_whose_form_type_is_not_hidden_reaches_the_moderator() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = moderated_room_with_visitor_bob(&suite)?;

    bob.send(&format!(
        r#"<message to="{ROOM}" id="yd53c486"><x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE" type="text-single"><value>http://jabber.org/protocol/muc#request</value></field><field var="muc#role" type="text-single"><value>participant</value></field></x></message>"#
    ))?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;
    decide_voice(
        &mut alice,
        ROOM,
        "approve",
        ["participant", BOB, "thirdwitch", "true"],
    )?;
    bob_regraded(&mut alice, &mut bob, &mut [], "participant")?;
    say(&mut bob, "heard")?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "heard"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "heard"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
