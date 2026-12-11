// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, TestResult};

use super::config::{
    MODERATEDROOM, WHOIS, field, notice_from, result_from, status_notice_from, submit_to,
};
use super::occupants::with_show;
use super::persistence::features;
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, ROOM, SECONDWITCH, STANZAS, THIRDWITCH, alice,
    create, depart, enter_as_participant, expect_refusal, groupchat, item, join, presence,
    room_with_bob, stanza_error, subject, unavailable, user,
};

pub(super) const ADMIN: &str = "http://jabber.org/protocol/muc#admin";
pub(super) const REASON: &str = "Avaunt, you cullion!";
const WORTHY: &str = "A worthy fellow.";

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

fn set_roles(client: &mut Client, id: &str, items: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'>{items}</query></iq>"
    ))
}

fn role(nick: &str, role: &str) -> String {
    format!("<item nick='{nick}' role='{role}'/>")
}

fn role_because(nick: &str, role: &str, reason: &str) -> String {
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

fn item_refusal(id: &str, to: &str, refused: &str, error_type: &str, condition: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'><query xmlns='{ADMIN}'>{refused}</query>{}</iq>",
        stanza_error(error_type, condition)
    )
}

/// Compares an error that names the refused item, without the optional error text.
fn expect_item_refusal(client: &mut Client, expected: &str) -> TestResult {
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

fn iq_refusal(id: &str, to: &str, error_type: &str, condition: &str) -> String {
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

fn room_with_bob_and_carol(suite: &C2sSuite) -> TestResult<(Client, Client, Client)> {
    let (mut alice, mut bob) = room_with_bob(suite)?;
    let mut carol = user(suite, "carol", "tablet")?;
    carol_joins(&mut carol, &mut alice, &mut bob)?;
    Ok((alice, bob, carol))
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
    join(&mut carol, SECONDWITCH)?;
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
    ))?;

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
    alice.send(&format!(
        "<iq type='get' to='{ROOM}' id='list1'><query xmlns='{ADMIN}'><item role='participant'/></query></iq>"
    ))?;
    expect_refusal(
        &mut alice,
        &iq_refusal("list1", ALICE, "cancel", "service-unavailable"),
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
