// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::workflow::available;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

use super::super::offline::inspect;
use super::affiliations::{
    admin_result, affiliate, ban, forbidden_join, grant, list_affiliation, registration_required,
};
use super::config::{MEMBERSONLY, MODERATEDROOM, field, notice_from, result_from, submit_to};
use super::moderation::{
    REASON, approval_form, ask_for_voice, changed, expect_item_refusal, iq_refusal, item_refusal,
    role, say, set_roles,
};
use super::occupants::{expect_rename, forwarded};
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, DATA, DISCO_INFO, FIRSTWITCH, MUC, MUC_USER, ROOM,
    SECONDWITCH, SERVICE, THIRDWITCH, alice, assert_departure, create, depart, described_error,
    enter_as_participant, expect_refusal, groupchat, item, join, open, presence, presence_refusal,
    refused_join, renamed_item, room_with_bob, stanza_error, subject, unavailable, unlock, user,
};

pub(super) fn named(affiliation: &str, jid: &str, nick: &str) -> String {
    format!("<item affiliation='{affiliation}' jid='{jid}' nick='{nick}'/>")
}

pub(super) fn ask_reserved(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{room}' id='{id}'><query xmlns='{DISCO_INFO}' node='x-roomuser-item'/></iq>"
    ))
}

pub(super) fn reserved(room: &str, to: &str, id: &str, nick: Option<&str>) -> String {
    let identity = nick
        .map(|nick| format!("<identity category='conference' type='text' name='{nick}'/>"))
        .unwrap_or_default();
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{DISCO_INFO}' node='x-roomuser-item'>{identity}</query></iq>"
    )
}

pub(super) fn taken(id: &str, occupant: &str, to: &str) -> String {
    presence_refusal(id, occupant, to, &stanza_error("cancel", "conflict"))
}

fn reserve(alice: &mut Client, id: &str, items: &str) -> TestResult {
    affiliate(alice, id, items)?;
    alice.expect_xml(&result_from(ROOM, ALICE, id))
}

fn carol_enters(carol: &mut Client, alice: &mut Client, occupant: &str) -> TestResult {
    enter_as_participant(
        carol,
        CAROL,
        occupant,
        &[presence(
            FIRSTWITCH,
            CAROL,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        occupant,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))
}

#[test]
fn a_member_finds_and_uses_the_nickname_that_an_owner_reserved_until_it_is_released() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    ask_reserved(&mut bob, ROOM, "absent")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("absent", BOB, "cancel", "item-not-found"),
    )?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    let member = named("member", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &member)?;
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, &member))?;

    ask_reserved(&mut bob, ROOM, "before")?;
    bob.expect_xml(&reserved(ROOM, BOB, "before", Some("thirdwitch")))?;
    ask_reserved(&mut carol, ROOM, "stranger")?;
    carol.expect_xml(&reserved(ROOM, CAROL, "stranger", None))?;

    refused_join(&mut carol, "taken1", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken1", THIRDWITCH, CAROL))?;
    carol_enters(&mut carol, &mut alice, SECONDWITCH)?;
    carol.send(&format!("<presence to='{THIRDWITCH}' id='taken2'/>"))?;
    expect_refusal(
        &mut carol,
        &format!(
            "<presence xmlns='{CLIENT}' type='error' id='taken2' from='{THIRDWITCH}' to='{CAROL}'>{}</presence>",
            stanza_error("cancel", "conflict")
        ),
    )?;

    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("member", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    for (client, to, jid) in [(&mut alice, ALICE, Some(BOB)), (&mut carol, CAROL, None)] {
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &item("member", "participant", jid),
            &[],
        ))?;
    }
    ask_reserved(&mut bob, ROOM, "after")?;
    bob.expect_xml(&reserved(ROOM, BOB, "after", Some("thirdwitch")))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice, &mut carol])?;

    reserve(&mut alice, "release", &named("member", "bob@localhost", ""))?;
    ask_reserved(&mut bob, ROOM, "released")?;
    bob.expect_xml(&reserved(ROOM, BOB, "released", None))?;
    carol.send(&format!("<presence to='{THIRDWITCH}'/>"))?;
    let change = [SECONDWITCH, THIRDWITCH];
    expect_rename(&mut carol, change, CAROL, None, true)?;
    expect_rename(&mut alice, change, ALICE, Some(CAROL), false)?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn banning_the_holder_releases_the_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let admin = named("admin", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &admin)?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    reserve(&mut alice, "ban", &ban("bob@localhost", REASON))?;

    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    refused_join(&mut bob, "banned", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("banned", THIRDWITCH, BOB))?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_reservation_that_is_refused_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let held = named("member", "dave@localhost", "fourthwitch");
    reserve(&mut alice, "reserve", &held)?;

    let first = named("member", "carol@localhost", "secondwitch");
    for (id, nick) in [
        ("used", "thirdwitch"),
        ("reserved", "fourthwitch"),
        ("twice", "secondwitch"),
    ] {
        let second = named("admin", "erin@localhost", nick);
        affiliate(&mut alice, id, &format!("{first}{second}"))?;
        let refused = grant("admin", "erin@localhost");
        expect_item_refusal(
            &mut alice,
            &item_refusal(id, ALICE, &refused, "cancel", "conflict"),
        )?;
    }
    for (id, nick, condition) in [
        ("long", "n".repeat(257), "not-acceptable"),
        ("invisible", " ".to_owned(), "bad-request"),
    ] {
        let second = named("admin", "erin@localhost", &nick);
        affiliate(&mut alice, id, &format!("{first}{second}"))?;
        expect_refusal(&mut alice, &iq_refusal(id, ALICE, "modify", condition))?;
    }

    for (affiliation, content) in [("member", held.as_str()), ("admin", "")] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn deleting_the_holders_account_releases_the_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let owner = named("owner", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &owner)?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    suite.delete_account("bob")?;

    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    let mut bob = user(&suite, "bob", "phone")?;
    ask_reserved(&mut bob, ROOM, "again")?;
    bob.expect_xml(&reserved(ROOM, BOB, "again", None))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

const REGISTER: &str = "jabber:iq:register";

pub(super) fn ask_registration(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{room}' id='{id}'><query xmlns='{REGISTER}'/></iq>"
    ))
}

pub(super) fn register(client: &mut Client, room: &str, id: &str, nick: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{REGISTER}'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE'><value>http://jabber.org/protocol/muc#register</value></field><field var='muc#register_roomnick'><value>{nick}</value></field></x></query></iq>"
    ))
}

pub(super) fn unregister(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{REGISTER}'><remove/></query></iq>"
    ))
}

/// The answer to a registration request: the nickname that the user registered, or the form.
pub(super) fn registration(room: &str, to: &str, id: &str, nick: Option<&str>) -> String {
    let content = match nick {
        Some(nick) => format!("<registered/><username>{nick}</username>"),
        None => format!(
            "<x xmlns='{DATA}' type='form'><title>Nickname registration</title><field type='hidden' var='FORM_TYPE'><value>http://jabber.org/protocol/muc#register</value></field><field label='Desired nickname' type='text-single' var='muc#register_roomnick'><required/></field></x>"
        ),
    };
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{REGISTER}'>{content}</query></iq>"
    )
}

#[test]
fn a_member_registers_a_nickname_finds_it_in_a_later_session_and_releases_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    ask_registration(&mut bob, ROOM, "absent1")?;
    register(&mut bob, ROOM, "absent2", "thirdwitch")?;
    unregister(&mut bob, ROOM, "absent3")?;
    for id in ["absent1", "absent2", "absent3"] {
        expect_refusal(&mut bob, &iq_refusal(id, BOB, "cancel", "item-not-found"))?;
    }
    open(&mut alice, ALICE, FIRSTWITCH)?;
    reserve(&mut alice, "member", &grant("member", "bob@localhost"))?;

    ask_registration(&mut bob, ROOM, "form")?;
    bob.expect_xml(&registration(ROOM, BOB, "form", None))?;
    register(&mut bob, ROOM, "register", "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "register"))?;
    ask_registration(&mut bob, ROOM, "registered1")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered1", Some("thirdwitch")))?;
    ask_reserved(&mut bob, ROOM, "node1")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node1", Some("thirdwitch")))?;
    bob.close()?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    ask_registration(&mut bob, ROOM, "registered2")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered2", Some("thirdwitch")))?;
    ask_reserved(&mut bob, ROOM, "node2")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node2", Some("thirdwitch")))?;
    refused_join(&mut carol, "taken", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken", THIRDWITCH, CAROL))?;

    unregister(&mut bob, ROOM, "release1")?;
    bob.expect_xml(&result_from(ROOM, BOB, "release1"))?;
    carol_enters(&mut carol, &mut alice, THIRDWITCH)?;
    unregister(&mut bob, ROOM, "release2")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("release2", BOB, "auth", "registration-required"),
    )?;
    register(&mut bob, ROOM, "used", "thirdwitch")?;
    expect_refusal(&mut bob, &iq_refusal("used", BOB, "cancel", "conflict"))?;

    depart(&mut carol, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

const REGISTER_FORM: &str = "http://jabber.org/protocol/muc#register";

/// Example 151 with the address of the requester in a custom field.
pub(super) fn registration_approval_form(
    room: &str,
    to: &str,
    requester: &str,
    nick: &str,
) -> String {
    format!(
        "<message xmlns='{CLIENT}' from='{room}' to='{to}'><x xmlns='{DATA}' type='form'><title>Registration request</title><field var='FORM_TYPE' type='hidden'><value>{REGISTER_FORM}</value></field><field var='muc#register_roomnick' type='text-single' label='Desired Nickname'><value>{nick}</value></field><field var='{{urn:lonewolf:muc}}jid' type='jid-single' label='User ID'><value>{requester}</value></field><field var='muc#register_allow' type='boolean' label='Allow this person to register with the room?'><value>false</value></field></x></message>"
    )
}

pub(super) fn decide_registration(
    client: &mut Client,
    room: &str,
    id: &str,
    [requester, nick, allow]: [&str; 3],
) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{DATA}' type='submit'><field var='FORM_TYPE'><value>{REGISTER_FORM}</value></field><field var='muc#register_roomnick'><value>{nick}</value></field><field var='{{urn:lonewolf:muc}}jid'><value>{requester}</value></field><field var='muc#register_allow'><value>{allow}</value></field></x></message>"
    ))
}

/// The invitation to the new member `to` of a members-only room whose request `approver` approved.
pub(super) fn approved_invitation(room: &str, to: &str, approver: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' from='{room}' to='{to}'><x xmlns='{MUC_USER}'><invite from='{approver}'/></x></message>"
    )
}

fn decision_refusal(id: &str, to: &str, error_type: &str, condition: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'>{}</message>",
        stanza_error(error_type, condition)
    )
}

fn members_only_room(suite: &C2sSuite) -> TestResult<Client> {
    let mut alice = alice(suite)?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(&mut alice, ROOM, "create2", &[field(MEMBERSONLY, &["1"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    Ok(alice)
}

#[test]
fn a_banned_user_cannot_ask_to_register_and_any_other_user_learns_only_of_reserved_nicknames()
-> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    reserve(&mut alice, "ban", &ban("carol@localhost", REASON))?;

    ask_registration(&mut carol, ROOM, "ask")?;
    register(&mut carol, ROOM, "register", "thirdwitch")?;
    for id in ["ask", "register"] {
        expect_refusal(&mut carol, &iq_refusal(id, CAROL, "cancel", "not-allowed"))?;
    }
    ask_registration(&mut bob, ROOM, "ask")?;
    bob.expect_xml(&registration(ROOM, BOB, "ask", None))?;
    reserve(
        &mut alice,
        "reserve",
        &named("owner", "alice@localhost", "oldhag"),
    )?;
    register(&mut bob, ROOM, "reserved", "oldhag")?;
    expect_refusal(&mut bob, &iq_refusal("reserved", BOB, "cancel", "conflict"))?;
    register(&mut bob, ROOM, "used", "firstwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "used"))?;
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "bob@localhost",
        "firstwitch",
    ))?;
    decide_registration(
        &mut alice,
        ROOM,
        "approve",
        ["bob@localhost", "firstwitch", "true"],
    )?;
    expect_refusal(
        &mut alice,
        &decision_refusal("approve", ALICE, "cancel", "conflict"),
    )?;
    unregister(&mut bob, ROOM, "release")?;
    let unregistered = described_error(
        "auth",
        "registration-required",
        "The requested service admits only registered users.",
    );
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='error' id='release' from='{ROOM}' to='{BOB}'>{unregistered}</iq>"
    ))?;
    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        ask_reserved(client, ROOM, "none")?;
        client.expect_xml(&reserved(ROOM, real, "none", None))?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn an_owner_approves_a_request_and_the_new_member_is_invited_and_enters_a_members_only_room()
-> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = members_only_room(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    available(&mut bob, "bob@localhost", "phone")?;
    refused_join(&mut bob, "early", THIRDWITCH)?;
    expect_refusal(&mut bob, &registration_required("early", THIRDWITCH, BOB))?;

    ask_registration(&mut bob, ROOM, "form")?;
    bob.expect_xml(&registration(ROOM, BOB, "form", None))?;
    for id in ["register", "repeated"] {
        register(&mut bob, ROOM, id, "thirdwitch")?;
        bob.expect_xml(&result_from(ROOM, BOB, id))?;
    }
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "bob@localhost",
        "thirdwitch",
    ))?;
    refused_join(&mut bob, "undecided", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &registration_required("undecided", THIRDWITCH, BOB),
    )?;

    for id in ["approve", "approved-again"] {
        decide_registration(
            &mut alice,
            ROOM,
            id,
            ["bob@localhost", "thirdwitch", "true"],
        )?;
    }
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result(
        "members",
        ALICE,
        &named("member", "bob@localhost", "thirdwitch"),
    ))?;
    bob.expect_xml(&approved_invitation(
        ROOM,
        "bob@localhost",
        "alice@localhost",
    ))?;
    ask_reserved(&mut bob, ROOM, "node")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node", Some("thirdwitch")))?;

    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("member", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("member", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_denied_user_is_told_nothing_and_stays_without_an_affiliation() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = members_only_room(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    available(&mut bob, "bob@localhost", "phone")?;
    register(&mut bob, ROOM, "register", "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "register"))?;
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "bob@localhost",
        "thirdwitch",
    ))?;

    decide_registration(
        &mut alice,
        ROOM,
        "deny",
        ["bob@localhost", "thirdwitch", "false"],
    )?;
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, ""))?;
    refused_join(&mut bob, "denied", THIRDWITCH)?;
    expect_refusal(&mut bob, &registration_required("denied", THIRDWITCH, BOB))?;
    ask_registration(&mut bob, ROOM, "form")?;
    bob.expect_xml(&registration(ROOM, BOB, "form", None))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn an_admin_outside_the_room_approves_an_occupant_and_nobody_below_an_admin_can() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    register(&mut bob, ROOM, "register", "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "register"))?;
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "bob@localhost",
        "thirdwitch",
    ))?;

    let approval = ["bob@localhost", "thirdwitch", "true"];
    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        decide_registration(client, ROOM, "approve", approval)?;
        expect_refusal(
            client,
            &decision_refusal("approve", real, "auth", "forbidden"),
        )?;
    }
    reserve(&mut alice, "admin", &grant("admin", "carol@localhost"))?;
    decide_registration(
        &mut carol,
        ROOM,
        "used",
        ["bob@localhost", "firstwitch", "true"],
    )?;
    expect_refusal(
        &mut carol,
        &decision_refusal("used", CAROL, "cancel", "conflict"),
    )?;

    decide_registration(&mut carol, ROOM, "approve", approval)?;
    let granted = |jid| changed("member", "participant", jid, None, None);
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &granted(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &granted(None), &[110]))?;
    ask_registration(&mut carol, ROOM, "last")?;
    carol.expect_xml(&registration(ROOM, CAROL, "last", None))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn a_nickname_that_older_servers_refuse_is_refused_and_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "laptop")?;
    let held = named("member", "carol@localhost", "secondwitch");
    reserve(&mut alice, "held", &held)?;
    let malformed = stanza_error("modify", "jid-malformed");

    for nick in ["\u{1f600}", "\u{5d0}a"] {
        let occupant = format!("{ROOM}/{nick}");
        for (client, real) in [(&mut carol, CAROL), (&mut bob, BOB)] {
            refused_join(client, "join", &occupant)?;
            expect_refusal(
                client,
                &presence_refusal("join", &occupant, real, &malformed),
            )?;
        }
        bob.send(&format!("<presence to='{occupant}' id='change'/>"))?;
        expect_refusal(
            &mut bob,
            &format!(
                "<presence xmlns='{CLIENT}' type='error' id='change' from='{occupant}' to='{BOB}'>{malformed}</presence>"
            ),
        )?;
        affiliate(
            &mut alice,
            "reserve",
            &named("member", "carol@localhost", nick),
        )?;
        expect_refusal(
            &mut alice,
            &iq_refusal("reserve", ALICE, "modify", "bad-request"),
        )?;
        for (client, real) in [(&mut carol, CAROL), (&mut dave, "dave@localhost/laptop")] {
            register(client, ROOM, "register", nick)?;
            expect_refusal(
                client,
                &iq_refusal("register", real, "modify", "bad-request"),
            )?;
        }
    }

    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, &held))?;
    ask_registration(&mut carol, ROOM, "kept")?;
    carol.expect_xml(&registration(ROOM, CAROL, "kept", Some("secondwitch")))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol, dave] {
        client.close()?;
    }
    Ok(())
}

/// Opens the room as alice, where bob joins as `asked` and gets the nickname of `occupant`.
pub(super) fn room_with_adapted_bob(
    suite: &C2sSuite,
    asked: &str,
    occupant: &str,
) -> TestResult<(Client, Client)> {
    let mut alice = alice(suite)?;
    let mut bob = user(suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    join(&mut bob, asked)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        occupant,
        BOB,
        &item("none", "participant", None),
        &[110, 210],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        occupant,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    Ok((alice, bob))
}

#[test]
fn an_occupant_with_an_adapted_nickname_is_reached_by_both_forms() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let [asked, occupant] = ["\u{210c}eath", "Heath"].map(|nick| format!("{ROOM}/{nick}"));
    let (mut alice, mut bob) = room_with_adapted_bob(&suite, &asked, &occupant)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    for (id, to) in [("asked", &asked), ("prepared", &occupant)] {
        refused_join(&mut carol, id, to)?;
        expect_refusal(&mut carol, &taken(id, to, CAROL))?;

        alice.send(&format!(
            "<message type='chat' to='{to}' id='{id}'><body>{id}</body></message>"
        ))?;
        bob.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='chat' id='{id}' from='{FIRSTWITCH}' to='{BOB}'><body>{id}</body><x xmlns='{MUC_USER}'/></message>"
        ))?;

        alice.send(&format!(
            "<iq type='get' to='{to}' id='{id}'><query xmlns='jabber:iq:version'/></iq>"
        ))?;
        let forwarded = forwarded(&mut bob, |forwarded| {
            format!(
                "<iq xmlns='{CLIENT}' type='get' id='{forwarded}' from='{FIRSTWITCH}' to='{BOB}'><query xmlns='jabber:iq:version'/></iq>"
            )
        })?;
        bob.send(&format!(
            "<iq type='result' to='{FIRSTWITCH}' id='{forwarded}'/>"
        ))?;
        alice.expect_xml(&format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{to}' to='{ALICE}'/>"
        ))?;
    }

    set_roles(&mut alice, "kick", &role("\u{210c}eath", "none"))?;
    let removed = |jid| changed("none", "none", jid, Some("firstwitch"), None);
    bob.expect_xml(&unavailable(&occupant, BOB, &removed(None), &[110, 307]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick"))?;
    alice.expect_xml(&unavailable(&occupant, ALICE, &removed(Some(BOB)), &[307]))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn a_nickname_change_is_adapted_and_reported_with_status_210() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let [asked, occupant] = ["hag\u{2026}", "hag..."].map(|nick| format!("{ROOM}/{nick}"));

    bob.send(&format!("<presence to='{asked}'/>"))?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &renamed_item("none", "participant", None, "hag..."),
        &[303, 110],
    ))?;
    let participant = item("none", "participant", None);
    bob.expect_xml(&presence(&occupant, BOB, &participant, &[110, 210]))?;
    expect_rename(&mut alice, [THIRDWITCH, &occupant], ALICE, Some(BOB), false)?;

    bob.send(&format!("<presence to='{asked}'/>"))?;
    bob.expect_xml(&presence(&occupant, BOB, &participant, &[110, 210]))?;
    alice.expect_xml(&presence(
        &occupant,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!("<presence type='unavailable' to='{asked}'/>"))?;
    assert_departure(&bob.receive()?, &occupant);
    assert_departure(&alice.receive()?, &occupant);
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()?;
    bob.close()
}

#[test]
fn a_reservation_and_a_registration_keep_the_adapted_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let asked = named("member", "carol@localhost", "\u{210c}eath");
    reserve(&mut alice, "reserve", &asked)?;
    list_affiliation(&mut alice, "members", "member", None)?;
    let stored = named("member", "carol@localhost", "Heath");
    alice.expect_xml(&admin_result("members", ALICE, &stored))?;

    register(&mut carol, ROOM, "register", "hag\u{2026}")?;
    carol.expect_xml(&result_from(ROOM, CAROL, "register"))?;
    ask_registration(&mut carol, ROOM, "ask")?;
    carol.expect_xml(&registration(ROOM, CAROL, "ask", Some("hag...")))?;
    let asked = format!("{ROOM}/hag\u{2026}");
    refused_join(&mut bob, "taken", &asked)?;
    expect_refusal(&mut bob, &taken("taken", &asked, BOB))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn nicknames_that_older_servers_keep_are_accepted_in_any_script() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let [hebrew, chinese, emoji] =
        ["\u{5d0}\u{5d1}", "小明", "\u{263a}"].map(|nick| format!("{ROOM}/{nick}"));

    carol_enters(&mut carol, &mut alice, &hebrew)?;
    for change in [[&*hebrew, &*chinese], [&*chinese, &*emoji]] {
        carol.send(&format!("<presence to='{}'/>", change[1]))?;
        expect_rename(&mut carol, change, CAROL, None, true)?;
        expect_rename(&mut alice, change, ALICE, Some(CAROL), false)?;
    }
    let item = named("owner", "alice@localhost", "\u{5d0}\u{5d1}");
    reserve(&mut alice, "reserve", &item)?;
    ask_reserved(&mut alice, ROOM, "node")?;
    alice.expect_xml(&reserved(ROOM, ALICE, "node", Some("\u{5d0}\u{5d1}")))?;

    depart(&mut carol, &emoji, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

#[test]
fn approval_forms_reach_only_sessions_in_the_room_and_are_never_stored() -> TestResult {
    const DAVE: &str = "dave@localhost/cave";
    const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
    let suite = C2sSuite::with_extensions("'disco', 'muc', 'offline', 'test-offline-inspect'")?;
    let mut alice = alice(&suite)?;
    let mut alice_phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut erin = user(&suite, "erin", "loom")?;
    available(&mut alice_phone, "alice@localhost", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(&mut alice, ROOM, "create2", &[field(MODERATEDROOM, &["1"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    join(&mut bob, THIRDWITCH)?;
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
    ))?;

    ask_for_voice(&mut bob, ROOM, "voice1")?;
    alice.expect_xml(&approval_form(ROOM, ALICE, BOB, "thirdwitch"))?;
    register(&mut carol, ROOM, "member1", "secondwitch")?;
    carol.expect_xml(&result_from(ROOM, CAROL, "member1"))?;
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "carol@localhost",
        "secondwitch",
    ))?;
    say(&mut alice, "after-forms")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-forms"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-forms"))?;
    barrier(&mut alice_phone)?;

    depart(&mut alice, FIRSTWITCH, &mut [&mut bob])?;
    alice.close()?;
    alice_phone.close()?;
    suite.wait_for_metric("lonewolf_router_sessions 4")?;
    dave.send(&format!(
        "<presence to='{FOURTHWITCH}'><x xmlns='{MUC}'><history maxstanzas='0'/></x></presence>"
    ))?;
    dave.expect_xml(&presence(
        THIRDWITCH,
        DAVE,
        &item("none", "visitor", None),
        &[],
    ))?;
    dave.expect_xml(&presence(
        FOURTHWITCH,
        DAVE,
        &item("none", "visitor", None),
        &[110],
    ))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    bob.expect_xml(&presence(
        FOURTHWITCH,
        BOB,
        &item("none", "visitor", None),
        &[],
    ))?;
    ask_for_voice(&mut dave, ROOM, "voice2")?;
    say(&mut dave, "unheard")?;
    expect_refusal(
        &mut dave,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='unheard' from='{ROOM}' to='{DAVE}'>{}</message>",
            stanza_error("auth", "forbidden")
        ),
    )?;
    register(&mut erin, ROOM, "member2", "fifthwitch")?;
    erin.expect_xml(&result_from(ROOM, "erin@localhost/loom", "member2"))?;
    suite.wait_for_metric("lonewolf_muc_registrations_total{outcome=\"dropped\"} 1")?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    inspect(&mut alice, ALICE, 0, 0, None)?;
    available(&mut alice, "alice@localhost", "desk")?;
    barrier(&mut alice)?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    for mut client in [alice, bob, carol, dave, erin] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn the_conference_service_itself_registers_nobody() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;

    ask_registration(&mut alice, SERVICE, "reg1")?;
    register(&mut alice, SERVICE, "reg2", "thirdwitch")?;
    for id in ["reg1", "reg2"] {
        expect_refusal(
            &mut alice,
            &format!(
                "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{SERVICE}' to='{ALICE}'>{}</iq>",
                stanza_error("cancel", "service-unavailable")
            ),
        )?;
    }
    alice.close()
}

#[test]
fn a_registration_without_a_valid_form_is_a_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    let nick = field("muc#register_roomnick", &["thirdwitch"]);
    let submitted =
        |fields: &[String]| format!("<x xmlns='{DATA}' type='submit'>{}</x>", fields.concat());
    for (id, payload) in [
        ("empty", String::new()),
        ("username", "<username>thirdwitch</username>".to_owned()),
        (
            "other-form",
            submitted(&[
                field("FORM_TYPE", &["http://jabber.org/protocol/muc#request"]),
                nick,
            ]),
        ),
        (
            "no-nickname",
            submitted(&[field("FORM_TYPE", &[REGISTER_FORM])]),
        ),
    ] {
        bob.send(&format!(
            "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{REGISTER}'>{payload}</query></iq>"
        ))?;
        expect_refusal(&mut bob, &iq_refusal(id, BOB, "modify", "bad-request"))?;
    }
    ask_registration(&mut bob, ROOM, "form")?;
    bob.expect_xml(&registration(ROOM, BOB, "form", None))?;

    say(&mut alice, "after-forms")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-forms"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

pub(super) const HAG: &str = "room@conference.localhost/hag";

/// Alice sends `occupant` a private message, which `receiver` must get as its next stanza.
fn whisper(alice: &mut Client, occupant: &str, receiver: &mut Client, real: &str) -> TestResult {
    alice.send(&format!(
        "<message type='chat' to='{occupant}' id='whisper'><body>{BODY}</body></message>"
    ))?;
    receiver.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='chat' id='whisper' from='{FIRSTWITCH}' to='{real}'><body>{BODY}</body><x xmlns='{MUC_USER}'/></message>"
    ))
}

/// The refusal by the user's own server of an address that RFC 7622 does not allow, which no room can have.
fn invalid_address(id: &str, to: &str) -> String {
    format!(
        "<presence xmlns='{CLIENT}' type='error' id='{id}' from='localhost' to='{to}'>{}</presence>",
        stanza_error("modify", "jid-malformed")
    )
}

#[test]
fn a_member_enters_under_another_nickname_than_the_one_reserved() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let reservation = named("member", "bob@localhost", "thirdwitch");
    reserve(&mut alice, "reserve", &reservation)?;

    join(&mut bob, HAG)?;
    let member = |jid| item("member", "participant", jid);
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(HAG, BOB, &member(None), &[110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(HAG, ALICE, &member(Some(BOB)), &[]))?;
    ask_reserved(&mut bob, ROOM, "entered")?;
    bob.expect_xml(&reserved(ROOM, BOB, "entered", Some("thirdwitch")))?;

    bob.send(&format!("<presence to='{SECONDWITCH}'/>"))?;
    for (client, to, jid, left, entered) in [
        (&mut bob, BOB, None, &[303, 110][..], &[110][..]),
        (&mut alice, ALICE, Some(BOB), &[303], &[]),
    ] {
        client.expect_xml(&unavailable(
            HAG,
            to,
            &renamed_item("member", "participant", jid, "secondwitch"),
            left,
        ))?;
        client.expect_xml(&presence(SECONDWITCH, to, &member(jid), entered))?;
    }
    ask_reserved(&mut bob, ROOM, "changed")?;
    bob.expect_xml(&reserved(ROOM, BOB, "changed", Some("thirdwitch")))?;

    depart(&mut bob, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_session_that_changes_to_a_nickname_of_its_users_other_session_joins_it() -> TestResult {
    const LAPTOP: &str = "bob@localhost/laptop";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone) = room_with_bob(&suite)?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    let participant = |jid| item("none", "participant", jid);
    enter_as_participant(
        &mut laptop,
        LAPTOP,
        HAG,
        &[
            presence(FIRSTWITCH, LAPTOP, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, LAPTOP, &participant(None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(HAG, ALICE, &participant(Some(LAPTOP)), &[]))?;
    phone.expect_xml(&presence(HAG, BOB, &participant(None), &[]))?;

    laptop.send(&format!("<presence to='{THIRDWITCH}'/>"))?;
    let joined = |jid| renamed_item("none", "participant", jid, "thirdwitch");
    let left = |jid| item("none", "none", jid);
    laptop.expect_xml(&unavailable(THIRDWITCH, LAPTOP, &left(None), &[]))?;
    laptop.expect_xml(&unavailable(HAG, LAPTOP, &joined(None), &[303, 110]))?;
    laptop.expect_xml(&presence(THIRDWITCH, LAPTOP, &participant(None), &[110]))?;
    alice.expect_xml(&unavailable(HAG, ALICE, &left(Some(LAPTOP)), &[]))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &participant(Some(BOB)), &[]))?;
    phone.expect_xml(&unavailable(HAG, BOB, &left(None), &[]))?;
    phone.expect_xml(&presence(THIRDWITCH, BOB, &participant(None), &[110]))?;

    whisper(&mut alice, THIRDWITCH, &mut phone, BOB)?;
    laptop.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='chat' id='whisper' from='{FIRSTWITCH}' to='{LAPTOP}'><body>{BODY}</body><x xmlns='{MUC_USER}'/></message>"
    ))?;
    say(&mut alice, "joined")?;
    for (client, to) in [
        (&mut alice, ALICE),
        (&mut phone, BOB),
        (&mut laptop, LAPTOP),
    ] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "joined"))?;
    }

    depart(&mut laptop, THIRDWITCH, &mut [])?;
    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, phone, laptop] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn nicknames_that_differ_only_in_case_are_two_occupants() -> TestResult {
    const CAPITAL_HAG: &str = "room@conference.localhost/Hag";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    carol_enters(&mut carol, &mut alice, HAG)?;
    let participant = |jid| item("none", "participant", jid);
    enter_as_participant(
        &mut bob,
        BOB,
        CAPITAL_HAG,
        &[
            presence(FIRSTWITCH, BOB, &item("owner", "moderator", None), &[]),
            presence(HAG, BOB, &participant(None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(CAPITAL_HAG, ALICE, &participant(Some(BOB)), &[]))?;
    carol.expect_xml(&presence(CAPITAL_HAG, CAROL, &participant(None), &[]))?;

    whisper(&mut alice, CAPITAL_HAG, &mut bob, BOB)?;
    let kicked = |jid| changed("none", "none", jid, Some("firstwitch"), None);
    set_roles(&mut alice, "kick1", &role("hag", "none"))?;
    carol.expect_xml(&unavailable(HAG, CAROL, &kicked(None), &[110, 307]))?;
    bob.expect_xml(&unavailable(HAG, BOB, &kicked(None), &[307]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(HAG, ALICE, &kicked(Some(CAROL)), &[307]))?;
    say(&mut bob, "still-here")?;
    bob.expect_xml(&groupchat(CAPITAL_HAG, BOB, "still-here"))?;
    alice.expect_xml(&groupchat(CAPITAL_HAG, ALICE, "still-here"))?;

    set_roles(&mut alice, "kick2", &role("Hag", "none"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick2"))?;
    alice.expect_xml(&unavailable(CAPITAL_HAG, ALICE, &kicked(Some(BOB)), &[307]))?;
    bob.expect_xml(&unavailable(CAPITAL_HAG, BOB, &kicked(None), &[110, 307]))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn nicknames_of_only_invisible_characters_are_refused_and_deleted_characters_are_reported()
-> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for (id, nick) in [("space", "\u{200b}\u{a0}"), ("joiner", "\u{200d}")] {
        refused_join(&mut bob, id, &format!("{ROOM}/{nick}"))?;
        expect_refusal(&mut bob, &invalid_address(id, BOB))?;
    }
    for (id, nick) in [("hyphen", "\u{1806}"), ("spaces", " \u{1806} ")] {
        let occupant = format!("{ROOM}/{nick}");
        refused_join(&mut bob, id, &occupant)?;
        let malformed = stanza_error("modify", "jid-malformed");
        expect_refusal(&mut bob, &presence_refusal(id, &occupant, BOB, &malformed))?;
    }

    let participant = |jid| item("none", "participant", jid);
    for (asked, kept) in [
        ("wit\u{1806}ch", "witch"),
        ("\u{915}\u{94d}\u{200d}\u{937}", "\u{915}\u{94d}\u{937}"),
    ] {
        let occupant = format!("{ROOM}/{kept}");
        join(&mut bob, &format!("{ROOM}/{asked}"))?;
        bob.expect_xml(&presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        ))?;
        bob.expect_xml(&presence(&occupant, BOB, &participant(None), &[110, 210]))?;
        bob.expect_xml(&subject(ROOM, BOB))?;
        alice.expect_xml(&presence(&occupant, ALICE, &participant(Some(BOB)), &[]))?;
        depart(&mut bob, &occupant, &mut [&mut alice])?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_creator_with_an_adapted_nickname_gets_statuses_201_and_210() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let [asked, occupant] = ["\u{ff21}lice", "Alice"].map(|nick| format!("{ROOM}/{nick}"));

    join(&mut alice, &asked)?;
    alice.expect_xml(&presence(
        &occupant,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201, 210],
    ))?;
    alice.expect_xml(&subject(ROOM, ALICE))?;
    unlock(&mut alice, ALICE)?;

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            &occupant,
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

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, &occupant, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_nickname_at_the_resourcepart_limit_enters_and_one_past_it_is_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let [longest, too_long, grows] = ["n".repeat(1_023), "n".repeat(1_024), "\u{fdfa}".repeat(32)]
        .map(|nick| format!("{ROOM}/{nick}"));

    refused_join(&mut carol, "long", &too_long)?;
    expect_refusal(&mut carol, &invalid_address("long", CAROL))?;
    refused_join(&mut carol, "grows", &grows)?;
    let malformed = stanza_error("modify", "jid-malformed");
    expect_refusal(
        &mut carol,
        &presence_refusal("grows", &grows, CAROL, &malformed),
    )?;

    carol_enters(&mut carol, &mut alice, &longest)?;
    whisper(&mut alice, &longest, &mut carol, CAROL)?;

    depart(&mut carol, &longest, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    alice.close()
}

fn register_with(client: &mut Client, id: &str, form_types: &str, nick: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{REGISTER}'><x xmlns='{DATA}' type='submit'>{form_types}<field var='muc#register_roomnick' type='text-single'><value>{nick}</value></field></x></query></iq>"
    ))
}

#[test]
fn a_registration_whose_form_type_is_not_hidden_or_comes_twice_reserves_the_nickname() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    reserve(&mut alice, "member", &grant("member", "bob@localhost"))?;

    let visible =
        format!("<field var='FORM_TYPE' type='text-single'><value>{REGISTER_FORM}</value></field>");
    register_with(&mut bob, "visible", &visible, "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "visible"))?;
    ask_registration(&mut bob, ROOM, "registered1")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered1", Some("thirdwitch")))?;

    let twice = field("FORM_TYPE", &[REGISTER_FORM]).repeat(2);
    register_with(&mut bob, "twice", &twice, "oldhag")?;
    bob.expect_xml(&result_from(ROOM, BOB, "twice"))?;
    ask_registration(&mut bob, ROOM, "registered2")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered2", Some("oldhag")))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
