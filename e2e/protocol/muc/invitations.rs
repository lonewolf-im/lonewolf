// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use crate::support::federation::workflow::available;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

use super::super::carbons::{copy, enable};
use super::super::offline::receive_stored;
use super::affiliations::{
    admin_result, affiliate, grant, list_affiliation, members_only_room, registration_required,
};
use super::config::{
    MEMBERSONLY, PROTECTED, SECRET, field, join_with_password, notice_from, result_from, submit_to,
};
use super::moderation::{changed, message_refusal, role, set_roles};
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, MUC_USER, ROOM, SECONDWITCH, SERVICE, THIRDWITCH,
    alice, assert_refusal, block, create, depart, groupchat, item, join, open, presence,
    room_with_bob, stanza_error, subject, user,
};

const DAVE: &str = "dave@localhost/cave";
const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
const REASON: &str = "Hey Hecate, this is the place for all good witches!";
const THREAD: &str = "e0ffe42b28561960c6b12b944a092794b9683a38";
const OFFLINE: &str = "urn:lonewolf:test:offline";

pub(super) fn invite_in(client: &mut Client, room: &str, id: &str, invites: &str) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{MUC_USER}'>{invites}</x></message>"
    ))
}

pub(super) fn decline_in(
    client: &mut Client,
    room: &str,
    id: &str,
    inviter: &str,
    reason: &str,
) -> TestResult {
    client.send(&format!(
        "<message to='{room}' id='{id}'><x xmlns='{MUC_USER}'><decline to='{inviter}'><reason>{reason}</reason></decline></x></message>"
    ))
}

/// The payload of a direct invitation with every attribute that XEP-0249 defines.
pub(super) fn direct_invitation(room: &str) -> String {
    format!(
        "<x xmlns='jabber:x:conference' jid='{room}' password='cauldronburn' reason='{REASON}' continue='true' thread='{THREAD}'/>"
    )
}

/// A message from `room` to a bare JID with the given `muc#user` content.
pub(super) fn from_room(room: &str, to: &str, id: &str, content: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' from='{room}' to='{to}' id='{id}'><x xmlns='{MUC_USER}'>{content}</x></message>"
    )
}

/// The answer to an invitation request that the budget of the room or of the sender does not cover.
pub(super) fn budget_refusal(room: &str, to: &str, id: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='error' id='{id}' from='{room}' to='{to}'>{}</message>",
        stanza_error("wait", "resource-constraint")
    )
}

#[test]
fn an_invitee_enters_a_protected_members_only_room_that_refuses_others() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    available(&mut dave, "dave@localhost", "cave")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "create2",
        &[
            field(MEMBERSONLY, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;

    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &format!("<invite to='dave@localhost/cave'><reason>{REASON}</reason></invite>"),
    )?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv1",
        &format!(
            "<invite from='alice@localhost'><reason>{REASON}</reason></invite><password>cauldronburn</password>"
        ),
    ))?;

    join_with_password(&mut dave, FOURTHWITCH, "enter1", "cauldronburn")?;
    dave.expect_xml(&presence(
        FIRSTWITCH,
        DAVE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    dave.expect_xml(&presence(
        FOURTHWITCH,
        DAVE,
        &item("member", "participant", None),
        &[110],
    ))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(
        FOURTHWITCH,
        ALICE,
        &item("member", "participant", Some(DAVE)),
        &[],
    ))?;

    join_with_password(&mut carol, SECONDWITCH, "stranger1", "cauldronburn")?;
    assert_refusal(
        carol.receive()?,
        &registration_required("stranger1", SECONDWITCH, CAROL),
    )?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    dave.close()?;
    alice.close()
}

#[test]
fn a_participant_invites_only_once_the_owner_allows_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    invite_in(&mut bob, ROOM, "inv1", "<invite to='dave@localhost'/>")?;
    assert_refusal(
        bob.receive()?,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='inv1' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("auth", "forbidden")
        ),
    )?;

    submit_to(
        &mut alice,
        ROOM,
        "allow1",
        &[field("muc#roomconfig_allowinvites", &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "allow1"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    invite_in(&mut bob, ROOM, "inv2", "<invite to='dave@localhost'/>")?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv2",
        "<invite from='bob@localhost'/>",
    ))?;
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, ""))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_user_who_spends_the_invitation_budget_in_two_rooms_is_refused_in_both() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let cauldron = "cauldron@conference.localhost";
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    submit_to(
        &mut alice,
        ROOM,
        "allow1",
        &[field("muc#roomconfig_allowinvites", &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "allow1"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    bob.expect_xml(&notice_from(ROOM, BOB))?;
    create(&mut alice, ALICE, &format!("{cauldron}/firstwitch"))?;
    submit_to(&mut alice, cauldron, "create2", &[])?;
    alice.expect_xml(&result_from(cauldron, ALICE, "create2"))?;

    let sixteen = "<invite to='dave@localhost'/>".repeat(16);
    for (room, id) in [(ROOM, "inv1"), (cauldron, "inv2")] {
        invite_in(&mut alice, room, id, &sixteen)?;
        for _ in 0..16 {
            dave.expect_xml(&from_room(
                room,
                "dave@localhost",
                id,
                "<invite from='alice@localhost'/>",
            ))?;
        }
    }
    for (room, id) in [(ROOM, "inv3"), (cauldron, "inv4")] {
        invite_in(&mut alice, room, id, &sixteen)?;
        assert_refusal(alice.receive()?, &budget_refusal(room, ALICE, id))?;
    }
    invite_in(&mut bob, ROOM, "inv5", "<invite to='dave@localhost'/>")?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv5",
        "<invite from='bob@localhost'/>",
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn one_request_invites_two_users_and_a_decline_reaches_the_inviter_once() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    available(&mut alice, "alice@localhost", "desk")?;
    available(&mut dave, "dave@localhost", "cave")?;
    available(&mut carol, "carol@localhost", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let busy = "Sorry, too busy right now.";
    let not_found = |id: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{DAVE}'>{}</message>",
            stanza_error("cancel", "item-not-found")
        )
    };
    decline_in(&mut dave, ROOM, "dec0", "alice@localhost", busy)?;
    assert_refusal(dave.receive()?, &not_found("dec0"))?;

    let both = "This coven needs both dave and carol.";
    let invite = |to: &str| {
        format!("<invite to='{to}'><reason>{both}</reason><continue thread='{THREAD}'/></invite>")
    };
    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &(invite("dave@localhost") + &invite("carol@localhost/tablet")),
    )?;
    let received = format!(
        "<invite from='alice@localhost'><reason>{both}</reason><continue thread='{THREAD}'/></invite>"
    );
    dave.expect_xml(&from_room(ROOM, "dave@localhost", "inv1", &received))?;
    carol.expect_xml(&from_room(ROOM, "carol@localhost", "inv1", &received))?;

    decline_in(&mut dave, ROOM, "dec1", "alice@localhost", busy)?;
    alice.expect_xml(&from_room(
        ROOM,
        "alice@localhost",
        "dec1",
        &format!("<decline from='dave@localhost'><reason>{busy}</reason></decline>"),
    ))?;
    decline_in(&mut dave, ROOM, "dec2", "alice@localhost", busy)?;
    assert_refusal(dave.receive()?, &not_found("dec2"))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    dave.close()?;
    alice.close()
}

fn await_stored(client: &mut Client, count: &str) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        client.send(&format!(
            "<iq type='get' id='inspect'><query xmlns='{OFFLINE}'/></iq>"
        ))?;
        let reply = client.receive()?;
        reply.assert_name(CLIENT, "iq");
        let stored = reply
            .child(OFFLINE, "query")?
            .attribute("count")
            .ok_or("missing backlog count")?;
        if stored == count {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("the offline backlog never held {count} messages").into());
        }
    }
}

#[test]
fn an_offline_invitee_receives_the_invitation_on_its_next_login() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc', 'offline', 'test-offline-inspect'")?;
    suite.create_account("dave", PASSWORD)?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &format!("<invite to='dave@localhost'><reason>{REASON}</reason></invite>"),
    )?;

    let mut dave = suite.connect("dave", PASSWORD, "cave")?;
    await_stored(&mut dave, "1")?;
    available(&mut dave, "dave@localhost", "cave")?;
    receive_stored(
        &mut dave,
        &from_room(
            ROOM,
            "dave@localhost",
            "inv1",
            &format!("<invite from='alice@localhost'><reason>{REASON}</reason></invite>"),
        ),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    alice.close()
}

#[test]
fn a_direct_invitation_reaches_a_local_contact_unchanged() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    let invitation = direct_invitation("darkcave@macbeth.shakespeare.lit");
    alice.send(&format!(
        "<message to='dave@localhost' id='direct1'>{invitation}</message>"
    ))?;
    dave.expect_xml(&format!(
        "<message xmlns='{CLIENT}' from='{ALICE}' to='dave@localhost' id='direct1'>{invitation}</message>"
    ))?;
    dave.close()?;
    alice.close()
}

#[test]
fn a_direct_invitation_is_copied_to_the_contacts_other_resource() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'carbons'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut phone = suite.connect("dave", PASSWORD, "phone")?;
    available(&mut dave, "dave@localhost", "cave")?;
    enable(&mut phone, "dave@localhost/phone")?;
    let invitation = direct_invitation("darkcave@macbeth.shakespeare.lit");
    alice.send(&format!(
        "<message to='{DAVE}' id='direct1'>{invitation}</message>"
    ))?;
    let received = format!(
        "<message xmlns='{CLIENT}' from='{ALICE}' to='{DAVE}' id='direct1'>{invitation}</message>"
    );
    dave.expect_xml(&received)?;
    copy(
        &mut phone,
        "dave@localhost/phone",
        "received",
        "",
        &received,
    )?;
    phone.close()?;
    dave.close()?;
    alice.close()
}

#[test]
fn a_direct_invitation_waits_for_an_offline_contact() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'offline', 'test-offline-inspect'")?;
    suite.create_account("dave", PASSWORD)?;
    let mut alice = alice(&suite)?;
    let invitation = direct_invitation("darkcave@macbeth.shakespeare.lit");
    alice.send(&format!(
        "<message to='dave@localhost' id='direct1'>{invitation}</message>"
    ))?;

    let mut dave = suite.connect("dave", PASSWORD, "cave")?;
    await_stored(&mut dave, "1")?;
    available(&mut dave, "dave@localhost", "cave")?;
    receive_stored(
        &mut dave,
        &format!(
            "<message xmlns='{CLIENT}' from='{ALICE}' to='dave@localhost' id='direct1'>{invitation}</message>"
        ),
    )?;
    dave.close()?;
    alice.close()
}

#[test]
fn a_mediated_invitation_to_a_bare_jid_reaches_each_carbons_session_once() -> TestResult {
    const BOB_DESK: &str = "bob@localhost/desk";
    let suite = C2sSuite::with_extensions("'disco', 'carbons', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut bob_desk = suite.connect("bob", PASSWORD, "desk")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enable(&mut bob, BOB)?;
    enable(&mut bob_desk, BOB_DESK)?;
    let available_with = |full: &str, priority: u8| {
        format!(
            "<presence xmlns='{CLIENT}' from='{full}' to='bob@localhost'><priority>{priority}</priority></presence>"
        )
    };
    bob_desk.send("<presence><priority>5</priority></presence>")?;
    bob_desk.expect_xml(&available_with(BOB_DESK, 5))?;
    bob.send("<presence><priority>1</priority></presence>")?;
    bob.expect_xml(&available_with(BOB_DESK, 5))?;
    bob.expect_xml(&available_with(BOB, 1))?;
    bob_desk.expect_xml(&available_with(BOB, 1))?;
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

    invite_in(
        &mut alice,
        ROOM,
        "inv1",
        &format!("<invite to='bob@localhost'><reason>{REASON}</reason></invite>"),
    )?;
    let invitation = from_room(
        ROOM,
        "bob@localhost",
        "inv1",
        &format!("<invite from='alice@localhost'><reason>{REASON}</reason></invite>"),
    );
    bob_desk.expect_xml(&invitation)?;
    copy(&mut bob, BOB, "received", "", &invitation)?;
    barrier(&mut bob_desk)?;
    barrier(&mut bob)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob_desk.close()?;
    bob.expect_xml(&format!(
        "<presence xmlns='{CLIENT}' type='unavailable' from='{BOB_DESK}' to='bob@localhost'/>"
    ))?;
    bob.close()?;
    alice.close()
}

fn say_after(client: &mut Client, room: &str, real: &str, occupant: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{room}' id='{id}'><body>{BODY}</body></message>"
    ))?;
    client.expect_xml(&groupchat(occupant, real, id))
}

#[test]
fn a_user_who_blocked_the_room_gets_no_invitation_and_the_inviter_cannot_tell() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'blocking', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut carol, "carol@localhost", "tablet")?;
    available(&mut dave, "dave@localhost", "cave")?;
    block(&mut dave, DAVE, "block", ROOM)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for (id, invitee) in [("inv1", "carol@localhost"), ("inv2", "dave@localhost")] {
        invite_in(&mut alice, ROOM, id, &format!("<invite to='{invitee}'/>"))?;
        say_after(&mut alice, ROOM, ALICE, FIRSTWITCH, &format!("after-{id}"))?;
    }
    carol.expect_xml(&from_room(
        ROOM,
        "carol@localhost",
        "inv1",
        "<invite from='alice@localhost'/>",
    ))?;
    barrier(&mut carol)?;
    barrier(&mut dave)?;
    suite.wait_for_metric("lonewolf_muc_invitations_total{outcome=\"sent\"} 2")?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    alice.close()
}

#[test]
fn a_user_who_blocked_the_conference_domain_gets_no_invitation_from_any_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'blocking', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut carol, "carol@localhost", "tablet")?;
    available(&mut dave, "dave@localhost", "cave")?;
    block(&mut dave, DAVE, "block", SERVICE)?;
    let cauldron = "cauldron@conference.localhost";
    let witch = "cauldron@conference.localhost/firstwitch";
    open(&mut alice, ALICE, FIRSTWITCH)?;
    create(&mut alice, ALICE, witch)?;
    submit_to(&mut alice, cauldron, "create2", &[])?;
    alice.expect_xml(&result_from(cauldron, ALICE, "create2"))?;

    for (room, occupant) in [(ROOM, FIRSTWITCH), (cauldron, witch)] {
        for (id, invitee) in [("inv1", "carol@localhost"), ("inv2", "dave@localhost")] {
            invite_in(&mut alice, room, id, &format!("<invite to='{invitee}'/>"))?;
            say_after(&mut alice, room, ALICE, occupant, &format!("after-{id}"))?;
        }
        carol.expect_xml(&from_room(
            room,
            "carol@localhost",
            "inv1",
            "<invite from='alice@localhost'/>",
        ))?;
    }
    barrier(&mut carol)?;
    barrier(&mut dave)?;
    suite.wait_for_metric("lonewolf_muc_invitations_total{outcome=\"sent\"} 4")?;

    depart(&mut alice, witch, &mut [])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    alice.close()
}

#[test]
fn a_user_who_blocked_only_the_inviter_still_gets_the_rooms_invitation() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'blocking', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    block(&mut dave, DAVE, "block", "alice@localhost")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    invite_in(&mut alice, ROOM, "inv1", "<invite to='dave@localhost'/>")?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv1",
        "<invite from='alice@localhost'/>",
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    alice.close()
}

fn allow_invitations(alice: &mut Client, bob: &mut Client) -> TestResult {
    submit_to(
        alice,
        ROOM,
        "allow1",
        &[field("muc#roomconfig_allowinvites", &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "allow1"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    bob.expect_xml(&notice_from(ROOM, BOB))
}

#[test]
fn a_member_of_a_members_only_room_cannot_invite_until_the_owner_allows_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    let bob_member = grant("member", "bob@localhost");
    members_only_room(&mut alice, &[], &bob_member)?;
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

    invite_in(&mut bob, ROOM, "inv1", "<invite to='dave@localhost'/>")?;
    assert_refusal(
        bob.receive()?,
        &message_refusal("inv1", BOB, "auth", "forbidden"),
    )?;
    barrier(&mut dave)?;
    list_affiliation(&mut alice, "members1", "member", None)?;
    alice.expect_xml(&admin_result("members1", ALICE, &bob_member))?;

    allow_invitations(&mut alice, &mut bob)?;
    invite_in(&mut bob, ROOM, "inv2", "<invite to='dave@localhost'/>")?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv2",
        "<invite from='bob@localhost'/>",
    ))?;
    list_affiliation(&mut alice, "members2", "member", None)?;
    alice.expect_xml(&admin_result(
        "members2",
        ALICE,
        &[bob_member, grant("member", "dave@localhost")].concat(),
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_moderator_without_an_affiliation_cannot_invite_until_the_owner_allows_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    set_roles(&mut alice, "mod1", &role("thirdwitch", "moderator"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    let moderator = changed("none", "moderator", Some(BOB), Some("firstwitch"), None);
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &moderator, &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &moderator, &[110]))?;

    invite_in(&mut bob, ROOM, "inv1", "<invite to='dave@localhost'/>")?;
    assert_refusal(
        bob.receive()?,
        &message_refusal("inv1", BOB, "auth", "forbidden"),
    )?;
    barrier(&mut dave)?;

    allow_invitations(&mut alice, &mut bob)?;
    invite_in(&mut bob, ROOM, "inv2", "<invite to='dave@localhost'/>")?;
    dave.expect_xml(&from_room(
        ROOM,
        "dave@localhost",
        "inv2",
        "<invite from='bob@localhost'/>",
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_new_member_of_a_protected_members_only_room_is_invited_with_the_password() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "create2",
        &[
            field(MEMBERSONLY, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;

    affiliate(&mut alice, "member1", &grant("member", "dave@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;
    dave.expect_xml(&format!(
        "<message xmlns='{CLIENT}' from='{ROOM}' to='dave@localhost'><x xmlns='{MUC_USER}'><invite from='alice@localhost'/><password>cauldronburn</password></x></message>"
    ))?;

    join_with_password(&mut dave, FOURTHWITCH, "enter1", "cauldronburn")?;
    dave.expect_xml(&presence(
        FIRSTWITCH,
        DAVE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    let member = |jid| item("member", "participant", jid);
    dave.expect_xml(&presence(FOURTHWITCH, DAVE, &member(None), &[110]))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &member(Some(DAVE)), &[]))?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    alice.close()
}
