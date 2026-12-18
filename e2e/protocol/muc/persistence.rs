// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::affiliations::{
    admin_result, affiliate, ban, forbidden_join, grant, list_affiliation, registration_required,
};
use super::config::{
    DEFAULTS, MEMBERSONLY, MODERATEDROOM, PERSISTENTROOM, PROTECTED, PUBLICROOM, ROOMNAME, SECRET,
    Settings, field, form, notice_from, request_form_of, result_from, submit_to,
};
use super::moderation::{
    REASON, bob_enters_moderated_as_participant, bob_regraded, enter_as_visitor, iq_refusal,
    message_refusal, role, say, set_roles,
};
use super::nicknames::{
    ask_registration, ask_reserved, named, register, registration, reserved, taken, unregister,
};
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, DISCO_INFO, DISCO_ITEMS, FIRSTWITCH, MUC, MUC_OWNER,
    OTHER_HOST, ROOM, SECONDWITCH, SERVICE, THIRDWITCH, alice, create, depart, expect_delayed,
    expect_owner_gone, expect_refusal, groupchat, item, join, open, presence, presence_refusal,
    refused_join, stanza_error, stored_subject, subject, unavailable, user,
};

const SUBJECT: &str = "<subject>Fire Burn and Cauldron Bubble!</subject>";
const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
const FIFTHWITCH: &str = "room@conference.localhost/fifthwitch";
const DAVE: &str = "dave@localhost/cave";
const ERIN: &str = "erin@localhost/loom";

pub(super) fn persistent_room(alice: &mut Client, fields: &[String]) -> TestResult {
    create(alice, ALICE, FIRSTWITCH)?;
    let mut fields = fields.to_vec();
    fields.push(field(PERSISTENTROOM, &["1"]));
    submit_to(alice, ROOM, "persist", &fields)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "persist"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))
}

fn join_with_password(client: &mut Client, occupant: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))
}

fn destroy(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{MUC_OWNER}'><destroy/></query></iq>"
    ))?;
    client.expect_xml(&result_from(ROOM, ALICE, id))
}

pub(super) fn features(client: &mut Client) -> TestResult<Vec<String>> {
    client.send(&format!(
        "<iq type='get' to='{ROOM}' id='features'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let reply = client.receive()?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    Ok(reply
        .child(DISCO_INFO, "query")?
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var"))
        .map(str::to_owned)
        .collect())
}

/// Joins as a participant and expects to be the only occupant of an existing room.
fn enter_alone(client: &mut Client, real: &str, occupant: &str) -> TestResult {
    join(client, occupant)?;
    client.expect_xml(&presence(
        occupant,
        real,
        &item("none", "participant", None),
        &[110],
    ))
}

#[test]
fn persistent_room_keeps_owner_settings_and_subject_across_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(
        &mut alice,
        &[
            field(ROOMNAME, &["A Dark Cave"]),
            field(PUBLICROOM, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='subject'>{SUBJECT}</message>"
    ))?;
    alice.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='subject' from='{FIRSTWITCH}' to='{ALICE}'>{SUBJECT}</message>"
    ))?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='kept'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "kept"))?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send(&format!(
        "<iq type='get' to='{SERVICE}' id='rooms'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='rooms' from='{SERVICE}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'><item jid='{ROOM}' name='A Dark Cave'/></query></iq>"
    ))?;
    let features = features(&mut bob)?;
    for feature in ["muc_persistent", "muc_public", "muc_passwordprotected"] {
        assert!(features.iter().any(|var| var == feature), "{features:?}");
    }
    refused_join(&mut bob, "no-password", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "no-password",
            THIRDWITCH,
            BOB,
            &stanza_error("auth", "not-authorized"),
        ),
    )?;
    join_with_password(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    expect_delayed(&mut bob, ROOM, &stored_subject(FIRSTWITCH, BOB, SUBJECT))?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    join_with_password(&mut alice, FIRSTWITCH)?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    alice.expect_xml(&presence(
        FIRSTWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110],
    ))?;
    expect_delayed(
        &mut alice,
        ROOM,
        &stored_subject(FIRSTWITCH, ALICE, SUBJECT),
    )?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    request_form_of(&mut alice, ROOM, "settings")?;
    alice.expect_xml(&form(
        ROOM,
        ALICE,
        "settings",
        &Settings {
            name: "A Dark Cave",
            public: "1",
            persistent: "1",
            protected: "1",
            secret: "cauldronburn",
            ..DEFAULTS
        },
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [&mut bob])?;
    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn persistent_room_stopped_with_occupants_comes_back_empty_with_its_owner_and_subject() -> TestResult
{
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(
        &mut alice,
        &[field(ROOMNAME, &["A Dark Cave"]), field(PUBLICROOM, &["1"])],
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='subject'>{SUBJECT}</message>"
    ))?;
    alice.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='subject' from='{FIRSTWITCH}' to='{ALICE}'>{SUBJECT}</message>"
    ))?;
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
    expect_delayed(&mut bob, ROOM, &stored_subject(FIRSTWITCH, BOB, SUBJECT))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    std::thread::scope(|scope| -> TestResult {
        let stopped = scope.spawn(|| suite.stop().map_err(|error| error.to_string()));
        alice.expect_xml(&unavailable(
            FIRSTWITCH,
            ALICE,
            &item("owner", "none", Some(ALICE)),
            &[110, 332],
        ))?;
        alice.expect_stream_error("system-shutdown")?;
        bob.expect_xml(&unavailable(
            THIRDWITCH,
            BOB,
            &item("none", "none", None),
            &[110, 332],
        ))?;
        bob.expect_stream_error("system-shutdown")?;
        stopped.join().map_err(|_| "shutdown thread panicked")??;
        Ok(())
    })?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send(&format!(
        "<iq type='get' to='{SERVICE}' id='rooms'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='rooms' from='{SERVICE}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'><item jid='{ROOM}' name='A Dark Cave'/></query></iq>"
    ))?;
    enter_alone(&mut bob, BOB, THIRDWITCH)?;
    expect_delayed(&mut bob, ROOM, &stored_subject(FIRSTWITCH, BOB, SUBJECT))?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    join(&mut alice, FIRSTWITCH)?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    alice.expect_xml(&presence(
        FIRSTWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110],
    ))?;
    expect_delayed(
        &mut alice,
        ROOM,
        &stored_subject(FIRSTWITCH, ALICE, SUBJECT),
    )?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [&mut bob])?;
    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn persistent_moderated_room_admits_a_newcomer_as_visitor_after_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(&mut alice, &[field(MODERATEDROOM, &["1"])])?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let features = features(&mut bob)?;
    assert!(
        features.iter().any(|var| var == "muc_moderated"),
        "{features:?}"
    );
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "visitor", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='unheard'><body>{BODY}</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='unheard' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("auth", "forbidden")
        ),
    )?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;
    Ok(())
}

#[test]
fn persistent_room_survives_the_last_leave() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(&mut alice, &[])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;

    let features = features(&mut bob)?;
    assert!(
        features.iter().any(|var| var == "muc_persistent"),
        "{features:?}"
    );
    assert!(
        !features.iter().any(|var| var == "muc_temporary"),
        "{features:?}"
    );
    enter_alone(&mut bob, BOB, THIRDWITCH)?;
    bob.expect_xml(&subject(ROOM, BOB))?;

    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn unpersisting_an_empty_room_removes_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(&mut alice, &[])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;

    submit_to(
        &mut alice,
        ROOM,
        "unpersist",
        &[field(PERSISTENTROOM, &["0"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "unpersist"))?;
    create(&mut bob, BOB, THIRDWITCH)?;

    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn destroying_a_persistent_room_removes_it_across_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    destroy(&mut alice, "begone")?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    create(&mut bob, BOB, THIRDWITCH)?;
    bob.close()?;
    Ok(())
}

#[test]
fn deleting_an_account_destroys_its_room_on_another_hosts_conference_domain() -> TestResult {
    const ROOM: &str = "room@conference.other.localhost";
    const FIRSTWITCH: &str = "room@conference.other.localhost/firstwitch";
    const THIRDWITCH: &str = "room@conference.other.localhost/thirdwitch";
    let mut suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['disco']\n[hosts.'other.localhost']\nextensions=['disco', 'muc']\n{OTHER_HOST}"
    ))?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "persist",
        &[field(PERSISTENTROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "persist"))?;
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
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;

    suite.delete_account("alice")?;
    expect_owner_gone(&mut bob, &[(FIRSTWITCH, THIRDWITCH)], BOB, |xml| xml)?;
    drop(alice);
    bob.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    create(&mut bob, BOB, THIRDWITCH)?;
    bob.close()?;
    Ok(())
}

#[test]
fn persistent_members_only_room_admits_only_members_after_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for name in ["bob", "carol"] {
        suite.create_account(name, PASSWORD)?;
    }
    persistent_room(&mut alice, &[field(MEMBERSONLY, &["1"])])?;
    affiliate(&mut alice, "member1", &grant("member", "carol@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let features = features(&mut bob)?;
    assert!(
        features.iter().any(|var| var == "muc_membersonly"),
        "{features:?}"
    );
    assert!(
        !features.iter().any(|var| var == "muc_open"),
        "{features:?}"
    );
    refused_join(&mut bob, "stranger1", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &registration_required("stranger1", THIRDWITCH, BOB),
    )?;
    let mut carol = suite.connect("carol", PASSWORD, "tablet")?;
    join(&mut carol, SECONDWITCH)?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("member", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;

    depart(&mut carol, SECONDWITCH, &mut [])?;
    carol.close()?;
    bob.close()
}

#[test]
fn ban_survives_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for name in ["bob", "carol", "dave", "erin"] {
        suite.create_account(name, PASSWORD)?;
    }
    persistent_room(&mut alice, &[field(MODERATEDROOM, &["1"])])?;
    let banned = ban("bob@localhost", REASON);
    affiliate(
        &mut alice,
        "entries",
        &[
            banned.as_str(),
            &grant("member", "carol@localhost"),
            &grant("admin", "dave@localhost"),
            &ban("erin@localhost", REASON),
        ]
        .concat(),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "entries"))?;
    affiliate(&mut alice, "lift", &grant("none", "erin@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "lift"))?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    refused_join(&mut bob, "banned", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("banned", THIRDWITCH, BOB))?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    list_affiliation(&mut alice, "bans", "outcast", None)?;
    alice.expect_xml(&admin_result("bans", ALICE, &banned))?;

    let mut carol = suite.connect("carol", PASSWORD, "tablet")?;
    join(&mut carol, SECONDWITCH)?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("member", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    depart(&mut carol, SECONDWITCH, &mut [])?;
    let mut dave = suite.connect("dave", PASSWORD, "cave")?;
    join(&mut dave, FOURTHWITCH)?;
    dave.expect_xml(&presence(
        FOURTHWITCH,
        DAVE,
        &item("admin", "moderator", Some(DAVE)),
        &[110],
    ))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    depart(&mut dave, FOURTHWITCH, &mut [])?;
    let mut erin = suite.connect("erin", PASSWORD, "loom")?;
    join(&mut erin, FIFTHWITCH)?;
    erin.expect_xml(&presence(
        FIFTHWITCH,
        ERIN,
        &item("none", "visitor", None),
        &[110],
    ))?;
    erin.expect_xml(&subject(ROOM, ERIN))?;
    depart(&mut erin, FIFTHWITCH, &mut [])?;

    for mut client in [alice, bob, carol, dave, erin] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn room_made_persistent_keeps_its_lists() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    affiliate(&mut alice, "ban", &ban("bob@localhost", REASON))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban"))?;
    submit_to(
        &mut alice,
        ROOM,
        "persist",
        &[field(PERSISTENTROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "persist"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    refused_join(&mut bob, "banned", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("banned", THIRDWITCH, BOB))?;
    bob.close()
}

#[test]
fn destroyed_room_leaves_no_lists() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "ban", &ban("bob@localhost", REASON))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    destroy(&mut alice, "begone")?;
    persistent_room(&mut alice, &[])?;
    alice.close()?;

    suite.restart()?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    list_affiliation(&mut alice, "destroyed", "outcast", None)?;
    alice.expect_xml(&admin_result("destroyed", ALICE, ""))?;

    join(&mut alice, FIRSTWITCH)?;
    alice.expect_xml(&presence(
        FIRSTWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110],
    ))?;
    alice.expect_xml(&subject(ROOM, ALICE))?;
    affiliate(&mut alice, "ban", &ban("bob@localhost", REASON))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    submit_to(
        &mut alice,
        ROOM,
        "unpersist",
        &[field(PERSISTENTROOM, &["0"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "unpersist"))?;
    persistent_room(&mut alice, &[])?;
    alice.close()?;

    suite.restart()?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    list_affiliation(&mut alice, "ended", "outcast", None)?;
    alice.expect_xml(&admin_result("ended", ALICE, ""))?;
    alice.close()
}

#[test]
fn deleted_account_stays_forgotten_after_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("dave", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    let admin = grant("admin", "dave@localhost");
    affiliate(&mut alice, "admin", &admin)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "admin"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;

    suite.delete_account("dave")?;
    alice.close()?;
    suite.restart()?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    list_affiliation(&mut alice, "admins", "admin", None)?;
    alice.expect_xml(&admin_result("admins", ALICE, ""))?;
    alice.close()
}

#[test]
fn reserved_nicknames_of_a_member_and_an_owner_survive_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for name in ["bob", "carol"] {
        suite.create_account(name, PASSWORD)?;
    }
    persistent_room(&mut alice, &[])?;
    let owner = named("owner", "alice@localhost", "firstwitch");
    let member = named("member", "bob@localhost", "thirdwitch");
    affiliate(&mut alice, "reserve", &format!("{owner}{member}"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "reserve"))?;
    alice.close()?;

    suite.restart()?;
    let mut carol = suite.connect("carol", PASSWORD, "tablet")?;
    for (id, occupant) in [("owner", FIRSTWITCH), ("member", THIRDWITCH)] {
        refused_join(&mut carol, id, occupant)?;
        expect_refusal(&mut carol, &taken(id, occupant, CAROL))?;
    }
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    ask_reserved(&mut bob, ROOM, "mine")?;
    bob.expect_xml(&reserved(ROOM, BOB, "mine", Some("thirdwitch")))?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    for (affiliation, content) in [("owner", owner), ("member", member)] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, &content))?;
    }
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("member", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

fn expect_owners(client: &mut Client, real: &str, id: &str, owners: &[&str]) -> TestResult {
    list_affiliation(client, id, "owner", None)?;
    let owners: String = owners.iter().map(|jid| grant("owner", jid)).collect();
    client.expect_xml(&admin_result(id, real, &owners))
}

#[test]
fn co_owners_survive_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "owner", &grant("owner", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owner"))?;
    alice.close()?;

    suite.restart()?;
    for (name, resource, real, occupant) in [
        ("alice", "desk", ALICE, FIRSTWITCH),
        ("bob", "phone", BOB, THIRDWITCH),
    ] {
        let mut client = suite.connect(name, PASSWORD, resource)?;
        join(&mut client, occupant)?;
        client.expect_xml(&presence(
            occupant,
            real,
            &item("owner", "moderator", Some(real)),
            &[110],
        ))?;
        client.expect_xml(&subject(ROOM, real))?;
        submit_to(&mut client, ROOM, name, &[field(ROOMNAME, &[name])])?;
        client.expect_xml(&result_from(ROOM, real, name))?;
        client.expect_xml(&notice_from(ROOM, real))?;
        expect_owners(
            &mut client,
            real,
            "owners",
            &["alice@localhost", "bob@localhost"],
        )?;
        depart(&mut client, occupant, &mut [])?;
        client.close()?;
    }
    Ok(())
}

#[test]
fn deleting_a_co_owner_keeps_the_room() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "owner", &grant("owner", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owner"))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()?;

    suite.delete_account("alice")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    expect_owners(&mut bob, BOB, "owners1", &["bob@localhost"])?;
    bob.close()?;
    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    expect_owners(&mut bob, BOB, "owners2", &["bob@localhost"])?;
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;

    suite.delete_account("bob")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut carol, CAROL, SECONDWITCH)?;
    carol.close()
}

#[test]
fn a_registration_and_a_release_survive_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    suite.create_account("carol", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "member", &grant("member", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member"))?;
    for (client, real, nick) in [
        (&mut alice, ALICE, "firstwitch"),
        (&mut bob, BOB, "thirdwitch"),
    ] {
        register(client, ROOM, "register", nick)?;
        client.expect_xml(&result_from(ROOM, real, "register"))?;
        client.close()?;
    }

    suite.restart()?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut carol = suite.connect("carol", PASSWORD, "tablet")?;
    ask_reserved(&mut bob, ROOM, "node")?;
    bob.expect_xml(&reserved(ROOM, BOB, "node", Some("thirdwitch")))?;
    refused_join(&mut carol, "taken1", THIRDWITCH)?;
    expect_refusal(&mut carol, &taken("taken1", THIRDWITCH, CAROL))?;
    enter_alone(&mut carol, CAROL, SECONDWITCH)?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    carol.send(&format!("<presence to='{THIRDWITCH}' id='taken2'/>"))?;
    expect_refusal(
        &mut carol,
        &format!(
            "<presence xmlns='{CLIENT}' type='error' id='taken2' from='{THIRDWITCH}' to='{CAROL}'>{}</presence>",
            stanza_error("cancel", "conflict")
        ),
    )?;
    depart(&mut carol, SECONDWITCH, &mut [])?;
    for (client, real, nick) in [
        (&mut alice, ALICE, "firstwitch"),
        (&mut bob, BOB, "thirdwitch"),
    ] {
        ask_registration(client, ROOM, "registered")?;
        client.expect_xml(&registration(ROOM, real, "registered", Some(nick)))?;
        unregister(client, ROOM, "release")?;
        client.expect_xml(&result_from(ROOM, real, "release"))?;
    }
    enter_alone(&mut carol, CAROL, THIRDWITCH)?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    depart(&mut carol, THIRDWITCH, &mut [])?;
    for client in [&mut alice, &mut bob, &mut carol] {
        client.close()?;
    }

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    ask_registration(&mut bob, ROOM, "released")?;
    bob.expect_xml(&registration(ROOM, BOB, "released", None))?;
    let mut carol = suite.connect("carol", PASSWORD, "tablet")?;
    enter_alone(&mut carol, CAROL, FIRSTWITCH)?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    depart(&mut carol, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()
}

#[test]
fn a_persistent_room_refuses_a_second_write_of_one_user_within_10_seconds() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    persistent_room(&mut alice, &[])?;
    let members = grant("member", "bob@localhost") + &grant("member", "carol@localhost");
    affiliate(&mut alice, "members", &members)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "members"))?;

    register(&mut bob, ROOM, "register1", "thirdwitch")?;
    bob.expect_xml(&result_from(ROOM, BOB, "register1"))?;
    register(&mut bob, ROOM, "register2", "hag")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("register2", BOB, "wait", "resource-constraint"),
    )?;
    ask_registration(&mut bob, ROOM, "registered")?;
    bob.expect_xml(&registration(ROOM, BOB, "registered", Some("thirdwitch")))?;
    register(&mut carol, ROOM, "register3", "secondwitch")?;
    carol.expect_xml(&result_from(ROOM, CAROL, "register3"))?;

    for id in ["subject1", "subject2"] {
        alice.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='{id}'>{SUBJECT}</message>"
        ))?;
    }
    alice.expect_xml(&format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='subject1' from='{FIRSTWITCH}' to='{ALICE}'>{SUBJECT}</message>"
    ))?;
    expect_refusal(
        &mut alice,
        &message_refusal("subject2", ALICE, "wait", "resource-constraint"),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn remembered_voice_is_lost_when_the_server_restarts() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(&mut alice, &[field(MODERATEDROOM, &["1"])])?;
    enter_as_visitor(&mut alice, &mut bob)?;
    set_roles(&mut alice, "voice1", &role("thirdwitch", "participant"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "voice1"))?;
    bob_regraded(&mut alice, &mut bob, &mut [], "participant")?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    bob_enters_moderated_as_participant(&mut alice, &mut bob)?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()?;

    suite.restart()?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "visitor", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    say(&mut bob, "silenced")?;
    expect_refusal(
        &mut bob,
        &message_refusal("silenced", BOB, "auth", "forbidden"),
    )?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()
}
