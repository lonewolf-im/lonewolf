// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::{
    ALICE, ALICE_PHONE, BOB, CLIENT, FIRSTWITCH, MUC_OWNER, MUC_USER, ROOM, SECONDWITCH,
    THIRDWITCH, alice, create, depart, enter_as_participant, expect_refusal, groupchat, item, join,
    open, presence, presence_refusal, refused_join, room_with_bob, stanza_error, subject, user,
};

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const SIZES: [&str; 6] = ["10", "20", "30", "50", "100", "200"];

pub(super) struct Settings<'a> {
    pub(super) changesubject: &'a str,
    pub(super) allowpm: &'a str,
    pub(super) maxusers: &'a str,
    pub(super) maxhistoryfetch: &'a str,
}

pub(super) const DEFAULTS: Settings<'static> = Settings {
    changesubject: "0",
    allowpm: "anyone",
    maxusers: "none",
    maxhistoryfetch: "20",
};

fn option(label: &str, value: &str) -> String {
    format!("<option label='{label}'><value>{value}</value></option>")
}

/// The configuration form of `room` for the default service limits, with `settings` as the current values.
pub(super) fn form(room: &str, to: &str, id: &str, settings: &Settings<'_>) -> String {
    let allowpm = [
        ("Anyone", "anyone"),
        ("Anyone with Voice", "participants"),
        ("Moderators Only", "moderators"),
        ("Nobody", "none"),
    ]
    .iter()
    .map(|(label, value)| option(label, value))
    .collect::<String>();
    let maxusers = SIZES
        .iter()
        .map(|size| option(size, size))
        .chain([option("None", "none")])
        .collect::<String>();
    let (local, _) = room.split_once('@').unwrap_or((room, ""));
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{MUC_OWNER}'><x xmlns='{DATA}' type='form'>\
<title>Configuration for \"{local}\" Room</title>\
<field type='hidden' var='FORM_TYPE'><value>{ROOMCONFIG}</value></field>\
<field label='Allow Occupants to Change Subject?' type='boolean' var='muc#roomconfig_changesubject'><value>{}</value></field>\
<field label='Who Can Send Private Messages?' type='list-single' var='muc#roomconfig_allowpm'><value>{}</value>{allowpm}</field>\
<field label='Maximum Number of Occupants' type='list-single' var='muc#roomconfig_maxusers'><value>{}</value>{maxusers}</field>\
<field label='Maximum Number of History Messages Returned by Room' type='text-single' var='muc#maxhistoryfetch'><value>{}</value></field>\
</x></query></iq>",
        settings.changesubject, settings.allowpm, settings.maxusers, settings.maxhistoryfetch,
    )
}

pub(super) fn field(var: &str, values: &[&str]) -> String {
    let values: String = values
        .iter()
        .map(|value| format!("<value>{value}</value>"))
        .collect();
    format!("<field var='{var}'>{values}</field>")
}

fn submit(client: &mut Client, id: &str, fields: &[String]) -> TestResult {
    submit_to(client, ROOM, id, fields)
}

pub(super) fn submit_to(
    client: &mut Client,
    room: &str,
    id: &str,
    fields: &[String],
) -> TestResult {
    let fields = fields.concat();
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{MUC_OWNER}'><x xmlns='{DATA}' type='submit'>{fields}</x></query></iq>"
    ))
}

fn request_form(client: &mut Client, id: &str) -> TestResult {
    request_form_of(client, ROOM, id)
}

pub(super) fn request_form_of(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{room}' id='{id}'><query xmlns='{MUC_OWNER}'/></iq>"
    ))
}

fn result(to: &str, id: &str) -> String {
    result_from(ROOM, to, id)
}

pub(super) fn result_from(room: &str, to: &str, id: &str) -> String {
    format!("<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'/>")
}

fn notice(to: &str) -> String {
    notice_from(ROOM, to)
}

pub(super) fn notice_from(room: &str, to: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' from='{room}' to='{to}'><x xmlns='{MUC_USER}'><status code='104'/></x></message>"
    )
}

fn iq_refusal(id: &str, to: &str, error_type: &str, condition: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='error' id='{id}' from='{ROOM}' to='{to}'>{}</iq>",
        stanza_error(error_type, condition)
    )
}

fn form_type() -> String {
    field("FORM_TYPE", &[ROOMCONFIG])
}

fn enter_open_room(alice: &mut Client, bob: &mut Client) -> TestResult {
    enter_as_participant(
        bob,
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
    ))
}

#[test]
fn reserved_room_is_configured_with_a_form_and_unlocked() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    request_form(&mut alice, "create1")?;
    alice.expect_xml(&form(ROOM, ALICE, "create1", &DEFAULTS))?;
    request_form(&mut bob, "configures")?;
    expect_refusal(
        &mut bob,
        &iq_refusal("configures", BOB, "cancel", "item-not-found"),
    )?;

    submit(
        &mut alice,
        "create2",
        &[
            form_type(),
            field("muc#roomconfig_changesubject", &["1"]),
            field("muc#roomconfig_allowpm", &["participants"]),
            field("muc#roomconfig_maxusers", &["20"]),
            field("muc#maxhistoryfetch", &["10"]),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "create2"))?;
    alice.expect_xml(&notice(ALICE))?;
    request_form(&mut alice, "configures")?;
    alice.expect_xml(&form(
        ROOM,
        ALICE,
        "configures",
        &Settings {
            changesubject: "1",
            allowpm: "participants",
            maxusers: "20",
            maxhistoryfetch: "10",
        },
    ))?;

    enter_open_room(&mut alice, &mut bob)?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn invalid_configuration_is_not_acceptable_and_the_room_stays_locked() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    submit(
        &mut alice,
        "create2",
        &[
            form_type(),
            field("muc#roomconfig_changesubject", &["1"]),
            field("muc#maxhistoryfetch", &["21"]),
        ],
    )?;
    expect_refusal(
        &mut alice,
        &iq_refusal("create2", ALICE, "modify", "not-acceptable"),
    )?;

    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            THIRDWITCH,
            BOB,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;
    request_form(&mut alice, "configures")?;
    alice.expect_xml(&form(ROOM, ALICE, "configures", &DEFAULTS))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn reconfiguration_sends_status_104_to_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    let moderators_only = [field("muc#roomconfig_allowpm", &["moderators"])];
    submit(&mut alice, "config1", &moderators_only)?;
    alice.expect_xml(&result(ALICE, "config1"))?;
    alice.expect_xml(&notice(ALICE))?;
    bob.expect_xml(&notice(BOB))?;

    submit(&mut alice, "config2", &moderators_only)?;
    alice.expect_xml(&result(ALICE, "config2"))?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-no-op'><body>{}</body></message>",
        super::BODY
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-no-op"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-no-op"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn submission_with_unknown_fields_is_accepted() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_history_messages=50",
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    submit(
        &mut alice,
        "create2",
        &[
            form_type(),
            field("muc#roomconfig_enablelogging", &["0"]),
            field("muc#roomconfig_enablearchiving", &["1"]),
            field("muc#roomconfig_changesubject", &["1"]),
            field("muc#roomconfig_allowinvites", &["0"]),
            field("muc#roomconfig_allowpm", &["anyone"]),
            field("muc#roomconfig_maxusers", &["10"]),
            field("muc#roomconfig_publicroom", &["0"]),
            field("muc#roomconfig_persistentroom", &["0"]),
            field("muc#roomconfig_moderatedroom", &["0"]),
            field("muc#roomconfig_membersonly", &["0"]),
            field("muc#roomconfig_passwordprotectedroom", &["0"]),
            field("muc#roomconfig_whois", &["moderators"]),
            field("muc#maxhistoryfetch", &["50"]),
            field(
                "muc#roomconfig_roomadmins",
                &["wiccarocks@shakespeare.lit", "hecate@shakespeare.lit"],
            ),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "create2"))?;
    alice.expect_xml(&notice(ALICE))?;
    request_form(&mut alice, "configures")?;
    alice.expect_xml(&form(
        ROOM,
        ALICE,
        "configures",
        &Settings {
            changesubject: "1",
            allowpm: "anyone",
            maxusers: "10",
            maxhistoryfetch: "50",
        },
    ))?;

    enter_open_room(&mut alice, &mut bob)?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_set_capacity_refuses_a_participant() -> TestResult {
    const GUESTS: usize = 9;
    let suite = C2sSuite::with_extensions_limits_and_setup(
        "'disco', 'muc'",
        "connection_attempts_per_ip = { per_second = 1000, burst = 1000 }",
        |_| Ok(()),
    )?;
    let mut alice = alice(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = user(&suite, "bob", "phone")?;
    let real = |index: usize| format!("guest{index}@localhost/desk");
    let nick = |index: usize| format!("{ROOM}/guest{index}");
    let mut guests = Vec::with_capacity(GUESTS);
    for index in 0..GUESTS {
        guests.push(user(&suite, &format!("guest{index}"), "desk")?);
    }
    open(&mut alice, ALICE, FIRSTWITCH)?;
    submit(
        &mut alice,
        "config1",
        &[field("muc#roomconfig_maxusers", &["10"])],
    )?;
    alice.expect_xml(&result(ALICE, "config1"))?;
    alice.expect_xml(&notice(ALICE))?;

    for (index, guest) in guests.iter_mut().enumerate() {
        join(guest, &nick(index))?;
        for _ in 0..=index {
            guest.receive()?;
        }
        guest.expect_xml(&presence(
            &nick(index),
            &real(index),
            &item("none", "participant", None),
            &[110],
        ))?;
        guest.expect_xml(&subject(ROOM, &real(index)))?;
        alice.expect_xml(&presence(
            &nick(index),
            ALICE,
            &item("none", "participant", Some(&real(index))),
            &[],
        ))?;
    }

    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            THIRDWITCH,
            BOB,
            &stanza_error("wait", "service-unavailable"),
        ),
    )?;

    join(&mut phone, SECONDWITCH)?;
    for _ in 0..=GUESTS {
        phone.receive()?;
    }
    phone.expect_xml(&presence(
        SECONDWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, ALICE_PHONE))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[],
    ))?;

    Ok(())
}
