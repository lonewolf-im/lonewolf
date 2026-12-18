// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::affiliations::{admin_result, affiliate, grant, list_affiliation};
use super::moderation::{changed, leave_all, role, room_with_bob_and_carol, say, set_roles};
use super::nicknames::HAG;
use super::occupants::{expect_rename, with_show};
use super::{
    ALICE, ALICE_PHONE, BOB, CAROL, CLIENT, FIRSTWITCH, MUC, MUC_OWNER, MUC_USER, ROOM,
    SECONDWITCH, THIRDWITCH, alice, create, depart, enter_as_participant, expect_refusal,
    groupchat, item, join, open, presence, presence_refusal, refused_join, room_with_bob,
    stanza_error, statuses, subject, unavailable, user,
};

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const SIZES: [&str; 6] = ["10", "20", "30", "50", "100", "200"];
pub(super) const PROTECTED: &str = "muc#roomconfig_passwordprotectedroom";
pub(super) const SECRET: &str = "muc#roomconfig_roomsecret";
pub(super) const WHOIS: &str = "muc#roomconfig_whois";
pub(super) const ROOMNAME: &str = "muc#roomconfig_roomname";
pub(super) const ROOMDESC: &str = "muc#roomconfig_roomdesc";
pub(super) const LANG: &str = "muc#roomconfig_lang";
pub(super) const PUBLICROOM: &str = "muc#roomconfig_publicroom";
pub(super) const PERSISTENTROOM: &str = "muc#roomconfig_persistentroom";
pub(super) const MODERATEDROOM: &str = "muc#roomconfig_moderatedroom";
pub(super) const MEMBERSONLY: &str = "muc#roomconfig_membersonly";

pub(super) struct Settings<'a> {
    pub(super) name: &'a str,
    pub(super) description: &'a str,
    pub(super) lang: &'a str,
    pub(super) public: &'a str,
    pub(super) persistent: &'a str,
    pub(super) moderated: &'a str,
    pub(super) membersonly: &'a str,
    pub(super) changesubject: &'a str,
    pub(super) allowinvites: &'a str,
    pub(super) allowpm: &'a str,
    pub(super) maxusers: &'a str,
    pub(super) protected: &'a str,
    pub(super) secret: &'a str,
    pub(super) whois: &'a str,
    pub(super) maxhistoryfetch: &'a str,
}

pub(super) const DEFAULTS: Settings<'static> = Settings {
    name: "",
    description: "",
    lang: "",
    public: "0",
    persistent: "0",
    moderated: "0",
    membersonly: "0",
    changesubject: "0",
    allowinvites: "0",
    allowpm: "anyone",
    maxusers: "none",
    protected: "0",
    secret: "",
    whois: "moderators",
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
    let whois = option("Moderators Only", "moderators") + &option("Anyone", "anyone");
    let (local, _) = room.split_once('@').unwrap_or((room, ""));
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{to}'><query xmlns='{MUC_OWNER}'><x xmlns='{DATA}' type='form'>\
<title>Configuration for \"{local}\" Room</title>\
<field type='hidden' var='FORM_TYPE'><value>{ROOMCONFIG}</value></field>\
<field label='Natural-Language Room Name' type='text-single' var='{ROOMNAME}'><value>{}</value></field>\
<field label='Short Description of Room' type='text-single' var='{ROOMDESC}'><value>{}</value></field>\
<field label='Natural Language for Room Discussions' type='text-single' var='{LANG}'><value>{}</value></field>\
<field label='Allow Occupants to Change Subject?' type='boolean' var='muc#roomconfig_changesubject'><value>{}</value></field>\
<field label='Allow Occupants to Invite Others?' type='boolean' var='muc#roomconfig_allowinvites'><value>{}</value></field>\
<field label='Who Can Send Private Messages?' type='list-single' var='muc#roomconfig_allowpm'><value>{}</value>{allowpm}</field>\
<field label='Maximum Number of Occupants' type='list-single' var='muc#roomconfig_maxusers'><value>{}</value>{maxusers}</field>\
<field label='Make Room Publicly Searchable?' type='boolean' var='{PUBLICROOM}'><value>{}</value></field>\
<field label='Make Room Persistent?' type='boolean' var='{PERSISTENTROOM}'><value>{}</value></field>\
<field label='Make Room Moderated?' type='boolean' var='{MODERATEDROOM}'><value>{}</value></field>\
<field label='Make Room Members-Only?' type='boolean' var='{MEMBERSONLY}'><value>{}</value></field>\
<field label='Password Required for Entry?' type='boolean' var='{PROTECTED}'><value>{}</value></field>\
<field label='Password' type='text-private' var='{SECRET}'><value>{}</value></field>\
<field label='Who May Discover Real JIDs?' type='list-single' var='{WHOIS}'><value>{}</value>{whois}</field>\
<field label='Maximum Number of History Messages Returned by Room' type='text-single' var='muc#maxhistoryfetch'><value>{}</value></field>\
</x></query></iq>",
        settings.name,
        settings.description,
        settings.lang,
        settings.changesubject,
        settings.allowinvites,
        settings.allowpm,
        settings.maxusers,
        settings.public,
        settings.persistent,
        settings.moderated,
        settings.membersonly,
        settings.protected,
        settings.secret,
        settings.whois,
        settings.maxhistoryfetch,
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
    status_notice_from(room, to, &[104])
}

pub(super) fn status_notice_from(room: &str, to: &str, codes: &[u16]) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' from='{room}' to='{to}'><x xmlns='{MUC_USER}'>{}</x></message>",
        statuses(codes)
    )
}

pub(super) fn join_with_password(
    client: &mut Client,
    occupant: &str,
    id: &str,
    password: &str,
) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}' id='{id}'><x xmlns='{MUC}'><password>{password}</password></x></presence>"
    ))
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
            ..DEFAULTS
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
fn submission_with_unknown_fields_and_a_password_is_accepted() -> TestResult {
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
            field(ROOMNAME, &["A Dark Cave"]),
            field(ROOMDESC, &["The place for all good witches!"]),
            field("muc#roomconfig_enablelogging", &["0"]),
            field("muc#roomconfig_enablearchiving", &["1"]),
            field("muc#roomconfig_changesubject", &["1"]),
            field("muc#roomconfig_allowinvites", &["1"]),
            field("muc#roomconfig_allowpm", &["anyone"]),
            field("muc#roomconfig_maxusers", &["10"]),
            field("muc#roomconfig_publicroom", &["0"]),
            field("muc#roomconfig_persistentroom", &["0"]),
            field("muc#roomconfig_moderatedroom", &["0"]),
            field("muc#roomconfig_membersonly", &["0"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
            field(WHOIS, &["moderators"]),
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
            name: "A Dark Cave",
            description: "The place for all good witches!",
            changesubject: "1",
            allowinvites: "1",
            allowpm: "anyone",
            maxusers: "10",
            protected: "1",
            secret: "cauldronburn",
            whois: "moderators",
            maxhistoryfetch: "50",
            ..DEFAULTS
        },
    ))?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))?;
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
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn password_protected_room_admits_only_with_the_password() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit(
        &mut alice,
        "create2",
        &[
            form_type(),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "create2"))?;
    alice.expect_xml(&notice(ALICE))?;

    let not_authorized =
        |id: &str| presence_refusal(id, THIRDWITCH, BOB, &stanza_error("auth", "not-authorized"));
    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    expect_refusal(&mut bob, &not_authorized("n13mt3l"))?;
    join_with_password(&mut bob, THIRDWITCH, "djn4714", "cauldronburnt")?;
    expect_refusal(&mut bob, &not_authorized("djn4714"))?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))?;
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

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn non_anonymous_room_shows_real_jids_and_warns_with_100() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    submit(&mut alice, "config1", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result(ALICE, "config1"))?;
    alice.expect_xml(&status_notice_from(ROOM, ALICE, &[172]))?;
    bob.expect_xml(&status_notice_from(ROOM, BOB, &[172]))?;

    let room_state = [
        presence(
            FIRSTWITCH,
            CAROL,
            &item("owner", "moderator", Some(ALICE)),
            &[],
        ),
        presence(
            THIRDWITCH,
            CAROL,
            &item("none", "participant", Some(BOB)),
            &[],
        ),
        presence(
            SECONDWITCH,
            CAROL,
            &item("none", "participant", Some(CAROL)),
            &[100, 110],
        ),
        subject(ROOM, CAROL),
    ];
    join(&mut carol, SECONDWITCH)?;
    for expected in &room_state {
        carol.expect_xml(expected)?;
    }
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    join(&mut carol, SECONDWITCH)?;
    for expected in &room_state {
        carol.expect_xml(expected)?;
    }

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn switching_whois_sends_172_then_173() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    for (whois, code, show, seen) in [
        ("anyone", 172, "away", Some(ALICE)),
        ("moderators", 173, "xa", None),
    ] {
        submit(&mut alice, whois, &[field(WHOIS, &[whois])])?;
        alice.expect_xml(&result(ALICE, whois))?;
        alice.expect_xml(&status_notice_from(ROOM, ALICE, &[code]))?;
        bob.expect_xml(&status_notice_from(ROOM, BOB, &[code]))?;

        alice.send(&format!(
            "<presence to='{FIRSTWITCH}'><show>{show}</show></presence>"
        ))?;
        alice.expect_xml(&with_show(
            FIRSTWITCH,
            ALICE,
            show,
            &item("owner", "moderator", Some(ALICE)),
            &[110],
        ))?;
        bob.expect_xml(&with_show(
            FIRSTWITCH,
            BOB,
            show,
            &item("owner", "moderator", seen),
            &[],
        ))?;
    }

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

#[test]
fn room_that_becomes_members_only_removes_non_members() -> TestResult {
    const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
    const DAVE: &str = "dave@localhost/cave";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    affiliate(&mut alice, "member1", &grant("member", "bob@localhost"))?;
    alice.expect_xml(&result(ALICE, "member1"))?;
    let member = |jid| changed("member", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &member(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &member(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &member(None), &[]))?;
    set_roles(&mut alice, "mod1", &role("secondwitch", "moderator"))?;
    alice.expect_xml(&result(ALICE, "mod1"))?;
    let moderator = |jid| changed("none", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &moderator(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &moderator(None), &[]))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &moderator(Some(CAROL)),
        &[110],
    ))?;
    enter_as_participant(
        &mut dave,
        DAVE,
        FOURTHWITCH,
        &[
            presence(FIRSTWITCH, DAVE, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, DAVE, &item("member", "participant", None), &[]),
            presence(SECONDWITCH, DAVE, &item("none", "moderator", None), &[]),
        ],
    )?;
    for (client, to, jid) in [
        (&mut alice, ALICE, Some(DAVE)),
        (&mut bob, BOB, None),
        (&mut carol, CAROL, Some(DAVE)),
    ] {
        client.expect_xml(&presence(
            FOURTHWITCH,
            to,
            &item("none", "participant", jid),
            &[],
        ))?;
    }

    submit(&mut alice, "closed", &[field(MEMBERSONLY, &["1"])])?;
    let removed = |jid| item("none", "none", jid);
    carol.expect_xml(&unavailable(
        SECONDWITCH,
        CAROL,
        &removed(Some(CAROL)),
        &[110, 322],
    ))?;
    dave.expect_xml(&unavailable(FOURTHWITCH, DAVE, &removed(None), &[110, 322]))?;
    alice.expect_xml(&result(ALICE, "closed"))?;
    for (client, to, carol_jid, dave_jid) in [
        (&mut alice, ALICE, Some(CAROL), Some(DAVE)),
        (&mut bob, BOB, None, None),
    ] {
        client.expect_xml(&unavailable(SECONDWITCH, to, &removed(carol_jid), &[322]))?;
        client.expect_xml(&unavailable(FOURTHWITCH, to, &removed(dave_jid), &[322]))?;
        client.expect_xml(&notice(to))?;
    }

    submit(&mut alice, "opened", &[field(MEMBERSONLY, &["0"])])?;
    alice.expect_xml(&result(ALICE, "opened"))?;
    alice.expect_xml(&notice(ALICE))?;
    bob.expect_xml(&notice(BOB))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn protected_room_without_a_password_is_not_acceptable_and_stays_locked() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    for (id, fields) in [
        ("missing", vec![field(PROTECTED, &["1"])]),
        (
            "blank",
            vec![field(PROTECTED, &["1"]), field(SECRET, &[""])],
        ),
    ] {
        submit(&mut alice, id, &fields)?;
        expect_refusal(
            &mut alice,
            &iq_refusal(id, ALICE, "modify", "not-acceptable"),
        )?;
    }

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
fn settings_that_hide_addresses_from_everyone_or_narrow_presence_are_not_acceptable() -> TestResult
{
    const PRESENCEBROADCAST: &str = "muc#roomconfig_presencebroadcast";
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    for (id, refused) in [
        ("nobody", field(WHOIS, &["none"])),
        ("narrow", field(PRESENCEBROADCAST, &["moderator"])),
    ] {
        submit(&mut alice, id, &[refused])?;
        expect_refusal(
            &mut alice,
            &iq_refusal(id, ALICE, "modify", "not-acceptable"),
        )?;
        request_form(&mut alice, "configures")?;
        alice.expect_xml(&form(ROOM, ALICE, "configures", &DEFAULTS))?;
    }
    submit(
        &mut alice,
        "every-role",
        &[field(
            PRESENCEBROADCAST,
            &["moderator", "participant", "visitor"],
        )],
    )?;
    alice.expect_xml(&result(ALICE, "every-role"))?;

    say(&mut alice, "unchanged")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "unchanged"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "unchanged"))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn non_anonymous_room_shows_real_jids_in_nickname_change_and_departure() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit(&mut alice, "create2", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result(ALICE, "create2"))?;
    alice.expect_xml(&status_notice_from(ROOM, ALICE, &[172]))?;

    let owner = item("owner", "moderator", Some(ALICE));
    let participant = |jid| item("none", "participant", Some(jid));
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &owner, &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &participant(BOB), &[100, 110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &participant(BOB), &[]))?;
    join(&mut carol, SECONDWITCH)?;
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &owner, &[]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &participant(BOB), &[]))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &participant(CAROL),
        &[100, 110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&presence(SECONDWITCH, to, &participant(CAROL), &[]))?;
    }

    carol.send(&format!("<presence to='{HAG}'/>"))?;
    let change = [SECONDWITCH, HAG];
    expect_rename(&mut bob, change, BOB, Some(CAROL), false)?;
    expect_rename(&mut alice, change, ALICE, Some(CAROL), false)?;
    expect_rename(&mut carol, change, CAROL, Some(CAROL), true)?;

    carol.send(&format!(
        "<presence type='unavailable' to='{HAG}'><status>Gone</status></presence>"
    ))?;
    for (client, to, codes) in [
        (&mut bob, BOB, &[][..]),
        (&mut alice, ALICE, &[]),
        (&mut carol, CAROL, &[110]),
    ] {
        client.expect_xml(&format!(
            "<presence xmlns='{CLIENT}' type='unavailable' from='{HAG}' to='{to}'><status>Gone</status><x xmlns='{MUC_USER}'>{}{}</x></presence>",
            item("none", "none", Some(CAROL)),
            statuses(codes)
        ))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn cancelling_a_later_configuration_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let configured = Settings {
        name: "A Dark Cave",
        changesubject: "1",
        ..DEFAULTS
    };
    submit(
        &mut alice,
        "config1",
        &[
            field(ROOMNAME, &[configured.name]),
            field("muc#roomconfig_changesubject", &[configured.changesubject]),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "config1"))?;
    alice.expect_xml(&notice(ALICE))?;
    bob.expect_xml(&notice(BOB))?;

    request_form(&mut alice, "config2")?;
    alice.expect_xml(&form(ROOM, ALICE, "config2", &configured))?;
    alice.send(&format!(
        "<iq type='set' to='{ROOM}' id='cancel2'><query xmlns='{MUC_OWNER}'><x xmlns='{DATA}' type='cancel'/></query></iq>"
    ))?;
    alice.expect_xml(&result(ALICE, "cancel2"))?;
    request_form(&mut alice, "config3")?;
    alice.expect_xml(&form(ROOM, ALICE, "config3", &configured))?;

    say(&mut bob, "still-here")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "still-here"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn enabling_room_logging_is_ignored_and_warns_nobody() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    let logging = field("muc#roomconfig_enablelogging", &["1"]);
    submit(&mut alice, "logging", &[form_type(), logging])?;
    alice.expect_xml(&result(ALICE, "logging"))?;
    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
    )?;
    let joined = |to, jid| presence(SECONDWITCH, to, &item("none", "participant", jid), &[]);
    alice.expect_xml(&joined(ALICE, Some(CAROL)))?;
    bob.expect_xml(&joined(BOB, None))?;

    leave_all(alice, bob, carol)
}

#[test]
fn configuration_fields_for_admins_owners_and_the_member_list_change_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    submit(
        &mut alice,
        "config1",
        &[
            form_type(),
            field("muc#roomconfig_roomadmins", &["bob@localhost"]),
            field("muc#roomconfig_roomowners", &["carol@localhost"]),
            field("muc#roomconfig_getmemberlist", &["visitor"]),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "config1"))?;
    say(&mut alice, "unchanged")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "unchanged"))?;
    }

    let alice_owner = grant("owner", "alice@localhost");
    for (affiliation, content) in [("admin", ""), ("owner", &alice_owner)] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }
    for (client, to) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        list_affiliation(client, "members", "member", None)?;
        expect_refusal(client, &iq_refusal("members", to, "auth", "forbidden"))?;
        request_form(client, "form1")?;
        expect_refusal(client, &iq_refusal("form1", to, "auth", "forbidden"))?;
    }

    leave_all(alice, bob, carol)
}

#[test]
fn a_form_with_two_form_types_changes_a_setting_when_the_first_is_the_configuration() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let other = field("FORM_TYPE", &["http://jabber.org/protocol/muc#register"]);

    submit(
        &mut alice,
        "twice",
        &[form_type(), form_type(), field(ROOMNAME, &["A Dark Cave"])],
    )?;
    alice.expect_xml(&result(ALICE, "twice"))?;
    alice.expect_xml(&notice(ALICE))?;
    submit(
        &mut alice,
        "first",
        &[
            form_type(),
            other.clone(),
            field(ROOMDESC, &["The place for all good witches!"]),
        ],
    )?;
    alice.expect_xml(&result(ALICE, "first"))?;
    alice.expect_xml(&notice(ALICE))?;
    for (id, fields) in [
        (
            "second",
            [other, form_type(), field(ROOMNAME, &["The Heath"])],
        ),
        (
            "repeated",
            [
                form_type(),
                field(ROOMNAME, &["The Heath"]),
                field(ROOMNAME, &["The Heath"]),
            ],
        ),
    ] {
        submit(&mut alice, id, &fields)?;
        expect_refusal(
            &mut alice,
            &iq_refusal(id, ALICE, "modify", "not-acceptable"),
        )?;
    }
    request_form(&mut alice, "current")?;
    alice.expect_xml(&form(
        ROOM,
        ALICE,
        "current",
        &Settings {
            name: "A Dark Cave",
            description: "The place for all good witches!",
            ..DEFAULTS
        },
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}
