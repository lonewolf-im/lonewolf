// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::workflow::available;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

use super::config::{
    MEMBERSONLY, MODERATEDROOM, PROTECTED, ROOMNAME, SECRET, WHOIS, field, notice_from,
    request_form_of, result_from, status_notice_from, submit_to,
};
use super::moderation::{
    ADMIN, REASON, changed, expect_item_refusal, iq_refusal, item_refusal, leave_all, list_roles,
    listed, moderated_room_with_visitor_bob, role, role_because, room_with_bob_and_carol, say,
    set_roles,
};
use super::paging::{count_only, page_set};
use super::persistence::{features, persistent_room};
use super::{
    ALICE, ALICE_PHONE, BOB, CAROL, CLIENT, FIRSTWITCH, MUC, ROOM, RSM, SECONDWITCH, THIRDWITCH,
    alice, create, depart, described_error, enter_as_participant, expect_refusal, groupchat, item,
    join, open, presence, presence_refusal, refused_join, room_with_bob, stanza_error, subject,
    unavailable, user,
};

const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
const BOB_LAPTOP: &str = "bob@localhost/laptop";
const DAVE: &str = "dave@localhost/cave";

pub(super) fn affiliate(client: &mut Client, id: &str, items: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'>{items}</query></iq>"
    ))
}

pub(super) fn grant(affiliation: &str, jid: &str) -> String {
    format!("<item affiliation='{affiliation}' jid='{jid}'/>")
}

pub(super) fn ban(jid: &str, reason: &str) -> String {
    format!("<item affiliation='outcast' jid='{jid}'><reason>{reason}</reason></item>")
}

pub(super) fn list_affiliation(
    client: &mut Client,
    id: &str,
    affiliation: &str,
    set: Option<&str>,
) -> TestResult {
    let set = set.map_or_else(String::new, |set| format!("<set xmlns='{RSM}'>{set}</set>"));
    client.send(&format!(
        "<iq type='get' to='{ROOM}' id='{id}'><query xmlns='{ADMIN}'><item affiliation='{affiliation}'/>{set}</query></iq>"
    ))
}

pub(super) fn admin_result(id: &str, to: &str, content: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{ROOM}' to='{to}'><query xmlns='{ADMIN}'>{content}</query></iq>"
    )
}

pub(super) fn forbidden_join(id: &str, occupant: &str, to: &str) -> String {
    presence_refusal(id, occupant, to, &stanza_error("auth", "forbidden"))
}

pub(super) fn registration_required(id: &str, occupant: &str, to: &str) -> String {
    presence_refusal(
        id,
        occupant,
        to,
        &stanza_error("auth", "registration-required"),
    )
}

/// Creates a members-only room as alice, who stays in it, and gives `items` their affiliations.
pub(super) fn members_only_room(alice: &mut Client, fields: &[String], items: &str) -> TestResult {
    create(alice, ALICE, FIRSTWITCH)?;
    let mut fields = fields.to_vec();
    fields.push(field(MEMBERSONLY, &["1"]));
    submit_to(alice, ROOM, "create2", &fields)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    affiliate(alice, "entries", items)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "entries"))
}

fn by_firstwitch(affiliation: &str, role: &str, jid: Option<&str>, reason: Option<&str>) -> String {
    changed(affiliation, role, jid, Some("firstwitch"), reason)
}

fn enter_protected(client: &mut Client, occupant: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))
}

fn join_protected(client: &mut Client, occupant: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}' id='{id}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))
}

/// Dave joins as `fourthwitch` after alice, bob and carol, as an unaffiliated participant.
fn dave_joins(
    dave: &mut Client,
    alice: &mut Client,
    bob: &mut Client,
    carol: &mut Client,
) -> TestResult {
    enter_as_participant(
        dave,
        DAVE,
        FOURTHWITCH,
        &[
            presence(FIRSTWITCH, DAVE, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, DAVE, &item("none", "participant", None), &[]),
            presence(SECONDWITCH, DAVE, &item("none", "participant", None), &[]),
        ],
    )?;
    let joined = |to, jid| presence(FOURTHWITCH, to, &item("none", "participant", jid), &[]);
    alice.expect_xml(&joined(ALICE, Some(DAVE)))?;
    bob.expect_xml(&joined(BOB, None))?;
    carol.expect_xml(&joined(CAROL, None))
}

#[test]
fn ban_removes_every_session_and_refuses_the_user() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut phone = user(&suite, "bob", "phone")?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "create2",
        &[field(PROTECTED, &["1"]), field(SECRET, &["cauldronburn"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;

    enter_protected(&mut phone, THIRDWITCH)?;
    phone.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    phone.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    enter_protected(&mut laptop, FOURTHWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", None)),
        (THIRDWITCH, item("none", "participant", None)),
    ] {
        laptop.expect_xml(&presence(occupant, BOB_LAPTOP, &item, &[]))?;
    }
    laptop.expect_xml(&presence(
        FOURTHWITCH,
        BOB_LAPTOP,
        &item("none", "participant", None),
        &[110],
    ))?;
    laptop.expect_xml(&subject(ROOM, BOB_LAPTOP))?;
    alice.expect_xml(&presence(
        FOURTHWITCH,
        ALICE,
        &item("none", "participant", Some(BOB_LAPTOP)),
        &[],
    ))?;
    phone.expect_xml(&presence(
        FOURTHWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    affiliate(&mut alice, "ban1", &ban("bob@localhost", REASON))?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, Some(REASON));
    phone.expect_xml(&unavailable(THIRDWITCH, BOB, &banned(None), &[110, 301]))?;
    laptop.expect_xml(&unavailable(
        FOURTHWITCH,
        BOB_LAPTOP,
        &banned(None),
        &[110, 301],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;
    alice.expect_xml(&unavailable(
        FOURTHWITCH,
        ALICE,
        &banned(Some(BOB_LAPTOP)),
        &[301],
    ))?;

    refused_join(&mut phone, "again1", THIRDWITCH)?;
    expect_refusal(&mut phone, &forbidden_join("again1", THIRDWITCH, BOB))?;
    join_protected(&mut laptop, FOURTHWITCH, "again2")?;
    expect_refusal(
        &mut laptop,
        &forbidden_join("again2", FOURTHWITCH, BOB_LAPTOP),
    )?;
    phone.close()?;
    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    join_protected(&mut phone, THIRDWITCH, "again3")?;
    expect_refusal(&mut phone, &forbidden_join("again3", THIRDWITCH, BOB))?;

    affiliate(&mut alice, "unban1", &grant("none", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "unban1"))?;
    enter_protected(&mut phone, THIRDWITCH)?;
    phone.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    phone.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    laptop.close()?;
    phone.close()?;
    alice.close()
}

#[test]
fn ban_list_shows_addresses_and_reasons() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let (witch, hecate, montague) = (
        ban("witch@shakespeare.lit", REASON),
        grant("outcast", "hecate@shakespeare.lit"),
        ban("montague.lit", "A plague o' both your houses!"),
    );
    affiliate(
        &mut alice,
        "bans",
        &[
            witch.as_str(),
            &hecate,
            &montague,
            &grant("member", "carol@localhost"),
        ]
        .concat(),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "bans"))?;

    list_affiliation(&mut alice, "list1", "outcast", None)?;
    alice.expect_xml(&admin_result(
        "list1",
        ALICE,
        &[hecate.as_str(), &montague, &witch].concat(),
    ))?;

    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        for (id, set) in [
            ("whole", None),
            ("page", Some("<max>1</max>")),
            ("count", Some("<max>0</max>")),
        ] {
            list_affiliation(client, id, "outcast", set)?;
            expect_refusal(client, &iq_refusal(id, real, "auth", "forbidden"))?;
        }
        affiliate(client, "own-ban", &grant("outcast", "dave@localhost"))?;
        expect_refusal(client, &iq_refusal("own-ban", real, "auth", "forbidden"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn ban_list_is_paged() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let bans: Vec<String> = (0..5)
        .map(|index| format!("ban{index}@shakespeare.lit"))
        .collect();
    let items: String = bans.iter().map(|jid| ban(jid, REASON)).collect();
    affiliate(&mut alice, "bans", &items)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "bans"))?;

    let after = |index: usize| format!("<max>2</max><after>{}</after>", bans[index]);
    for (id, set, shown) in [
        ("forward1", "<max>2</max>".to_owned(), 0..2),
        ("forward2", after(1), 2..4),
        ("forward3", after(3), 4..5),
        ("forward4", after(4), 5..5),
        (
            "backward",
            format!("<max>2</max><before>{}</before>", bans[3]),
            1..3,
        ),
        ("last", "<max>2</max><before/>".to_owned(), 3..5),
        ("index", "<max>2</max><index>3</index>".to_owned(), 3..5),
        ("count", "<max>0</max>".to_owned(), 0..0),
        (
            "between",
            "<max>2</max><after>ban2</after>".to_owned(),
            2..4,
        ),
    ] {
        list_affiliation(&mut alice, id, "outcast", Some(&set))?;
        let reply_set = if shown.is_empty() {
            count_only(5)
        } else {
            page_set(&bans[shown.start], shown.start, &bans[shown.end - 1], 5)
        };
        let content: String = bans[shown].iter().map(|jid| ban(jid, REASON)).collect();
        alice.expect_xml(&admin_result(id, ALICE, &format!("{content}{reply_set}")))?;
    }

    let long_uid = format!("<after>{}</after>", "u".repeat(2_048));
    list_affiliation(&mut alice, "long-uid", "outcast", Some(&long_uid))?;
    expect_refusal(
        &mut alice,
        &iq_refusal("long-uid", ALICE, "cancel", "item-not-found"),
    )?;
    let both = format!("<after>{}</after><before>{}</before>", bans[0], bans[3]);
    list_affiliation(&mut alice, "both", "outcast", Some(&both))?;
    expect_refusal(
        &mut alice,
        &iq_refusal("both", ALICE, "modify", "bad-request"),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn unpaged_ban_list_that_does_not_fit_gets_the_first_page_and_a_set() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let bans: Vec<String> = (0..5)
        .map(|index| format!("{index}{}@localhost", "a".repeat(1_000)))
        .collect();
    let reason = "&amp;".repeat(256);
    for (index, jid) in bans.iter().enumerate() {
        let id = format!("ban{index}");
        affiliate(&mut alice, &id, &ban(jid, &reason))?;
        alice.expect_xml(&result_from(ROOM, ALICE, &id))?;
    }
    let shown = |range: std::ops::Range<usize>| -> String {
        bans[range].iter().map(|jid| ban(jid, &reason)).collect()
    };

    list_affiliation(&mut alice, "unpaged", "outcast", None)?;
    let first = format!("{}{}", shown(0..3), page_set(&bans[0], 0, &bans[2], 5));
    alice.expect_xml_with_max_bytes(&admin_result("unpaged", ALICE, &first), 10_000)?;
    let after = format!("<after>{}</after>", bans[2]);
    list_affiliation(&mut alice, "rest", "outcast", Some(&after))?;
    let rest = format!("{}{}", shown(3..5), page_set(&bans[3], 3, &bans[4], 5));
    alice.expect_xml_with_max_bytes(&admin_result("rest", ALICE, &rest), 10_000)?;
    let after = format!("<after>{}</after>", bans[4]);
    list_affiliation(&mut alice, "done", "outcast", Some(&after))?;
    alice.expect_xml(&admin_result("done", ALICE, &count_only(5)))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn several_affiliations_change_in_one_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    dave_joins(&mut dave, &mut alice, &mut bob, &mut carol)?;

    let items = [
        ban("bob@localhost", REASON),
        ban("carol@localhost", REASON),
        grant("member", "dave@localhost"),
    ]
    .concat();
    affiliate(&mut alice, "set1", &items)?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, Some(REASON));
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    bob.expect_xml(&unavailable(THIRDWITCH, BOB, &banned(None), &[110, 301]))?;
    carol.expect_xml(&unavailable(SECONDWITCH, CAROL, &banned(None), &[110, 301]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "set1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;
    alice.expect_xml(&unavailable(
        SECONDWITCH,
        ALICE,
        &banned(Some(CAROL)),
        &[301],
    ))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &member(Some(DAVE)), &[]))?;
    dave.expect_xml(&unavailable(THIRDWITCH, DAVE, &banned(None), &[301]))?;
    dave.expect_xml(&unavailable(SECONDWITCH, DAVE, &banned(None), &[301]))?;
    dave.expect_xml(&presence(FOURTHWITCH, DAVE, &member(None), &[110]))?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn domain_ban_spares_users_with_their_own_entry() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    let mut dave = user(&suite, "dave", "cave")?;

    affiliate(&mut alice, "member1", &grant("member", "bob@localhost"))?;
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &member(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &member(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &member(None), &[]))?;

    affiliate(&mut alice, "domain1", &ban("localhost", REASON))?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, Some(REASON));
    carol.expect_xml(&unavailable(SECONDWITCH, CAROL, &banned(None), &[110, 301]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "domain1"))?;
    alice.expect_xml(&unavailable(
        SECONDWITCH,
        ALICE,
        &banned(Some(CAROL)),
        &[301],
    ))?;
    bob.expect_xml(&unavailable(SECONDWITCH, BOB, &banned(None), &[301]))?;

    refused_join(&mut dave, "dave1", SECONDWITCH)?;
    expect_refusal(&mut dave, &forbidden_join("dave1", SECONDWITCH, DAVE))?;
    join(&mut laptop, FOURTHWITCH)?;
    laptop.expect_xml(&presence(
        FIRSTWITCH,
        BOB_LAPTOP,
        &item("owner", "moderator", None),
        &[],
    ))?;
    laptop.expect_xml(&presence(
        THIRDWITCH,
        BOB_LAPTOP,
        &item("member", "participant", None),
        &[],
    ))?;
    laptop.expect_xml(&presence(
        FOURTHWITCH,
        BOB_LAPTOP,
        &item("member", "participant", None),
        &[110],
    ))?;
    laptop.expect_xml(&subject(ROOM, BOB_LAPTOP))?;
    alice.expect_xml(&presence(
        FOURTHWITCH,
        ALICE,
        &item("member", "participant", Some(BOB_LAPTOP)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        FOURTHWITCH,
        BOB,
        &item("member", "participant", None),
        &[],
    ))?;

    affiliate(&mut alice, "revoke1", &grant("none", "bob@localhost"))?;
    let removed = |jid| by_firstwitch("outcast", "none", jid, None);
    bob.expect_xml(&unavailable(THIRDWITCH, BOB, &removed(None), &[110, 301]))?;
    laptop.expect_xml(&unavailable(
        FOURTHWITCH,
        BOB_LAPTOP,
        &removed(None),
        &[110, 301],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &removed(Some(BOB)), &[301]))?;
    alice.expect_xml(&unavailable(
        FOURTHWITCH,
        ALICE,
        &removed(Some(BOB_LAPTOP)),
        &[301],
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    laptop.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_grants_and_revokes_admin() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    affiliate(&mut alice, "admin1", &grant("admin", "bob@localhost"))?;
    let admin = |jid| by_firstwitch("admin", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "admin1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &admin(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &admin(None), &[]))?;

    affiliate(&mut bob, "ban1", &ban("dave@localhost", REASON))?;
    bob.expect_xml(&result_from(ROOM, BOB, "ban1"))?;
    affiliate(&mut bob, "member1", &grant("member", "carol@localhost"))?;
    let member = |jid| changed("member", "participant", jid, Some("thirdwitch"), None);
    bob.expect_xml(&result_from(ROOM, BOB, "member1"))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &member(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &member(Some(CAROL)), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &member(None), &[110]))?;
    list_roles(&mut bob, "roles1", "moderator", None)?;
    bob.expect_xml(&admin_result(
        "roles1",
        BOB,
        &[
            listed("owner", ALICE, "firstwitch", "moderator"),
            listed("admin", BOB, "thirdwitch", "moderator"),
        ]
        .concat(),
    ))?;

    affiliate(&mut alice, "admin2", &grant("admin", "frank@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "admin2"))?;
    for (id, refused, error_type, condition) in [
        (
            "grant-admin",
            grant("admin", "carol@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "grant-owner",
            grant("owner", "carol@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "ban-owner",
            grant("outcast", "alice@localhost"),
            "cancel",
            "not-allowed",
        ),
        (
            "other-admin",
            grant("member", "frank@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "ban-self",
            grant("outcast", "bob@localhost"),
            "cancel",
            "conflict",
        ),
    ] {
        affiliate(&mut bob, id, &refused)?;
        expect_item_refusal(
            &mut bob,
            &item_refusal(id, BOB, &refused, error_type, condition),
        )?;
    }

    affiliate(&mut alice, "revoke1", &grant("none", "bob@localhost"))?;
    let revoked = |jid| by_firstwitch("none", "participant", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &revoked(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &revoked(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &revoked(None), &[]))?;
    affiliate(&mut bob, "ban2", &ban("dave@localhost", REASON))?;
    expect_refusal(&mut bob, &iq_refusal("ban2", BOB, "auth", "forbidden"))?;

    for (id, affiliation, role_name, own, reason) in [
        (
            "admin3",
            "admin",
            "moderator",
            Some(BOB),
            "A worthy witch indeed!",
        ),
        (
            "revoke2",
            "none",
            "participant",
            None,
            "Not so worthy after all!",
        ),
    ] {
        affiliate(
            &mut alice,
            id,
            &format!(
                "<item affiliation='{affiliation}' jid='bob@localhost'><reason>{reason}</reason></item>"
            ),
        )?;
        let changed = |jid| by_firstwitch(affiliation, role_name, jid, Some(reason));
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        alice.expect_xml(&presence(THIRDWITCH, ALICE, &changed(Some(BOB)), &[]))?;
        bob.expect_xml(&presence(THIRDWITCH, BOB, &changed(own), &[110]))?;
        carol.expect_xml(&presence(THIRDWITCH, CAROL, &changed(None), &[]))?;
    }

    leave_all(alice, bob, carol)
}

#[test]
fn admins_and_owners_keep_voice_and_moderation() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    dave_joins(&mut dave, &mut alice, &mut bob, &mut carol)?;

    let items = [
        grant("admin", "bob@localhost"),
        grant("admin", "carol@localhost"),
        grant("member", "dave@localhost"),
    ]
    .concat();
    affiliate(&mut alice, "aff1", &items)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "aff1"))?;
    let regraded = [
        (THIRDWITCH, BOB, "admin", "moderator"),
        (SECONDWITCH, CAROL, "admin", "moderator"),
        (FOURTHWITCH, DAVE, "member", "participant"),
    ];
    for (client, real, sees) in [
        (&mut alice, ALICE, true),
        (&mut bob, BOB, true),
        (&mut carol, CAROL, true),
        (&mut dave, DAVE, false),
    ] {
        for (occupant, jid, affiliation, role) in regraded {
            let codes: &[u16] = if jid == real { &[110] } else { &[] };
            let shown = sees.then_some(jid);
            let item = by_firstwitch(affiliation, role, shown, None);
            client.expect_xml(&presence(occupant, real, &item, codes))?;
        }
    }

    set_roles(&mut alice, "mod1", &role("fourthwitch", "moderator"))?;
    let promoted = |jid| by_firstwitch("member", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &promoted(Some(DAVE)), &[]))?;
    bob.expect_xml(&presence(FOURTHWITCH, BOB, &promoted(Some(DAVE)), &[]))?;
    carol.expect_xml(&presence(FOURTHWITCH, CAROL, &promoted(Some(DAVE)), &[]))?;
    dave.expect_xml(&presence(FOURTHWITCH, DAVE, &promoted(Some(DAVE)), &[110]))?;

    for (real, nick, role_name) in [
        (ALICE, "thirdwitch", "visitor"),
        (ALICE, "thirdwitch", "participant"),
        (CAROL, "thirdwitch", "visitor"),
        (CAROL, "thirdwitch", "participant"),
        (CAROL, "firstwitch", "participant"),
        (DAVE, "thirdwitch", "none"),
        (BOB, "secondwitch", "none"),
        (BOB, "firstwitch", "none"),
    ] {
        let client = match real {
            ALICE => &mut alice,
            CAROL => &mut carol,
            DAVE => &mut dave,
            _ => &mut bob,
        };
        let refused = role(nick, role_name);
        set_roles(client, "refused", &refused)?;
        expect_item_refusal(
            client,
            &item_refusal("refused", real, &refused, "cancel", "not-allowed"),
        )?;
    }

    set_roles(
        &mut alice,
        "kick1",
        &role_because("secondwitch", "none", REASON),
    )?;
    let kicked = |jid| by_firstwitch("admin", "none", jid, Some(REASON));
    carol.expect_xml(&unavailable(
        SECONDWITCH,
        CAROL,
        &kicked(Some(CAROL)),
        &[110, 307],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    for (client, real) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut dave, DAVE)] {
        client.expect_xml(&unavailable(
            SECONDWITCH,
            real,
            &kicked(Some(CAROL)),
            &[307],
        ))?;
    }

    join(&mut carol, SECONDWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", Some(ALICE))),
        (THIRDWITCH, item("admin", "moderator", Some(BOB))),
        (FOURTHWITCH, item("member", "moderator", Some(DAVE))),
    ] {
        carol.expect_xml(&presence(occupant, CAROL, &item, &[]))?;
    }
    let rejoined = item("admin", "moderator", Some(CAROL));
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &rejoined, &[110]))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    for (client, real) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut dave, DAVE)] {
        client.expect_xml(&presence(SECONDWITCH, real, &rejoined, &[]))?;
    }

    depart(
        &mut carol,
        SECONDWITCH,
        &mut [&mut alice, &mut bob, &mut dave],
    )?;
    depart(&mut dave, FOURTHWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn moderator_without_affiliation_silences_and_kicks_a_member() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    dave_joins(&mut dave, &mut alice, &mut bob, &mut carol)?;

    let members = [
        grant("member", "bob@localhost"),
        grant("member", "dave@localhost"),
    ]
    .concat();
    affiliate(&mut alice, "members", &members)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "members"))?;
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    for (client, real, sees) in [
        (&mut alice, ALICE, true),
        (&mut bob, BOB, false),
        (&mut carol, CAROL, false),
        (&mut dave, DAVE, false),
    ] {
        for (occupant, jid) in [(THIRDWITCH, BOB), (FOURTHWITCH, DAVE)] {
            let codes: &[u16] = if jid == real { &[110] } else { &[] };
            let item = member(sees.then_some(jid));
            client.expect_xml(&presence(occupant, real, &item, codes))?;
        }
    }

    set_roles(&mut alice, "mod1", &role("secondwitch", "moderator"))?;
    let promoted = |jid| by_firstwitch("none", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "mod1"))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &promoted(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &promoted(None), &[]))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &promoted(Some(CAROL)),
        &[110],
    ))?;
    dave.expect_xml(&presence(SECONDWITCH, DAVE, &promoted(None), &[]))?;

    silence_and_kick_dave(
        (&mut carol, CAROL, "secondwitch"),
        &mut [(&mut alice, ALICE, true), (&mut bob, BOB, false)],
        &mut dave,
    )?;

    join(&mut dave, FOURTHWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", None)),
        (THIRDWITCH, item("member", "participant", None)),
        (SECONDWITCH, item("none", "moderator", None)),
    ] {
        dave.expect_xml(&presence(occupant, DAVE, &item, &[]))?;
    }
    let rejoined = |jid| item("member", "participant", jid);
    dave.expect_xml(&presence(FOURTHWITCH, DAVE, &rejoined(None), &[110]))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &rejoined(Some(DAVE)), &[]))?;
    bob.expect_xml(&presence(FOURTHWITCH, BOB, &rejoined(None), &[]))?;
    carol.expect_xml(&presence(FOURTHWITCH, CAROL, &rejoined(Some(DAVE)), &[]))?;

    set_roles(&mut alice, "mod2", &role("thirdwitch", "moderator"))?;
    let promoted = |jid| by_firstwitch("member", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "mod2"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &promoted(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &promoted(Some(BOB)), &[]))?;
    dave.expect_xml(&presence(THIRDWITCH, DAVE, &promoted(None), &[]))?;

    silence_and_kick_dave(
        (&mut bob, BOB, "thirdwitch"),
        &mut [(&mut alice, ALICE, true), (&mut carol, CAROL, true)],
        &mut dave,
    )?;

    dave.close()?;
    leave_all(alice, bob, carol)
}

/// The moderator silences dave, a member, then kicks him. Each of the others reads both changes, with dave's address
/// when it sees addresses.
fn silence_and_kick_dave(
    (moderator, real, nick): (&mut Client, &str, &str),
    others: &mut [(&mut Client, &str, bool)],
    dave: &mut Client,
) -> TestResult {
    set_roles(moderator, "silence", &role("fourthwitch", "visitor"))?;
    let silenced = |jid| changed("member", "visitor", jid, Some(nick), None);
    moderator.expect_xml(&result_from(ROOM, real, "silence"))?;
    moderator.expect_xml(&presence(FOURTHWITCH, real, &silenced(Some(DAVE)), &[]))?;
    for (client, to, sees) in others.iter_mut() {
        let item = silenced(sees.then_some(DAVE));
        client.expect_xml(&presence(FOURTHWITCH, to, &item, &[]))?;
    }
    dave.expect_xml(&presence(FOURTHWITCH, DAVE, &silenced(None), &[110]))?;

    set_roles(moderator, "kick", &role("fourthwitch", "none"))?;
    let kicked = |jid| changed("member", "none", jid, Some(nick), None);
    dave.expect_xml(&unavailable(FOURTHWITCH, DAVE, &kicked(None), &[110, 307]))?;
    moderator.expect_xml(&result_from(ROOM, real, "kick"))?;
    moderator.expect_xml(&unavailable(FOURTHWITCH, real, &kicked(Some(DAVE)), &[307]))?;
    for (client, to, sees) in others.iter_mut() {
        let item = kicked(sees.then_some(DAVE));
        client.expect_xml(&unavailable(FOURTHWITCH, to, &item, &[307]))?;
    }
    Ok(())
}

#[test]
fn admin_outside_the_room_bans_but_cannot_kick() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    affiliate(&mut alice, "admin1", &grant("admin", "carol@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "admin1"))?;

    for (id, refused) in [
        ("kick1", role("thirdwitch", "none")),
        ("voice1", role("thirdwitch", "visitor")),
    ] {
        set_roles(&mut carol, id, &refused)?;
        expect_item_refusal(
            &mut carol,
            &item_refusal(id, CAROL, &refused, "auth", "forbidden"),
        )?;
    }
    for (id, role_name, own) in [
        ("mod1", "moderator", Some(BOB)),
        ("mod2", "participant", None),
    ] {
        set_roles(&mut carol, id, &role("thirdwitch", role_name))?;
        carol.expect_xml(&result_from(ROOM, CAROL, id))?;
        alice.expect_xml(&presence(
            THIRDWITCH,
            ALICE,
            &item("none", role_name, Some(BOB)),
            &[],
        ))?;
        bob.expect_xml(&presence(
            THIRDWITCH,
            BOB,
            &item("none", role_name, own),
            &[110],
        ))?;
    }

    affiliate(&mut carol, "ban1", &ban("bob@localhost", REASON))?;
    let banned = |jid| changed("outcast", "none", jid, None, Some(REASON));
    bob.expect_xml(&unavailable(THIRDWITCH, BOB, &banned(None), &[110, 301]))?;
    carol.expect_xml(&result_from(ROOM, CAROL, "ban1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn member_enters_a_moderated_room_with_voice() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(&mut alice, ROOM, "create2", &[field(MODERATEDROOM, &["1"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "create2"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    affiliate(&mut alice, "member1", &grant("member", BOB))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;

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
    join(&mut carol, SECONDWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", None)),
        (THIRDWITCH, item("member", "participant", None)),
    ] {
        carol.expect_xml(&presence(occupant, CAROL, &item, &[]))?;
    }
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

    for (id, affiliation, role_name) in [
        ("member2", "member", "participant"),
        ("revoke1", "none", "visitor"),
    ] {
        affiliate(&mut alice, id, &grant(affiliation, "carol@localhost"))?;
        let changed = |jid| by_firstwitch(affiliation, role_name, jid, None);
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        alice.expect_xml(&presence(SECONDWITCH, ALICE, &changed(Some(CAROL)), &[]))?;
        bob.expect_xml(&presence(SECONDWITCH, BOB, &changed(None), &[]))?;
        carol.expect_xml(&presence(SECONDWITCH, CAROL, &changed(None), &[110]))?;
    }

    leave_all(alice, bob, carol)
}

#[test]
fn affiliation_set_with_a_refused_item_changes_nothing() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    let refused = grant("outcast", "alice@localhost");
    let items = [
        ban("bob@localhost", REASON),
        ban("carol@localhost", REASON),
        refused.clone(),
    ]
    .concat();
    affiliate(&mut alice, "bans", &items)?;
    expect_item_refusal(
        &mut alice,
        &item_refusal("bans", ALICE, &refused, "cancel", "conflict"),
    )?;
    list_affiliation(&mut alice, "list1", "outcast", None)?;
    alice.expect_xml(&admin_result("list1", ALICE, ""))?;

    say(&mut bob, "still-here")?;
    for (client, real) in [(&mut bob, BOB), (&mut alice, ALICE), (&mut carol, CAROL)] {
        client.expect_xml(&groupchat(THIRDWITCH, real, "still-here"))?;
    }
    leave_all(alice, bob, carol)
}

fn reads(client: &mut Client, real: &str, affiliation: &str, content: Option<&str>) -> TestResult {
    list_affiliation(client, affiliation, affiliation, None)?;
    match content {
        Some(content) => client.expect_xml(&admin_result(affiliation, real, content)),
        None => expect_refusal(client, &iq_refusal(affiliation, real, "auth", "forbidden")),
    }
}

#[test]
fn lists_follow_the_room_anonymity() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut erin = user(&suite, "erin", "loom")?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    let erin_real = "erin@localhost/loom";
    let grants = [
        grant("member", "carol@localhost"),
        grant("admin", "dave@localhost"),
        ban("erin@localhost", REASON),
    ];
    affiliate(&mut alice, "grants", &grants.concat())?;
    alice.expect_xml(&result_from(ROOM, ALICE, "grants"))?;
    let lists = [
        ("member", grants[0].clone()),
        ("admin", grants[1].clone()),
        ("owner", grant("owner", "alice@localhost")),
    ];

    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL), (&mut erin, erin_real)] {
        for (affiliation, _) in &lists {
            reads(client, real, affiliation, None)?;
        }
    }
    reads(&mut dave, DAVE, "member", Some(&lists[0].1))?;
    reads(&mut dave, DAVE, "admin", None)?;
    reads(&mut dave, DAVE, "owner", None)?;
    for (affiliation, content) in &lists {
        reads(&mut alice, ALICE, affiliation, Some(content))?;
    }
    reads(&mut alice, ALICE, "outcast", Some(&grants[2]))?;
    list_affiliation(&mut alice, "none", "none", None)?;
    expect_refusal(
        &mut alice,
        &iq_refusal("none", ALICE, "modify", "bad-request"),
    )?;

    submit_to(&mut alice, ROOM, "anyone", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "anyone"))?;
    alice.expect_xml(&status_notice_from(ROOM, ALICE, &[172]))?;
    bob.expect_xml(&status_notice_from(ROOM, BOB, &[172]))?;
    for (client, real) in [(&mut bob, BOB), (&mut carol, CAROL), (&mut dave, DAVE)] {
        for (affiliation, content) in &lists {
            reads(client, real, affiliation, Some(content))?;
        }
    }
    for (client, real) in [(&mut erin, erin_real), (&mut laptop, BOB_LAPTOP)] {
        for (affiliation, _) in &lists {
            reads(client, real, affiliation, None)?;
        }
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    laptop.close()?;
    erin.close()?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn admin_joins_a_full_room() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_occupants_per_room=1",
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    affiliate(&mut alice, "admin1", &grant("admin", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "admin1"))?;

    refused_join(&mut carol, "full1", SECONDWITCH)?;
    expect_refusal(
        &mut carol,
        &presence_refusal(
            "full1",
            SECONDWITCH,
            CAROL,
            &stanza_error("wait", "service-unavailable"),
        ),
    )?;
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("admin", "moderator", Some(BOB)),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("admin", "moderator", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn affiliation_limit_follows_the_setting() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_affiliations_per_room=2",
    )?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let (admin, witch) = (
        grant("admin", "bob@localhost"),
        ban("witch@shakespeare.lit", REASON),
    );
    affiliate(&mut alice, "two", &[admin.as_str(), &witch].concat())?;
    alice.expect_xml(&result_from(ROOM, ALICE, "two"))?;

    affiliate(&mut alice, "third", &grant("member", "carol@localhost"))?;
    expect_refusal(
        &mut alice,
        &iq_refusal("third", ALICE, "wait", "resource-constraint"),
    )?;
    for (affiliation, content) in [
        ("admin", admin.as_str()),
        ("outcast", &witch),
        ("member", ""),
    ] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }

    let member = grant("member", "carol@localhost");
    let swap = [grant("none", "witch@shakespeare.lit"), member.clone()].concat();
    affiliate(&mut alice, "swap", &swap)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "swap"))?;
    for (affiliation, content) in [
        ("admin", admin.as_str()),
        ("outcast", ""),
        ("member", &member),
    ] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn deleting_an_account_removes_its_affiliations() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for name in ["bob", "carol", "dave"] {
        suite.create_account(name, PASSWORD)?;
    }
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let entries = [
        grant("admin", "bob@localhost"),
        ban("carol@localhost", REASON),
        grant("member", "dave@localhost"),
    ];
    affiliate(&mut alice, "entries", &entries.concat())?;
    alice.expect_xml(&result_from(ROOM, ALICE, "entries"))?;

    suite.delete_account("bob")?;
    suite.delete_account("carol")?;
    for affiliation in ["admin", "outcast"] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, ""))?;
    }

    let mut bob = user(&suite, "bob", "phone")?;
    let owner = |to| presence(FIRSTWITCH, to, &item("owner", "moderator", None), &[]);
    enter_as_participant(&mut bob, BOB, THIRDWITCH, &[owner(BOB)])?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    affiliate(&mut bob, "ban", &ban("dave@localhost", REASON))?;
    expect_refusal(&mut bob, &iq_refusal("ban", BOB, "auth", "forbidden"))?;

    let mut carol = user(&suite, "carol", "tablet")?;
    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            owner(CAROL),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
    )?;
    let joined = |to, jid| presence(SECONDWITCH, to, &item("none", "participant", jid), &[]);
    alice.expect_xml(&joined(ALICE, Some(CAROL)))?;
    bob.expect_xml(&joined(BOB, None))?;
    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;

    let domain = ban("localhost", REASON);
    affiliate(&mut alice, "domain", &domain)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "domain"))?;
    suite.delete_account("dave")?;
    for (affiliation, content) in [("member", ""), ("outcast", domain.as_str())] {
        list_affiliation(&mut alice, affiliation, affiliation, None)?;
        alice.expect_xml(&admin_result(affiliation, ALICE, content))?;
    }
    let mut dave = user(&suite, "dave", "cave")?;
    refused_join(&mut dave, "again", FOURTHWITCH)?;
    expect_refusal(&mut dave, &forbidden_join("again", FOURTHWITCH, DAVE))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn deleting_an_account_reaches_a_room_without_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    suite.create_account("bob", PASSWORD)?;
    persistent_room(&mut alice, &[])?;
    let member = grant("member", "bob@localhost");
    affiliate(&mut alice, "member", &member)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member"))?;
    list_affiliation(&mut alice, "before", "member", None)?;
    alice.expect_xml(&admin_result("before", ALICE, &member))?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;

    suite.delete_account("bob")?;

    join(&mut alice, FIRSTWITCH)?;
    alice.expect_xml(&presence(
        FIRSTWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110],
    ))?;
    alice.expect_xml(&subject(ROOM, ALICE))?;
    list_affiliation(&mut alice, "after", "member", None)?;
    alice.expect_xml(&admin_result("after", ALICE, ""))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn members_only_room_admits_only_affiliated_users() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    let mut erin = user(&suite, "erin", "loom")?;
    members_only_room(
        &mut alice,
        &[field(PROTECTED, &["1"]), field(SECRET, &["cauldronburn"])],
        &[
            grant("member", "bob@localhost"),
            grant("admin", "carol@localhost"),
            ban("dave@localhost", REASON),
        ]
        .concat(),
    )?;
    let erin_real = "erin@localhost/loom";

    refused_join(&mut erin, "stranger1", FOURTHWITCH)?;
    erin.expect_xml(&presence_refusal(
        "stranger1",
        FOURTHWITCH,
        erin_real,
        &described_error(
            "auth",
            "registration-required",
            "Only members can enter this room.",
        ),
    ))?;
    for (id, occupant) in [("stranger2", FOURTHWITCH), ("stranger3", FIRSTWITCH)] {
        join_protected(&mut erin, occupant, id)?;
        expect_refusal(&mut erin, &registration_required(id, occupant, erin_real))?;
    }
    join_protected(&mut dave, FOURTHWITCH, "banned1")?;
    expect_refusal(&mut dave, &forbidden_join("banned1", FOURTHWITCH, DAVE))?;
    let features = features(&mut erin)?;
    assert!(
        features.iter().any(|var| var == "muc_membersonly"),
        "{features:?}"
    );
    assert!(
        !features.iter().any(|var| var == "muc_open"),
        "{features:?}"
    );

    enter_protected(&mut bob, THIRDWITCH)?;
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

    enter_protected(&mut carol, SECONDWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", Some(ALICE))),
        (THIRDWITCH, item("member", "participant", Some(BOB))),
    ] {
        carol.expect_xml(&presence(occupant, CAROL, &item, &[]))?;
    }
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("admin", "moderator", Some(CAROL)),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("admin", "moderator", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("admin", "moderator", None),
        &[],
    ))?;

    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    enter_protected(&mut phone, FOURTHWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", Some(ALICE))),
        (THIRDWITCH, item("member", "participant", Some(BOB))),
        (SECONDWITCH, item("admin", "moderator", Some(CAROL))),
    ] {
        phone.expect_xml(&presence(occupant, ALICE_PHONE, &item, &[]))?;
    }
    phone.expect_xml(&presence(
        FOURTHWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, ALICE_PHONE))?;
    let joined = |to, jid| presence(FOURTHWITCH, to, &item("owner", "moderator", jid), &[]);
    alice.expect_xml(&joined(ALICE, Some(ALICE_PHONE)))?;
    bob.expect_xml(&joined(BOB, None))?;
    carol.expect_xml(&joined(CAROL, Some(ALICE_PHONE)))?;

    depart(
        &mut phone,
        FOURTHWITCH,
        &mut [&mut alice, &mut bob, &mut carol],
    )?;
    phone.close()?;
    dave.close()?;
    erin.close()?;
    leave_all(alice, bob, carol)
}

#[test]
fn revoked_member_is_removed_and_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut phone = user(&suite, "bob", "phone")?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    members_only_room(
        &mut alice,
        &[],
        &[
            grant("member", "bob@localhost"),
            grant("admin", "carol@localhost"),
        ]
        .concat(),
    )?;
    join(&mut carol, SECONDWITCH)?;
    carol.expect_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("admin", "moderator", Some(CAROL)),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("admin", "moderator", Some(CAROL)),
        &[],
    ))?;
    join(&mut phone, THIRDWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", None)),
        (SECONDWITCH, item("admin", "moderator", None)),
    ] {
        phone.expect_xml(&presence(occupant, BOB, &item, &[]))?;
    }
    phone.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("member", "participant", None),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, BOB))?;
    for (client, to) in [(&mut alice, ALICE), (&mut carol, CAROL)] {
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &item("member", "participant", Some(BOB)),
            &[],
        ))?;
    }
    join(&mut laptop, FOURTHWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", None)),
        (SECONDWITCH, item("admin", "moderator", None)),
        (THIRDWITCH, item("member", "participant", None)),
    ] {
        laptop.expect_xml(&presence(occupant, BOB_LAPTOP, &item, &[]))?;
    }
    laptop.expect_xml(&presence(
        FOURTHWITCH,
        BOB_LAPTOP,
        &item("member", "participant", None),
        &[110],
    ))?;
    laptop.expect_xml(&subject(ROOM, BOB_LAPTOP))?;
    for (client, to, jid) in [
        (&mut alice, ALICE, Some(BOB_LAPTOP)),
        (&mut carol, CAROL, Some(BOB_LAPTOP)),
        (&mut phone, BOB, None),
    ] {
        client.expect_xml(&presence(
            FOURTHWITCH,
            to,
            &item("member", "participant", jid),
            &[],
        ))?;
    }

    affiliate(
        &mut carol,
        "revoke1",
        &format!("<item affiliation='none' jid='bob@localhost'><reason>{REASON}</reason></item>"),
    )?;
    let revoked = |jid| changed("none", "none", jid, Some("secondwitch"), Some(REASON));
    phone.expect_xml(&unavailable(THIRDWITCH, BOB, &revoked(None), &[110, 321]))?;
    laptop.expect_xml(&unavailable(
        FOURTHWITCH,
        BOB_LAPTOP,
        &revoked(None),
        &[110, 321],
    ))?;
    carol.expect_xml(&result_from(ROOM, CAROL, "revoke1"))?;
    for (client, to) in [(&mut carol, CAROL), (&mut alice, ALICE)] {
        client.expect_xml(&unavailable(THIRDWITCH, to, &revoked(Some(BOB)), &[321]))?;
        client.expect_xml(&unavailable(
            FOURTHWITCH,
            to,
            &revoked(Some(BOB_LAPTOP)),
            &[321],
        ))?;
    }

    refused_join(&mut phone, "again1", THIRDWITCH)?;
    expect_refusal(
        &mut phone,
        &registration_required("again1", THIRDWITCH, BOB),
    )?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    laptop.close()?;
    phone.close()?;
    carol.close()?;
    alice.close()
}

#[test]
fn admin_demoted_to_none_in_a_members_only_room_is_removed() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    members_only_room(
        &mut alice,
        &[],
        &[
            grant("admin", "bob@localhost"),
            grant("admin", "carol@localhost"),
        ]
        .concat(),
    )?;
    join(&mut bob, THIRDWITCH)?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        THIRDWITCH,
        BOB,
        &item("admin", "moderator", Some(BOB)),
        &[110],
    ))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("admin", "moderator", Some(BOB)),
        &[],
    ))?;
    join(&mut carol, SECONDWITCH)?;
    for (occupant, item) in [
        (FIRSTWITCH, item("owner", "moderator", Some(ALICE))),
        (THIRDWITCH, item("admin", "moderator", Some(BOB))),
    ] {
        carol.expect_xml(&presence(occupant, CAROL, &item, &[]))?;
    }
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("admin", "moderator", Some(CAROL)),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&presence(
            SECONDWITCH,
            to,
            &item("admin", "moderator", Some(CAROL)),
            &[],
        ))?;
    }

    affiliate(
        &mut alice,
        "demote1",
        &[
            grant("none", "bob@localhost"),
            grant("member", "carol@localhost"),
        ]
        .concat(),
    )?;
    let removed = |jid| by_firstwitch("none", "none", jid, None);
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &removed(Some(BOB)),
        &[110, 321],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "demote1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &removed(Some(BOB)), &[321]))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &member(Some(CAROL)), &[]))?;
    carol.expect_xml(&unavailable(THIRDWITCH, CAROL, &removed(None), &[321]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &member(None), &[110]))?;

    refused_join(&mut bob, "again1", THIRDWITCH)?;
    expect_refusal(&mut bob, &registration_required("again1", THIRDWITCH, BOB))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    carol.close()?;
    alice.close()
}

fn owners(jids: &[&str]) -> String {
    jids.iter().map(|jid| grant("owner", jid)).collect()
}

fn expect_owners(client: &mut Client, real: &str, id: &str, jids: &[&str]) -> TestResult {
    list_affiliation(client, id, "owner", None)?;
    client.expect_xml(&admin_result(id, real, &owners(jids)))
}

/// Alice makes bob, who is in the room as `thirdwitch`, an owner.
fn bob_becomes_owner(alice: &mut Client, bob: &mut Client, carol: &mut Client) -> TestResult {
    affiliate(alice, "bob-owner", &grant("owner", "bob@localhost"))?;
    let owner = |jid| by_firstwitch("owner", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "bob-owner"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &owner(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &owner(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &owner(None), &[]))
}

#[test]
fn owner_grants_owner_status() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    affiliate(
        &mut alice,
        "owner1",
        &format!("<item affiliation='owner' jid='bob@localhost'><reason>{REASON}</reason></item>"),
    )?;
    let owner = |jid| by_firstwitch("owner", "moderator", jid, Some(REASON));
    alice.expect_xml(&result_from(ROOM, ALICE, "owner1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &owner(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &owner(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &owner(None), &[]))?;

    submit_to(
        &mut bob,
        ROOM,
        "name1",
        &[field(ROOMNAME, &["A Dark Cave"])],
    )?;
    bob.expect_xml(&result_from(ROOM, BOB, "name1"))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&notice_from(ROOM, to))?;
    }
    expect_owners(
        &mut bob,
        BOB,
        "owners1",
        &["alice@localhost", "bob@localhost"],
    )?;

    leave_all(alice, bob, carol)
}

#[test]
fn owner_revokes_another_owner() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;

    affiliate(&mut bob, "revoke1", &grant("admin", "alice@localhost"))?;
    let admin = |jid| changed("admin", "moderator", jid, Some("thirdwitch"), None);
    bob.expect_xml(&result_from(ROOM, BOB, "revoke1"))?;
    alice.expect_xml(&presence(FIRSTWITCH, ALICE, &admin(Some(ALICE)), &[110]))?;
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &admin(Some(ALICE)), &[]))?;
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &admin(None), &[]))?;

    request_form_of(&mut alice, ROOM, "config1")?;
    expect_refusal(
        &mut alice,
        &iq_refusal("config1", ALICE, "auth", "forbidden"),
    )?;
    expect_owners(&mut bob, BOB, "owners1", &["bob@localhost"])?;

    leave_all(alice, bob, carol)
}

#[test]
fn last_owner_cannot_step_down() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    for affiliation in ["admin", "member", "none"] {
        affiliate(
            &mut alice,
            affiliation,
            &grant(affiliation, "alice@localhost"),
        )?;
        expect_refusal(
            &mut alice,
            &iq_refusal(affiliation, ALICE, "cancel", "conflict"),
        )?;
    }
    expect_owners(&mut alice, ALICE, "owners1", &["alice@localhost"])?;

    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;
    affiliate(&mut alice, "step1", &grant("member", "alice@localhost"))?;
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "step1"))?;
    alice.expect_xml(&presence(FIRSTWITCH, ALICE, &member(None), &[110]))?;
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &member(Some(ALICE)), &[]))?;
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &member(None), &[]))?;
    expect_owners(&mut bob, BOB, "owners2", &["bob@localhost"])?;

    leave_all(alice, bob, carol)
}

#[test]
fn room_is_handed_over_in_one_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let former = |actor, jid| changed("none", "participant", jid, Some(actor), None);
    let owner = |actor, jid| changed("owner", "moderator", jid, Some(actor), None);

    let handover = [
        grant("owner", "bob@localhost"),
        grant("none", "alice@localhost"),
    ];
    affiliate(&mut alice, "handover1", &handover.concat())?;
    alice.expect_xml(&result_from(ROOM, ALICE, "handover1"))?;
    for (client, to, jids) in [
        (&mut alice, ALICE, None),
        (&mut bob, BOB, Some((ALICE, BOB))),
        (&mut carol, CAROL, None),
    ] {
        let (alice_jid, bob_jid) = jids.unzip();
        let own = |occupant| {
            if to == occupant {
                vec![110]
            } else {
                Vec::new()
            }
        };
        client.expect_xml(&presence(
            FIRSTWITCH,
            to,
            &former("firstwitch", alice_jid),
            &own(ALICE),
        ))?;
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &owner("firstwitch", bob_jid),
            &own(BOB),
        ))?;
    }

    let handback = [
        grant("none", "bob@localhost"),
        grant("owner", "alice@localhost"),
    ];
    affiliate(&mut bob, "handback1", &handback.concat())?;
    bob.expect_xml(&result_from(ROOM, BOB, "handback1"))?;
    for (client, to, jids) in [
        (&mut alice, ALICE, Some((ALICE, BOB))),
        (&mut bob, BOB, None),
        (&mut carol, CAROL, None),
    ] {
        let (alice_jid, bob_jid) = jids.unzip();
        let own = |occupant| {
            if to == occupant {
                vec![110]
            } else {
                Vec::new()
            }
        };
        client.expect_xml(&presence(
            FIRSTWITCH,
            to,
            &owner("thirdwitch", alice_jid),
            &own(ALICE),
        ))?;
        client.expect_xml(&presence(
            THIRDWITCH,
            to,
            &former("thirdwitch", bob_jid),
            &own(BOB),
        ))?;
    }
    expect_owners(&mut alice, ALICE, "owners1", &["alice@localhost"])?;

    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;
    let both = [
        grant("admin", "bob@localhost"),
        grant("admin", "alice@localhost"),
    ];
    affiliate(&mut alice, "both1", &both.concat())?;
    expect_refusal(
        &mut alice,
        &iq_refusal("both1", ALICE, "cancel", "conflict"),
    )?;
    expect_owners(
        &mut alice,
        ALICE,
        "owners2",
        &["alice@localhost", "bob@localhost"],
    )?;

    leave_all(alice, bob, carol)
}

#[test]
fn owners_revoking_each_other_leave_one_owner() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;

    affiliate(&mut alice, "revoke1", &grant("admin", "bob@localhost"))?;
    let admin = |jid| by_firstwitch("admin", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &admin(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &admin(None), &[]))?;
    let refused = grant("admin", "alice@localhost");
    affiliate(&mut bob, "revoke2", &refused)?;
    expect_item_refusal(
        &mut bob,
        &item_refusal("revoke2", BOB, &refused, "auth", "forbidden"),
    )?;
    expect_owners(&mut alice, ALICE, "owners1", &["alice@localhost"])?;

    leave_all(alice, bob, carol)
}

#[test]
fn owners_stepping_down_together_leave_one_owner() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;

    affiliate(&mut alice, "down1", &grant("admin", "alice@localhost"))?;
    let admin = |jid| by_firstwitch("admin", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "down1"))?;
    alice.expect_xml(&presence(FIRSTWITCH, ALICE, &admin(Some(ALICE)), &[110]))?;
    bob.expect_xml(&presence(FIRSTWITCH, BOB, &admin(Some(ALICE)), &[]))?;
    carol.expect_xml(&presence(FIRSTWITCH, CAROL, &admin(None), &[]))?;
    affiliate(&mut bob, "down2", &grant("admin", "bob@localhost"))?;
    expect_refusal(&mut bob, &iq_refusal("down2", BOB, "cancel", "conflict"))?;
    expect_owners(&mut bob, BOB, "owners1", &["bob@localhost"])?;

    leave_all(alice, bob, carol)
}

#[test]
fn admin_cannot_touch_owners() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let entries = [
        grant("owner", "dave@localhost"),
        grant("admin", "bob@localhost"),
    ];
    affiliate(&mut alice, "entries", &entries.concat())?;
    let admin = |jid| by_firstwitch("admin", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "entries"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &admin(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &admin(None), &[]))?;

    for (id, refused, error_type, condition) in [
        (
            "grant-owner",
            grant("owner", "carol@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "demote-owner",
            grant("admin", "dave@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "revoke-owner",
            grant("none", "alice@localhost"),
            "auth",
            "forbidden",
        ),
        (
            "ban-owner",
            grant("outcast", "dave@localhost"),
            "cancel",
            "not-allowed",
        ),
    ] {
        affiliate(&mut bob, id, &refused)?;
        expect_item_refusal(
            &mut bob,
            &item_refusal(id, BOB, &refused, error_type, condition),
        )?;
    }
    expect_owners(
        &mut alice,
        ALICE,
        "owners1",
        &["alice@localhost", "dave@localhost"],
    )?;

    leave_all(alice, bob, carol)
}

#[test]
fn seventeenth_owner_is_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let others: Vec<String> = (1..16)
        .map(|index| format!("owner{index:02}@localhost"))
        .collect();
    let mut all: Vec<&str> = vec!["alice@localhost"];
    all.extend(others.iter().map(String::as_str));

    affiliate(&mut alice, "owners1", &owners(&all[1..]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owners1"))?;
    affiliate(&mut alice, "owners2", &grant("owner", "bob@localhost"))?;
    expect_refusal(
        &mut alice,
        &iq_refusal("owners2", ALICE, "wait", "resource-constraint"),
    )?;
    expect_owners(&mut alice, ALICE, "list", &all)?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn owner_banned_by_another_owner_is_removed() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    bob_becomes_owner(&mut alice, &mut bob, &mut carol)?;

    affiliate(&mut alice, "ban1", &ban("bob@localhost", REASON))?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, Some(REASON));
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &banned(Some(BOB)),
        &[110, 301],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;
    carol.expect_xml(&unavailable(THIRDWITCH, CAROL, &banned(None), &[301]))?;
    refused_join(&mut bob, "again1", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("again1", THIRDWITCH, BOB))?;
    expect_owners(&mut alice, ALICE, "owners1", &["alice@localhost"])?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn member_and_unaffiliated_occupant_cannot_edit_the_member_list() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let carol_member = grant("member", "carol@localhost");
    affiliate(&mut alice, "member1", &carol_member)?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member1"))?;
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &member(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &member(None), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &member(None), &[110]))?;

    for (client, real, edit) in [
        (&mut bob, BOB, grant("member", "dave@localhost")),
        (&mut carol, CAROL, grant("none", "carol@localhost")),
    ] {
        affiliate(client, "edit1", &edit)?;
        expect_item_refusal(
            client,
            &item_refusal("edit1", real, &edit, "auth", "forbidden"),
        )?;
    }
    list_affiliation(&mut alice, "members", "member", None)?;
    alice.expect_xml(&admin_result("members", ALICE, &carol_member))?;

    say(&mut alice, "unchanged")?;
    for (client, real) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut carol, CAROL)] {
        client.expect_xml(&groupchat(FIRSTWITCH, real, "unchanged"))?;
    }
    leave_all(alice, bob, carol)
}

#[test]
fn member_reads_but_never_edits_the_list_of_a_non_anonymous_members_only_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let members = [
        grant("member", "bob@localhost"),
        grant("member", "dave@localhost"),
    ]
    .concat();
    members_only_room(&mut alice, &[], &members)?;
    join(&mut bob, THIRDWITCH)?;
    let member = |jid| item("member", "participant", jid);
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &member(None), &[110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &member(Some(BOB)), &[]))?;
    reads(&mut bob, BOB, "member", None)?;

    submit_to(&mut alice, ROOM, "anyone", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "anyone"))?;
    alice.expect_xml(&status_notice_from(ROOM, ALICE, &[172]))?;
    bob.expect_xml(&status_notice_from(ROOM, BOB, &[172]))?;
    reads(&mut bob, BOB, "member", Some(&members))?;

    for (id, edit) in [
        ("add", grant("member", "erin@localhost")),
        ("remove", grant("none", "dave@localhost")),
    ] {
        affiliate(&mut bob, id, &edit)?;
        expect_item_refusal(&mut bob, &item_refusal(id, BOB, &edit, "auth", "forbidden"))?;
    }
    reads(&mut alice, ALICE, "member", Some(&members))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn affiliation_change_of_an_online_user_outside_an_open_room_is_told_to_nobody() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    available(&mut dave, "dave@localhost", "cave")?;

    for affiliation in ["outcast", "admin", "owner", "none", "member"] {
        affiliate(
            &mut alice,
            affiliation,
            &grant(affiliation, "dave@localhost"),
        )?;
        alice.expect_xml(&result_from(ROOM, ALICE, affiliation))?;
    }

    join(&mut dave, FOURTHWITCH)?;
    let member = |jid| item("member", "participant", jid);
    for (occupant, item, codes) in [
        (FIRSTWITCH, item("owner", "moderator", None), &[][..]),
        (THIRDWITCH, item("none", "participant", None), &[]),
        (FOURTHWITCH, member(None), &[110]),
    ] {
        dave.expect_xml(&presence(occupant, DAVE, &item, codes))?;
    }
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &member(Some(DAVE)), &[]))?;
    bob.expect_xml(&presence(FOURTHWITCH, BOB, &member(None), &[]))?;

    depart(&mut dave, FOURTHWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn remaining_affiliation_transitions_are_applied_and_announced() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;
    let mut dave = user(&suite, "dave", "cave")?;
    let outcasts = [
        ("erin", "member", "participant"),
        ("grace", "admin", "moderator"),
        ("heidi", "owner", "moderator"),
    ];
    let mut entries = vec![
        grant("member", "bob@localhost"),
        grant("admin", "dave@localhost"),
        grant("admin", "frank@localhost"),
    ];
    entries.extend(outcasts.map(|(name, ..)| grant("outcast", &format!("{name}@localhost"))));
    affiliate(&mut alice, "entries", &entries.concat())?;
    let member = |jid| by_firstwitch("member", "participant", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "entries"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &member(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &member(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &member(None), &[]))?;

    affiliate(&mut alice, "ban1", &ban("bob@localhost", REASON))?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, Some(REASON));
    bob.expect_xml(&unavailable(THIRDWITCH, BOB, &banned(None), &[110, 301]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;
    carol.expect_xml(&unavailable(THIRDWITCH, CAROL, &banned(None), &[301]))?;
    refused_join(&mut bob, "again1", THIRDWITCH)?;
    expect_refusal(&mut bob, &forbidden_join("again1", THIRDWITCH, BOB))?;

    let ban_admin = grant("outcast", "frank@localhost");
    affiliate(&mut dave, "ban-admin", &ban_admin)?;
    expect_item_refusal(
        &mut dave,
        &item_refusal("ban-admin", DAVE, &ban_admin, "cancel", "not-allowed"),
    )?;
    affiliate(&mut dave, "unban1", &grant("none", "bob@localhost"))?;
    dave.expect_xml(&result_from(ROOM, DAVE, "unban1"))?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[
            presence(FIRSTWITCH, BOB, &item("owner", "moderator", None), &[]),
            presence(SECONDWITCH, BOB, &item("none", "participant", None), &[]),
        ],
    )?;
    let joined = |jid| item("none", "participant", jid);
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &joined(Some(BOB)), &[]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &joined(None), &[]))?;

    for (id, affiliation, role_name, own) in [
        ("carol1", "member", "participant", None),
        ("carol2", "admin", "moderator", Some(CAROL)),
        ("carol3", "owner", "moderator", Some(CAROL)),
        ("carol4", "member", "participant", None),
        ("carol5", "owner", "moderator", Some(CAROL)),
    ] {
        affiliate(&mut alice, id, &grant(affiliation, "carol@localhost"))?;
        let changed = |jid| by_firstwitch(affiliation, role_name, jid, None);
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        alice.expect_xml(&presence(SECONDWITCH, ALICE, &changed(Some(CAROL)), &[]))?;
        bob.expect_xml(&presence(SECONDWITCH, BOB, &changed(None), &[]))?;
        carol.expect_xml(&presence(SECONDWITCH, CAROL, &changed(own), &[110]))?;
    }

    let mut changes = vec![grant("owner", "frank@localhost")];
    changes.extend(
        outcasts.map(|(name, affiliation, _)| grant(affiliation, &format!("{name}@localhost"))),
    );
    affiliate(&mut alice, "absent", &changes.concat())?;
    alice.expect_xml(&result_from(ROOM, ALICE, "absent"))?;
    for (name, affiliation, role_name) in outcasts {
        let mut client = user(&suite, name, "inn")?;
        let real = format!("{name}@localhost/inn");
        let sees = |jid| (role_name == "moderator").then_some(jid);
        join(&mut client, FOURTHWITCH)?;
        for (occupant, item) in [
            (FIRSTWITCH, item("owner", "moderator", sees(ALICE))),
            (SECONDWITCH, item("owner", "moderator", sees(CAROL))),
            (THIRDWITCH, item("none", "participant", sees(BOB))),
        ] {
            client.expect_xml(&presence(occupant, &real, &item, &[]))?;
        }
        let entered = |jid| item(affiliation, role_name, jid);
        client.expect_xml(&presence(FOURTHWITCH, &real, &entered(sees(&real)), &[110]))?;
        client.expect_xml(&subject(ROOM, &real))?;
        alice.expect_xml(&presence(FOURTHWITCH, ALICE, &entered(Some(&real)), &[]))?;
        bob.expect_xml(&presence(FOURTHWITCH, BOB, &entered(None), &[]))?;
        carol.expect_xml(&presence(FOURTHWITCH, CAROL, &entered(Some(&real)), &[]))?;
        depart(
            &mut client,
            FOURTHWITCH,
            &mut [&mut alice, &mut bob, &mut carol],
        )?;
        client.close()?;
    }

    for (affiliation, names) in [
        ("owner", &["alice", "carol", "frank", "heidi"][..]),
        ("admin", &["dave", "grace"]),
        ("member", &["erin"]),
        ("outcast", &[]),
    ] {
        let content: String = names
            .iter()
            .map(|name| grant(affiliation, &format!("{name}@localhost")))
            .collect();
        reads(&mut alice, ALICE, affiliation, Some(&content))?;
    }
    dave.close()?;
    leave_all(alice, bob, carol)
}

/// Bob's second session joins as `fourthwitch` after alice and bob's first session, with the role that the first has.
fn bob_laptop_joins(
    laptop: &mut Client,
    alice: &mut Client,
    phone: &mut Client,
    role_name: &str,
) -> TestResult {
    let bob = |jid| item("none", role_name, jid);
    join(laptop, FOURTHWITCH)?;
    laptop.expect_xml(&presence(
        FIRSTWITCH,
        BOB_LAPTOP,
        &item("owner", "moderator", None),
        &[],
    ))?;
    laptop.expect_xml(&presence(THIRDWITCH, BOB_LAPTOP, &bob(None), &[]))?;
    laptop.expect_xml(&presence(FOURTHWITCH, BOB_LAPTOP, &bob(None), &[110]))?;
    laptop.expect_xml(&subject(ROOM, BOB_LAPTOP))?;
    alice.expect_xml(&presence(FOURTHWITCH, ALICE, &bob(Some(BOB_LAPTOP)), &[]))?;
    phone.expect_xml(&presence(FOURTHWITCH, BOB, &bob(None), &[]))
}

#[test]
fn membership_change_updates_every_session_of_the_user() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone) = moderated_room_with_visitor_bob(&suite)?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    bob_laptop_joins(&mut laptop, &mut alice, &mut phone, "visitor")?;

    for (id, affiliation, role_name) in [
        ("member1", "member", "participant"),
        ("revoke1", "none", "visitor"),
    ] {
        affiliate(&mut alice, id, &grant(affiliation, "bob@localhost"))?;
        let changed = |jid| by_firstwitch(affiliation, role_name, jid, None);
        alice.expect_xml(&result_from(ROOM, ALICE, id))?;
        alice.expect_xml(&presence(THIRDWITCH, ALICE, &changed(Some(BOB)), &[]))?;
        alice.expect_xml(&presence(
            FOURTHWITCH,
            ALICE,
            &changed(Some(BOB_LAPTOP)),
            &[],
        ))?;
        phone.expect_xml(&presence(THIRDWITCH, BOB, &changed(None), &[110]))?;
        phone.expect_xml(&presence(FOURTHWITCH, BOB, &changed(None), &[]))?;
        laptop.expect_xml(&presence(THIRDWITCH, BOB_LAPTOP, &changed(None), &[]))?;
        laptop.expect_xml(&presence(FOURTHWITCH, BOB_LAPTOP, &changed(None), &[110]))?;
    }

    depart(&mut laptop, FOURTHWITCH, &mut [&mut alice, &mut phone])?;
    depart(&mut phone, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    laptop.close()?;
    phone.close()?;
    alice.close()
}

#[test]
fn owner_and_admin_items_with_full_jids_name_the_bare_jid() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    affiliate(
        &mut alice,
        "owner1",
        &grant("owner", "bob@localhost/elsewhere"),
    )?;
    let owner = |jid| by_firstwitch("owner", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "owner1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &owner(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &owner(Some(BOB)), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &owner(None), &[]))?;
    affiliate(
        &mut alice,
        "admin1",
        &grant("admin", "carol@localhost/elsewhere"),
    )?;
    let admin = |jid| by_firstwitch("admin", "moderator", jid, None);
    alice.expect_xml(&result_from(ROOM, ALICE, "admin1"))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &admin(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &admin(Some(CAROL)), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &admin(Some(CAROL)), &[110]))?;
    expect_owners(
        &mut bob,
        BOB,
        "owners1",
        &["alice@localhost", "bob@localhost"],
    )?;
    let carol_admin = grant("admin", "carol@localhost");
    reads(&mut bob, BOB, "admin", Some(&carol_admin))?;

    let revoked = |jid| by_firstwitch("none", "participant", jid, None);
    affiliate(
        &mut alice,
        "revoke1",
        &grant("none", "bob@localhost/nowhere"),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke1"))?;
    alice.expect_xml(&presence(THIRDWITCH, ALICE, &revoked(Some(BOB)), &[]))?;
    bob.expect_xml(&presence(THIRDWITCH, BOB, &revoked(None), &[110]))?;
    carol.expect_xml(&presence(THIRDWITCH, CAROL, &revoked(Some(BOB)), &[]))?;
    affiliate(
        &mut alice,
        "revoke2",
        &grant("none", "carol@localhost/nowhere"),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "revoke2"))?;
    alice.expect_xml(&presence(SECONDWITCH, ALICE, &revoked(Some(CAROL)), &[]))?;
    bob.expect_xml(&presence(SECONDWITCH, BOB, &revoked(None), &[]))?;
    carol.expect_xml(&presence(SECONDWITCH, CAROL, &revoked(None), &[110]))?;
    expect_owners(&mut alice, ALICE, "owners2", &["alice@localhost"])?;
    reads(&mut alice, ALICE, "admin", Some(""))?;
    reads(&mut bob, BOB, "owner", None)?;
    reads(&mut carol, CAROL, "member", None)?;

    leave_all(alice, bob, carol)
}

#[test]
fn a_ban_of_a_full_address_bans_the_user_and_one_of_a_domain_resource_bans_the_domain() -> TestResult
{
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut phone) = room_with_bob(&suite)?;
    let mut laptop = suite.connect("bob", PASSWORD, "laptop")?;
    bob_laptop_joins(&mut laptop, &mut alice, &mut phone, "participant")?;

    affiliate(&mut alice, "ban1", &grant("outcast", BOB))?;
    let banned = |jid| by_firstwitch("outcast", "none", jid, None);
    phone.expect_xml(&unavailable(THIRDWITCH, BOB, &banned(None), &[110, 301]))?;
    laptop.expect_xml(&unavailable(
        FOURTHWITCH,
        BOB_LAPTOP,
        &banned(None),
        &[110, 301],
    ))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &banned(Some(BOB)), &[301]))?;
    alice.expect_xml(&unavailable(
        FOURTHWITCH,
        ALICE,
        &banned(Some(BOB_LAPTOP)),
        &[301],
    ))?;
    let bob_ban = grant("outcast", "bob@localhost");
    reads(&mut alice, ALICE, "outcast", Some(&bob_ban))?;
    for (client, real, occupant) in [
        (&mut phone, BOB, THIRDWITCH),
        (&mut laptop, BOB_LAPTOP, FOURTHWITCH),
    ] {
        refused_join(client, "again1", occupant)?;
        expect_refusal(client, &forbidden_join("again1", occupant, real))?;
    }

    affiliate(
        &mut alice,
        "domain1",
        &grant("outcast", "example.com/resource"),
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "domain1"))?;
    reads(
        &mut alice,
        ALICE,
        "outcast",
        Some(&(bob_ban + &grant("outcast", "example.com"))),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    laptop.close()?;
    phone.close()?;
    alice.close()
}
