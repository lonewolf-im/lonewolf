// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, StanzaErrorCondition, StanzaType};

use super::rooms::{
    ALICE, BOB, CAROL, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, assert_refused, iq, join,
    room_with_bob,
};
use super::support::{El, Harness, el, stanza};
use crate::muc::ADMIN_NAMESPACE;
use crate::muc::admin::{self, MAX_ADMIN_ITEMS, MAX_ADMIN_REASON_BYTES};
use crate::muc::room::{Role, RoleItem};

const USER: &str = "http://jabber.org/protocol/muc#user";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const REASON: &str = "Avaunt, you cullion!";

fn item(nick: &str, role: &str) -> El {
    el("item", ADMIN_NAMESPACE)
        .attr("nick", nick)
        .attr("role", role)
}

fn because(item: El, reason: &str) -> El {
    item.child(el("reason", ADMIN_NAMESPACE).text(reason))
}

fn query(items: Vec<El>) -> El {
    items
        .into_iter()
        .fold(el("query", ADMIN_NAMESPACE), El::child)
}

fn parse(items: Vec<El>) -> Result<Vec<RoleItem>, StanzaErrorCondition> {
    let request = stanza(
        StanzaType::Iq(IqType::Set),
        ALICE,
        ROOM,
        Some("kick1"),
        &[query(items)],
    );
    let view = request.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    admin::parse(IqType::Set, &query)
}

fn read(nick: &str, role: Option<Role>, reason: Option<&str>) -> RoleItem {
    RoleItem {
        nick: nick.into(),
        role,
        reason: reason.map(Into::into),
    }
}

fn room_with_bob_and_carol() -> Harness {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();
    h
}

#[test]
fn role_sets_of_the_specification_are_read() {
    let worthy = "A worthy fellow.";
    let cases = [
        (
            "Example 89",
            vec![because(item("pistol", "none"), REASON)],
            vec![read("pistol", None, Some(REASON))],
        ),
        (
            "Examples 94 and 141",
            vec![item("thirdwitch", "participant")],
            vec![read("thirdwitch", Some(Role::Participant), None)],
        ),
        (
            "Example 98",
            vec![item("thirdwitch", "visitor")],
            vec![read("thirdwitch", Some(Role::Visitor), None)],
        ),
        (
            "Example 105",
            vec![
                item("Hecate", "visitor"),
                because(item("rosencrantz", "participant"), worthy),
                because(item("guildenstern", "participant"), worthy),
            ],
            vec![
                read("Hecate", Some(Role::Visitor), None),
                read("rosencrantz", Some(Role::Participant), Some(worthy)),
                read("guildenstern", Some(Role::Participant), Some(worthy)),
            ],
        ),
        (
            "Example 137",
            vec![item("thirdwitch", "moderator")],
            vec![read("thirdwitch", Some(Role::Moderator), None)],
        ),
        (
            "Example 148",
            vec![
                item("thirdwitch", "participant"),
                item("Hecate", "moderator"),
            ],
            vec![
                read("thirdwitch", Some(Role::Participant), None),
                read("Hecate", Some(Role::Moderator), None),
            ],
        ),
    ];
    for (example, items, expected) in cases {
        assert_eq!(parse(items), Ok(expected), "{example}");
    }
}

#[test]
fn role_sets_at_their_bounds_are_read_and_empty_reasons_dropped() {
    let items = (0..MAX_ADMIN_ITEMS)
        .map(|index| item(&format!("witch{index}"), "visitor"))
        .collect();
    assert_eq!(parse(items).map(|items| items.len()), Ok(MAX_ADMIN_ITEMS));

    let longest = "r".repeat(MAX_ADMIN_REASON_BYTES);
    assert_eq!(
        parse(vec![because(item("pistol", "none"), &longest)]),
        Ok(vec![read("pistol", None, Some(&longest))])
    );
    assert_eq!(
        parse(vec![because(item("pistol", "none"), "")]),
        Ok(vec![read("pistol", None, None)])
    );
}

#[test]
fn malformed_role_requests_are_refused_before_the_room_sees_them() {
    let h = room_with_bob_and_carol();
    let too_many = (0..=MAX_ADMIN_ITEMS)
        .map(|index| item(&format!("witch{index}"), "visitor"))
        .collect();
    let too_long = "r".repeat(MAX_ADMIN_REASON_BYTES + 1);
    let cases = [
        (
            "role and affiliation",
            IqType::Set,
            ALICE,
            query(vec![item("thirdwitch", "none").attr("affiliation", "none")]),
            ("modify", "bad-request"),
        ),
        (
            "affiliation only",
            IqType::Set,
            ALICE,
            query(vec![
                el("item", ADMIN_NAMESPACE)
                    .attr("jid", BOB)
                    .attr("affiliation", "member"),
            ]),
            ("cancel", "service-unavailable"),
        ),
        (
            "a get",
            IqType::Get,
            ALICE,
            query(vec![el("item", ADMIN_NAMESPACE).attr("role", "visitor")]),
            ("cancel", "service-unavailable"),
        ),
        (
            "too many items",
            IqType::Set,
            ALICE,
            query(too_many),
            ("modify", "not-acceptable"),
        ),
        (
            "too long a reason",
            IqType::Set,
            ALICE,
            query(vec![because(item("thirdwitch", "none"), &too_long)]),
            ("modify", "not-acceptable"),
        ),
        (
            "two reasons",
            IqType::Set,
            ALICE,
            query(vec![because(
                because(item("thirdwitch", "none"), REASON),
                REASON,
            )]),
            ("modify", "bad-request"),
        ),
        (
            "no item",
            IqType::Set,
            ALICE,
            query(Vec::new()),
            ("modify", "bad-request"),
        ),
        (
            "an unknown role",
            IqType::Set,
            ALICE,
            query(vec![item("thirdwitch", "king")]),
            ("modify", "bad-request"),
        ),
        (
            "no nick",
            IqType::Set,
            ALICE,
            query(vec![el("item", ADMIN_NAMESPACE).attr("role", "none")]),
            ("modify", "bad-request"),
        ),
        (
            "an invalid nick",
            IqType::Set,
            ALICE,
            query(vec![item("", "none")]),
            ("modify", "bad-request"),
        ),
        (
            "a bare sender",
            IqType::Set,
            "alice@localhost",
            query(vec![item("thirdwitch", "none")]),
            ("modify", "bad-request"),
        ),
    ];
    for (shape, kind, from, payload, expected) in cases {
        let result = h.send(iq(kind, from, ROOM, payload));
        assert!(result.is_err(), "{shape}: refused by the handler");
        assert_refused(&h, result, from, expected);
        let delivered = h.delivered();
        assert!(delivered.is_empty(), "{shape}: {delivered:?}");
    }
}

#[test]
fn kick_reaches_the_kicked_occupant_then_the_moderator_then_the_others() {
    let h = room_with_bob_and_carol();
    let request = query(vec![because(item("thirdwitch", "none"), REASON)]);
    h.send(iq(IqType::Set, ALICE, ROOM, request)).unwrap();
    let sent: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.xml))
        .collect();
    let kicked = |to: &str, jid: &str, codes: &str| {
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{THIRDWITCH}\" to=\"{to}\" type=\"unavailable\"><x xmlns=\"{USER}\"><item affiliation=\"none\" role=\"none\"{jid}><actor nick=\"firstwitch\"/><reason>{REASON}</reason></item>{codes}</x></presence>"
        )
    };
    let bob_jid = format!(" jid=\"{BOB}\"");
    let expected = [
        (
            BOB,
            kicked(BOB, "", "<status code=\"110\"/><status code=\"307\"/>"),
        ),
        (
            ALICE,
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"iq1\" type=\"result\"/>"
            ),
        ),
        (ALICE, kicked(ALICE, &bob_jid, "<status code=\"307\"/>")),
        (CAROL, kicked(CAROL, "", "<status code=\"307\"/>")),
    ];
    let expected: Vec<(String, String)> = expected
        .into_iter()
        .map(|(to, xml)| (to.to_owned(), xml))
        .collect();
    assert_eq!(sent, expected);

    h.send(iq(
        IqType::Set,
        ALICE,
        ROOM,
        query(vec![item("thirdwitch", "none")]),
    ))
    .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(
        delivered[0].xml.contains("<item-not-found"),
        "the kicked nick is free: {}",
        delivered[0].xml
    );
}

#[test]
fn refused_item_is_named_in_the_error() {
    let h = room_with_bob_and_carol();
    for (from, nick, role, condition) in [
        (CAROL, "thirdwitch", "none", "forbidden"),
        (ALICE, "firstwitch", "visitor", "not-allowed"),
        (ALICE, "nobody", "participant", "item-not-found"),
    ] {
        let payload = query(vec![because(item(nick, role), REASON)]);
        h.send(iq(IqType::Set, from, ROOM, payload)).unwrap();
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert_eq!(delivered[0].to, from);
        let xml = &delivered[0].xml;
        assert!(
            xml.starts_with("<iq ") && xml.contains("type=\"error\""),
            "{xml}"
        );
        let echoed = format!(
            "<query xmlns=\"{ADMIN_NAMESPACE}\"><item nick=\"{nick}\" role=\"{role}\"/></query>"
        );
        assert!(xml.contains(&echoed), "{xml}");
        assert!(
            xml.contains(&format!("<{condition} xmlns=\"{STANZAS}\"/>")),
            "{xml}"
        );
        assert!(!xml.contains(REASON), "{xml}");
    }
}

#[test]
fn role_request_to_an_absent_room_is_item_not_found() {
    let h = Harness::new(None);
    let result = h.send(iq(
        IqType::Set,
        ALICE,
        ROOM,
        query(vec![item("thirdwitch", "none")]),
    ));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
}

#[test]
fn moderator_of_another_resource_moderates_without_an_actor() {
    let h = room_with_bob_and_carol();
    let phone = "alice@localhost/phone";
    h.send(iq(
        IqType::Set,
        phone,
        ROOM,
        query(vec![item("secondwitch", "visitor")]),
    ))
    .unwrap();
    let delivered = h.delivered();
    assert!(
        delivered
            .iter()
            .any(|out| out.to == phone && out.xml.contains("type=\"result\"")),
        "{delivered:?}"
    );
    let updates: Vec<&str> = delivered
        .iter()
        .filter(|out| out.from == SECONDWITCH)
        .map(|out| out.xml.as_str())
        .collect();
    assert_eq!(updates.len(), 3, "{delivered:?}");
    for xml in updates {
        assert!(xml.contains("role=\"visitor\""), "{xml}");
        assert!(!xml.contains("<actor"), "{xml}");
    }
    assert!(
        delivered.iter().all(|out| out.from != FIRSTWITCH),
        "{delivered:?}"
    );
}
