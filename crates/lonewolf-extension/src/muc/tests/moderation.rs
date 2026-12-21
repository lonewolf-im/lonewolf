// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::stanza::rsm::NAMESPACE as RSM;
use lonewolf_xmpp::stanza::{IqType, MessageType, RoutedStanza, StanzaErrorCondition, StanzaType};

use super::config::moderated_room_with_bob;
use super::rooms::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, assert_refused, error_of,
    iq, join, leave, room_with_bob,
};
use super::support::{El, G, Harness, el, stanza};
use crate::delivery::DeliveryError;
use crate::muc::admin::{
    self, AdminRequest, MAX_ADMIN_ITEMS, MAX_ADMIN_ITEMS_PER_PAGE, MAX_ADMIN_REASON_BYTES,
    page_request,
};
use crate::muc::message::submitted_form;
use crate::muc::room::{PagePosition, PageRequest, Role, RoleItem, VoiceRequest};
use crate::muc::{ADMIN_NAMESPACE, voice};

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

pub(super) fn scratch() -> Result<Arena<G>, DeliveryError> {
    Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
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
    match admin::parse(IqType::Set, &query, scratch)? {
        AdminRequest::Roles(items) => Ok(items),
        other => panic!("a role set read as {other:?}"),
    }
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
            "a role item then an affiliation item",
            IqType::Set,
            ALICE,
            query(vec![
                item("thirdwitch", "none"),
                el("item", ADMIN_NAMESPACE)
                    .attr("jid", BOB)
                    .attr("affiliation", "member"),
            ]),
            ("modify", "bad-request"),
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
fn an_owners_session_outside_the_room_changes_moderators_only_and_without_an_actor() {
    let h = room_with_bob_and_carol();
    let phone = "alice@localhost/phone";
    let result = h.send(iq(
        IqType::Set,
        phone,
        ROOM,
        query(vec![item("secondwitch", "visitor")]),
    ));
    assert_refused(&h, result, phone, ("auth", "forbidden"));

    h.send(iq(
        IqType::Set,
        phone,
        ROOM,
        query(vec![item("secondwitch", "moderator")]),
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
        assert!(xml.contains("role=\"moderator\""), "{xml}");
        assert!(!xml.contains("<actor"), "{xml}");
    }
    assert!(
        delivered.iter().all(|out| out.from != FIRSTWITCH),
        "{delivered:?}"
    );
}

const BUDGET: usize = 9_000;

fn listed(role: &str) -> El {
    el("item", ADMIN_NAMESPACE).attr("role", role)
}

fn paging(children: &[(&'static str, &str)]) -> El {
    children.iter().fold(el("set", RSM), |set, (name, text)| {
        let child = el(name, RSM);
        set.child(if text.is_empty() {
            child
        } else {
            child.text(text)
        })
    })
}

fn list_request(from: &str, query: El) -> RoutedStanza<G> {
    iq(IqType::Get, from, ROOM, query)
}

fn parse_list(query: El) -> Result<(Role, PageRequest), StanzaErrorCondition> {
    let request = stanza(
        StanzaType::Iq(IqType::Get),
        "bard@localhost/globe",
        ROOM,
        Some("voice3"),
        &[query],
    );
    let view = request.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    match admin::parse(IqType::Get, &query, scratch)? {
        AdminRequest::RoleList { role, paging } => Ok((role, page_request(paging, BUDGET))),
        other => panic!("a role list request read as {other:?}"),
    }
}

fn pages(max: usize, position: PagePosition) -> PageRequest {
    PageRequest {
        paged: true,
        max,
        position,
        budget: BUDGET,
    }
}

#[test]
fn role_list_requests_of_the_specification_are_read_with_and_without_a_set() {
    let whole = PageRequest {
        paged: false,
        max: MAX_ADMIN_ITEMS_PER_PAGE,
        position: PagePosition::Start,
        budget: BUDGET,
    };
    let cases = [
        (
            "Example 103",
            query(vec![listed("participant")]),
            (Role::Participant, whole.clone()),
        ),
        (
            "Example 146",
            query(vec![listed("moderator")]),
            (Role::Moderator, whole.clone()),
        ),
        (
            "visitors",
            query(vec![listed("visitor")]),
            (Role::Visitor, whole),
        ),
        (
            "Example 103 in pages",
            query(vec![
                listed("participant"),
                paging(&[("max", "2"), ("after", "Guildenstern")]),
            ]),
            (
                Role::Participant,
                pages(2, PagePosition::After("Guildenstern".into())),
            ),
        ),
        (
            "Example 146 from the end",
            query(vec![listed("moderator"), paging(&[("before", "")])]),
            (
                Role::Moderator,
                pages(MAX_ADMIN_ITEMS_PER_PAGE, PagePosition::End),
            ),
        ),
        (
            "a page before a nick",
            query(vec![
                paging(&[("max", "1000"), ("before", "Polo")]),
                listed("participant"),
            ]),
            (
                Role::Participant,
                pages(
                    MAX_ADMIN_ITEMS_PER_PAGE,
                    PagePosition::Before("Polo".into()),
                ),
            ),
        ),
        (
            "a position",
            query(vec![
                listed("visitor"),
                paging(&[("max", "0"), ("index", "3")]),
            ]),
            (Role::Visitor, pages(0, PagePosition::Index(3))),
        ),
    ];
    for (example, request, expected) in cases {
        assert_eq!(parse_list(request), Ok(expected), "{example}");
    }
}

#[test]
fn malformed_role_list_requests_are_refused_before_the_room_sees_them() {
    let h = room_with_bob_and_carol();
    let stranger = "dave@localhost/cave";
    let long = "z".repeat(1_024);
    let bad = ("modify", "bad-request");
    let cases = || {
        [
            ("role none", vec![listed("none")], bad),
            ("unknown role", vec![listed("king")], bad),
            ("no item", Vec::new(), bad),
            ("no role", vec![el("item", ADMIN_NAMESPACE)], bad),
            (
                "two items",
                vec![listed("participant"), listed("visitor")],
                bad,
            ),
            (
                "role and affiliation",
                vec![listed("participant").attr("affiliation", "member")],
                bad,
            ),
            (
                "affiliation none",
                vec![el("item", ADMIN_NAMESPACE).attr("affiliation", "none")],
                bad,
            ),
            (
                "two sets",
                vec![
                    listed("participant"),
                    paging(&[("max", "2")]),
                    paging(&[("max", "2")]),
                ],
                bad,
            ),
            (
                "max not a number",
                vec![listed("participant"), paging(&[("max", "two")])],
                bad,
            ),
            (
                "after and before",
                vec![
                    listed("participant"),
                    paging(&[("after", "a"), ("before", "b")]),
                ],
                bad,
            ),
            (
                "index and after",
                vec![
                    listed("participant"),
                    paging(&[("index", "1"), ("after", "a")]),
                ],
                bad,
            ),
            (
                "uid after too long",
                vec![listed("participant"), paging(&[("after", &long)])],
                ("cancel", "item-not-found"),
            ),
            (
                "uid before too long",
                vec![listed("participant"), paging(&[("before", &long)])],
                ("cancel", "item-not-found"),
            ),
        ]
    };
    for from in [ALICE, BOB, stranger] {
        for (shape, items, expected) in cases() {
            let result = h.send(list_request(from, query(items)));
            assert!(
                result.is_err(),
                "{shape} from {from}: refused by the handler"
            );
            assert_refused(&h, result, from, expected);
        }
    }
    let result = h.send(list_request(
        "alice@localhost",
        query(vec![listed("participant")]),
    ));
    assert_refused(&h, result, "alice@localhost", bad);
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "{delivered:?}");
}

fn list_reply(to: &str, items: &str) -> String {
    let query = if items.is_empty() {
        format!("<query xmlns=\"{ADMIN_NAMESPACE}\"/>")
    } else {
        format!("<query xmlns=\"{ADMIN_NAMESPACE}\">{items}</query>")
    };
    format!(
        "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"iq1\" type=\"result\">{query}</iq>"
    )
}

fn listed_item(affiliation: &str, jid: &str, nick: &str, role: &str) -> String {
    format!("<item affiliation=\"{affiliation}\" jid=\"{jid}\" nick=\"{nick}\" role=\"{role}\"/>")
}

fn reply_to(h: &Harness, from: &str, role: &str) -> String {
    h.send(list_request(from, query(vec![listed(role)])))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, from);
    delivered[0].xml.clone()
}

#[test]
fn moderators_and_owners_read_role_lists_with_full_jids_in_nick_order() {
    let h = room_with_bob_and_carol();
    let participants = [
        listed_item("none", CAROL, "secondwitch", "participant"),
        listed_item("none", BOB, "thirdwitch", "participant"),
    ]
    .concat();
    let moderators = listed_item("owner", ALICE, "firstwitch", "moderator");
    for from in [ALICE, "alice@localhost/phone"] {
        assert_eq!(
            reply_to(&h, from, "participant"),
            list_reply(from, &participants)
        );
        assert_eq!(
            reply_to(&h, from, "moderator"),
            list_reply(from, &moderators)
        );
        assert_eq!(reply_to(&h, from, "visitor"), list_reply(from, ""));
    }

    h.send(iq(
        IqType::Set,
        ALICE,
        ROOM,
        query(vec![item("thirdwitch", "moderator")]),
    ))
    .unwrap();
    h.delivered();
    let moderators = [
        listed_item("owner", ALICE, "firstwitch", "moderator"),
        listed_item("none", BOB, "thirdwitch", "moderator"),
    ]
    .concat();
    assert_eq!(reply_to(&h, BOB, "moderator"), list_reply(BOB, &moderators));
}

#[test]
fn others_are_forbidden_to_read_role_lists() {
    let h = room_with_bob_and_carol();
    for from in [BOB, CAROL, "bob@localhost/desk", "dave@localhost/cave"] {
        let result = h.send(list_request(from, query(vec![listed("participant")])));
        assert_refused(&h, result, from, ("auth", "forbidden"));
    }
}

#[test]
fn role_list_of_an_absent_or_locked_room_is_item_not_found_to_non_owners() {
    let h = Harness::new(None);
    let result = h.send(list_request(ALICE, query(vec![listed("moderator")])));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));

    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    let result = h.send(list_request(BOB, query(vec![listed("moderator")])));
    assert_refused(&h, result, BOB, ("cancel", "item-not-found"));
    assert_eq!(
        reply_to(&h, ALICE, "moderator"),
        list_reply(
            ALICE,
            &listed_item("owner", ALICE, "firstwitch", "moderator")
        )
    );
}

const DATA: &str = "jabber:x:data";
const REQUEST: &str = "http://jabber.org/protocol/muc#request";
const HAG: &str = "hag66@shakespeare.lit/pda";

fn form_field(var: &str, values: &[&str]) -> El {
    values
        .iter()
        .fold(el("field", DATA).attr("var", var), |field, value| {
            field.child(el("value", DATA).text(value))
        })
}

fn request_type() -> El {
    form_field("FORM_TYPE", &[REQUEST]).attr("type", "hidden")
}

fn submitted(fields: Vec<El>) -> El {
    fields
        .into_iter()
        .fold(el("x", DATA).attr("type", "submit"), El::child)
}

pub(super) fn normal(from: &str, children: &[El]) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Normal),
        from,
        ROOM,
        Some("voice1"),
        children,
    )
}

fn voice_request() -> El {
    submitted(vec![
        request_type(),
        form_field("muc#role", &["participant"]),
    ])
}

pub(super) fn decision(nick: &str, jid: &str, allow: &str) -> El {
    submitted(vec![
        request_type(),
        form_field("muc#role", &["participant"]),
        form_field("muc#jid", &[jid]),
        form_field("muc#roomnick", &[nick]),
        form_field("muc#request_allow", &[allow]),
    ])
}

pub(super) fn parse_voice(form: El) -> Result<Option<VoiceRequest>, StanzaErrorCondition> {
    let message = normal(HAG, &[el("body", CLIENT).text("Let me speak"), form]);
    let view = message.resolve().unwrap();
    let Some(form) = submitted_form(&view, voice::REQUEST_FORM_TYPE).unwrap() else {
        return Ok(None);
    };
    let scratch = || Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError);
    voice::parse::<G, _>(&form, scratch).map(Some)
}

fn decided(nick: &str, jid: &str, allow: bool) -> VoiceRequest {
    VoiceRequest::Decide {
        nick: nick.into(),
        jid: jid.into(),
        allow,
    }
}

#[test]
fn voice_forms_of_the_specification_are_read() {
    assert_eq!(parse_voice(voice_request()), Ok(Some(VoiceRequest::Ask)));
    let labelled = submitted(vec![
        form_field("FORM_TYPE", &[REQUEST]),
        form_field("muc#role", &["participant"])
            .attr("type", "list-single")
            .attr("label", "Requested role"),
        form_field("muc#roomnick", &["thirdwitch"]),
        form_field("muc#request_allowed", &["true"]),
    ]);
    assert_eq!(
        parse_voice(labelled),
        Ok(Some(VoiceRequest::Ask)),
        "Example 79, where an unknown field decides nothing"
    );
    assert_eq!(
        parse_voice(decision("thirdwitch", HAG, "true")),
        Ok(Some(decided("thirdwitch", HAG, true))),
        "Example 109"
    );
    assert_eq!(
        parse_voice(decision("thirdwitch", "HAG66@Shakespeare.LIT/pda", "0")),
        Ok(Some(decided("thirdwitch", HAG, false))),
        "the JID is normalized"
    );
}

#[test]
fn malformed_voice_forms_are_refused_before_the_room_sees_them() {
    let h = room_with_bob_and_carol();
    let cases = [
        (
            "a moderator role",
            submitted(vec![request_type(), form_field("muc#role", &["moderator"])]),
        ),
        ("no role", submitted(vec![request_type()])),
        (
            "two roles",
            submitted(vec![
                request_type(),
                form_field("muc#role", &["participant"]),
                form_field("muc#role", &["participant"]),
            ]),
        ),
        (
            "two values",
            submitted(vec![
                request_type(),
                form_field("muc#role", &["participant", "participant"]),
            ]),
        ),
        (
            "a decision with an empty role",
            submitted(vec![
                request_type(),
                form_field("muc#role", &[]),
                form_field("muc#jid", &[BOB]),
                form_field("muc#roomnick", &["thirdwitch"]),
                form_field("muc#request_allow", &["1"]),
            ]),
        ),
        (
            "a decision of no boolean",
            decision("thirdwitch", BOB, "yes"),
        ),
        (
            "a decision for a bare JID",
            decision("thirdwitch", "bob@localhost", "1"),
        ),
        (
            "a decision for an invalid JID",
            decision("thirdwitch", "@localhost", "1"),
        ),
        ("a decision for an empty nick", decision("", BOB, "1")),
        (
            "a decision without a nick",
            submitted(vec![
                request_type(),
                form_field("muc#role", &["participant"]),
                form_field("muc#jid", &[BOB]),
                form_field("muc#request_allow", &["1"]),
            ]),
        ),
        (
            "a decision without a JID",
            submitted(vec![
                request_type(),
                form_field("muc#role", &["participant"]),
                form_field("muc#roomnick", &["thirdwitch"]),
                form_field("muc#request_allow", &["1"]),
            ]),
        ),
    ];
    for (shape, form) in cases {
        let result = h.send(normal(BOB, &[form]));
        assert!(result.is_err(), "{shape}: refused by the handler");
        assert_refused(&h, result, BOB, ("modify", "bad-request"));
        let delivered = h.delivered();
        assert!(delivered.is_empty(), "{shape}: {delivered:?}");
    }
}

#[test]
fn other_normal_messages_to_the_room_stay_service_unavailable() {
    let h = room_with_bob_and_carol();
    let unsubmitted = el("x", DATA)
        .attr("type", "form")
        .child(request_type())
        .child(form_field("muc#role", &["participant"]));
    let cases = [
        ("a body", el("body", CLIENT).text("Let me speak")),
        ("an unsubmitted form", unsubmitted),
        (
            "a form of another type",
            submitted(vec![form_field(
                "FORM_TYPE",
                &["http://jabber.org/protocol/muc#roomconfig"],
            )]),
        ),
        (
            "an untyped form",
            submitted(vec![form_field("muc#role", &["participant"])]),
        ),
        (
            "another form type before its own",
            submitted(vec![
                form_field("FORM_TYPE", &["http://jabber.org/protocol/muc#roomconfig"]),
                request_type(),
                form_field("muc#role", &["participant"]),
            ]),
        ),
    ];
    for (shape, child) in cases {
        let result = h.send(normal(BOB, &[child]));
        assert!(result.is_err(), "{shape}: refused by the handler");
        assert_refused(&h, result, BOB, ("cancel", "service-unavailable"));
    }
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "{delivered:?}");
}

#[test]
fn voice_request_to_an_absent_room_is_item_not_found_from_the_room() {
    let h = Harness::new(None);
    h.send(normal(BOB, &[voice_request()])).unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert!(routed[0].starts_with("<message ") && routed[0].contains(&format!("from=\"{ROOM}\"")));
    assert_eq!(
        error_of(&routed[0]),
        ("cancel".to_owned(), "item-not-found".to_owned())
    );
}

#[test]
fn visitor_voice_request_reaches_only_the_moderator_and_its_approval_everyone() {
    let h = Harness::new(None);
    moderated_room_with_bob(&h, Vec::new());
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();

    h.send(normal(BOB, &[voice_request()])).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        (delivered[0].to.as_str(), delivered[0].from.as_str()),
        (ALICE, ROOM)
    );
    let xml = &delivered[0].xml;
    for field in [
        format!("<value>{BOB}</value>"),
        "<value>thirdwitch</value>".to_owned(),
        "var=\"muc#request_allow\"><value>false</value>".to_owned(),
    ] {
        assert!(xml.contains(&field), "{xml}");
    }

    h.send(normal(CAROL, &[decision("thirdwitch", BOB, "true")]))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        error_of(&delivered[0].xml),
        ("auth".to_owned(), "forbidden".to_owned())
    );

    h.send(normal(ALICE, &[decision("thirdwitch", BOB, "true")]))
        .unwrap();
    let delivered = h.delivered();
    let granted: Vec<&str> = delivered.iter().map(|out| out.to.as_str()).collect();
    assert_eq!(granted, [ALICE, BOB, CAROL]);
    for out in &delivered {
        assert_eq!(out.from, THIRDWITCH);
        assert!(
            out.xml.starts_with("<presence ")
                && out.xml.contains("role=\"participant\"")
                && out.xml.contains("<actor nick=\"firstwitch\"/>"),
            "{}",
            out.xml
        );
    }
    assert!(h.routed().is_empty(), "the moderator gets no other answer");
}

#[test]
fn deleted_account_rejoins_without_its_remembered_voice() {
    let h = Harness::new(None);
    moderated_room_with_bob(&h, Vec::new());
    let grant = query(vec![item("thirdwitch", "participant")]);
    h.send(iq(IqType::Set, ALICE, ROOM, grant)).unwrap();
    h.delivered();
    leave(&h, BOB, "room", "thirdwitch");

    h.delete_account("bob@localhost");
    h.send(join(BOB, THIRDWITCH)).unwrap();
    let rejoined = h.delivered();
    assert!(
        rejoined.iter().any(|out| out.to == BOB
            && out.xml.contains("role=\"visitor\"")
            && out.xml.contains("<status code=\"110\"/>")),
        "{rejoined:?}"
    );
}
