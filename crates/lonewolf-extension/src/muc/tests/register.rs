// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, StanzaErrorCondition};

use super::account::affiliate;
use super::affiliations::{item, query};
use super::config::field;
use super::moderation::{normal, parse_voice, scratch};
use super::persistence::{create, persistent_room, submit};
use super::rooms::{
    ALICE, BOB, CAROL, HEATH, ROOM, SECONDWITCH, assert_refused, change_subject, enter, error_of,
    iq, join, open_room,
};
use super::support::{El, Harness, SERVICE, el};
use crate::muc::message::submitted_form;
use crate::muc::register::{self, Decision, JID_FIELD, RegisterRequest};
use crate::muc::room::{MAX_RESERVED_NICK_BYTES, OWN_WRITE_INTERVAL, VoiceRequest};

const DATA: &str = "jabber:x:data";
const REGISTER: &str = "jabber:iq:register";
const FORM: &str = "http://jabber.org/protocol/muc#register";
const ROOMNICK: &str = "muc#register_roomnick";
const ALLOW: &str = "muc#register_allow";
const HAG: &str = "hag66@shakespeare.lit/pda";
const HAG_BARE: &str = "hag66@shakespeare.lit";

fn form_type() -> El {
    field("FORM_TYPE", &[FORM])
}

fn submitted(fields: Vec<El>) -> El {
    fields
        .into_iter()
        .fold(el("x", DATA).attr("type", "submit"), El::child)
}

pub(super) fn registering(children: Vec<El>) -> El {
    children.into_iter().fold(el("query", REGISTER), El::child)
}

pub(super) fn reserving(nick: &str) -> El {
    registering(vec![submitted(vec![form_type(), field(ROOMNICK, &[nick])])])
}

fn releasing() -> El {
    registering(vec![el("remove", REGISTER)])
}

pub(super) fn decision(jid: &str, nick: &str, allow: &str) -> El {
    submitted(vec![
        form_type(),
        field(ROOMNICK, &[nick]),
        field(JID_FIELD, &[jid]),
        field(ALLOW, &[allow]),
    ])
}

fn parse_decision(form: El) -> Result<Option<Decision>, StanzaErrorCondition> {
    let message = normal(ALICE, &[form]);
    let view = message.resolve().unwrap();
    submitted_form(&view, register::REGISTER_FORM_TYPE)
        .unwrap()
        .map(|form| register::decision(&form, scratch))
        .transpose()
}

fn decided(jid: &str, nick: &str, allow: bool) -> Decision {
    Decision {
        jid: jid.into(),
        nick: nick.into(),
        allow,
    }
}

fn parse(kind: IqType, query: El) -> Result<RegisterRequest, StanzaErrorCondition> {
    let request = iq(kind, HAG, ROOM, query);
    let view = request.resolve().unwrap();
    let child = view.children().unwrap().next().unwrap().unwrap();
    register::parse(kind, &child)
}

fn reserve(nick: &str) -> RegisterRequest {
    RegisterRequest::Reserve { nick: nick.into() }
}

#[test]
fn requests_of_the_specification_are_read() {
    assert_eq!(
        parse(IqType::Get, registering(Vec::new())),
        Ok(RegisterRequest::Requirements),
        "Example 66"
    );
    let personal = submitted(vec![
        form_type(),
        field("muc#register_first", &["Brunhilde"]),
        field("muc#register_last", &["Entwhistle-Throckmorton"]),
        field(ROOMNICK, &["thirdwitch"]),
        field("muc#register_url", &["http://witchesonline/~hag66/"]),
        field("muc#register_email", &["hag66@witchesonline"]),
        field("muc#register_faqentry", &["Just another witch.", "Boo!"]),
    ]);
    assert_eq!(
        parse(IqType::Set, registering(vec![personal])),
        Ok(reserve("thirdwitch")),
        "Example 71"
    );
    assert_eq!(
        parse(IqType::Set, releasing()),
        Ok(RegisterRequest::Release)
    );
}

#[test]
fn the_first_form_type_decides_what_a_form_with_two_is() {
    let request = || field("FORM_TYPE", &["http://jabber.org/protocol/muc#request"]);
    let query = registering(vec![submitted(vec![
        form_type(),
        request(),
        field(ROOMNICK, &["thirdwitch"]),
    ])]);
    assert_eq!(parse(IqType::Set, query), Ok(reserve("thirdwitch")));

    let both = |first: El, second: El| {
        submitted(vec![
            first,
            second,
            field("muc#role", &["participant"]),
            field(ROOMNICK, &["thirdwitch"]),
            field(JID_FIELD, &[HAG_BARE]),
            field(ALLOW, &["1"]),
        ])
    };
    assert_eq!(
        parse_decision(both(form_type(), request())),
        Ok(Some(decided(HAG_BARE, "thirdwitch", true)))
    );
    assert_eq!(parse_voice(both(form_type(), request())), Ok(None));
    assert_eq!(parse_decision(both(request(), form_type())), Ok(None));
    assert_eq!(
        parse_voice(both(request(), form_type())),
        Ok(Some(VoiceRequest::Ask))
    );
}

#[test]
fn a_nickname_is_normalized_and_bounded() {
    let longest = "n".repeat(MAX_RESERVED_NICK_BYTES);
    for (nick, expected) in [
        ("third\u{a0}witch", Ok(reserve("third witch"))),
        (longest.as_str(), Ok(reserve(&longest))),
        (
            &format!("{longest}n"),
            Err(StanzaErrorCondition::NotAcceptable),
        ),
        (&"n".repeat(8_000), Err(StanzaErrorCondition::NotAcceptable)),
        ("third\u{200d}witch", Err(StanzaErrorCondition::BadRequest)),
        (" ", Err(StanzaErrorCondition::BadRequest)),
        ("\u{5d0}a", Err(StanzaErrorCondition::BadRequest)),
        ("\u{1f600}", Err(StanzaErrorCondition::BadRequest)),
        ("\u{210c}eath", Ok(reserve("Heath"))),
        (
            &"\u{fdfa}".repeat(8),
            Err(StanzaErrorCondition::NotAcceptable),
        ),
        ("\u{5d0}\u{5d1}", Ok(reserve("\u{5d0}\u{5d1}"))),
        ("", Err(StanzaErrorCondition::BadRequest)),
    ] {
        assert_eq!(parse(IqType::Set, reserving(nick)), expected, "{nick:?}");
    }
}

#[test]
fn a_set_without_one_readable_form_or_a_lone_remove_is_a_bad_request() {
    let nick = || field(ROOMNICK, &["thirdwitch"]);
    let form = || submitted(vec![form_type(), nick()]);
    for (shape, children) in [
        ("nothing", Vec::new()),
        (
            "legacy fields",
            vec![el("username", REGISTER).text("thirdwitch")],
        ),
        ("another form type", {
            let other = field("FORM_TYPE", &["http://jabber.org/protocol/muc#request"]);
            vec![submitted(vec![other, nick()])]
        }),
        ("another form type before its own", {
            let other = field("FORM_TYPE", &["http://jabber.org/protocol/muc#request"]);
            vec![submitted(vec![other, form_type(), nick()])]
        }),
        ("no form type", vec![submitted(vec![nick()])]),
        ("no nickname", vec![submitted(vec![form_type()])]),
        (
            "a nickname without a value",
            vec![submitted(vec![form_type(), field(ROOMNICK, &[])])],
        ),
        (
            "two values",
            vec![submitted(vec![
                form_type(),
                field(ROOMNICK, &["thirdwitch", "hag"]),
            ])],
        ),
        (
            "two nicknames",
            vec![submitted(vec![form_type(), nick(), nick()])],
        ),
        ("two forms", vec![form(), form()]),
        (
            "a cancelled form",
            vec![el("x", DATA).attr("type", "cancel")],
        ),
        (
            "an unsubmitted form",
            vec![
                el("x", DATA)
                    .attr("type", "form")
                    .child(form_type())
                    .child(nick()),
            ],
        ),
        ("a remove and a form", vec![el("remove", REGISTER), form()]),
        (
            "a remove and another child",
            vec![el("username", REGISTER).text("hag"), el("remove", REGISTER)],
        ),
        (
            "two removes",
            vec![el("remove", REGISTER), el("remove", REGISTER)],
        ),
        ("a remove of another namespace", vec![el("remove", DATA)]),
    ] {
        assert_eq!(
            parse(IqType::Set, registering(children)),
            Err(StanzaErrorCondition::BadRequest),
            "{shape}"
        );
    }
}

#[test]
fn decisions_are_read_with_a_normalized_bare_jid_and_nickname() {
    for (form, expected) in [
        (
            decision(HAG_BARE, "thirdwitch", "true"),
            Some(decided(HAG_BARE, "thirdwitch", true)),
        ),
        (
            decision("HAG66@Shakespeare.LIT/pda", "third\u{a0}witch", "1"),
            Some(decided(HAG_BARE, "third witch", true)),
        ),
        (
            decision(HAG_BARE, "\u{210c}eath", "1"),
            Some(decided(HAG_BARE, "Heath", true)),
        ),
        (
            decision(HAG_BARE, "thirdwitch", "0"),
            Some(decided(HAG_BARE, "thirdwitch", false)),
        ),
        (
            decision(HAG_BARE, "thirdwitch", "false").child(field("muc#register_first", &["Hag"])),
            Some(decided(HAG_BARE, "thirdwitch", false)),
        ),
        (
            decision(HAG_BARE, "thirdwitch", "1").attr("type", "form"),
            None,
        ),
    ] {
        assert_eq!(parse_decision(form), Ok(expected));
    }
}

#[test]
fn malformed_decisions_are_refused_before_the_room_sees_them() {
    let h = harness();
    let nick = || field(ROOMNICK, &["thirdwitch"]);
    let jid = || field(JID_FIELD, &[HAG_BARE]);
    let allow = || field(ALLOW, &["1"]);
    for (shape, form, condition) in [
        (
            "no nickname",
            submitted(vec![form_type(), jid(), allow()]),
            "bad-request",
        ),
        (
            "no address",
            submitted(vec![form_type(), nick(), allow()]),
            "bad-request",
        ),
        (
            "no decision",
            submitted(vec![form_type(), nick(), jid()]),
            "bad-request",
        ),
        (
            "two nicknames",
            submitted(vec![form_type(), nick(), nick(), jid(), allow()]),
            "bad-request",
        ),
        (
            "two addresses",
            submitted(vec![
                form_type(),
                nick(),
                field(JID_FIELD, &[HAG_BARE, HAG_BARE]),
                allow(),
            ]),
            "bad-request",
        ),
        (
            "no boolean",
            decision(HAG_BARE, "thirdwitch", "yes"),
            "bad-request",
        ),
        (
            "an invalid address",
            decision("@localhost", "thirdwitch", "1"),
            "bad-request",
        ),
        (
            "a domain",
            decision("shakespeare.lit", "thirdwitch", "1"),
            "bad-request",
        ),
        (
            "an empty nickname",
            decision(HAG_BARE, "", "1"),
            "bad-request",
        ),
        (
            "a nickname that older servers refuse",
            decision(HAG_BARE, "\u{1f600}", "1"),
            "bad-request",
        ),
        (
            "a long nickname",
            decision(HAG_BARE, &"n".repeat(MAX_RESERVED_NICK_BYTES + 1), "1"),
            "not-acceptable",
        ),
    ] {
        let result = h.send(normal(ALICE, &[form]));
        assert!(result.is_err(), "{shape}: refused by the handler");
        assert_refused(&h, result, ALICE, ("modify", condition));
        let delivered = h.delivered();
        assert!(delivered.is_empty(), "{shape}: {delivered:?}");
    }
}

#[test]
fn a_request_reaches_only_the_owner_who_approves_it_without_a_reply() {
    let h = harness();
    enter(&h, BOB, "room", "secondwitch");
    h.send(iq(IqType::Set, HAG, ROOM, reserving("thirdwitch")))
        .unwrap();
    let mut delivered = h.delivered();
    assert_eq!(delivered.len(), 2, "{delivered:?}");
    assert_eq!(delivered.pop().unwrap().xml, result(HAG, ""));
    let asked = delivered.pop().unwrap();
    assert_eq!((asked.to.as_str(), asked.from.as_str()), (ALICE, ROOM));
    for value in ["thirdwitch", HAG_BARE, "false"] {
        assert!(
            asked.xml.contains(&format!("<value>{value}</value>")),
            "{}",
            asked.xml
        );
    }

    let approval = || normal(ALICE, &[decision(HAG_BARE, "thirdwitch", "true")]);
    h.send(approval()).unwrap();
    h.send(approval()).unwrap();
    let delivered = h.delivered();
    assert!(delivered.is_empty(), "{delivered:?}");
    assert_eq!(
        answer(&h, IqType::Get, HAG, registering(Vec::new())),
        result(HAG, "<registered/><username>thirdwitch</username>")
    );
}

#[test]
fn a_refused_decision_is_a_message_error_to_its_sender() {
    let h = harness();
    enter(&h, CAROL, "room", "secondwitch");
    for (from, nick, class, condition) in [
        (BOB, "thirdwitch", "auth", "forbidden"),
        (CAROL, "thirdwitch", "auth", "forbidden"),
        (HEATH, "thirdwitch", "auth", "forbidden"),
        (ALICE, "secondwitch", "cancel", "conflict"),
    ] {
        h.send(normal(from, &[decision(HAG_BARE, nick, "1")]))
            .unwrap();
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        assert_eq!(delivered[0].to, from);
        let xml = &delivered[0].xml;
        assert!(xml.starts_with("<message "), "{xml}");
        assert_eq!(error_of(xml), (class.to_owned(), condition.to_owned()));
        assert!(!xml.contains("muc#admin"), "{xml}");
    }
}

#[test]
fn a_decision_for_an_absent_room_is_item_not_found_and_creates_nothing() {
    let h = Harness::new(None);
    h.send(normal(ALICE, &[decision(HAG_BARE, "thirdwitch", "1")]))
        .unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert_eq!(
        error_of(&routed[0]),
        ("cancel".into(), "item-not-found".into())
    );
    assert_eq!(h.live_rooms(), 0);
}

#[test]
fn an_invitation_comes_before_a_decision_and_a_decision_before_a_voice_request() {
    let h = harness();
    let voice = || {
        submitted(vec![
            field("FORM_TYPE", &["http://jabber.org/protocol/muc#request"]),
            field("muc#role", &["participant"]),
        ])
    };
    let invitation = || {
        el("x", "http://jabber.org/protocol/muc#user")
            .child(el("invite", "http://jabber.org/protocol/muc#user").attr("to", "erin@localhost"))
    };
    let approval = |nick| decision(HAG_BARE, nick, "1");
    let registered = |expected: &str| {
        assert_eq!(
            requirements_shown(&answer(&h, IqType::Get, HAG, registering(Vec::new()))),
            expected
        );
    };

    h.send(normal(ALICE, &[approval("thirdwitch"), invitation()]))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, "erin@localhost");
    registered("form");

    h.send(normal(ALICE, &[voice(), approval("thirdwitch")]))
        .unwrap();
    assert!(h.delivered().is_empty());
    registered("registered");
}

/// Whether the answer to a get of the requirements holds the form or the registered nickname.
fn requirements_shown(xml: &str) -> &'static str {
    if xml.contains("<registered/>") {
        "registered"
    } else if xml.contains(DATA) {
        "form"
    } else {
        panic!("{xml}")
    }
}

fn harness() -> Harness {
    let h = Harness::new(None);
    open_room(&h);
    let members = ["bob@localhost", "heath@remote.example"]
        .map(|jid| item("member", jid))
        .into();
    h.send(iq(IqType::Set, ALICE, ROOM, query(members)))
        .unwrap();
    h.delivered();
    h
}

fn answer(h: &Harness, kind: IqType, from: &str, query: El) -> String {
    h.send(iq(kind, from, ROOM, query)).unwrap();
    let mut delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, from);
    delivered.remove(0).xml
}

fn result(to: &str, query: &str) -> String {
    let start = format!(
        "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"iq1\" type=\"result\""
    );
    if query.is_empty() {
        format!("{start}/>")
    } else {
        format!("{start}><query xmlns=\"{REGISTER}\">{query}</query></iq>")
    }
}

#[test]
fn a_member_gets_the_form_registers_and_releases() {
    let h = harness();
    let form = format!(
        "<x xmlns=\"{DATA}\" type=\"form\"><title>Nickname registration</title><field type=\"hidden\" var=\"FORM_TYPE\"><value>{FORM}</value></field><field label=\"Desired nickname\" type=\"text-single\" var=\"{ROOMNICK}\"><required/></field></x>"
    );
    for real in [BOB, HEATH, "bob@localhost"] {
        let ask = || answer(&h, IqType::Get, real, registering(Vec::new()));
        assert_eq!(ask(), result(real, &form), "Example 70");
        assert_eq!(
            answer(&h, IqType::Set, real, reserving("<third & witch>")),
            result(real, ""),
            "Example 75"
        );
        assert_eq!(
            ask(),
            result(
                real,
                "<registered/><username>&lt;third &amp; witch&gt;</username>"
            ),
            "Example 69"
        );
        assert_eq!(answer(&h, IqType::Set, real, releasing()), result(real, ""));
        assert_eq!(ask(), result(real, &form));
    }
}

#[test]
fn refusals_carry_the_conditions_of_the_specification() {
    let h = harness();
    enter(&h, CAROL, "room", "secondwitch");
    answer(
        &h,
        IqType::Set,
        ALICE,
        query(vec![
            item("outcast", "erin@localhost"),
            item("outcast", "shakespeare.lit"),
        ]),
    );
    let refusal = |kind, from, query| error_of(&answer(&h, kind, from, query));
    for real in ["erin@localhost/desk", HAG] {
        for (kind, query) in [
            (IqType::Get, registering(Vec::new())),
            (IqType::Set, reserving("thirdwitch")),
        ] {
            assert_eq!(
                refusal(kind, real, query),
                ("cancel".to_owned(), "not-allowed".to_owned()),
                "{real}"
            );
        }
    }
    for (kind, from, query, expected) in [
        (
            IqType::Set,
            CAROL,
            releasing(),
            ("auth", "registration-required"),
        ),
        (
            IqType::Set,
            HEATH,
            reserving("secondwitch"),
            ("cancel", "conflict"),
        ),
        (
            IqType::Set,
            BOB,
            reserving("secondwitch"),
            ("cancel", "conflict"),
        ),
        (
            IqType::Set,
            BOB,
            releasing(),
            ("auth", "registration-required"),
        ),
    ] {
        let (class, condition) = expected;
        assert_eq!(
            refusal(kind, from, query),
            (class.to_owned(), condition.to_owned())
        );
    }
    for real in [BOB, CAROL] {
        for (query, condition) in [
            (registering(Vec::new()), "bad-request"),
            (reserving(&"n".repeat(257)), "not-acceptable"),
        ] {
            let refused = h.send(iq(IqType::Set, real, ROOM, query));
            assert_refused(&h, refused, real, ("modify", condition));
        }
    }
}

#[test]
fn a_room_that_does_not_exist_registers_nobody() {
    let h = Harness::new(None);
    for (kind, query) in [
        (IqType::Get, registering(Vec::new())),
        (IqType::Set, reserving("thirdwitch")),
        (IqType::Set, releasing()),
    ] {
        h.send(iq(kind, BOB, ROOM, query)).unwrap();
        let routed = h.routed();
        assert_eq!(routed.len(), 1, "{routed:?}");
        assert_eq!(
            error_of(&routed[0]),
            ("cancel".into(), "item-not-found".into())
        );
    }
    assert_eq!(h.live_rooms(), 0);
}

#[test]
fn the_conference_service_itself_registers_nobody() {
    let h = harness();
    for (kind, query) in [
        (IqType::Get, registering(Vec::new())),
        (IqType::Set, reserving("thirdwitch")),
    ] {
        let refused = h.send(iq(kind, BOB, SERVICE, query));
        assert_refused(&h, refused, BOB, ("cancel", "service-unavailable"));
    }
}

#[test]
fn a_registered_nickname_is_refused_to_everyone_else() {
    let h = harness();
    answer(&h, IqType::Set, BOB, reserving("secondwitch"));
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(
        error_of(&delivered[0].xml),
        ("cancel".into(), "conflict".into())
    );

    answer(&h, IqType::Set, BOB, releasing());
    assert!(
        enter(&h, CAROL, "room", "secondwitch")
            .iter()
            .any(|out| out.to == CAROL && out.xml.contains("code=\"110\""))
    );
}

#[test]
fn a_persistent_room_makes_a_member_wait_before_registering_again() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    affiliate(&h, "room", &[("member", "bob@localhost")]);
    h.sends_until_one_to(ALICE);
    let send = |kind, query| {
        h.send(iq(kind, BOB, ROOM, query)).unwrap();
        let mut sent = h.sends_until_one_to(BOB);
        assert_eq!(sent.len(), 1, "{sent:?}");
        sent.remove(0).xml
    };

    assert_eq!(send(IqType::Set, reserving("thirdwitch")), result(BOB, ""));
    for query in [reserving("hag"), releasing()] {
        assert_eq!(
            error_of(&send(IqType::Set, query)),
            ("wait".into(), "resource-constraint".into())
        );
    }
    let registered = "<registered/><username>thirdwitch</username>";
    assert_eq!(
        send(IqType::Get, registering(Vec::new())),
        result(BOB, registered)
    );

    h.outbound.sender.advance(OWN_WRITE_INTERVAL);
    assert_eq!(send(IqType::Set, reserving("hag")), result(BOB, ""));
}

#[test]
fn remote_users_who_fill_their_places_in_a_persistent_room_leave_local_users_theirs() {
    let h = Harness::new(None);
    assert!(create(&h, ALICE, "room"));
    let fields = [
        ("muc#roomconfig_persistentroom", "1"),
        ("muc#roomconfig_changesubject", "1"),
    ];
    assert!(submit(&h, ALICE, "room", &fields).contains("type=\"result\""));
    let domain = format!(
        "{}.{}.{}.example",
        "d".repeat(63),
        "d".repeat(63),
        "d".repeat(10)
    );
    let remote = ['a', 'b', 'c', 'e', 'f', 'g', 'h']
        .map(|tag| format!("{}@{domain}", tag.to_string().repeat(1_023)));
    let mut members: Vec<_> = remote.iter().map(|jid| ("member", jid.as_str())).collect();
    members.extend([("member", "bob@localhost"), ("member", HAG_BARE)]);
    affiliate(&h, "room", &members);
    h.sends_until_one_to(ALICE);
    let only_to = |real: &str| {
        let mut sent = h.sends_until_one_to(real);
        assert_eq!(sent.len(), 1, "{sent:?}");
        sent.remove(0).xml
    };
    let register = |real: &str, nick: &str| {
        h.send(iq(IqType::Set, real, ROOM, reserving(nick)))
            .unwrap();
        only_to(real)
    };
    let refused = ("wait".to_owned(), "resource-constraint".to_owned());

    for (index, jid) in remote.iter().enumerate() {
        assert_eq!(jid.len(), 1_170);
        let real = format!("{jid}/pda");
        assert_eq!(register(&real, &format!("witch{index}")), result(&real, ""));
    }
    assert_eq!(error_of(&register(HAG, "hag")), refused);
    assert_eq!(register(BOB, "thirdwitch"), result(BOB, ""));

    enter(&h, CAROL, "room", "crone");
    enter(&h, HEATH, "room", "heath");
    change_subject(&h, HEATH, "room");
    assert_eq!(error_of(&only_to(HEATH)), refused);
    change_subject(&h, CAROL, "room");
    let reflected = h.sends_until_one_to(CAROL);
    assert!(
        reflected
            .iter()
            .any(|out| out.to == CAROL && out.xml.contains("<subject>Fire Burn</subject>")),
        "{reflected:?}"
    );
}
