// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, StanzaErrorCondition};

use super::affiliations::{item, query};
use super::config::field;
use super::rooms::{
    ALICE, BOB, CAROL, HEATH, ROOM, SECONDWITCH, assert_refused, enter, error_of, iq, join,
    open_room,
};
use super::support::{El, Harness, SERVICE, el};
use crate::muc::register::{self, RegisterRequest};
use crate::muc::room::MAX_RESERVED_NICK_BYTES;

const DATA: &str = "jabber:x:data";
const REGISTER: &str = "jabber:iq:register";
const FORM: &str = "http://jabber.org/protocol/muc#register";
const ROOMNICK: &str = "muc#register_roomnick";
const HAG: &str = "hag66@shakespeare.lit/pda";

fn form_type() -> El {
    field("FORM_TYPE", &[FORM])
}

fn submitted(fields: Vec<El>) -> El {
    fields
        .into_iter()
        .fold(el("x", DATA).attr("type", "submit"), El::child)
}

fn registering(children: Vec<El>) -> El {
    children.into_iter().fold(el("query", REGISTER), El::child)
}

fn reserving(nick: &str) -> El {
    registering(vec![submitted(vec![form_type(), field(ROOMNICK, &[nick])])])
}

fn releasing() -> El {
    registering(vec![el("remove", REGISTER)])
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
    let refusal = |kind, from, query| error_of(&answer(&h, kind, from, query));
    for (kind, from, query, expected) in [
        (
            IqType::Get,
            CAROL,
            registering(Vec::new()),
            ("cancel", "not-allowed"),
        ),
        (
            IqType::Set,
            CAROL,
            reserving("hag"),
            ("cancel", "not-allowed"),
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
    for (query, condition) in [
        (registering(Vec::new()), "bad-request"),
        (reserving(&"n".repeat(257)), "not-acceptable"),
    ] {
        let refused = h.send(iq(IqType::Set, BOB, ROOM, query));
        assert_refused(&h, refused, BOB, ("modify", condition));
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
