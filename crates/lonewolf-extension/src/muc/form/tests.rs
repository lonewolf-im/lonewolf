// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::stanza::data_form::NAMESPACE as DATA_NAMESPACE;
use lonewolf_xmpp::stanza::{IqType, StanzaErrorCondition, StanzaType};

use super::ROOMCONFIG_FORM_TYPE;
use crate::delivery::DeliveryError;
use crate::muc::OWNER_NAMESPACE;
use crate::muc::owner;
use crate::muc::room::{
    AllowPm, MAX_DESTROY_REASON_BYTES, MAX_ROOM_DESCRIPTION_BYTES, MAX_ROOM_NAME_BYTES, MaxUsers,
    OwnerRequest, RoomSecret, Submission, Whois,
};
use crate::muc::tests::support::{El, G, el, stanza};

fn field(var: &str, values: &[&str]) -> El {
    values.iter().fold(
        el("field", DATA_NAMESPACE).attr("var", var),
        |field, value| field.child(el("value", DATA_NAMESPACE).text(value)),
    )
}

fn form_type() -> El {
    field("FORM_TYPE", &[ROOMCONFIG_FORM_TYPE]).attr("type", "hidden")
}

fn parse_query(payload: El) -> Result<OwnerRequest, StanzaErrorCondition> {
    let iq = stanza(
        StanzaType::Iq(IqType::Set),
        "alice@localhost/desk",
        "room@conference.localhost",
        Some("create2"),
        &[el("query", OWNER_NAMESPACE).child(payload)],
    );
    let view = iq.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    owner::parse(IqType::Set, &query, || {
        Arena::<G>::try_new(ArenaConfig::default()).map_err(|_| DeliveryError)
    })
}

fn parse(fields: Vec<El>) -> OwnerRequest {
    let form = fields
        .into_iter()
        .fold(el("x", DATA_NAMESPACE).attr("type", "submit"), El::child);
    parse_query(form).unwrap()
}

fn submitted(fields: Vec<El>) -> Submission {
    match parse(fields) {
        OwnerRequest::Submit(submission) => submission,
        other => panic!("expected a submission, got {other:?}"),
    }
}

#[test]
fn boolean_values_accept_both_styles() {
    for (value, expected) in [("true", true), ("0", false)] {
        let submission = submitted(vec![field("muc#roomconfig_changesubject", &[value])]);
        assert_eq!(submission.changesubject, Some(expected));
        assert!(!submission.refused);
        let submission = submitted(vec![field("muc#roomconfig_persistentroom", &[value])]);
        assert_eq!(submission.persistent, Some(expected));
        assert!(!submission.refused);
        let submission = submitted(vec![field("muc#roomconfig_moderatedroom", &[value])]);
        assert_eq!(submission.moderated, Some(expected));
        assert!(!submission.refused);
        let submission = submitted(vec![field("muc#roomconfig_membersonly", &[value])]);
        assert_eq!(submission.membersonly, Some(expected));
        assert!(!submission.refused);
        let submission = submitted(vec![field("muc#roomconfig_allowinvites", &[value])]);
        assert_eq!(submission.allowinvites, Some(expected));
        assert!(!submission.refused);
    }
    for var in [
        "muc#roomconfig_persistentroom",
        "muc#roomconfig_moderatedroom",
        "muc#roomconfig_membersonly",
        "muc#roomconfig_allowinvites",
    ] {
        let unreadable = submitted(vec![field(var, &["yes"])]);
        assert_eq!(unreadable, Submission::REFUSED, "{var}");
    }
}

#[test]
fn single_valued_field_with_two_values_is_invalid() {
    for (var, value) in [
        ("muc#roomconfig_changesubject", "0"),
        ("muc#roomconfig_persistentroom", "1"),
        ("muc#roomconfig_moderatedroom", "1"),
        ("muc#roomconfig_allowpm", "anyone"),
        ("muc#roomconfig_maxusers", "10"),
        ("muc#maxhistoryfetch", "0"),
        ("muc#roomconfig_membersonly", "0"),
        ("muc#roomconfig_allowinvites", "1"),
        ("muc#roomconfig_roomname", ""),
    ] {
        assert!(!submitted(vec![field(var, &[value])]).refused, "{var}");
        assert!(
            submitted(vec![field(var, &[value, value])]).refused,
            "{var}"
        );
    }
}

#[test]
fn list_single_value_outside_the_options_is_invalid() {
    for value in ["anyone", "participants", "moderators", "none"] {
        let submission = submitted(vec![field("muc#roomconfig_allowpm", &[value])]);
        assert_eq!(submission.allowpm.map(AllowPm::value), Some(value));
    }
    for value in ["everyone", "Anyone", ""] {
        let submission = submitted(vec![field("muc#roomconfig_allowpm", &[value])]);
        assert_eq!(submission, Submission::REFUSED, "{value:?}");
    }
    assert_eq!(
        submitted(vec![field("muc#roomconfig_maxusers", &["none"])]).maxusers,
        Some(MaxUsers::Ceiling)
    );
    assert_eq!(
        submitted(vec![field("muc#roomconfig_maxusers", &["30"])]).maxusers,
        Some(MaxUsers::Size(30))
    );
    for value in ["None", "ten", "-1", "", "010", "+10", "0"] {
        let submission = submitted(vec![field("muc#roomconfig_maxusers", &[value])]);
        assert_eq!(submission, Submission::REFUSED, "{value:?}");
    }
}

#[test]
fn form_type_without_type_attribute_counts_as_form_type() {
    let untyped = || field("FORM_TYPE", &[ROOMCONFIG_FORM_TYPE]);
    assert_eq!(submitted(vec![untyped()]), Submission::default());
    assert_eq!(submitted(vec![form_type()]), Submission::default());
    assert_eq!(submitted(Vec::new()), Submission::default());
    for other in [
        field("FORM_TYPE", &["http://jabber.org/protocol/muc#register"]),
        field("FORM_TYPE", &["http://jabber.org/protocol/muc#register"]).attr("type", "hidden"),
        field("FORM_TYPE", &[]),
    ] {
        assert_eq!(submitted(vec![other]), Submission::REFUSED);
    }
    assert_eq!(
        submitted(vec![untyped(), form_type()]),
        Submission::REFUSED,
        "a form has one form type"
    );
    let text = field("FORM_TYPE", &["urn:example:other"]).attr("type", "text-single");
    assert_eq!(
        submitted(vec![form_type(), text]),
        Submission::default(),
        "a typed field named FORM_TYPE is an ordinary field"
    );
}

#[test]
fn unknown_fields_are_ignored() {
    let submission = submitted(vec![
        form_type(),
        field("muc#roomconfig_enablelogging", &["0"]),
        field("muc#roomconfig_enablearchiving", &["1"]),
        field(
            "muc#roomconfig_roomadmins",
            &["wiccarocks@shakespeare.lit", "hecate@shakespeare.lit"],
        ),
        field("muc#roomconfig_getmemberlist", &["moderator"]),
        field("urn:example:unknown", &["a", "b", "c"]),
        field("muc#roomconfig_changesubject", &["1"]),
        el("field", DATA_NAMESPACE).attr("type", "fixed"),
        el("instructions", DATA_NAMESPACE).text("ignored"),
        el("value", "urn:example:other").text("ignored"),
    ]);
    assert_eq!(
        submission,
        Submission {
            changesubject: Some(true),
            ..Submission::default()
        }
    );
}

#[test]
fn unreadable_values_and_repeated_fields_are_malformed() {
    let nested = |var: &str| {
        el("field", DATA_NAMESPACE)
            .attr("var", var)
            .child(el("value", DATA_NAMESPACE).child(el("b", "urn:example:markup")))
    };
    let repeated = vec![
        field("muc#maxhistoryfetch", &["5"]),
        field("muc#maxhistoryfetch", &["5"]),
    ];
    for fields in [
        vec![nested("muc#maxhistoryfetch")],
        vec![nested("muc#roomconfig_roomname")],
        repeated,
        vec![field("muc#maxhistoryfetch", &[])],
        vec![field("muc#maxhistoryfetch", &["five"])],
    ] {
        assert_eq!(submitted(fields), Submission::REFUSED);
    }
    assert_eq!(
        submitted(vec![field("muc#maxhistoryfetch", &["05"])]).maxhistoryfetch,
        Some(5)
    );
}

#[test]
fn pinned_fields_refuse_every_value_but_their_own() {
    type Values<'a> = &'a [&'a [&'a str]];
    let cases: [(&str, Values<'_>, Values<'_>); 1] = [(
        "muc#roomconfig_presencebroadcast",
        &[
            &["moderator", "participant", "visitor"],
            &["visitor", "moderator", "participant", "moderator"],
        ],
        &[
            &["moderator", "participant"],
            &["moderator", "participant", "visitor", "none"],
            &[],
        ],
    )];
    for (var, kept, refused) in cases {
        for values in kept {
            assert!(
                !submitted(vec![field(var, values)]).refused,
                "{var} {values:?}"
            );
        }
        for values in refused {
            assert!(
                submitted(vec![field(var, values)]).refused,
                "{var} {values:?}"
            );
        }
    }
}

#[test]
fn password_and_whois_fields_are_read_and_bounded() {
    let submission = submitted(vec![
        field("muc#roomconfig_passwordprotectedroom", &["1"]),
        field("muc#roomconfig_roomsecret", &["cauldronburn"]),
        field("muc#roomconfig_whois", &["anyone"]),
    ]);
    assert_eq!(submission.password_protected, Some(true));
    assert_eq!(
        submission.secret.as_ref().map(RoomSecret::as_str),
        Some("cauldronburn")
    );
    assert_eq!(submission.whois, Some(Whois::Anyone));
    let secret = |values: &[&str]| {
        submitted(vec![field("muc#roomconfig_roomsecret", values)])
            .secret
            .map(|secret| secret.as_str().len())
    };
    assert_eq!(secret(&[]), Some(0));
    assert_eq!(secret(&[""]), Some(0));
    assert_eq!(secret(&[&"a".repeat(256)]), Some(256));
    assert_eq!(
        submitted(vec![field("muc#roomconfig_whois", &["moderators"])]).whois,
        Some(Whois::Moderators)
    );

    for refused in [
        field("muc#roomconfig_whois", &["none"]),
        field("muc#roomconfig_whois", &["Anyone"]),
        field("muc#roomconfig_whois", &[]),
        field("muc#roomconfig_whois", &["anyone", "anyone"]),
        field("muc#roomconfig_roomsecret", &[&"a".repeat(257)]),
        field("muc#roomconfig_roomsecret", &["a", "b"]),
        field("muc#roomconfig_passwordprotectedroom", &["yes"]),
    ] {
        assert_eq!(submitted(vec![refused]), Submission::REFUSED);
    }
}

#[test]
fn name_description_lang_and_public_are_read_and_bounded() {
    let submission = submitted(vec![
        field("muc#roomconfig_roomname", &["A Dark Cave"]),
        field(
            "muc#roomconfig_roomdesc",
            &["The place for all good witches!"],
        ),
        field("muc#roomconfig_lang", &["en-GB"]),
        field("muc#roomconfig_publicroom", &["1"]),
    ]);
    assert_eq!(submission.name.as_deref(), Some("A Dark Cave"));
    assert_eq!(
        submission.description.as_deref(),
        Some("The place for all good witches!")
    );
    assert_eq!(submission.lang.as_deref(), Some("en-GB"));
    assert_eq!(submission.public, Some(true));
    let cleared = submitted(vec![
        field("muc#roomconfig_roomname", &[]),
        field("muc#roomconfig_roomdesc", &[""]),
        field("muc#roomconfig_lang", &[""]),
    ]);
    assert_eq!(cleared.name.as_deref(), Some(""));
    assert_eq!(cleared.description.as_deref(), Some(""));
    assert_eq!(cleared.lang.as_deref(), Some(""));
    let name = "é".repeat(MAX_ROOM_NAME_BYTES / 2);
    let description = "a".repeat(MAX_ROOM_DESCRIPTION_BYTES);
    let lang = "a".repeat(64);
    let longest = submitted(vec![
        field("muc#roomconfig_roomname", &[&name]),
        field("muc#roomconfig_roomdesc", &[&description]),
        field("muc#roomconfig_lang", &[&lang]),
    ]);
    assert!(!longest.refused);
    assert_eq!(longest.name.as_deref(), Some(name.as_str()));

    for refused in [
        field("muc#roomconfig_roomname", &[&format!("{name}a")]),
        field("muc#roomconfig_roomdesc", &[&format!("{description}a")]),
        field("muc#roomconfig_lang", &[&format!("{lang}a")]),
        field("muc#roomconfig_lang", &["en_GB"]),
        field("muc#roomconfig_lang", &["en GB"]),
        field("muc#roomconfig_lang", &["én"]),
        field("muc#roomconfig_publicroom", &["yes"]),
        field("muc#roomconfig_publicroom", &[]),
    ] {
        assert_eq!(submitted(vec![refused]), Submission::REFUSED);
    }
}

fn destroy(jid: Option<&str>, children: Vec<El>) -> El {
    let destroy = el("destroy", OWNER_NAMESPACE);
    let destroy = match jid {
        Some(jid) => destroy.attr("jid", jid),
        None => destroy,
    };
    children.into_iter().fold(destroy, El::child)
}

fn reason(text: &str) -> El {
    el("reason", OWNER_NAMESPACE).text(text)
}

fn destroyed(alternate: Option<&str>, reason: Option<&str>) -> OwnerRequest {
    OwnerRequest::Destroy {
        alternate: alternate.map(Box::from),
        reason: reason.map(Box::from),
    }
}

#[test]
fn destroy_is_read_with_its_alternate_venue_and_reason() {
    assert_eq!(
        parse_query(destroy(None, Vec::new())),
        Ok(destroyed(None, None))
    );
    assert_eq!(
        parse_query(destroy(
            Some("Coven@Chat.Shakespeare.Lit"),
            vec![reason("Macbeth doth come.")],
        )),
        Ok(destroyed(
            Some("coven@chat.shakespeare.lit"),
            Some("Macbeth doth come.")
        )),
        "the alternate venue is normalized"
    );
    assert_eq!(
        parse_query(destroy(None, vec![reason("")])),
        Ok(destroyed(None, None)),
        "an empty reason is no reason"
    );
    let longest = "a".repeat(MAX_DESTROY_REASON_BYTES);
    assert_eq!(
        parse_query(destroy(None, vec![reason(&longest)])),
        Ok(destroyed(None, Some(&longest)))
    );
    assert_eq!(
        parse_query(destroy(
            None,
            vec![
                el("password", OWNER_NAMESPACE).text("cauldronburn"),
                reason("Macbeth doth come."),
                el("other", "urn:example:other").text("ignored"),
            ],
        )),
        Ok(destroyed(None, Some("Macbeth doth come."))),
        "the alternate venue's password is dropped"
    );
}

#[test]
fn destroy_with_a_bad_venue_or_reason_is_refused() {
    for (payload, condition) in [
        (
            destroy(Some("coven@chat@shakespeare.lit"), Vec::new()),
            StanzaErrorCondition::BadRequest,
        ),
        (
            destroy(Some(""), Vec::new()),
            StanzaErrorCondition::BadRequest,
        ),
        (
            destroy(None, vec![reason("one"), reason("two")]),
            StanzaErrorCondition::BadRequest,
        ),
        (
            destroy(
                None,
                vec![el("reason", OWNER_NAMESPACE).child(el("b", "urn:example:markup"))],
            ),
            StanzaErrorCondition::BadRequest,
        ),
        (
            destroy(
                None,
                vec![reason(&"a".repeat(MAX_DESTROY_REASON_BYTES + 1))],
            ),
            StanzaErrorCondition::NotAcceptable,
        ),
        (
            el("destroy", DATA_NAMESPACE),
            StanzaErrorCondition::ServiceUnavailable,
        ),
    ] {
        assert_eq!(parse_query(payload), Err(condition));
    }
}
