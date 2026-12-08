// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, StanzaType};

use super::{DATA_NAMESPACE, ROOMCONFIG_FORM_TYPE, boolean};
use crate::muc::OWNER_NAMESPACE;
use crate::muc::owner;
use crate::muc::room::{AllowPm, MaxUsers, OwnerRequest, Submission};
use crate::muc::tests::support::{El, el, stanza};

fn field(var: &str, values: &[&str]) -> El {
    values.iter().fold(
        el("field", DATA_NAMESPACE).attr("var", var),
        |field, value| field.child(el("value", DATA_NAMESPACE).text(value)),
    )
}

fn form_type() -> El {
    field("FORM_TYPE", &[ROOMCONFIG_FORM_TYPE]).attr("type", "hidden")
}

fn parse(fields: Vec<El>) -> OwnerRequest {
    let form = fields
        .into_iter()
        .fold(el("x", DATA_NAMESPACE).attr("type", "submit"), El::child);
    let iq = stanza(
        StanzaType::Iq(IqType::Set),
        "alice@localhost/desk",
        "room@conference.localhost",
        Some("create2"),
        &[el("query", OWNER_NAMESPACE).child(form)],
    );
    let view = iq.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    owner::parse(IqType::Set, &query).unwrap()
}

fn submitted(fields: Vec<El>) -> Submission {
    match parse(fields) {
        OwnerRequest::Submit(submission) => submission,
        other => panic!("expected a submission, got {other:?}"),
    }
}

#[test]
fn boolean_values_accept_both_styles() {
    for (value, expected) in [
        ("0", Some(false)),
        ("false", Some(false)),
        ("1", Some(true)),
        ("true", Some(true)),
        ("", None),
        ("True", None),
        ("yes", None),
        (" 1", None),
    ] {
        assert_eq!(boolean(value), expected, "{value:?}");
    }
    for (value, expected) in [("true", true), ("0", false)] {
        let submission = submitted(vec![field("muc#roomconfig_changesubject", &[value])]);
        assert_eq!(submission.changesubject, Some(expected));
        assert!(!submission.refused);
    }
}

#[test]
fn single_valued_field_with_two_values_is_invalid() {
    for var in [
        "muc#roomconfig_changesubject",
        "muc#roomconfig_allowpm",
        "muc#roomconfig_maxusers",
        "muc#maxhistoryfetch",
        "muc#roomconfig_membersonly",
        "muc#roomconfig_roomname",
    ] {
        let value = if var == "muc#roomconfig_allowpm" {
            "anyone"
        } else if var == "muc#roomconfig_roomname" {
            ""
        } else {
            "0"
        };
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
    for value in ["None", "ten", "-1", ""] {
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
        field("muc#roomconfig_allowinvites", &["0"]),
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
    let cases: [(&str, Values<'_>, Values<'_>); 6] = [
        (
            "muc#roomconfig_membersonly",
            &[&["0"], &["false"]],
            &[&["1"], &["true"], &[], &["0", "0"]],
        ),
        (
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
        ),
        (
            "muc#roomconfig_roomname",
            &[&[], &[""]],
            &[&["A Dark Cave"], &["", ""]],
        ),
        (
            "muc#roomconfig_whois",
            &[&["moderators"]],
            &[&["anyone"], &[], &["moderators", "moderators"]],
        ),
        ("muc#roomconfig_roomsecret", &[&[]], &[&["cauldronburn"]]),
        ("muc#roomconfig_persistentroom", &[&["0"]], &[&["1"]]),
    ];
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
