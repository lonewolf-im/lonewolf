// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::IqType;

use super::rooms::{
    ALICE, BOB, CAROL, FIRSTWITCH, OWNER, ROOM, SECONDWITCH, THIRDWITCH, assert_refused, iq, join,
    open_room, room_with_bob,
};
use super::support::{El, Harness, el};
use crate::delivery::HandlerError;

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const CHANGESUBJECT: &str = "muc#roomconfig_changesubject";

fn field(var: &str, values: &[&str]) -> El {
    values
        .iter()
        .fold(el("field", DATA).attr("var", var), |field, value| {
            field.child(el("value", DATA).text(value))
        })
}

fn form_type() -> El {
    field("FORM_TYPE", &[ROOMCONFIG]).attr("type", "hidden")
}

fn configure(h: &Harness, from: &str, fields: Vec<El>) -> Result<(), HandlerError> {
    let form = fields
        .into_iter()
        .fold(el("x", DATA).attr("type", "submit"), El::child);
    h.send(iq(IqType::Set, from, ROOM, el("query", OWNER).child(form)))
}

fn result(to: &str) -> String {
    format!("<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"iq1\" type=\"result\"/>")
}

fn notice(to: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><status code=\"104\"/></x></message>"
    )
}

fn sent(h: &Harness) -> Vec<(String, String)> {
    h.delivered()
        .into_iter()
        .map(|out| (out.to, out.xml))
        .collect()
}

fn pairs(expected: &[(&str, String)]) -> Vec<(String, String)> {
    expected
        .iter()
        .map(|(to, xml)| ((*to).to_owned(), xml.clone()))
        .collect()
}

/// The current value of `var` in the form the owner gets.
fn form_value(h: &Harness, var: &str) -> String {
    h.send(iq(IqType::Get, ALICE, ROOM, el("query", OWNER)))
        .unwrap();
    let delivered = h.delivered();
    let form = &delivered.last().expect("the owner gets the form").xml;
    let start = form.find(&format!("var=\"{var}\"><value>")).expect(form) + var.len() + 14;
    form[start..start + form[start..].find('<').expect(form)].to_owned()
}

fn admitted(h: &Harness, real: &str, occupant: &str) -> bool {
    h.send(join(real, occupant)).unwrap();
    h.delivered()
        .iter()
        .any(|out| out.to == real && out.xml.contains("<status code=\"110\"/>"))
}

fn create(h: &Harness) {
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
}

fn assert_still_locked(h: &Harness) {
    let result = h.send(join(BOB, THIRDWITCH));
    assert_refused(h, result, BOB, ("cancel", "item-not-found"));
}

#[test]
fn members_only_moderated_or_restricted_broadcast_is_not_acceptable() {
    let h = Harness::new(None);
    create(&h);
    for refused in [
        field("muc#roomconfig_membersonly", &["1"]),
        field("muc#roomconfig_moderatedroom", &["true"]),
        field(
            "muc#roomconfig_presencebroadcast",
            &["moderator", "participant"],
        ),
    ] {
        let fields = vec![form_type(), field(CHANGESUBJECT, &["1"]), refused];
        let result = configure(&h, ALICE, fields);
        assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    }
    assert_eq!(form_value(&h, CHANGESUBJECT), "0");
    assert_still_locked(&h);
}

#[test]
fn d3_fields_with_the_current_value_are_accepted() {
    let h = Harness::new(None);
    create(&h);
    configure(
        &h,
        ALICE,
        vec![
            form_type(),
            field("muc#roomconfig_membersonly", &["0"]),
            field("muc#roomconfig_moderatedroom", &["false"]),
            field(
                "muc#roomconfig_presencebroadcast",
                &["moderator", "participant", "visitor"],
            ),
        ],
    )
    .unwrap();
    assert_eq!(sent(&h), pairs(&[(ALICE, result(ALICE))]));
    assert!(admitted(&h, BOB, THIRDWITCH));
}

#[test]
fn not_yet_offered_fields_accept_only_their_default() {
    let h = Harness::new(None);
    create(&h);
    for (var, value) in [
        ("muc#roomconfig_roomname", "A Dark Cave"),
        ("muc#roomconfig_roomdesc", "The place for all good witches!"),
        ("muc#roomconfig_lang", "en"),
        ("muc#roomconfig_publicroom", "1"),
        ("muc#roomconfig_persistentroom", "1"),
        ("muc#roomconfig_passwordprotectedroom", "1"),
        ("muc#roomconfig_roomsecret", "cauldronburn"),
        ("muc#roomconfig_whois", "anyone"),
    ] {
        let result = configure(&h, ALICE, vec![form_type(), field(var, &[value])]);
        assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    }
    assert_still_locked(&h);

    configure(
        &h,
        ALICE,
        vec![
            form_type(),
            field("muc#roomconfig_roomname", &[""]),
            field("muc#roomconfig_roomdesc", &[]),
            field("muc#roomconfig_lang", &[""]),
            field("muc#roomconfig_publicroom", &["0"]),
            field("muc#roomconfig_persistentroom", &["false"]),
            field("muc#roomconfig_passwordprotectedroom", &["0"]),
            field("muc#roomconfig_roomsecret", &[]),
            field("muc#roomconfig_whois", &["moderators"]),
        ],
    )
    .unwrap();
    assert_eq!(sent(&h), pairs(&[(ALICE, result(ALICE))]));
    assert!(admitted(&h, BOB, THIRDWITCH));
}

#[test]
fn change_notice_104_is_sent_once_and_not_for_a_no_op() {
    let h = Harness::new(None);
    create(&h);
    configure(&h, ALICE, vec![form_type(), field(CHANGESUBJECT, &["1"])]).unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[(ALICE, result(ALICE)), (ALICE, notice(ALICE))]),
        "an unlocking change notifies like any other"
    );

    assert!(admitted(&h, BOB, THIRDWITCH));
    configure(&h, ALICE, vec![field("muc#roomconfig_allowpm", &["none"])]).unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[
            (ALICE, result(ALICE)),
            (ALICE, notice(ALICE)),
            (BOB, notice(BOB)),
        ])
    );

    for no_op in [
        vec![field("muc#roomconfig_allowpm", &["none"])],
        vec![field("muc#maxhistoryfetch", &["20"])],
        vec![
            form_type(),
            field(CHANGESUBJECT, &["true"]),
            field("muc#roomconfig_maxusers", &["none"]),
        ],
    ] {
        configure(&h, ALICE, no_op).unwrap();
        assert_eq!(sent(&h), pairs(&[(ALICE, result(ALICE))]));
    }

    h.send(join(CAROL, SECONDWITCH)).unwrap();
    let welcome = h.delivered();
    assert!(
        welcome
            .iter()
            .filter(|out| out.to == CAROL)
            .all(|out| !out.xml.contains("code=\"104\"")),
        "notices are not history: {welcome:?}"
    );
}

#[test]
fn empty_submission_still_creates_the_instant_room_and_is_a_no_op_when_open() {
    let submissions: [fn() -> Vec<El>; 2] = [Vec::new, || vec![form_type()]];
    for fields in submissions {
        let h = Harness::new(None);
        create(&h);
        configure(&h, ALICE, fields()).unwrap();
        assert_eq!(sent(&h), pairs(&[(ALICE, result(ALICE))]));
        assert!(admitted(&h, BOB, THIRDWITCH));

        configure(&h, ALICE, fields()).unwrap();
        assert_eq!(sent(&h), pairs(&[(ALICE, result(ALICE))]));
    }
}

#[test]
fn malformed_submission_is_answered_by_ownership_first() {
    let malformed = || vec![field("FORM_TYPE", &["urn:example:other"])];
    let h = Harness::new(None);
    let result = configure(&h, ALICE, malformed());
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));

    open_room(&h);
    let result = configure(&h, BOB, malformed());
    assert_refused(&h, result, BOB, ("auth", "forbidden"));
    let result = configure(&h, ALICE, malformed());
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
}

#[test]
fn form_shows_the_set_values_and_refuses_sizes_above_the_service_limit() {
    let h = Harness::new(Some("max_occupants_per_room = 20"));
    room_with_bob(&h);
    assert_eq!(form_value(&h, "muc#roomconfig_maxusers"), "none");
    configure(
        &h,
        ALICE,
        vec![
            field("muc#roomconfig_maxusers", &["10"]),
            field("muc#maxhistoryfetch", &["0"]),
        ],
    )
    .unwrap();
    h.delivered();
    assert_eq!(form_value(&h, "muc#roomconfig_maxusers"), "10");
    assert_eq!(form_value(&h, "muc#maxhistoryfetch"), "0");

    let result = configure(&h, ALICE, vec![field("muc#roomconfig_maxusers", &["30"])]);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert_eq!(form_value(&h, "muc#roomconfig_maxusers"), "10");
}
