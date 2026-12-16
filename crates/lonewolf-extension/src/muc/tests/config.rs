// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, PresenceType, RoutedStanza};

use super::rooms::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, OWNER, ROOM, SECONDWITCH, THIRDWITCH, assert_refused,
    error_of, iq, join, open_room, presence, room_with_bob,
};
use super::support::{El, G, Harness, el};
use crate::delivery::HandlerError;

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const CHANGESUBJECT: &str = "muc#roomconfig_changesubject";
const PROTECTED: &str = "muc#roomconfig_passwordprotectedroom";
const SECRET: &str = "muc#roomconfig_roomsecret";
pub(super) const WHOIS: &str = "muc#roomconfig_whois";
pub(super) const MODERATED: &str = "muc#roomconfig_moderatedroom";
const MEMBERSONLY: &str = "muc#roomconfig_membersonly";
const MUC: &str = "http://jabber.org/protocol/muc";
const INFO: &str = "http://jabber.org/protocol/disco#info";

pub(super) fn field(var: &str, values: &[&str]) -> El {
    values
        .iter()
        .fold(el("field", DATA).attr("var", var), |field, value| {
            field.child(el("value", DATA).text(value))
        })
}

fn form_type() -> El {
    field("FORM_TYPE", &[ROOMCONFIG]).attr("type", "hidden")
}

pub(super) fn configure(h: &Harness, from: &str, fields: Vec<El>) -> Result<(), HandlerError> {
    let form = fields
        .into_iter()
        .fold(el("x", DATA).attr("type", "submit"), El::child);
    h.send(iq(IqType::Set, from, ROOM, el("query", OWNER).child(form)))
}

fn result(to: &str) -> String {
    format!("<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"iq1\" type=\"result\"/>")
}

fn notice(to: &str) -> String {
    notice_of(to, "104")
}

fn notice_of(to: &str, code: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><status code=\"{code}\"/></x></message>"
    )
}

fn join_giving(from: &str, to: &str, password: Option<&str>) -> RoutedStanza<G> {
    let muc = match password {
        Some(password) => el("x", MUC).child(el("password", MUC).text(password)),
        None => el("x", MUC),
    };
    presence(from, to, "join1", PresenceType::Available, &[muc])
}

fn room_features(h: &Harness) -> Vec<&'static str> {
    h.send(iq(IqType::Get, ALICE, ROOM, el("query", INFO)))
        .unwrap();
    let delivered = h.delivered();
    let xml = &delivered.last().expect("the room answers").xml;
    [
        "muc_semianonymous",
        "muc_nonanonymous",
        "muc_unsecured",
        "muc_passwordprotected",
    ]
    .into_iter()
    .filter(|feature| xml.contains(&format!("var=\"{feature}\"")))
    .collect()
}

fn has_feature(h: &Harness, feature: &str) -> bool {
    h.send(iq(IqType::Get, ALICE, ROOM, el("query", INFO)))
        .unwrap();
    let delivered = h.delivered();
    let xml = &delivered.last().expect("the room answers").xml;
    xml.contains(&format!("var=\"{feature}\""))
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

/// Opens a moderated room with `fields` as further settings, which bob then joins as a visitor.
pub(super) fn moderated_room_with_bob(h: &Harness, mut fields: Vec<El>) {
    create(h);
    fields.push(field(MODERATED, &["1"]));
    configure(h, ALICE, fields).unwrap();
    h.send(join(BOB, THIRDWITCH)).unwrap();
    let delivered = h.delivered();
    assert!(
        delivered.iter().any(|out| out.to == BOB
            && out.xml.contains("role=\"visitor\"")
            && out.xml.contains("<status code=\"110\"/>")),
        "{delivered:?}"
    );
}

fn assert_still_locked(h: &Harness) {
    let result = h.send(join(BOB, THIRDWITCH));
    assert_refused(h, result, BOB, ("cancel", "item-not-found"));
}

#[test]
fn restricted_broadcast_is_not_acceptable() {
    let h = Harness::new(None);
    create(&h);
    let fields = vec![
        form_type(),
        field(CHANGESUBJECT, &["1"]),
        field(
            "muc#roomconfig_presencebroadcast",
            &["moderator", "participant"],
        ),
    ];
    let result = configure(&h, ALICE, fields);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert_eq!(form_value(&h, CHANGESUBJECT), "0");
    assert_still_locked(&h);
}

#[test]
fn moderation_is_offered_announced_and_advertised() {
    let h = Harness::new(None);
    create(&h);
    let fields = vec![
        field(MODERATED, &["1"]),
        field("muc#roomconfig_presencebroadcast", &["moderator"]),
    ];
    let refused = configure(&h, ALICE, fields);
    assert_refused(&h, refused, ALICE, ("modify", "not-acceptable"));
    assert_eq!(form_value(&h, MODERATED), "0");
    assert_still_locked(&h);

    configure(&h, ALICE, vec![form_type(), field(MODERATED, &["1"])]).unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[(ALICE, result(ALICE)), (ALICE, notice(ALICE))])
    );
    assert_eq!(form_value(&h, MODERATED), "1");
    assert!(has_feature(&h, "muc_moderated"));
    assert!(!has_feature(&h, "muc_unmoderated"));

    assert!(admitted(&h, BOB, THIRDWITCH));
    configure(&h, ALICE, vec![field(MODERATED, &["0"])]).unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[
            (ALICE, result(ALICE)),
            (ALICE, notice(ALICE)),
            (BOB, notice(BOB)),
        ])
    );
    assert_eq!(form_value(&h, MODERATED), "0");
    assert!(has_feature(&h, "muc_unmoderated"));
    assert!(!has_feature(&h, "muc_moderated"));
}

#[test]
fn members_only_is_offered_accepted_and_advertised() {
    let h = Harness::new(None);
    create(&h);
    assert_eq!(form_value(&h, MEMBERSONLY), "0");
    assert!(has_feature(&h, "muc_open"));

    configure(&h, ALICE, vec![form_type(), field(MEMBERSONLY, &["1"])]).unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[(ALICE, result(ALICE)), (ALICE, notice(ALICE))])
    );
    assert_eq!(form_value(&h, MEMBERSONLY), "1");
    assert!(has_feature(&h, "muc_membersonly"));
    assert!(!has_feature(&h, "muc_open"));
    let result = h.send(join(BOB, THIRDWITCH));
    assert_refused(&h, result, BOB, ("auth", "registration-required"));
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
fn name_description_lang_and_listing_are_offered_and_refused_beyond_their_bounds() {
    let h = Harness::new(None);
    create(&h);
    for refused in [
        field("muc#roomconfig_roomname", &[&"a".repeat(257)]),
        field("muc#roomconfig_roomdesc", &[&"a".repeat(1_025)]),
        field("muc#roomconfig_lang", &["en_GB"]),
        field("muc#roomconfig_publicroom", &["maybe"]),
    ] {
        let outcome = configure(&h, ALICE, vec![form_type(), refused]);
        assert_refused(&h, outcome, ALICE, ("modify", "not-acceptable"));
    }
    assert_still_locked(&h);

    configure(
        &h,
        ALICE,
        vec![
            form_type(),
            field("muc#roomconfig_roomname", &["A Dark Cave"]),
            field(
                "muc#roomconfig_roomdesc",
                &["The place for all good witches!"],
            ),
            field("muc#roomconfig_lang", &["en"]),
            field("muc#roomconfig_publicroom", &["1"]),
        ],
    )
    .unwrap();
    assert_eq!(
        sent(&h),
        pairs(&[(ALICE, result(ALICE)), (ALICE, notice(ALICE))])
    );
    assert_eq!(form_value(&h, "muc#roomconfig_roomname"), "A Dark Cave");
    assert_eq!(form_value(&h, "muc#roomconfig_lang"), "en");
    assert_eq!(form_value(&h, "muc#roomconfig_publicroom"), "1");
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

#[test]
fn password_protected_room_refuses_a_missing_or_wrong_password_with_not_authorized() {
    let h = Harness::new(None);
    create(&h);
    configure(
        &h,
        ALICE,
        vec![field(PROTECTED, &["1"]), field(SECRET, &["cauldronburn"])],
    )
    .unwrap();
    h.delivered();
    let oversized = "cauldronburn".repeat(100);
    for password in [
        None,
        Some(""),
        Some("cauldronburnt"),
        Some(oversized.as_str()),
    ] {
        h.send(join_giving(BOB, THIRDWITCH, password)).unwrap();
        let delivered = h.delivered();
        assert_eq!(delivered.len(), 1, "{delivered:?}");
        let refusal = &delivered[0];
        assert_eq!(refusal.to, BOB);
        assert_eq!(refusal.from, THIRDWITCH);
        assert_eq!(
            error_of(&refusal.xml),
            ("auth".to_owned(), "not-authorized".to_owned())
        );
        assert!(
            refusal.xml.starts_with(&format!(
                "<presence xmlns=\"{CLIENT}\" from=\"{THIRDWITCH}\" to=\"{BOB}\" id=\"join1\" type=\"error\"><x xmlns=\"{MUC}\"/><error"
            )),
            "{}",
            refusal.xml
        );
        assert!(!refusal.xml.contains("cauldronburn"), "{}", refusal.xml);
        assert!(!refusal.xml.contains("password"), "{}", refusal.xml);
    }

    h.send(join_giving(BOB, THIRDWITCH, Some("cauldronburn")))
        .unwrap();
    let delivered = h.delivered();
    assert!(
        delivered
            .iter()
            .any(|out| out.to == BOB && out.xml.contains("<status code=\"110\"/>")),
        "{delivered:?}"
    );
    assert!(
        delivered
            .iter()
            .all(|out| !out.xml.contains("cauldronburn")),
        "the retained presence drops the password: {delivered:?}"
    );
}

#[test]
fn whois_offers_moderators_and_anyone_only() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(iq(IqType::Get, ALICE, ROOM, el("query", OWNER)))
        .unwrap();
    let delivered = h.delivered();
    let form = &delivered.last().expect("the owner gets the form").xml;
    assert!(
        form.contains(&format!(
            "<field label=\"Who May Discover Real JIDs?\" type=\"list-single\" var=\"{WHOIS}\"><value>moderators</value><option label=\"Moderators Only\"><value>moderators</value></option><option label=\"Anyone\"><value>anyone</value></option></field>"
        )),
        "{form}"
    );
    assert_eq!(room_features(&h), ["muc_semianonymous", "muc_unsecured"]);

    let result = configure(&h, ALICE, vec![field(WHOIS, &["none"])]);
    assert_refused(&h, result, ALICE, ("modify", "not-acceptable"));
    assert_eq!(form_value(&h, WHOIS), "moderators");

    configure(&h, ALICE, vec![field(WHOIS, &["anyone"])]).unwrap();
    h.delivered();
    assert_eq!(form_value(&h, WHOIS), "anyone");
    assert_eq!(room_features(&h), ["muc_nonanonymous", "muc_unsecured"]);

    configure(&h, ALICE, vec![field(WHOIS, &["moderators"])]).unwrap();
    h.delivered();
    assert_eq!(room_features(&h), ["muc_semianonymous", "muc_unsecured"]);
}

#[test]
fn whois_change_updates_every_view_and_sends_172_or_173() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let away = |from: &str, to: &str| {
        presence(
            from,
            to,
            "p1",
            PresenceType::Available,
            &[el("show", CLIENT).text("away")],
        )
    };
    for (whois, code, bob_sees_alice) in [("anyone", "172", true), ("moderators", "173", false)] {
        configure(&h, ALICE, vec![field(WHOIS, &[whois])]).unwrap();
        assert_eq!(
            sent(&h),
            pairs(&[
                (ALICE, result(ALICE)),
                (ALICE, notice_of(ALICE, code)),
                (BOB, notice_of(BOB, code)),
            ]),
            "only the notice, no presence is sent again"
        );

        h.send(away(ALICE, FIRSTWITCH)).unwrap();
        let delivered = h.delivered();
        let to_bob: Vec<&str> = delivered
            .iter()
            .filter(|out| out.to == BOB)
            .map(|out| out.xml.as_str())
            .collect();
        assert_eq!(to_bob.len(), 1, "{delivered:?}");
        assert_eq!(
            to_bob[0].contains(&format!("jid=\"{ALICE}\"")),
            bob_sees_alice,
            "{}",
            to_bob[0]
        );

        h.send(away(BOB, THIRDWITCH)).unwrap();
        let delivered = h.delivered();
        let own: Vec<&str> = delivered
            .iter()
            .filter(|out| out.to == BOB)
            .map(|out| out.xml.as_str())
            .collect();
        assert_eq!(own.len(), 1, "{delivered:?}");
        assert_eq!(
            own[0].contains(&format!("jid=\"{BOB}\"")),
            bob_sees_alice,
            "{}",
            own[0]
        );
        assert!(
            delivered
                .iter()
                .any(|out| out.to == ALICE && out.xml.contains(&format!("jid=\"{BOB}\""))),
            "the owner always sees real JIDs: {delivered:?}"
        );
    }
}
