// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::stanza::{IqType, MessageType, RoutedStanza, StanzaErrorCondition, StanzaType};

use super::affiliations::{because, item, query};
use super::config::{configure, field};
use super::register::decision;
use super::rooms::{
    ALICE, BOB, CLIENT, ROOM, SMALL_LIMIT, assert_policy_violation, assert_refused, iq, join,
    open_room, room_with_bob,
};
use super::support::{El, G, Harness, el, stanza};
use crate::delivery::DeliveryError;
use crate::mam::select::{Selection, select};
use crate::muc::invite::{self, Invitation, UserMessage};
use crate::muc::{USER_NAMESPACE, invite::MAX_INVITES_PER_MESSAGE};
use crate::tests::from_stream;

const THREAD: &str = "e0ffe42b28561960c6b12b944a092794b9683a38";
const HECATE: &str = "hecate@localhost";

fn message(from: &str, id: &str, children: &[El]) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Normal),
        from,
        ROOM,
        Some(id),
        children,
    )
}

fn user(children: Vec<El>) -> El {
    children
        .into_iter()
        .fold(el("x", USER_NAMESPACE), El::child)
}

fn invite_to(to: &str) -> El {
    el("invite", USER_NAMESPACE).attr("to", to)
}

fn decline_to(to: &str) -> El {
    el("decline", USER_NAMESPACE).attr("to", to)
}

fn reason(text: &str) -> El {
    el("reason", USER_NAMESPACE).text(text)
}

fn continuing(thread: Option<&str>) -> El {
    let element = el("continue", USER_NAMESPACE);
    match thread {
        Some(thread) => element.attr("thread", thread),
        None => element,
    }
}

fn parse(children: &[El]) -> Result<Option<UserMessage>, StanzaErrorCondition> {
    let message = message(ALICE, "nzd143v8", children);
    let view = message.resolve().unwrap();
    let scratch = || Arena::try_new(ArenaConfig::default()).map_err(|_| DeliveryError);
    invite::parse::<G, _>(&view, scratch)
}

fn invited(to: &str, reason: Option<&str>, continues: Option<Option<&str>>) -> Invitation {
    Invitation {
        to: to.into(),
        local: false,
        reason: reason.map(Arc::from),
        continues: continues.map(|thread| thread.map(Arc::from)),
    }
}

#[test]
fn invitations_and_declines_are_read_with_their_reason_and_thread() {
    assert_eq!(
        parse(&[user(vec![invite_to("hecate@shakespeare.lit").child(
            reason("Hey Hecate, this is the place for all good witches!")
        )])]),
        Ok(Some(UserMessage::Invite(vec![invited(
            "hecate@shakespeare.lit",
            Some("Hey Hecate, this is the place for all good witches!"),
            None,
        )])))
    );
    assert_eq!(
        parse(&[user(vec![
            decline_to("crone1@shakespeare.lit/desktop")
                .child(reason("Sorry, I'm too busy right now."))
        ])]),
        Ok(Some(UserMessage::Decline {
            to: "crone1@shakespeare.lit".into(),
            reason: Some("Sorry, I'm too busy right now.".into()),
        }))
    );
    let both = "This coven needs both wiccarocks and hag66.";
    assert_eq!(
        parse(&[user(vec![
            invite_to("wiccarocks@shakespeare.lit/laptop")
                .child(reason(both))
                .child(continuing(Some(THREAD))),
            invite_to("hag66@shakespeare.lit/pda")
                .child(reason(both))
                .child(continuing(Some(THREAD))),
        ])]),
        Ok(Some(UserMessage::Invite(vec![
            invited("wiccarocks@shakespeare.lit", Some(both), Some(Some(THREAD))),
            invited("hag66@shakespeare.lit", Some(both), Some(Some(THREAD))),
        ])))
    );
    assert_eq!(
        parse(&[user(vec![
            invite_to("Hecate@Shakespeare.lit").child(continuing(None)),
            invite_to("hag66@shakespeare.lit").child(continuing(Some(""))),
        ])]),
        Ok(Some(UserMessage::Invite(vec![
            invited("hecate@shakespeare.lit", None, Some(None)),
            invited("hag66@shakespeare.lit", None, Some(None)),
        ])))
    );
}

#[test]
fn only_the_first_user_element_counts_and_one_without_either_is_none() {
    let other = el("x", "jabber:x:conference").child(invite_to("hecate@shakespeare.lit"));
    assert_eq!(parse(&[el("body", CLIENT).text("Hi"), other]), Ok(None));
    assert_eq!(
        parse(&[user(vec![el("status", USER_NAMESPACE).attr("code", "100")])]),
        Ok(None)
    );
    assert_eq!(
        parse(&[
            user(vec![]),
            user(vec![invite_to("hecate@shakespeare.lit")])
        ]),
        Ok(None)
    );
    assert_eq!(
        parse(&[user(vec![
            el("invite", "urn:example:other").attr("to", "hecate@shakespeare.lit")
        ])]),
        Ok(None)
    );
}

#[test]
fn bad_addresses_are_jid_malformed() {
    let no_to = el("invite", USER_NAMESPACE);
    let no_decline_to = el("decline", USER_NAMESPACE);
    for (case, child) in [
        ("no to", no_to),
        ("a domain", invite_to("shakespeare.lit")),
        (
            "a domain with a resource",
            invite_to("shakespeare.lit/heath"),
        ),
        ("not a JID", invite_to("@shakespeare.lit")),
        ("empty", invite_to("")),
        ("a decline with no to", no_decline_to),
        ("a decline to a domain", decline_to("shakespeare.lit")),
    ] {
        assert_eq!(
            parse(&[user(vec![child])]),
            Err(StanzaErrorCondition::JidMalformed),
            "{case}"
        );
    }
}

#[test]
fn requests_beyond_their_bounds_are_not_acceptable_and_ambiguous_ones_bad_request() {
    let many = |count: usize| -> Vec<El> {
        (0..count)
            .map(|index| invite_to(&format!("guest{index}@shakespeare.lit")))
            .collect()
    };
    assert!(matches!(
        parse(&[user(many(MAX_INVITES_PER_MESSAGE))]),
        Ok(Some(UserMessage::Invite(invites))) if invites.len() == MAX_INVITES_PER_MESSAGE
    ));
    let long_reason = "r".repeat(257);
    let long_thread = "t".repeat(257);
    let cases = [
        (
            "17 invitees",
            user(many(MAX_INVITES_PER_MESSAGE + 1)),
            StanzaErrorCondition::NotAcceptable,
        ),
        (
            "a long reason",
            user(vec![invite_to(HECATE).child(reason(&long_reason))]),
            StanzaErrorCondition::NotAcceptable,
        ),
        (
            "a long decline reason",
            user(vec![decline_to(HECATE).child(reason(&long_reason))]),
            StanzaErrorCondition::NotAcceptable,
        ),
        (
            "a long thread",
            user(vec![
                invite_to(HECATE).child(continuing(Some(&long_thread))),
            ]),
            StanzaErrorCondition::NotAcceptable,
        ),
        (
            "an invitation and a decline",
            user(vec![invite_to(HECATE), decline_to(HECATE)]),
            StanzaErrorCondition::BadRequest,
        ),
        (
            "a decline and an invitation",
            user(vec![decline_to(HECATE), invite_to(HECATE)]),
            StanzaErrorCondition::BadRequest,
        ),
        (
            "two declines",
            user(vec![decline_to(HECATE), decline_to(HECATE)]),
            StanzaErrorCondition::BadRequest,
        ),
        (
            "two reasons",
            user(vec![
                invite_to(HECATE).child(reason("a")).child(reason("b")),
            ]),
            StanzaErrorCondition::BadRequest,
        ),
        (
            "two continues",
            user(vec![
                invite_to(HECATE)
                    .child(continuing(None))
                    .child(continuing(None)),
            ]),
            StanzaErrorCondition::BadRequest,
        ),
    ];
    for (case, x, condition) in cases {
        assert_eq!(parse(&[x]), Err(condition), "{case}");
    }
    let exact = "t".repeat(256);
    assert!(
        parse(&[user(vec![
            invite_to(HECATE).child(continuing(Some(&exact)))
        ])])
        .is_ok()
    );
    assert!(
        parse(&[user(vec![
            invite_to(HECATE).child(reason(&"r".repeat(256)))
        ])])
        .is_ok()
    );
}

fn invitation(from: &str, id: &str, invitees: &[&str]) -> RoutedStanza<G> {
    let invites = invitees.iter().map(|to| invite_to(to)).collect();
    message(from, id, &[user(invites)])
}

fn invitations_to(h: &Harness) -> Vec<(String, String)> {
    h.delivered()
        .into_iter()
        .filter(|out| out.xml.contains("<invite "))
        .map(|out| (out.to, out.xml))
        .collect()
}

#[test]
fn the_owner_invites_through_the_room_and_gets_no_answer() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(invitation(
        ALICE,
        "nzd143v8",
        &["hecate@localhost/broom", "hag66@remote.example"],
    ))
    .unwrap();
    let invite = |to: &str| {
        format!(
            "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"nzd143v8\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><invite from=\"alice@localhost\"/></x></message>"
        )
    };
    let delivered = h.delivered();
    let sent: Vec<(&str, &str)> = delivered
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let (to_hecate, to_hag) = (invite(HECATE), invite("hag66@remote.example"));
    assert_eq!(
        sent,
        [
            (HECATE, to_hecate.as_str()),
            ("hag66@remote.example", to_hag.as_str())
        ]
    );
    assert!(h.routed().is_empty());
}

#[test]
fn an_account_archive_passes_over_the_room_password_in_an_invitation() {
    let h = Harness::new(None);
    room_with_bob(&h);
    configure(
        &h,
        ALICE,
        vec![
            field("muc#roomconfig_membersonly", &["1"]),
            field("muc#roomconfig_passwordprotectedroom", &["1"]),
            field("muc#roomconfig_roomsecret", &["cauldronburn"]),
        ],
    )
    .unwrap();
    h.delivered();

    let member = because(item("member", HECATE), "Invitation from the Bard.");
    h.send(iq(IqType::Set, ALICE, ROOM, query(vec![member])))
        .unwrap();
    let invitation = h
        .delivered()
        .into_iter()
        .find(|out| out.to == HECATE)
        .unwrap()
        .xml;
    assert!(
        invitation.contains("<password>cauldronburn</password>"),
        "{invitation}"
    );
    let invitation = from_stream("jabber:client", &invitation);
    assert_eq!(
        select(&invitation.resolve().unwrap()).unwrap(),
        Selection::Skip
    );
}

#[test]
fn new_members_of_a_members_only_room_are_invited_after_the_result() {
    let h = Harness::new(None);
    room_with_bob(&h);
    configure(
        &h,
        ALICE,
        vec![
            field("muc#roomconfig_membersonly", &["1"]),
            field("muc#roomconfig_passwordprotectedroom", &["1"]),
            field("muc#roomconfig_roomsecret", &["cauldronburn"]),
        ],
    )
    .unwrap();
    h.delivered();

    let items = vec![
        because(item("member", HECATE), "Invitation from the Bard."),
        item("member", "hag66@remote.example/pda"),
    ];
    h.send(iq(IqType::Set, ALICE, ROOM, query(items))).unwrap();
    let invitation = |to: &str, reason: &str| {
        let invite = format!("<invite from=\"alice@localhost\"{reason}");
        (
            to.to_owned(),
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\"><x xmlns=\"http://jabber.org/protocol/muc#user\">{invite}<password>cauldronburn</password></x></message>"
            ),
        )
    };
    let delivered: Vec<(String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.xml))
        .collect();
    assert_eq!(
        delivered,
        [
            (
                ALICE.to_owned(),
                format!(
                    "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"iq1\" type=\"result\"/>"
                )
            ),
            invitation(
                HECATE,
                "><reason>Invitation from the Bard.</reason></invite>"
            ),
            invitation("hag66@remote.example", "/>"),
        ]
    );
}

#[test]
fn a_participant_may_invite_only_once_the_room_allows_it() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let result = h.send(invitation(BOB, "inv1", &[HECATE]));
    assert_refused(&h, result, BOB, ("auth", "forbidden"));
    assert!(invitations_to(&h).is_empty());

    configure(
        &h,
        ALICE,
        vec![field("muc#roomconfig_allowinvites", &["1"])],
    )
    .unwrap();
    h.delivered();
    h.send(invitation(BOB, "inv2", &[HECATE])).unwrap();
    let invitations = invitations_to(&h);
    assert_eq!(invitations.len(), 1, "{invitations:?}");
    assert!(
        invitations[0]
            .1
            .contains("<invite from=\"bob@localhost\"/>")
    );
}

#[test]
fn a_user_outside_the_room_cannot_invite_but_may_decline() {
    let h = Harness::new(None);
    open_room(&h);
    let result = h.send(invitation(BOB, "inv1", &[HECATE]));
    assert_refused(&h, result, BOB, ("cancel", "not-acceptable"));

    h.send(invitation(ALICE, "inv2", &["bob@localhost"]))
        .unwrap();
    h.delivered();
    let decline = message(
        BOB,
        "jk2vs61v",
        &[user(vec![decline_to("alice@localhost")])],
    );
    h.send(decline).unwrap();
    assert_eq!(
        h.delivered()
            .into_iter()
            .map(|out| (out.to, out.xml))
            .collect::<Vec<_>>(),
        [(
            "alice@localhost".to_owned(),
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"alice@localhost\" id=\"jk2vs61v\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><decline from=\"bob@localhost\"/></x></message>"
            )
        )]
    );
    let again = message(
        BOB,
        "jk2vs61w",
        &[user(vec![decline_to("alice@localhost")])],
    );
    let result = h.send(again);
    assert_refused(&h, result, BOB, ("cancel", "item-not-found"));
}

#[test]
fn each_way_to_invite_takes_from_the_budget_of_the_remote_domain_or_the_local_account() {
    type Request = fn(&str) -> RoutedStanza<G>;
    const REMOTE: &str = "crone1@shakespeare.lit/desktop";
    let ways: [(&str, Request); 3] = [
        ("a request", |real| invitation(real, "inv1", &[HECATE])),
        ("a member-list change", |real| {
            iq(IqType::Set, real, ROOM, query(vec![item("member", HECATE)]))
        }),
        ("an approval", |real| {
            message(real, "dec1", &[decision(HECATE, "hecate", "1")])
        }),
    ];
    for (way, request) in ways {
        for (real, accounts, domains) in [
            (REMOTE, vec![], vec!["shakespeare.lit".into()]),
            (ALICE, vec!["alice@localhost".into()], vec![]),
        ] {
            let h = Harness::new(None);
            h.send(join(real, "room@conference.localhost/firstwitch"))
                .unwrap();
            let members_only = field("muc#roomconfig_membersonly", &["1"]);
            configure(&h, real, vec![members_only]).unwrap();
            h.delivered();
            h.send(request(real)).unwrap();
            h.delivered();
            assert_eq!(
                h.registry().invitation_senders(),
                (accounts, domains),
                "{way} from {real}"
            );
        }
    }
}

#[test]
fn a_malformed_request_is_refused_before_the_room_sees_it() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let result = h.send(message(
        ALICE,
        "inv1",
        &[user(vec![invite_to("localhost")])],
    ));
    assert_refused(&h, result, ALICE, ("modify", "jid-malformed"));
    let result = h.send(message(
        ALICE,
        "inv2",
        &[user(vec![invite_to(HECATE), decline_to(HECATE)])],
    ));
    assert_refused(&h, result, ALICE, ("modify", "bad-request"));
    assert!(invitations_to(&h).is_empty());
}

#[test]
fn an_invitation_beyond_the_message_limit_is_a_policy_violation() {
    let h = Harness::new(Some(SMALL_LIMIT));
    room_with_bob(&h);
    let invites: Vec<El> = (0..8)
        .map(|_| invite_to(HECATE).child(reason(&"r".repeat(256))))
        .collect();
    let result = h.send(message(ALICE, "inv1", &[user(invites)]));
    assert_policy_violation(&h, result, ALICE, "inv1");
    assert!(invitations_to(&h).is_empty());
}

#[test]
fn a_user_element_without_an_invitation_or_decline_stays_service_unavailable() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let result = h.send(message(
        BOB,
        "inv1",
        &[user(vec![el("status", USER_NAMESPACE).attr("code", "100")])],
    ));
    assert_refused(&h, result, BOB, ("cancel", "service-unavailable"));
}

#[test]
fn an_invitation_to_an_absent_room_is_item_not_found() {
    let h = Harness::new(None);
    let result = h.send(invitation(ALICE, "inv1", &[HECATE]));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
    h.send(join(ALICE, "room@conference.localhost/firstwitch"))
        .unwrap();
    h.delivered();
    let result = h.send(invitation(ALICE, "inv2", &[HECATE]));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));
}
