// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use lonewolf_xmpp::stanza::{IqType, PresenceType, RoutedStanza, StanzaType};

use super::rooms::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, ROOM, SECONDWITCH, THIRDWITCH, assert_refused, error_of,
    join, presence, room_with_bob,
};
use super::support::{El, G, Harness, Out, el, stanza};
use crate::service::Sent;

const VERSION: &str = "jabber:iq:version";
const INFO: &str = "http://jabber.org/protocol/disco#info";
const ITEMS: &str = "http://jabber.org/protocol/disco#items";
const VCARD: &str = "vcard-temp";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const GHOST: &str = "room@conference.localhost/ghost";
const OLDHAG: &str = "room@conference.localhost/oldhag";
const BOB_BARE: &str = "bob@localhost";
const TIMEOUT: Duration = Duration::from_secs(30);

fn request(kind: IqType, from: &str, to: &str, id: &str, child: El) -> RoutedStanza<G> {
    stanza(StanzaType::Iq(kind), from, to, Some(id), &[child])
}

pub(super) fn version(from: &str, to: &str, id: &str) -> RoutedStanza<G> {
    request(IqType::Get, from, to, id, el("query", VERSION))
}

pub(super) fn answer(from: &str, to: &str, id: &str) -> RoutedStanza<G> {
    let payload = el("query", VERSION).child(el("name", VERSION).text("Lonewolf"));
    stanza(
        StanzaType::Iq(IqType::Result),
        from,
        to,
        Some(id),
        &[payload],
    )
}

fn failure(from: &str, to: &str, id: &str, by: &str) -> RoutedStanza<G> {
    let error = el("error", CLIENT)
        .attr("type", "cancel")
        .attr("by", by)
        .child(el("service-unavailable", STANZAS));
    stanza(
        StanzaType::Iq(IqType::Error),
        from,
        to,
        Some(id),
        &[el("query", VERSION), error],
    )
}

fn attribute<'a>(xml: &'a str, name: &str) -> &'a str {
    let marker = format!(" {name}=\"");
    let start = xml.find(&marker).expect(xml) + marker.len();
    let end = start + xml[start..].find('"').unwrap();
    &xml[start..end]
}

fn is_forwarded_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

/// The one stanza the room sent, which must be a forwarded request, and its `id`.
pub(super) fn forwarded(h: &Harness) -> (Out, String) {
    let mut sent = h.delivered();
    assert_eq!(sent.len(), 1, "{sent:?}");
    let out = sent.remove(0);
    let id = attribute(&out.xml, "id").to_owned();
    assert!(is_forwarded_id(&id), "{}", out.xml);
    (out, id)
}

/// The stanzas that the handler relayed, as `(to, from, xml)`.
pub(super) fn relayed(h: &Harness) -> Vec<(String, String, String)> {
    h.outbound
        .routed
        .borrow_mut()
        .drain(..)
        .map(|stanza| super::support::describe(&stanza))
        .collect()
}

pub(super) fn relayed_answer(to: &str, from: &str, id: &str) -> String {
    format!(
        "<iq xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" id=\"{id}\" type=\"result\"><query xmlns=\"{VERSION}\"><name>Lonewolf</name></query></iq>"
    )
}

/// The error type and condition of each error the room sent to `to`, from `from`, with `id`.
pub(super) fn errors_to(sent: &[Out], to: &str, from: &str, id: &str) -> Vec<(String, String)> {
    sent.iter()
        .filter(|out| {
            out.to == to && out.xml.starts_with("<iq") && out.xml.contains("type=\"error\"")
        })
        .inspect(|out| {
            assert_eq!(out.from, from, "{}", out.xml);
            assert_eq!(attribute(&out.xml, "id"), id, "{}", out.xml);
        })
        .map(|out| error_of(&out.xml))
        .collect()
}

pub(super) fn expected(error_type: &str, condition: &str) -> Vec<(String, String)> {
    vec![(error_type.to_owned(), condition.to_owned())]
}

fn room_with_carol(h: &Harness) {
    room_with_bob(h);
    h.send(join(CAROL, SECONDWITCH)).unwrap();
    h.delivered();
}

#[test]
fn iq_to_an_occupant_is_forwarded_with_a_fresh_id_from_the_requesters_occupant_jid() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for (namespace, original) in [(INFO, "info1"), (VERSION, "version1")] {
        let payload = el("query", namespace).attr("node", "urn:lonewolf:test");
        h.send(request(IqType::Get, ALICE, THIRDWITCH, original, payload))
            .unwrap();
        let (out, id) = forwarded(&h);
        assert_ne!(id, original);
        assert_eq!(
            (out.to.as_str(), out.xml),
            (
                BOB,
                format!(
                    "<iq xmlns=\"jabber:client\" from=\"{FIRSTWITCH}\" to=\"{BOB}\" id=\"{id}\" type=\"get\"><query xmlns=\"{namespace}\" node=\"urn:lonewolf:test\"/></iq>"
                )
            )
        );
    }
    assert!(h.routed().is_empty());
}

#[test]
fn every_payload_and_both_request_types_are_forwarded() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for (kind, payload) in [
        (IqType::Get, el("ping", "urn:xmpp:ping")),
        (IqType::Get, el("query", ITEMS)),
        (IqType::Set, el("query", INFO)),
        (
            IqType::Get,
            el("query", "http://jabber.org/protocol/muc#owner"),
        ),
        (IqType::Set, el("vCard", VCARD)),
    ] {
        h.send(request(kind, ALICE, THIRDWITCH, "any", payload))
            .unwrap();
        let (out, _) = forwarded(&h);
        assert_eq!(out.to, BOB, "{}", out.xml);
    }
}

#[test]
fn vcard_get_goes_to_the_targets_bare_jid() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(request(
        IqType::Get,
        ALICE,
        THIRDWITCH,
        "card",
        el("vCard", VCARD),
    ))
    .unwrap();
    let (out, id) = forwarded(&h);
    assert_eq!(
        out.xml,
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{FIRSTWITCH}\" to=\"{BOB_BARE}\" id=\"{id}\" type=\"get\"><vCard xmlns=\"{VCARD}\"/></iq>"
        )
    );

    let card = el("vCard", VCARD).child(el("FN", VCARD).text("Third Witch"));
    let reply = stanza(
        StanzaType::Iq(IqType::Result),
        BOB_BARE,
        FIRSTWITCH,
        Some(&id),
        &[card],
    );
    h.send(reply).unwrap();
    assert_eq!(
        relayed(&h),
        [(
            ALICE.to_owned(),
            THIRDWITCH.to_owned(),
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{THIRDWITCH}\" to=\"{ALICE}\" id=\"card\" type=\"result\"><vCard xmlns=\"{VCARD}\"><FN>Third Witch</FN></vCard></iq>"
            ),
        )]
    );
}

#[test]
fn iq_from_a_non_occupant_is_a_bad_request_before_the_nick_lookup() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for to in [THIRDWITCH, GHOST] {
        for namespace in [INFO, VERSION] {
            let result = h.send(request(
                IqType::Get,
                CAROL,
                to,
                "probe",
                el("query", namespace),
            ));
            let sent = h.sends();
            assert!(result.is_ok());
            assert_eq!(
                errors_to(&sent, CAROL, to, "probe"),
                expected("modify", "bad-request"),
                "{to} {namespace}"
            );
            assert_eq!(sent.len(), 1, "{sent:?}");
        }
    }
}

#[test]
fn iq_to_an_unknown_nick_is_item_not_found() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, GHOST, "lost")).unwrap();
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, ALICE, GHOST, "lost"),
        expected("cancel", "item-not-found")
    );
    assert_eq!(sent.len(), 1, "{sent:?}");
}

#[test]
fn iq_to_an_occupant_of_a_locked_or_absent_room_is_item_not_found() {
    let h = Harness::new(None);
    let result = h.send(version(ALICE, FIRSTWITCH, "absent"));
    assert_refused(&h, result, ALICE, ("cancel", "item-not-found"));

    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.delivered();
    h.send(version(ALICE, FIRSTWITCH, "locked")).unwrap();
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, ALICE, FIRSTWITCH, "locked"),
        expected("cancel", "item-not-found")
    );
}

#[test]
fn oversized_iq_to_an_occupant_is_a_policy_violation() {
    let h = Harness::new(Some(super::rooms::SMALL_LIMIT));
    room_with_bob(&h);
    let big = el("query", VERSION).child(el("name", VERSION).text(&"x".repeat(2_000)));
    h.send(request(IqType::Set, ALICE, THIRDWITCH, "big", big))
        .unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert!(routed[0].starts_with("<iq"), "{}", routed[0]);
    assert_eq!(
        error_of(&routed[0]),
        ("modify".to_owned(), "policy-violation".to_owned())
    );
    assert!(h.delivered().is_empty());
}

#[test]
fn reply_reaches_only_its_requester_with_the_original_id() {
    let h = Harness::new(None);
    room_with_carol(&h);
    h.send(version(ALICE, THIRDWITCH, "v1")).unwrap();
    let (_, id) = forwarded(&h);

    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert_eq!(
        relayed(&h),
        [(
            ALICE.to_owned(),
            THIRDWITCH.to_owned(),
            relayed_answer(ALICE, THIRDWITCH, "v1")
        )]
    );
    assert!(h.sends().is_empty(), "nobody else receives anything");

    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert!(relayed(&h).is_empty(), "a request is answered once");
}

#[test]
fn two_requesters_with_the_same_id_each_get_their_own_reply() {
    let h = Harness::new(None);
    room_with_carol(&h);
    h.send(version(ALICE, THIRDWITCH, "same")).unwrap();
    let (_, alice_id) = forwarded(&h);
    h.send(version(CAROL, THIRDWITCH, "same")).unwrap();
    let (out, carol_id) = forwarded(&h);
    assert_eq!(out.from, SECONDWITCH);
    assert_ne!(alice_id, carol_id);

    h.send(answer(BOB, SECONDWITCH, &carol_id)).unwrap();
    h.send(answer(BOB, FIRSTWITCH, &alice_id)).unwrap();
    assert_eq!(
        relayed(&h),
        [
            (
                CAROL.to_owned(),
                THIRDWITCH.to_owned(),
                relayed_answer(CAROL, THIRDWITCH, "same")
            ),
            (
                ALICE.to_owned(),
                THIRDWITCH.to_owned(),
                relayed_answer(ALICE, THIRDWITCH, "same")
            ),
        ]
    );
}

#[test]
fn reply_from_an_unexpected_address_or_to_another_nick_is_dropped() {
    let h = Harness::new(None);
    room_with_carol(&h);
    h.send(version(ALICE, THIRDWITCH, "v1")).unwrap();
    let (_, id) = forwarded(&h);

    for (from, to) in [
        (CAROL, FIRSTWITCH),
        ("bob@localhost/desk", FIRSTWITCH),
        ("eve@localhost", FIRSTWITCH),
        ("remote.example", FIRSTWITCH),
        (BOB, SECONDWITCH),
        (BOB, ROOM),
    ] {
        h.send(answer(from, to, &id)).unwrap();
        assert!(relayed(&h).is_empty(), "{from} to {to}");
    }
    h.send(answer(BOB, FIRSTWITCH, &id.to_uppercase())).unwrap();
    assert!(relayed(&h).is_empty(), "the id matches exactly");
    assert!(h.sends().is_empty());

    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert_eq!(relayed(&h).len(), 1);
}

#[test]
fn unsolicited_results_and_errors_are_dropped() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let id = "0123456789abcdef0123456789abcdef";
    for to in [FIRSTWITCH, GHOST, ROOM, "conference.localhost"] {
        h.send(answer(BOB, to, id)).unwrap();
        h.send(failure(BOB, to, id, BOB)).unwrap();
    }
    h.send(answer(BOB, "absent@conference.localhost/nick", id))
        .unwrap();
    assert!(relayed(&h).is_empty());
    assert!(h.sends().is_empty());
}

#[test]
fn error_reply_loses_its_by_attribute() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let relayed_error = |id: &str| {
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{THIRDWITCH}\" to=\"{ALICE}\" id=\"{id}\" type=\"error\"><query xmlns=\"{VERSION}\"/><error type=\"cancel\"><service-unavailable xmlns=\"{STANZAS}\"/></error></iq>"
        )
    };

    h.send(version(ALICE, THIRDWITCH, "full")).unwrap();
    let (_, id) = forwarded(&h);
    h.send(failure(BOB, FIRSTWITCH, &id, BOB)).unwrap();
    assert_eq!(relayed(&h)[0].2, relayed_error("full"));

    h.send(version(ALICE, THIRDWITCH, "bounce")).unwrap();
    let (_, id) = forwarded(&h);
    h.send(failure("localhost", FIRSTWITCH, &id, "localhost"))
        .unwrap();
    assert_eq!(relayed(&h)[0].2, relayed_error("bounce"));

    h.send(request(
        IqType::Get,
        ALICE,
        THIRDWITCH,
        "bare",
        el("vCard", VCARD),
    ))
    .unwrap();
    let (_, id) = forwarded(&h);
    h.send(failure(BOB_BARE, FIRSTWITCH, &id, BOB_BARE))
        .unwrap();
    let answers = relayed(&h);
    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].2, relayed_error("bare"));
}

#[test]
fn full_jid_reply_to_a_bare_jid_request_is_dropped() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(request(
        IqType::Get,
        ALICE,
        THIRDWITCH,
        "card",
        el("vCard", VCARD),
    ))
    .unwrap();
    let (_, id) = forwarded(&h);
    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert!(relayed(&h).is_empty());
    h.send(answer(BOB_BARE, FIRSTWITCH, &id)).unwrap();
    assert_eq!(relayed(&h).len(), 1);
}

#[test]
fn pending_table_full_is_resource_constraint() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for index in 0..16 {
        h.send(version(ALICE, THIRDWITCH, &format!("a{index}")))
            .unwrap();
    }
    assert_eq!(h.delivered().len(), 16);
    h.send(version(ALICE, THIRDWITCH, "a16")).unwrap();
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, ALICE, THIRDWITCH, "a16"),
        expected("wait", "resource-constraint"),
        "per visit"
    );

    let requesters: Vec<(String, String)> = (0..4)
        .map(|index| {
            (
                format!("witch{index}@localhost/broom"),
                format!("{ROOM}/witch{index}"),
            )
        })
        .collect();
    for (real, occupant) in &requesters {
        h.send(join(real, occupant)).unwrap();
    }
    h.delivered();
    for (real, _) in &requesters[..3] {
        for index in 0..16 {
            h.send(version(real, THIRDWITCH, &format!("w{index}")))
                .unwrap();
        }
    }
    assert_eq!(h.delivered().len(), 48, "64 requests are pending");
    let (real, _) = &requesters[3];
    h.send(version(real, THIRDWITCH, "over")).unwrap();
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, real, THIRDWITCH, "over"),
        expected("wait", "resource-constraint"),
        "per room"
    );
}

#[test]
fn pending_request_expires_with_remote_server_timeout() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, THIRDWITCH, "slow")).unwrap();
    let (_, id) = forwarded(&h);

    h.outbound
        .sender
        .advance(TIMEOUT.saturating_sub(Duration::from_secs(1)));
    assert!(h.sends().is_empty());
    h.outbound.sender.advance(Duration::from_secs(1));
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, ALICE, THIRDWITCH, "slow"),
        expected("wait", "remote-server-timeout")
    );
    assert_eq!(sent.len(), 1, "{sent:?}");

    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert!(relayed(&h).is_empty(), "a late reply is dropped");
    assert!(h.sends().is_empty());
}

#[test]
fn expiry_frees_the_requesters_share_of_the_table() {
    let h = Harness::new(None);
    room_with_bob(&h);
    for index in 0..16 {
        h.send(version(ALICE, THIRDWITCH, &format!("a{index}")))
            .unwrap();
    }
    h.delivered();
    h.outbound.sender.advance(TIMEOUT);
    assert_eq!(h.sends().len(), 16);
    h.send(version(ALICE, THIRDWITCH, "again")).unwrap();
    forwarded(&h);
}

#[test]
fn an_overdue_request_expires_before_the_commands_waiting_for_the_room() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, THIRDWITCH, "slow")).unwrap();
    forwarded(&h);
    h.outbound.sender.advance(Duration::from_secs(1));
    h.outbound.sender.hold(ALICE);
    for id in ["b1", "b2", "b3"] {
        h.send(version(BOB, FIRSTWITCH, id)).unwrap();
    }
    assert_eq!(h.sends().len(), 1, "the room is still sending b1");

    h.outbound
        .sender
        .advance(TIMEOUT.saturating_sub(Duration::from_secs(1)));
    h.outbound.sender.release();
    h.poll();
    let sent = h.sends();
    let types: Vec<&str> = sent.iter().map(|out| attribute(&out.xml, "type")).collect();
    assert_eq!(types, ["error", "get", "get"], "{sent:?}");
    assert_eq!(
        errors_to(&sent, ALICE, THIRDWITCH, "slow"),
        expected("wait", "remote-server-timeout")
    );
}

#[test]
fn target_leaving_or_renaming_fails_its_pending_requests() {
    for (to, kind) in [
        (THIRDWITCH, PresenceType::Unavailable),
        (OLDHAG, PresenceType::Available),
    ] {
        let h = Harness::new(None);
        room_with_carol(&h);
        h.send(version(ALICE, THIRDWITCH, "a1")).unwrap();
        h.send(version(CAROL, THIRDWITCH, "c1")).unwrap();
        let ids: Vec<String> = h
            .delivered()
            .iter()
            .map(|out| attribute(&out.xml, "id").to_owned())
            .collect();
        assert_eq!(ids.len(), 2);

        h.send(presence(BOB, to, "change", kind, &[])).unwrap();
        let sent = h.sends();
        assert_eq!(
            errors_to(&sent, ALICE, THIRDWITCH, "a1"),
            expected("cancel", "item-not-found")
        );
        assert_eq!(
            errors_to(&sent, CAROL, THIRDWITCH, "c1"),
            expected("cancel", "item-not-found")
        );
        assert!(
            !sent
                .iter()
                .any(|out| out.to == BOB && out.xml.starts_with("<iq")),
            "{sent:?}"
        );

        h.send(answer(BOB, FIRSTWITCH, &ids[0])).unwrap();
        assert!(relayed(&h).is_empty());
    }
}

#[test]
fn target_found_gone_fails_its_pending_requests() {
    for outcome in [Sent::Gone, Sent::Unroutable] {
        let h = Harness::new(None);
        room_with_carol(&h);
        h.send(version(CAROL, THIRDWITCH, "c1")).unwrap();
        h.delivered();
        h.outbound.sender.script(BOB, outcome);
        h.send(version(ALICE, THIRDWITCH, "a1")).unwrap();
        let sent = h.sends();
        assert_eq!((sent[0].to.as_str(), sent[0].sent), (BOB, outcome));
        assert_eq!(
            errors_to(&sent, ALICE, THIRDWITCH, "a1"),
            expected("cancel", "item-not-found"),
            "{outcome:?}"
        );
        assert_eq!(
            errors_to(&sent, CAROL, THIRDWITCH, "c1"),
            expected("cancel", "item-not-found"),
            "{outcome:?}"
        );
    }
}

#[test]
fn busy_filtered_or_failed_target_leaves_the_request_to_expire() {
    for outcome in [Sent::Busy, Sent::Filtered, Sent::Failed] {
        let h = Harness::new(None);
        room_with_bob(&h);
        h.outbound.sender.script(BOB, outcome);
        h.send(version(ALICE, THIRDWITCH, "a1")).unwrap();
        assert_eq!(h.sends().len(), 1, "{outcome:?}");
        h.outbound.sender.advance(TIMEOUT);
        let sent = h.sends();
        assert_eq!(
            errors_to(&sent, ALICE, THIRDWITCH, "a1"),
            expected("wait", "remote-server-timeout"),
            "{outcome:?}"
        );
    }
}

#[test]
fn requester_leaving_drops_its_pending_requests() {
    let h = Harness::new(None);
    room_with_carol(&h);
    h.send(version(CAROL, THIRDWITCH, "c1")).unwrap();
    let (_, id) = forwarded(&h);
    h.send(presence(
        CAROL,
        SECONDWITCH,
        "bye",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    let sent = h.sends();
    assert!(
        sent.iter().all(|out| !out.xml.starts_with("<iq")),
        "{sent:?}"
    );

    h.send(answer(BOB, SECONDWITCH, &id)).unwrap();
    assert!(relayed(&h).is_empty());
    h.outbound.sender.advance(TIMEOUT);
    assert!(h.sends().is_empty());
}

#[test]
fn requester_renaming_still_gets_its_reply() {
    let h = Harness::new(None);
    room_with_carol(&h);
    h.send(version(CAROL, THIRDWITCH, "c1")).unwrap();
    let (_, id) = forwarded(&h);
    h.send(presence(
        CAROL,
        OLDHAG,
        "rename",
        PresenceType::Available,
        &[],
    ))
    .unwrap();
    h.delivered();
    h.send(answer(BOB, SECONDWITCH, &id)).unwrap();
    assert_eq!(
        relayed(&h),
        [(
            CAROL.to_owned(),
            THIRDWITCH.to_owned(),
            relayed_answer(CAROL, THIRDWITCH, "c1")
        )]
    );
}

#[test]
fn reply_and_expiry_race_yields_exactly_one_answer() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, THIRDWITCH, "first")).unwrap();
    let (_, id) = forwarded(&h);
    h.outbound.sender.advance(TIMEOUT);
    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert_eq!(relayed(&h).len(), 1, "the reply claimed the request");
    assert!(h.sends().is_empty(), "so it does not also expire");

    h.send(version(ALICE, THIRDWITCH, "second")).unwrap();
    let (_, id) = forwarded(&h);
    h.outbound.sender.advance(TIMEOUT);
    let sent = h.sends();
    assert_eq!(
        errors_to(&sent, ALICE, THIRDWITCH, "second"),
        expected("wait", "remote-server-timeout")
    );
    h.send(answer(BOB, FIRSTWITCH, &id)).unwrap();
    assert!(relayed(&h).is_empty(), "the expiry claimed the request");
}

#[test]
fn forwarded_and_relayed_stanzas_never_carry_the_other_partys_real_jid() {
    let h = Harness::new(None);
    room_with_bob(&h);
    h.send(version(ALICE, THIRDWITCH, "v1")).unwrap();
    let (out, id) = forwarded(&h);
    assert!(!out.xml.contains("alice@"), "{}", out.xml);
    h.send(failure(BOB, FIRSTWITCH, &id, BOB)).unwrap();
    let answers = relayed(&h);
    assert_eq!(answers.len(), 1);
    assert!(!answers[0].2.contains("bob@"), "{}", answers[0].2);
}
