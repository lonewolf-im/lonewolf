// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, MessageType, StanzaType};

use super::account::affiliate;
use super::rooms::{ALICE, BOB, CAROL, HEATH, OWNER, assert_refused, iq, join};
use super::support::{El, Harness, SERVICE, el, stanza};

const DATA: &str = "jabber:x:data";
const ROOMCONFIG: &str = "http://jabber.org/protocol/muc#roomconfig";
const ITEMS: &str = "http://jabber.org/protocol/disco#items";
const DAVE: &str = "dave@localhost/cave";
const OTHER_SERVICE: &str = "conference.other.localhost";

fn field(var: &str, value: &str) -> El {
    el("field", DATA)
        .attr("var", var)
        .child(el("value", DATA).text(value))
}

pub(super) fn submit(h: &Harness, from: &str, room: &str, fields: &[(&str, &str)]) -> String {
    let form = fields.iter().fold(
        el("x", DATA)
            .attr("type", "submit")
            .child(field("FORM_TYPE", ROOMCONFIG).attr("type", "hidden")),
        |form, (var, value)| form.child(field(var, value)),
    );
    let jid = format!("{room}@{SERVICE}");
    h.send(iq(IqType::Set, from, &jid, el("query", OWNER).child(form)))
        .unwrap();
    let mut answers: Vec<String> = h.routed();
    if !answers.is_empty() {
        return answers.remove(0);
    }
    answers = h
        .sends_until_one_to(from)
        .into_iter()
        .filter(|out| out.to == from && out.xml.starts_with("<iq"))
        .map(|out| out.xml)
        .collect();
    assert_eq!(answers.len(), 1, "{answers:?}");
    answers.remove(0)
}

pub(super) fn create(h: &Harness, real: &str, room: &str) -> bool {
    h.send(join(real, &format!("{room}@{SERVICE}/owner")))
        .unwrap();
    h.delivered()
        .iter()
        .any(|out| out.to == real && out.xml.contains("<status code=\"201\"/>"))
}

pub(super) fn persistent_room(h: &Harness, real: &str, room: &str) {
    assert!(create(h, real, room));
    let answer = submit(h, real, room, &[("muc#roomconfig_persistentroom", "1")]);
    assert!(answer.contains("type=\"result\""), "{answer}");
}

pub(super) fn destroy(h: &Harness, real: &str, room: &str) {
    let jid = format!("{room}@{SERVICE}");
    h.send(iq(
        IqType::Set,
        real,
        &jid,
        el("query", OWNER).child(el("destroy", OWNER)),
    ))
    .unwrap();
    assert!(
        h.sends_until_one_to(real)
            .iter()
            .any(|out| out.to == real && out.xml.contains("type=\"result\""))
    );
}

pub(super) fn listed(h: &Harness) -> String {
    h.send(stanza(
        StanzaType::Iq(IqType::Get),
        BOB,
        SERVICE,
        Some("items1"),
        &[el("query", ITEMS)],
    ))
    .unwrap();
    h.routed().concat()
}

#[test]
fn persistence_is_offered_to_local_owners_and_stored() {
    let h = Harness::new(None);
    assert!(create(&h, ALICE, "room"));
    let refused = submit(
        &h,
        ALICE,
        "room",
        &[("muc#roomconfig_persistentroom", "maybe")],
    );
    assert!(refused.contains("<not-acceptable"), "{refused}");
    assert!(h.stored(SERVICE).is_empty());

    let answer = submit(&h, ALICE, "room", &[("muc#roomconfig_persistentroom", "1")]);
    assert!(answer.contains("type=\"result\""), "{answer}");
    let stored: Vec<String> = h
        .stored(SERVICE)
        .into_iter()
        .map(|(room, _)| room)
        .collect();
    assert_eq!(stored, ["room"]);
}

#[test]
fn remote_owner_cannot_make_a_room_persistent() {
    let h = Harness::new(None);
    assert!(create(&h, HEATH, "room"), "D4: creation stays open");
    let refused = submit(&h, HEATH, "room", &[("muc#roomconfig_persistentroom", "1")]);
    assert_eq!(
        super::rooms::error_of(&refused),
        ("modify".into(), "not-acceptable".into())
    );
    assert!(h.stored(SERVICE).is_empty());
    let result = h.send(join(BOB, &format!("room@{SERVICE}/bob")));
    assert_refused(&h, result, BOB, ("cancel", "item-not-found"));

    let answer = submit(&h, HEATH, "room", &[("muc#roomconfig_persistentroom", "0")]);
    assert!(answer.contains("type=\"result\""), "{answer}");
}

#[test]
fn a_persistent_room_keeps_its_owner_settings_and_subject_across_a_restart() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    submit(
        &h,
        ALICE,
        "room",
        &[
            ("muc#roomconfig_publicroom", "1"),
            ("muc#roomconfig_roomname", "The Coven"),
        ],
    );
    h.outbound
        .sender
        .set_wall(std::time::Duration::from_secs(1_765_000_000));
    h.send(stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        &format!("room@{SERVICE}"),
        None,
        &[el("subject", "jabber:client").text("Fire Burn")],
    ))
    .unwrap();
    h.sends_until_one_to(ALICE);

    let h = h.restarted(None).unwrap();
    assert!(h.registry().is_dormant("room"));
    assert!(listed(&h).contains("name=\"The Coven\""));
    h.send(join(BOB, &format!("room@{SERVICE}/bob"))).unwrap();
    let joined = h.delivered();
    assert!(joined.iter().all(|out| !out.xml.contains("code=\"201\"")));
    let subject = &joined.last().unwrap().xml;
    assert!(
        subject.contains(&format!("from=\"room@{SERVICE}/owner\"")),
        "{subject}"
    );
    assert!(subject.contains("Fire Burn"), "{subject}");
    assert!(
        subject.contains("stamp=\"2025-12-06T05:46:40Z\""),
        "{subject}"
    );

    h.send(join(ALICE, &format!("room@{SERVICE}/owner")))
        .unwrap();
    let joined = h.delivered();
    assert!(
        joined
            .iter()
            .any(|out| out.to == ALICE
                && out.xml.contains("affiliation=\"owner\" role=\"moderator\""))
    );
}

#[test]
fn start_restores_every_stored_room_of_the_domain_and_ignores_others() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    persistent_room(&h, BOB, "coven");
    let record = h.stored(SERVICE).remove(0).1;
    h.store_record(OTHER_SERVICE, "room", &record);
    h.store_record(OTHER_SERVICE, "heath", b"not a record");
    let others = h.stored(OTHER_SERVICE);

    let h = h.restarted(None).unwrap();
    assert!(h.registry().is_dormant("room") && h.registry().is_dormant("coven"));
    assert_eq!((h.registry().entries(), h.registry().rooms()), (2, 2));
    h.start_domain(OTHER_SERVICE).unwrap();
    assert_eq!(h.registry().entries(), 2);
    assert_eq!(
        h.stored(OTHER_SERVICE),
        others,
        "records of other domains stay as they are"
    );
}

#[test]
fn restored_room_slot_is_held_under_the_record_owner() {
    let options = Some("max_rooms = 16");
    let h = Harness::new(options);
    persistent_room(&h, ALICE, "room");
    let h = h.restarted(options).unwrap();
    assert_eq!(h.registry().creator_rooms("alice@localhost"), 1);

    let result = h.send(join(ALICE, &format!("coven@{SERVICE}/owner")));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));
    assert!(create(&h, BOB, "coven"), "another creator keeps its place");

    destroy(&h, ALICE, "room");
    assert_eq!(h.registry().creator_rooms("alice@localhost"), 0);
    assert!(h.stored(SERVICE).iter().all(|(room, _)| room != "room"));
    assert!(create(&h, ALICE, "heath"));
}

#[test]
fn restored_room_slot_stays_with_its_creator_after_the_creator_gave_it_away() {
    let options = Some("max_rooms = 16");
    let h = Harness::new(options);
    persistent_room(&h, ALICE, "room");
    affiliate(
        &h,
        "room",
        &[("owner", "bob@localhost"), ("none", "alice@localhost")],
    );
    h.poll();
    let h = h.restarted(options).unwrap();

    assert_eq!(h.registry().creator_rooms("alice@localhost"), 1);
    assert_eq!(h.registry().creator_rooms("bob@localhost"), 0);
    let result = h.send(join(ALICE, &format!("coven@{SERVICE}/owner")));
    assert_refused(&h, result, ALICE, ("wait", "resource-constraint"));
    assert!(create(&h, BOB, "coven"));
}

#[test]
fn restored_rooms_may_exceed_a_lowered_max_rooms_and_block_new_creations() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "a");
    persistent_room(&h, BOB, "b");
    persistent_room(&h, CAROL, "c");

    let lowered = Some("max_rooms = 2");
    let h = h.restarted(lowered).unwrap();
    assert_eq!(h.registry().rooms(), 3);
    let result = h.send(join(DAVE, &format!("d@{SERVICE}/owner")));
    assert_refused(&h, result, DAVE, ("wait", "resource-constraint"));

    destroy(&h, ALICE, "a");
    let result = h.send(join(DAVE, &format!("d@{SERVICE}/owner")));
    assert_refused(&h, result, DAVE, ("wait", "resource-constraint"));
    destroy(&h, BOB, "b");
    assert!(create(&h, DAVE, "d"));
    assert_eq!(h.stored(SERVICE).len(), 1);
}

#[test]
fn undecodable_record_is_skipped_and_left_untouched() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    h.store_record(SERVICE, "broken", b"\x01\x00");

    let h = h.restarted(None).unwrap();
    assert!(h.registry().is_dormant("room"));
    assert!(!h.registry().is_dormant("broken"));
    assert_eq!(h.registry().rooms(), 1);
    let stored = h.stored(SERVICE);
    assert_eq!(stored[0], ("broken".to_owned(), b"\x01\x00".to_vec()));
}
