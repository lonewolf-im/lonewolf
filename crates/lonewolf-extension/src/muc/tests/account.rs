// SPDX-License-Identifier: Apache-2.0

use futures_executor::block_on;
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::muc::MucRoomWrites;
use lonewolf_xmpp::stanza::IqType;

use super::persistence::{create, listed, persistent_room, submit};
use super::rooms::{
    ALICE, BOB, CAROL, ROOM, THIRDWITCH, change_subject, enter, error_of, iq, leave, occupant,
    room_with_bob,
};
use super::support::{Harness, SERVICE, assert_destroy_notice, el, record, record_owner};
use crate::muc::ADMIN_NAMESPACE;
use crate::muc::room::{OWN_WRITE_INTERVAL, RoomRecord};

const OTHER_SERVICE: &str = "conference.other.localhost";
const UNCONFIGURED: &str = "conference.gone.localhost";
const OWNER: &str = "alice@localhost";
const REMOTE_ALICE: &str = "alice@remote.example/laptop";

#[test]
fn forget_account_deletes_only_the_accounts_records_on_every_configured_domain() {
    let h = Harness::with_hosts(&["localhost", "other.localhost"]);
    let alice = record(OWNER);
    let mut twice = record(OWNER);
    twice.extend_from_slice(&record(OWNER));
    let mut write = h.begin_write();
    block_on(async {
        for index in 0..256 {
            let room = format!("bob{index:03}");
            write
                .put_muc_room(SERVICE, &room, &record("bob@localhost"))
                .await
                .unwrap();
        }
        for (service, room, bytes) in [
            (SERVICE, "alice", &alice[..]),
            (SERVICE, "zz-after-a-full-page", &alice[..]),
            (SERVICE, "heath", &record("alice@remote.example")[..]),
            (SERVICE, "broken", b"\x01\x00"),
            (SERVICE, "twice", &twice[..]),
            (OTHER_SERVICE, "coven", &alice[..]),
            (UNCONFIGURED, "coven", &alice[..]),
        ] {
            write.put_muc_room(service, room, bytes).await.unwrap();
        }
        write.commit().await.unwrap();
    });
    let mut kept = h.stored(SERVICE);
    kept.retain(|(room, _)| room != "alice" && room != "zz-after-a-full-page");
    let unconfigured = h.stored(UNCONFIGURED);

    let mut write = h.begin_write();
    let deliver = h.forget(&mut write, OWNER).unwrap();
    block_on(write.commit()).unwrap();

    assert_eq!(h.stored(SERVICE), kept);
    assert_eq!(kept.len(), 259);
    assert!(h.stored(OTHER_SERVICE).is_empty());
    assert_eq!(h.stored(UNCONFIGURED), unconfigured);
    h.deliver(deliver);
}

#[test]
fn forget_account_sends_nothing_and_changes_no_room() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    enter(&h, BOB, "room", "bob");
    persistent_room(&h, ALICE, "coven");
    leave(&h, ALICE, "coven", "owner");
    let records = h.stored(SERVICE);

    let mut write = h.begin_write();
    let deliver = h.forget(&mut write, OWNER).unwrap();
    assert!(h.sends().is_empty());
    assert!(h.routed().is_empty());
    block_on(write.commit()).unwrap();
    assert!(h.sends().is_empty(), "nothing is sent before the delivery");
    assert_eq!(h.registry().entries(), 2);
    assert!(h.registry().is_dormant("coven"));
    assert_eq!(h.registry().creator_rooms(OWNER), 2);
    assert_eq!(records.len(), 2);
    assert!(h.stored(SERVICE).is_empty());

    h.deliver(deliver);
    let sent = h.sends_until(2);
    assert_eq!(sent.len(), 2, "{sent:?}");
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn record_write_queued_behind_the_deletion_is_refused() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let mut write = h.begin_write();
    change_subject(&h, ALICE, "room");
    h.poll();
    assert!(h.sends().is_empty(), "the store waits for the writer");

    let deliver = h.forget(&mut write, OWNER).unwrap();
    block_on(write.commit()).unwrap();
    let refused = h.sends_until_one_to(ALICE);
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(
        error_of(&refused[0].xml),
        ("cancel".into(), "internal-server-error".into())
    );
    let joined = enter(&h, BOB, "room", "bob");
    let subject = joined
        .iter()
        .find(|out| out.to == BOB && out.xml.contains("<subject"))
        .unwrap();
    assert!(!subject.xml.contains("Fire Burn"), "{subject:?}");

    h.deliver(deliver);
    let notices = h.sends_until(2);
    assert_eq!(notices.len(), 2, "{notices:?}");
    assert!(h.stored(SERVICE).is_empty());
    assert_eq!(h.registry().entries(), 0);
}

#[test]
fn failed_deletion_leaves_rooms_and_records_and_lifts_the_fence() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    persistent_room(&h, ALICE, "coven");
    leave(&h, ALICE, "coven", "owner");
    let records = h.stored(SERVICE);

    let mut write = h.begin_write();
    let deliver = h.forget(&mut write, OWNER).unwrap();
    drop(write);
    drop(deliver);

    assert_eq!(h.stored(SERVICE), records);
    assert_eq!(h.registry().entries(), 2);
    assert!(h.registry().is_dormant("coven"));
    assert_eq!(h.registry().creator_rooms(OWNER), 2);
    change_subject(&h, ALICE, "room");
    let sent = h.sends_until_one_to(ALICE);
    assert!(sent[0].xml.contains("Fire Burn"), "{sent:?}");
    let stored = h.stored(SERVICE);
    let (_, room) = stored.iter().find(|(room, _)| room == "room").unwrap();
    assert!(room.windows(9).any(|window| window == b"Fire Burn"));
}

#[test]
fn pass_destroys_running_and_dormant_rooms_of_the_owner() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    submit(&h, ALICE, "room", &[("muc#roomconfig_publicroom", "1")]);
    enter(&h, BOB, "room", "bob");
    assert!(create(&h, ALICE, "temp"));
    submit(&h, ALICE, "temp", &[]);
    enter(&h, BOB, "temp", "bob");
    persistent_room(&h, ALICE, "coven");
    submit(&h, ALICE, "coven", &[("muc#roomconfig_publicroom", "1")]);
    leave(&h, ALICE, "coven", "owner");
    assert_eq!(h.registry().creator_rooms(OWNER), 3);
    assert!(listed(&h).contains("coven@"));

    h.delete_account(OWNER);

    let mut sent = h.sends_until(4);
    sent.sort_by(|a, b| (&a.from, &a.to).cmp(&(&b.from, &b.to)));
    assert_eq!(sent.len(), 4, "{sent:?}");
    assert_destroy_notice(&sent[0], BOB, &occupant("room", "bob"), None);
    assert_destroy_notice(&sent[1], ALICE, &occupant("room", "owner"), None);
    assert_destroy_notice(&sent[2], BOB, &occupant("temp", "bob"), None);
    assert_destroy_notice(&sent[3], ALICE, &occupant("temp", "owner"), None);
    assert_eq!(h.registry().entries(), 0);
    assert_eq!(h.registry().rooms(), 0);
    assert_eq!(h.registry().creator_rooms(OWNER), 0);
    assert_eq!(h.live_rooms(), 0);
    assert!(h.stored(SERVICE).is_empty());
    assert!(!listed(&h).contains("<item"));

    let created = enter(&h, CAROL, "room", "carol");
    assert!(
        created
            .iter()
            .any(|out| out.xml.contains("<status code=\"201\"/>")),
        "{created:?}"
    );
}

#[test]
fn remote_owner_is_never_affected() {
    let h = Harness::new(None);
    assert!(create(&h, REMOTE_ALICE, "room"));
    submit(&h, REMOTE_ALICE, "room", &[]);

    h.delete_account(OWNER);
    h.delete_account("alice@remote.example");

    assert!(h.sends().is_empty());
    assert_eq!(h.registry().entries(), 1);
    let joined = enter(&h, BOB, "room", "bob");
    assert!(
        joined
            .iter()
            .any(|out| out.to == REMOTE_ALICE && out.from == occupant("room", "bob")),
        "{joined:?}"
    );
}

#[test]
fn a_deleted_admin_in_the_room_is_shown_without_an_affiliation() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let grant = el("query", ADMIN_NAMESPACE).child(
        el("item", ADMIN_NAMESPACE)
            .attr("affiliation", "admin")
            .attr("jid", "bob@localhost")
            .child(el("reason", ADMIN_NAMESPACE).text("Trusted")),
    );
    h.send(iq(IqType::Set, ALICE, ROOM, grant)).unwrap();
    h.delivered();

    h.delete_account("bob@localhost");

    let sent = h.delivered();
    let recipients: Vec<&str> = sent.iter().map(|out| out.to.as_str()).collect();
    assert_eq!(recipients, [ALICE, BOB], "{sent:?}");
    for out in &sent {
        assert_eq!(out.from, THIRDWITCH);
        assert!(
            out.xml.starts_with("<presence ")
                && !out.xml.contains("type=\"unavailable\"")
                && out
                    .xml
                    .contains("affiliation=\"none\" role=\"participant\"")
                && !out.xml.contains("<actor")
                && !out.xml.contains("<reason"),
            "{}",
            out.xml
        );
    }
}

pub(super) fn affiliate(h: &Harness, room: &str, items: &[(&str, &str)]) {
    let query = items
        .iter()
        .fold(el("query", ADMIN_NAMESPACE), |query, (affiliation, jid)| {
            query.child(
                el("item", ADMIN_NAMESPACE)
                    .attr("affiliation", affiliation)
                    .attr("jid", jid),
            )
        });
    h.send(iq(IqType::Set, ALICE, &format!("{room}@{SERVICE}"), query))
        .unwrap();
}

fn stored_jids(h: &Harness, room: &str) -> Vec<String> {
    h.stored_rows(SERVICE, room)
        .into_iter()
        .map(|(jid, _)| jid)
        .collect()
}

#[test]
fn deletion_removes_the_accounts_stored_entries_from_every_stored_room_in_its_own_transaction() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    persistent_room(&h, ALICE, "coven");
    for (room, affiliation) in [("room", "admin"), ("coven", "outcast")] {
        affiliate(
            &h,
            room,
            &[
                (affiliation, "bob@localhost"),
                ("member", "carol@localhost"),
            ],
        );
        assert!(
            h.sends_until_one_to(ALICE)
                .iter()
                .any(|out| out.xml.contains("type=\"result\""))
        );
    }
    leave(&h, ALICE, "coven", "owner");
    assert!(h.registry().is_dormant("coven"));

    let mut write = h.begin_write();
    let deliver = h.forget(&mut write, "bob@localhost").unwrap();
    block_on(write.commit()).unwrap();

    for room in ["room", "coven"] {
        assert_eq!(stored_jids(&h, room), ["carol@localhost"], "{room}");
    }
    h.deliver(deliver);
    assert!(
        h.sends().is_empty(),
        "the running room only repeats the removal"
    );
    assert_eq!(stored_jids(&h, "room"), ["carol@localhost"]);
}

#[test]
fn an_entry_write_queued_behind_the_deletion_of_its_account_is_refused() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let mut write = h.begin_write();
    affiliate(
        &h,
        "room",
        &[("admin", "bob@localhost"), ("member", "carol@localhost")],
    );
    h.poll();
    assert!(h.sends().is_empty(), "the store waits for the writer");

    let deliver = h.forget(&mut write, "bob@localhost").unwrap();
    block_on(write.commit()).unwrap();
    let refused = h.sends_until_one_to(ALICE);
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(
        error_of(&refused[0].xml),
        ("cancel".into(), "internal-server-error".into())
    );
    assert!(stored_jids(&h, "room").is_empty());

    h.deliver(deliver);
    affiliate(&h, "room", &[("member", "carol@localhost")]);
    assert!(
        h.sends_until_one_to(ALICE)[0]
            .xml
            .contains("type=\"result\"")
    );
    assert_eq!(stored_jids(&h, "room"), ["carol@localhost"]);
}

fn raw(tag: u8, value: &str) -> Vec<u8> {
    let mut field = vec![tag];
    field.extend_from_slice(&u16::try_from(value.len()).unwrap().to_be_bytes());
    field.extend_from_slice(value.as_bytes());
    field
}

#[test]
fn deletion_rewrites_the_records_of_rooms_the_account_owns_with_others_in_its_own_transaction() {
    let h = Harness::new(None);
    let bob = "bob@localhost";
    let later = raw(200, "a later field");
    let unreadable = [raw(1, OWNER), raw(1, OWNER)].concat();
    for (room, record) in [
        ("alone", record(OWNER)),
        (
            "co",
            [raw(1, OWNER), raw(1, bob), raw(18, OWNER), later.clone()].concat(),
        ),
        (
            "given",
            [raw(1, bob), raw(18, OWNER), raw(2, "The Coven")].concat(),
        ),
        ("kept", [raw(1, bob), raw(1, OWNER), raw(18, bob)].concat()),
        ("unreadable", unreadable.clone()),
    ] {
        h.store_record(SERVICE, room, &record);
    }
    h.store_rows(
        SERVICE,
        "given",
        &[(OWNER, &[2]), ("carol@localhost", &[2])],
    );

    let mut write = h.begin_write();
    let deliver = h.forget(&mut write, OWNER).unwrap();
    block_on(write.commit()).unwrap();

    let expected: Vec<(String, Vec<u8>)> = [
        ("co", [raw(1, bob), raw(18, bob), later].concat()),
        (
            "given",
            [raw(1, bob), raw(18, bob), raw(2, "The Coven")].concat(),
        ),
        ("kept", [raw(1, bob), raw(18, bob)].concat()),
        ("unreadable", unreadable),
    ]
    .into_iter()
    .map(|(room, record)| (room.to_owned(), record))
    .collect();
    assert_eq!(h.stored(SERVICE), expected);
    assert_eq!(stored_jids(&h, "given"), ["carol@localhost"]);
    h.deliver(deliver);
}

#[test]
fn deleting_a_co_owner_keeps_the_room_under_its_other_owner_across_a_restart() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    affiliate(&h, "room", &[("owner", "bob@localhost")]);
    assert!(
        h.sends_until_one_to(ALICE)
            .iter()
            .any(|out| out.xml.contains("type=\"result\""))
    );

    h.delete_account(OWNER);
    h.poll();

    assert_eq!(h.registry().entries(), 1);
    assert_eq!(h.registry().creator_rooms(OWNER), 0);
    assert_eq!(h.registry().creator_rooms("bob@localhost"), 1);
    let stored = h.stored(SERVICE);
    let record = RoomRecord::decode(&stored[0].1).unwrap();
    assert_eq!(
        (&record.owners[..], &*record.holder),
        (&[record_owner("bob@localhost", None)][..], "bob@localhost")
    );

    let h = h.restarted(None).unwrap();
    assert!(h.registry().is_dormant("room"));
    assert_eq!(h.registry().creator_rooms("bob@localhost"), 1);
    h.delete_account("bob@localhost");
    assert_eq!(h.registry().entries(), 0);
    assert!(h.stored(SERVICE).is_empty());
}

#[test]
fn a_record_write_queued_behind_a_co_owners_deletion_is_refused_and_stored_again_without_it() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    affiliate(&h, "room", &[("owner", "bob@localhost")]);
    h.sends_until_one_to(ALICE);
    let mut write = h.begin_write();
    change_subject(&h, ALICE, "room");
    h.poll();
    assert!(h.sends().is_empty(), "the store waits for the writer");

    let deliver = h.forget(&mut write, "bob@localhost").unwrap();
    block_on(write.commit()).unwrap();
    let refused = h.sends_until_one_to(ALICE);
    assert_eq!(
        error_of(&refused[0].xml),
        ("cancel".into(), "internal-server-error".into())
    );
    h.deliver(deliver);
    h.outbound.sender.advance(OWN_WRITE_INTERVAL);
    change_subject(&h, ALICE, "room");
    let sent = h.sends_until_one_to(ALICE);
    assert!(sent[0].xml.contains("Fire Burn"), "{sent:?}");

    let stored = h.stored(SERVICE);
    let record = RoomRecord::decode(&stored[0].1).unwrap();
    assert_eq!(record.owners, [record_owner("alice@localhost", None)]);
    assert!(record.subject.is_some());
}
