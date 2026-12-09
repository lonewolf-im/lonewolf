// SPDX-License-Identifier: Apache-2.0

use futures_executor::block_on;
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::muc::MucRoomWrites;
use lonewolf_xmpp::stanza::{MessageType, PresenceType, StanzaType};

use super::persistence::{create, listed, persistent_room, submit};
use super::rooms::{ALICE, BOB, CAROL, CLIENT, error_of, join, presence};
use super::support::{Harness, Out, SERVICE, el, stanza};

const OTHER_SERVICE: &str = "conference.other.localhost";
const UNCONFIGURED: &str = "conference.gone.localhost";
const OWNER: &str = "alice@localhost";
const REMOTE_ALICE: &str = "alice@remote.example/laptop";

/// A record that names `owner` and keeps every setting at its default.
fn record(owner: &str) -> Vec<u8> {
    let mut record = vec![1];
    record.extend_from_slice(&u16::try_from(owner.len()).unwrap().to_be_bytes());
    record.extend_from_slice(owner.as_bytes());
    record
}

fn occupant(room: &str, nick: &str) -> String {
    format!("{room}@{SERVICE}/{nick}")
}

fn leave(h: &Harness, real: &str, room: &str, nick: &str) {
    h.send(presence(
        real,
        &occupant(room, nick),
        "leave",
        PresenceType::Unavailable,
        &[],
    ))
    .unwrap();
    h.delivered();
}

fn enter(h: &Harness, real: &str, room: &str, nick: &str) -> Vec<Out> {
    h.send(join(real, &occupant(room, nick))).unwrap();
    h.delivered()
}

fn change_subject(h: &Harness, real: &str, room: &str) {
    h.send(stanza(
        StanzaType::Message(MessageType::Groupchat),
        real,
        &format!("{room}@{SERVICE}"),
        None,
        &[el("subject", CLIENT).text("Fire Burn")],
    ))
    .unwrap();
}

fn assert_destroy_notice(out: &Out, to: &str, from: &str) {
    assert_eq!((out.to.as_str(), out.from.as_str()), (to, from), "{out:?}");
    for part in [
        "type=\"unavailable\"",
        "affiliation=\"none\"",
        "role=\"none\"",
        "<destroy/>",
        "<status code=\"110\"/>",
    ] {
        assert!(out.xml.contains(part), "{part} missing: {}", out.xml);
    }
    assert!(!out.xml.contains("<reason"), "{}", out.xml);
}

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
    assert_destroy_notice(&sent[0], BOB, &occupant("room", "bob"));
    assert_destroy_notice(&sent[1], ALICE, &occupant("room", "owner"));
    assert_destroy_notice(&sent[2], BOB, &occupant("temp", "bob"));
    assert_destroy_notice(&sent[3], ALICE, &occupant("temp", "owner"));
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
