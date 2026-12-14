// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::RedbStorage;
use lonewolf_xmpp::stanza::PresenceType;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;

use super::persistence::{destroy, persistent_room};
use super::rooms::{ALICE, BOB, CLIENT, FIRSTWITCH, groupchat_with, join, presence};
use super::support::{G, Harness, el};
use crate::muc::Muc;
use crate::muc::metrics::RefusalReason;
use crate::muc::room::ROOM_MAILBOX;
use crate::service::ServiceHandler;

const OTHER_SERVICE: &str = "conference.other.localhost";

fn fill_room_queue(h: &Harness) {
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    for _ in 1..ROOM_MAILBOX {
        h.send(presence(
            ALICE,
            FIRSTWITCH,
            "keepalive",
            PresenceType::Available,
            &[],
        ))
        .unwrap();
    }
}

fn scrape(h: &Harness) -> String {
    let collector =
        <Muc<G> as ServiceHandler<G, RedbStorage>>::collector(&h.muc).expect("a collector");
    let mut root = Registry::default();
    root.sub_registry_with_prefix("lonewolf")
        .register_collector(collector);
    let mut output = String::new();
    encode(&mut output, &root).unwrap();
    output
}

#[test]
fn each_command_that_a_full_room_queue_refuses_counts_once() {
    let h = Harness::new(None);
    fill_room_queue(&h);
    let refused = 3;

    for index in 0..refused {
        let message = groupchat_with(ALICE, &format!("full{index}"), &[el("body", CLIENT)]);
        assert!(h.send(message).is_err());
    }

    let metrics = &h.muc.metrics;
    assert_eq!(metrics.refusals(RefusalReason::RoomQueue), refused);
    h.poll();
    h.send(groupchat_with(ALICE, "after", &[el("body", CLIENT)]))
        .unwrap();
    assert_eq!(metrics.refusals(RefusalReason::RoomQueue), refused);
    assert_eq!(metrics.refusals(RefusalReason::RoomLimit), 0);
    assert_eq!(metrics.refusals(RefusalReason::Unavailable), 0);
}

#[test]
fn a_creation_beyond_max_rooms_counts_a_room_limit_refusal() {
    let h = Harness::new(Some("max_rooms = 1"));
    h.send(join(ALICE, FIRSTWITCH)).unwrap();

    h.send(join(BOB, "heath@conference.localhost/thirdwitch"))
        .unwrap();

    let metrics = &h.muc.metrics;
    assert_eq!(metrics.refusals(RefusalReason::RoomLimit), 1);
    assert_eq!(metrics.rooms(), 1);
}

#[test]
fn a_persistent_room_restored_at_startup_counts_until_it_is_destroyed() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "coven");

    let h = h.restarted(None).unwrap();
    assert_eq!((h.muc.metrics.rooms(), h.muc.metrics.occupants()), (1, 0));

    destroy(&h, ALICE, "coven");
    assert_eq!((h.muc.metrics.rooms(), h.muc.metrics.occupants()), (0, 0));
}

#[test]
fn a_room_whose_actor_cannot_start_counts_an_unavailable_refusal() {
    let h = Harness::new(None);
    *h.outbound.detaching.borrow_mut() = false;

    h.send(join(ALICE, FIRSTWITCH)).unwrap();

    let metrics = &h.muc.metrics;
    assert_eq!(metrics.refusals(RefusalReason::Unavailable), 1);
    assert_eq!((metrics.rooms(), metrics.occupants()), (0, 0));
}

#[test]
fn a_command_to_an_absent_room_is_not_a_refusal() {
    let h = Harness::new(None);

    assert!(
        h.send(groupchat_with(ALICE, "absent", &[el("body", CLIENT)]))
            .is_ok()
    );

    let metrics = &h.muc.metrics;
    for reason in [
        RefusalReason::RoomQueue,
        RefusalReason::RoomLimit,
        RefusalReason::Unavailable,
    ] {
        assert_eq!(metrics.refusals(reason), 0, "{reason:?}");
    }
}

#[test]
fn every_conference_domain_adds_to_one_catalog() {
    let h = Harness::with_hosts(&["localhost", "other.localhost"]);
    h.send(join(ALICE, FIRSTWITCH)).unwrap();
    h.send_in(
        OTHER_SERVICE,
        join(BOB, &format!("room@{OTHER_SERVICE}/thirdwitch")),
    )
    .unwrap();
    h.poll();

    let output = scrape(&h);

    for family in [
        "# TYPE lonewolf_muc_rooms gauge",
        "# TYPE lonewolf_muc_occupants gauge",
        "# TYPE lonewolf_muc_joins counter",
    ] {
        assert_eq!(output.matches(family).count(), 1, "{family} in {output}");
    }
    for sample in [
        "lonewolf_muc_rooms 2",
        "lonewolf_muc_occupants 2",
        "lonewolf_muc_joins_total{outcome=\"admitted\"} 2",
    ] {
        assert!(
            output.lines().any(|line| line == sample),
            "{sample} in {output}"
        );
    }
    assert!(!output.contains("localhost"), "{output}");
}
