// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::{IqType, MessageType, PresenceType, StanzaType};

use super::budget::unlock;
use super::rooms::{
    ALICE, BOB, CLIENT, HEATH, OWNER, ROOM, assert_refused, iq, join, open_room, presence, report,
    visit_of,
};
use super::support::{Harness, Out, el, stanza};
use crate::delivery::HandlerError;
use crate::service::{FanOut, LaneId, Undeliverable};

const TWO_PER_DOMAIN: &str = "max_rooms = 2\nmax_occupants_per_room = 16";
const ONE_PER_DOMAIN: &str = "max_rooms = 2\nmax_occupants_per_room = 8";
const CAVE: &str = "cave@conference.localhost";
const WITCH: &str = "witch@remote.example/broom";
const HAG: &str = "hag@remote.example/cauldron";
const HECATE: &str = "hecate@other.example/torch";
const REFUSED: (&str, &str) = ("wait", "resource-constraint");

fn occupant(room: &str, nick: &str) -> String {
    format!("{room}/{nick}")
}

fn open_cave(h: &Harness) {
    h.send(0, join(BOB, &occupant(CAVE, "bob"))).unwrap();
    h.send(0, unlock(BOB, CAVE)).unwrap();
    h.delivered();
}

fn admitted(h: &Harness, result: Result<(), HandlerError>, real: &str) -> Vec<Out> {
    assert!(
        result.is_ok(),
        "{real}: {:?}",
        result.err().map(|error| error.condition().as_str())
    );
    let own: Vec<Out> = h
        .delivered()
        .into_iter()
        .filter(|out| out.to == real)
        .collect();
    assert!(
        own.iter().all(|out| !out.xml.contains("<error")),
        "{real}: {own:?}"
    );
    assert!(
        own.iter().any(|out| out.xml.contains("code=\"110\"")),
        "{real} receives its own presence: {own:?}"
    );
    own
}

fn other_occupants(outs: &[Out]) -> Vec<&str> {
    outs.iter()
        .filter(|out| out.xml.starts_with("<presence") && !out.xml.contains("code=\"110\""))
        .map(|out| out.from.as_str())
        .collect()
}

#[test]
fn an_account_holds_at_most_1024_visits_across_rooms() {
    let h = Harness::new(1, 1_000_000, Some("max_occupants_per_room = 2048"));
    open_room(&h);
    for index in 1..1_023 {
        h.send(
            0,
            join(
                &format!("alice@localhost/r{index}"),
                &occupant(ROOM, &format!("n{index}")),
            ),
        )
        .unwrap();
        h.poll();
        drop(h.outbound.fan_out.take_submissions(LaneId::new(0)));
    }
    open_cave(&h);

    let last = "alice@localhost/r1023";
    let outs = admitted(&h, h.send(0, join(last, &occupant(CAVE, "n1023"))), last);
    let visit = visit_of(&outs, last);
    let over = "alice@localhost/r1024";
    let result = h.send(0, join(over, &occupant(CAVE, "n1024")));
    assert_refused(&h, result, over, REFUSED);

    let carol = "carol@localhost/tablet";
    let outs = admitted(&h, h.send(0, join(carol, &occupant(CAVE, "carol"))), carol);
    assert_eq!(
        visit_of(&outs, carol),
        visit + 1,
        "the refused join took no visit number"
    );
    assert_eq!(
        other_occupants(&outs),
        [occupant(CAVE, "bob"), occupant(CAVE, "n1023")]
    );

    let dave = "dave@localhost/laptop";
    let outs = admitted(&h, h.send(0, join(dave, &occupant(ROOM, "dave"))), dave);
    assert_eq!(
        other_occupants(&outs).len(),
        1_023,
        "the first room keeps every visit"
    );
}

#[test]
fn a_remote_domain_holds_at_most_a_sixteenth_of_the_service_places() {
    let h = Harness::new(1, 10_000, Some(TWO_PER_DOMAIN));
    open_room(&h);
    open_cave(&h);
    admitted(&h, h.send(0, join(HEATH, &occupant(ROOM, "heath"))), HEATH);
    let outs = admitted(&h, h.send(0, join(WITCH, &occupant(CAVE, "witch"))), WITCH);
    let witch = visit_of(&outs, WITCH);

    let result = h.send(0, join(HAG, &occupant(ROOM, "hag")));
    assert_refused(&h, result, HAG, REFUSED);

    let outs = admitted(
        &h,
        h.send(0, join(HECATE, &occupant(ROOM, "hecate"))),
        HECATE,
    );
    assert_eq!(
        visit_of(&outs, HECATE),
        witch + 1,
        "the refused join took no visit number"
    );
    assert_eq!(
        other_occupants(&outs),
        [occupant(ROOM, "firstwitch"), occupant(ROOM, "heath")]
    );
}

#[test]
fn a_remote_domain_may_hold_one_visit_when_its_share_rounds_to_zero() {
    let h = Harness::new(
        1,
        10_000,
        Some("max_rooms = 1\nmax_occupants_per_room = 15"),
    );
    open_room(&h);
    admitted(&h, h.send(0, join(HEATH, &occupant(ROOM, "heath"))), HEATH);
    let result = h.send(0, join(WITCH, &occupant(ROOM, "witch")));
    assert_refused(&h, result, WITCH, REFUSED);
}

#[test]
fn local_accounts_never_count_toward_a_domain_visit_cap() {
    let h = Harness::new(1, 10_000, Some(TWO_PER_DOMAIN));
    open_room(&h);
    for (real, nick) in [
        ("carol@localhost/tablet", "carol"),
        ("dave@localhost/laptop", "dave"),
        ("erin@localhost/phone", "erin"),
    ] {
        admitted(&h, h.send(0, join(real, &occupant(ROOM, nick))), real);
    }
    admitted(&h, h.send(0, join(HEATH, &occupant(ROOM, "heath"))), HEATH);
    admitted(&h, h.send(0, join(WITCH, &occupant(ROOM, "witch"))), WITCH);
    let result = h.send(0, join(HAG, &occupant(ROOM, "hag")));
    assert_refused(&h, result, HAG, REFUSED);
}

#[test]
fn a_server_jid_counts_once_toward_its_domain() {
    let h = Harness::new(1, 10_000, Some(TWO_PER_DOMAIN));
    open_room(&h);
    let server = "remote.example/relay";
    admitted(
        &h,
        h.send(0, join(server, &occupant(ROOM, "relay"))),
        server,
    );
    admitted(&h, h.send(0, join(HEATH, &occupant(ROOM, "heath"))), HEATH);
    let result = h.send(0, join(WITCH, &occupant(ROOM, "witch")));
    assert_refused(&h, result, WITCH, REFUSED);
}

#[derive(Clone, Copy, Debug)]
enum Ending {
    Leave,
    Gone,
    Cancel,
    LastLeave,
}

#[test]
fn a_remote_domain_slot_returns_when_its_visit_ends() {
    for ending in [
        Ending::Leave,
        Ending::Gone,
        Ending::Cancel,
        Ending::LastLeave,
    ] {
        let h = Harness::new(1, 10_000, Some(ONE_PER_DOMAIN));
        open_room(&h);
        let room = match ending {
            Ending::Leave | Ending::Gone => ROOM,
            Ending::Cancel | Ending::LastLeave => CAVE,
        };
        let nick = occupant(room, "heath");
        let outs = admitted(&h, h.send(0, join(HEATH, &nick)), HEATH);
        let visit = visit_of(&outs, HEATH);
        let result = h.send(0, join(WITCH, &occupant(ROOM, "witch")));
        assert_refused(&h, result, WITCH, REFUSED);

        match ending {
            Ending::Leave | Ending::LastLeave => h
                .send(
                    0,
                    presence(HEATH, &nick, "leave", PresenceType::Unavailable, &[]),
                )
                .unwrap(),
            Ending::Gone => report(&h, HEATH, visit, Undeliverable::Gone),
            Ending::Cancel => h
                .send(
                    0,
                    iq(
                        IqType::Set,
                        HEATH,
                        CAVE,
                        el("query", OWNER).child(el("x", "jabber:x:data").attr("type", "cancel")),
                    ),
                )
                .unwrap(),
        }
        h.delivered();

        let result = h.send(0, join(WITCH, &occupant(ROOM, "witch")));
        assert!(result.is_ok(), "{ending:?}");
        let own: Vec<Out> = h
            .delivered()
            .into_iter()
            .filter(|out| out.to == WITCH)
            .collect();
        assert!(
            own.iter().any(|out| out.xml.contains("code=\"110\""))
                && own.iter().all(|out| !out.xml.contains("<error")),
            "{ending:?}: {own:?}"
        );
    }
}

#[test]
fn a_join_refused_for_lane_space_returns_its_visit_cap_slot() {
    let h = Harness::new(1, 20, Some(ONE_PER_DOMAIN));
    open_room(&h);
    let blocker = h.outbound.fan_out.reserve(&[(LaneId::new(0), 16)]).unwrap();
    let result = h.send(0, join(HEATH, &occupant(ROOM, "heath")));
    assert_refused(&h, result, HEATH, REFUSED);
    drop(blocker);

    admitted(&h, h.send(0, join(WITCH, &occupant(ROOM, "witch"))), WITCH);
    let result = h.send(0, join(HAG, &occupant(ROOM, "hag")));
    assert_refused(&h, result, HAG, REFUSED);
}

#[test]
fn a_resync_at_the_visit_cap_is_answered() {
    let h = Harness::new(1, 10_000, Some(ONE_PER_DOMAIN));
    open_room(&h);
    let nick = occupant(ROOM, "heath");
    admitted(&h, h.send(0, join(HEATH, &nick)), HEATH);
    let result = h.send(0, join(WITCH, &occupant(ROOM, "witch")));
    assert_refused(&h, result, WITCH, REFUSED);

    admitted(&h, h.send(0, join(HEATH, &nick)), HEATH);
    h.send(
        0,
        stanza(
            StanzaType::Message(MessageType::Groupchat),
            ALICE,
            ROOM,
            Some("still"),
            &[el("body", CLIENT).text("still here")],
        ),
    )
    .unwrap();
    let reflected: Vec<String> = h.delivered().into_iter().map(|out| out.to).collect();
    assert_eq!(reflected, [ALICE, HEATH]);
}

#[test]
fn a_join_counts_toward_its_remote_domain_and_a_local_join_does_not() {
    let h = Harness::new(1, 10_000, Some(TWO_PER_DOMAIN));
    open_room(&h);
    assert_eq!(h.visits_held("alice@localhost", "localhost"), (1, 0));

    admitted(&h, h.send(0, join(WITCH, &occupant(ROOM, "witch"))), WITCH);
    assert_eq!(
        h.visits_held("witch@remote.example", "remote.example"),
        (1, 1)
    );
    assert_eq!(h.visits_held("alice@localhost", "localhost"), (1, 0));

    h.send(
        0,
        presence(
            WITCH,
            &occupant(ROOM, "witch"),
            "bye",
            PresenceType::Unavailable,
            &[],
        ),
    )
    .unwrap();
    h.send(
        0,
        presence(
            ALICE,
            "room@conference.localhost/firstwitch",
            "bye",
            PresenceType::Unavailable,
            &[],
        ),
    )
    .unwrap();
    h.delivered();
    assert_eq!(
        h.visits_held("witch@remote.example", "remote.example"),
        (0, 0)
    );
    assert_eq!(h.visits_held("alice@localhost", "localhost"), (0, 0));
}
