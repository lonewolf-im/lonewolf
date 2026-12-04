// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_xmpp::parser::{
    INGRESS_NAMESPACE_BINDINGS, MAX_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS,
};
use lonewolf_xmpp::stanza::{MessageType, StanzaNamespace, StanzaType};

use super::*;
use crate::muc::Limits;
use crate::muc::room::{
    Command, CommandKind, InfoTarget, OwnerRequest, Room, VisitNumbers, Visitors,
};
use crate::muc::tests::support::{Out, crowded, drain, el, stanza, stanza_scoped};
use crate::service::tests::RecordingFanOut;
use crate::tests::declarations;

type G = lonewolf_util::arena::GlobalChunkAllocator;

const ALICE: &str = "alice@localhost/desk";
const ALICE_PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/phone";
const CAROL: &str = "carol@localhost/tablet";
const ROOM: &str = "room@conference.localhost";
const RETAINED: &str = "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\"><show xmlns=\"jabber:client\">away</show></retained>";

struct Rig {
    room: Room,
    fan_out: Arc<RecordingFanOut>,
    limits: Limits,
    jid: Arc<str>,
}

impl Rig {
    fn new() -> Self {
        Self {
            room: Room::new(
                2,
                Arc::new(VisitNumbers::default()),
                Arc::new(Visitors::new(usize::MAX, usize::MAX)),
            ),
            fan_out: Arc::new(RecordingFanOut::new(2, 1_000)),
            limits: Limits {
                max_rooms: 16.try_into().unwrap(),
                max_occupants_per_room: 16.try_into().unwrap(),
                max_message_bytes: 8_192.try_into().unwrap(),
            },
            jid: ROOM.into(),
        }
    }

    fn run(&mut self, lane: u16, request: Option<Request>, kind: CommandKind<G>) -> Vec<Out> {
        let origin = LaneId::new(lane);
        let command = Command {
            origin,
            reply: self.fan_out.reserve(&[(origin, 1)]).unwrap(),
            request,
            kind,
            charge: None,
        };
        let outcome = self
            .room
            .apply(command, self.fan_out.as_ref(), &self.limits);
        let fan_out: Arc<dyn FanOut<G>> = Arc::clone(&self.fan_out) as Arc<dyn FanOut<G>>;
        let mut sources = Vec::new();
        Renderer.sources(&self.jid, &fan_out, outcome.output, &mut sources);
        let out = drain(sources);
        drop(outcome.hold);
        out
    }

    fn run_stanzas(
        &mut self,
        lane: u16,
        request: Option<Request>,
        kind: CommandKind<G>,
    ) -> Vec<RoutedStanza<G>> {
        let origin = LaneId::new(lane);
        let command = Command {
            origin,
            reply: self.fan_out.reserve(&[(origin, 1)]).unwrap(),
            request,
            kind,
            charge: None,
        };
        let outcome = self
            .room
            .apply(command, self.fan_out.as_ref(), &self.limits);
        let fan_out: Arc<dyn FanOut<G>> = Arc::clone(&self.fan_out) as Arc<dyn FanOut<G>>;
        let mut sources = Vec::new();
        Renderer.sources(&self.jid, &fan_out, outcome.output, &mut sources);
        let mut stanzas = Vec::new();
        for Sourced { mut source, .. } in sources {
            while let Some(item) = source.next() {
                stanzas.push(item.unwrap().stanza);
            }
        }
        drop(outcome.hold);
        stanzas
    }

    fn join_with(&mut self, lane: u16, real: &str, nick: &str, presence: &str) -> Vec<Out> {
        let request = request(real, Some(nick), RequestKind::Presence { echo_muc: true });
        self.run(
            lane,
            Some(request),
            CommandKind::Join {
                real: real.into(),
                nick: nick.into(),
                presence: presence.into(),
                remote: false,
            },
        )
    }

    fn join(&mut self, lane: u16, real: &str, nick: &str) -> Vec<Out> {
        self.join_with(lane, real, nick, "")
    }

    fn owner(&mut self, real: &str, request: OwnerRequest) -> Vec<Out> {
        let kind = CommandKind::Owner {
            real: real.into(),
            request,
        };
        self.run(0, Some(self::request(real, None, RequestKind::Iq)), kind)
    }

    fn unlock(&mut self, real: &str) -> Vec<Out> {
        self.owner(real, OwnerRequest::SubmitEmpty)
    }

    fn leave(&mut self, real: &str, status: Option<&str>) -> Vec<Out> {
        let kind = CommandKind::Leave {
            real: real.into(),
            status: status.map(Into::into),
        };
        self.run(
            0,
            Some(request(
                real,
                None,
                RequestKind::Presence { echo_muc: false },
            )),
            kind,
        )
    }
}

fn request(real: &str, nick: Option<&str>, kind: RequestKind) -> Request {
    Request {
        id: Some("id1".into()),
        kind,
        nick: nick.map(Into::into),
        real: real.into(),
        lang: None,
    }
}

fn to<'a>(out: &'a [Out], jid: &str) -> Vec<&'a str> {
    out.iter()
        .filter(|out| out.to == jid)
        .map(|out| out.xml.as_str())
        .collect()
}

fn presence(from: &str, to: &str, kind: &str, item: &str, extra: &str) -> String {
    format!(
        "<presence xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\"{kind}><x xmlns=\"http://jabber.org/protocol/muc#user\">{item}{extra}</x></presence>"
    )
}

fn item(affiliation: &str, role: &str, jid: Option<&str>) -> String {
    match jid {
        Some(jid) => format!("<item affiliation=\"{affiliation}\" role=\"{role}\" jid=\"{jid}\"/>"),
        None => format!("<item affiliation=\"{affiliation}\" role=\"{role}\"/>"),
    }
}

fn subject(to: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><subject/></message>"
    )
}

fn occupant(nick: &str) -> String {
    format!("{ROOM}/{nick}")
}

#[test]
fn render_includes_jid_only_for_moderators() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join(0, BOB, "bob");

    assert_eq!(
        to(&out, BOB),
        [
            presence(
                &occupant("alice"),
                BOB,
                "",
                &item("owner", "moderator", None),
                ""
            ),
            presence(
                &occupant("bob"),
                BOB,
                "",
                &item("none", "participant", None),
                "<status code=\"110\"/>"
            ),
            subject(BOB),
        ]
    );
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("bob"),
            ALICE,
            "",
            &item("none", "participant", Some(BOB)),
            ""
        )]
    );

    let out = rig.join(0, CAROL, "carol");
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("carol"),
            ALICE,
            "",
            &item("none", "participant", Some(CAROL)),
            ""
        )]
    );
    assert_eq!(
        to(&out, BOB),
        [presence(
            &occupant("carol"),
            BOB,
            "",
            &item("none", "participant", None),
            ""
        )]
    );
    assert!(
        to(&out, CAROL).iter().all(|xml| !xml.contains("jid=")),
        "a participant never sees a real JID, including in its own presence"
    );
}

#[test]
fn self_presence_carries_110_and_201_only_for_the_creator() {
    let mut rig = Rig::new();
    let created = rig.join(0, ALICE, "alice");
    assert_eq!(
        to(&created, ALICE)[0],
        presence(
            &occupant("alice"),
            ALICE,
            "",
            &item("owner", "moderator", Some(ALICE)),
            "<status code=\"110\"/><status code=\"201\"/>"
        )
    );

    rig.unlock(ALICE);
    let joined = rig.join(0, ALICE_PHONE, "phone");
    assert_eq!(
        to(&joined, ALICE_PHONE)[1],
        presence(
            &occupant("phone"),
            ALICE_PHONE,
            "",
            &item("owner", "moderator", Some(ALICE_PHONE)),
            "<status code=\"110\"/>"
        ),
        "a second visit of the owner is not a creation"
    );

    let resynced = rig.join(0, ALICE_PHONE, "phone");
    assert!(
        resynced.iter().all(|out| !out.xml.contains("code=\"201\"")),
        "a resync never reports a creation"
    );
}

#[test]
fn unavailable_keeps_item_with_role_none_and_status_text() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, BOB, "bob");
    rig.join(0, CAROL, "carol");

    let out = rig.leave(BOB, Some("Exit, pursued by a bear."));
    let status = "<status>Exit, pursued by a bear.</status>";
    let unavailable = |to: &str, jid: Option<&str>, extra: &str| {
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{to}\" type=\"unavailable\">{status}<x xmlns=\"http://jabber.org/protocol/muc#user\">{}{extra}</x></presence>",
            occupant("bob"),
            item("none", "none", jid),
        )
    };
    assert_eq!(
        to(&out, BOB),
        [unavailable(BOB, None, "<status code=\"110\"/>")]
    );
    assert_eq!(to(&out, ALICE), [unavailable(ALICE, Some(BOB), "")]);
    assert_eq!(to(&out, CAROL), [unavailable(CAROL, None, "")]);

    let out = rig.leave(ALICE, None);
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("alice"),
            ALICE,
            " type=\"unavailable\"",
            &item("owner", "none", Some(ALICE)),
            "<status code=\"110\"/>"
        )]
    );
}

#[test]
fn retained_children_are_rendered_before_the_item() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join_with(0, BOB, "bob", RETAINED);

    let expected = |to: &str, jid: Option<&str>, extra: &str| {
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{to}\"><show xmlns=\"jabber:client\">away</show><x xmlns=\"http://jabber.org/protocol/muc#user\">{}{extra}</x></presence>",
            occupant("bob"),
            item("none", "participant", jid),
        )
    };
    assert_eq!(to(&out, ALICE), [expected(ALICE, Some(BOB), "")]);
    assert_eq!(
        to(&out, BOB)[1],
        expected(BOB, None, "<status code=\"110\"/>")
    );
}

#[test]
fn cancel_sends_each_visit_only_its_own_destroy_presence() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.join(1, ALICE_PHONE, "phone");

    let out = rig.owner(ALICE, OwnerRequest::Cancel);
    let destroy = |nick: &str, real: &str| {
        presence(
            &occupant(nick),
            real,
            " type=\"unavailable\"",
            &item("none", "none", Some(real)),
            "",
        )
        .replace("</x>", "<destroy/><status code=\"110\"/></x>")
    };
    assert_eq!(to(&out, ALICE)[0], destroy("alice", ALICE));
    assert_eq!(to(&out, ALICE_PHONE), [destroy("phone", ALICE_PHONE)]);
    assert_eq!(
        to(&out, ALICE).len(),
        2,
        "the sender gets its presence, then the result"
    );
    assert_eq!(
        to(&out, ALICE)[1],
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
        )
    );
    assert!(rig.room.is_vacant());
}

#[test]
fn owner_leaving_a_locked_room_gets_the_destroy_presence() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");

    let out = rig.leave(ALICE, Some("goodbye"));
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("alice"),
            ALICE,
            " type=\"unavailable\"",
            &item("none", "none", Some(ALICE)),
            "",
        )
        .replace("</x>", "<destroy/><status code=\"110\"/></x>")],
        "the destroy form carries no status text and no other children"
    );
    assert_eq!(out.len(), 1);
}

#[test]
fn joiner_source_is_declared_single_recipient_and_broadcasts_are_not() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);

    let joined = rig.join(0, BOB, "bob");
    let flags = |out: &[Out], to: &str| {
        out.iter()
            .filter(|out| out.to == to)
            .map(|out| out.declared)
            .collect::<Vec<_>>()
    };
    assert_eq!(flags(&joined, BOB), [true, true, true]);
    assert_eq!(flags(&joined, ALICE), [false]);

    let resynced = rig.join(0, BOB, "bob");
    assert_eq!(flags(&resynced, BOB), [true, true, true]);

    let left = rig.leave(BOB, None);
    assert!(left.iter().all(|out| !out.declared));

    let replied = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Iq)),
        CommandKind::Info {
            real: ALICE.into(),
            target: InfoTarget::Room,
        },
    );
    assert_eq!(flags(&replied, ALICE), [true], "a reply has one recipient");
}

#[test]
fn groupchat_broadcasts_are_best_effort_and_presence_is_not() {
    let mut rig = Rig::new();
    let created = rig.join(0, ALICE, "alice");
    assert!(created.iter().all(|out| !out.best_effort));
    rig.unlock(ALICE);

    let joined = rig.join(0, BOB, "bob");
    assert_eq!(joined.len(), 4);
    assert!(
        joined.iter().all(|out| !out.best_effort),
        "welcome and join presence are required"
    );

    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text("Harpier cries")],
    );
    let said = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
    );
    assert_eq!(said.len(), 2);
    assert!(said.iter().all(|out| out.best_effort && !out.declared));

    let replied = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Iq)),
        CommandKind::Info {
            real: ALICE.into(),
            target: InfoTarget::Room,
        },
    );
    assert_eq!(replied.len(), 1);
    assert!(!replied[0].best_effort);

    let left = rig.leave(BOB, None);
    assert!(!left.is_empty());
    assert!(left.iter().all(|out| !out.best_effort));
}

#[test]
fn joiner_source_comes_first_on_its_lane() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join(0, BOB, "bob");

    let order: Vec<(&str, bool)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.declared))
        .collect();
    assert_eq!(
        order,
        [(BOB, true), (BOB, true), (BOB, true), (ALICE, false)]
    );
    assert_eq!(out[0].weight, Some(3));
    assert_eq!(out[3].weight, Some(1));
}

#[test]
fn stanzas_are_tagged_with_the_recipients_visit_number() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let joined = rig.join(0, BOB, "bob");
    let bob_visit = joined[0].recipient;
    assert!(joined[..3].iter().all(|out| out.recipient == bob_visit));
    let alice_visit = joined[3].recipient;
    assert_ne!(alice_visit, bob_visit);

    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text("Harpier cries")],
    );
    let out = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
    );
    let recipients: Vec<(&str, u64)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.recipient))
        .collect();
    assert_eq!(recipients, [(ALICE, alice_visit), (BOB, bob_visit)]);
    assert_eq!(
        out[0].xml,
        format!(
            "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{ALICE}\" id=\"m1\" type=\"groupchat\"><body>Harpier cries</body></message>",
            occupant("alice")
        )
    );
}

#[test]
fn reply_echoes_the_request_id_kind_and_addresses() {
    let mut rig = Rig::new();
    let alice_visit = rig.join(0, ALICE, "alice")[0].recipient;
    rig.unlock(ALICE);

    let conflict = rig.join(0, BOB, "alice");
    assert_eq!(conflict.len(), 1, "{conflict:?}");
    assert_eq!(
        conflict[0].xml,
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{BOB}\" id=\"id1\" type=\"error\"><x xmlns=\"http://jabber.org/protocol/muc\"/><error type=\"cancel\"><conflict xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request conflicts with the current state. Choose another value or refresh the state.</text></error></presence>",
            occupant("alice")
        )
    );
    assert_eq!(conflict[0].recipient, NO_VISIT);
    assert!(
        !conflict[0].declared,
        "replies without a visit share one recipient number"
    );

    let occupant_iq = rig.run(
        0,
        Some(request(ALICE, Some("alice"), RequestKind::Iq)),
        CommandKind::Info {
            real: ALICE.into(),
            target: InfoTarget::Occupant,
        },
    );
    assert_eq!(occupant_iq[0].from, occupant("alice"));
    assert_eq!(occupant_iq[0].to, ALICE);
    assert!(
        occupant_iq[0].xml.starts_with("<iq ")
            && occupant_iq[0].xml.contains("id=\"id1\" type=\"error\""),
        "{}",
        occupant_iq[0].xml
    );
    assert_eq!(occupant_iq[0].recipient, alice_visit);
    assert!(occupant_iq[0].declared);

    let message = rig.run(
        0,
        Some(request(BOB, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: BOB.into(),
            message: stanza(
                StanzaType::Message(MessageType::Groupchat),
                BOB,
                ROOM,
                None,
                &[el("body", "jabber:client").text("x")],
            ),
        },
    );
    assert_eq!(message[0].from, ROOM);
    assert_eq!(message[0].to, BOB);
    assert!(
        message[0].xml.starts_with("<message ")
            && message[0].xml.contains("id=\"id1\" type=\"error\""),
        "{}",
        message[0].xml
    );
    assert_eq!(message[0].recipient, NO_VISIT);
}

#[test]
fn rendered_stanzas_never_carry_a_real_jid_to_a_participant() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, BOB, "bob");

    let mut seen: Vec<Out> = Vec::new();
    seen.extend(rig.join_with(1, CAROL, "carol", RETAINED));
    seen.extend(rig.join(1, CAROL, "carol"));
    seen.extend(rig.run(
        0,
        Some(request(BOB, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: BOB.into(),
            message: stanza(
                StanzaType::Message(MessageType::Groupchat),
                BOB,
                ROOM,
                Some("m1"),
                &[el("body", "jabber:client").text("Harpier cries")],
            ),
        },
    ));
    seen.extend(rig.run(
        0,
        Some(request(
            BOB,
            Some("bob"),
            RequestKind::Presence { echo_muc: false },
        )),
        CommandKind::Presence {
            real: CAROL.into(),
            nick: "bob".into(),
        },
    ));
    seen.extend(rig.run(
        0,
        Some(request(BOB, None, RequestKind::Iq)),
        CommandKind::Info {
            real: BOB.into(),
            target: InfoTarget::Room,
        },
    ));
    seen.extend(rig.leave(CAROL, Some("brb")));
    seen.extend(rig.leave(BOB, None));

    let participants = [BOB, CAROL];
    let to_participants: Vec<&Out> = seen
        .iter()
        .filter(|out| participants.contains(&out.to.as_str()))
        .collect();
    assert!(to_participants.len() >= 8, "{}", to_participants.len());
    for out in to_participants {
        assert!(!out.xml.contains("jid="), "{}", out.xml);
        let others = [ALICE, ALICE_PHONE, BOB, CAROL]
            .into_iter()
            .filter(|jid| *jid != out.to);
        for other in others {
            assert!(!out.xml.contains(other), "{} leaks {other}", out.xml);
        }
    }
}

#[test]
fn cancel_and_departure_events_never_carry_a_real_jid_to_a_participant() {
    let fan_out = Arc::new(RecordingFanOut::new(1, 100));
    let dynamic: Arc<dyn FanOut<G>> = Arc::clone(&fan_out) as Arc<dyn FanOut<G>>;
    let member = |nick: &str, real: &str| Member {
        nick: nick.into(),
        real: real.into(),
        affiliation: None,
        role: Role::Participant,
        presence: "".into(),
    };
    let bob = member("bob", BOB);
    let carol = member("carol", CAROL);
    let targets = |rows: &[(&str, u64)]| -> Targets {
        let list = rows
            .iter()
            .map(|(real, visit)| Target {
                real: (*real).into(),
                visit: *visit,
                sees_jids: false,
            })
            .collect();
        Box::new([Arc::new(list)])
    };
    let occupant_of = |member: &Member, visit| Occupant {
        member: member.clone(),
        visit,
        lane: LaneId::new(0),
    };
    let events = [
        Event::Cancelled {
            members: Arc::new(vec![bob.clone(), carol.clone()]),
            targets: targets(&[(BOB, 1), (CAROL, 2)]),
        },
        Event::Departed {
            leaver: occupant_of(&bob, 1),
            status: Some("brb".into()),
            notify_leaver: true,
            destroyed: true,
            targets: targets(&[(CAROL, 2)]),
        },
        Event::Departed {
            leaver: occupant_of(&bob, 1),
            status: None,
            notify_leaver: true,
            destroyed: false,
            targets: targets(&[(CAROL, 2)]),
        },
        Event::Resynced {
            joiner: occupant_of(&carol, 2),
            members: Arc::new(vec![bob.clone(), carol.clone()]),
        },
        Event::Joined {
            joiner: occupant_of(&carol, 2),
            created: false,
            members: Arc::new(vec![bob.clone()]),
            targets: targets(&[(BOB, 1)]),
        },
    ];
    for event in events {
        let mut sources = Vec::new();
        Renderer.sources(
            &ROOM.into(),
            &dynamic,
            Output {
                origin: LaneId::new(0),
                reply: None,
                request: None,
                visit: None,
                event: Some(event),
            },
            &mut sources,
        );
        let out = drain(sources);
        assert!(!out.is_empty());
        for out in out {
            assert!(!out.xml.contains("jid="), "{}", out.xml);
        }
    }
}

#[test]
fn owner_replies_are_results_from_the_room() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    let get = rig.owner(ALICE, OwnerRequest::Get);
    assert_eq!(
        get[0].xml,
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"><query xmlns=\"http://jabber.org/protocol/muc#owner\"/></iq>"
        )
    );
}

#[test]
fn reflection_strips_room_impersonating_children() {
    let stamp = |name: &'static str, namespace: &'static str, attribute: &'static str, by: &str| {
        el(name, namespace)
            .attr(attribute, by)
            .attr("stamp", "2002-09-10T23:08:25Z")
    };
    let delay = |by: &str| stamp("delay", "urn:xmpp:delay", "from", by);
    let legacy = |by: &str| stamp("x", "jabber:x:delay", "from", by);
    let stanza_id = |by: &str| stamp("stanza-id", "urn:xmpp:sid:0", "by", by);
    let own = [
        delay("other.example"),
        legacy("other.example"),
        stanza_id("other.example"),
        legacy(""),
        stanza_id(""),
        el("delay", "urn:xmpp:delay").attr("stamp", "x"),
        el("active", "http://jabber.org/protocol/chatstates"),
    ];
    let claims = [
        delay(ROOM),
        delay("conference.localhost"),
        delay("conference.localhost/service"),
        delay("ROOM@conference.localhost"),
        delay("room@Conference.Localhost"),
        delay("conference.localhost."),
        delay("Conference.LOCALHOST/x"),
        delay(&format!("{ROOM}/firstwitch")),
        legacy(ROOM),
        legacy("CONFERENCE.localhost"),
        stanza_id(ROOM),
        stanza_id("room@conference.LOCALHOST/resource"),
        stanza_id("conference.localhost."),
        delay("not a jid@@"),
        legacy("room@conference.localhost@"),
        stanza_id("@@"),
        el("x", "http://jabber.org/protocol/muc#user")
            .child(el("status", "http://jabber.org/protocol/muc#user").attr("code", "110")),
    ];
    let mut children = vec![el("body", "jabber:client").text("Harpier cries")];
    children.extend(claims);
    children.extend(own);
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, BOB, "bob");
    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &children,
    );
    let out = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
    );
    assert_eq!(out.len(), 2);
    let stamp = "stamp=\"2002-09-10T23:08:25Z\"";
    for out in out {
        assert_eq!(
            out.xml,
            format!(
                "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{}\" id=\"m1\" type=\"groupchat\"><body>Harpier cries</body><delay xmlns=\"urn:xmpp:delay\" from=\"other.example\" {stamp}/><x xmlns=\"jabber:x:delay\" from=\"other.example\" {stamp}/><stanza-id xmlns=\"urn:xmpp:sid:0\" by=\"other.example\" {stamp}/><x xmlns=\"jabber:x:delay\" from=\"\" {stamp}/><stanza-id xmlns=\"urn:xmpp:sid:0\" by=\"\" {stamp}/><delay xmlns=\"urn:xmpp:delay\" stamp=\"x\"/><active xmlns=\"http://jabber.org/protocol/chatstates\"/></message>",
                occupant("alice"),
                out.to
            )
        );
    }
}

#[test]
fn retained_and_leave_languages_are_kept() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let retained = RETAINED.replace("xml:lang=\"\"", "xml:lang=\"fr\"");
    let out = rig.join_with(0, BOB, "bob", &retained);
    assert!(
        to(&out, ALICE)[0].starts_with(&format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{ALICE}\" xml:lang=\"fr\"><show",
            occupant("bob")
        )),
        "{}",
        to(&out, ALICE)[0]
    );
    assert!(to(&out, BOB)[1].contains("xml:lang=\"fr\""));
    assert!(
        !to(&out, BOB)[0].contains("xml:lang"),
        "a member without retained children has no language"
    );

    let mut with_lang = request(BOB, None, RequestKind::Presence { echo_muc: false });
    with_lang.lang = Some("fr".into());
    let out = rig.run(
        0,
        Some(with_lang),
        CommandKind::Leave {
            real: BOB.into(),
            status: Some("Au revoir".into()),
        },
    );
    for out in &out {
        assert!(
            out.xml
                .contains("xml:lang=\"fr\"><status>Au revoir</status>"),
            "{}",
            out.xml
        );
    }
    assert_eq!(out.len(), 2);
}

#[test]
fn skipping_claimed_children_is_linear() {
    let claims = [0, 3, 4, 99_999];
    let mut skip = Skip::new(&claims);
    let kept: Vec<usize> = (0..100_000).filter(|_| skip.keeps_next()).collect();
    assert_eq!(kept.len(), 100_000 - claims.len());
    assert!(kept.iter().all(|position| !claims.contains(position)));
    assert!(skip.claims.is_empty(), "every claim was consumed once");
}

#[test]
fn a_message_with_tens_of_thousands_of_children_reflects_correctly_to_every_recipient() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    for (lane, real, nick) in [
        (1, BOB, "bob"),
        (0, CAROL, "carol"),
        (1, ALICE_PHONE, "phone"),
    ] {
        rig.join(lane, real, nick);
    }
    let mut children = vec![el("body", "jabber:client").text("Harpier cries")];
    for position in 0..40_000 {
        children.push(el("x", "http://jabber.org/protocol/muc#user"));
        if position % 10_000 == 0 {
            children.push(el("delay", "urn:xmpp:delay").attr("from", ROOM));
        }
    }
    children.push(el("active", "http://jabber.org/protocol/chatstates"));
    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &children,
    );
    let out = rig.run(
        0,
        Some(request(ALICE, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
    );
    assert_eq!(out.len(), 4);
    for out in out {
        assert_eq!(
            out.xml,
            format!(
                "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{}\" id=\"m1\" type=\"groupchat\"><body>Harpier cries</body><active xmlns=\"http://jabber.org/protocol/chatstates\"/></message>",
                occupant("alice"),
                out.to
            )
        );
    }
}

#[test]
fn claims_are_stripped_from_a_server_namespace_message_too() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, BOB, "bob");
    let remote = "heath@remote.example/laptop";
    rig.join(0, remote, "heath");
    let message = stanza_scoped(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Server,
        remote,
        ROOM,
        Some("m1"),
        None,
        &[
            el("body", "jabber:server").text("Harpier cries"),
            el("x", "http://jabber.org/protocol/muc#user"),
            el("delay", "urn:xmpp:delay").attr("from", ROOM),
            el("stanza-id", "urn:xmpp:sid:0").attr("by", "Conference.LOCALHOST"),
            el("delay", "urn:xmpp:delay").attr("from", "other.example"),
            el("active", "http://jabber.org/protocol/chatstates"),
        ],
    );
    let out = rig.run(
        0,
        Some(request(remote, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: remote.into(),
            message,
        },
    );
    assert_eq!(out.len(), 3);
    for out in out {
        assert_eq!(
            out.xml,
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}/heath\" to=\"{}\" id=\"m1\" type=\"groupchat\"><body>Harpier cries</body><delay xmlns=\"urn:xmpp:delay\" from=\"other.example\"/><active xmlns=\"http://jabber.org/protocol/chatstates\"/></message>",
                out.to
            )
        );
    }
}

fn relayed_declarations(stanza: &RoutedStanza<G>) -> usize {
    let extent = stanza
        .resolve()
        .unwrap()
        .written_extent_as(StanzaNamespace::Server, usize::MAX)
        .unwrap();
    extent.declarations + STREAM_HEADER_NAMESPACE_BINDINGS
}

fn reflect_crowded(
    namespace: StanzaNamespace,
    from: &str,
    declarations: usize,
) -> Vec<RoutedStanza<G>> {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, "heath@remote.example/laptop", "heath");
    rig.join(0, BOB, "bob");
    let message = stanza_scoped(
        StanzaType::Message(MessageType::Groupchat),
        namespace,
        from,
        ROOM,
        Some("m1"),
        None,
        &[crowded(declarations)],
    );
    rig.run_stanzas(
        0,
        Some(request(from, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: from.into(),
            message,
        },
    )
}

#[test]
fn a_client_message_at_the_ingress_limit_reflects_within_the_limit_of_the_next_hop() {
    let own = INGRESS_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
    let reflected = reflect_crowded(StanzaNamespace::Client, ALICE, own);
    assert_eq!(reflected.len(), 3);
    for stanza in &reflected {
        assert!(relayed_declarations(stanza) <= MAX_NAMESPACE_BINDINGS);
    }
}

#[test]
fn a_peer_message_at_the_peer_limit_renders_one_copy_per_occupant() {
    let own = MAX_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
    let reflected = reflect_crowded(StanzaNamespace::Server, "heath@remote.example/laptop", own);
    assert_eq!(reflected.len(), 3);
}

#[test]
fn retained_presence_at_the_peer_limit_renders_for_every_occupant() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    let remote = "heath@remote.example/laptop";
    let own = MAX_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
    let retained = format!(
        "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\"><crowd xmlns=\"urn:lonewolf:test:crowd\"{}/></retained>",
        declarations(own)
    );
    let rendered = rig.run_stanzas(
        0,
        Some(request(
            remote,
            Some("heath"),
            RequestKind::Presence { echo_muc: true },
        )),
        CommandKind::Join {
            real: remote.into(),
            nick: "heath".into(),
            presence: retained.as_str().into(),
            remote: true,
        },
    );
    assert_eq!(rendered.len(), 4);
}

#[test]
fn each_rendered_stanza_answers_in_full_for_its_own_arena() {
    let mut rig = Rig::new();
    rig.join(0, ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(0, BOB, "bob");
    rig.join(0, CAROL, "carol");
    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text(&"x".repeat(5000))],
    );
    let reflected = rig.run_stanzas(
        0,
        Some(request(ALICE, None, RequestKind::Message)),
        CommandKind::Groupchat {
            real: ALICE.into(),
            message,
        },
    );
    assert_eq!(reflected.len(), 3);
    for stanza in &reflected {
        assert_eq!(stanza.retained_share(), stanza.reserved_bytes());
    }
}
