// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use lonewolf_xmpp::parser::{
    INGRESS_NAMESPACE_BINDINGS, MAX_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS,
};
use lonewolf_xmpp::stanza::{MessageType, StanzaNamespace, StanzaType};

use super::*;
use crate::muc::invite::Invitation;
use crate::muc::message::history_copy;
use crate::muc::register::{Decision, RegisterRequest};
use crate::muc::room::{
    AffiliationItem, AllowPm, Command, CommandKind, Forward, HistoryCopy, HistoryRequest,
    InfoTarget, InvitationSenders, MaxUsers, OwnerRequest, PagePosition, PageRequest, RoleItem,
    Room, RoomConfig, RoomSecret, Submission, VisitNumbers, Visitors, VoiceRequest,
};
use crate::muc::tests::support::{
    El, RecordingSender, crowded, describe, el, stanza, stanza_scoped,
};
use crate::muc::{Limits, is_about_another, is_not_joined};
use crate::tests::declarations;

use lonewolf_util::arena::ArenaConfig;

type G = lonewolf_util::arena::GlobalChunkAllocator;

const ALICE: &str = "alice@localhost/desk";
const ALICE_PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/phone";
const CAROL: &str = "carol@localhost/tablet";
const ROOM: &str = "room@conference.localhost";
const RETAINED: &str = "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\"><show xmlns=\"jabber:client\">away</show></retained>";
const STORED_SUBJECT: &str = "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\"><subject xmlns=\"jabber:client\">Fire Burn and Cauldron Bubble!</subject></retained>";

#[derive(Debug)]
struct Out {
    declared: bool,
    visit: u64,
    to: String,
    from: String,
    xml: String,
}

fn drain(sources: Vec<Box<dyn Source<G>>>) -> Vec<Out> {
    let mut out = Vec::new();
    for mut source in sources {
        let declared = source.single_recipient();
        while let Some(item) = source.next(&HashSet::new()) {
            let Outgoing {
                stanza,
                recipient,
                visit,
            } = item.unwrap();
            let (to, from, xml) = describe(&stanza);
            assert_eq!(&*recipient, to, "{xml}");
            out.push(Out {
                declared,
                visit,
                to,
                from,
                xml,
            });
        }
    }
    out
}

fn sender() -> Arc<dyn ServiceSender<G>> {
    Arc::new(RecordingSender::default())
}

struct Rig {
    room: Room,
    clock: Arc<RecordingSender>,
    sender: Arc<dyn ServiceSender<G>>,
    limits: Limits,
    senders: InvitationSenders,
    jid: Arc<str>,
}

impl Rig {
    fn new() -> Self {
        let clock = Arc::new(RecordingSender::default());
        Self {
            room: Room::new(
                "room",
                Arc::new(VisitNumbers::default()),
                Arc::new(Visitors::new(usize::MAX, usize::MAX, Arc::default())),
                Arc::default(),
                Arc::default(),
                Arc::default(),
            ),
            sender: Arc::clone(&clock) as Arc<dyn ServiceSender<G>>,
            clock,
            limits: Limits {
                max_history_messages: 20,
                max_rooms: 16.try_into().unwrap(),
                max_occupants_per_room: 16.try_into().unwrap(),
                max_message_bytes: 8_192.try_into().unwrap(),
                max_affiliations_per_room: 1_024.try_into().unwrap(),
            },
            senders: InvitationSenders::default(),
            jid: ROOM.into(),
        }
    }

    fn sources(
        &mut self,
        request: Option<Request>,
        command: Command<G>,
    ) -> Vec<Box<dyn Source<G>>> {
        let command = Command { request, ..command };
        let (wall, now) = (self.sender.wall_now(), self.sender.now());
        let granted = self
            .room
            .take_invitations(&command, &self.limits, &self.senders, now);
        let outcome = self.room.apply(command, &self.limits, granted, wall, now);
        let mut sources = Vec::new();
        Renderer.sources(&self.jid, &self.sender, outcome.output, &mut sources);
        sources
    }

    fn run(&mut self, request: Option<Request>, command: Command<G>) -> Vec<Out> {
        drain(self.sources(request, command))
    }

    fn run_stanzas(
        &mut self,
        request: Option<Request>,
        command: Command<G>,
    ) -> Vec<RoutedStanza<G>> {
        let mut stanzas = Vec::new();
        for mut source in self.sources(request, command) {
            while let Some(item) = source.next(&HashSet::new()) {
                stanzas.push(item.unwrap().stanza);
            }
        }
        stanzas
    }

    fn join_with(&mut self, real: &str, nick: &str, presence: &str) -> Vec<Out> {
        let request = request(real, Some(nick), RequestKind::Presence { echo_muc: true });
        self.run(
            Some(request),
            command(
                real,
                CommandKind::Join {
                    history: HistoryRequest::default(),
                    nick: nick.into(),
                    presence: presence.into(),
                    priority: 0,
                    remote: false,
                    password: None,
                },
            ),
        )
    }

    fn join(&mut self, real: &str, nick: &str) -> Vec<Out> {
        self.join_with(real, nick, "")
    }

    fn join_limited(&mut self, real: &str, nick: &str, history: HistoryRequest) -> Vec<Out> {
        let request = request(real, Some(nick), RequestKind::Presence { echo_muc: true });
        self.run(
            Some(request),
            command(
                real,
                CommandKind::Join {
                    nick: nick.into(),
                    presence: "".into(),
                    priority: 0,
                    remote: false,
                    history,
                    password: None,
                },
            ),
        )
    }

    /// Sends a groupchat with the history copy that the handler makes of it.
    fn say(&mut self, real: &str, id: &str, children: &[El]) -> Vec<Out> {
        let message = stanza(
            StanzaType::Message(MessageType::Groupchat),
            real,
            ROOM,
            Some(id),
            children,
        );
        let history = Some(copy_for_history(&message, id));
        let request = Request {
            id: Some(id.into()),
            ..request(real, None, RequestKind::Message)
        };
        self.run(
            Some(request),
            command(real, CommandKind::Groupchat { message, history }),
        )
    }

    fn owner(&mut self, real: &str, request: OwnerRequest) -> Vec<Out> {
        let command = command(real, CommandKind::Owner(request));
        self.run(Some(self::request(real, None, RequestKind::Iq)), command)
    }

    fn unlock(&mut self, real: &str) -> Vec<Out> {
        self.owner(real, OwnerRequest::Submit(Some(Submission::default())))
    }

    fn update(&mut self, real: &str, nick: &str, presence: &str) -> Vec<Out> {
        let request = request(real, Some(nick), RequestKind::Presence { echo_muc: false });
        self.run(
            Some(request),
            command(
                real,
                CommandKind::Presence {
                    nick: nick.into(),
                    presence: presence.into(),
                    priority: 0,
                    usable: true,
                },
            ),
        )
    }

    fn change_subject(&mut self, real: &str, subject: &str) -> Vec<Out> {
        let command = command(
            real,
            CommandKind::Subject {
                remote: false,
                subject: subject.into(),
                message: stanza(
                    StanzaType::Message(MessageType::Groupchat),
                    real,
                    ROOM,
                    Some("lh2bs617"),
                    &[el("subject", "jabber:client").text("Fire Burn and Cauldron Bubble!")],
                ),
            },
        );
        self.run(Some(request(real, None, RequestKind::Message)), command)
    }

    fn private(&mut self, real: &str, nick: &str, message: RoutedStanza<G>) -> Vec<Out> {
        let command = command(
            real,
            CommandKind::Private {
                nick: nick.into(),
                message,
            },
        );
        self.run(
            Some(request(real, Some(nick), RequestKind::Message)),
            command,
        )
    }

    fn leave(&mut self, real: &str, status: Option<&str>) -> Vec<Out> {
        let command = command(
            real,
            CommandKind::Leave {
                status: status.map(Into::into),
            },
        );
        self.run(
            Some(request(
                real,
                None,
                RequestKind::Presence { echo_muc: false },
            )),
            command,
        )
    }
}

fn command(real: &str, kind: CommandKind<G>) -> Command<G> {
    Command {
        request: None,
        real: real.into(),
        kind,
        charge: None,
    }
}

fn copy_for_history(message: &RoutedStanza<G>, id: &str) -> HistoryCopy {
    let view = message.resolve().unwrap();
    let arena = || Ok(Arena::try_new(ArenaConfig::default())?);
    futures_executor::block_on(history_copy(&view, ROOM, Some(id), arena)).unwrap()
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

fn renamed_item(affiliation: &str, role: &str, jid: Option<&str>, nick: &str) -> String {
    item(affiliation, role, jid).replace("/>", &format!(" nick=\"{nick}\"/>"))
}

fn away(from: &str, to: &str, item: &str, extra: &str) -> String {
    format!(
        "<presence xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\"><show xmlns=\"jabber:client\">away</show><x xmlns=\"http://jabber.org/protocol/muc#user\">{item}{extra}</x></presence>"
    )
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join(BOB, "bob");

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

    let out = rig.join(CAROL, "carol");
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
fn visitor_presence_carries_the_visitor_role() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            moderated: Some(true),
            ..Submission::default()
        })),
    );
    let out = rig.join(BOB, "bob");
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
                &item("none", "visitor", None),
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
            &item("none", "visitor", Some(BOB)),
            ""
        )]
    );

    let out = rig.update(BOB, "bob", RETAINED);
    assert_eq!(
        to(&out, ALICE),
        [away(
            &occupant("bob"),
            ALICE,
            &item("none", "visitor", Some(BOB)),
            ""
        )]
    );
}

fn whois(whois: Whois) -> OwnerRequest {
    OwnerRequest::Submit(Some(Submission {
        whois: Some(whois),
        ..Submission::default()
    }))
}

fn room_with_bob(rig: &mut Rig, setting: Whois) {
    rig.join(ALICE, "alice");
    rig.owner(ALICE, whois(setting));
    rig.join(BOB, "bob");
}

#[test]
fn non_anonymous_room_sends_jid_to_everyone_and_100_to_the_joiner() {
    let mut rig = Rig::new();
    room_with_bob(&mut rig, Whois::Anyone);
    let welcome = [
        presence(
            &occupant("alice"),
            CAROL,
            "",
            &item("owner", "moderator", Some(ALICE)),
            "",
        ),
        presence(
            &occupant("bob"),
            CAROL,
            "",
            &item("none", "participant", Some(BOB)),
            "",
        ),
        presence(
            &occupant("carol"),
            CAROL,
            "",
            &item("none", "participant", Some(CAROL)),
            "<status code=\"100\"/><status code=\"110\"/>",
        ),
        subject(CAROL),
    ];
    let joined = rig.join(CAROL, "carol");
    assert_eq!(to(&joined, CAROL), welcome);
    for other in [ALICE, BOB] {
        assert_eq!(
            to(&joined, other),
            [presence(
                &occupant("carol"),
                other,
                "",
                &item("none", "participant", Some(CAROL)),
                ""
            )]
        );
    }
    assert_eq!(to(&rig.join(CAROL, "carol"), CAROL), welcome, "a resync");

    let renamed = rig.update(CAROL, "hag", "");
    assert_eq!(
        to(&renamed, BOB),
        [
            presence(
                &occupant("carol"),
                BOB,
                " type=\"unavailable\"",
                &renamed_item("none", "participant", Some(CAROL), "hag"),
                "<status code=\"303\"/>"
            ),
            presence(
                &occupant("hag"),
                BOB,
                "",
                &item("none", "participant", Some(CAROL)),
                ""
            ),
        ]
    );
    let left = rig.leave(CAROL, None);
    assert_eq!(
        to(&left, CAROL),
        [presence(
            &occupant("hag"),
            CAROL,
            " id=\"id1\" type=\"unavailable\"",
            &item("none", "none", Some(CAROL)),
            "<status code=\"110\"/>"
        )]
    );
    assert_eq!(
        to(&left, BOB),
        [presence(
            &occupant("hag"),
            BOB,
            " type=\"unavailable\"",
            &item("none", "none", Some(CAROL)),
            ""
        )]
    );
}

#[test]
fn semi_anonymous_room_sends_jid_only_to_moderators() {
    let mut rig = Rig::new();
    room_with_bob(&mut rig, Whois::Anyone);
    rig.owner(ALICE, whois(Whois::Moderators));

    let mut seen = rig.join(CAROL, "carol");
    seen.extend(rig.join(CAROL, "carol"));
    seen.extend(rig.update(CAROL, "carol", RETAINED));
    seen.extend(rig.update(CAROL, "hag", ""));
    seen.extend(rig.leave(CAROL, None));
    seen.extend(rig.update(BOB, "bob", RETAINED));
    let to_participants: Vec<&Out> = seen.iter().filter(|out| out.to != ALICE).collect();
    assert!(to_participants.len() >= 15, "{}", to_participants.len());
    for out in to_participants {
        assert!(!out.xml.contains("jid="), "{}", out.xml);
        assert!(!out.xml.contains("code=\"100\""), "{}", out.xml);
    }
    let to_owner = to(&seen, ALICE);
    assert_eq!(to_owner.len(), 6, "{to_owner:?}");
    for xml in to_owner {
        assert!(
            xml.contains("jid=\"carol@localhost/tablet\"")
                || xml.contains("jid=\"bob@localhost/phone\""),
            "{xml}"
        );
    }
}

#[test]
fn notice_carries_172_and_104_when_both_changed() {
    let mut rig = Rig::new();
    room_with_bob(&mut rig, Whois::Moderators);
    let notice = |to: &str, codes: &[&str]| {
        let statuses: String = codes
            .iter()
            .map(|code| format!("<status code=\"{code}\"/>"))
            .collect();
        format!(
            "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><x xmlns=\"http://jabber.org/protocol/muc#user\">{statuses}</x></message>"
        )
    };
    let result = format!(
        "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
    );
    let submissions = [
        (
            Submission {
                whois: Some(Whois::Anyone),
                changesubject: Some(true),
                ..Submission::default()
            },
            &["172", "104"][..],
        ),
        (
            Submission {
                whois: Some(Whois::Moderators),
                ..Submission::default()
            },
            &["173"][..],
        ),
        (
            Submission {
                whois: Some(Whois::Anyone),
                ..Submission::default()
            },
            &["172"][..],
        ),
        (
            Submission {
                whois: Some(Whois::Moderators),
                allowpm: Some(AllowPm::Nobody),
                ..Submission::default()
            },
            &["173", "104"][..],
        ),
        (
            Submission {
                allowpm: Some(AllowPm::Moderators),
                ..Submission::default()
            },
            &["104"][..],
        ),
    ];
    for (submission, codes) in submissions {
        let out = rig.owner(ALICE, OwnerRequest::Submit(Some(submission)));
        let xml: Vec<&str> = out.iter().map(|out| out.xml.as_str()).collect();
        assert_eq!(
            xml,
            [result.clone(), notice(ALICE, codes), notice(BOB, codes)],
            "{codes:?}"
        );
    }
    let unchanged = rig.owner(ALICE, whois(Whois::Moderators));
    let xml: Vec<&str> = unchanged.iter().map(|out| out.xml.as_str()).collect();
    assert_eq!(xml, [result]);
}

#[test]
fn room_info_features_follow_the_configuration() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let info = |rig: &mut Rig| room_info(rig, ALICE);
    let features = |xml: &str| -> Vec<String> {
        xml.split("<feature var=\"")
            .skip(1)
            .map(|rest| rest[..rest.find('"').unwrap()].to_owned())
            .collect()
    };
    let identity = |xml: &str| -> String {
        let start = xml.find("<identity ").unwrap();
        xml[start..start + xml[start..].find("/>").unwrap() + 2].to_owned()
    };
    let expected = |listing: &str, security: &str, anonymity: &str, moderation: &str| {
        [
            "http://jabber.org/protocol/muc",
            "http://jabber.org/protocol/muc#register",
            "http://jabber.org/protocol/muc#self-ping-optimization",
            "http://jabber.org/protocol/muc#stable_id",
            "http://jabber.org/protocol/rsm",
            "jabber:iq:register",
            listing,
            "muc_temporary",
            security,
            anonymity,
            "muc_open",
            moderation,
        ]
        .map(str::to_owned)
        .to_vec()
    };
    let xml = info(&mut rig);
    assert_eq!(
        features(&xml),
        expected(
            "muc_hidden",
            "muc_unsecured",
            "muc_semianonymous",
            "muc_unmoderated"
        )
    );
    assert_eq!(
        identity(&xml),
        "<identity category=\"conference\" type=\"text\"/>"
    );
    for (submission, listing, security, anonymity, moderation) in [
        (
            Submission {
                public: Some(true),
                ..Submission::default()
            },
            "muc_public",
            "muc_unsecured",
            "muc_semianonymous",
            "muc_unmoderated",
        ),
        (
            Submission {
                password_protected: Some(true),
                secret: RoomSecret::new("cauldronburn"),
                ..Submission::default()
            },
            "muc_public",
            "muc_passwordprotected",
            "muc_semianonymous",
            "muc_unmoderated",
        ),
        (
            Submission {
                whois: Some(Whois::Anyone),
                public: Some(false),
                ..Submission::default()
            },
            "muc_hidden",
            "muc_passwordprotected",
            "muc_nonanonymous",
            "muc_unmoderated",
        ),
        (
            Submission {
                moderated: Some(true),
                ..Submission::default()
            },
            "muc_hidden",
            "muc_passwordprotected",
            "muc_nonanonymous",
            "muc_moderated",
        ),
        (
            Submission {
                moderated: Some(false),
                ..Submission::default()
            },
            "muc_hidden",
            "muc_passwordprotected",
            "muc_nonanonymous",
            "muc_unmoderated",
        ),
    ] {
        rig.owner(ALICE, OwnerRequest::Submit(Some(submission)));
        assert_eq!(
            features(&info(&mut rig)),
            expected(listing, security, anonymity, moderation)
        );
    }
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            name: Some("A \"Dark\" Cave".into()),
            ..Submission::default()
        })),
    );
    assert_eq!(
        identity(&info(&mut rig)),
        "<identity category=\"conference\" type=\"text\" name=\"A &quot;Dark&quot; Cave\"/>"
    );
}

fn room_info(rig: &mut Rig, real: &str) -> String {
    let out = rig.run(
        Some(request(real, None, RequestKind::Iq)),
        command(real, CommandKind::Info(InfoTarget::Room)),
    );
    assert_eq!(out.len(), 1);
    out[0].xml.clone()
}

fn roominfo_form(fields: &str) -> String {
    format!(
        "<x xmlns=\"jabber:x:data\" type=\"result\"><field type=\"hidden\" var=\"FORM_TYPE\"><value>http://jabber.org/protocol/muc#roominfo</value></field>{fields}</x>"
    )
}

#[test]
fn room_info_form_omits_empty_values_and_private_data() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let subjectmod = |value: &str| {
        format!(
            "<field label=\"Subject can be modified\" type=\"boolean\" var=\"muc#roominfo_subjectmod\"><value>{value}</value></field>"
        )
    };
    let xml = room_info(&mut rig, ALICE);
    assert!(
        xml.ends_with(&format!("{}</query></iq>", roominfo_form(&subjectmod("0")))),
        "{xml}"
    );

    rig.join(BOB, "bob");
    rig.change_subject(ALICE, STORED_SUBJECT);
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            name: Some("A Dark Cave".into()),
            description: Some("The place for all good witches!".into()),
            lang: Some("en".into()),
            public: Some(true),
            changesubject: Some(true),
            password_protected: Some(true),
            secret: RoomSecret::new("cauldronburn"),
            whois: Some(Whois::Anyone),
            ..Submission::default()
        })),
    );
    let xml = room_info(&mut rig, BOB);
    let fields = format!(
        "<field label=\"Description\" var=\"muc#roominfo_description\"><value>The place for all good witches!</value></field><field label=\"Language of discussion\" var=\"muc#roominfo_lang\"><value>en</value></field>{}<field label=\"Number of occupants\" var=\"muc#roominfo_occupants\"><value>2</value></field>",
        subjectmod("1")
    );
    assert!(
        xml.ends_with(&format!("{}</query></iq>", roominfo_form(&fields))),
        "{xml}"
    );
    let query = &xml[xml.find("<query").unwrap()..];
    for private in [
        "cauldronburn",
        "Fire Burn",
        "<subject",
        "alice@localhost",
        "bob@localhost",
    ] {
        assert!(!query.contains(private), "{private}: {query}");
    }

    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            description: Some("".into()),
            lang: Some("".into()),
            public: Some(false),
            ..Submission::default()
        })),
    );
    let xml = room_info(&mut rig, BOB);
    assert!(
        xml.ends_with(&format!("{}</query></iq>", roominfo_form(&subjectmod("1")))),
        "a hidden room keeps its occupant count private: {xml}"
    );
}

#[test]
fn room_items_stay_empty() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            public: Some(true),
            whois: Some(Whois::Anyone),
            ..Submission::default()
        })),
    );
    rig.join(BOB, "bob");
    let out = rig.run(
        Some(request(BOB, None, RequestKind::Iq)),
        command(BOB, CommandKind::Info(InfoTarget::RoomItems)),
    );
    let xml: Vec<&str> = out.iter().map(|out| out.xml.as_str()).collect();
    assert_eq!(
        xml,
        [format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{BOB}\" id=\"id1\" type=\"result\"><query xmlns=\"http://jabber.org/protocol/disco#items\"/></iq>"
        )]
    );
}

#[test]
fn destroy_sends_one_unavailable_with_destroy_and_110_then_the_result() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");
    let destroyed = |nick: &str, real: &str, jid: Option<&str>, destroy: &str| {
        presence(
            &occupant(nick),
            real,
            " type=\"unavailable\"",
            &item("none", "none", jid),
            &format!("{destroy}<status code=\"110\"/>"),
        )
    };
    let result = format!(
        "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
    );

    let out = rig.owner(
        ALICE,
        OwnerRequest::Destroy {
            alternate: Some("coven@chat.shakespeare.lit".into()),
            reason: Some("Macbeth doth come & <go>.".into()),
        },
    );
    let destroy = "<destroy jid=\"coven@chat.shakespeare.lit\"><reason>Macbeth doth come &amp; &lt;go&gt;.</reason></destroy>";
    let xml: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    assert_eq!(
        xml,
        [
            (
                ALICE,
                destroyed("alice", ALICE, Some(ALICE), destroy).as_str()
            ),
            (BOB, destroyed("bob", BOB, None, destroy).as_str()),
            (CAROL, destroyed("carol", CAROL, None, destroy).as_str()),
            (ALICE, result.as_str()),
        ],
        "one presence per occupant from its own occupant JID, then the result"
    );
    assert!(rig.room.is_vacant());

    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    for (alternate, reason, destroy) in [
        (
            Some("coven@chat.shakespeare.lit"),
            None,
            "<destroy jid=\"coven@chat.shakespeare.lit\"/>",
        ),
        (
            None,
            Some("Macbeth doth come."),
            "<destroy><reason>Macbeth doth come.</reason></destroy>",
        ),
        (None, None, "<destroy/>"),
    ] {
        let out = rig.owner(
            ALICE,
            OwnerRequest::Destroy {
                alternate: alternate.map(Box::from),
                reason: reason.map(Box::from),
            },
        );
        assert_eq!(to(&out, BOB), [destroyed("bob", BOB, None, destroy)]);
        rig.join(ALICE, "alice");
        rig.unlock(ALICE);
        rig.join(BOB, "bob");
    }
}

#[test]
fn own_presence_lists_every_code_that_applies() {
    for (whois, created, asked, codes) in [
        (Whois::Moderators, false, "carol", &["110"][..]),
        (Whois::Moderators, false, "caro\u{217c}", &["110", "210"]),
        (Whois::Moderators, true, "carol", &["110", "201"]),
        (
            Whois::Moderators,
            true,
            "caro\u{217c}",
            &["110", "201", "210"],
        ),
        (Whois::Anyone, false, "carol", &["100", "110"]),
        (Whois::Anyone, false, "caro\u{217c}", &["100", "110", "210"]),
        (Whois::Anyone, true, "carol", &["100", "110", "201"]),
        (
            Whois::Anyone,
            true,
            "caro\u{217c}",
            &["100", "110", "201", "210"],
        ),
    ] {
        let mut sources = Vec::new();
        Renderer.sources(
            &ROOM.into(),
            &sender(),
            Output {
                reply: None,
                refused: None,
                request: Some(request(
                    CAROL,
                    Some(asked),
                    RequestKind::Presence { echo_muc: true },
                )),
                visit: None,
                event: Some(Event::Joined {
                    history: Vec::new(),
                    joiner: Occupant {
                        member: Member {
                            nick: "carol".into(),
                            real: CAROL.into(),
                            affiliation: None,
                            role: Role::Participant,
                            presence: "".into(),
                            shown: true,
                        },
                        visit: 2,
                    },
                    created,
                    members: Arc::default(),
                    subject: None,
                    targets: Arc::new(vec![Target {
                        real: BOB.into(),
                        visit: 1,
                        sees_jids: false,
                    }]),
                    whois,
                }),
                invited: None,
                lapsed: None,
            },
            &mut sources,
        );
        let out = drain(sources);
        let statuses = |to: &str| -> Vec<String> {
            let own = out.iter().find(|out| out.to == to).unwrap();
            let codes = own.xml.split("<status code=\"").skip(1);
            codes.map(|code| code[..3].to_owned()).collect()
        };
        assert_eq!(statuses(CAROL), codes);
        assert_eq!(statuses(BOB), Vec::<String>::new());
    }
}

#[test]
fn self_presence_carries_110_and_201_only_for_the_creator() {
    let mut rig = Rig::new();
    let created = rig.join(ALICE, "alice");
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
    let joined = rig.join(ALICE_PHONE, "phone");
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

    let resynced = rig.join(ALICE_PHONE, "phone");
    assert!(
        resynced.iter().all(|out| !out.xml.contains("code=\"201\"")),
        "a resync never reports a creation"
    );
}

#[test]
fn unavailable_keeps_item_with_role_none_and_status_text() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.leave(BOB, Some("Exit, pursued by a bear."));
    let status = "<status>Exit, pursued by a bear.</status>";
    let unavailable = |to: &str, id: &str, jid: Option<&str>, extra: &str| {
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{to}\"{id} type=\"unavailable\">{status}<x xmlns=\"http://jabber.org/protocol/muc#user\">{}{extra}</x></presence>",
            occupant("bob"),
            item("none", "none", jid),
        )
    };
    assert_eq!(
        to(&out, BOB),
        [unavailable(
            BOB,
            " id=\"id1\"",
            None,
            "<status code=\"110\"/>"
        )]
    );
    assert_eq!(to(&out, ALICE), [unavailable(ALICE, "", Some(BOB), "")]);
    assert_eq!(to(&out, CAROL), [unavailable(CAROL, "", None, "")]);

    let out = rig.leave(ALICE, None);
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("alice"),
            ALICE,
            " id=\"id1\" type=\"unavailable\"",
            &item("owner", "none", Some(ALICE)),
            "<status code=\"110\"/>"
        )]
    );
}

#[test]
fn retained_children_are_rendered_before_the_item() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join_with(BOB, "bob", RETAINED);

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
    rig.join(ALICE, "alice");
    rig.join(ALICE_PHONE, "phone");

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
    rig.join(ALICE, "alice");

    let out = rig.leave(ALICE, Some("goodbye"));
    assert_eq!(
        to(&out, ALICE),
        [presence(
            &occupant("alice"),
            ALICE,
            " id=\"id1\" type=\"unavailable\"",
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);

    let joined = rig.join(BOB, "bob");
    let flags = |out: &[Out], to: &str| {
        out.iter()
            .filter(|out| out.to == to)
            .map(|out| out.declared)
            .collect::<Vec<_>>()
    };
    assert_eq!(flags(&joined, BOB), [true, true, true]);
    assert_eq!(flags(&joined, ALICE), [false]);

    let resynced = rig.join(BOB, "bob");
    assert_eq!(flags(&resynced, BOB), [true, true, true]);

    let left = rig.leave(BOB, None);
    assert!(left.iter().all(|out| !out.declared));

    let replied = rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        command(ALICE, CommandKind::Info(InfoTarget::Room)),
    );
    assert_eq!(flags(&replied, ALICE), [true], "a reply has one recipient");
}

#[test]
fn the_joiner_source_comes_first() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.join(BOB, "bob");

    let order: Vec<(&str, bool)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.declared))
        .collect();
    assert_eq!(
        order,
        [(BOB, true), (BOB, true), (BOB, true), (ALICE, false)]
    );
}

#[test]
fn a_broadcast_yields_nothing_for_a_gone_visit() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let bob_visit = rig.join(BOB, "bob")[0].visit;
    rig.join(CAROL, "carol");

    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text("Harpier cries")],
    );
    let command = command(
        ALICE,
        CommandKind::Groupchat {
            history: None,
            message,
        },
    );
    let gone = HashSet::from([bob_visit]);
    let mut recipients = Vec::new();
    for mut source in rig.sources(Some(request(ALICE, None, RequestKind::Message)), command) {
        while let Some(item) = source.next(&gone) {
            recipients.push(item.unwrap().recipient.to_string());
        }
    }
    assert_eq!(recipients, [ALICE, CAROL]);
}

#[test]
fn stanzas_are_tagged_with_the_recipients_visit_number() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let joined = rig.join(BOB, "bob");
    let bob_visit = joined[0].visit;
    assert!(joined[..3].iter().all(|out| out.visit == bob_visit));
    let alice_visit = joined[3].visit;
    assert_ne!(alice_visit, bob_visit);

    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text("Harpier cries")],
    );
    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Message)),
        command(
            ALICE,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
    );
    let recipients: Vec<(&str, u64)> = out.iter().map(|out| (out.to.as_str(), out.visit)).collect();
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
    let alice_visit = rig.join(ALICE, "alice")[0].visit;
    rig.unlock(ALICE);

    let conflict = rig.join(BOB, "alice");
    assert_eq!(conflict.len(), 1, "{conflict:?}");
    assert_eq!(
        conflict[0].xml,
        format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{BOB}\" id=\"id1\" type=\"error\"><x xmlns=\"http://jabber.org/protocol/muc\"/><error type=\"cancel\"><conflict xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request conflicts with the current state. Choose another value or refresh the state.</text></error></presence>",
            occupant("alice")
        )
    );
    assert_eq!(conflict[0].visit, NO_VISIT);
    assert!(conflict[0].declared, "a reply has one recipient");

    let iq = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        &occupant("ghost"),
        Some("id1"),
        &[el("query", "jabber:iq:version")],
    );
    let occupant_iq = rig.run(
        Some(request(ALICE, Some("ghost"), RequestKind::Iq)),
        command(
            ALICE,
            CommandKind::Forward(Forward {
                nick: "ghost".into(),
                id: ForwardId::new(1),
                bare: false,
                ping: false,
                request: iq,
            }),
        ),
    );
    assert_eq!(occupant_iq[0].from, occupant("ghost"));
    assert_eq!(occupant_iq[0].to, ALICE);
    assert!(
        occupant_iq[0].xml.starts_with("<iq ")
            && occupant_iq[0].xml.contains("id=\"id1\" type=\"error\""),
        "{}",
        occupant_iq[0].xml
    );
    assert_eq!(occupant_iq[0].visit, alice_visit);
    assert!(occupant_iq[0].declared);

    let message = rig.run(
        Some(request(BOB, None, RequestKind::Message)),
        command(
            BOB,
            CommandKind::Groupchat {
                history: None,
                message: stanza(
                    StanzaType::Message(MessageType::Groupchat),
                    BOB,
                    ROOM,
                    None,
                    &[el("body", "jabber:client").text("x")],
                ),
            },
        ),
    );
    assert_eq!(message[0].from, ROOM);
    assert_eq!(message[0].to, BOB);
    assert!(
        message[0].xml.starts_with("<message ")
            && message[0].xml.contains("id=\"id1\" type=\"error\""),
        "{}",
        message[0].xml
    );
    assert_eq!(message[0].visit, NO_VISIT);
}

#[test]
fn rendered_stanzas_never_carry_a_real_jid_to_a_participant() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");

    let mut seen: Vec<Out> = Vec::new();
    seen.extend(rig.join_with(CAROL, "carol", RETAINED));
    seen.extend(rig.join(CAROL, "carol"));
    seen.extend(rig.say(
        BOB,
        "m1",
        &[el("body", "jabber:client").text("Harpier cries")],
    ));
    seen.extend(rig.update(CAROL, "carol", ""));
    seen.extend(rig.update(CAROL, "hag", RETAINED));
    seen.extend(rig.update(CAROL, "bob", ""));
    seen.extend(rig.join_with(CAROL, "witch", ""));
    seen.extend(rig.join_with(BOB, "bob", RETAINED));
    seen.extend(rig.run(
        Some(request(BOB, None, RequestKind::Iq)),
        command(BOB, CommandKind::Info(InfoTarget::Room)),
    ));
    seen.extend(rig.leave(CAROL, Some("brb")));
    seen.extend(rig.leave(BOB, None));

    let participants = [BOB, CAROL];
    let to_participants: Vec<&Out> = seen
        .iter()
        .filter(|out| participants.contains(&out.to.as_str()))
        .collect();
    assert!(to_participants.len() >= 20, "{}", to_participants.len());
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
    let sender = sender();
    let member = |nick: &str, real: &str| Member {
        nick: nick.into(),
        real: real.into(),
        affiliation: None,
        role: Role::Participant,
        presence: "".into(),
        shown: true,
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
        Arc::new(list)
    };
    let occupant_of = |member: &Member, visit| Occupant {
        member: member.clone(),
        visit,
    };
    let subject = Some(Arc::new(Subject {
        xml: STORED_SUBJECT.into(),
        nick: "bob".into(),
        stamp: UNIX_EPOCH,
    }));
    let events = [
        Event::Destroyed {
            members: Arc::new(vec![bob.clone(), carol.clone()]),
            targets: targets(&[(BOB, 1), (CAROL, 2)]),
            alternate: None,
            reason: None,
        },
        Event::Departed {
            leaver: occupant_of(&bob, 1),
            status: Some("brb".into()),
            notify_leaver: true,
            destroyed: true,
            failed: false,
            targets: targets(&[(CAROL, 2)]),
            whois: Whois::Moderators,
            remaining: None,
        },
        Event::Departed {
            leaver: occupant_of(&bob, 1),
            status: None,
            notify_leaver: true,
            destroyed: false,
            failed: false,
            targets: targets(&[(CAROL, 2)]),
            whois: Whois::Moderators,
            remaining: None,
        },
        Event::Resynced {
            history: Vec::new(),
            joiner: occupant_of(&carol, 2),
            members: Arc::new(vec![bob.clone(), carol.clone()]),
            subject: subject.clone(),
            update: Some(Publicised {
                shown: Some(occupant_of(&carol, 2)),
                own: Vec::new(),
                skip: Some(2),
                targets: targets(&[(BOB, 1), (CAROL, 2)]),
            }),
            whois: Whois::Moderators,
        },
        Event::Updated(Publicised {
            shown: Some(occupant_of(&carol, 2)),
            own: vec![occupant_of(&carol, 2)],
            skip: None,
            targets: targets(&[(BOB, 1), (CAROL, 2)]),
        }),
        Event::Renamed {
            history: Vec::new(),
            old: "witch".into(),
            occupant: occupant_of(&carol, 2),
            targets: targets(&[(BOB, 1), (CAROL, 2)]),
            welcome: Some(Arc::new(vec![bob.clone(), carol.clone()])),
            subject: subject.clone(),
            whois: Whois::Moderators,
        },
        Event::Joined {
            history: Vec::new(),
            joiner: occupant_of(&carol, 2),
            created: false,
            members: Arc::new(vec![bob.clone()]),
            subject,
            targets: targets(&[(BOB, 1)]),
            whois: Whois::Moderators,
        },
    ];
    for event in events {
        let mut sources = Vec::new();
        Renderer.sources(
            &ROOM.into(),
            &sender,
            Output {
                reply: None,
                refused: None,
                request: None,
                visit: None,
                event: Some(event),
                invited: None,
                lapsed: None,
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
fn each_session_of_an_occupant_gets_its_own_presence_whatever_the_order_of_the_sessions() {
    const BOB_DESK: &str = "bob@localhost/desk";
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let sender = sender();
    let session = |real: &str, visit, shown| Occupant {
        member: Member {
            nick: "bob".into(),
            real: real.into(),
            affiliation: None,
            role: Role::Participant,
            presence: "".into(),
            shown,
        },
        visit,
    };
    let targets: Targets = Arc::new(
        [(ALICE, 1), (BOB_TABLET, 2), (BOB, 3), (BOB_DESK, 4)]
            .into_iter()
            .map(|(real, visit)| Target {
                real: real.into(),
                visit,
                sees_jids: false,
            })
            .collect(),
    );
    let sessions = [
        session(BOB_DESK, 4, false),
        session(BOB, 3, true),
        session(BOB_TABLET, 2, false),
    ];
    let events = [
        Event::Updated(Publicised {
            shown: Some(session(BOB, 3, true)),
            own: sessions.to_vec(),
            skip: None,
            targets: Arc::clone(&targets),
        }),
        Event::Moderated {
            kicked: Vec::new(),
            regraded: sessions
                .iter()
                .map(|occupant| Regrade {
                    occupant: occupant.clone(),
                    reason: None,
                })
                .collect(),
            actor: None,
            targets,
            whois: Whois::Moderators,
        },
    ];
    for event in events {
        let mut sources = Vec::new();
        Renderer.sources(
            &ROOM.into(),
            &sender,
            Output {
                reply: None,
                refused: None,
                request: None,
                visit: None,
                event: Some(event),
                invited: None,
                lapsed: None,
            },
            &mut sources,
        );
        let out = drain(sources);
        assert_eq!(out.len(), 4);
        for out in out {
            assert_eq!(
                out.xml.contains("<status code=\"110\"/>"),
                out.to != ALICE,
                "{}",
                out.xml
            );
        }
    }
}

#[test]
fn availability_change_replaces_the_kept_presence_and_reaches_every_occupant() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.update(BOB, "bob", RETAINED);
    let bob = occupant("bob");
    let expected = [
        (
            ALICE,
            away(&bob, ALICE, &item("none", "participant", Some(BOB)), ""),
        ),
        (
            BOB,
            away(
                &bob,
                BOB,
                &item("none", "participant", None),
                "<status code=\"110\"/>",
            ),
        ),
        (
            CAROL,
            away(&bob, CAROL, &item("none", "participant", None), ""),
        ),
    ];
    let sent: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (*to, xml.as_str()))
        .collect();
    assert_eq!(sent, expected);

    let joined = rig.join(ALICE_PHONE, "phone");
    assert_eq!(
        to(&joined, ALICE_PHONE)[1],
        away(
            &bob,
            ALICE_PHONE,
            &item("none", "participant", Some(BOB)),
            ""
        ),
        "a later joiner sees the kept presence"
    );
}

#[test]
fn nick_change_sends_303_with_the_new_nick_then_the_new_presence_to_every_occupant() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.update(BOB, "oldhag", "");
    let (bob, oldhag) = (occupant("bob"), occupant("oldhag"));
    let gone = |to: &str, jid: Option<&str>, extra: &str| {
        presence(
            &bob,
            to,
            " type=\"unavailable\"",
            &renamed_item("none", "participant", jid, "oldhag"),
            &format!("<status code=\"303\"/>{extra}"),
        )
    };
    let back = |to: &str, jid: Option<&str>, extra: &str| {
        presence(&oldhag, to, "", &item("none", "participant", jid), extra)
    };
    let self_code = "<status code=\"110\"/>";
    let sent: Vec<String> = out.iter().map(|out| out.xml.clone()).collect();
    assert_eq!(
        sent,
        [
            gone(ALICE, Some(BOB), ""),
            gone(BOB, None, self_code),
            gone(CAROL, None, ""),
            back(ALICE, Some(BOB), ""),
            back(BOB, None, self_code),
            back(CAROL, None, ""),
        ]
    );

    let out = rig.update(ALICE, "crone", "");
    assert_eq!(
        to(&out, BOB),
        [
            presence(
                &occupant("alice"),
                BOB,
                " type=\"unavailable\"",
                &renamed_item("owner", "moderator", None, "crone"),
                "<status code=\"303\"/>",
            ),
            presence(
                &occupant("crone"),
                BOB,
                "",
                &item("owner", "moderator", None),
                ""
            ),
        ],
        "the 303 presence keeps the role and affiliation"
    );
}

#[test]
fn nick_change_to_a_taken_nick_is_a_conflict_and_changes_nothing() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join_with(BOB, "bob", RETAINED);

    let out = rig.update(BOB, "alice", "");
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(
        (out[0].to.as_str(), out[0].from.as_str()),
        (BOB, &*occupant("alice"))
    );
    assert!(
        out[0]
            .xml
            .contains(" id=\"id1\" type=\"error\"><error type=\"cancel\"><conflict "),
        "{}",
        out[0].xml
    );

    let joined = rig.join(CAROL, "carol");
    assert_eq!(
        to(&joined, CAROL)[1],
        away(
            &occupant("bob"),
            CAROL,
            &item("none", "participant", None),
            ""
        ),
        "the old nick and presence are kept"
    );
}

#[test]
fn join_under_another_nick_changes_the_nick_then_resynchronizes() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");

    let out = rig.join_with(BOB, "oldhag", "");
    let (bob, oldhag) = (occupant("bob"), occupant("oldhag"));
    let self_code = "<status code=\"110\"/>";
    let sent: Vec<(&str, String)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.clone()))
        .collect();
    assert_eq!(
        sent,
        [
            (
                ALICE,
                presence(
                    &bob,
                    ALICE,
                    " type=\"unavailable\"",
                    &renamed_item("none", "participant", Some(BOB), "oldhag"),
                    "<status code=\"303\"/>",
                )
            ),
            (
                BOB,
                presence(
                    &bob,
                    BOB,
                    " type=\"unavailable\"",
                    &renamed_item("none", "participant", None, "oldhag"),
                    &format!("<status code=\"303\"/>{self_code}"),
                )
            ),
            (
                ALICE,
                presence(
                    &oldhag,
                    ALICE,
                    "",
                    &item("none", "participant", Some(BOB)),
                    ""
                )
            ),
            (
                BOB,
                presence(
                    &oldhag,
                    BOB,
                    "",
                    &item("none", "participant", None),
                    self_code
                )
            ),
            (
                BOB,
                presence(
                    &occupant("alice"),
                    BOB,
                    "",
                    &item("owner", "moderator", None),
                    ""
                )
            ),
            (
                BOB,
                presence(
                    &oldhag,
                    BOB,
                    "",
                    &item("none", "participant", None),
                    self_code
                )
            ),
            (BOB, subject(BOB)),
        ]
    );
    assert!(
        out[4..].iter().all(|out| out.declared),
        "the welcome follows the exchange"
    );
}

#[test]
fn session_that_joins_its_users_other_occupant_sees_it_leave_and_alone_gets_303() {
    const BOB_DESK: &str = "bob@localhost/desk";
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(BOB_DESK, "desk");
    rig.join(BOB_TABLET, "tablet");
    rig.join(CAROL, "carol");

    let out = rig.update(BOB_DESK, "bob", "");
    let (desk, bob) = (occupant("desk"), occupant("bob"));
    let self_code = "<status code=\"110\"/>";
    let left = |from: &str, to: &str, jid: Option<&str>| {
        presence(
            from,
            to,
            " type=\"unavailable\"",
            &item("none", "none", jid),
            "",
        )
    };
    let renamed = presence(
        &desk,
        BOB_DESK,
        " type=\"unavailable\"",
        &renamed_item("none", "participant", None, "bob"),
        &format!("<status code=\"303\"/>{self_code}"),
    );
    let joined = |to: &str, jid: Option<&str>, extra: &str| {
        presence(&bob, to, "", &item("none", "participant", jid), extra)
    };
    let sent: Vec<(&str, String)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.clone()))
        .collect();
    assert_eq!(
        sent,
        [
            (BOB_DESK, left(&bob, BOB_DESK, None)),
            (ALICE, left(&desk, ALICE, Some(BOB_DESK))),
            (BOB, left(&desk, BOB, None)),
            (BOB_DESK, renamed),
            (BOB_TABLET, left(&desk, BOB_TABLET, None)),
            (CAROL, left(&desk, CAROL, None)),
            (BOB_DESK, joined(BOB_DESK, None, self_code)),
            (ALICE, joined(ALICE, Some(BOB), "")),
            (BOB, joined(BOB, None, self_code)),
            (BOB_TABLET, joined(BOB_TABLET, None, "")),
            (CAROL, joined(CAROL, None, "")),
        ]
    );
}

#[test]
fn mover_that_sees_real_jids_gets_the_jid_of_the_session_its_users_other_occupant_showed() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(ALICE_PHONE, "phone");

    let out = rig.update(ALICE_PHONE, "alice", "");
    let self_code = "<status code=\"110\"/>";
    assert_eq!(
        to(&out, ALICE_PHONE),
        [
            presence(
                &occupant("alice"),
                ALICE_PHONE,
                " type=\"unavailable\"",
                &item("owner", "none", Some(ALICE)),
                "",
            ),
            presence(
                &occupant("phone"),
                ALICE_PHONE,
                " type=\"unavailable\"",
                &renamed_item("owner", "moderator", Some(ALICE_PHONE), "alice"),
                &format!("<status code=\"303\"/>{self_code}"),
            ),
            presence(
                &occupant("alice"),
                ALICE_PHONE,
                "",
                &item("owner", "moderator", Some(ALICE_PHONE)),
                self_code,
            ),
        ]
    );
}

#[test]
fn resync_with_a_different_presence_updates_the_others() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.join_with(BOB, "bob", RETAINED);
    let bob = occupant("bob");
    let sent: Vec<(&str, String)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.clone()))
        .collect();
    assert_eq!(
        sent,
        [
            (
                BOB,
                presence(
                    &occupant("alice"),
                    BOB,
                    "",
                    &item("owner", "moderator", None),
                    ""
                )
            ),
            (
                BOB,
                presence(
                    &occupant("carol"),
                    BOB,
                    "",
                    &item("none", "participant", None),
                    ""
                )
            ),
            (
                BOB,
                away(
                    &bob,
                    BOB,
                    &item("none", "participant", None),
                    "<status code=\"110\"/>"
                )
            ),
            (BOB, subject(BOB)),
            (
                ALICE,
                away(&bob, ALICE, &item("none", "participant", Some(BOB)), "")
            ),
            (
                CAROL,
                away(&bob, CAROL, &item("none", "participant", None), "")
            ),
        ]
    );
}

#[test]
fn resync_with_the_same_presence_tells_nobody() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join_with(BOB, "bob", RETAINED);
    rig.join(CAROL, "carol");

    let out = rig.join_with(BOB, "bob", RETAINED);
    assert!(out.iter().all(|out| out.to == BOB), "{out:?}");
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
                &occupant("carol"),
                BOB,
                "",
                &item("none", "participant", None),
                ""
            ),
            away(
                &occupant("bob"),
                BOB,
                &item("none", "participant", None),
                "<status code=\"110\"/>"
            ),
            subject(BOB),
        ],
        "the joiner gets the same stanzas as a join"
    );
}

struct Shown<'a> {
    name: &'a str,
    description: &'a str,
    lang: &'a str,
    public: &'a str,
    persistent: &'a str,
    moderated: &'a str,
    membersonly: &'a str,
    changesubject: &'a str,
    allowinvites: &'a str,
    allowpm: &'a str,
    maxusers: &'a str,
    protected: &'a str,
    secret: &'a str,
    whois: &'a str,
    fetch: &'a str,
}

const DEFAULT_FORM: Shown<'static> = Shown {
    name: "",
    description: "",
    lang: "",
    public: "0",
    persistent: "0",
    moderated: "0",
    membersonly: "0",
    changesubject: "0",
    allowinvites: "0",
    allowpm: "anyone",
    maxusers: "none",
    protected: "0",
    secret: "",
    whois: "moderators",
    fetch: "20",
};

fn configuration_form(shown: &Shown<'_>) -> String {
    let field = |label: &str, kind: &str, var: &str, value: &str, options: &str| {
        let value = if value.is_empty() {
            "<value/>".to_owned()
        } else {
            format!("<value>{value}</value>")
        };
        format!("<field label=\"{label}\" type=\"{kind}\" var=\"{var}\">{value}{options}</field>")
    };
    let option = |label: &str, value: &str| {
        format!("<option label=\"{label}\"><value>{value}</value></option>")
    };
    let options = |pairs: &[(&str, &str)]| -> String {
        pairs
            .iter()
            .map(|(label, value)| option(label, value))
            .collect()
    };
    let allowpm_options = options(&[
        ("Anyone", "anyone"),
        ("Anyone with Voice", "participants"),
        ("Moderators Only", "moderators"),
        ("Nobody", "none"),
    ]);
    let maxusers_options = options(&[("10", "10"), ("None", "none")]);
    let whois_options = options(&[("Moderators Only", "moderators"), ("Anyone", "anyone")]);
    format!(
        "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"><query xmlns=\"http://jabber.org/protocol/muc#owner\"><x xmlns=\"jabber:x:data\" type=\"form\"><title>Configuration for \"room\" Room</title><field type=\"hidden\" var=\"FORM_TYPE\"><value>http://jabber.org/protocol/muc#roomconfig</value></field>{}{}{}{}{}{}{}{}{}{}{}{}{}{}{}</x></query></iq>",
        field(
            "Natural-Language Room Name",
            "text-single",
            "muc#roomconfig_roomname",
            shown.name,
            ""
        ),
        field(
            "Short Description of Room",
            "text-single",
            "muc#roomconfig_roomdesc",
            shown.description,
            ""
        ),
        field(
            "Natural Language for Room Discussions",
            "text-single",
            "muc#roomconfig_lang",
            shown.lang,
            ""
        ),
        field(
            "Allow Occupants to Change Subject?",
            "boolean",
            "muc#roomconfig_changesubject",
            shown.changesubject,
            ""
        ),
        field(
            "Allow Occupants to Invite Others?",
            "boolean",
            "muc#roomconfig_allowinvites",
            shown.allowinvites,
            ""
        ),
        field(
            "Who Can Send Private Messages?",
            "list-single",
            "muc#roomconfig_allowpm",
            shown.allowpm,
            &allowpm_options
        ),
        field(
            "Maximum Number of Occupants",
            "list-single",
            "muc#roomconfig_maxusers",
            shown.maxusers,
            &maxusers_options
        ),
        field(
            "Make Room Publicly Searchable?",
            "boolean",
            "muc#roomconfig_publicroom",
            shown.public,
            ""
        ),
        field(
            "Make Room Persistent?",
            "boolean",
            "muc#roomconfig_persistentroom",
            shown.persistent,
            ""
        ),
        field(
            "Make Room Moderated?",
            "boolean",
            "muc#roomconfig_moderatedroom",
            shown.moderated,
            ""
        ),
        field(
            "Make Room Members-Only?",
            "boolean",
            "muc#roomconfig_membersonly",
            shown.membersonly,
            ""
        ),
        field(
            "Password Required for Entry?",
            "boolean",
            "muc#roomconfig_passwordprotectedroom",
            shown.protected,
            ""
        ),
        field(
            "Password",
            "text-private",
            "muc#roomconfig_roomsecret",
            shown.secret,
            ""
        ),
        field(
            "Who May Discover Real JIDs?",
            "list-single",
            "muc#roomconfig_whois",
            shown.whois,
            &whois_options
        ),
        field(
            "Maximum Number of History Messages Returned by Room",
            "text-single",
            "muc#maxhistoryfetch",
            shown.fetch,
            ""
        ),
    )
}

#[test]
fn configuration_form_lists_offered_fields_with_current_values() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    let get = rig.owner(ALICE, OwnerRequest::Get);
    assert_eq!(get.len(), 1);
    assert_eq!(get[0].xml, configuration_form(&DEFAULT_FORM));

    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            name: Some("A Dark Cave".into()),
            description: Some("The place for all \"good\" witches & <hags>".into()),
            lang: Some("en".into()),
            public: Some(true),
            persistent: Some(true),
            changesubject: Some(true),
            allowinvites: Some(true),
            allowpm: Some(AllowPm::Moderators),
            maxusers: Some(MaxUsers::Size(10)),
            maxhistoryfetch: Some(5),
            whois: Some(Whois::Anyone),
            moderated: Some(true),
            membersonly: Some(true),
            ..Submission::default()
        })),
    );
    let get = rig.owner(ALICE, OwnerRequest::Get);
    assert_eq!(
        get[0].xml,
        configuration_form(&Shown {
            name: "A Dark Cave",
            description: "The place for all \"good\" witches &amp; &lt;hags&gt;",
            lang: "en",
            public: "1",
            persistent: "1",
            moderated: "1",
            membersonly: "1",
            changesubject: "1",
            allowinvites: "1",
            allowpm: "moderators",
            maxusers: "10",
            whois: "anyone",
            fetch: "5",
            ..DEFAULT_FORM
        })
    );
}

#[test]
fn room_secret_is_shown_to_the_owner_and_redacted_in_debug_output() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    let submission = Submission {
        password_protected: Some(true),
        secret: RoomSecret::new("cauldronburn"),
        ..Submission::default()
    };
    assert!(!format!("{submission:?}").contains("cauldronburn"));
    let request = OwnerRequest::Submit(Some(submission));
    assert!(!format!("{request:?}").contains("cauldronburn"));
    rig.owner(ALICE, request);

    let get = rig.owner(ALICE, OwnerRequest::Get);
    assert_eq!(
        get[0].xml,
        configuration_form(&Shown {
            protected: "1",
            secret: "cauldronburn",
            ..DEFAULT_FORM
        })
    );
    let config = RoomConfig {
        password_protected: true,
        secret: RoomSecret::new("cauldronburn").unwrap(),
        ..RoomConfig::default()
    };
    let shown = format!("{config:?}");
    assert!(shown.contains("RoomSecret(..)"), "{shown}");
    assert!(!shown.contains("cauldronburn"), "{shown}");
    let reply = format!(
        "{:?}",
        Reply::Configuration {
            config,
            limits: rig.limits
        }
    );
    assert!(!reply.contains("cauldronburn"), "{reply}");
}

#[test]
fn change_notice_follows_the_owners_result_and_a_no_op_sends_only_the_result() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    let changes = Submission {
        allowpm: Some(AllowPm::Nobody),
        ..Submission::default()
    };
    let changed = rig.owner(ALICE, OwnerRequest::Submit(Some(changes.clone())));
    let notice = |to: &str| {
        format!(
            "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><status code=\"104\"/></x></message>"
        )
    };
    let xml: Vec<&str> = changed.iter().map(|out| out.xml.as_str()).collect();
    assert_eq!(
        xml,
        [
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
            ),
            notice(ALICE),
            notice(BOB),
        ]
    );
    assert!(changed.iter().all(|out| out.from == ROOM));
    assert!(!changed[1].declared, "the notice is a broadcast");

    let unchanged = rig.owner(ALICE, OwnerRequest::Submit(Some(changes)));
    assert_eq!(unchanged.len(), 1);
    assert!(unchanged[0].xml.ends_with("type=\"result\"/>"));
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &children,
    );
    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Message)),
        command(
            ALICE,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let retained = RETAINED.replace("xml:lang=\"\"", "xml:lang=\"fr\"");
    let out = rig.join_with(BOB, "bob", &retained);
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
        Some(with_lang),
        command(
            BOB,
            CommandKind::Leave {
                status: Some("Au revoir".into()),
            },
        ),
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
fn a_message_with_tens_of_thousands_of_children_reflects_correctly_to_every_recipient() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    for (real, nick) in [(BOB, "bob"), (CAROL, "carol"), (ALICE_PHONE, "phone")] {
        rig.join(real, nick);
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
        Some(request(ALICE, None, RequestKind::Message)),
        command(
            ALICE,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    let remote = "heath@remote.example/laptop";
    rig.join(remote, "heath");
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
        Some(request(remote, None, RequestKind::Message)),
        command(
            remote,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join("heath@remote.example/laptop", "heath");
    rig.join(BOB, "bob");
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
        Some(request(from, None, RequestKind::Message)),
        command(
            from,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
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
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let remote = "heath@remote.example/laptop";
    let own = MAX_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
    let retained = format!(
        "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\"><crowd xmlns=\"urn:lonewolf:test:crowd\"{}/></retained>",
        declarations(own)
    );
    let rendered = rig.run_stanzas(
        Some(request(
            remote,
            Some("heath"),
            RequestKind::Presence { echo_muc: true },
        )),
        command(
            remote,
            CommandKind::Join {
                history: HistoryRequest::default(),
                nick: "heath".into(),
                presence: retained.as_str().into(),
                priority: 0,
                remote: true,
                password: None,
            },
        ),
    );
    assert_eq!(rendered.len(), 4);
}

#[test]
fn each_rendered_stanza_answers_in_full_for_its_own_arena() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");
    let message = stanza(
        StanzaType::Message(MessageType::Groupchat),
        ALICE,
        ROOM,
        Some("m1"),
        &[el("body", "jabber:client").text(&"x".repeat(5000))],
    );
    let reflected = rig.run_stanzas(
        Some(request(ALICE, None, RequestKind::Message)),
        command(
            ALICE,
            CommandKind::Groupchat {
                history: None,
                message,
            },
        ),
    );
    assert_eq!(reflected.len(), 3);
    for stanza in &reflected {
        assert_eq!(stanza.retained_share(), stanza.reserved_bytes());
    }
}

fn stored_subject_to(to: &str, from: &str, stamp: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" type=\"groupchat\"><subject xmlns=\"jabber:client\">Fire Burn and Cauldron Bubble!</subject><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"{stamp}\"/></message>"
    )
}

#[test]
fn never_set_subject_is_empty_without_delay() {
    let mut rig = Rig::new();
    let created = rig.join(ALICE, "alice");
    assert_eq!(to(&created, ALICE).last(), Some(&&*subject(ALICE)));
    rig.unlock(ALICE);
    let joined = rig.join(BOB, "bob");
    assert_eq!(to(&joined, BOB).last(), Some(&&*subject(BOB)));
}

#[test]
fn stored_subject_on_join_is_from_the_setter_with_one_room_delay_in_utc() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.clock.set_wall(Duration::from_secs(1_796_638_830));
    let reflected = rig.change_subject(ALICE, STORED_SUBJECT);
    assert_eq!(
        to(&reflected, ALICE),
        [format!(
            "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{ALICE}\" id=\"lh2bs617\" type=\"groupchat\"><subject>Fire Burn and Cauldron Bubble!</subject></message>",
            occupant("alice")
        )]
    );
    rig.clock
        .set_wall(Duration::from_secs(1_796_638_830 + 3_600));

    let joined = rig.join(BOB, "bob");
    let expected = stored_subject_to(BOB, &occupant("alice"), "2026-12-07T10:20:30Z");
    assert_eq!(to(&joined, BOB).last(), Some(&&*expected));
    assert_eq!(expected.matches("urn:xmpp:delay").count(), 1);
}

#[test]
fn every_welcome_sends_the_stored_subject_from_the_setters_nick_at_the_time() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.change_subject(ALICE, STORED_SUBJECT);
    rig.update(ALICE, "hecate", "");
    let expected = stored_subject_to(BOB, &occupant("alice"), "1970-01-01T00:00:00Z");

    let resync = rig.join(BOB, "bob");
    assert_eq!(to(&resync, BOB).last(), Some(&&*expected));
    let renamed = rig.join(BOB, "oldhag");
    assert_eq!(to(&renamed, BOB).last(), Some(&&*expected));
}

#[test]
fn stored_subject_keeps_its_language() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let stored = "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"en\" xml:space=\"default\"><subject xmlns=\"jabber:client\">Fire</subject><subject xmlns=\"jabber:client\" xml:lang=\"de\">Feuer</subject></retained>";
    rig.change_subject(ALICE, stored);

    let joined = rig.join(BOB, "bob");
    assert_eq!(
        to(&joined, BOB).last(),
        Some(&&*format!(
            "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{BOB}\" type=\"groupchat\" xml:lang=\"en\"><subject xmlns=\"jabber:client\">Fire</subject><subject xmlns=\"jabber:client\" xml:lang=\"de\">Feuer</subject><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"1970-01-01T00:00:00Z\"/></message>",
            occupant("alice")
        ))
    );
}

fn history_message(from: &str, to: &str, id: &str, body: &str, stamp: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{from}\" to=\"{to}\" id=\"{id}\" type=\"groupchat\"><body xmlns=\"jabber:client\">{body}</body><delay xmlns=\"urn:xmpp:delay\" from=\"{ROOM}\" stamp=\"{stamp}\"/></message>"
    )
}

#[test]
fn history_is_sent_between_self_presence_and_subject() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.clock.set_wall(Duration::from_secs(1_796_638_830));
    rig.say(ALICE, "m1", &[el("body", "jabber:client").text("Thrice")]);
    rig.clock.set_wall(Duration::from_secs(1_796_638_830 + 60));
    rig.say(
        BOB,
        "m2",
        &[el("body", "jabber:client").text("the brinded cat")],
    );
    rig.change_subject(ALICE, STORED_SUBJECT);

    let joined = rig.join(CAROL, "carol");
    let none = item("none", "participant", None);
    assert_eq!(
        to(&joined, CAROL),
        [
            presence(
                &occupant("alice"),
                CAROL,
                "",
                &item("owner", "moderator", None),
                ""
            ),
            presence(&occupant("bob"), CAROL, "", &none, ""),
            presence(
                &occupant("carol"),
                CAROL,
                "",
                &none,
                "<status code=\"110\"/>"
            ),
            history_message(
                &occupant("alice"),
                CAROL,
                "m1",
                "Thrice",
                "2026-12-07T10:20:30Z"
            ),
            history_message(
                &occupant("bob"),
                CAROL,
                "m2",
                "the brinded cat",
                "2026-12-07T10:21:30Z"
            ),
            stored_subject_to(CAROL, &occupant("alice"), "2026-12-07T10:21:30Z"),
        ]
    );
}

#[test]
fn maxchars_counts_characters_of_whole_stanzas() {
    const WITCH: &str = "witch@localhost/br&o\"om";
    let mut rig = Rig::new();
    rig.join(ALICE, "first<witch>");
    rig.unlock(ALICE);
    for id in ["m1", "m2", "m3"] {
        rig.say(
            ALICE,
            id,
            &[el("body", "jabber:client").text("Fünf Hexen 🧹 & Hekate")],
        );
    }
    let history: Vec<String> = to(&rig.join(WITCH, "witch"), WITCH)
        .into_iter()
        .filter(|xml| xml.contains("urn:xmpp:delay"))
        .map(str::to_owned)
        .collect();
    assert_eq!(history.len(), 3);
    assert!(
        history[2].contains("to=\"witch@localhost/br&amp;o&quot;om\""),
        "{}",
        history[2]
    );
    let chars: Vec<u32> = history
        .iter()
        .map(|xml| xml.chars().count().try_into().unwrap())
        .collect();
    let ids = |out: &[Out]| -> Vec<String> {
        to(out, WITCH)
            .into_iter()
            .filter(|xml| xml.contains("urn:xmpp:delay"))
            .map(|xml| {
                xml[xml.find(" id=\"").unwrap() + 5..]
                    .split('"')
                    .next()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    };

    for (maxchars, expected) in [
        (chars[1] + chars[2], &["m2", "m3"][..]),
        (chars[1] + chars[2] - 1, &["m3"]),
        (chars[2], &["m3"]),
        (chars[2] - 1, &[]),
    ] {
        let limited = HistoryRequest {
            maxchars: Some(maxchars),
            ..HistoryRequest::default()
        };
        assert_eq!(
            ids(&rig.join_limited(WITCH, "witch", limited)),
            expected,
            "{maxchars}"
        );
    }
}

const USER: &str = "http://jabber.org/protocol/muc#user";

#[test]
fn private_message_is_delivered_from_the_senders_occupant_jid_with_one_muc_user_x() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let bob = rig.join(BOB, "bob")[0].visit;
    rig.join(CAROL, "carol");
    let stamp = "2002-09-10T23:08:25Z";
    let message = stanza(
        StanzaType::Message(MessageType::Chat),
        CAROL,
        &occupant("bob"),
        Some("hgn27af1"),
        &[
            el("body", "jabber:client").text("Harpier cries"),
            el("x", USER).child(el("item", USER).attr("jid", CAROL)),
            el("html", "http://jabber.org/protocol/xhtml-im")
                .child(el("body", "http://www.w3.org/1999/xhtml").text("Harpier cries")),
            el("status", USER).attr("code", "110"),
            el("delay", "urn:xmpp:delay")
                .attr("from", ROOM)
                .attr("stamp", stamp),
            el("delay", "urn:xmpp:delay")
                .attr("from", "other.example")
                .attr("stamp", stamp),
            el("active", "http://jabber.org/protocol/chatstates"),
        ],
    );

    let out = rig.private(CAROL, "bob", message);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!((out[0].to.as_str(), out[0].visit), (BOB, bob));
    assert!(
        !out[0].declared,
        "a private message goes to every session of its occupant"
    );
    assert_eq!(
        out[0].xml,
        format!(
            "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{BOB}\" id=\"hgn27af1\" type=\"chat\"><body>Harpier cries</body><html xmlns=\"http://jabber.org/protocol/xhtml-im\"><body xmlns=\"http://www.w3.org/1999/xhtml\">Harpier cries</body></html><delay xmlns=\"urn:xmpp:delay\" from=\"other.example\" stamp=\"{stamp}\"/><active xmlns=\"http://jabber.org/protocol/chatstates\"/><x xmlns=\"{USER}\"/></message>",
            occupant("carol")
        )
    );
}

#[test]
fn private_message_from_a_remote_occupant_is_rescoped_and_keeps_a_missing_type() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let remote = "heath@remote.example/laptop";
    rig.join(remote, "heath");
    let message = stanza_scoped(
        StanzaType::Message(MessageType::Normal),
        StanzaNamespace::Server,
        remote,
        &occupant("alice"),
        Some("m1"),
        None,
        &[
            el("body", "jabber:server").text("Harpier cries"),
            el("x", USER),
        ],
    );

    let out = rig.private(remote, "alice", message);
    assert_eq!(out.len(), 1, "{out:?}");
    assert_eq!(
        out[0].xml,
        format!(
            "<message xmlns=\"jabber:client\" from=\"{}\" to=\"{ALICE}\" id=\"m1\"><body>Harpier cries</body><x xmlns=\"{USER}\"/></message>",
            occupant("heath")
        )
    );
}

#[test]
fn private_message_refusals_come_from_the_addressed_occupant_jid() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let body = [el("body", "jabber:client").text("Harpier cries")];
    let message = |from: &str, nick: &str| {
        stanza(
            StanzaType::Message(MessageType::Chat),
            from,
            &occupant(nick),
            None,
            &body,
        )
    };
    for (from, nick, condition) in [
        (BOB, "alice", "not-acceptable"),
        (ALICE, "nobody", "item-not-found"),
    ] {
        let out = rig.private(from, nick, message(from, nick));
        assert_eq!(out.len(), 1, "{out:?}");
        assert_eq!(out[0].from, occupant(nick));
        assert_eq!(out[0].to, from);
        let error = format!(
            "<error type=\"cancel\"><{condition} xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/>"
        );
        let xml = &out[0].xml;
        assert!(
            xml.starts_with("<message ") && xml.contains(" type=\"error\"") && xml.contains(&error),
            "{xml}"
        );
    }
}

fn roles(real: &str, items: &[(&str, Option<Role>, &str)]) -> Command<G> {
    command(
        real,
        CommandKind::Roles(
            items
                .iter()
                .map(|(nick, role, reason)| RoleItem {
                    nick: (*nick).into(),
                    role: *role,
                    reason: Some((*reason).into()),
                })
                .collect(),
        ),
    )
}

fn moderated_item(affiliation: &str, role: &str, jid: Option<&str>, reason: &str) -> String {
    item(affiliation, role, jid).replace(
        "/>",
        &format!("><actor nick=\"alice\"/><reason>{reason}</reason></item>"),
    )
}

#[test]
fn role_set_tells_the_kicked_then_the_requester_then_everyone_else() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join_with(BOB, "bob", RETAINED);
    rig.join(CAROL, "carol");

    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        roles(
            ALICE,
            &[
                ("bob", Some(Role::Visitor), "Not so worthy"),
                ("carol", None, "Avaunt"),
            ],
        ),
    );
    let unavailable = " type=\"unavailable\"";
    let kicked = |to, jid| {
        presence(
            &occupant("carol"),
            to,
            unavailable,
            &moderated_item("none", "none", jid, "Avaunt"),
            if to == CAROL {
                "<status code=\"110\"/><status code=\"307\"/>"
            } else {
                "<status code=\"307\"/>"
            },
        )
    };
    let silenced = |to, jid, extra| {
        away(
            &occupant("bob"),
            to,
            &moderated_item("none", "visitor", jid, "Not so worthy"),
            extra,
        )
    };
    let sent: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let expected = [
        (CAROL, kicked(CAROL, None)),
        (
            ALICE,
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
            ),
        ),
        (ALICE, kicked(ALICE, Some(CAROL))),
        (BOB, kicked(BOB, None)),
        (ALICE, silenced(ALICE, Some(BOB), "")),
        (BOB, silenced(BOB, None, "<status code=\"110\"/>")),
    ];
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (*to, xml.as_str()))
        .collect();
    assert_eq!(sent, expected);
}

#[test]
fn role_set_skips_recipients_already_gone() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let bob_visit = rig.join(BOB, "bob")[0].visit;
    let carol_visit = rig.join(CAROL, "carol")[0].visit;
    rig.join("dave@localhost/desk", "dave");

    let gone = HashSet::from([bob_visit, carol_visit]);
    let mut recipients = Vec::new();
    let command = roles(
        ALICE,
        &[
            ("bob", None, "Avaunt"),
            ("dave", Some(Role::Moderator), "Worthy"),
        ],
    );
    for mut source in rig.sources(Some(request(ALICE, None, RequestKind::Iq)), command) {
        while let Some(item) = source.next(&gone) {
            recipients.push(item.unwrap().recipient.to_string());
        }
    }
    let dave = "dave@localhost/desk";
    assert_eq!(recipients, [ALICE, ALICE, dave, ALICE, dave]);
}

#[test]
fn refused_role_item_is_echoed_without_its_reason() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    let out = rig.run(
        Some(request(BOB, None, RequestKind::Iq)),
        roles(BOB, &[("alice", None, "Avaunt")]),
    );
    assert_eq!(
        to(&out, BOB),
        [format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{BOB}\" id=\"id1\" type=\"error\"><query xmlns=\"http://jabber.org/protocol/muc#admin\"><item nick=\"alice\" role=\"none\"/></query><error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You do not have permission to perform this operation.</text></error></iq>"
        )]
    );
}

fn ask_voice(real: &str) -> Command<G> {
    command(real, CommandKind::Voice(VoiceRequest::Ask))
}

fn approval(to: &str, nick: &str, real: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\"><x xmlns=\"jabber:x:data\" type=\"form\"><title>Voice request</title><field type=\"hidden\" var=\"FORM_TYPE\"><value>http://jabber.org/protocol/muc#request</value></field><field label=\"Requested role\" type=\"list-single\" var=\"muc#role\"><value>participant</value><option label=\"Participant\"><value>participant</value></option></field><field label=\"User ID\" type=\"jid-single\" var=\"muc#jid\"><value>{real}</value></field><field label=\"Room Nickname\" type=\"text-single\" var=\"muc#roomnick\"><value>{nick}</value></field><field label=\"Grant voice to this person?\" type=\"boolean\" var=\"muc#request_allow\"><value>false</value></field></x></message>"
    )
}

fn moderated_room_with_bob_and_carol(rig: &mut Rig) {
    rig.join(ALICE, "alice");
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            moderated: Some(true),
            ..Submission::default()
        })),
    );
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");
}

#[test]
fn voice_request_sends_each_moderator_the_approval_form_from_the_room() {
    let mut rig = Rig::new();
    moderated_room_with_bob_and_carol(&mut rig);
    rig.join(ALICE_PHONE, "phone");

    let out = rig.run(
        Some(request(BOB, None, RequestKind::Message)),
        ask_voice(BOB),
    );
    let sent: Vec<(&str, &str, bool)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str(), out.declared))
        .collect();
    let (to_alice, to_phone) = (
        approval(ALICE, "bob", BOB),
        approval(ALICE_PHONE, "bob", BOB),
    );
    assert_eq!(
        sent,
        [
            (ALICE, to_alice.as_str(), false),
            (ALICE_PHONE, to_phone.as_str(), false),
        ]
    );
}

#[test]
fn voice_approval_skips_moderators_already_gone() {
    let mut rig = Rig::new();
    moderated_room_with_bob_and_carol(&mut rig);
    let phone_visit = rig.join(ALICE_PHONE, "phone")[0].visit;

    let gone = HashSet::from([phone_visit]);
    let mut recipients = Vec::new();
    let request = request(BOB, None, RequestKind::Message);
    for mut source in rig.sources(Some(request), ask_voice(BOB)) {
        while let Some(item) = source.next(&gone) {
            recipients.push(item.unwrap().recipient.to_string());
        }
    }
    assert_eq!(recipients, [ALICE]);
}

fn ask_registration(real: &str, nick: &str) -> Command<G> {
    command(
        real,
        CommandKind::Register {
            remote: false,
            request: RegisterRequest::Reserve { nick: nick.into() },
        },
    )
}

fn registration_approval(to: &str, nick: &str, requester: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\"><x xmlns=\"jabber:x:data\" type=\"form\"><title>Registration request</title><field type=\"hidden\" var=\"FORM_TYPE\"><value>http://jabber.org/protocol/muc#register</value></field><field label=\"Desired Nickname\" type=\"text-single\" var=\"muc#register_roomnick\"><value>{nick}</value></field><field label=\"User ID\" type=\"jid-single\" var=\"{{urn:lonewolf:muc}}jid\"><value>{requester}</value></field><field label=\"Allow this person to register with the room?\" type=\"boolean\" var=\"muc#register_allow\"><value>false</value></field></x></message>"
    )
}

#[test]
fn registration_request_sends_each_owner_the_approval_form_and_the_requester_an_empty_result() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(ALICE_PHONE, "phone");
    rig.join(BOB, "bob");

    let out = rig.run(
        Some(request(CAROL, None, RequestKind::Iq)),
        ask_registration(CAROL, "<third & witch>"),
    );
    let sent: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let form = |to| registration_approval(to, "&lt;third &amp; witch&gt;", "carol@localhost");
    let expected = [
        (ALICE, form(ALICE)),
        (ALICE_PHONE, form(ALICE_PHONE)),
        (
            CAROL,
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{CAROL}\" id=\"id1\" type=\"result\"/>"
            ),
        ),
    ];
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (*to, xml.as_str()))
        .collect();
    assert_eq!(sent, expected);
}

#[test]
fn registration_approval_skips_owners_already_gone() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let phone_visit = rig.join(ALICE_PHONE, "phone")[0].visit;

    let gone = HashSet::from([phone_visit]);
    let mut recipients = Vec::new();
    let request = request(CAROL, None, RequestKind::Iq);
    for mut source in rig.sources(Some(request), ask_registration(CAROL, "thirdwitch")) {
        while let Some(item) = source.next(&gone) {
            recipients.push(item.unwrap().recipient.to_string());
        }
    }
    assert_eq!(recipients, [ALICE, CAROL]);
}

#[test]
fn the_invitation_of_an_approved_user_names_the_approver_without_the_id_of_the_approval() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            membersonly: Some(true),
            ..Submission::default()
        })),
    );
    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Message)),
        command(
            ALICE,
            CommandKind::RegisterDecision {
                remote: false,
                decision: Decision {
                    jid: "carol@localhost".into(),
                    nick: "thirdwitch".into(),
                    allow: true,
                },
                local: true,
            },
        ),
    );
    assert_eq!(
        sent(&out),
        [(
            "carol@localhost",
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"carol@localhost\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><invite from=\"alice@localhost\"/></x></message>"
            )
            .as_str()
        )]
    );
}

#[test]
fn approved_voice_request_reaches_every_occupant_with_the_moderator_as_actor() {
    let mut rig = Rig::new();
    moderated_room_with_bob_and_carol(&mut rig);
    rig.run(
        Some(request(BOB, None, RequestKind::Message)),
        ask_voice(BOB),
    );

    let decision = command(
        ALICE,
        CommandKind::Voice(VoiceRequest::Decide {
            nick: "bob".into(),
            jid: BOB.into(),
            allow: true,
        }),
    );
    let out = rig.run(Some(request(ALICE, None, RequestKind::Message)), decision);
    let granted = |to, jid, extra| {
        presence(
            &occupant("bob"),
            to,
            "",
            &item("none", "participant", jid).replace("/>", "><actor nick=\"alice\"/></item>"),
            extra,
        )
    };
    let sent: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let expected = [
        (ALICE, granted(ALICE, Some(BOB), "")),
        (BOB, granted(BOB, None, "<status code=\"110\"/>")),
        (CAROL, granted(CAROL, None, "")),
    ];
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (*to, xml.as_str()))
        .collect();
    assert_eq!(sent, expected);
}

fn affiliations(real: &str, items: &[(&str, Option<Affiliation>, Option<&str>)]) -> Command<G> {
    command(
        real,
        CommandKind::Affiliations {
            remote: false,
            items: items
                .iter()
                .map(|(jid, affiliation, reason)| AffiliationItem {
                    jid: (*jid).into(),
                    affiliation: *affiliation,
                    nick: None,
                    reason: reason.map(Into::into),
                    local: true,
                })
                .collect(),
        },
    )
}

#[test]
fn ban_tells_the_banned_with_301_then_the_requester_then_everyone_else() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(
            ALICE,
            &[
                ("bob@localhost", Some(Affiliation::Outcast), Some("Treason")),
                ("carol@localhost", Some(Affiliation::Member), Some("Worthy")),
            ],
        ),
    );
    let banned = |to, jid| {
        presence(
            &occupant("bob"),
            to,
            " type=\"unavailable\"",
            &moderated_item("outcast", "none", jid, "Treason"),
            if to == BOB {
                "<status code=\"110\"/><status code=\"301\"/>"
            } else {
                "<status code=\"301\"/>"
            },
        )
    };
    let member = |to, jid, extra| {
        presence(
            &occupant("carol"),
            to,
            "",
            &moderated_item("member", "participant", jid, "Worthy"),
            extra,
        )
    };
    let sent: Vec<(&str, &str)> = out
        .iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect();
    let expected = [
        (BOB, banned(BOB, None)),
        (
            ALICE,
            format!(
                "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\"/>"
            ),
        ),
        (ALICE, banned(ALICE, Some(BOB))),
        (CAROL, banned(CAROL, None)),
        (ALICE, member(ALICE, Some(CAROL), "")),
        (CAROL, member(CAROL, None, "<status code=\"110\"/>")),
    ];
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (*to, xml.as_str()))
        .collect();
    assert_eq!(sent, expected);
}

#[test]
fn refused_affiliation_item_is_echoed_without_its_reason() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(
            ALICE,
            &[(
                "alice@localhost",
                Some(Affiliation::Outcast),
                Some("Treason"),
            )],
        ),
    );
    assert_eq!(
        to(&out, ALICE),
        [format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"error\"><query xmlns=\"{ADMIN_NAMESPACE}\"><item affiliation=\"outcast\" jid=\"alice@localhost\"/></query><error type=\"cancel\"><conflict xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request conflicts with the current state. Choose another value or refresh the state.</text></error></iq>"
        )]
    );
}

#[test]
fn affiliation_list_shows_bare_addresses_and_kept_reasons_only() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(
            ALICE,
            &[
                (
                    "bob@localhost",
                    Some(Affiliation::Outcast),
                    Some("Treason & <worse>"),
                ),
                ("carol@localhost", Some(Affiliation::Outcast), None),
                ("dave@localhost", Some(Affiliation::Member), Some("Worthy")),
            ],
        ),
    );
    let list = |affiliation, paged| {
        command(
            ALICE,
            CommandKind::AffiliationList {
                affiliation,
                page: PageRequest {
                    paged,
                    max: if paged { 1 } else { 256 },
                    position: PagePosition::Start,
                    budget: 10_000,
                },
            },
        )
    };
    let result = |content: &str| {
        let query = if content.is_empty() {
            format!("<query xmlns=\"{ADMIN_NAMESPACE}\"/>")
        } else {
            format!("<query xmlns=\"{ADMIN_NAMESPACE}\">{content}</query>")
        };
        format!(
            "<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{ALICE}\" id=\"id1\" type=\"result\">{query}</iq>"
        )
    };
    let bob = "<item affiliation=\"outcast\" jid=\"bob@localhost\"><reason>Treason &amp; &lt;worse&gt;</reason></item>";
    let carol = "<item affiliation=\"outcast\" jid=\"carol@localhost\"/>";
    for (affiliation, paged, content) in [
        (Affiliation::Outcast, false, format!("{bob}{carol}")),
        (
            Affiliation::Outcast,
            true,
            format!(
                "{bob}<set xmlns=\"http://jabber.org/protocol/rsm\"><first index=\"0\">bob@localhost</first><last>bob@localhost</last><count>2</count></set>"
            ),
        ),
        (
            Affiliation::Member,
            false,
            "<item affiliation=\"member\" jid=\"dave@localhost\"/>".to_owned(),
        ),
        (Affiliation::Admin, false, String::new()),
    ] {
        let out = rig.run(
            Some(request(ALICE, None, RequestKind::Iq)),
            list(affiliation, paged),
        );
        assert_eq!(to(&out, ALICE), [result(&content)], "{affiliation:?}");
    }
}

fn members_only(membersonly: bool) -> OwnerRequest {
    OwnerRequest::Submit(Some(Submission {
        membersonly: Some(membersonly),
        ..Submission::default()
    }))
}

fn iq_result(to: &str) -> String {
    format!("<iq xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"id1\" type=\"result\"/>")
}

fn notice_104(to: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" type=\"groupchat\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><status code=\"104\"/></x></message>"
    )
}

fn sent(out: &[Out]) -> Vec<(&str, &str)> {
    out.iter()
        .map(|out| (out.to.as_str(), out.xml.as_str()))
        .collect()
}

#[test]
fn members_only_join_refusal_is_registration_required_of_type_auth() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(ALICE, members_only(true));
    let out = rig.join(BOB, "bob");
    assert_eq!(
        to(&out, BOB),
        [format!(
            "<presence xmlns=\"jabber:client\" from=\"{}\" to=\"{BOB}\" id=\"id1\" type=\"error\"><x xmlns=\"http://jabber.org/protocol/muc\"/><error type=\"auth\"><registration-required xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">Only members can enter this room.</text></error></presence>",
            occupant("bob")
        )]
    );
    assert_eq!(out.len(), 1);
}

#[test]
fn revoked_membership_tells_the_removed_with_321_then_the_requester_then_everyone_else() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(ALICE, members_only(true));
    rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(
            ALICE,
            &[
                ("bob@localhost", Some(Affiliation::Member), None),
                ("carol@localhost", Some(Affiliation::Member), None),
            ],
        ),
    );
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(ALICE, &[("bob@localhost", None, Some("Not so worthy"))]),
    );
    let removed = |to, jid| {
        presence(
            &occupant("bob"),
            to,
            " type=\"unavailable\"",
            &moderated_item("none", "none", jid, "Not so worthy"),
            if to == BOB {
                "<status code=\"110\"/><status code=\"321\"/>"
            } else {
                "<status code=\"321\"/>"
            },
        )
    };
    assert_eq!(
        sent(&out),
        [
            (BOB, removed(BOB, None).as_str()),
            (ALICE, iq_result(ALICE).as_str()),
            (ALICE, removed(ALICE, Some(BOB)).as_str()),
            (CAROL, removed(CAROL, None).as_str()),
        ]
    );
}

#[test]
fn an_owner_who_steps_down_in_a_members_only_room_gets_its_removal_then_the_result() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(ALICE, members_only(true));
    rig.run(
        Some(request(ALICE, None, RequestKind::Iq)),
        affiliations(
            ALICE,
            &[
                ("bob@localhost", Some(Affiliation::Owner), None),
                ("carol@localhost", Some(Affiliation::Member), None),
            ],
        ),
    );
    rig.join(BOB, "bob");
    rig.join(CAROL, "carol");

    let out = rig.run(
        Some(request(BOB, None, RequestKind::Iq)),
        affiliations(BOB, &[("bob@localhost", None, None)]),
    );
    let removed = |to, jid| {
        presence(
            &occupant("bob"),
            to,
            " type=\"unavailable\"",
            &item("none", "none", jid).replace("/>", "><actor nick=\"bob\"/></item>"),
            if to == BOB {
                "<status code=\"110\"/><status code=\"321\"/>"
            } else {
                "<status code=\"321\"/>"
            },
        )
    };
    assert_eq!(
        sent(&out),
        [
            (BOB, removed(BOB, Some(BOB)).as_str()),
            (BOB, iq_result(BOB).as_str()),
            (ALICE, removed(ALICE, Some(BOB)).as_str()),
            (CAROL, removed(CAROL, None).as_str()),
        ]
    );
}

#[test]
fn switch_to_members_only_tells_every_removed_occupant_before_the_result() {
    let mut rig = Rig::new();
    rig.limits.max_occupants_per_room = 64.try_into().unwrap();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let guests: Vec<(String, String)> = (0..40)
        .map(|index| (format!("guest{index}@localhost/desk"), format!("g{index}")))
        .collect();
    for (real, nick) in &guests {
        rig.join(real, nick);
    }

    let out = rig.owner(ALICE, members_only(true));
    let removed = |nick: &str, to: &str, jid: Option<&str>, codes: &str| {
        presence(
            &occupant(nick),
            to,
            " type=\"unavailable\"",
            &item("none", "none", jid),
            codes,
        )
    };
    let own = "<status code=\"110\"/><status code=\"322\"/>";
    let mut expected: Vec<(String, String)> = guests
        .iter()
        .map(|(real, nick)| (real.clone(), removed(nick, real, None, own)))
        .collect();
    expected.push((ALICE.to_owned(), iq_result(ALICE)));
    for (real, nick) in &guests {
        let departure = removed(nick, ALICE, Some(real), "<status code=\"322\"/>");
        expected.push((ALICE.to_owned(), departure));
    }
    expected.push((ALICE.to_owned(), notice_104(ALICE)));
    let expected: Vec<(&str, &str)> = expected
        .iter()
        .map(|(to, xml)| (to.as_str(), xml.as_str()))
        .collect();
    assert_eq!(sent(&out), expected);

    let out = rig.owner(ALICE, members_only(false));
    assert_eq!(
        sent(&out),
        [
            (ALICE, iq_result(ALICE).as_str()),
            (ALICE, notice_104(ALICE).as_str())
        ]
    );
}

fn invitee(to: &str, reason: Option<&str>, continues: Option<Option<&str>>) -> Invitation {
    Invitation {
        to: to.into(),
        local: false,
        reason: reason.map(Into::into),
        continues: continues.map(|thread| thread.map(Into::into)),
    }
}

fn invite(rig: &mut Rig, real: &str, invites: Vec<Invitation>) -> Vec<Out> {
    rig.run(
        Some(request(real, None, RequestKind::Message)),
        command(
            real,
            CommandKind::Invite {
                remote: false,
                invites,
            },
        ),
    )
}

const THREAD: &str = "e0ffe42b28561960c6b12b944a092794b9683a38";

#[test]
fn each_invitee_gets_an_invitation_from_the_room_naming_the_inviters_bare_jid() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    let out = invite(
        &mut rig,
        ALICE,
        vec![
            invitee(
                "hecate@shakespeare.lit",
                Some("Hey Hecate, this is the place for all good witches!"),
                None,
            ),
            invitee("wiccarocks@shakespeare.lit", None, Some(Some(THREAD))),
            invitee("hag66@shakespeare.lit", None, Some(None)),
        ],
    );
    let invitation = |to: &str, inside: &str| {
        format!(
            "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{to}\" id=\"id1\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><invite from=\"alice@localhost\">{inside}</invite></x></message>"
        )
    };
    let expected = [
        invitation(
            "hecate@shakespeare.lit",
            "<reason>Hey Hecate, this is the place for all good witches!</reason>",
        ),
        invitation(
            "wiccarocks@shakespeare.lit",
            &format!("<continue thread=\"{THREAD}\"/>"),
        ),
        invitation("hag66@shakespeare.lit", "<continue/>"),
    ];
    let expected: Vec<(&str, &str)> = [
        "hecate@shakespeare.lit",
        "wiccarocks@shakespeare.lit",
        "hag66@shakespeare.lit",
    ]
    .into_iter()
    .zip(expected.iter().map(String::as_str))
    .collect();
    assert_eq!(sent(&out), expected);
    assert!(
        out.iter().all(|out| out.visit == NO_VISIT && !out.declared),
        "{out:?}"
    );
}

#[test]
fn a_protected_room_adds_its_password_to_each_invitation() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.owner(
        ALICE,
        OwnerRequest::Submit(Some(Submission {
            password_protected: Some(true),
            secret: RoomSecret::new("cauldronburn"),
            ..Submission::default()
        })),
    );
    let out = invite(
        &mut rig,
        ALICE,
        vec![invitee(
            "hecate@shakespeare.lit",
            Some("Join us"),
            Some(Some(THREAD)),
        )],
    );
    assert_eq!(
        sent(&out),
        [(
            "hecate@shakespeare.lit",
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"hecate@shakespeare.lit\" id=\"id1\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><invite from=\"alice@localhost\"><reason>Join us</reason><continue thread=\"{THREAD}\"/></invite><password>cauldronburn</password></x></message>"
            )
            .as_str()
        )]
    );
}

#[test]
fn a_decline_goes_from_the_room_to_the_inviters_bare_jid() {
    let mut rig = Rig::new();
    rig.join(ALICE, "alice");
    rig.unlock(ALICE);
    invite(
        &mut rig,
        ALICE,
        vec![invitee("hecate@shakespeare.lit", None, None)],
    );
    let out = rig.run(
        Some(request(
            "hecate@shakespeare.lit/broom",
            None,
            RequestKind::Message,
        )),
        command(
            "hecate@shakespeare.lit/broom",
            CommandKind::Decline {
                to: "alice@localhost".into(),
                reason: Some("Sorry, too busy right now.".into()),
            },
        ),
    );
    assert_eq!(
        sent(&out),
        [(
            "alice@localhost",
            format!(
                "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"alice@localhost\" id=\"id1\"><x xmlns=\"http://jabber.org/protocol/muc#user\"><decline from=\"hecate@shakespeare.lit\"><reason>Sorry, too busy right now.</reason></decline></x></message>"
            )
            .as_str()
        )]
    );
    assert!(out[0].declared && out[0].visit == NO_VISIT);
}

#[test]
fn only_the_answer_to_a_sender_outside_the_room_is_not_joined() {
    let update = |real: &str, nick: &str| {
        command(
            real,
            CommandKind::Presence {
                nick: nick.into(),
                presence: "".into(),
                priority: 0,
                usable: true,
            },
        )
    };
    for (recipient, command, expected) in [
        (CAROL, update(CAROL, "carol"), true),
        (BOB, update(BOB, "oldhag"), false),
        (
            BOB,
            command(BOB, CommandKind::Leave { status: None }),
            false,
        ),
        (BOB, command(BOB, CommandKind::Bounced), false),
        (BOB, roles(ALICE, &[("bob", None, "Avaunt")]), false),
        (
            BOB,
            affiliations(
                ALICE,
                &[("bob@localhost", Some(Affiliation::Outcast), None)],
            ),
            false,
        ),
    ] {
        let mut rig = Rig::new();
        rig.join(ALICE, "alice");
        rig.unlock(ALICE);
        rig.join(BOB, "bob");

        let request = request(
            recipient,
            Some("carol"),
            RequestKind::Presence { echo_muc: false },
        );
        let stanzas = rig.run_stanzas(Some(request), command);
        let answer = stanzas
            .iter()
            .find(|stanza| describe(stanza).0 == recipient)
            .unwrap();
        let view = answer.resolve().unwrap();
        let xml = describe(answer).2;
        assert_eq!(
            view.stanza_type(),
            StanzaType::Presence(PresenceType::Unavailable),
            "{xml}"
        );
        assert_eq!(is_not_joined(&view).unwrap(), expected, "{xml}");
    }
}

#[test]
fn only_an_unavailable_that_ends_or_renames_the_recipients_own_visit_is_not_about_another() {
    let update = command(
        BOB,
        CommandKind::Presence {
            nick: "oldhag".into(),
            presence: "".into(),
            priority: 0,
            usable: true,
        },
    );
    let ban = affiliations(
        ALICE,
        &[("bob@localhost", Some(Affiliation::Outcast), None)],
    );
    for command in [
        command(BOB, CommandKind::Leave { status: None }),
        command(BOB, CommandKind::Bounced),
        update,
        roles(ALICE, &[("bob", None, "Avaunt")]),
        ban,
        command(ALICE, CommandKind::Owner(members_only(true))),
    ] {
        let mut rig = Rig::new();
        rig.join(ALICE, "alice");
        rig.unlock(ALICE);
        rig.join(BOB, "bob");

        let mut told = Vec::new();
        for stanza in rig.run_stanzas(None, command) {
            let view = stanza.resolve().unwrap();
            if view.stanza_type() == StanzaType::Presence(PresenceType::Unavailable) {
                let (to, _, xml) = describe(&stanza);
                assert_eq!(is_about_another(&view).unwrap(), to != BOB, "{xml}");
                told.push(to);
            }
        }
        told.sort_unstable();
        assert_eq!(told, [ALICE, BOB]);
    }
}
