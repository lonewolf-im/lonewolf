// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::parser::{INGRESS_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};
use lonewolf_xmpp::stanza::{IqType, RoutedStanza, StanzaNamespace, StanzaType};

use super::config::{WHOIS, configure, field};
use super::persistence::persistent_room;
use super::rooms::{
    ALICE, BODY, CAROL, CLIENT, HEATH, HEATHWITCH, MUC, ROOM, SECONDWITCH, THIRDWITCH,
    assert_policy_violation, assert_refused, groupchat, iq, join, open_room,
};
use super::support::{G, Harness, Out, SERVICE, el};
use crate::delivery::HandlerError;
use crate::muc::{ADMIN_NAMESPACE, USER_NAMESPACE};
use crate::tests::{declarations, from_stream};

const SERVER: &str = "jabber:server";
const BOB: &str = "bob@other.example/phone";
const HECATE: &str = "hecate@other.example/desk";
const HECATEWITCH: &str = "room@conference.localhost/hecate";
const ALLOWED: usize = INGRESS_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
/// A room does not count the stream's prefix in a message that does not use it.
const ROOM_ALLOWED: usize = ALLOWED + 1;
/// What [`with_stream_attributes`] may declare. A copy adds 11 declarations to it.
const COPY_ALLOWED: usize = ALLOWED - 9;
/// The most that a copy declares on a link, with the stream header. It can declare the default namespace three times more
/// than the client did.
const WIDEST: usize = ALLOWED + 3 + STREAM_HEADER_NAMESPACE_BINDINGS;
const REFUSAL: (&str, &str) = ("modify", "not-acceptable");

#[derive(Default)]
struct Content {
    /// Declarations on the stanza itself.
    inherited: String,
    /// Declarations on a child in the namespace of the stanza.
    child: String,
    /// What that child has after its text.
    inside: String,
    extension: String,
}

fn on_a_child(declared: usize) -> Content {
    Content {
        child: declarations(declared),
        ..Content::default()
    }
}

/// An element that leaves the namespace of the stanza by its prefix, so that a copy declares the default namespace again.
fn prefixed_in_a_child(declared: usize) -> Content {
    Content {
        inside: "<p1:b/>".to_owned(),
        ..on_a_child(declared)
    }
}

/// Puts `declared` namespace declarations in scope, each time in another place of the stanza.
fn every_shape(declared: usize) -> [Content; 7] {
    let crowd_in = |namespace: &str| Content {
        extension: format!("<crowd xmlns='{namespace}'{}/>", declarations(declared - 1)),
        ..Content::default()
    };
    let nested: String = (0..declared)
        .map(|level| format!("<a xmlns='urn:test:{}'>", level % 2))
        .collect();
    [
        on_a_child(declared),
        prefixed_in_a_child(declared),
        crowd_in("urn:test:crowd"),
        crowd_in("http://etherx.jabber.org/streams"),
        Content {
            inherited: declarations(declared - 1),
            extension: "<crowd xmlns='urn:test:crowd'/>".to_owned(),
            ..Content::default()
        },
        Content {
            extension: format!("<p1:crowd{}/>", declarations(declared)),
            ..Content::default()
        },
        Content {
            extension: nested + &"</a>".repeat(declared),
            ..Content::default()
        },
    ]
}

/// Nests 11 elements with an attribute in the stream's namespace, each at another position, so that a copy declares a
/// prefix for every one.
fn with_stream_attributes(declared: usize) -> Content {
    const LEVELS: usize = 11;
    let nested: String = (0..LEVELS)
        .map(|level| {
            let plain: String = (0..level).map(|index| format!(" a{index}=''")).collect();
            format!("<a{plain} stream:a=''>")
        })
        .collect();
    let short: String = (1..declared)
        .map(|index| format!(" xmlns:p{index}='u'"))
        .collect();
    Content {
        extension: format!(
            "<crowd xmlns='urn:test:crowd'{short}>{nested}{}</crowd>",
            "</a>".repeat(LEVELS)
        ),
        ..Content::default()
    }
}

fn send_presence(
    h: &Harness,
    (namespace, from): (&str, &str),
    to: &str,
    joining: bool,
    content: &Content,
) -> Result<(), HandlerError> {
    let muc = if joining {
        format!("<x xmlns='{MUC}'/>")
    } else {
        String::new()
    };
    let Content {
        inherited,
        child,
        inside,
        extension,
    } = content;
    // One child, because the copy repeats the inherited declarations on each, which takes it past its size limit.
    let payload = if extension.is_empty() {
        &format!("<show{child}>away{inside}</show>")
    } else {
        extension
    };
    h.send(from_stream(
        namespace,
        &format!("<presence from='{from}' to='{to}'{inherited}>{muc}{payload}</presence>"),
    ))
}

#[derive(Clone, Copy)]
enum Text {
    Groupchat,
    WithoutBody,
    /// Its content is inside the `<subject/>`, because the room keeps nothing else.
    Subject,
    Private,
}

impl Text {
    /// What [`with_stream_attributes`] may declare in this message.
    fn copy_allowed(self) -> usize {
        // The copy of a `<subject/>` also declares the namespace of the stanza again.
        COPY_ALLOWED - usize::from(matches!(self, Self::Subject))
    }
}

fn send_text(
    h: &Harness,
    (namespace, from): (&str, &str),
    text: Text,
    id: &str,
    content: &Content,
) -> Result<(), HandlerError> {
    let Content {
        inherited,
        child,
        inside,
        extension,
    } = content;
    let (kind, to) = match text {
        Text::Groupchat | Text::WithoutBody | Text::Subject => ("groupchat", ROOM),
        Text::Private => ("chat", THIRDWITCH),
    };
    let children = match text {
        Text::WithoutBody => extension.clone(),
        Text::Subject => format!("<subject{child}>{BODY}{inside}{extension}</subject>"),
        Text::Groupchat | Text::Private => format!("<body{child}>{BODY}{inside}</body>{extension}"),
    };
    h.send(from_stream(
        namespace,
        &format!(
            "<message type='{kind}' from='{from}' to='{to}' id='{id}'{inherited}>{children}</message>"
        ),
    ))
}

fn invite_hecate(h: &Harness, (namespace, from): (&str, &str), content: &Content) {
    let Content {
        inherited,
        child,
        inside,
        extension,
    } = content;
    h.send(from_stream(
        namespace,
        &format!(
            "<message from='{from}' to='{ROOM}' id='invite'{inherited}><x xmlns='{USER_NAMESPACE}'><invite to='{HECATE}'/></x><body{child}>{BODY}{inside}</body>{extension}</message>"
        ),
    ))
    .unwrap();
}

fn leave(h: &Harness, (namespace, from): (&str, &str), content: &str) {
    h.send(from_stream(
        namespace,
        &format!(
            "<presence type='unavailable' from='{from}' to='{HEATHWITCH}'>{content}</presence>"
        ),
    ))
    .unwrap();
}

fn set_role(h: &Harness, nick: &str, role: &str) {
    let item = el("item", ADMIN_NAMESPACE)
        .attr("nick", nick)
        .attr("role", role)
        .child(el("reason", ADMIN_NAMESPACE).text(BODY));
    let query = el("query", ADMIN_NAMESPACE).child(item);
    h.send(iq(IqType::Set, ALICE, ROOM, query)).unwrap();
}

/// A room that shows real addresses, where every occupant may change the subject and invite. Alice and an occupant from
/// another server are in it.
fn open_to_all() -> Harness {
    let h = Harness::new(None);
    open_room(&h);
    let settings = [
        (WHOIS, "anyone"),
        ("muc#roomconfig_changesubject", "1"),
        ("muc#roomconfig_allowinvites", "1"),
    ];
    let settings = settings.map(|(name, value)| field(name, &[value]));
    configure(&h, ALICE, settings.into()).unwrap();
    h.send(join(BOB, THIRDWITCH)).unwrap();
    h.delivered();
    h
}

fn declared_on_a_link(stanza: &RoutedStanza<G>) -> usize {
    let extent = stanza
        .resolve()
        .unwrap()
        .written_extent_as(StanzaNamespace::Server, usize::MAX)
        .unwrap();
    extent.declarations + STREAM_HEADER_NAMESPACE_BINDINGS
}

fn to<'a>(sent: &'a [Out], recipient: &str) -> Vec<&'a str> {
    sent.iter()
        .filter(|out| out.to == recipient)
        .map(|out| out.xml.as_str())
        .collect()
}

/// What each message to `recipient` declares on a link.
fn messages_to(sent: &[RoutedStanza<G>], recipient: &str) -> Vec<usize> {
    sent.iter()
        .filter(|stanza| {
            let view = stanza.resolve().unwrap();
            matches!(view.stanza_type(), StanzaType::Message(_))
                && view.to().unwrap().unwrap().as_str() == recipient
        })
        .map(declared_on_a_link)
        .collect()
}

#[test]
fn every_copy_of_presence_with_all_that_a_client_may_declare_fits_the_next_hop() {
    for sender in [(SERVER, HEATH), (CLIENT, CAROL)] {
        for content in every_shape(ALLOWED) {
            let h = open_to_all();
            send_presence(&h, sender, HEATHWITCH, true, &content).unwrap();
            send_presence(&h, sender, HEATHWITCH, false, &content).unwrap();
            send_presence(&h, sender, SECONDWITCH, false, &content).unwrap();
            set_role(&h, "secondwitch", "visitor");
            h.send(join(HECATE, HECATEWITCH)).unwrap();
            send_presence(&h, sender, HEATHWITCH, true, &content).unwrap();
            set_role(&h, "heath", "none");
            h.poll();

            let routed = h.routed();
            assert!(routed.is_empty(), "{routed:?}");
            let sent = h.outbound.sender.take_stanzas();
            let mut crowded = [0; 2];
            for stanza in &sent {
                let declared = declared_on_a_link(stanza);
                assert!(declared <= WIDEST, "{declared}");
                let view = stanza.resolve().unwrap();
                let recipient = view.to().unwrap().unwrap();
                for (count, reader) in crowded.iter_mut().zip([BOB, HECATE]) {
                    *count += usize::from(recipient.as_str() == reader && declared > ALLOWED);
                }
            }
            assert_eq!(crowded, [5, 2], "{}", content.extension);
        }
    }
}

#[test]
fn presence_past_the_declaration_limit_is_refused_and_changes_nothing() {
    let heath = (SERVER, HEATH);
    let h = open_to_all();
    let at_limit = on_a_child(ALLOWED + 1);
    let over = on_a_child(ALLOWED + 2);

    let result = send_presence(&h, heath, HEATHWITCH, true, &over);
    assert_refused(&h, result, HEATH, REFUSAL);
    for content in every_shape(ALLOWED + 3) {
        let result = send_presence(&h, heath, HEATHWITCH, true, &content);
        assert_refused(&h, result, HEATH, REFUSAL);
    }
    h.send(groupchat(HEATH, ROOM)).unwrap();
    let sent = h.sends();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].to, HEATH);
    assert!(sent[0].xml.contains("type=\"error\""), "{}", sent[0].xml);

    send_presence(&h, heath, HEATHWITCH, true, &at_limit).unwrap();
    assert_eq!(to(&h.delivered(), BOB).len(), 1);
    for occupant in [HEATHWITCH, SECONDWITCH] {
        let result = send_presence(&h, heath, occupant, false, &over);
        assert_refused(&h, result, HEATH, REFUSAL);
        let sent = h.sends();
        assert!(sent.is_empty(), "{sent:?}");
    }
    h.send(join(HECATE, HECATEWITCH)).unwrap();
    let sent = h.delivered();
    let kept = to(&sent, HECATE)
        .into_iter()
        .find(|xml| xml.contains(HEATHWITCH))
        .unwrap();
    assert!(kept.contains(">away</show>"), "{kept}");
}

#[test]
fn a_leave_past_the_declaration_limit_is_accepted_and_keeps_only_its_status_text() {
    let heath = (SERVER, HEATH);
    let h = open_to_all();
    send_presence(&h, heath, HEATHWITCH, true, &on_a_child(0)).unwrap();
    h.delivered();

    let declared = declarations(ALLOWED + 2);
    leave(
        &h,
        heath,
        &format!("<status{declared}>Au revoir</status><crowd xmlns='urn:test:crowd'{declared}/>"),
    );
    let sent = h.delivered();
    let routed = h.routed();
    assert!(routed.is_empty(), "{routed:?}");
    let left = to(&sent, BOB);
    assert_eq!(left.len(), 1, "{sent:?}");
    assert!(left[0].contains("type=\"unavailable\""), "{}", left[0]);
    assert!(
        left[0].contains("<status>Au revoir</status>"),
        "{}",
        left[0]
    );
    assert!(!left[0].contains("urn:test"), "{}", left[0]);
}

#[test]
fn the_limit_applies_to_the_copy_that_the_room_sends() {
    let heath = (SERVER, HEATH);
    let h = open_to_all();
    let over = with_stream_attributes(COPY_ALLOWED + 1);
    let result = send_presence(&h, heath, HEATHWITCH, true, &over);
    assert_refused(&h, result, HEATH, REFUSAL);
    let sent = h.sends();
    assert!(sent.is_empty(), "{sent:?}");

    let content = with_stream_attributes(COPY_ALLOWED);
    send_presence(&h, heath, HEATHWITCH, true, &content).unwrap();
    h.poll();
    let routed = h.routed();
    assert!(routed.is_empty(), "{routed:?}");
    let sent = h.outbound.sender.take_stanzas();
    assert_eq!(sent.iter().map(declared_on_a_link).max(), Some(WIDEST));
}

#[test]
fn every_copy_of_a_message_with_all_that_a_client_may_declare_fits_the_next_hop() {
    for (sender, allowed) in [((SERVER, HEATH), ROOM_ALLOWED), ((CLIENT, CAROL), ALLOWED)] {
        for content in every_shape(allowed) {
            let h = open_to_all();
            h.send(join(sender.1, HEATHWITCH)).unwrap();
            h.delivered();
            for text in [Text::Groupchat, Text::Subject, Text::Private] {
                send_text(&h, sender, text, "m1", &content).unwrap();
            }
            invite_hecate(&h, sender, &content);
            h.send(join(HECATE, HECATEWITCH)).unwrap();
            h.poll();

            let routed = h.routed();
            assert!(routed.is_empty(), "{routed:?}");
            let sent = h.outbound.sender.take_stanzas();
            let live = messages_to(&sent, BOB);
            let kept = messages_to(&sent, HECATE);
            let invited = messages_to(&sent, "hecate@other.example");
            assert_eq!((live.len(), kept.len(), invited.len()), (3, 2, 1));
            for declared in live.into_iter().chain(kept) {
                assert!((ALLOWED..=WIDEST).contains(&declared), "{declared}");
            }
            assert!(invited[0] < ALLOWED, "{}", invited[0]);
        }
    }
}

#[test]
fn a_message_past_the_declaration_limit_is_refused_and_changes_nothing() {
    for sender in [(SERVER, HEATH), (CLIENT, CAROL)] {
        let h = open_to_all();
        h.send(join(sender.1, HEATHWITCH)).unwrap();
        for text in [Text::Groupchat, Text::Subject] {
            send_text(&h, sender, text, "kept", &on_a_child(0)).unwrap();
        }
        h.delivered();
        let pending = h.service_queued_bytes();

        for text in [Text::Groupchat, Text::Subject] {
            let in_copy = with_stream_attributes(text.copy_allowed() + 1);
            for content in every_shape(ROOM_ALLOWED + 1).into_iter().chain([in_copy]) {
                let result = send_text(&h, sender, text, "over", &content);
                assert_eq!(h.service_queued_bytes(), pending);
                assert_policy_violation(&h, result, sender.1, "over");
                let sent = h.sends();
                assert!(sent.is_empty(), "{sent:?}");
            }
        }

        h.send(join(HECATE, HECATEWITCH)).unwrap();
        let sent = h.delivered();
        let kept: Vec<&str> = to(&sent, HECATE)
            .into_iter()
            .filter(|xml| xml.starts_with("<message"))
            .collect();
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert!(kept[0].contains("id=\"kept\""), "{}", kept[0]);
        assert!(kept[1].contains("<subject"), "{}", kept[1]);
        for xml in kept {
            assert!(xml.contains(BODY), "{xml}");
            assert!(!xml.contains("urn:test"), "{xml}");
        }
    }
}

#[test]
fn the_limit_applies_to_the_copy_of_a_message_that_the_room_keeps() {
    for sender in [(SERVER, HEATH), (CLIENT, CAROL)] {
        let h = open_to_all();
        h.send(join(sender.1, HEATHWITCH)).unwrap();
        h.delivered();
        for text in [Text::Groupchat, Text::Subject] {
            let content = with_stream_attributes(text.copy_allowed());
            send_text(&h, sender, text, "m1", &content).unwrap();
        }
        h.send(join(HECATE, HECATEWITCH)).unwrap();
        h.poll();
        let routed = h.routed();
        assert!(routed.is_empty(), "{routed:?}");
        let sent = h.outbound.sender.take_stanzas();
        assert_eq!(messages_to(&sent, BOB).len(), 2);
        assert_eq!(messages_to(&sent, HECATE), [WIDEST; 2]);
    }
}

#[test]
fn a_message_that_the_room_does_not_keep_is_limited_only_as_it_arrives() {
    let heath = (SERVER, HEATH);
    let content = with_stream_attributes(COPY_ALLOWED + 1);
    let without_history = Harness::new(Some("max_history_messages = 0"));
    open_room(&without_history);
    without_history.send(join(BOB, THIRDWITCH)).unwrap();
    for (h, text) in [
        (open_to_all(), Text::Private),
        (open_to_all(), Text::WithoutBody),
        (without_history, Text::Groupchat),
    ] {
        h.send(join(HEATH, HEATHWITCH)).unwrap();
        h.delivered();
        send_text(&h, heath, text, "m1", &content).unwrap();
        h.poll();
        let routed = h.routed();
        assert!(routed.is_empty(), "{routed:?}");
        let sent = h.outbound.sender.take_stanzas();
        let live = messages_to(&sent, BOB);
        assert_eq!(live.len(), 1);
        assert!(live[0] <= WIDEST, "{}", live[0]);
    }
}

#[test]
fn a_stored_subject_at_the_declaration_limit_fits_the_next_hop_after_a_restart() {
    let alice = (CLIENT, ALICE);
    for (content, over) in [
        (
            prefixed_in_a_child(ALLOWED),
            prefixed_in_a_child(ALLOWED + 1),
        ),
        (
            with_stream_attributes(Text::Subject.copy_allowed()),
            with_stream_attributes(Text::Subject.copy_allowed() + 1),
        ),
    ] {
        let h = Harness::new(None);
        persistent_room(&h, ALICE, "room");
        send_text(&h, alice, Text::Subject, "m1", &content).unwrap();
        h.sends_until_one_to(ALICE);
        let stored = h.stored(SERVICE);
        let result = send_text(&h, alice, Text::Subject, "over", &over);
        assert_policy_violation(&h, result, ALICE, "over");
        h.poll();
        assert_eq!(h.stored(SERVICE), stored);

        let h = h.restarted(None).unwrap();
        h.send(join(HECATE, HECATEWITCH)).unwrap();
        h.poll();
        let routed = h.routed();
        assert!(routed.is_empty(), "{routed:?}");
        let sent = h.outbound.sender.take_stanzas();
        assert_eq!(messages_to(&sent, HECATE), [WIDEST]);
    }
}
