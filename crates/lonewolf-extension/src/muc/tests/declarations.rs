// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::parser::{
    INGRESS_NAMESPACE_BINDINGS, MAX_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS,
};
use lonewolf_xmpp::stanza::{IqType, RoutedStanza, StanzaNamespace};

use super::config::{WHOIS, configure, field};
use super::rooms::{
    ALICE, BODY, CAROL, CLIENT, HEATH, HEATHWITCH, MUC, ROOM, SECONDWITCH, THIRDWITCH,
    assert_refused, groupchat, iq, join, open_room,
};
use super::support::{G, Harness, Out, el, from_stream};
use crate::delivery::HandlerError;
use crate::muc::ADMIN_NAMESPACE;
use crate::tests::declarations;

const SERVER: &str = "jabber:server";
const BOB: &str = "bob@other.example/phone";
const HECATE: &str = "hecate@other.example/desk";
const HECATEWITCH: &str = "room@conference.localhost/hecate";
const ALLOWED: usize = INGRESS_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;
const REFUSAL: (&str, &str) = ("modify", "not-acceptable");

struct Content {
    /// Declarations on the presence itself.
    inherited: String,
    xml: String,
}

fn show(declared: usize) -> Content {
    Content {
        inherited: String::new(),
        xml: format!("<show{}>away</show>", declarations(declared)),
    }
}

/// Puts `declared` namespace declarations in scope, each time in another place of the presence.
fn every_shape(declared: usize) -> [Content; 5] {
    let crowd = |namespace: &str| Content {
        inherited: String::new(),
        xml: format!("<crowd xmlns='{namespace}'{}/>", declarations(declared - 1)),
    };
    let nested: String = (0..declared)
        .map(|level| format!("<a xmlns='urn:test:{}'>", level % 2))
        .collect();
    [
        show(declared),
        crowd("urn:test:crowd"),
        crowd("http://etherx.jabber.org/streams"),
        Content {
            inherited: declarations(declared - 1),
            xml: "<crowd xmlns='urn:test:crowd'/>".to_owned(),
        },
        Content {
            inherited: String::new(),
            xml: nested + &"</a>".repeat(declared),
        },
    ]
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
    let Content { inherited, xml } = content;
    h.send(from_stream(
        namespace,
        &format!("<presence from='{from}' to='{to}'{inherited}>{muc}{xml}</presence>"),
    ))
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

/// A room that shows real addresses, with Alice and an occupant from another server in it.
fn open_to_all() -> Harness {
    let h = Harness::new(None);
    open_room(&h);
    configure(&h, ALICE, vec![field(WHOIS, &["anyone"])]).unwrap();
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

            assert!(h.routed().is_empty(), "{}", content.xml);
            let sent = h.outbound.sender.take_stanzas();
            let mut crowded = [0; 2];
            for stanza in &sent {
                let declared = declared_on_a_link(stanza);
                assert!(declared <= MAX_NAMESPACE_BINDINGS, "{declared}");
                let view = stanza.resolve().unwrap();
                let recipient = view.to().unwrap().unwrap();
                for (count, reader) in crowded.iter_mut().zip([BOB, HECATE]) {
                    *count += usize::from(recipient.as_str() == reader && declared > ALLOWED);
                }
            }
            assert_eq!(crowded, [5, 2], "{}", content.xml);
        }
    }
}

#[test]
fn presence_past_the_declaration_limit_is_refused_and_changes_nothing() {
    let heath = (SERVER, HEATH);
    let h = open_to_all();
    let over = show(ALLOWED + 1);

    let result = send_presence(&h, heath, HEATHWITCH, true, &over);
    assert_refused(&h, result, HEATH, REFUSAL);
    for content in every_shape(ALLOWED + 2) {
        let result = send_presence(&h, heath, HEATHWITCH, true, &content);
        assert_refused(&h, result, HEATH, REFUSAL);
    }
    h.send(groupchat(HEATH, ROOM)).unwrap();
    let sent = h.sends();
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert_eq!(sent[0].to, HEATH);
    assert!(sent[0].xml.contains("type=\"error\""), "{}", sent[0].xml);

    send_presence(&h, heath, HEATHWITCH, true, &show(ALLOWED)).unwrap();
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
    send_presence(&h, heath, HEATHWITCH, true, &show(0)).unwrap();
    h.delivered();

    let declared = declarations(ALLOWED + 1);
    leave(
        &h,
        heath,
        &format!("<status{declared}>Au revoir</status><crowd xmlns='urn:test:crowd'{declared}/>"),
    );
    let sent = h.delivered();
    assert!(h.routed().is_empty());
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
    let crowd = |prefixes: usize| {
        let prefixes: String = (0..prefixes)
            .map(|index| format!(" xmlns:p{index}='u'"))
            .collect();
        let nested: String = (0..11)
            .map(|level| {
                let plain: String = (0..level).map(|index| format!(" a{index}=''")).collect();
                format!("<a{plain} stream:a=''>")
            })
            .collect();
        Content {
            inherited: String::new(),
            xml: format!(
                "<crowd xmlns='urn:x'{prefixes}>{nested}{}</crowd>",
                "</a>".repeat(11)
            ),
        }
    };
    let h = open_to_all();
    let result = send_presence(&h, heath, HEATHWITCH, true, &crowd(50));
    assert_refused(&h, result, HEATH, REFUSAL);
    let sent = h.sends();
    assert!(sent.is_empty(), "{sent:?}");

    send_presence(&h, heath, HEATHWITCH, true, &crowd(40)).unwrap();
    h.poll();
    assert!(h.routed().is_empty());
    let sent = h.outbound.sender.take_stanzas();
    let widest = sent.iter().map(declared_on_a_link).max();
    assert!(
        widest.is_some_and(|declared| (ALLOWED..=MAX_NAMESPACE_BINDINGS).contains(&declared)),
        "{widest:?}"
    );
}
