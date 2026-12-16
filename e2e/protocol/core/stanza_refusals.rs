// SPDX-License-Identifier: Apache-2.0

use std::net::Ipv4Addr;

use lonewolf_xmpp::parser::{INGRESS_STANZA_ELEMENTS, MAX_STANZA_ELEMENTS};

use crate::support::component::ComponentClient;
use crate::support::federation::peer::{self, RawS2sListener, RawS2sPeer};
use crate::support::federation::single::{SingleServer, authenticated, encrypted};
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier, declarations};

const ALICE: &str = "alice@a.test/desk";
const COMPONENT: &str = "rooms.a.test";
const CONFERENCE: &str = "conference.a.test";
const SECRET: &str = "component-test-secret-0001";
const INVALID: &str = "\u{2665}@a.test";
const POLICY_VIOLATION: &str = "<error type='wait'><policy-violation xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request violates a server policy. Change the request before retrying.</text></error>";
const BAD_REQUEST: &str = "<error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>";
const JID_MALFORMED: &str = "<error type='modify'><jid-malformed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>An address is invalid. Use a valid XMPP address.</text></error>";

enum Stream {
    Server(RawS2sPeer),
    Component(ComponentClient),
}

/// An authenticated stream that the users of `domain` share.
struct SharedStream {
    domain: &'static str,
    namespace: &'static str,
    stream: Stream,
    /// The link that carries the replies, if the stream has one direction.
    replies: Option<RawS2sPeer>,
}

impl SharedStream {
    fn server(domain: &'static str, stream: RawS2sPeer, replies: Option<RawS2sPeer>) -> Self {
        Self {
            domain,
            namespace: "jabber:server",
            stream: Stream::Server(stream),
            replies,
        }
    }

    fn send(&mut self, xml: &str) -> TestResult {
        match &mut self.stream {
            Stream::Server(peer) => peer.send(xml),
            Stream::Component(component) => component.send(xml),
        }
    }

    fn receive(&mut self) -> TestResult<Element> {
        if let Some(replies) = &mut self.replies {
            return replies.receive();
        }
        match &mut self.stream {
            Stream::Server(peer) => peer.receive(),
            Stream::Component(component) => component.receive(),
        }
    }

    fn expect_refusal(&mut self, kind: &str, from: &str, id: &str, error: &str) -> TestResult {
        self.receive()?.assert_xml(&format!(
            "<{kind} xmlns='{}' type='error' from='{from}' to='bob@{}/phone' id='{id}'>{error}</{kind}>",
            self.namespace, self.domain
        ))
    }

    /// Sends a message from another user of the stream, which is the next stanza that Alice gets.
    fn expect_the_next_stanza_to_arrive(&mut self, alice: &mut Client) -> TestResult {
        let from = format!("carol@{}/tablet", self.domain);
        self.send(&format!(
            "<message type='chat' from='{from}' to='{ALICE}' id='next'><body>hi</body></message>"
        ))?;
        alice.expect_xml(&format!(
            "<message xmlns='jabber:client' type='chat' from='{from}' to='{ALICE}' id='next'><body>hi</body></message>"
        ))
    }

    fn expect_stream_error(mut self, condition: &str) -> TestResult {
        match &mut self.stream {
            Stream::Server(peer) => peer.expect_stream_error(condition),
            Stream::Component(component) => expect_component_error(component, condition),
        }
    }

    /// Expects the error for content after which the server cannot read the footer of the sender.
    fn expect_terminal_stream_error(mut self, condition: &str) -> TestResult {
        match &mut self.stream {
            Stream::Server(peer) => peer.expect_terminal_stream_error(condition),
            Stream::Component(component) => expect_component_error(component, condition),
        }
    }

    fn close(&mut self) -> TestResult {
        if let Some(replies) = &mut self.replies {
            replies.close()?;
        }
        match &mut self.stream {
            Stream::Server(peer) => peer.close(),
            Stream::Component(component) => component.close(),
        }
    }
}

fn expect_component_error(component: &mut ComponentClient, condition: &str) -> TestResult {
    component.expect_stream_error(condition)?;
    component.expect_footer()?;
    component.send("</stream:stream>")?;
    component.expect_eof()
}

fn start(limits: &str) -> TestResult<(SingleServer, Client)> {
    let mut fixture = SingleServer::start_bidirectional_with_services(
        &format!(
            "[[components.listeners]]\naddress='127.0.0.1:0'\n[components.domains.'{COMPONENT}']\nsecret='{SECRET}'\n{limits}"
        ),
        "'ping', 'muc'",
        &[COMPONENT, CONFERENCE],
    )?;
    fixture.suite.use_default_stanza_pool()?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    Ok((fixture, alice))
}

/// Connects the component once the server has released its previous connection.
fn component(fixture: &SingleServer) -> TestResult<SharedStream> {
    fixture
        .suite
        .wait_for_metric("lonewolf_component_connections 0")?;
    Ok(SharedStream {
        domain: COMPONENT,
        namespace: "jabber:component:accept",
        stream: Stream::Component(ComponentClient::authenticated(
            &fixture.suite,
            COMPONENT,
            SECRET,
        )?),
        replies: None,
    })
}

/// Accepts the link that the server opens to `domain` for a message from Alice.
fn accept_link(
    fixture: &SingleServer,
    alice: &mut Client,
    domain: &str,
    bidirectional: bool,
) -> TestResult<RawS2sPeer> {
    let listener = RawS2sListener::bind()?;
    let host = format!("server.{domain}");
    fixture
        .dns
        .srv(domain, &[(0, 0, listener.address()?.port(), &host)]);
    fixture.dns.a(&host, Ipv4Addr::LOCALHOST);
    let identity = fixture
        .ca
        .server(fixture.directory.path(), domain, &[domain])?;
    let config = peer::server_config(&fixture.ca, identity, "a.test")?;
    alice.send(&format!(
        "<message type='chat' to='bob@{domain}/phone' id='open'/>"
    ))?;
    let mut link = if bidirectional {
        let (link, requested) = listener.accept_offering_bidi(domain, "a.test", config)?;
        assert!(requested);
        link
    } else {
        listener.accept(domain, "a.test", config, true)?
    };
    assert_eq!(link.receive()?.attribute("id"), Some("open"));
    Ok(link)
}

/// Opens a stream from `c.test` that carries stanzas only to the server.
fn one_way(fixture: &SingleServer) -> TestResult<RawS2sPeer> {
    connect(fixture, "a.test", false)
}

/// Opens a stream from `c.test` to a domain of the server.
fn connect(fixture: &SingleServer, to: &str, bidirectional: bool) -> TestResult<RawS2sPeer> {
    let mut stream = RawS2sPeer::connect(fixture.suite.s2s_addresses()?[0], "c.test", to)?;
    stream.expect_starttls_features()?;
    let identity = fixture
        .ca
        .server(fixture.directory.path(), "c-client", &["c.test"])?;
    let mut stream = stream.start_tls(peer::client_config(&fixture.ca, identity)?)?;
    stream.expect_external_and_bidi_offered()?;
    if bidirectional {
        stream.request_bidi()?;
    }
    stream.auth_external(Some("c.test"))?;
    stream.expect_sasl_success()?;
    stream.restart("c.test", to)
}

/// Opens every kind of stream that many users share.
fn shared_streams(fixture: &SingleServer, alice: &mut Client) -> TestResult<[SharedStream; 4]> {
    Ok([
        SharedStream::server("b.test", authenticated(fixture)?, None),
        SharedStream::server(
            "c.test",
            one_way(fixture)?,
            Some(accept_link(fixture, alice, "c.test", false)?),
        ),
        SharedStream::server("d.test", accept_link(fixture, alice, "d.test", true)?, None),
        component(fixture)?,
    ])
}

fn attributes(count: usize) -> String {
    (0..count).map(|index| format!(" a{index}=''")).collect()
}

/// Attributes of the root and content, for a stanza that exceeds one limit.
fn excesses() -> [(&'static str, String, String); 7] {
    [
        ("root attributes", attributes(257), String::new()),
        (
            "attributes",
            String::new(),
            format!("<a{}/>", attributes(257)),
        ),
        (
            "declarations",
            String::new(),
            format!("<a{}/>", declarations(80)),
        ),
        (
            "depth",
            String::new(),
            format!("{}{}", "<a>".repeat(130), "</a>".repeat(130)),
        ),
        (
            "elements",
            String::new(),
            format!(
                "<x xmlns='urn:x'>{}</x>",
                "<a/>".repeat(MAX_STANZA_ELEMENTS - 1)
            ),
        ),
        (
            "memory",
            String::new(),
            format!(
                "<x xmlns='urn:x'>{}</x>",
                format!("<a{}/>", attributes(129)).repeat(180)
            ),
        ),
        (
            "memory of the conversion",
            String::new(),
            format!("<x>{}</x>", "<a>t</a>t".repeat(16_000)),
        ),
    ]
}

#[test]
fn stanzas_over_a_limit_get_a_policy_violation_and_the_stream_keeps_delivering() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    for mut stream in shared_streams(&fixture, &mut alice)? {
        for (name, root, content) in excesses() {
            let from = format!("bob@{}/phone", stream.domain);
            for (kind, stanza_type) in [
                ("message", "chat"),
                ("message", "error"),
                ("iq", "result"),
                ("iq", "get"),
            ] {
                stream.send(&format!(
                    "<{kind} type='{stanza_type}' from='{from}' to='{ALICE}' id='{name}'{root}>{content}</{kind}>"
                ))?;
            }
            stream.expect_refusal("message", ALICE, name, POLICY_VIOLATION)?;
            stream.expect_refusal("iq", ALICE, name, POLICY_VIOLATION)?;
            stream.expect_the_next_stanza_to_arrive(&mut alice)?;
        }
        stream.close()?;
    }
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_component_stanza_with_an_invalid_address_never_closes_the_stream() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let mut stream = component(&fixture)?;
    for root in ["", &attributes(257)] {
        for (kind, stanza_type, from, to) in [
            ("message", "chat", "bob", INVALID),
            ("message", "chat", "\u{2665}", ALICE),
            ("iq", "get", "\u{2665}", INVALID),
            ("message", "error", "bob", INVALID),
            ("iq", "result", "bob", INVALID),
            ("presence", "unavailable", "bob", INVALID),
            ("iq", "get", "bob", INVALID),
        ] {
            stream.send(&format!(
                "<{kind} type='{stanza_type}' from='{from}@{COMPONENT}/phone' to='{to}' id='address'{root}><x xmlns='urn:x'/></{kind}>"
            ))?;
        }
        stream.expect_refusal("message", "a.test", "address", JID_MALFORMED)?;
        stream.expect_refusal("iq", "a.test", "address", JID_MALFORMED)?;
        stream.expect_the_next_stanza_to_arrive(&mut alice)?;
    }
    stream.close()?;
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn an_invalid_address_closes_the_stream_of_another_server() -> TestResult {
    let (mut fixture, mut alice) =
        start("[limits.s2s]\nconnection_attempts_per_ip={per_second=1000,burst=1000}")?;
    let root = attributes(257);
    let mut closed = 0;
    for (root, content) in [("", ""), ("", "text"), (root.as_str(), "")] {
        for (kind, stanza_type) in [
            ("message", "type='chat'"),
            ("message", "type='error'"),
            ("presence", ""),
            ("presence", "type='unavailable'"),
            ("iq", "type='get'"),
            ("iq", "type='result'"),
        ] {
            for (from, to) in [("bob", INVALID), ("\u{2665}", ALICE), ("\u{2665}", INVALID)] {
                for domain in ["b.test", "c.test"] {
                    let mut peer = if domain == "b.test" {
                        authenticated(&fixture)?
                    } else {
                        one_way(&fixture)?
                    };
                    peer.send(&format!(
                        "<{kind} {stanza_type} from='{from}@{domain}/phone' to='{to}' id='address'{root}>{content}</{kind}>"
                    ))?;
                    peer.expect_stream_error("improper-addressing")?;
                    closed += 1;
                }
            }
        }
    }
    let metrics = fixture.suite.wait_for_metric(&format!(
        "lonewolf_s2s_streams_closed_total{{direction=\"inbound\",outcome=\"improper_addressing\"}} {closed}"
    ))?;
    assert_no_stanza_was_received(&metrics);
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn an_invalid_address_closes_a_bidirectional_stream_that_the_server_opened() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let root = attributes(257);
    for (domain, kind, from, to, root) in [
        ("b.test", "message", "bob", INVALID, ""),
        ("c.test", "presence", "\u{2665}", ALICE, ""),
        ("d.test", "iq", "\u{2665}", INVALID, root.as_str()),
    ] {
        let mut peer = accept_link(&fixture, &mut alice, domain, true)?;
        peer.send(&format!(
            "<{kind} from='{from}@{domain}/phone' to='{to}' id='address' type='error'{root}/>"
        ))?;
        peer.expect_stream_error("improper-addressing")?;
    }
    let metrics = fixture.suite.wait_for_metric(
        "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"improper_addressing\"} 3",
    )?;
    assert_no_stanza_was_received(&metrics);
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

fn assert_no_stanza_was_received(metrics: &str) {
    for name in ["stanzas_received", "bidi_stanzas_received"] {
        let series = format!("lonewolf_s2s_{name}_total{{");
        assert!(!metrics.contains(&series), "{metrics}");
    }
}

/// Attributes of the root and content, for a stanza that gets `error`.
struct Refusal {
    name: &'static str,
    root: String,
    content: String,
    error: &'static str,
}

impl SharedStream {
    fn refusals(&self) -> Vec<Refusal> {
        let foreign = if self.namespace == "jabber:server" {
            "jabber:component:accept"
        } else {
            "jabber:server"
        };
        excesses()
            .into_iter()
            .filter(|(name, ..)| ["root attributes", "depth"].contains(name))
            .map(|(name, root, content)| Refusal {
                name,
                root,
                content,
                error: POLICY_VIOLATION,
            })
            .chain(
                [
                    ("text", "text".to_owned()),
                    ("error", "<error/>".to_owned()),
                    (
                        "foreign namespace",
                        format!("<show xmlns='{foreign}'>away</show>"),
                    ),
                    (
                        "prefix",
                        "<c:show xmlns:c='jabber:client'>away</c:show>".to_owned(),
                    ),
                ]
                .map(|(name, content)| Refusal {
                    name,
                    root: String::new(),
                    content,
                    error: BAD_REQUEST,
                }),
            )
            .collect()
    }

    fn send_refused_presence(&mut self, to: &str, refusal: &Refusal) -> TestResult {
        let Refusal {
            name,
            root,
            content,
            ..
        } = refusal;
        for stanza_type in PRESENCE_TYPES {
            self.send(&format!(
                "<presence {stanza_type} from='bob@{}/phone' to='{to}' id='{name}'{root}>{content}</presence>",
                self.domain
            ))?;
        }
        self.send(&format!(
            "<presence type='error' from='bob@{}/phone' to='{to}' id='{name}'>text</presence>",
            self.domain
        ))
    }

    /// Expects the error for an IQ request as the only answer so far.
    fn expect_no_other_reply(&mut self, to: &str) -> TestResult {
        self.send(&format!(
            "<iq type='get' from='bob@{}/phone' to='{to}' id='marker'{}/>",
            self.domain,
            attributes(257)
        ))?;
        self.expect_refusal("iq", to, "marker", POLICY_VIOLATION)
    }
}

const PRESENCE_TYPES: [&str; 4] = ["", "type='unavailable'", "type='subscribe'", "type='probe'"];

#[test]
fn a_refused_presence_to_anyone_but_a_service_of_the_server_gets_no_reply() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let in_component = format!("room@{COMPONENT}/nick");
    let server = SharedStream::server("c.test", connect(&fixture, "a.test", true)?, None);
    let to_component = SharedStream::server("c.test", connect(&fixture, COMPONENT, true)?, None);
    for (mut stream, recipients) in [
        (server, &[ALICE, "a.test"][..]),
        (to_component, &[in_component.as_str()]),
        (
            component(&fixture)?,
            &[ALICE, "a.test", in_component.as_str()],
        ),
    ] {
        for to in recipients {
            for refusal in stream.refusals() {
                stream.send_refused_presence(to, &refusal)?;
                stream.expect_no_other_reply(to)?;
            }
        }
        barrier(&mut alice)?;
        stream.close()?;
    }
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_refused_presence_to_a_room_of_the_server_gets_an_error() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let room = format!("room@{CONFERENCE}/nick");
    for mut stream in [
        SharedStream::server("c.test", connect(&fixture, CONFERENCE, true)?, None),
        component(&fixture)?,
    ] {
        for refusal in stream.refusals() {
            stream.send_refused_presence(&room, &refusal)?;
            for _ in PRESENCE_TYPES {
                stream.expect_refusal("presence", &room, refusal.name, refusal.error)?;
            }
            stream.expect_no_other_reply(&room)?;
        }
        stream.close()?;
    }
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_user_stays_in_a_remote_room_whose_server_sends_a_refused_presence_of_another_occupant()
-> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let mut room = SharedStream::server("b.test", authenticated(&fixture)?, None);
    alice.send("<presence to='room@b.test/firstwitch'><x xmlns='http://jabber.org/protocol/muc'/></presence>")?;
    room.receive()?.assert_xml(&format!("<presence xmlns='jabber:server' from='{ALICE}' to='room@b.test/firstwitch'><x xmlns='http://jabber.org/protocol/muc'/></presence>"))?;
    room.send(&format!("<presence from='room@b.test/firstwitch' to='{ALICE}'><x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/><status code='110'/></x></presence>"))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' from='room@b.test/firstwitch' to='{ALICE}'><x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/><status code='110'/></x></presence>"))?;

    for (_, root, content) in
        excesses()
            .into_iter()
            .chain([("error", String::new(), "<error/>".to_owned())])
    {
        room.send(&format!("<presence from='room@b.test/secondwitch' to='{ALICE}'{root}>{content}<x xmlns='http://jabber.org/protocol/muc#user'><item affiliation='none' role='participant'/></x></presence>"))?;
        room.send(&format!("<message type='groupchat' from='room@b.test/secondwitch' to='{ALICE}'><body>hi</body></message>"))?;
        alice.expect_xml(&format!("<message xmlns='jabber:client' type='groupchat' from='room@b.test/secondwitch' to='{ALICE}'><body>hi</body></message>"))?;
        alice.send("<message type='groupchat' to='room@b.test'><body>hi</body></message>")?;
        room.receive()?.assert_xml(&format!("<message xmlns='jabber:server' type='groupchat' from='{ALICE}' to='room@b.test'><body>hi</body></message>"))?;
    }
    alice.close()?;
    room.receive()?.assert_xml(&format!("<presence xmlns='jabber:server' type='unavailable' from='{ALICE}' to='room@b.test/firstwitch'/>"))?;
    room.close()?;
    fixture.stop()
}

const SMALL_STANZAS: &str = "[limits.s2s]\nmax_stanza_bytes=10000\n[limits.components]\nmax_stanza_bytes=10000\nconnection_attempts_per_ip={per_second=100,burst=100}";

#[test]
fn address_violations_close_the_stream_even_in_a_stanza_over_a_limit() -> TestResult {
    let (mut fixture, mut alice) = start(SMALL_STANZAS)?;
    let root = attributes(257);
    let depth = format!("{}{}", "<a>".repeat(130), "</a>".repeat(130));
    for (root, content) in [(root.as_str(), ""), ("", depth.as_str())] {
        for (domain, to) in [("b.test", ALICE), (COMPONENT, ALICE), (COMPONENT, INVALID)] {
            let mut stream = if domain == COMPONENT {
                component(&fixture)?
            } else {
                SharedStream::server(domain, authenticated(&fixture)?, None)
            };
            stream.send(&format!(
                "<message from='bob@e.test/phone' to='{to}'{root}>{content}</message>"
            ))?;
            stream.expect_stream_error("invalid-from")?;
        }
        let mut peer = authenticated(&fixture)?;
        peer.send(&format!(
            "<message from='bob@b.test/phone' to='alice@e.test'{root}>{content}</message>"
        ))?;
        peer.expect_stream_error("host-unknown")?;
    }
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn malformed_restricted_or_oversized_content_closes_the_stream_even_after_an_excess() -> TestResult
{
    let (mut fixture, mut alice) = start(SMALL_STANZAS)?;
    let root = attributes(257);
    let oversized = format!("<body>{}</body>", "x".repeat(10_000));
    for (content, condition) in [
        ("<body></wrong>", "not-well-formed"),
        ("<!-- -->", "restricted-xml"),
        ("&unknown;", "restricted-xml"),
        (&oversized, "policy-violation"),
    ] {
        for mut stream in [
            SharedStream::server("b.test", authenticated(&fixture)?, None),
            component(&fixture)?,
        ] {
            let from = format!("bob@{}/phone", stream.domain);
            stream.send(&format!(
                "<message from='{from}' to='{ALICE}'{root}>{content}</message>"
            ))?;
            stream.expect_terminal_stream_error(condition)?;
        }
    }
    for mut stream in [
        SharedStream::server("b.test", authenticated(&fixture)?, None),
        component(&fixture)?,
    ] {
        stream.send(&format!("<unknown{root}/>"))?;
        stream.expect_terminal_stream_error("policy-violation")?;
    }
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_stanza_over_a_limit_closes_the_stream_before_authentication() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let root = attributes(257);
    let mut peer = encrypted(&fixture)?;
    peer.send(&format!(
        "<message from='bob@b.test/phone' to='{ALICE}'{root}/>"
    ))?;
    peer.expect_terminal_stream_error("policy-violation")?;
    let mut component = ComponentClient::connect(fixture.suite.component_address(0)?)?;
    component.open(COMPONENT, None)?;
    component.send(&format!(
        "<message from='bob@{COMPONENT}/phone' to='{ALICE}'{root}/>"
    ))?;
    expect_component_error(&mut component, "policy-violation")?;
    alice.close()?;
    fixture.stop()
}

/// A message with `elements` elements, including itself.
fn counted(to: &str, id: &str, elements: usize) -> String {
    format!(
        "<message type='chat' to='{to}' id='{id}'><x xmlns='urn:x'>{}</x></message>",
        "<a/>".repeat(elements - 2)
    )
}

#[test]
fn a_client_over_the_element_limit_loses_only_its_own_stream() -> TestResult {
    let mut suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut sender = suite.connect("alice", PASSWORD, "tablet")?;
    sender.send(&counted(
        "alice@localhost/desk",
        "largest",
        INGRESS_STANZA_ELEMENTS,
    ))?;
    let largest = alice.receive()?;
    assert_eq!(largest.attribute("id"), Some("largest"));
    assert_eq!(
        largest.child("urn:x", "x")?.children.len(),
        INGRESS_STANZA_ELEMENTS - 2
    );
    sender.send(&counted(
        "alice@localhost/desk",
        "excess",
        INGRESS_STANZA_ELEMENTS + 1,
    ))?;
    sender.expect_stream_error("policy-violation")?;
    barrier(&mut alice)?;
    alice.close()?;
    suite.stop()
}

#[test]
fn the_largest_stanzas_of_a_client_cross_a_link_that_keeps_delivering() -> TestResult {
    for bidirectional in [None, Some(false)] {
        let mut pair = FederatedPair::start(
            "a.test",
            "b.test",
            PairOptions {
                a_bidirectional: bidirectional,
                b_bidirectional: bidirectional,
                ..PairOptions::default()
            },
        )?;
        pair.use_default_stanza_pools()?;
        pair.a.create_account("alice", PASSWORD)?;
        pair.a.create_account("carol", PASSWORD)?;
        pair.b.create_account("bob", PASSWORD)?;
        let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
        let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
        let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;

        alice.send(&counted(
            "bob@b.test/phone",
            "largest",
            INGRESS_STANZA_ELEMENTS,
        ))?;
        barrier(&mut alice)?;
        carol.send(
            "<message type='chat' to='bob@b.test/phone' id='first'><body>hi</body></message>",
        )?;
        let largest = bob.receive()?;
        assert_eq!(largest.attribute("id"), Some("largest"));
        assert_eq!(
            largest.child("urn:x", "x")?.children.len(),
            INGRESS_STANZA_ELEMENTS - 2
        );
        assert_eq!(bob.receive()?.attribute("id"), Some("first"));
        alice.send(&format!(
            "<message type='chat' to='bob@b.test/phone' id='unconvertible'><x>{}</x></message>",
            "<a>t</a>t".repeat(16_000)
        ))?;
        alice.send("<iq type='get' id='handled'><query xmlns='urn:test'/></iq>")?;
        let mut replies = vec![alice.receive()?];
        carol.send(
            "<message type='chat' to='bob@b.test/phone' id='second'><body>hi</body></message>",
        )?;
        assert_eq!(bob.receive()?.attribute("id"), Some("second"));
        replies.push(alice.receive()?);
        replies
            .iter()
            .find(|reply| reply.attribute("id") == Some("unconvertible"))
            .ok_or("missing refusal")?
            .assert_xml(&format!("<message xmlns='jabber:client' type='error' from='bob@b.test/phone' to='{ALICE}' id='unconvertible' xml:lang='en'>{POLICY_VIOLATION}</message>"))?;

        for client in [&mut alice, &mut carol, &mut bob] {
            barrier(client)?;
        }
        alice.close()?;
        carol.close()?;
        bob.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn an_error_repeats_the_stanza_only_if_the_copy_fits_the_memory_limit() -> TestResult {
    let (mut fixture, mut alice) = start("")?;
    let unavailable = "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>";
    for mut stream in shared_streams(&fixture, &mut alice)? {
        for (id, children, repeated) in [
            ("small", 1, "<a xmlns='urn:x' a='' b=''/>"),
            ("large", INGRESS_STANZA_ELEMENTS - 1, ""),
        ] {
            stream.send(&format!(
                "<message type='groupchat' from='bob@{}/phone' to='alice@a.test' id='{id}' xmlns:x='urn:x'>{}</message>",
                stream.domain,
                "<x:a a='' b=''/>".repeat(children)
            ))?;
            stream.expect_refusal(
                "message",
                "alice@a.test",
                id,
                &format!("{repeated}{unavailable}"),
            )?;
            stream.expect_the_next_stanza_to_arrive(&mut alice)?;
        }
        stream.close()?;
    }
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}
