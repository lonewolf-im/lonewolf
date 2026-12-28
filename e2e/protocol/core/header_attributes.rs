// SPDX-License-Identifier: Apache-2.0

use crate::support::component::ComponentClient;
use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, encrypted};
use crate::support::xml::{Element, STREAM_NAMESPACE};
use crate::support::{Client, PASSWORD, TestResult};

const DECLARATIONS: &str = "xmlns:used='urn:used' xmlns:unused='urn:unused'";
const COMPONENT: &str = "rooms.a.test";
const SECRET: &str = "component-test-secret-0001";
const STANZA_ERRORS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
/// The most bytes that a stanza can declare from its stream header.
const DECLARATION_LIMIT: usize = 512;

trait Stream {
    fn send(&mut self, xml: &str) -> TestResult;
    fn receive(&mut self) -> TestResult<Element>;
}

impl Stream for RawS2sPeer {
    fn send(&mut self, xml: &str) -> TestResult {
        Self::send(self, xml)
    }

    fn receive(&mut self) -> TestResult<Element> {
        Self::receive(self)
    }
}

impl Stream for ComponentClient {
    fn send(&mut self, xml: &str) -> TestResult {
        Self::send(self, xml)
    }

    fn receive(&mut self) -> TestResult<Element> {
        Self::receive(self)
    }
}

impl Stream for Client {
    fn send(&mut self, xml: &str) -> TestResult {
        Self::send(self, xml)
    }

    fn receive(&mut self) -> TestResult<Element> {
        Self::receive(self)
    }
}

fn receive_message(client: &mut Client) -> TestResult<Element> {
    loop {
        let stanza = client.receive()?;
        if stanza.name == "message" {
            return Ok(stanza);
        }
    }
}

fn start() -> TestResult<SingleServer> {
    let fixture = SingleServer::start_bidirectional_with_extensions(
        &format!(
            "[[components.listeners]]\naddress='127.0.0.1:0'\n[components.domains.'{COMPONENT}']\nsecret='{SECRET}'\n"
        ),
        "'offline','roster','disco','vcard','private','pep'",
    )?;
    for account in ["alice", "bob", "carol"] {
        fixture.suite.create_account(account, PASSWORD)?;
    }
    Ok(fixture)
}

fn assert_declares_only_the_used_prefix(stanza: &Element) -> TestResult {
    assert_eq!(stanza.resolve_qname("used:v")?, ("urn:used", "v"));
    assert!(stanza.resolve_qname("unused:v").is_err(), "{stanza:?}");
    Ok(())
}

/// Sends stanzas from `domain` that a client gets at once, that a client gets later, and that come back as an error.
fn exchange(fixture: &SingleServer, stream: &mut impl Stream, domain: &str) -> TestResult {
    const CONTENT: &str = "<used:x used:k='1' kind='used:v'/>";
    let from = format!("bob@{domain}/phone");
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    stream.send(&format!(
        "<message type='chat' from='{from}' to='alice@a.test/desk' id='now'>{CONTENT}</message>"
    ))?;
    let message = alice.receive()?;
    message.assert_xml(&format!(
        "<message xmlns='jabber:client' xmlns:used='urn:used' type='chat' from='{from}' to='alice@a.test/desk' id='now'>{CONTENT}</message>"
    ))?;
    assert_declares_only_the_used_prefix(&message)?;
    alice.close()?;

    stream.send(&format!(
        "<message type='chat' from='{from}' to='carol@a.test' id='later'><body>hi</body>{CONTENT}</message>"
    ))?;
    stream.send(&format!(
        "<iq type='get' from='{from}' to='a.test' id='query'><query xmlns='urn:query'>{CONTENT}</query></iq>"
    ))?;
    let error = stream.receive()?;
    assert_eq!(error.attribute("type"), Some("error"));
    assert_eq!(error.attribute("id"), Some("query"));
    error.children[0].assert_xml(&format!(
        "<query xmlns='urn:query' xmlns:used='urn:used'>{CONTENT}</query>"
    ))?;
    assert_declares_only_the_used_prefix(&error)?;

    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    carol.send("<presence/>")?;
    let message = receive_message(&mut carol)?;
    assert_eq!(message.attribute("id"), Some("later"));
    message.children[1].assert_xml("<used:x xmlns:used='urn:used' used:k='1' kind='used:v'/>")?;
    assert_declares_only_the_used_prefix(&message)?;
    carol.close()
}

fn federated(fixture: &SingleServer, attributes: &str) -> TestResult<RawS2sPeer> {
    let mut peer = encrypted(fixture)?;
    peer.request_bidi()?;
    peer.auth_external(Some("b.test"))?;
    peer.expect_sasl_success()?;
    peer.restart_with("b.test", "a.test", attributes)
}

fn component(fixture: &SingleServer, attributes: &str) -> TestResult<ComponentClient> {
    let mut component = ComponentClient::connect(fixture.suite.component_address(0)?)?;
    let header = component.open_with(&format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept' {attributes} to='{COMPONENT}'>"
    ))?;
    component.send_handshake_for(SECRET, &header.id)?;
    component.expect_handshake()?;
    Ok(component)
}

fn client(fixture: &SingleServer, prefix: &str, attributes: &str) -> TestResult<Client> {
    let mut client = Client::secure(&fixture.suite)?;
    client.authenticate("bob", PASSWORD)?;
    let mut client = client.restart();
    client.open_with(&format!(
        "<{prefix}:stream xmlns:{prefix}='{STREAM_NAMESPACE}' xmlns='jabber:client' version='1.0' {attributes} to='a.test'>"
    ))?;
    client.features()?;
    client.bind(Some("phone"))?;
    Ok(client)
}

#[test]
fn a_stanza_from_another_server_keeps_only_the_header_prefixes_that_it_uses() -> TestResult {
    let mut fixture = start()?;
    let mut peer = federated(&fixture, DECLARATIONS)?;
    exchange(&fixture, &mut peer, "b.test")?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_stanza_from_a_component_keeps_only_the_header_prefixes_that_it_uses() -> TestResult {
    let mut fixture = start()?;
    let mut component = component(&fixture, DECLARATIONS)?;
    exchange(&fixture, &mut component, COMPONENT)?;
    component.close()?;
    fixture.stop()
}

/// Sends a message to Alice whose only use of a header prefix is `prefix` in an attribute value.
fn send_using(stream: &mut impl Stream, domain: &str, prefix: &str, id: &str) -> TestResult {
    stream.send(&format!(
        "<message type='chat' from='bob@{domain}/phone' to='alice@a.test/desk' id='{id}'><x xmlns='urn:x' kind='{prefix}:v'/></message>"
    ))
}

/// Two header declarations, one that takes the limit in a stanza and one that takes a byte more.
fn declarations_around_the_limit() -> String {
    [("fits", DECLARATION_LIMIT), ("over", DECLARATION_LIMIT + 1)]
        .map(|(prefix, bytes)| {
            let namespace = "u".repeat(bytes - format!(" xmlns:{prefix}=\"\"").len());
            format!(" xmlns:{prefix}='{namespace}'")
        })
        .concat()
}

fn assert_only_the_stanza_over_the_limit_is_refused(
    fixture: &SingleServer,
    stream: &mut impl Stream,
    domain: &str,
) -> TestResult {
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    send_using(stream, domain, "fits", "fits")?;
    let message = alice.receive()?;
    assert_eq!(message.attribute("id"), Some("fits"));
    message.resolve_qname("fits:v")?;

    send_using(stream, domain, "over", "over")?;
    let refusal = stream.receive()?;
    assert_eq!(refusal.name, "message");
    assert_eq!(refusal.attribute("type"), Some("error"));
    assert_eq!(refusal.attribute("id"), Some("over"));
    refusal.children[0].child(STANZA_ERRORS, "policy-violation")?;

    send_using(stream, domain, "fits", "next")?;
    assert_eq!(alice.receive()?.attribute("id"), Some("next"));
    alice.close()
}

#[test]
fn a_stanza_from_another_server_over_the_limit_on_header_declarations_is_refused_alone()
-> TestResult {
    let mut fixture = start()?;
    let mut peer = federated(&fixture, &declarations_around_the_limit())?;
    assert_only_the_stanza_over_the_limit_is_refused(&fixture, &mut peer, "b.test")?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_stanza_from_a_component_over_the_limit_on_header_declarations_is_refused_alone() -> TestResult
{
    let mut fixture = start()?;
    let mut component = component(&fixture, &declarations_around_the_limit())?;
    assert_only_the_stanza_over_the_limit_is_refused(&fixture, &mut component, COMPONENT)?;
    component.close()?;
    fixture.stop()
}

/// A stream prefix, the only one that a client can declare on its header, whose declaration takes `bytes`.
fn stream_prefix(bytes: usize) -> String {
    "s".repeat(bytes - format!(" xmlns:=\"{STREAM_NAMESPACE}\"").len())
}

#[test]
fn a_stanza_from_a_client_at_the_limit_on_header_declarations_is_delivered() -> TestResult {
    let mut fixture = start()?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let prefix = stream_prefix(DECLARATION_LIMIT);
    let mut bob = client(&fixture, &prefix, "")?;
    send_using(&mut bob, "a.test", &prefix, "fits")?;
    let message = alice.receive()?;
    assert_eq!(message.attribute("id"), Some("fits"));
    message.resolve_qname(&format!("{prefix}:v"))?;
    bob.close_with_footer(&format!("</{prefix}:stream>"))?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_stanza_from_a_client_over_the_limit_on_header_declarations_closes_its_stream() -> TestResult {
    let mut fixture = start()?;
    let prefix = stream_prefix(DECLARATION_LIMIT + 1);
    let mut bob = client(&fixture, &prefix, "")?;
    send_using(&mut bob, "a.test", &prefix, "over")?;
    bob.expect_stream_error("policy-violation")?;
    fixture.stop()
}

/// Header attributes, with the language and the white space handling that stanzas take over from them.
fn languages() -> [(String, Option<String>, Option<&'static str>); 4] {
    let tail = "-abcde".repeat(10);
    let longest = format!("es-x{tail}");
    assert_eq!(longest.len(), 64);
    [
        (
            "xml:lang='es' xml:space='preserve'".into(),
            Some("es".into()),
            Some("preserve"),
        ),
        (
            format!("xml:lang='{longest}' xml:space='default'"),
            Some(longest),
            Some("default"),
        ),
        (
            format!("xml:lang='spa-x{tail}' xml:space='other'"),
            None,
            None,
        ),
        (String::new(), None, None),
    ]
}

/// Checks a delivered message, a stored message and an error for stanzas that name no language themselves.
fn assert_language(
    fixture: &SingleServer,
    stream: &mut impl Stream,
    domain: &str,
    lang: Option<&str>,
    space: Option<&str>,
) -> TestResult {
    let from = format!("bob@{domain}/phone");
    let send = |stream: &mut dyn Stream| {
        stream.send(&format!(
            "<message type='chat' from='{from}' to='carol@a.test'><body>hi</body></message>"
        ))
    };
    send(stream)?;
    stream.send(&format!(
        "<iq type='get' from='{from}' to='a.test' id='query'><query xmlns='urn:query'/></iq>"
    ))?;
    let error = stream.receive()?;
    assert_eq!(error.attribute("type"), Some("error"));
    assert_eq!(error.attribute("xml:lang"), lang);

    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    carol.send("<presence/>")?;
    let stored = receive_message(&mut carol)?;
    stored.child("urn:xmpp:delay", "delay")?;
    send(stream)?;
    let delivered = receive_message(&mut carol)?;
    assert!(delivered.child("urn:xmpp:delay", "delay").is_err());
    for message in [stored, delivered] {
        assert_eq!(message.attribute("xml:lang"), lang);
        assert_eq!(message.attribute("xml:space"), space);
    }
    carol.close()
}

#[test]
fn a_stanza_from_another_server_takes_over_a_usable_header_language() -> TestResult {
    for (attributes, lang, space) in languages() {
        let mut fixture = start()?;
        let mut peer = federated(&fixture, &attributes)?;
        assert_language(&fixture, &mut peer, "b.test", lang.as_deref(), space)?;
        peer.close()?;
        fixture.stop()?;
    }
    Ok(())
}

#[test]
fn a_stanza_from_a_component_takes_over_a_usable_header_language() -> TestResult {
    for (attributes, lang, space) in languages() {
        let mut fixture = start()?;
        let mut component = component(&fixture, &attributes)?;
        assert_language(&fixture, &mut component, COMPONENT, lang.as_deref(), space)?;
        component.close()?;
        fixture.stop()?;
    }
    Ok(())
}

#[test]
fn a_stanza_from_a_client_takes_over_a_usable_header_language() -> TestResult {
    for (attributes, lang, space) in languages() {
        let mut fixture = start()?;
        let mut client = client(&fixture, "stream", &attributes)?;
        assert_language(&fixture, &mut client, "a.test", lang.as_deref(), space)?;
        client.close()?;
        fixture.stop()?;
    }
    Ok(())
}

#[test]
fn a_stored_document_takes_over_a_usable_header_language() -> TestResult {
    let mut fixture = start()?;
    let mut reader = fixture.suite.connect("bob", PASSWORD, "reader")?;
    for (attributes, lang, space) in languages() {
        let mut client = client(&fixture, "stream", &attributes)?;
        for (set, get, path) in [
            (
                "<vCard xmlns='vcard-temp'><FN>Bob</FN></vCard>",
                "<vCard xmlns='vcard-temp'/>",
                &[("vcard-temp", "vCard")][..],
            ),
            (
                "<query xmlns='jabber:iq:private'><note xmlns='urn:note'>text</note></query>",
                "<query xmlns='jabber:iq:private'><note xmlns='urn:note'/></query>",
                &[("jabber:iq:private", "query"), ("urn:note", "note")],
            ),
            (
                "<pubsub xmlns='http://jabber.org/protocol/pubsub'><publish node='notes'><item id='a'><note xmlns='urn:note'/></item></publish></pubsub>",
                "<pubsub xmlns='http://jabber.org/protocol/pubsub'><items node='notes'/></pubsub>",
                &[
                    ("http://jabber.org/protocol/pubsub", "pubsub"),
                    ("http://jabber.org/protocol/pubsub", "items"),
                    ("http://jabber.org/protocol/pubsub", "item"),
                    ("urn:note", "note"),
                ],
            ),
        ] {
            client.send(&format!("<iq type='set' id='set'>{set}</iq>"))?;
            assert_eq!(client.receive()?.attribute("type"), Some("result"));
            reader.send(&format!("<iq type='get' id='get'>{get}</iq>"))?;
            let reply = reader.receive()?;
            let mut document = &reply;
            for (namespace, name) in path {
                document = document.child(namespace, name)?;
            }
            assert_eq!(
                document.attribute("xml:lang"),
                Some(lang.as_deref().unwrap_or("")),
                "{reply:?}"
            );
            assert_eq!(
                document.attribute("xml:space"),
                Some(space.unwrap_or("default")),
                "{reply:?}"
            );
        }
        client.close()?;
    }
    reader.close()?;
    fixture.stop()
}
