// SPDX-License-Identifier: Apache-2.0

use crate::support::component::ComponentClient;
use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, encrypted};
use crate::support::xml::Element;
use crate::support::{PASSWORD, TestResult};

const DECLARATIONS: &str = "xmlns:used='urn:used' xmlns:unused='urn:unused'";
const COMPONENT: &str = "rooms.a.test";
const SECRET: &str = "component-test-secret-0001";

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

fn start() -> TestResult<SingleServer> {
    let fixture = SingleServer::start_bidirectional_with_extensions(
        &format!(
            "[[components.listeners]]\naddress='127.0.0.1:0'\n[components.domains.'{COMPONENT}']\nsecret='{SECRET}'\n"
        ),
        "'offline'",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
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
    let message = loop {
        let stanza = carol.receive()?;
        if stanza.name == "message" {
            break stanza;
        }
    };
    assert_eq!(message.attribute("id"), Some("later"));
    message.children[1].assert_xml("<used:x xmlns:used='urn:used' used:k='1' kind='used:v'/>")?;
    assert_declares_only_the_used_prefix(&message)?;
    carol.close()
}

#[test]
fn a_stanza_from_another_server_keeps_only_the_header_prefixes_that_it_uses() -> TestResult {
    let mut fixture = start()?;
    let mut peer = encrypted(&fixture)?;
    peer.request_bidi()?;
    peer.auth_external(Some("b.test"))?;
    peer.expect_sasl_success()?;
    let mut peer = peer.restart_declaring("b.test", "a.test", DECLARATIONS)?;
    exchange(&fixture, &mut peer, "b.test")?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_stanza_from_a_component_keeps_only_the_header_prefixes_that_it_uses() -> TestResult {
    let mut fixture = start()?;
    let mut component = ComponentClient::connect(fixture.suite.component_address(0)?)?;
    let header = component.open_with(&format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept' {DECLARATIONS} to='{COMPONENT}'>"
    ))?;
    component.send_handshake_for(SECRET, &header.id)?;
    component.expect_handshake()?;
    exchange(&fixture, &mut component, COMPONENT)?;
    component.close()?;
    fixture.stop()
}
