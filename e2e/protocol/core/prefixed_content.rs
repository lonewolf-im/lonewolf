// SPDX-License-Identifier: Apache-2.0

use crate::support::component::ComponentClient;
use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::{PASSWORD, TestResult, barrier};

const COMPONENT: &str = "rooms.a.test";
const SECRET: &str = "component-test-secret-0001";
const BAD_REQUEST: &str = "<error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>";

fn start() -> TestResult<(SingleServer, RawS2sPeer, ComponentClient)> {
    let components = format!(
        "[[components.listeners]]\naddress='127.0.0.1:0'\n[components.domains.'{COMPONENT}']\nsecret='{SECRET}'"
    );
    let fixture = SingleServer::start_bidirectional_with_extensions(&components, "'ping'")?;
    let peer = authenticated(&fixture)?;
    let component = ComponentClient::authenticated(&fixture.suite, COMPONENT, SECRET)?;
    fixture.suite.create_account("alice", PASSWORD)?;
    Ok((fixture, peer, component))
}

#[test]
fn peer_stanzas_with_prefixed_content_get_bad_request_and_the_link_keeps_delivering() -> TestResult
{
    let (mut fixture, mut peer, mut component) = start()?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;

    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='direct'><c:body xmlns:c='jabber:client'>hi</c:body></message>")?;
    peer.receive()?.assert_xml(&format!("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='error' id='direct'>{BAD_REQUEST}</message>"))?;
    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='nested'><body><s:span xmlns:s='jabber:server'>hi</s:span></body></message>")?;
    peer.receive()?.assert_xml(&format!("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='error' id='nested'>{BAD_REQUEST}</message>"))?;

    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    barrier(&mut alice)?;
    peer.close()?;
    component.close()?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn component_stanzas_with_prefixed_content_get_bad_request_and_the_link_keeps_delivering()
-> TestResult {
    let (mut fixture, mut peer, mut component) = start()?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;

    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='direct'><c:body xmlns:c='jabber:client'>hi</c:body></message>")?;
    component.expect_xml(&format!("<message xmlns='jabber:component:accept' from='alice@a.test/desk' to='room@rooms.a.test/nick' type='error' id='direct'>{BAD_REQUEST}</message>"))?;
    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='nested'><body><a:span xmlns:a='jabber:component:accept'>hi</a:span></body></message>")?;
    component.expect_xml(&format!("<message xmlns='jabber:component:accept' from='alice@a.test/desk' to='room@rooms.a.test/nick' type='error' id='nested'>{BAD_REQUEST}</message>"))?;

    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    barrier(&mut alice)?;
    peer.close()?;
    component.close()?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn peer_stanzas_that_are_invalid_for_clients_get_bad_request_and_the_link_keeps_delivering()
-> TestResult {
    let (mut fixture, mut peer, mut component) = start()?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;

    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='message'><error xmlns='jabber:client'/></message>")?;
    peer.receive()?.assert_xml(&format!("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='error' id='message'>{BAD_REQUEST}</message>"))?;
    peer.send("<iq from='bob@b.test/phone' to='alice@a.test/desk' type='get' id='request'><error xmlns='jabber:client'/></iq>")?;
    peer.receive()?.assert_xml(&format!("<iq xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='error' id='request'>{BAD_REQUEST}</iq>"))?;
    peer.send("<iq from='bob@b.test/phone' to='alice@a.test/desk' type='result' id='answer'><error xmlns='jabber:client'/></iq>")?;
    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='error' id='error'><error xmlns='jabber:client'/><error type='cancel'/></message>")?;

    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    barrier(&mut alice)?;
    peer.close()?;
    component.close()?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn component_stanzas_that_are_invalid_for_clients_get_bad_request_and_the_link_keeps_delivering()
-> TestResult {
    let (mut fixture, mut peer, mut component) = start()?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;

    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='message'><error xmlns='jabber:client'/></message>")?;
    component.expect_xml(&format!("<message xmlns='jabber:component:accept' from='alice@a.test/desk' to='room@rooms.a.test/nick' type='error' id='message'>{BAD_REQUEST}</message>"))?;
    component.send("<iq from='room@rooms.a.test/nick' to='alice@a.test/desk' type='get' id='request'><error xmlns='jabber:client'/></iq>")?;
    component.expect_xml(&format!("<iq xmlns='jabber:component:accept' from='alice@a.test/desk' to='room@rooms.a.test/nick' type='error' id='request'>{BAD_REQUEST}</iq>"))?;
    component.send("<iq from='room@rooms.a.test/nick' to='alice@a.test/desk' type='result' id='answer'><error xmlns='jabber:client'/></iq>")?;
    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='error' id='error'><error xmlns='jabber:client'/><error type='cancel'/></message>")?;

    component.send("<message from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='room@rooms.a.test/nick' to='alice@a.test/desk' type='chat' id='after'><body>later</body></message>")?;
    barrier(&mut alice)?;
    peer.close()?;
    component.close()?;
    alice.close()?;
    fixture.stop()
}
