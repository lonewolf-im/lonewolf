// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::account_delivery::{ask_as, headline, log, wait_for_log};
use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::{Client, PASSWORD, TestResult, barrier};

const EXTENSIONS: &str = "'test-failing-contact-presence','test-contact-presence','test-account-delivery','blocking','roster','offline','ping'";
const PHONE: &str = "bob@b.test/phone";
const AVAILABLE: &str = "/>";
const UNAVAILABLE: &str = " type='unavailable'/>";
const ERROR: &str = " type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>";

fn start() -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture = SingleServer::start_bidirectional_with_extensions("", EXTENSIONS)?;
    let peer = authenticated(&fixture)?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<presence/>")?;
    alice.receive()?.assert_name("jabber:client", "presence");
    Ok((fixture, peer, alice))
}

fn finish(mut fixture: SingleServer, mut peer: RawS2sPeer, mut alice: Client) -> TestResult {
    alice.close()?;
    peer.close()?;
    fixture.stop()
}

fn peer_barrier(peer: &mut RawS2sPeer) -> TestResult {
    peer.send(
        "<iq type='get' from='b.test' to='a.test' id='settled'><ping xmlns='urn:xmpp:ping'/></iq>",
    )?;
    peer.receive()?.assert_xml(
        "<iq xmlns='jabber:server' type='result' from='a.test' to='b.test' id='settled'/>",
    )
}

fn request_id(peer: &mut RawS2sPeer) -> TestResult<String> {
    let request = peer.receive()?;
    request.assert_name("jabber:server", "iq");
    assert_eq!(request.attribute("type"), Some("get"));
    assert_eq!(request.attribute("from"), Some("alice@a.test"));
    assert_eq!(request.attribute("to"), Some(PHONE));
    request.child("urn:xmpp:ping", "ping")?;
    let id = request.attribute("id").ok_or("missing request ID")?;
    assert!(id.starts_with("lw-iq-"), "{id}");
    Ok(id.into())
}

#[test]
fn account_headline_reaches_another_server_and_its_bounce_reaches_no_session() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    headline(&mut alice, &format!("from='alice@a.test' to='{PHONE}'"))?;
    assert_eq!(log(&mut alice, "a.test")?, ["headline Delivered"]);
    peer.receive()?.assert_xml(&format!("<message xmlns='jabber:server' type='headline' id='from-account' from='alice@a.test' to='{PHONE}'><event xmlns='urn:test:event'/></message>"))?;
    peer.send(&format!("<message type='error' id='from-account' from='{PHONE}' to='alice@a.test'><event xmlns='urn:test:event'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>"))?;
    peer_barrier(&mut peer)?;
    barrier(&mut alice)?;

    change_rule(&mut alice, "block", PHONE)?;
    headline(&mut alice, &format!("from='alice@a.test' to='{PHONE}'"))?;
    assert_eq!(
        log(&mut alice, "a.test")?,
        ["headline Delivered", "headline Filtered"]
    );
    peer_barrier(&mut peer)?;
    barrier(&mut alice)?;
    finish(fixture, peer, alice)
}

#[test]
fn admitted_presence_from_another_server_reaches_each_observer_once() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    for (to, kind) in [
        ("alice@a.test", AVAILABLE),
        ("alice@a.test/desk", AVAILABLE),
        ("alice@a.test", UNAVAILABLE),
        ("alice@a.test/desk", ERROR),
    ] {
        peer.send(&format!("<presence from='{PHONE}' to='{to}'{kind}"))?;
        let presence = alice.receive()?;
        presence.assert_name("jabber:client", "presence");
        assert_eq!(presence.attribute("from"), Some(PHONE));
        assert_eq!(presence.attribute("to"), Some(to));
    }
    peer_barrier(&mut peer)?;
    let expected = ["Available", "Available", "Unavailable", "Error"]
        .iter()
        .flat_map(|kind| {
            ["test-failing-contact-presence", "test-contact-presence"]
                .map(|observer| format!("{observer} alice@a.test {kind} {PHONE}"))
        })
        .collect::<Vec<_>>();
    assert_eq!(log(&mut alice, "a.test")?, expected);

    peer.send("<presence type='subscribe' from='bob@b.test' to='alice@a.test'/>")?;
    assert_eq!(alice.receive()?.attribute("type"), Some("subscribe"));
    peer.send("<presence type='probe' from='bob@b.test' to='alice@a.test'/>")?;
    assert_eq!(peer.receive()?.attribute("type"), Some("unsubscribed"));
    for kind in ["subscribed", "unsubscribe", "unsubscribed"] {
        peer.send(&format!(
            "<presence type='{kind}' from='bob@b.test' to='alice@a.test'/>"
        ))?;
    }
    assert_eq!(peer.receive()?.attribute("type"), Some("unsubscribed"));
    peer_barrier(&mut peer)?;
    assert_eq!(log(&mut alice, "a.test")?, expected);
    finish(fixture, peer, alice)
}

#[test]
fn blocked_presence_from_another_server_is_not_observed() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    change_rule(&mut alice, "block", "bob@b.test")?;
    for kind in [AVAILABLE, UNAVAILABLE, ERROR] {
        peer.send(&format!(
            "<presence from='{PHONE}' to='alice@a.test/desk'{kind}"
        ))?;
    }
    peer_barrier(&mut peer)?;
    barrier(&mut alice)?;
    assert!(log(&mut alice, "a.test")?.is_empty());
    finish(fixture, peer, alice)
}

#[test]
fn account_request_is_completed_by_the_asked_address() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    ask_as(&mut alice, "alice@a.test", PHONE, 30)?;
    let id = request_id(&mut peer)?;
    peer.send(&format!("<iq type='result' from='{PHONE}' to='alice@a.test' id='{id}'><pong xmlns='urn:test:pong'/></iq>"))?;
    wait_for_log(&mut alice, "a.test", &["ask Iq(Result) pong"])?;

    ask_as(&mut alice, "alice@a.test", PHONE, 30)?;
    let id = request_id(&mut peer)?;
    peer.send(&format!("<iq type='error' from='{PHONE}' to='alice@a.test' id='{id}'><error type='cancel'><feature-not-implemented xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>"))?;
    wait_for_log(
        &mut alice,
        "a.test",
        &["ask Iq(Result) pong", "ask Iq(Error) error"],
    )?;

    peer.send(&format!(
        "<iq type='result' from='{PHONE}' to='alice@a.test' id='{id}'/>"
    ))?;
    peer.send(&format!(
        "<iq type='result' from='{PHONE}' to='alice@a.test' id='lw-iq-unknown'/>"
    ))?;
    peer_barrier(&mut peer)?;
    barrier(&mut alice)?;
    finish(fixture, peer, alice)
}

#[test]
fn account_request_to_an_unknown_server_ends_with_the_bounce() -> TestResult {
    let (fixture, peer, mut alice) = start()?;
    ask_as(&mut alice, "alice@a.test", "carol@c.test/phone", 60)?;
    wait_for_log(&mut alice, "a.test", &["ask Iq(Error) ping"])?;
    barrier(&mut alice)?;
    finish(fixture, peer, alice)
}

#[test]
fn account_request_ignores_blocked_replies_and_other_addresses_until_it_times_out() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    ask_as(&mut alice, "alice@a.test", PHONE, 3)?;
    let id = request_id(&mut peer)?;
    for from in ["bob@b.test/tablet", "bob@b.test", "b.test"] {
        peer.send(&format!(
            "<iq type='result' from='{from}' to='alice@a.test' id='{id}'/>"
        ))?;
    }
    peer.send(&format!(
        "<iq type='result' from='{PHONE}' to='carol@a.test' id='{id}'/>"
    ))?;
    peer_barrier(&mut peer)?;
    for client in [&mut alice, &mut carol] {
        client.send(&format!("<iq type='result' to='alice@a.test' id='{id}'/>"))?;
        barrier(client)?;
    }
    change_rule(&mut alice, "block", PHONE)?;
    peer.send(&format!(
        "<iq type='result' from='{PHONE}' to='alice@a.test' id='{id}'/>"
    ))?;
    peer_barrier(&mut peer)?;
    wait_for_log(&mut alice, "a.test", &["ask failed"])?;
    carol.close()?;
    finish(fixture, peer, alice)
}

#[test]
fn refused_account_requests_fail_without_sending() -> TestResult {
    let (fixture, mut peer, mut alice) = start()?;
    for (from, to) in [
        ("alice@a.test", "bob@b.test"),
        ("alice@a.test", "b.test"),
        ("alice@a.test/desk", PHONE),
        ("a.test", PHONE),
        ("alice@b.test", PHONE),
        ("alice@a.test", "alice@a.test/desk"),
    ] {
        ask_as(&mut alice, from, to, 30)?;
    }
    wait_for_log(&mut alice, "a.test", &["ask failed"; 6])?;
    change_rule(&mut alice, "block", "bob@b.test")?;
    ask_as(&mut alice, "alice@a.test", PHONE, 30)?;
    wait_for_log(&mut alice, "a.test", &["ask failed"; 7])?;
    peer_barrier(&mut peer)?;
    barrier(&mut alice)?;
    finish(fixture, peer, alice)
}
