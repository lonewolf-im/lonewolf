// SPDX-License-Identifier: Apache-2.0

use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hickory_proto::rr::RecordType;

use super::negotiation::{assert_aborted_transport, authentication, closed, expect_bounce};
use crate::support::clock::{Clock, with_clock};
use crate::support::federation::single::SingleServer;
use crate::support::federation::{
    FederatedPair, FederationCa, PairOptions,
    peer::{self, RawS2sListener},
    refused_endpoint,
};
use crate::support::{PASSWORD, TestResult};

#[test]
fn srv_records_are_followed_in_priority_order() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    let refused = refused_endpoint()?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[
            (0, 0, refused.address().port(), "first.b.test"),
            (10, 0, listener.address()?.port(), "second.b.test"),
        ],
    );
    fixture.dns.a("first.b.test", Ipv4Addr::LOCALHOST);
    fixture.dns.a("second.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["b.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='priority'><body>second endpoint</body></message>")?;
    let mut peer = listener.accept("b.test", "a.test", config, true)?;
    peer.receive()?.assert_xml("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='chat' id='priority'><body>second endpoint</body></message>")?;
    authentication(&fixture.suite, "outbound", "success", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    assert_eq!(
        fixture
            .dns
            .query_count("_xmpp-server._tcp.b.test", RecordType::SRV),
        1
    );
    assert!(fixture.dns.query_count("first.b.test", RecordType::A) > 0);
    assert!(fixture.dns.query_count("second.b.test", RecordType::A) > 0);
    peer.close()?;
    closed(&fixture.suite, "outbound", "stream_end", 1)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn static_route_replaces_dns() -> TestResult {
    let mut pair = FederatedPair::start("a.test", "b.test", PairOptions::default())?;
    let address = pair.b.s2s_addresses()?[0];
    let path = pair.a.fixture_path().join("lonewolf.toml");
    let mut config = std::fs::read_to_string(&path)?;
    config.push_str(&format!(
        "\n[s2s.routes]\n'b.test'=[{:?}]\n",
        address.to_string()
    ));
    std::fs::write(path, config)?;
    pair.a.restart()?;
    pair.dns.nxdomain("_xmpp-server._tcp.b.test");
    pair.a.create_account("alice", PASSWORD)?;
    pair.b.create_account("bob", PASSWORD)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    alice.send(
        "<message to='bob@b.test/phone' type='chat'><body>static endpoint</body></message>",
    )?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@a.test/desk' to='bob@b.test/phone' type='chat' xml:lang='en'><body>static endpoint</body></message>")?;
    authentication(&pair.a, "outbound", "success", 1)?;
    authentication(&pair.b, "inbound", "success", 1)?;
    pair.a
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"static\"} 1")?;
    assert_eq!(
        pair.dns
            .query_count("_xmpp-server._tcp.b.test", RecordType::SRV),
        0
    );
    alice.close()?;
    bob.close()?;
    pair.stop()
}

#[test]
fn srv_target_dot_bounces_remote_server_not_found() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    fixture.dns.no_service("b.test");
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='no-service'><body>no service</body></message>")?;
    expect_bounce(&mut alice, "no-service", "remote-server-not-found")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"no_service\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_bounces_total{condition=\"remote_server_not_found\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"backoff\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 0")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_bytes 0")?;
    assert_eq!(
        fixture
            .dns
            .query_count("_xmpp-server._tcp.b.test", RecordType::SRV),
        1
    );
    super::direct_tls::transport_attempts(&fixture.suite, "outbound", &[])?;
    super::direct_tls::transport_connections(&fixture.suite, "outbound", 0, 0)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn unreachable_endpoint_bounces_remote_server_timeout() -> TestResult {
    let refused = refused_endpoint()?;
    let address = refused.address();
    let mut fixture =
        SingleServer::start("[limits.s2s]\nconnect_timeout_secs=1\nnegotiation_timeout_secs=2")?;
    fixture
        .dns
        .srv("b.test", &[(0, 0, address.port(), "server.b.test")]);
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='unreachable'><body>unreachable</body></message>")?;
    expect_bounce(&mut alice, "unreachable", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "unreachable", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_bounces_total{condition=\"remote_server_timeout\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_connections{direction=\"outbound\"} 0")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 0")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_bytes 0")?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn receiving_peer_without_external_bounces_remote_server_timeout() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["b.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='no-external'><body>external required</body></message>")?;
    let mut peer = listener.accept("b.test", "a.test", config, false)?;
    peer.answer_close()?;
    expect_bounce(&mut alice, "no-external", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "external_not_offered", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_bounces_total{condition=\"remote_server_timeout\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_connections{direction=\"outbound\"} 0")?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn receiving_peer_with_wrong_certificate_bounces_remote_server_timeout() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture.ca.wrong_name(fixture.directory.path(), "b.test")?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='wrong-certificate'><body>identity required</body></message>")?;
    let error = listener
        .accept("b.test", "a.test", config, true)
        .err()
        .ok_or("wrong certificate completed TLS")?;
    let error = error
        .downcast_ref::<std::io::Error>()
        .ok_or("TLS failure did not return an I/O error")?;
    assert_aborted_transport(error);
    expect_bounce(&mut alice, "wrong-certificate", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "certificate_name", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_bounces_total{condition=\"remote_server_timeout\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_connections{direction=\"outbound\"} 0")?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn receiving_peer_with_self_signed_ca_leaf_bounces_remote_server_timeout() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        FederationCa::self_signed_ca("b.test")?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='ca-leaf'><body>trusted leaf required</body></message>")?;
    let error = listener
        .accept("b.test", "a.test", config, true)
        .err()
        .ok_or("CA certificate completed TLS and authenticated the peer")?;
    let error = error
        .downcast_ref::<std::io::Error>()
        .ok_or("TLS failure did not return an I/O error")?;
    assert_aborted_transport(error);
    expect_bounce(&mut alice, "ca-leaf", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "certificate_untrusted", 1)?;
    let metrics = fixture.suite.scrape_metrics()?;
    for outcome in ["tls_failure", "success"] {
        assert!(
            !metrics.contains(&format!(
                "lonewolf_s2s_authentications_total{{direction=\"outbound\",outcome=\"{outcome}\"}}"
            )),
            "{metrics}"
        );
    }
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_connections{direction=\"outbound\"} 0")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 0")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_bytes 0")?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn backoff_answers_without_new_attempts() -> TestResult {
    let refused = refused_endpoint()?;
    let address = refused.address();
    let mut fixture = with_clock(|| {
        SingleServer::start(
            "[limits.s2s]\nfailure_backoff_initial_secs=5\nfailure_backoff_max_secs=5\nconnect_timeout_secs=1",
        )
    })?;
    fixture
        .dns
        .srv("b.test", &[(0, 0, address.port(), "server.b.test")]);
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='first'><body>first attempt</body></message>")?;
    expect_bounce(&mut alice, "first", "remote-server-timeout")?;
    let clock = Clock::at(fixture.suite.fixture_path());
    clock.advance_ms(1000)?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='cached'><body>cached failure</body></message>")?;
    expect_bounce(&mut alice, "cached", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "unreachable", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_admission_rejections_total{reason=\"backoff\"} 1")?;
    assert_eq!(
        fixture
            .dns
            .query_count("_xmpp-server._tcp.b.test", RecordType::SRV),
        1
    );
    clock.advance_ms(4000)?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='after-backoff'><body>new attempt</body></message>")?;
    expect_bounce(&mut alice, "after-backoff", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "unreachable", 2)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 2")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_bounces_total{condition=\"remote_server_timeout\"} 2")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 0")?;
    assert_eq!(
        fixture
            .dns
            .query_count("_xmpp-server._tcp.b.test", RecordType::SRV),
        2
    );
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_new_stream_from_the_peer_ends_the_wait_after_a_failed_connection() -> TestResult {
    let refused = refused_endpoint()?;
    let mut fixture = SingleServer::start("")?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, refused.address().port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='first'><body>first attempt</body></message>")?;
    expect_bounce(&mut alice, "first", "remote-server-timeout")?;
    alice.send("<message to='bob@b.test/phone' type='chat' id='cached'><body>cached failure</body></message>")?;
    expect_bounce(&mut alice, "cached", "remote-server-timeout")?;
    authentication(&fixture.suite, "outbound", "unreachable", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_admission_rejections_total{reason=\"backoff\"} 1")?;

    let identity = fixture
        .ca
        .server(fixture.directory.path(), "peer", &["b.test"])?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    let mut inbound = fixture.connect()?;
    inbound.expect_starttls_features()?;
    let mut inbound =
        inbound.start_tls(peer::client_config(&fixture.ca, Arc::clone(&identity))?)?;
    inbound.expect_external_offered()?;
    inbound.auth_external(Some("b.test"))?;
    inbound.expect_sasl_success()?;
    let mut inbound = inbound.restart("b.test", "a.test")?;
    inbound.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='back'><body>back again</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@b.test/phone' to='alice@a.test/desk' type='chat' id='back'><body>back again</body></message>")?;
    alice.send(
        "<message to='bob@b.test/phone' type='chat' id='reply'><body>welcome back</body></message>",
    )?;
    let mut outbound = listener.accept(
        "b.test",
        "a.test",
        peer::server_config(&fixture.ca, identity, "a.test")?,
        true,
    )?;
    outbound.receive()?.assert_xml("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='chat' id='reply'><body>welcome back</body></message>")?;
    fixture.suite.wait_for_metric(
        "lonewolf_s2s_authentications_total{direction=\"outbound\",outcome=\"success\"} 1",
    )?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_admission_rejections_total{reason=\"backoff\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"backoff\"} 0")?;

    inbound.close()?;
    outbound.close()?;
    alice.close()?;
    fixture.stop()
}

fn set_client_deadline(client: &mut crate::support::Client, deadline: Instant) -> TestResult {
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .ok_or("queue scenario deadline elapsed")?;
    client.transport().sock.set_read_timeout(Some(remaining))?;
    client.transport().sock.set_write_timeout(Some(remaining))?;
    Ok(())
}

/// Sends large messages until the link queue to `to` is full, which needs a peer that stops reading.
fn fill_link_queue(alice: &mut crate::support::Client, to: &str) -> TestResult {
    let body = "x".repeat(131072);
    let deadline = Instant::now() + Duration::from_secs(8);
    let mut rejected = false;
    for index in 0..256 {
        if Instant::now() >= deadline {
            break;
        }
        let id = format!("fill-{index}");
        set_client_deadline(alice, deadline)?;
        alice.send(&format!(
            "<message to='{to}' type='chat' id='{id}'><body>{body}</body></message>"
        ))?;
        set_client_deadline(alice, deadline)?;
        alice.send("<iq type='get' id='processed'><query xmlns='urn:test:queue-barrier'/></iq>")?;
        loop {
            set_client_deadline(alice, deadline)?;
            let reply = alice.receive()?;
            if reply.name == "iq" {
                assert_eq!(reply.attribute("id"), Some("processed"));
                assert_eq!(reply.attribute("type"), Some("error"));
                reply
                    .child("jabber:client", "error")?
                    .child("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable")?;
                break;
            }
            reply.assert_name("jabber:client", "message");
            assert_eq!(reply.attribute("id"), Some(id.as_str()));
            assert_eq!(reply.attribute("type"), Some("error"));
            reply
                .child("jabber:client", "error")?
                .child("urn:ietf:params:xml:ns:xmpp-stanzas", "resource-constraint")?;
            rejected = true;
        }
        if rejected {
            break;
        }
    }
    assert!(
        rejected,
        "queue did not fill within the message budget and deadline"
    );
    Ok(())
}

#[test]
fn full_link_queue_answers_resource_constraint() -> TestResult {
    let mut fixture = SingleServer::start(
        "[limits.s2s]\nmax_queued_stanzas_per_link=2\nstalled_write_timeout_secs=60\n[limits.c2s.profiles.default]\nincoming_stanzas_per_connection={per_second=10000,burst=10000}\nincoming_xml_per_connection={bytes_per_second=67108864,burst_bytes=67108864}",
    )?;
    let listener = RawS2sListener::bind()?;
    listener.set_receive_buffer_size(1024)?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["b.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat'><body>establish</body></message>")?;
    let mut peer = listener.accept("b.test", "a.test", config, true)?;
    peer.receive()?.assert_xml("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='chat'><body>establish</body></message>")?;
    authentication(&fixture.suite, "outbound", "success", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 1")?;
    fill_link_queue(&mut alice, "bob@b.test/phone")?;
    fixture
        .suite
        .wait_for_metrics("queue-full admission", |body| {
            super::sample(
                body,
                "lonewolf_s2s_admission_rejections_total{reason=\"queue_full\"}",
            )
            .is_ok_and(|count| count > 0)
        })?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 1")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 2")?;
    fixture.suite.wait_for_metrics("queued XML bytes", |body| {
        super::sample(body, "lonewolf_s2s_outbound_queued_bytes").is_ok_and(|count| count > 0)
    })?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    alice.close()?;
    let state = fixture
        .suite
        .stop_with_s2s_state()?
        .ok_or("missing active shutdown state")?;
    assert_eq!(state.dropped_shutdown, 2);
    assert!(state.dropped_connection_lost <= 1, "{state:?}");
    assert_eq!(state.queued_stanzas, 0);
    assert_eq!(state.queued_bytes, 0);
    drop(peer);
    fixture.dns.stop()
}

#[test]
fn stanza_received_on_outbound_stream_gets_not_authorized() -> TestResult {
    let mut fixture = SingleServer::start("")?;
    let listener = RawS2sListener::bind()?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["b.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    alice
        .send("<message to='bob@b.test/phone' type='chat'><body>one direction</body></message>")?;
    let mut peer = listener.accept("b.test", "a.test", config, true)?;
    peer.receive()?.assert_xml("<message xmlns='jabber:server' from='alice@a.test/desk' to='bob@b.test/phone' type='chat'><body>one direction</body></message>")?;
    authentication(&fixture.suite, "outbound", "success", 1)?;
    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk'><body>wrong direction</body></message>")?;
    peer.expect_stream_error("not-authorized")?;
    closed(&fixture.suite, "outbound", "not_authorized", 1)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_dns_resolutions_total{outcome=\"srv\"} 1")?;
    alice.close()?;
    fixture.stop()
}

fn expect_error_reply(
    client: &mut crate::support::Client,
    id: &str,
    condition: &str,
) -> TestResult {
    let reply = client.receive()?;
    reply.assert_name("jabber:client", "message");
    assert_eq!(reply.attribute("type"), Some("error"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    reply
        .child("jabber:client", "error")?
        .child("urn:ietf:params:xml:ns:xmpp-stanzas", condition)?;
    Ok(())
}

#[test]
fn full_link_table_bounces_the_longest_connection_attempt_with_remote_server_timeout() -> TestResult
{
    let mut fixture =
        SingleServer::start("[limits.s2s]\nmax_outbound_links=2\nnegotiation_timeout_secs=300")?;
    let silent = RawS2sListener::bind()?;
    let port = silent.address()?.port();
    fixture
        .dns
        .srv("first.test", &[(0, 0, port, "server.silent.test")]);
    fixture
        .dns
        .srv("second.test", &[(0, 0, port, "server.silent.test")]);
    fixture.dns.a("server.silent.test", Ipv4Addr::LOCALHOST);
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    alice
        .send("<message to='bob@first.test' type='chat' id='first'><body>first</body></message>")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"connecting\"} 1")?;
    alice.send(
        "<message to='bob@second.test' type='chat' id='second'><body>second</body></message>",
    )?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"connecting\"} 2")?;
    carol.send(
        "<message to='dave@third.test' type='chat' id='third'><body>third</body></message>",
    )?;
    expect_error_reply(&mut alice, "first", "remote-server-timeout")?;
    expect_error_reply(&mut carol, "third", "remote-server-not-found")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"connecting\"} 1")?;
    alice.close()?;
    carol.close()?;
    fixture.stop()
}

#[test]
fn cached_failures_of_one_account_give_way_to_a_new_domain_of_another() -> TestResult {
    let mut fixture = SingleServer::start("[limits.s2s]\nmax_outbound_links=2")?;
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    for domain in ["x1.test", "x2.test"] {
        alice.send(&format!(
            "<message to='bob@{domain}' type='chat' id='{domain}'><body>fill</body></message>"
        ))?;
        expect_error_reply(&mut alice, domain, "remote-server-not-found")?;
    }
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"backoff\"} 2")?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    carol.send("<message to='dave@y.test' type='chat' id='new'><body>new</body></message>")?;
    expect_error_reply(&mut carol, "new", "remote-server-not-found")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"backoff\"} 2")?;
    alice.close()?;
    carol.close()?;
    fixture.stop()
}

#[test]
fn links_to_one_server_give_way_to_a_new_domain_of_another_account() -> TestResult {
    let mut fixture = SingleServer::start("[limits.s2s]\nmax_outbound_links=2")?;
    let listener = RawS2sListener::bind()?;
    for domain in ["x1.evil.test", "x2.evil.test"] {
        fixture.dns.srv(
            domain,
            &[(0, 0, listener.address()?.port(), "server.evil.test")],
        );
    }
    fixture.dns.a("server.evil.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["*.evil.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    let mut peers = Vec::new();
    for domain in ["x1.evil.test", "x2.evil.test"] {
        alice.send(&format!(
            "<message to='u@{domain}' type='chat' id='{domain}'><body>hold</body></message>"
        ))?;
        let mut peer = listener.accept(domain, "a.test", config.clone(), true)?;
        peer.receive()?.assert_name("jabber:server", "message");
        peers.push(peer);
    }
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 2")?;
    carol.send(
        "<message to='dave@third.test' type='chat' id='third'><body>third</body></message>",
    )?;
    expect_error_reply(&mut carol, "third", "remote-server-not-found")?;
    peers[0].answer_close()?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_evictions_total{entry=\"established\"} 1")?;
    fixture.suite.wait_for_metric(
        "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"evicted\"} 1",
    )?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 1")?;
    peers[1].close()?;
    alice.close()?;
    carol.close()?;
    fixture.stop()
}

#[test]
fn an_evicted_link_bounces_its_unsent_stanzas_with_remote_server_timeout() -> TestResult {
    let mut fixture = SingleServer::start(
        "[limits.s2s]\nmax_outbound_links=1\nmax_queued_stanzas_per_link=2\nstalled_write_timeout_secs=60\n[limits.c2s.profiles.default]\nincoming_stanzas_per_connection={per_second=10000,burst=10000}\nincoming_xml_per_connection={bytes_per_second=67108864,burst_bytes=67108864}",
    )?;
    let listener = RawS2sListener::bind()?;
    listener.set_receive_buffer_size(1024)?;
    fixture.dns.srv(
        "b.test",
        &[(0, 0, listener.address()?.port(), "server.b.test")],
    );
    fixture.dns.a("server.b.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["b.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    alice.send("<message to='bob@b.test/phone' type='chat'><body>establish</body></message>")?;
    let mut peer = listener.accept("b.test", "a.test", config, true)?;
    peer.receive()?.assert_name("jabber:server", "message");
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 1")?;
    fill_link_queue(&mut alice, "bob@b.test/phone")?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 2")?;
    carol.send(
        "<message to='dave@third.test' type='chat' id='third'><body>third</body></message>",
    )?;
    expect_error_reply(&mut carol, "third", "remote-server-not-found")?;
    peer.drain_until_footer()?;
    peer.send_footer()?;
    set_client_deadline(&mut alice, Instant::now() + Duration::from_secs(10))?;
    for _ in 0..2 {
        let reply = alice.receive()?;
        reply.assert_name("jabber:client", "message");
        assert_eq!(reply.attribute("type"), Some("error"), "{reply:?}");
        reply.child("jabber:client", "error")?.child(
            "urn:ietf:params:xml:ns:xmpp-stanzas",
            "remote-server-timeout",
        )?;
    }
    fixture.suite.wait_for_metric(
        "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"evicted\"} 1",
    )?;
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_queued_stanzas 0")?;
    alice.close()?;
    carol.close()?;
    fixture.stop()
}

#[test]
fn an_evicted_bidirectional_link_delivers_what_the_peer_sends_before_its_closing_tag() -> TestResult
{
    let mut fixture = SingleServer::start_bidirectional("[limits.s2s]\nmax_outbound_links=1")?;
    let (listener, config) = super::bidi::outbound_listener(&fixture)?;
    fixture.suite.create_account("alice", PASSWORD)?;
    fixture.suite.create_account("carol", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut carol = fixture.suite.connect("carol", PASSWORD, "desk")?;
    alice.send("<message type='chat' to='bob@b.test/phone'><body>open link</body></message>")?;
    let (mut peer, requested) = listener.accept_offering_bidi("b.test", "a.test", config)?;
    assert!(requested, "the link did not ask for a bidirectional stream");
    peer.receive()?.assert_name("jabber:server", "message");
    fixture
        .suite
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 1")?;
    carol.send(
        "<message to='dave@third.test' type='chat' id='third'><body>third</body></message>",
    )?;
    expect_error_reply(&mut carol, "third", "remote-server-not-found")?;
    assert_eq!(peer.drain_until_footer()?, 0);
    peer.send("<message from='bob@b.test/phone' to='alice@a.test/desk' type='chat'><body>in flight</body></message>")?;
    peer.send_footer()?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@b.test/phone' to='alice@a.test/desk' type='chat'><body>in flight</body></message>")?;
    fixture.suite.wait_for_metric(
        "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"evicted\"} 1",
    )?;
    alice.close()?;
    carol.close()?;
    fixture.stop()
}

#[test]
fn an_evicted_link_gives_back_its_closing_share_once_its_stream_is_closed() -> TestResult {
    let mut fixture = SingleServer::start("[limits.s2s]\nmax_outbound_links=2")?;
    let listener = RawS2sListener::bind()?;
    let domains = [
        "x1.evil.test",
        "x2.evil.test",
        "x3.evil.test",
        "x4.evil.test",
    ];
    for domain in domains {
        fixture.dns.srv(
            domain,
            &[(0, 0, listener.address()?.port(), "server.evil.test")],
        );
    }
    fixture.dns.a("server.evil.test", Ipv4Addr::LOCALHOST);
    let config = peer::server_config(
        &fixture.ca,
        fixture
            .ca
            .server(fixture.directory.path(), "peer", &["*.evil.test"])?,
        "a.test",
    )?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut peers = Vec::new();
    for domain in domains {
        alice.send(&format!(
            "<message to='u@{domain}' type='chat'><body>hold</body></message>"
        ))?;
        let mut peer = listener.accept(domain, "a.test", config.clone(), true)?;
        peer.receive()?.assert_name("jabber:server", "message");
        peers.push(peer);
        match domain {
            "x2.evil.test" => {
                fixture
                    .suite
                    .wait_for_metric("lonewolf_s2s_outbound_links{state=\"ready\"} 2")?;
            }
            "x3.evil.test" => {
                peers[0].answer_close()?;
                fixture.suite.wait_for_metric(
                    "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"evicted\"} 1",
                )?;
            }
            _ => {}
        }
    }
    peers[1].answer_close()?;
    fixture.suite.wait_for_metric(
        "lonewolf_s2s_streams_closed_total{direction=\"outbound\",outcome=\"evicted\"} 2",
    )?;
    peers[2].close()?;
    peers[3].close()?;
    alice.close()?;
    fixture.stop()
}
