// SPDX-License-Identifier: Apache-2.0

use std::net::SocketAddr;
use std::sync::Arc;

use nix::sys::signal::Signal;

use super::*;
use support::federation::{
    FederationCa,
    peer::{self as s2s, RawS2sListener, RawS2sPeer},
};

const DOMAIN: &str = "xmpp.example.test";
const CONFERENCE: &str = "conference.xmpp.example.test";
const BOB: &str = "bob@b.test/phone";
const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";

struct Remote {
    _directory: tempfile::TempDir,
    key: Arc<rustls::sign::CertifiedKey>,
    listener: RawS2sListener,
}

fn start(ca: &FakeAcmeCa) -> TestResult<(C2sSuite, Remote)> {
    let directory = tempfile::tempdir()?;
    let remote_ca = FederationCa::new(directory.path())?;
    let remote = Remote {
        key: remote_ca.server(directory.path(), "remote", &["b.test"])?,
        listener: RawS2sListener::bind()?,
        _directory: directory,
    };
    let mut server = C2sSuite::configure(
        ca,
        "[hosts.\"xmpp.example.test\"]\nextensions=['disco','muc']\n[hosts.\"xmpp.example.test\".tls]\nprovider='letsencrypt'",
        "[metrics]\nenabled=true\naddress='127.0.0.1:0'",
    )?;
    let config = server.config()?.replace(
        "[s2s]\nenabled = false",
        &format!(
            "[s2s]\nenabled=true\nbidirectional=false\nlisteners=[{{address='127.0.0.1:0'}}]\n[s2s.tls]\ntrust_anchors_path={:?}\n[s2s.routes]\n'b.test'=['{}']",
            remote_ca.trust_anchors_path(),
            remote.listener.address()?
        ),
    );
    server.replace_config(&config)?;
    server.start_once(ca)?;
    Ok((server, remote))
}

fn s2s_address(server: &C2sSuite) -> TestResult<SocketAddr> {
    Ok(*server
        .s2s
        .as_ref()
        .and_then(|addresses| addresses.first())
        .ok_or("missing S2S listener")?)
}

fn sign_in(server: &C2sSuite, remote: &Remote, to: &str) -> TestResult<(RawS2sPeer, Vec<u8>)> {
    let mut peer = RawS2sPeer::connect(s2s_address(server)?, "b.test", to)?;
    peer.expect_starttls_features()?;
    let mut peer = peer.start_tls(support::tls::with_client_certificate(
        &server.tls,
        Arc::clone(&remote.key),
    ))?;
    let certificate = peer
        .peer_certificates()
        .ok_or("missing server certificate")?[0]
        .to_vec();
    peer.expect_external_offered()?;
    peer.auth_external(Some("b.test"))?;
    peer.expect_sasl_success()?;
    Ok((peer.restart("b.test", to)?, certificate))
}

#[test]
fn conference_domain_federates_with_its_own_automatic_certificate() -> TestResult {
    let mut ca = FakeAcmeCa::start()?;
    let (mut server, remote) = start(&ca)?;
    let host_certificate = server.wait_certificate(None)?;
    server.wait_for_metric(&format!(
        "lonewolf_acme_certificate_ready{{host=\"{CONFERENCE}\"}} 1"
    ))?;

    let (mut inbound, certificate) = sign_in(&server, &remote, CONFERENCE)?;
    assert_ne!(certificate, host_certificate);
    inbound.send(&format!(
        "<iq type='get' id='service-info' from='{BOB}' to='{CONFERENCE}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let mut outbound = remote.listener.accept(
        "b.test",
        CONFERENCE,
        s2s::server_config_with_roots(
            server.roots.clone(),
            Arc::clone(&remote.key),
            CONFERENCE,
            rustls::DEFAULT_VERSIONS,
        )?,
        true,
    )?;
    assert_eq!(
        outbound
            .peer_certificates()
            .ok_or("missing client certificate")?[0]
            .as_ref(),
        certificate
    );
    let reply = outbound.receive()?;
    reply.assert_name("jabber:server", "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some("service-info"), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(CONFERENCE), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(BOB), "{reply:?}");
    inbound.close()?;
    outbound.close()?;

    let counts = ca.counts();
    let mut ordered: Vec<_> = counts.orders.iter().map(|(_, dns)| dns.as_str()).collect();
    ordered.sort_unstable();
    assert_eq!(ordered, [CONFERENCE, DOMAIN]);
    assert!(counts.errors.is_empty(), "{counts:?}");
    assert!(server.stop(Signal::SIGTERM)?.success());

    ca.offline();
    server.start_once(&ca)?;
    let (mut cached, cached_certificate) = sign_in(&server, &remote, CONFERENCE)?;
    assert_eq!(cached_certificate, certificate);
    cached.close()?;
    assert!(server.stop(Signal::SIGTERM)?.success());
    Ok(())
}

#[test]
fn refused_conference_certificate_leaves_its_host_federating() -> TestResult {
    let ca = FakeAcmeCa::start()?;
    ca.set_fault(AcmeStage::Authorization, AcmeFault::DeniedFor(CONFERENCE));
    let (mut server, remote) = start(&ca)?;
    let host_certificate = server.wait_certificate(None)?;
    server.wait_for_metric(&format!(
        "lonewolf_acme_attempts_total{{host=\"{CONFERENCE}\",outcome=\"authorization\"}} 1"
    ))?;

    let (mut host, certificate) = sign_in(&server, &remote, DOMAIN)?;
    assert_eq!(certificate, host_certificate);
    host.close()?;
    let mut conference = RawS2sPeer::connect_with_response_from(
        s2s_address(&server)?,
        "b.test",
        CONFERENCE,
        DOMAIN,
    )?;
    conference.expect_stream_error("host-unknown")?;

    ca.release(AcmeStage::Authorization);
    assert!(server.stop(Signal::SIGTERM)?.success());
    Ok(())
}
