// SPDX-License-Identifier: Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use nix::sys::signal::Signal;

use super::{
    c2s_outbound as client, process::Server, resets::reset_before_and_during_accept, support::*,
};

const LIMITS: &str = "[limits.c2s.profiles.default]\nconnection_attempts_per_ip={per_second=1000,burst=1000}\n[limits.s2s]\nmax_connections_per_ip=256\nconnection_attempts_per_ip={per_second=1000,burst=1000}\n";

fn log_in_after_resets(
    fixture: &Fixture,
    server: &Server,
    c2s: SocketAddr,
    s2s: SocketAddr,
) -> Result {
    reset_before_and_during_accept(c2s, |signal| server.signal(signal))?;
    client::close(&mut client::client(fixture, c2s)?)?;
    reset_before_and_during_accept(s2s, |signal| server.signal(signal))?;
    let (mut peer, _) = start_tls(s2s, fixture.client(Some("peer.test"), false)?)?;
    external(&mut peer, HEADER)?;
    success(&mut peer, AUTH)?;
    close(&mut peer)
}

fn assert_resets_do_not_affect_later_peers(ip: IpAddr) -> Result {
    let mut fixture = Fixture::new()?;
    for kind in ["c2s", "s2s"] {
        fixture.config = fixture.config.replace(
            &format!("[[{kind}.listeners]]\naddress='127.0.0.1:0'"),
            &format!("[[{kind}.listeners]]\naddress='{}'", SocketAddr::new(ip, 0)),
        );
    }
    let (mut server, mut first, c2s, s2s) = client::start_inbound(&fixture, LIMITS)?;
    assert_eq!((c2s.ip(), s2s.ip()), (ip, ip));
    client::close(&mut first)?;
    let result = log_in_after_resets(&fixture, &server, c2s, s2s);
    // Check the server first, because its exit status and log explain a failed login.
    server.stop(Signal::SIGTERM)?;
    result
}

#[test]
fn ipv4_connections_reset_before_accept_do_not_affect_later_peers() -> Result {
    assert_resets_do_not_affect_later_peers(Ipv4Addr::LOCALHOST.into())
}

#[test]
fn ipv6_connections_reset_before_accept_do_not_affect_later_peers() -> Result {
    assert_resets_do_not_affect_later_peers(Ipv6Addr::LOCALHOST.into())
}
