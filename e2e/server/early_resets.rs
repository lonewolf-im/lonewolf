// SPDX-License-Identifier: Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use nix::sys::signal::Signal;
use socket2::SockRef;

use super::{c2s_outbound as client, process::Server, support::*};

// Two batches must fit in the listen queue of one worker.
const BATCH: usize = 50;
const LIMITS: &str = "[limits.c2s.profiles.default]\nconnection_attempts_per_ip={per_second=1000,burst=1000}\n[limits.s2s]\nmax_connections_per_ip=256\nconnection_attempts_per_ip={per_second=1000,burst=1000}\n";

fn reset_batch(address: SocketAddr) -> Result {
    let mut connections = Vec::with_capacity(BATCH);
    for _ in 0..BATCH {
        let connection = connect(address)?;
        SockRef::from(&connection).set_linger(Some(Duration::ZERO))?;
        connections.push(connection);
    }
    Ok(())
}

fn reset_before_and_during_accept(server: &Server, address: SocketAddr) -> Result {
    // A suspended server leaves the whole batch in the listen queue until after the resets.
    server.signal(Signal::SIGSTOP)?;
    let reset = reset_batch(address);
    server.signal(Signal::SIGCONT)?;
    reset?;
    reset_batch(address)
}

fn log_in_after_resets(
    fixture: &Fixture,
    server: &Server,
    c2s: SocketAddr,
    s2s: SocketAddr,
) -> Result {
    reset_before_and_during_accept(server, c2s)?;
    client::close(&mut client::client(fixture, c2s)?)?;
    reset_before_and_during_accept(server, s2s)?;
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
