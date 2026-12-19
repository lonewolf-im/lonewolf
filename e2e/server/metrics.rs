// SPDX-License-Identifier: Apache-2.0

#![expect(
    unreachable_pub,
    reason = "Test targets compile shared fixtures as private modules."
)]

#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
#[path = "support/process.rs"]
mod process;

use process::{Server, TIMEOUT, request};

#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
#[path = "../support/ports.rs"]
mod ports;

#[path = "../support/resets.rs"]
mod resets;

use std::error::Error;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::time::Instant;

use nix::sys::signal::Signal;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn enabled_metrics_serve_openmetrics_and_stop_with_the_server() -> TestResult {
    let (_reservation, address) = ports::reserve_listener_address()?;
    let mut server = Server::start(
        &format!(
            "[logging]\nlevel = 'debug'\n[[c2s.listeners]]\naddress = '127.0.0.1:0'\n[metrics]\nenabled = true\naddress = '{address}'\n[admin]\nenabled = false\n"
        ),
        2,
    )?;
    server.ready()?;
    assert_eq!(server.metrics_address(), Some(address));
    let response = request(address, "/metrics")?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .ok_or("missing response body")?;
    assert!(headers.starts_with("HTTP/1.1 200 OK"), "{response}");
    assert!(
        headers
            .to_ascii_lowercase()
            .contains("content-type: application/openmetrics-text; version=1.0.0; charset=utf-8"),
        "{headers}"
    );
    assert!(
        body.lines().any(|line| line.starts_with(&format!(
            "lonewolf_build_info{{version=\"{}\"",
            env!("CARGO_PKG_VERSION")
        ))),
        "{body}"
    );
    assert!(
        body.lines()
            .any(|line| line.starts_with("process_cpu_seconds_total ")),
        "{body}"
    );
    assert!(
        body.lines()
            .any(|line| line == "lonewolf_log_dropped_lines_total 0"),
        "{body}"
    );
    assert!(!body.contains("lonewolf_s2s_"), "{body}");
    assert!(body.ends_with("# EOF\n"), "{body}");
    assert!(request(address, "/missing")?.starts_with("HTTP/1.1 404"));
    server.stop(Signal::SIGTERM)?;
    let _listener = ports::bind_released_listener(address, Instant::now() + TIMEOUT)?;
    Ok(())
}

#[test]
fn occupied_metrics_address_stops_startup_before_client_listeners() -> TestResult {
    let occupied = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let mut server = Server::start(
        &format!(
            "[[c2s.listeners]]\naddress = '127.0.0.1:0'\n[metrics]\nenabled = true\naddress = '{}'\n",
            occupied.local_addr()?
        ),
        2,
    )?;
    assert_eq!(server.wait()?.code(), Some(1));
    let error = server.logs()?.lines().last().unwrap_or_default().to_owned();
    assert!(error.starts_with("metrics service failed"), "{error}");
    assert!(!server.has_readiness()?);
    assert!(
        !server
            .directory
            .path()
            .join("run/lonewolf/admin.sock")
            .exists()
    );
    Ok(())
}

fn assert_resets_do_not_affect_later_scrapes(ip: IpAddr) -> TestResult {
    let mut server = Server::start(
        &format!(
            "[[c2s.listeners]]\naddress = '127.0.0.1:0'\n[metrics]\nenabled = true\naddress = '{}'\n[admin]\nenabled = false\n",
            SocketAddr::new(ip, 0)
        ),
        2,
    )?;
    server.ready()?;
    let address = server.metrics_address().ok_or("missing metrics address")?;
    assert_eq!(address.ip(), ip);
    resets::reset_before_and_during_accept(address, |signal| server.signal(signal))?;
    let response = request(address, "/metrics");
    // Check the server first, because its exit status and log explain a failed scrape.
    server.stop(Signal::SIGTERM)?;
    let response = response?;
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    Ok(())
}

#[test]
fn ipv4_connections_reset_before_accept_do_not_affect_later_scrapes() -> TestResult {
    assert_resets_do_not_affect_later_scrapes(Ipv4Addr::LOCALHOST.into())
}

#[test]
fn ipv6_connections_reset_before_accept_do_not_affect_later_scrapes() -> TestResult {
    assert_resets_do_not_affect_later_scrapes(Ipv6Addr::LOCALHOST.into())
}

#[test]
fn metrics_are_disabled_by_default() -> TestResult {
    let mut server = Server::start(
        "[[c2s.listeners]]\naddress = '127.0.0.1:0'\n[admin]\nenabled = false\n",
        2,
    )?;
    server.ready()?;
    assert_eq!(server.metrics_address(), None);
    server.stop(Signal::SIGINT)?;
    Ok(())
}
