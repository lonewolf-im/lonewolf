// SPDX-License-Identifier: Apache-2.0

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use nix::sys::signal::Signal;

use super::resets::reset_before_and_during_accept;
use super::{AcmeFault, AcmeStage, C2sSuite, FakeAcmeCa, TestResult, ports};

fn assert_resets_do_not_fail_the_next_validation(ip: IpAddr) -> TestResult {
    let ca = FakeAcmeCa::start()?;
    ca.set_fault(AcmeStage::Authorization, AcmeFault::Hold);
    let mut server = C2sSuite::managed(&ca)?;
    let (reservation, address) = ports::reserve_loopback_address(ip)?;
    server.reserve_listener(reservation, address)?;
    server.start(&ca)?;
    ca.wait_for(AcmeStage::Authorization)?;
    assert_eq!(server.challenge.ip(), ip);
    // A pause of one second for each reset would outlast the timeout of the validation request.
    reset_before_and_during_accept(server.challenge, |signal| server.signal(signal))?;
    ca.release(AcmeStage::Authorization);
    server.wait_certificate(None)?;
    assert_eq!(ca.counts().callbacks.len(), 1);
    assert_eq!(ca.counts().at(AcmeStage::NewOrder), 1);
    assert!(server.stop(Signal::SIGTERM)?.success());
    Ok(())
}

#[test]
fn ipv4_connections_reset_before_accept_do_not_fail_the_next_validation() -> TestResult {
    assert_resets_do_not_fail_the_next_validation(Ipv4Addr::LOCALHOST.into())
}

#[test]
fn ipv6_connections_reset_before_accept_do_not_fail_the_next_validation() -> TestResult {
    assert_resets_do_not_fail_the_next_validation(Ipv6Addr::LOCALHOST.into())
}
