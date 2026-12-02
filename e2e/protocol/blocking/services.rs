// SPDX-License-Identifier: Apache-2.0

use super::addressed::checked_error;
use super::mutations::{assert_result, send_change};
use crate::core::services::{joined, wait_for_count};
use crate::support::{C2sSuite, Client, PASSWORD, Signal, TestResult};

const BLOCK_SERVICE: &str = "<item jid='echo.localhost'/>";

fn suite() -> TestResult<(C2sSuite, Client, Client)> {
    let suite = C2sSuite::with_extensions("'blocking', 'test-service'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let alice = suite.connect("alice", PASSWORD, "desk")?;
    let bob = suite.connect("bob", PASSWORD, "phone")?;
    Ok((suite, alice, bob))
}

fn change(client: &mut Client, command: &str, items: &str) -> TestResult {
    send_change(client, command, items)?;
    assert_result(&client.receive()?);
    Ok(())
}

fn join(alice: &mut Client, bob: &mut Client, target: &str) -> TestResult {
    alice.send(&format!("<presence to='{target}'/>"))?;
    assert_eq!(joined(alice)?, 1, "alice must have joined through {target}");
    assert_eq!(
        joined(bob)?,
        1,
        "bob must see alice joined through {target}"
    );
    Ok(())
}

#[test]
fn blocked_service_still_receives_unavailable() -> TestResult {
    let (mut suite, mut alice, mut bob) = suite()?;
    for target in ["echo.localhost", "room@echo.localhost/nick"] {
        join(&mut alice, &mut bob, target)?;
        change(&mut alice, "block", BLOCK_SERVICE)?;
        wait_for_count(&mut bob, 0)?;
        change(&mut alice, "unblock", BLOCK_SERVICE)?;
    }
    alice.close()?;
    bob.close()?;
    suite.stop()
}

#[test]
fn blocked_service_still_receives_unavailable_when_the_session_ends() -> TestResult {
    let (mut suite, mut alice, mut bob) = suite()?;
    join(&mut alice, &mut bob, "echo.localhost")?;
    change(&mut alice, "block", BLOCK_SERVICE)?;
    alice.close()?;
    wait_for_count(&mut bob, 0)?;
    bob.close()?;
    suite.stop()
}

#[test]
fn blocked_service_still_refuses_available_presence_messages_and_iqs() -> TestResult {
    let (mut suite, mut alice, mut bob) = suite()?;
    change(&mut alice, "block", BLOCK_SERVICE)?;
    for target in ["echo.localhost", "room@echo.localhost/nick"] {
        alice.send(&format!("<presence to='{target}' id='attempt'/>"))?;
        checked_error(&mut alice, "presence", true)?;
    }
    for (kind, target) in [
        ("chat", "echo.localhost"),
        ("groupchat", "room@echo.localhost"),
    ] {
        alice.send(&format!(
            "<message type='{kind}' to='{target}' id='attempt'><body>hello</body></message>"
        ))?;
        checked_error(&mut alice, "message", true)?;
    }
    for kind in ["get", "set"] {
        alice.send(&format!(
            "<iq type='{kind}' to='echo.localhost' id='attempt'><query xmlns='urn:lonewolf:test:service'/></iq>"
        ))?;
        checked_error(&mut alice, "iq", true)?;
    }
    assert_eq!(joined(&mut bob)?, 0);
    alice.close()?;
    bob.close()?;
    suite.stop()
}

#[test]
fn block_withdraws_a_join_that_was_still_in_flight() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'blocking', 'test-service-delayed-available'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    desk.send("<presence to='room@echo.localhost/a'/>")?;
    suite.wait_for_signal(Signal::ServicePresenceWaiting, 1)?;
    change(&mut phone, "block", BLOCK_SERVICE)?;
    bob.send("<iq type='get' to='echo.localhost' id='release'><release xmlns='urn:lonewolf:test:service'/></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' type='result' id='release' from='echo.localhost' to='bob@localhost/phone'/>")?;
    wait_for_count(&mut bob, 0)?;
    desk.close()?;
    assert_eq!(joined(&mut bob)?, 0);
    phone.close()?;
    bob.close()?;
    suite.stop()
}
