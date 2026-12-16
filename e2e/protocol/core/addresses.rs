// SPDX-License-Identifier: Apache-2.0

use crate::support::component::ComponentClient;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::{Client, PASSWORD, TestResult, barrier};

const COMPONENT: &str = "rooms.a.test";
const SECRET: &str = "component-test-secret-0001";
const ALICE: &str = "alice@a.test/desk \u{1fac6}";
const NEWER: [&str; 3] = ["\u{1f642}", "desk \u{1f914}", "\u{1c90}\u{1e900}\u{1fac6}"];
const UNASSIGNED: &str = "\u{378}";

fn start() -> TestResult<(SingleServer, Client)> {
    let mut fixture = SingleServer::start_bidirectional(&format!(
        "[[components.listeners]]\naddress='127.0.0.1:0'\n[components.domains.'{COMPONENT}']\nsecret='{SECRET}'"
    ))?;
    fixture.suite.use_default_stanza_pool()?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let alice = fixture.suite.connect("alice", PASSWORD, "desk \u{1fac6}")?;
    Ok((fixture, alice))
}

fn message(namespace: &str, from: &str, to: &str) -> String {
    format!(
        "<message xmlns='{namespace}' type='chat' from='{from}' to='{to}'><body>hi</body></message>"
    )
}

#[test]
fn another_server_exchanges_messages_with_characters_added_after_unicode_6_3() -> TestResult {
    let (mut fixture, mut alice) = start()?;
    let mut peer = authenticated(&fixture)?;
    for resource in NEWER {
        let bob = format!("bob@b.test/{resource}");
        for from in [bob.as_str(), "carol@b.test/tablet"] {
            peer.send(&message("jabber:server", from, ALICE))?;
            alice.expect_xml(&message("jabber:client", from, ALICE))?;
        }
        alice.send(&message("jabber:client", ALICE, &bob))?;
        peer.receive()?
            .assert_xml(&message("jabber:server", ALICE, &bob))?;
    }
    peer.close()?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn a_component_exchanges_messages_with_characters_added_after_unicode_6_3() -> TestResult {
    let (mut fixture, mut alice) = start()?;
    let mut component = ComponentClient::authenticated(&fixture.suite, COMPONENT, SECRET)?;
    for resource in NEWER {
        let room = format!("room@{COMPONENT}/{resource}");
        for from in [room.as_str(), "room@rooms.a.test/carol"] {
            component.send(&message("jabber:component:accept", from, ALICE))?;
            alice.expect_xml(&message("jabber:client", from, ALICE))?;
        }
        alice.send(&message("jabber:client", ALICE, &room))?;
        component.expect_xml(&message("jabber:component:accept", ALICE, &room))?;
    }
    component.close()?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn an_unassigned_character_is_not_valid_in_an_address() -> TestResult {
    let (mut fixture, mut alice) = start()?;
    let mut component = ComponentClient::authenticated(&fixture.suite, COMPONENT, SECRET)?;
    for from in [
        format!("room@{COMPONENT}/{UNASSIGNED}"),
        format!("room@{COMPONENT}/carol"),
    ] {
        component.send(&message("jabber:component:accept", &from, ALICE))?;
    }
    alice.expect_xml(&message("jabber:client", "room@rooms.a.test/carol", ALICE))?;
    component.close()?;
    let mut peer = authenticated(&fixture)?;
    peer.send(&message(
        "jabber:server",
        &format!("bob@b.test/{UNASSIGNED}"),
        ALICE,
    ))?;
    peer.expect_stream_error("improper-addressing")?;
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}
