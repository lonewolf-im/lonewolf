// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

const ALICE: &str = "alice@a.test";
const BOB: &str = "bob@a.test";
const REMOTE: &str = "bob@b.test";

/// How many write transactions the server committed.
pub(super) fn commits(suite: &C2sSuite) -> TestResult<u64> {
    suite.metric_value("lonewolf_storage_commit_duration_seconds_count{store=\"primary\"}")
}

fn start() -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture =
        SingleServer::start_bidirectional_with_extensions("", "'roster', 'ping', 'blocking'")?;
    let peer = authenticated(&fixture)?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    Ok((fixture, peer, alice))
}

/// Returns the types of the presence that comes before the answer to a ping.
fn presence_before_pong(
    mut receive: impl FnMut() -> TestResult<Element>,
) -> TestResult<Vec<String>> {
    let mut kinds = Vec::new();
    loop {
        let stanza = receive()?;
        if stanza.name == "iq" {
            return Ok(kinds);
        }
        kinds.push(stanza.attribute("type").unwrap_or("available").into());
    }
}

fn ask(client: &mut Client, kind: &str, to: &str) -> TestResult<Vec<String>> {
    client.send(&format!(
        "<presence type='{kind}' to='{to}'/><iq type='get' id='pong' to='a.test'><ping xmlns='urn:xmpp:ping'/></iq>"
    ))?;
    presence_before_pong(|| client.receive())
}

fn ask_from_peer(peer: &mut RawS2sPeer, kind: &str, to: &str) -> TestResult<Vec<String>> {
    peer.send(&format!(
        "<presence type='{kind}' from='{REMOTE}' to='{to}'/><iq type='get' id='pong' from='b.test' to='a.test'><ping xmlns='urn:xmpp:ping'/></iq>"
    ))?;
    presence_before_pong(|| peer.receive())
}

#[test]
fn a_request_from_another_server_is_written_only_when_it_changes_a_subscription() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start()?;
    let suite = &fixture.suite;
    for (kind, written, expected) in [
        ("subscribe", 1, &[] as &[&str]),
        ("subscribe", 0, &[]),
        ("subscribed", 0, &[]),
        ("unsubscribed", 0, &[]),
        ("unsubscribe", 1, &["unsubscribed"]),
        ("unsubscribe", 0, &[]),
        ("subscribe", 1, &[]),
    ] {
        let before = commits(suite)?;
        let replies = ask_from_peer(&mut peer, kind, ALICE)?;
        assert_eq!(commits(suite)?, before + written, "{kind}");
        assert_eq!(replies, expected, "{kind}");
    }
    for kind in ["subscribed", "subscribe"] {
        let before = commits(suite)?;
        ask(&mut alice, kind, REMOTE)?;
        assert_eq!(commits(suite)?, before + 1, "{kind}");
        assert_eq!(peer.receive()?.attribute("type"), Some(kind));
    }
    for (kind, written, expected) in [
        ("subscribe", 0, &["subscribed"] as &[&str]),
        ("subscribed", 1, &[]),
        ("subscribed", 0, &[]),
        ("unsubscribed", 1, &[]),
        ("unsubscribed", 0, &[]),
        ("unsubscribe", 1, &["unsubscribed"]),
        ("unsubscribe", 0, &[]),
    ] {
        let before = commits(suite)?;
        let replies = ask_from_peer(&mut peer, kind, ALICE)?;
        assert_eq!(commits(suite)?, before + written, "{kind}");
        assert_eq!(replies, expected, "{kind}");
    }
    alice.close()?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_request_from_another_server_to_a_missing_account_is_not_written() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start()?;
    let before = commits(&fixture.suite)?;
    for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
        assert!(
            ask_from_peer(&mut peer, kind, "missing@a.test")?.is_empty(),
            "{kind}"
        );
        assert_eq!(commits(&fixture.suite)?, before, "{kind}");
    }
    alice.close()?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_request_from_a_client_is_written_only_when_it_changes_a_subscription() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start()?;
    let suite = &fixture.suite;
    suite.create_account("bob", PASSWORD)?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    for (from_alice, kind, written) in [
        (true, "subscribe", 1),
        (true, "subscribe", 0),
        (false, "unsubscribed", 1),
        (false, "unsubscribed", 0),
        (true, "subscribe", 1),
        (false, "subscribed", 1),
        (false, "subscribed", 0),
        (true, "subscribe", 0),
        (true, "unsubscribe", 1),
        (true, "unsubscribe", 0),
        (false, "subscribed", 1),
        (false, "subscribed", 0),
        (false, "unsubscribed", 1),
        (false, "unsubscribed", 0),
    ] {
        let (client, to) = if from_alice {
            (&mut alice, BOB)
        } else {
            (&mut bob, ALICE)
        };
        let before = commits(suite)?;
        assert!(ask(client, kind, to)?.is_empty(), "{kind} to {to}");
        assert_eq!(commits(suite)?, before + written, "{kind} to {to}");
    }
    for (kind, written) in [
        ("subscribe", 1),
        ("subscribe", 0),
        ("unsubscribe", 1),
        ("unsubscribe", 0),
    ] {
        let before = commits(suite)?;
        assert!(ask(&mut alice, kind, REMOTE)?.is_empty(), "{kind}");
        assert_eq!(commits(suite)?, before + written, "{kind}");
        assert_eq!(peer.receive()?.attribute("type"), Some(kind));
    }
    alice.close()?;
    bob.close()?;
    peer.close()?;
    fixture.stop()
}
