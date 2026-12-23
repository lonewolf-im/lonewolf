// SPDX-License-Identifier: Apache-2.0

use std::thread;
use std::time::{Duration, Instant};

use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::xml::Element;
use crate::support::{Client, TestResult, barrier};

use super::fixtures::{EXTENSIONS, INFO, capabilities, disco_info, suite, user, verification};

const MOOD: &str = "http://jabber.org/protocol/mood";
const TUNE: &str = "http://jabber.org/protocol/tune";
const NODE: &str = "https://client.example";

fn announce(client: &mut Client, hash: Option<&str>, ver: &str) -> TestResult {
    client.send(&format!(
        "<presence>{}</presence>",
        capabilities(hash, NODE, ver)
    ))
}

/// Returns the ID of the next request, which must ask `to` for the content of `ver`.
fn expect_request(client: &mut Client, to: &str, ver: &str) -> TestResult<String> {
    let mut request = client.receive()?;
    while request.name == "presence" {
        request = client.receive()?;
    }
    request_id(request, "jabber:client", "localhost", to, ver)
}

fn request_id(
    request: Element,
    namespace: &str,
    from: &str,
    to: &str,
    ver: &str,
) -> TestResult<String> {
    let id = request.attribute("id").ok_or("missing request ID")?.into();
    request.without_attribute("id").assert_xml(&format!(
        "<iq xmlns='{namespace}' type='get' from='{from}' to='{to}'><query xmlns='{INFO}' node='{NODE}#{ver}'/></iq>"
    ))?;
    Ok(id)
}

fn answer(client: &mut Client, id: &str, nodes: &[&str]) -> TestResult {
    client.send(&format!(
        "<iq type='result' to='localhost' id='{id}'>{}</iq>",
        disco_info(nodes)
    ))
}

fn queries(outcome: &str, count: u64) -> String {
    format!("lonewolf_pep_capability_queries_total{{outcome=\"{outcome}\"}} {count}")
}

fn tracked(origin: &str, count: u64) -> String {
    format!("lonewolf_pep_tracked_resources{{origin=\"{origin}\"}} {count}")
}

fn cached(count: u64) -> String {
    format!("lonewolf_pep_capability_cache_entries {count}")
}

#[test]
fn a_verified_answer_serves_every_client_with_the_same_capabilities() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let tune = verification(&[TUNE]);
    announce(&mut alice, Some("sha-1"), &tune)?;
    let id = expect_request(&mut alice, "alice@localhost/desk", &tune)?;
    answer(&mut alice, &id, &[TUNE])?;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;

    let mood = verification(&[MOOD]);
    announce(&mut bob, Some("sha-1"), &tune)?;
    announce(&mut bob, Some("sha-1"), &mood)?;
    let id = expect_request(&mut bob, "bob@localhost/desk", &mood)?;
    answer(&mut bob, &id, &[MOOD])?;
    suite.wait_for_metric(&queries("verified", 2))?;
    suite.wait_for_metric(&tracked("local", 2))?;

    alice.close()?;
    suite.wait_for_metric(&tracked("local", 1))?;
    bob.close()
}

#[test]
fn an_answer_that_does_not_match_is_not_used_for_another_client() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let tune = verification(&[TUNE]);
    announce(&mut alice, Some("sha-1"), &tune)?;
    let id = expect_request(&mut alice, "alice@localhost/desk", &tune)?;
    announce(&mut bob, Some("sha-1"), &tune)?;
    answer(&mut alice, &id, &[MOOD])?;
    let id = expect_request(&mut bob, "bob@localhost/desk", &tune)?;
    suite.wait_for_metric(&queries("mismatch", 1))?;
    suite.wait_for_metric(&cached(0))?;
    answer(&mut bob, &id, &[TUNE])?;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;
    alice.close()?;
    bob.close()
}

#[test]
fn only_capabilities_with_a_hash_are_asked_for() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let tune = verification(&[TUNE]);
    alice.send("<presence/>")?;
    announce(&mut alice, None, &verification(&[MOOD]))?;
    announce(&mut alice, Some("sha-1"), &tune)?;
    expect_request(&mut alice, "alice@localhost/desk", &tune)?;
    alice.close()
}

#[test]
fn each_client_answers_for_itself_when_the_hash_is_not_supported() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    announce(&mut alice, Some("sha-256"), "same")?;
    let id = expect_request(&mut alice, "alice@localhost/desk", "same")?;
    answer(&mut alice, &id, &[TUNE])?;
    suite.wait_for_metric(&queries("unsupported_hash", 1))?;
    announce(&mut bob, Some("sha-256"), "same")?;
    let id = expect_request(&mut bob, "bob@localhost/desk", "same")?;
    answer(&mut bob, &id, &[MOOD])?;
    suite.wait_for_metric(&queries("unsupported_hash", 2))?;
    suite.wait_for_metric(&cached(0))?;
    alice.close()?;
    bob.close()
}

#[test]
fn a_client_that_does_not_answer_delays_another_only_until_the_timeout() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let tune = verification(&[TUNE]);
    announce(&mut alice, Some("sha-1"), &tune)?;
    expect_request(&mut alice, "alice@localhost/desk", &tune)?;
    announce(&mut bob, Some("sha-1"), &tune)?;

    let timeout = queries("timeout", 1);
    let deadline = Instant::now() + Duration::from_secs(40);
    while !suite.scrape_metrics()?.lines().any(|line| line == timeout) {
        assert!(Instant::now() < deadline, "the request did not time out");
        thread::sleep(Duration::from_millis(100));
    }
    let id = expect_request(&mut bob, "bob@localhost/desk", &tune)?;
    answer(&mut bob, &id, &[TUNE])?;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;
    alice.close()?;
    bob.close()
}

/// Starts a server where `bob@b.test` and alice see each other's presence.
fn start_with_contact() -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture = SingleServer::start_bidirectional_with_extensions("", EXTENSIONS)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    alice.send("<presence type='subscribed' to='bob@b.test'/>")?;
    barrier(&mut alice)?;
    peer.send("<presence type='subscribe' from='bob@b.test' to='alice@a.test'/>")?;
    let approval = peer.receive()?;
    approval.assert_name("jabber:server", "presence");
    assert_eq!(approval.attribute("type"), Some("subscribed"));
    alice.send("<presence type='subscribe' to='bob@b.test'/>")?;
    let request = peer.receive()?;
    assert_eq!(request.attribute("type"), Some("subscribe"), "{request:?}");
    peer.send("<presence type='subscribed' from='bob@b.test' to='alice@a.test'/>")?;
    Ok((fixture, peer, alice))
}

fn announce_from(peer: &mut RawS2sPeer, from: &str, ver: &str) -> TestResult {
    peer.send(&format!(
        "<presence from='{from}' to='alice@a.test'>{}</presence>",
        capabilities(Some("sha-1"), NODE, ver)
    ))
}

fn expect_contact_request(peer: &mut RawS2sPeer, to: &str, ver: &str) -> TestResult<String> {
    request_id(peer.receive()?, "jabber:server", "alice@a.test", to, ver)
}

#[test]
fn a_contact_on_another_server_is_asked_in_the_name_of_the_account() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let tune = verification(&[TUNE]);
    let mood = verification(&[MOOD]);
    announce_from(&mut peer, "stranger@b.test/desk", &mood)?;
    announce_from(&mut peer, "bob@b.test/desk", &tune)?;
    let id = expect_contact_request(&mut peer, "bob@b.test/desk", &tune)?;
    peer.send(&format!(
        "<iq type='result' from='bob@b.test/desk' to='alice@a.test' id='{id}'>{}</iq>",
        disco_info(&[TUNE])
    ))?;
    let suite = &fixture.suite;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;
    suite.wait_for_metric(&tracked("remote", 1))?;

    peer.send("<presence type='unavailable' from='bob@b.test/desk' to='alice@a.test'/>")?;
    suite.wait_for_metric(&tracked("remote", 0))?;
    alice.close()?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_contact_with_many_resources_keeps_only_the_most_recent() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    for resource in 0..10 {
        peer.send(&format!(
            "<presence from='bob@b.test/{resource}' to='alice@a.test'/>"
        ))?;
    }
    let suite = &fixture.suite;
    suite.wait_for_metric("lonewolf_pep_tracking_evictions_total{reason=\"contact_limit\"} 2")?;
    suite.wait_for_metric(&tracked("remote", 8))?;
    alice.close()?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_deleted_account_leaves_no_tracked_resource() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    alice.send("<presence/>")?;
    peer.send("<presence from='bob@b.test/desk' to='alice@a.test'/>")?;
    let suite = &fixture.suite;
    suite.wait_for_metric(&tracked("local", 1))?;
    suite.wait_for_metric(&tracked("remote", 1))?;
    suite.delete_account("alice")?;
    suite.wait_for_metric(&tracked("local", 0))?;
    suite.wait_for_metric(&tracked("remote", 0))?;
    drop(alice);
    drop(peer);
    fixture.stop()
}
