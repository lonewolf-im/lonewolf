// SPDX-License-Identifier: Apache-2.0

use std::thread;
use std::time::{Duration, Instant};

use crate::support::{Client, TestResult};

use super::fixtures::{
    CLIENT_NODE, announce_from, answer, answer_from, capabilities, expect_contact_request,
    expect_request, start_with_contact, suite, user, verification,
};

const MOOD: &str = "http://jabber.org/protocol/mood";
const TUNE: &str = "http://jabber.org/protocol/tune";

fn announce(client: &mut Client, hash: Option<&str>, ver: &str) -> TestResult {
    client.send(&format!(
        "<presence>{}</presence>",
        capabilities(hash, CLIENT_NODE, ver)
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
    answer(&mut alice, "localhost", &id, &[TUNE])?;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;

    let mood = verification(&[MOOD]);
    announce(&mut bob, Some("sha-1"), &tune)?;
    announce(&mut bob, Some("sha-1"), &mood)?;
    let id = expect_request(&mut bob, "bob@localhost/desk", &mood)?;
    answer(&mut bob, "localhost", &id, &[MOOD])?;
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
    answer(&mut alice, "localhost", &id, &[MOOD])?;
    let id = expect_request(&mut bob, "bob@localhost/desk", &tune)?;
    suite.wait_for_metric(&queries("mismatch", 1))?;
    suite.wait_for_metric(&cached(0))?;
    answer(&mut bob, "localhost", &id, &[TUNE])?;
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
    answer(&mut alice, "localhost", &id, &[TUNE])?;
    suite.wait_for_metric(&queries("unsupported_hash", 1))?;
    announce(&mut bob, Some("sha-256"), "same")?;
    let id = expect_request(&mut bob, "bob@localhost/desk", "same")?;
    answer(&mut bob, "localhost", &id, &[MOOD])?;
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
    answer(&mut bob, "localhost", &id, &[TUNE])?;
    suite.wait_for_metric(&queries("verified", 1))?;
    suite.wait_for_metric(&cached(1))?;
    alice.close()?;
    bob.close()
}

#[test]
fn a_contact_on_another_server_is_asked_in_the_name_of_the_account() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let tune = verification(&[TUNE]);
    let mood = verification(&[MOOD]);
    announce_from(&mut peer, "stranger@b.test/desk", &mood)?;
    announce_from(&mut peer, "bob@b.test/desk", &tune)?;
    let id = expect_contact_request(&mut peer, "bob@b.test/desk", &tune)?;
    answer_from(&mut peer, "bob@b.test/desk", &id, &[TUNE])?;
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
