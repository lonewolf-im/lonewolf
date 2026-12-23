// SPDX-License-Identifier: Apache-2.0

use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::support::{PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    CLIENT_NODE, TUNE, answer, capabilities, close, create, expect_last_item, expect_news,
    expect_request, item, publish, suite, user, want,
};

const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/desk";
const TO_PHONE: [&str; 3] = [ALICE, PHONE, DESK];
const TO_BOB: [&str; 3] = [ALICE, BOB, DESK];

fn now() -> TestResult<i64> {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH)?;
    Ok(elapsed.as_secs().try_into()?)
}

#[test]
fn a_device_that_becomes_available_receives_the_newest_item_with_its_publication_time() -> TestResult
{
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &[("pubsub#max_items", "3")])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    let before = now()?;
    publish(&mut alice, "tune", "2", TUNE)?;
    let after = now()?;
    // A stamp with the time of sending would now be later than the publication.
    thread::sleep(Duration::from_millis(1_100));

    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    for (client, jid) in [(&mut phone, PHONE), (&mut bob, BOB)] {
        let last = [(ALICE, DESK, item("tune", "2"))];
        let stamps = want(client, jid, &["mood", "tune"], &last)?;
        let [stamp] = stamps.as_slice() else {
            return Err("expected one stamp".into());
        };
        assert!(stamp.ends_with('Z'), "{stamp}");
        let published = OffsetDateTime::parse(stamp, &Rfc3339)?.unix_timestamp();
        assert!((before..=after).contains(&published), "{stamp}");
    }
    publish(&mut alice, "tune", "3", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &item("tune", "3"))?;
    expect_news(&mut bob, TO_BOB, &item("tune", "3"))?;
    close([alice, phone, bob])
}

#[test]
fn only_a_new_interest_brings_a_last_item() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    for node in ["mood", "tune"] {
        publish(&mut alice, node, "1", TUNE)?;
    }
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let announced = capabilities(Some("sha-256"), CLIENT_NODE, "one");
    phone.send(&format!("<presence>{announced}</presence>"))?;
    let id = expect_request(&mut phone, PHONE, "one")?;
    answer(&mut phone, "localhost", &id, &["tune"])?;
    expect_last_item(&mut phone, TO_PHONE, &item("tune", "1"))?;
    for status in ["", "<show>away</show>"] {
        phone.send(&format!("<presence>{status}{announced}</presence>"))?;
    }
    want(
        &mut phone,
        PHONE,
        &["mood", "tune"],
        &[(ALICE, DESK, item("mood", "1"))],
    )?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &item("tune", "2"))?;

    phone.send("<presence type='unavailable'/>")?;
    want(
        &mut phone,
        PHONE,
        &["tune"],
        &[(ALICE, DESK, item("tune", "2"))],
    )?;
    close([alice, phone])
}

#[test]
fn a_node_that_never_sends_its_last_item_still_announces_new_ones() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(
        &mut alice,
        "quiet",
        &[("pubsub#send_last_published_item", "never")],
    )?;
    publish(&mut alice, "quiet", "1", TUNE)?;
    publish(&mut alice, "tune", "1", TUNE)?;
    want(
        &mut bob,
        BOB,
        &["quiet", "tune"],
        &[(ALICE, DESK, item("tune", "1"))],
    )?;
    publish(&mut alice, "quiet", "2", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("quiet", "2"))?;
    close([alice, bob])
}

#[test]
fn a_device_receives_the_last_item_after_the_server_restarts() -> TestResult {
    let mut suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    want(&mut alice, DESK, &["mood"], &[])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    close([alice])?;
    suite.restart()?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(
        &mut phone,
        PHONE,
        &["tune"],
        &[(ALICE, DESK, item("tune", "1"))],
    )?;
    close([phone])
}
