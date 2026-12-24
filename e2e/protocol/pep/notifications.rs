// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier, mutually_subscribe};

use super::fixtures::{
    EXTENSIONS, TUNE, check_notification, close, configure, create, expect_news, expect_silence,
    item, manage, publish, publishing, receive_other_than_presence, regroup, remove_contact,
    request, retract, retract_with, retraction, user, want,
};

const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const PHONE: &str = "alice@localhost/phone";
const TABLET: &str = "alice@localhost/tablet";
const BOB: &str = "bob@localhost/desk";
const CAROL: &str = "carol@localhost/desk";
const DAVE: &str = "dave@localhost/desk";
const EVE: &str = "eve@localhost/desk";

const TO_PHONE: [&str; 3] = [ALICE, PHONE, DESK];
const TO_BOB: [&str; 3] = [ALICE, BOB, DESK];

/// Starts a server where alice and bob see each other's presence. Alice makes her changes from a desk that sends none.
fn start(extensions: &str) -> TestResult<(C2sSuite, Client, Client)> {
    let suite = C2sSuite::with_extensions(&format!("{EXTENSIONS}{extensions}"))?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    Ok((suite, alice, bob))
}

fn phone_that_wants(suite: &C2sSuite, nodes: &[&str]) -> TestResult<Client> {
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, nodes, &[])?;
    Ok(phone)
}

#[test]
fn a_published_item_reaches_every_interested_device_of_the_owner_and_of_a_contact() -> TestResult {
    let (suite, mut alice, mut bob) = start("")?;
    let mut phone = phone_that_wants(&suite, &["mood", "tune"])?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    want(&mut tablet, TABLET, &["mood"], &[])?;
    let mut watch = suite.connect("alice", PASSWORD, "watch")?;
    watch.send("<presence/>")?;
    want(&mut bob, BOB, &["tune"], &[])?;

    publish(&mut alice, "tune", "1", TUNE)?;
    let to_phone = expect_news(&mut phone, TO_PHONE, &item("tune", "1"))?;
    let to_bob = expect_news(&mut bob, TO_BOB, &item("tune", "1"))?;
    assert_ne!(to_phone, to_bob);
    for uninterested in [&mut alice, &mut tablet, &mut watch] {
        expect_silence(uninterested)?;
    }

    publish(&mut alice, "tune", "2", TUNE)?;
    let next = expect_news(&mut phone, TO_PHONE, &item("tune", "2"))?;
    assert_ne!(next, to_phone);
    expect_news(&mut bob, TO_BOB, &item("tune", "2"))?;
    close([alice, phone, tablet, watch, bob])
}

#[test]
fn the_publishing_device_receives_its_own_item_when_it_wants_the_node() -> TestResult {
    let (_suite, mut alice, bob) = start("")?;
    want(&mut alice, DESK, &["tune"], &[])?;
    alice.send(&request("set", None, &publishing("tune", "1", TUNE)))?;
    let first = receive_other_than_presence(&mut alice)?;
    let second = receive_other_than_presence(&mut alice)?;
    let (reply, message) = if first.name == "iq" {
        (first, second)
    } else {
        (second, first)
    };
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    check_notification(&message, [ALICE, DESK, DESK], &item("tune", "1"))?;
    close([alice, bob])
}

#[test]
fn only_subscribers_that_may_read_a_node_hear_of_its_items() -> TestResult {
    const NODES: [&str; 5] = ["closed", "end", "friends", "open", "shared"];
    let (suite, mut alice, mut bob) = start("")?;
    let mut carol = user(&suite, "carol")?;
    mutually_subscribe(&mut alice, "alice", &mut carol, "carol")?;
    let mut dave = user(&suite, "dave")?;
    dave.send("<presence type='subscribed' to='alice@localhost'/>")?;
    barrier(&mut dave)?;
    alice.send("<presence type='subscribe' to='dave@localhost'/>")?;
    barrier(&mut alice)?;
    let mut eve = user(&suite, "eve")?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    regroup(&mut alice, "carol@localhost", "Work")?;
    let model = |model| [("pubsub#access_model", model)];
    create(&mut alice, "closed", &model("whitelist"))?;
    create(&mut alice, "open", &model("open"))?;
    create(
        &mut alice,
        "friends",
        &[
            ("pubsub#access_model", "roster"),
            ("pubsub#roster_groups_allowed", "Friends"),
        ],
    )?;
    let mut phone = phone_that_wants(&suite, &NODES)?;
    want(&mut bob, BOB, &NODES, &[])?;
    want(&mut carol, CAROL, &NODES, &[])?;
    want(&mut dave, DAVE, &NODES, &[])?;
    want(&mut eve, EVE, &NODES, &[])?;

    for node in ["closed", "open", "friends", "shared", "end"] {
        publish(&mut alice, node, "1", TUNE)?;
    }
    for (client, jid, nodes) in [
        (
            &mut phone,
            PHONE,
            &["closed", "open", "friends", "shared"][..],
        ),
        (&mut bob, BOB, &["open", "friends", "shared"]),
        (&mut carol, CAROL, &["open", "shared"]),
    ] {
        for node in nodes.iter().chain(&["end"]) {
            expect_news(client, [ALICE, jid, DESK], &item(node, "1"))?;
        }
    }
    publish(&mut alice, "end", "2", TUNE)?;
    for (client, jid) in [(&mut phone, PHONE), (&mut bob, BOB), (&mut carol, CAROL)] {
        expect_news(client, [ALICE, jid, DESK], &item("end", "2"))?;
    }
    expect_silence(&mut dave)?;
    expect_silence(&mut eve)?;

    for (client, jid) in [(&mut dave, DAVE), (&mut eve, EVE)] {
        client.send("<presence type='unavailable'/>")?;
        want(client, jid, &NODES, &[])?;
    }
    for (client, jid, nodes) in [
        (
            &mut phone,
            PHONE,
            &["closed", "end", "friends", "open", "shared"][..],
        ),
        (&mut bob, BOB, &["end", "friends", "open", "shared"]),
        (&mut carol, CAROL, &["end", "open", "shared"]),
    ] {
        client.send("<presence type='unavailable'/>")?;
        let last: Vec<_> = nodes
            .iter()
            .map(|node| {
                let id = if *node == "end" { "2" } else { "1" };
                (ALICE, DESK, item(node, id))
            })
            .collect();
        want(client, jid, &NODES, &last)?;
    }
    close([alice, phone, bob, carol, dave, eve])
}

#[test]
fn the_settings_of_a_node_decide_whether_and_how_items_are_announced() -> TestResult {
    let (suite, mut alice, bob) = start("")?;
    create(&mut alice, "empty", &[("pubsub#deliver_payloads", "false")])?;
    create(
        &mut alice,
        "silent",
        &[("pubsub#deliver_notifications", "false")],
    )?;
    let mut phone = phone_that_wants(&suite, &["empty", "silent"])?;
    let empty = |id| format!("<items node='empty'><item id='{id}'/></items>");
    publish(&mut alice, "silent", "1", TUNE)?;
    manage(&mut alice, "<purge node='silent'/>")?;
    publish(&mut alice, "silent", "2", TUNE)?;
    publish(&mut alice, "empty", "1", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &empty("1"))?;
    expect_silence(&mut phone)?;

    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    want(
        &mut tablet,
        TABLET,
        &["empty", "silent"],
        &[(ALICE, DESK, empty("1"))],
    )?;
    publish(&mut alice, "empty", "2", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &empty("2"))?;
    expect_news(&mut tablet, [ALICE, TABLET, DESK], &empty("2"))?;
    close([alice, phone, tablet, bob])
}

#[test]
fn a_retraction_is_announced_when_the_request_or_the_node_asks_for_it() -> TestResult {
    let (suite, mut alice, mut bob) = start("")?;
    let mut phone = phone_that_wants(&suite, &["log", "tune"])?;
    want(&mut bob, BOB, &["log", "tune"], &[])?;
    let mut hear = |content: &str| -> TestResult {
        expect_news(&mut phone, TO_PHONE, content)?;
        expect_news(&mut bob, TO_BOB, content)?;
        Ok(())
    };
    for (id, attributes, announced) in [
        ("1", " notify='true'", true),
        ("2", " notify='1'", true),
        ("3", "", false),
        ("4", " notify='false'", false),
    ] {
        publish(&mut alice, "tune", id, TUNE)?;
        hear(&item("tune", id))?;
        retract_with(&mut alice, "tune", id, attributes)?;
        if announced {
            hear(&retraction("tune", id))?;
        }
    }

    create(
        &mut alice,
        "log",
        &[("pubsub#notify_retract", "true"), ("pubsub#max_items", "2")],
    )?;
    for id in ["1", "2"] {
        publish(&mut alice, "log", id, TUNE)?;
        hear(&item("log", id))?;
    }
    retract(&mut alice, "log", "1")?;
    hear(&retraction("log", "1"))?;
    for id in ["3", "4"] {
        publish(&mut alice, "log", id, TUNE)?;
        hear(&item("log", id))?;
    }
    hear(&retraction("log", "2"))?;
    configure(&mut alice, "log", &[("pubsub#max_items", "1")])?;
    hear(&retraction("log", "3"))?;
    close([alice, phone, bob])
}

#[test]
fn a_purge_and_a_deletion_are_announced_once_to_those_that_could_read_the_node() -> TestResult {
    let (suite, mut alice, mut bob) = start("")?;
    create(&mut alice, "tune", &[("pubsub#max_items", "3")])?;
    create(
        &mut alice,
        "closed",
        &[("pubsub#access_model", "whitelist")],
    )?;
    for id in ["1", "2", "3"] {
        publish(&mut alice, "tune", id, TUNE)?;
    }
    let last = [(ALICE, DESK, item("tune", "3"))];
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &["closed", "tune"], &last)?;
    want(&mut bob, BOB, &["closed", "tune"], &last)?;

    manage(&mut alice, "<purge node='tune'/>")?;
    manage(&mut alice, "<delete node='closed'/>")?;
    manage(&mut alice, "<delete node='tune'/>")?;
    for content in [
        "<purge node='tune'/>",
        "<delete node='closed'/>",
        "<delete node='tune'/>",
    ] {
        expect_news(&mut phone, TO_PHONE, content)?;
    }
    for content in ["<purge node='tune'/>", "<delete node='tune'/>"] {
        expect_news(&mut bob, TO_BOB, content)?;
    }
    close([alice, phone, bob])
}

#[test]
fn a_block_on_either_side_keeps_notifications_away_without_an_error() -> TestResult {
    let (suite, mut alice, mut bob) = start(", 'blocking'")?;
    let mut carol = user(&suite, "carol")?;
    mutually_subscribe(&mut alice, "alice", &mut carol, "carol")?;
    let mut phone = phone_that_wants(&suite, &["tune"])?;
    want(&mut bob, BOB, &["tune"], &[])?;
    want(&mut carol, CAROL, &["tune"], &[])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    for (client, jid) in [(&mut phone, PHONE), (&mut bob, BOB), (&mut carol, CAROL)] {
        expect_news(client, [ALICE, jid, DESK], &item("tune", "1"))?;
    }

    change_rule(&mut alice, "block", "bob@localhost")?;
    change_rule(&mut carol, "block", ALICE)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &item("tune", "2"))?;
    let filtered = |kind| {
        format!("lonewolf_pep_notifications_total{{kind=\"{kind}\",outcome=\"filtered\"}} 2")
    };
    suite.wait_for_metric(&filtered("item"))?;
    for (client, jid) in [(&mut bob, BOB), (&mut carol, CAROL)] {
        client.send("<presence type='unavailable'/>")?;
        want(client, jid, &["tune"], &[])?;
    }
    suite.wait_for_metric(&filtered("last_item"))?;
    for client in [&mut bob, &mut carol, &mut alice, &mut phone] {
        expect_silence(client)?;
    }
    close([alice, phone, bob, carol])
}

#[test]
fn a_notification_is_neither_stored_nor_copied() -> TestResult {
    let (suite, mut alice, bob) = start(", 'offline', 'carbons'")?;
    close([bob])?;
    create(&mut alice, "tune", &[("pubsub#max_items", "2")])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    publish(&mut alice, "tune", "2", TUNE)?;

    let mut tablet = suite.connect("bob", PASSWORD, "tablet")?;
    tablet.send("<iq type='set' id='carbons'><enable xmlns='urn:xmpp:carbons:2'/></iq>")?;
    assert_eq!(tablet.receive()?.attribute("type"), Some("result"));
    tablet.send("<presence/>")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    want(
        &mut bob,
        BOB,
        &["tune"],
        &[(ALICE, DESK, item("tune", "2"))],
    )?;
    publish(&mut alice, "tune", "3", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "3"))?;
    expect_silence(&mut tablet)?;
    close([alice, tablet, bob])
}

#[test]
fn a_contact_that_the_owner_removed_hears_nothing_more() -> TestResult {
    let (suite, mut alice, mut bob) = start("")?;
    let mut phone = phone_that_wants(&suite, &["tune"])?;
    want(&mut bob, BOB, &["tune"], &[])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_news(&mut phone, TO_PHONE, &item("tune", "1"))?;
    expect_news(&mut bob, TO_BOB, &item("tune", "1"))?;

    remove_contact(&mut alice, "bob@localhost")?;
    for id in ["2", "3"] {
        publish(&mut alice, "tune", id, TUNE)?;
        expect_news(&mut phone, TO_PHONE, &item("tune", id))?;
    }
    expect_silence(&mut bob)?;
    close([alice, phone, bob])
}
