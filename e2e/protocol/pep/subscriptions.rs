// SPDX-License-Identifier: Apache-2.0

use crate::support::{Client, PASSWORD, TestResult, barrier, mutually_subscribe};

use super::fixtures::{
    NOT_FOUND, PUBSUB, TUNE, UNNAMED, ask_at, assert_refused, close, commits, configure, create,
    expect_news, expect_silence, item, manage, publish, receive_other_than_presence,
    receive_subscribed_item, regroup, remove_contact, request, retract_with, retraction, subscribe,
    subscribe_to_items, subscription, suite, unsubscribe, user, want,
};

const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const BOB: &str = "bob@localhost";
const BOB_DESK: &str = "bob@localhost/desk";
const BOB_PHONE: &str = "bob@localhost/phone";
const TO_BOB: [&str; 3] = [ALICE, BOB_DESK, DESK];

/// Makes a client available without capabilities.
fn appear(client: &mut Client) -> TestResult {
    client.send("<presence/>")?;
    expect_silence(client)
}

/// Returns when every earlier subscription of Bob brought the last item or found none, because an account gets them in
/// turn. Without this, an item that is published right after a subscription can come twice.
fn settle(bob: &mut Client) -> TestResult {
    publish(bob, "settled", "1", TUNE)?;
    let actions = subscription("subscribe", "settled", BOB_DESK);
    bob.send(&request("set", None, &actions))?;
    let receive = || receive_other_than_presence(bob);
    let route = [BOB, BOB_DESK, BOB_DESK];
    receive_subscribed_item(receive, route, "settled", &item("settled", "1"))
}

#[test]
fn a_subscribed_resource_hears_of_a_node_without_announcing_any_interest() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    appear(&mut phone)?;
    for node in ["mood", "tune"] {
        create(&mut alice, node, &[])?;
        subscribe(&mut bob, ALICE, node, BOB_DESK)?;
        subscribe(&mut bob, ALICE, node, BOB_DESK)?;
    }
    settle(&mut bob)?;

    publish(&mut alice, "tune", "1", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "1"))?;
    retract_with(&mut alice, "tune", "1", " notify='true'")?;
    expect_news(&mut bob, TO_BOB, &retraction("tune", "1"))?;
    manage(&mut alice, "<purge node='tune'/>")?;
    expect_news(&mut bob, TO_BOB, "<purge node='tune'/>")?;
    manage(&mut alice, "<delete node='mood'/>")?;
    expect_news(&mut bob, TO_BOB, "<delete node='mood'/>")?;

    want(&mut bob, BOB_DESK, &["tune"], &[])?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "2"))?;
    for client in [&mut bob, &mut phone] {
        expect_silence(client)?;
    }
    // Two requests stored one subscription.
    assert!(unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    close([alice, bob, phone])
}

#[test]
fn a_new_subscription_brings_the_last_item_unless_the_node_never_sends_it() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    publish(&mut alice, "tune", "1", TUNE)?;
    for when in ["on_sub_and_presence", "on_sub"] {
        let setting = [("pubsub#send_last_published_item", when)];
        configure(&mut alice, "tune", &setting)?;
        let stamp = subscribe_to_items(&mut bob, TO_BOB, "tune", &item("tune", "1"))?;
        assert!(stamp.ends_with('Z'), "{stamp}");
        subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
        subscribe(&mut bob, ALICE, "tune", BOB)?;
        expect_silence(&mut bob)?;
        assert!(unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
        assert!(unsubscribe(&mut bob, ALICE, "tune", BOB)?);
    }
    let never = [("pubsub#send_last_published_item", "never")];
    configure(&mut alice, "tune", &never)?;
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "2"))?;
    expect_silence(&mut bob)?;
    close([alice, bob])
}

#[test]
fn a_subscription_that_the_node_does_not_allow_is_refused() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &[])?;
    create(
        &mut alice,
        "closed",
        &[("pubsub#access_model", "whitelist")],
    )?;
    create(
        &mut alice,
        "friends",
        &[
            ("pubsub#access_model", "roster"),
            ("pubsub#roster_groups_allowed", "Friends"),
        ],
    )?;
    let wrong = ("modify", "bad-request", Some("invalid-jid"));
    let foreign = ("auth", "forbidden", None);
    let options = "<options><x xmlns='jabber:x:data' type='submit'/></options>";
    for (actions, refusal) in [
        (subscription("subscribe", "tune", "carol@localhost"), wrong),
        (subscription("subscribe", "tune", DESK), wrong),
        ("<subscribe node='tune'/>".into(), wrong),
        ("<subscribe jid='bob@localhost'/>".into(), UNNAMED),
        (subscription("subscribe", "missing", BOB), NOT_FOUND),
        (
            subscription("subscribe", "closed", BOB),
            ("cancel", "not-allowed", Some("closed-node")),
        ),
        (
            subscription("subscribe", "friends", BOB),
            ("auth", "not-authorized", Some("not-in-roster-group")),
        ),
        (
            format!("{}{options}", subscription("subscribe", "tune", BOB)),
            (
                "cancel",
                "feature-not-implemented",
                Some("unsupported feature='subscription-options'"),
            ),
        ),
        (
            subscription("unsubscribe", "tune", "carol@localhost"),
            foreign,
        ),
        (subscription("unsubscribe", "tune", DESK), foreign),
        (subscription("unsubscribe", "missing", BOB), NOT_FOUND),
    ] {
        let reply = ask_at(&mut bob, Some(ALICE), PUBSUB, "set", &actions)?;
        assert_refused(&reply, refusal)?;
    }
    for node in ["tune", "closed", "friends"] {
        assert!(!unsubscribe(&mut bob, ALICE, node, BOB)?, "{node}");
    }
    close([alice, bob])
}

#[test]
fn a_fifth_address_of_a_contact_replaces_its_first() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &[])?;
    let addresses = ["desk", "e", "d", "c", "b"].map(|resource| format!("{BOB}/{resource}"));
    for jid in &addresses {
        subscribe(&mut bob, ALICE, "tune", jid)?;
    }
    assert!(!unsubscribe(&mut bob, ALICE, "tune", &addresses[0])?);
    for jid in &addresses[1..] {
        assert!(unsubscribe(&mut bob, ALICE, "tune", jid)?, "{jid}");
    }
    close([alice, bob])
}

#[test]
fn a_subscribed_bare_address_changes_nothing_about_who_hears_of_the_node() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    create(&mut alice, "tune", &[])?;
    subscribe(&mut bob, ALICE, "tune", BOB)?;
    want(&mut phone, BOB_PHONE, &["tune"], &[])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_news(&mut phone, [ALICE, BOB_PHONE, DESK], &item("tune", "1"))?;
    for client in [&mut phone, &mut bob] {
        expect_silence(client)?;
    }
    assert!(unsubscribe(&mut bob, ALICE, "tune", BOB)?);
    close([alice, bob, phone])
}

#[test]
fn a_removed_contact_loses_its_subscription_with_the_next_change() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    create(&mut alice, "tune", &[])?;
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    remove_contact(&mut alice, BOB)?;
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_silence(&mut bob)?;

    remove_contact(&mut bob, ALICE)?;
    alice.send("<presence type='subscribed' to='bob@localhost'/>")?;
    barrier(&mut alice)?;
    bob.send("<presence type='subscribe' to='alice@localhost'/>")?;
    expect_silence(&mut bob)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_silence(&mut bob)?;
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    subscribe_to_items(&mut bob, TO_BOB, "tune", &item("tune", "2"))?;
    close([alice, bob])
}

#[test]
fn a_contact_that_leaves_the_allowed_group_loses_its_subscription() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    regroup(&mut alice, BOB, "Friends")?;
    create(
        &mut alice,
        "friends",
        &[
            ("pubsub#access_model", "roster"),
            ("pubsub#roster_groups_allowed", "Friends"),
        ],
    )?;
    subscribe(&mut bob, ALICE, "friends", BOB_DESK)?;
    settle(&mut bob)?;
    publish(&mut alice, "friends", "1", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("friends", "1"))?;

    regroup(&mut alice, BOB, "Work")?;
    let items = "<items node='friends'/>";
    let reply = ask_at(&mut bob, Some(ALICE), PUBSUB, "get", items)?;
    assert_refused(
        &reply,
        ("auth", "not-authorized", Some("not-in-roster-group")),
    )?;
    publish(&mut alice, "friends", "2", TUNE)?;
    expect_silence(&mut bob)?;
    regroup(&mut alice, BOB, "Friends")?;
    publish(&mut alice, "friends", "3", TUNE)?;
    expect_silence(&mut bob)?;
    assert!(!unsubscribe(&mut bob, ALICE, "friends", BOB_DESK)?);
    close([alice, bob])
}

#[test]
fn the_subscription_of_a_resource_that_is_gone_ends_with_the_next_change() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &[])?;
    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    for (client, jid) in [(&mut bob, BOB_DESK), (&mut phone, BOB_PHONE)] {
        appear(client)?;
        subscribe(client, ALICE, "tune", jid)?;
    }
    settle(&mut bob)?;
    close([phone])?;
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "1"))?;
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_PHONE)?);
    let mut phone = suite.connect("bob", PASSWORD, "phone")?;
    appear(&mut phone)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut bob, TO_BOB, &item("tune", "2"))?;
    expect_silence(&mut phone)?;
    close([alice, bob, phone])
}

#[test]
fn an_account_created_again_does_not_inherit_the_subscription_of_the_old_one() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    create(&mut alice, "tune", &[])?;
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    suite.delete_account("bob")?;
    drop(bob);

    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_silence(&mut bob)?;
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    close([alice, bob])
}

#[test]
fn a_repeated_subscription_is_not_written() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &[])?;
    let before = commits(&suite)?;
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    assert_eq!(commits(&suite)?, before + 1);
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    assert_eq!(commits(&suite)?, before + 1);
    assert!(unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    assert_eq!(commits(&suite)?, before + 2);
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    assert_eq!(commits(&suite)?, before + 2);
    subscribe(&mut bob, ALICE, "tune", BOB_DESK)?;
    assert_eq!(commits(&suite)?, before + 3);
    close([alice, bob])
}
