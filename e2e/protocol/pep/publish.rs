// SPDX-License-Identifier: Apache-2.0

use crate::support::{Client, PASSWORD, TestResult};

use super::fixtures::{
    NOT_FOUND, Refusal, STORED_TUNE, TUNE, expect_items, expect_refusal, publish, publish_options,
    publish_unnamed, publish_with, publishing, retract, retrieve, suite, user,
};

const CONFLICT: Refusal<'_> = ("cancel", "conflict", Some("precondition-not-met"));

fn note(text: &str) -> String {
    format!("<note xmlns='urn:test:note'>{text}</note>")
}

fn stored(id: &str, text: &str) -> String {
    format!(
        "<item id='{id}'><note xmlns='urn:test:note' xml:lang='' xml:space='default'>{text}</note></item>"
    )
}

#[test]
fn publishing_to_a_missing_node_creates_it_and_keeps_the_payload() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let node = "http://jabber.org/protocol/tune";
    publish(
        &mut alice,
        node,
        "current",
        "<tune xmlns='http://jabber.org/protocol/tune' xmlns:x='urn:test:extra' x:rating='8'><artist>Gerald Finzi</artist><title>Dies &amp; Natalis</title><x:mood level='3'/></tune>",
    )?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    expect_items(
        &mut phone,
        node,
        "<item id='current'><tune xmlns='http://jabber.org/protocol/tune' xmlns:x='urn:test:extra' x:rating='8' xml:lang='' xml:space='default'><artist>Gerald Finzi</artist><title>Dies &amp; Natalis</title><x:mood level='3'/></tune></item>",
    )?;
    phone.close()?;
    alice.close()
}

#[test]
fn an_unnamed_item_gets_a_new_id_each_time() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let first = publish_unnamed(&mut alice, "tune")?;
    let second = publish_unnamed(&mut alice, "tune")?;
    assert_ne!(first, second);
    expect_items(
        &mut alice,
        "tune",
        &format!("<item id='{second}'>{STORED_TUNE}</item>"),
    )?;
    alice.close()
}

#[test]
fn a_default_node_keeps_one_item() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    publish(&mut alice, "notes", "a", &note("one"))?;
    publish(&mut alice, "notes", "a", &note("two"))?;
    expect_items(&mut alice, "notes", &stored("a", "two"))?;
    publish(&mut alice, "notes", "b", &note("three"))?;
    expect_items(&mut alice, "notes", &stored("b", "three"))?;
    alice.close()
}

#[test]
fn a_node_keeps_as_many_of_the_newest_items_as_it_is_configured_for() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let three = publish_options(&[("pubsub#max_items", "3")]);
    publish_with(&mut alice, "notes", "a", &note("a"), &three)?;
    for id in ["b", "c", "d"] {
        publish(&mut alice, "notes", id, &note(id))?;
    }
    let all = retrieve(&mut alice, "<items node='notes'/>")?;
    assert_eq!((all.ids(), &all.set), (vec!["b", "c", "d"], &None));
    let two = retrieve(&mut alice, "<items node='notes' max_items='2'/>")?;
    assert_eq!((two.ids(), &two.set), (vec!["c", "d"], &None));
    alice.close()
}

#[test]
fn publish_options_configure_a_new_node_and_guard_an_existing_one() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let node = "notes";
    let private = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#access_model", "whitelist"),
    ]);
    publish_with(&mut alice, node, "current", &note("one"), &private)?;
    publish_with(&mut alice, node, "current", &note("two"), &private)?;
    for changed in [
        publish_options(&[
            ("pubsub#persist_items", "true"),
            ("pubsub#access_model", "open"),
        ]),
        publish_options(&[("pubsub#max_items", "max")]),
    ] {
        let actions = format!("{}{changed}", publishing(node, "current", &note("three")));
        expect_refusal(&mut alice, "set", &actions, CONFLICT)?;
        expect_items(&mut alice, node, &stored("current", "two"))?;
    }

    let unlimited = publish_options(&[("pubsub#max_items", "max")]);
    for id in ["a", "b"] {
        publish_with(&mut alice, "history", id, &note(id), &unlimited)?;
    }
    expect_items(
        &mut alice,
        "history",
        &format!("{}{}", stored("a", "a"), stored("b", "b")),
    )?;
    alice.close()
}

#[test]
fn bookmarks_are_published_with_the_options_that_clients_send() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let node = "urn:xmpp:bookmarks:1";
    let options = |notify_delete| {
        publish_options(&[
            ("pubsub#notify_delete", notify_delete),
            ("pubsub#notify_retract", "true"),
            ("pubsub#persist_items", "true"),
            ("pubsub#max_items", "max"),
            ("pubsub#access_model", "whitelist"),
            ("pubsub#send_last_published_item", "never"),
        ])
    };
    let bookmark = |space: &str| {
        format!(
            "<conference xmlns='urn:xmpp:bookmarks:1' name='Council' autojoin='true'{space}><nick>Alice</nick></conference>"
        )
    };
    let rooms = ["council@rooms.localhost", "orchard@rooms.localhost"];
    for room in rooms {
        publish_with(&mut alice, node, room, &bookmark(""), &options("true"))?;
    }

    let silent = format!(
        "{}{}",
        publishing(node, "third@rooms.localhost", &bookmark("")),
        options("false")
    );
    expect_refusal(
        &mut alice,
        "set",
        &silent,
        ("modify", "not-acceptable", None),
    )?;
    let kept = rooms.map(|room| {
        let bookmark = bookmark(" xml:lang='' xml:space='default'");
        format!("<item id='{room}'>{bookmark}</item>")
    });
    expect_items(&mut alice, node, &kept.concat())?;
    alice.close()
}

#[test]
fn unusable_publish_options_create_no_node() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    for (options, condition, pubsub) in [
        (
            publish_options(&[("pubsub#unknown", "1")]),
            "not-acceptable",
            None,
        ),
        (
            publish_options(&[("pubsub#access_model", "authorize")]),
            "not-acceptable",
            Some("unsupported-access-model"),
        ),
        (
            publish_options(&[]).replace("#publish-options<", "#node_config<"),
            "bad-request",
            None,
        ),
    ] {
        let actions = format!("{}{options}", publishing("notes", "a", &note("a")));
        expect_refusal(&mut alice, "set", &actions, ("modify", condition, pubsub))?;
        expect_refusal(&mut alice, "get", "<items node='notes'/>", NOT_FOUND)?;
    }
    alice.close()
}

fn expect_unchanged(alice: &mut Client) -> TestResult {
    for node in ["a", "b"] {
        expect_items(alice, node, &stored("1", "kept"))?;
    }
    expect_refusal(alice, "get", "<items node='c'/>", NOT_FOUND)
}

#[test]
fn a_refused_publish_changes_nothing() -> TestResult {
    let suite = suite("max_nodes = 2\nmax_item_bytes = 1_000\nmax_bytes = 1_200")?;
    let mut alice = user(&suite, "alice")?;
    for node in ["a", "b"] {
        publish(&mut alice, node, "1", &note("kept"))?;
    }
    for (actions, refusal) in [
        (
            format!("<publish><item id='1'>{TUNE}</item></publish>"),
            ("modify", "bad-request", Some("nodeid-required")),
        ),
        (
            "<publish node='a'/>".into(),
            ("modify", "bad-request", Some("item-required")),
        ),
        (
            format!(
                "<publish node='a'><item id='1'>{TUNE}</item><item id='2'>{TUNE}</item></publish>"
            ),
            ("cancel", "not-allowed", Some("max-items-exceeded")),
        ),
        (
            publishing("a", "1", ""),
            ("modify", "bad-request", Some("payload-required")),
        ),
        (
            publishing("a", "1", &TUNE.repeat(2)),
            ("modify", "bad-request", Some("invalid-payload")),
        ),
        (
            publishing("a", "1", &note(&"x".repeat(1_000))),
            ("modify", "not-acceptable", Some("payload-too-big")),
        ),
        (
            publishing(&"a".repeat(256), "1", TUNE),
            ("modify", "not-acceptable", None),
        ),
        (
            publishing("a", &"1".repeat(2_048), TUNE),
            ("modify", "not-acceptable", None),
        ),
        (
            publishing("c", "1", TUNE),
            ("wait", "resource-constraint", None),
        ),
        (
            publishing("a", "1", &note(&"x".repeat(900))),
            ("wait", "resource-constraint", None),
        ),
    ] {
        expect_refusal(&mut alice, "set", &actions, refusal)?;
        expect_unchanged(&mut alice)?;
    }
    alice.close()
}

#[test]
fn the_largest_item_fits_a_stanza_and_a_larger_one_gets_an_error() -> TestResult {
    const LIMIT: usize = 240_000;
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let (node, id) = ("n".repeat(255), "i".repeat(1_023));
    let options = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#access_model", "presence"),
    ]);
    let markup = stored(&id, "").len() - "<item id=''></item>".len() - id.len();
    let largest = "x".repeat(LIMIT - markup);
    publish_with(&mut alice, &node, &id, &note(&largest), &options)?;
    expect_items(&mut alice, &node, &stored(&id, &largest))?;
    let larger = publishing(&node, &id, &note(&format!("{largest}x")));
    expect_refusal(
        &mut alice,
        "set",
        &format!("{larger}{options}"),
        ("modify", "not-acceptable", Some("payload-too-big")),
    )?;
    expect_items(&mut alice, &node, &stored(&id, &largest))?;
    alice.close()
}

#[test]
fn a_retract_removes_only_the_named_item() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let two = publish_options(&[("pubsub#max_items", "2")]);
    for id in ["a", "b"] {
        publish_with(&mut alice, "notes", id, &note(id), &two)?;
    }
    for (actions, refusal) in [
        ("<retract node='notes'><item id='c'/></retract>", NOT_FOUND),
        (
            "<retract node='missing'><item id='a'/></retract>",
            NOT_FOUND,
        ),
        (
            "<retract><item id='a'/></retract>",
            ("modify", "bad-request", Some("nodeid-required")),
        ),
        (
            "<retract node='notes'><item/></retract>",
            ("modify", "bad-request", Some("item-required")),
        ),
        (
            "<retract node='notes'/>",
            ("modify", "bad-request", Some("item-required")),
        ),
    ] {
        expect_refusal(&mut alice, "set", actions, refusal)?;
    }
    retract(&mut alice, "notes", "a")?;
    expect_items(&mut alice, "notes", &stored("b", "b"))?;
    retract(&mut alice, "notes", "b")?;
    expect_items(&mut alice, "notes", "")?;
    alice.close()
}

#[test]
fn items_outlive_the_session_and_the_server_but_not_the_account() -> TestResult {
    let mut suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    publish(&mut alice, "notes", "a", &note("kept"))?;
    alice.close()?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    expect_items(&mut alice, "notes", &stored("a", "kept"))?;
    alice.close()?;

    suite.restart()?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    expect_items(&mut alice, "notes", &stored("a", "kept"))?;
    alice.close()?;

    suite.delete_account("alice")?;
    let mut alice = user(&suite, "alice")?;
    expect_refusal(&mut alice, "get", "<items node='notes'/>", NOT_FOUND)?;
    alice.close()
}
