// SPDX-License-Identifier: Apache-2.0

use std::fs;

use serde_json::{Value, json};

use crate::support::{C2sSuite, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    EXTENSIONS, NOT_FOUND, TUNE, close, create, expect_news, expect_refusal, expect_silence, item,
    item_with, publish, publishing, retrieve, subscribe_to_items, suite, user, want,
};

const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/desk";
const CAROL: &str = "carol@localhost/desk";
const NODES: &str = "/v1/accounts/alice%40localhost/nodes";

/// Returns the page without the sizes of its nodes, which must hold something.
fn listed(suite: &C2sSuite, query: &str) -> TestResult<Value> {
    let (status, mut page) = suite.admin_get(&format!("{NODES}{query}"))?;
    assert_eq!(status, 200, "{page}");
    for node in page["nodes"].as_array_mut().ok_or("missing nodes")? {
        let node = node.as_object_mut().ok_or("not an object")?;
        let bytes = node.remove("bytes").as_ref().and_then(Value::as_u64);
        assert!(bytes.is_some_and(|bytes| bytes > 0), "{node:?}");
    }
    Ok(page)
}

fn delete(suite: &C2sSuite, encoded: &str) -> TestResult<(u16, Option<Value>)> {
    suite.admin_delete(&format!("{NODES}/{encoded}"), None)
}

fn error(code: &str) -> Value {
    json!({"error": {"code": code}})
}

fn row(node: &str, access_model: &str, items: usize) -> Value {
    json!({"node": node, "access_model": access_model, "items": items})
}

fn page(configured: bool, nodes: &[Value], next_cursor: Option<&str>) -> Value {
    json!({"configured": configured, "nodes": nodes, "next_cursor": next_cursor})
}

/// Turns personal eventing off or back on. The stored nodes stay.
fn restart_with(suite: &mut C2sSuite, from: &str, to: &str) -> TestResult {
    suite.stop()?;
    let config = suite.fixture_path().join("lonewolf.toml");
    let settings = fs::read_to_string(&config)?;
    assert_eq!(settings.matches(from).count(), 1, "{settings}");
    fs::write(&config, settings.replace(from, to))?;
    suite.restart()
}

#[test]
fn operator_lists_the_nodes_of_an_account_without_their_items_and_subscribers() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    assert_eq!(listed(&suite, "")?, page(true, &[], None));

    create(
        &mut alice,
        "closed",
        &[("pubsub#access_model", "whitelist")],
    )?;
    create(
        &mut alice,
        "tune",
        &[("pubsub#access_model", "open"), ("pubsub#max_items", "10")],
    )?;
    for id in ["secret-1", "secret-2"] {
        publish(&mut alice, "tune", id, TUNE)?;
    }
    publish(&mut alice, "mood", "secret-3", TUNE)?;
    let last = item("tune", "secret-2");
    subscribe_to_items(&mut bob, [ALICE, BOB, DESK], "tune", &last)?;
    publish(&mut bob, "other", "1", TUNE)?;

    let closed = row("closed", "whitelist", 0);
    let mood = row("mood", "presence", 1);
    let tune = row("tune", "open", 2);
    assert_eq!(
        listed(&suite, "")?,
        page(true, &[closed.clone(), mood.clone(), tune.clone()], None)
    );
    assert_eq!(
        listed(&suite, "?limit=2")?,
        page(true, &[closed, mood], Some("mood"))
    );
    assert_eq!(
        listed(&suite, "?limit=2&after=mood")?,
        page(true, &[tune], None)
    );
    close([alice, bob])
}

#[test]
fn operator_deletes_a_node_and_everyone_who_followed_it_is_told() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let mut carol = user(&suite, "carol")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut carol, "carol")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    publish(&mut alice, "mood", "1", TUNE)?;
    let last = item("tune", "1");
    subscribe_to_items(&mut carol, [ALICE, CAROL, DESK], "tune", &last)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &["tune"], &[(ALICE, DESK, last.clone())])?;
    want(&mut bob, BOB, &["tune"], &[(ALICE, DESK, last)])?;

    assert_eq!(delete(&suite, "tune")?, (204, None));
    let deletion = "<delete node='tune'/>";
    expect_news(&mut phone, [ALICE, PHONE, ALICE], deletion)?;
    expect_news(&mut bob, [ALICE, BOB, ALICE], deletion)?;
    expect_news(&mut carol, [ALICE, CAROL, ALICE], deletion)?;
    expect_silence(&mut alice)?;
    expect_refusal(&mut alice, "get", "<items node='tune'/>", NOT_FOUND)?;
    assert_eq!(retrieve(&mut alice, "<items node='mood'/>")?.ids(), ["1"]);
    assert_eq!(
        delete(&suite, "tune")?,
        (404, Some(error("node_not_found")))
    );

    create(&mut alice, "tune", &[("pubsub#access_model", "open")])?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut phone, [ALICE, PHONE, DESK], &item("tune", "2"))?;
    expect_news(&mut bob, [ALICE, BOB, DESK], &item("tune", "2"))?;
    expect_silence(&mut carol)?;
    close([alice, phone, bob, carol])
}

#[test]
fn operator_deletion_works_while_the_owner_is_offline_and_frees_the_bytes() -> TestResult {
    const FULL: (&str, &str, Option<&str>) = ("wait", "resource-constraint", None);
    let suite = suite("max_bytes = 1_000")?;
    let payload = format!("<note xmlns='urn:test:note'>{}</note>", "x".repeat(600));
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &["big"], &[])?;
    publish(&mut alice, "big", "1", &payload)?;
    expect_news(
        &mut bob,
        [ALICE, BOB, DESK],
        &item_with("big", "1", &payload),
    )?;
    let another = publishing("another", "1", &payload);
    expect_refusal(&mut alice, "set", &another, FULL)?;
    close([alice])?;

    assert_eq!(delete(&suite, "big")?, (204, None));
    expect_news(&mut bob, [ALICE, BOB, ALICE], "<delete node='big'/>")?;
    assert_eq!(listed(&suite, "")?, page(true, &[], None));
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    publish(&mut alice, "another", "1", &payload)?;
    close([alice, bob])
}

#[test]
fn operator_reaches_the_nodes_of_a_host_that_turned_personal_eventing_off() -> TestResult {
    let on = format!("extensions = [{EXTENSIONS}]");
    let off = "extensions = ['roster', 'disco']";
    let mut suite = C2sSuite::with_extensions(EXTENSIONS)?;
    let mut alice = user(&suite, "alice")?;
    for node in ["mood", "tune"] {
        publish(&mut alice, node, "1", TUNE)?;
    }
    close([alice])?;
    restart_with(&mut suite, &on, off)?;

    let alice = suite.connect("alice", PASSWORD, "desk")?;
    let mood = row("mood", "presence", 1);
    let tune = row("tune", "presence", 1);
    assert_eq!(
        listed(&suite, "")?,
        page(false, &[mood.clone(), tune], None)
    );
    assert_eq!(delete(&suite, "tune")?, (204, None));
    assert_eq!(
        delete(&suite, "tune")?,
        (404, Some(error("node_not_found")))
    );
    assert_eq!(listed(&suite, "")?, page(false, &[mood], None));
    close([alice])?;

    restart_with(&mut suite, off, &on)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    expect_refusal(&mut alice, "get", "<items node='tune'/>", NOT_FOUND)?;
    assert_eq!(retrieve(&mut alice, "<items node='mood'/>")?.ids(), ["1"]);
    close([alice])
}

#[test]
fn operator_deletes_nodes_whose_names_need_escaping() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let names = [
        ("a", "a"),
        ("..", "%2E%2E"),
        ("a/b", "a%2Fb"),
        ("a%2Fb", "a%252Fb"),
        ("a#b?c&amp;d=e", "a%23b%3Fc%26d%3De"),
        (" 100% ", "%20100%25%20"),
        ("caf\u{e9}\u{202e}", "caf%C3%A9%E2%80%AE"),
    ];
    for (name, _) in names {
        create(&mut alice, name, &[])?;
    }
    for (index, (name, encoded)) in names.into_iter().enumerate() {
        assert_eq!(delete(&suite, encoded)?, (204, None), "{name}");
        let left = listed(&suite, "")?["nodes"].as_array().map(Vec::len);
        assert_eq!(left, Some(names.len() - index - 1), "{name}");
    }
    close([alice])
}

#[test]
fn operator_learns_whether_the_account_or_the_node_is_missing() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    let missing = "/v1/accounts/nobody%40localhost/nodes";
    assert_eq!(suite.admin_get(missing)?, (404, error("not_found")));
    assert_eq!(
        suite.admin_delete(&format!("{missing}/tune"), None)?,
        (404, Some(error("not_found")))
    );
    assert_eq!(
        delete(&suite, "Tune")?,
        (404, Some(error("node_not_found")))
    );
    assert_eq!(
        listed(&suite, "")?["nodes"],
        json!([row("tune", "presence", 1)])
    );
    close([alice])
}
