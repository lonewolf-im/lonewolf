// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    CLIENT_NODE, EXTENSIONS, INFO, NOT_FOUND, PUBSUB, Refusal, TUNE, answer, ask_at,
    assert_refused, capabilities, check_notification, close, expect_items, expect_news,
    expect_refusal, expect_request, expect_settings, item_with, manage, publish, publish_options,
    publish_with, publishing, receive_other_than_presence, request, retract, retraction,
    subscribe_to_items, user, want,
};
use super::private_bookmarks::{
    ALICE, BOB, DESK, LEGACY, NATIVE, PHONE, URL, expect_list, expect_no_more_news, expect_samples,
    kept, list, native, room, save, suite,
};

const CURRENT: &str = "current";
const COMPAT_PEP: &str = "urn:xmpp:bookmarks:1#compat-pep";
const NO_SUCH_ACCESS: Refusal<'_> = ("modify", "not-acceptable", Some("unsupported-access-model"));
const NEWS: [&str; 3] = [ALICE, PHONE, DESK];

fn publish_list(client: &mut Client, entries: &str) -> TestResult {
    publish(client, LEGACY, CURRENT, &list(entries))
}

fn list_news(entries: &str) -> String {
    item_with(LEGACY, CURRENT, &list(entries))
}

fn expect_node(client: &mut Client, entries: &str) -> TestResult {
    let item = format!("<item id='{CURRENT}'>{}</item>", list(entries));
    expect_items(client, LEGACY, &item)
}

#[test]
fn a_list_published_to_the_legacy_node_becomes_native_bookmarks() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[NATIVE, "end"], &[])?;
    let rooms = room("a@r", "A") + &room("b@r", "B");
    publish_list(&mut desk, &(rooms.clone() + URL))?;
    for (jid, name) in [("a@r", "A"), ("b@r", "B")] {
        expect_news(&mut phone, NEWS, &item_with(NATIVE, jid, &native(name)))?;
    }
    let items = kept("a@r", "A") + &kept("b@r", "B");
    expect_items(&mut phone, NATIVE, &items)?;
    expect_settings(
        &mut desk,
        LEGACY,
        &[("pubsub#access_model", &["whitelist"])],
    )?;

    publish_list(&mut desk, &(rooms + URL))?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    let renamed = room("b@r", "Renamed");
    publish_list(&mut desk, &(renamed.clone() + URL))?;
    expect_news(&mut phone, NEWS, &retraction(NATIVE, "a@r"))?;
    let news = item_with(NATIVE, "b@r", &native("Renamed"));
    expect_news(&mut phone, NEWS, &news)?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    publish(&mut desk, NATIVE, "c@r", &native("C"))?;
    let rooms = renamed + &room("c@r", "C");
    expect_node(&mut desk, &(rooms.clone() + URL))?;
    expect_list(&mut desk, &rooms)?;
    expect_news(&mut phone, NEWS, &item_with(NATIVE, "c@r", &native("C")))?;
    close([desk, phone])
}

#[test]
fn an_account_that_never_published_a_list_reads_its_native_bookmarks_as_one() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let all = format!("<items node='{LEGACY}'/>");
    expect_refusal(&mut desk, "get", &all, NOT_FOUND)?;
    publish(&mut desk, NATIVE, "a@r", &native("A"))?;
    expect_node(&mut desk, &room("a@r", "A"))?;
    let one = format!("<items node='{LEGACY}'><item id='{CURRENT}'/></items>");
    let reply = ask_at(&mut desk, None, PUBSUB, "get", &one)?;
    let list = list(&room("a@r", "A"));
    reply.child(PUBSUB, "pubsub")?.assert_xml(&format!(
        "<pubsub xmlns='{PUBSUB}'><items node='{LEGACY}'><item id='{CURRENT}'>{list}</item></items></pubsub>"
    ))?;
    desk.close()
}

#[test]
fn clients_of_the_legacy_node_get_the_whole_list_after_each_change() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[LEGACY, "end"], &[])?;
    let [a, b] = [("a@r", "A"), ("b@r", "B")].map(|(jid, name)| room(jid, name));

    publish(&mut desk, NATIVE, "a@r", &native("A"))?;
    expect_news(&mut phone, NEWS, &list_news(&a))?;
    publish(&mut desk, NATIVE, "b@r", &native("B"))?;
    expect_news(&mut phone, NEWS, &list_news(&(a.clone() + &b)))?;
    retract(&mut desk, NATIVE, "a@r")?;
    expect_news(&mut phone, NEWS, &list_news(&b))?;
    save(&mut desk, &(a.clone() + &b))?;
    expect_news(&mut phone, NEWS, &list_news(&(b.clone() + &a)))?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    publish_list(&mut phone, &(a.clone() + URL))?;
    let own = [ALICE, PHONE, PHONE];
    expect_news(&mut phone, own, &list_news(&(a.clone() + URL)))?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    publish(&mut desk, NATIVE, "b@r", &native("B"))?;
    let all = list_news(&(a + &b + URL));
    expect_news(&mut phone, NEWS, &all)?;
    let tablet_jid = "alice@localhost/tablet";
    want(&mut tablet, tablet_jid, &[LEGACY], &[(ALICE, DESK, all)])?;
    close([desk, phone, tablet])
}

#[test]
fn a_subscribed_client_saves_no_list_that_misses_an_earlier_native_change() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let [a, b, c, d] =
        [("a@r", "A"), ("b@r", "B"), ("c@r", "C"), ("d@r", "D")].map(|(jid, name)| room(jid, name));
    publish_list(&mut desk, &a)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    subscribe_to_items(&mut phone, NEWS, LEGACY, &list_news(&a))?;
    let presence = capabilities(Some("sha-256"), CLIENT_NODE, "v");
    phone.send(&format!("<presence>{presence}</presence>"))?;
    let id = expect_request(&mut phone, PHONE, "v")?;

    publish_list(&mut desk, &b)?;
    expect_news(&mut phone, NEWS, &list_news(&b))?;
    publish(&mut desk, NATIVE, "c@r", &native("C"))?;
    answer(&mut phone, "localhost", &id, &[LEGACY])?;
    let known = b + &c;
    let news = receive_other_than_presence(&mut phone)?;
    check_notification(&news, NEWS, &list_news(&known))?;

    let save = publishing(LEGACY, CURRENT, &list(&(known + &d)));
    phone.send(&request("set", None, &save))?;
    // The same list can come again before the reply.
    while receive_other_than_presence(&mut phone)?.name != "iq" {}
    let rooms = kept("b@r", "B") + &kept("c@r", "C") + &kept("d@r", "D");
    expect_items(&mut desk, NATIVE, &rooms)
}

#[test]
fn a_legacy_node_that_is_emptied_or_deleted_keeps_the_native_bookmarks() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let rooms = room("a@r", "A") + &room("b@r", "B");
    let items = kept("a@r", "A") + &kept("b@r", "B");
    publish_list(&mut desk, &(rooms.clone() + URL))?;
    retract(&mut desk, LEGACY, CURRENT)?;
    expect_items(&mut desk, NATIVE, &items)?;
    expect_node(&mut desk, &rooms)?;
    for action in ["purge", "delete"] {
        publish_list(&mut desk, &(rooms.clone() + URL))?;
        manage(&mut desk, &format!("<{action} node='{LEGACY}'/>"))?;
        expect_items(&mut desk, NATIVE, &items)?;
        expect_node(&mut desk, &rooms)?;
    }
    desk.close()
}

#[test]
fn a_refused_publish_to_the_legacy_node_changes_nothing() -> TestResult {
    let suite = suite("max_items = 2")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[NATIVE, LEGACY, "end"], &[])?;
    let rooms = room("a@r", "A") + URL;
    publish_list(&mut desk, &rooms)?;
    expect_news(&mut phone, NEWS, &list_news(&rooms))?;
    expect_news(&mut phone, NEWS, &item_with(NATIVE, "a@r", &native("A")))?;

    let many: String = ["b@r", "c@r", "d@r"].map(|jid| room(jid, "A")).concat();
    let open = publish_options(&[("pubsub#access_model", "open")]);
    let invalid = ("modify", "bad-request", Some("invalid-payload"));
    for (payload, options, refusal) in [
        (TUNE, "", invalid),
        (&native("A"), "", invalid),
        (&list("<conference/>"), "", ("modify", "bad-request", None)),
        (&list(&many), "", ("wait", "resource-constraint", None)),
        (&list(&room("b@r", "B")), &open, NO_SUCH_ACCESS),
    ] {
        let publish = publishing(LEGACY, CURRENT, payload) + options;
        expect_refusal(&mut desk, "set", &publish, refusal)?;
        expect_node(&mut desk, &rooms)?;
        expect_items(&mut desk, NATIVE, &kept("a@r", "A"))?;
    }
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;
    close([desk, phone])
}

#[test]
fn the_legacy_node_is_created_private_and_stays_private() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let open = [("pubsub#access_model", "open")];
    let publish = publishing(LEGACY, CURRENT, &list(&room("a@r", "A"))) + &publish_options(&open);
    expect_refusal(&mut desk, "set", &publish, NO_SUCH_ACCESS)?;
    for node in [LEGACY, NATIVE] {
        let items = format!("<items node='{node}'/>");
        expect_refusal(&mut desk, "get", &items, NOT_FOUND)?;
    }

    let as_clients_send = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#access_model", "whitelist"),
    ]);
    let rooms = list(&room("a@r", "A"));
    publish_with(&mut desk, LEGACY, CURRENT, &rooms, &as_clients_send)?;
    expect_settings(
        &mut desk,
        LEGACY,
        &[("pubsub#access_model", &["whitelist"])],
    )?;
    expect_items(&mut desk, NATIVE, &kept("a@r", "A"))?;
    desk.close()
}

#[test]
fn a_contact_learns_nothing_of_the_legacy_node() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut desk, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[LEGACY, "end"], &[])?;
    let mut read = |node: &str| {
        let items = format!("<items node='{node}'/>");
        ask_at(&mut bob, Some(ALICE), PUBSUB, "get", &items)
    };
    publish(&mut desk, NATIVE, "a@r", &native("A"))?;
    for node in [LEGACY, "missing"] {
        assert_refused(&read(node)?, NOT_FOUND)?;
    }
    publish_list(&mut desk, &room("b@r", "B"))?;
    let closed = ("cancel", "not-allowed", Some("closed-node"));
    assert_refused(&read(LEGACY)?, closed)?;
    publish(&mut desk, NATIVE, "c@r", &native("C"))?;
    expect_no_more_news(&mut desk, &mut bob, BOB)?;
    close([desk, bob])
}

#[test]
fn a_list_above_the_size_limit_of_an_item_is_read_whole_but_not_sent() -> TestResult {
    let mut suite = suite("max_item_bytes = 400")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let name = "n".repeat(150);
    for jid in ["a@r", "b@r"] {
        publish(&mut desk, NATIVE, jid, &native(&name))?;
    }
    want(&mut phone, PHONE, &["end"], &[])?;
    want(&mut phone, PHONE, &[LEGACY, "end"], &[])?;
    let limit =
        r#"legacy_requests_total{method="legacy_node",operation="notify",outcome="limit"} "#;
    let last_items = suite.wait_for_metrics(limit, |body| body.contains(limit))?;
    let counted = |body: &str| -> TestResult<u32> {
        let sample = body.lines().find_map(|line| line.split_once(limit));
        Ok(sample.map_or(Ok(0), |(_, count)| count.parse())?)
    };
    let before = counted(&last_items)?;

    publish(&mut desk, NATIVE, "c@r", &native(&name))?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;
    let rooms: String = ["a@r", "b@r", "c@r"].map(|jid| room(jid, &name)).concat();
    expect_node(&mut desk, &rooms)?;
    let after = format!("{limit}{}", before + 1);
    suite.wait_for_metrics(&after, |body| {
        body.lines().any(|line| line.ends_with(&after))
    })?;
    close([desk, phone])?;
    suite.stop()
}

#[test]
fn every_host_with_personal_eventing_converts_the_legacy_node() -> TestResult {
    let mut suite = C2sSuite::with_extensions(EXTENSIONS)?;
    let mut desk = user(&suite, "alice")?;
    desk.send(&format!(
        "<iq type='get' id='info' to='{ALICE}'><query xmlns='{INFO}'/></iq>"
    ))?;
    let reply = desk.receive()?;
    let features = &reply.child(INFO, "query")?.children;
    let is_announced = |feature| {
        let mut features = features.iter().map(|child| child.attribute("var"));
        features.any(|var| var == Some(feature))
    };
    assert!(is_announced(COMPAT_PEP));
    assert!(!is_announced("urn:xmpp:bookmarks:1#compat"));

    publish_list(&mut desk, &(room("a@r", "A") + URL))?;
    publish(&mut desk, NATIVE, "b@r", &native("B"))?;
    expect_node(&mut desk, &(room("a@r", "A") + &room("b@r", "B") + URL))?;
    expect_samples(
        &suite,
        &[
            r#"legacy_requests_total{method="legacy_node",operation="read",outcome="ok"} 1"#,
            r#"legacy_requests_total{method="legacy_node",operation="write",outcome="ok"} 1"#,
            r#"changes_total{source="legacy_node",change="added"} 1"#,
        ],
    )?;
    desk.close()?;
    suite.stop()
}
