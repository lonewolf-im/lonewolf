// SPDX-License-Identifier: Apache-2.0

use std::fs;

use crate::private::seed;
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    EXTENSIONS, INFO, PUBSUB, TUNE, ask_at, assert_refused, close, commits, expect_items,
    expect_news, expect_settings, item, item_with, publish, receive_other_than_presence, retract,
    retraction, stored, user, want,
};

pub(super) const NATIVE: &str = "urn:xmpp:bookmarks:1";
pub(super) const LEGACY: &str = "storage:bookmarks";
const PRIVATE: &str = "jabber:iq:private";
const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
pub(super) const ALICE: &str = "alice@localhost";
pub(super) const DESK: &str = "alice@localhost/desk";
pub(super) const PHONE: &str = "alice@localhost/phone";
pub(super) const BOB: &str = "bob@localhost/desk";
const PLAY: &str = "theplay@conference.shakespeare.lit";
const ORCHARD: &str = "orchard@conference.shakespeare.lit";
pub(super) const URL: &str =
    "<url name='Complete Works' url='http://the-tech.mit.edu/Shakespeare/'/>";
const FULL: &str = "<conference jid='theplay@conference.shakespeare.lit' name='The Play' autojoin='true'><nick>JC</nick><password>Gl0b3</password></conference>";

pub(super) fn suite(options: &str) -> TestResult<C2sSuite> {
    C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = [{EXTENSIONS}, 'private']\n[hosts.localhost.pep]\n{options}"
    ))
}

pub(super) fn list(rooms: &str) -> String {
    format!("<storage xmlns='{LEGACY}'>{rooms}</storage>")
}

pub(super) fn room(jid: &str, name: &str) -> String {
    format!("<conference jid='{jid}' name='{name}'/>")
}

pub(super) fn native(name: &str) -> String {
    format!("<conference xmlns='{NATIVE}' name='{name}'/>")
}

/// The item of a room as the server keeps it.
pub(super) fn kept(jid: &str, name: &str) -> String {
    format!("<item id='{jid}'>{}</item>", stored(&native(name)))
}

/// Returns the reply. Notifications that come before it stay unread only when there are none.
fn ask(client: &mut Client, kind: &str, elements: &str) -> TestResult<Element> {
    client.send(&format!(
        "<iq type='{kind}' id='private'><query xmlns='{PRIVATE}'>{elements}</query></iq>"
    ))?;
    let reply = receive_other_than_presence(client)?;
    assert_eq!(reply.attribute("id"), Some("private"), "{reply:?}");
    Ok(reply)
}

pub(super) fn save(client: &mut Client, rooms: &str) -> TestResult {
    let reply = ask(client, "set", &list(rooms))?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert!(reply.children.is_empty(), "{reply:?}");
    Ok(())
}

fn expect_refused(client: &mut Client, rooms: &str, condition: &str) -> TestResult<String> {
    let reply = ask(client, "set", &list(rooms))?;
    let error = reply.child(CLIENT, "error")?;
    error.child(STANZAS, condition)?;
    Ok(error.child(STANZAS, "text")?.text.clone())
}

fn expect_element(client: &mut Client, requested: &str, element: &str) -> TestResult {
    let reply = ask(client, "get", requested)?;
    reply
        .child(PRIVATE, "query")?
        .assert_xml(&format!("<query xmlns='{PRIVATE}'>{element}</query>"))
}

pub(super) fn expect_list(client: &mut Client, rooms: &str) -> TestResult {
    expect_element(client, &list(""), &list(rooms))
}

/// Expects no other change of the bookmarks, because the notifications of an account come in the order of its changes.
pub(super) fn expect_no_more_news(desk: &mut Client, client: &mut Client, to: &str) -> TestResult {
    publish(desk, "end", "1", TUNE)?;
    expect_news(client, [ALICE, to, DESK], &item("end", "1"))?;
    Ok(())
}

fn advertises_conversion(client: &mut Client) -> TestResult<bool> {
    client.send(&format!(
        "<iq type='get' id='info' to='{ALICE}'><query xmlns='{INFO}'/></iq>"
    ))?;
    let reply = client.receive()?;
    let info = reply.child(INFO, "query")?;
    Ok(info
        .children
        .iter()
        .any(|child| child.attribute("var") == Some("urn:xmpp:bookmarks:1#compat")))
}

#[test]
fn clients_of_private_xml_and_of_the_native_node_share_their_rooms() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[NATIVE, "end"], &[])?;
    assert!(advertises_conversion(&mut desk)?);
    expect_list(&mut desk, "")?;

    save(
        &mut desk,
        &format!("{FULL}{URL}{}", room(ORCHARD, "Orchard")),
    )?;
    let play = format!(
        "<conference xmlns='{NATIVE}' name='The Play' autojoin='true'><nick>JC</nick><password>Gl0b3</password></conference>"
    );
    let phone_news = [ALICE, PHONE, DESK];
    expect_news(&mut phone, phone_news, &item_with(NATIVE, PLAY, &play))?;
    expect_news(
        &mut phone,
        phone_news,
        &item_with(NATIVE, ORCHARD, &native("Orchard")),
    )?;
    let play = format!("<item id='{PLAY}'>{}</item>", stored(&play));
    let items = format!("{play}{}", kept(ORCHARD, "Orchard"));
    expect_items(&mut phone, NATIVE, &items)?;
    expect_settings(
        &mut desk,
        NATIVE,
        &[
            ("pubsub#persist_items", &["1"]),
            ("pubsub#max_items", &["max"]),
            ("pubsub#send_last_published_item", &["never"]),
            ("pubsub#access_model", &["whitelist"]),
        ],
    )?;

    publish(&mut desk, NATIVE, "globe@r", &native("Globe"))?;
    let all = [
        FULL,
        &room(ORCHARD, "Orchard"),
        &room("globe@r", "Globe"),
        URL,
    ];
    expect_list(&mut desk, &all.concat())?;
    retract(&mut desk, NATIVE, ORCHARD)?;
    expect_list(&mut desk, &[FULL, &room("globe@r", "Globe"), URL].concat())?;
    let news = item_with(NATIVE, "globe@r", &native("Globe"));
    expect_news(&mut phone, phone_news, &news)?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;
    close([desk, phone])
}

#[test]
fn a_saved_list_announces_only_what_it_changes() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut rooms: Vec<_> = (0..10)
        .map(|index| room(&format!("r{index}@r"), "A"))
        .collect();
    save(&mut desk, &rooms.concat())?;
    let extensions = "<extensions><state xmlns='urn:test:state' minimized='true'/></extensions>";
    let extended =
        |name| format!("<conference xmlns='{NATIVE}' name='{name}'>{extensions}</conference>");
    publish(&mut desk, NATIVE, "r3@r", &extended("A"))?;
    want(&mut phone, PHONE, &[NATIVE, "end"], &[])?;

    let before = commits(&suite)?;
    save(&mut desk, &rooms.concat())?;
    assert_eq!(commits(&suite)?, before);
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    let news = [ALICE, PHONE, DESK];
    rooms[3] = room("r3@r", "Renamed");
    save(&mut desk, &rooms.concat())?;
    let renamed = item_with(NATIVE, "r3@r", &extended("Renamed"));
    expect_news(&mut phone, news, &renamed)?;
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    rooms.truncate(4);
    rooms.remove(0);
    save(&mut desk, &rooms.concat())?;
    let removed: String = ["r0", "r4", "r5", "r6", "r7", "r8", "r9"]
        .map(|name| format!("<retract id='{name}@r'/>"))
        .concat();
    let removed = format!("<items node='{NATIVE}'>{removed}</items>");
    expect_news(&mut phone, news, &removed)?;
    let renamed = format!("<item id='r3@r'>{}</item>", stored(&extended("Renamed")));
    let items = [kept("r1@r", "A"), kept("r2@r", "A"), renamed].concat();
    expect_items(&mut phone, NATIVE, &items)?;

    rooms.remove(0);
    save(&mut desk, &rooms.concat())?;
    expect_news(&mut phone, news, &retraction(NATIVE, "r1@r"))?;
    save(&mut desk, "")?;
    let removed = "<retract id='r2@r'/><retract id='r3@r'/>";
    let removed = format!("<items node='{NATIVE}'>{removed}</items>");
    expect_news(&mut phone, news, &removed)?;
    expect_items(&mut phone, NATIVE, "")?;
    expect_list(&mut desk, "")?;
    close([desk, phone])
}

#[test]
fn a_refused_list_leaves_the_bookmarks_as_they_were() -> TestResult {
    let suite = suite("max_items = 3\nmax_item_bytes = 200")?;
    let mut desk = user(&suite, "alice")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[NATIVE, "end"], &[])?;
    let rooms = room(PLAY, "The Play") + URL;
    save(&mut desk, &rooms)?;
    let play = item_with(NATIVE, PLAY, &native("The Play"));
    expect_news(&mut phone, [ALICE, PHONE, DESK], &play)?;

    let renamed = room(PLAY, "Renamed");
    let many: String = (0..3)
        .map(|index| room(&format!("r{index}@r"), "A"))
        .collect();
    let long = room("long@r", &"n".repeat(300));
    for (added, condition, text) in [
        (
            "<conference name='No address'/>",
            "bad-request",
            "Give each bookmarked room an address.",
        ),
        (
            &many,
            "resource-constraint",
            "The bookmark list is limited to 3 rooms. Remove rooms before adding another one.",
        ),
        (
            &long,
            "resource-constraint",
            "A bookmark exceeds the 200-byte limit. Use a shorter name, nickname or password.",
        ),
    ] {
        let refused = expect_refused(&mut desk, &format!("{renamed}{added}"), condition)?;
        assert_eq!(refused, text);
        expect_list(&mut desk, &rooms)?;
        expect_items(&mut desk, NATIVE, &kept(PLAY, "The Play"))?;
    }
    expect_no_more_news(&mut desk, &mut phone, PHONE)?;

    let notes =
        "<storage xmlns='storage:rosternotes'><note jid='bob@localhost'>met</note></storage>";
    let reply = ask(&mut desk, "set", &format!("{}{notes}", list(&rooms)))?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    expect_element(
        &mut desk,
        "<storage xmlns='storage:rosternotes'/>",
        &stored(notes),
    )?;
    expect_list(&mut desk, &rooms)?;
    close([desk, phone])
}

#[test]
fn a_contact_hears_nothing_of_a_saved_list() -> TestResult {
    let suite = suite("")?;
    let mut desk = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut desk, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[NATIVE, "end"], &[])?;
    save(&mut desk, FULL)?;
    assert_refused(
        &ask_at(
            &mut bob,
            Some(ALICE),
            PUBSUB,
            "get",
            &format!("<items node='{NATIVE}'/>"),
        )?,
        ("cancel", "not-allowed", Some("closed-node")),
    )?;
    expect_no_more_news(&mut desk, &mut bob, BOB)?;
    close([desk, bob])
}

#[test]
fn a_list_stored_without_personal_eventing_is_imported_once_and_kept() -> TestResult {
    const WITHOUT: &str = "extensions = ['disco', 'private']";
    let with = format!("extensions = [{EXTENSIONS}, 'private']");
    let mut suite = C2sSuite::with_hosts(&format!("[hosts.localhost]\n{WITHOUT}"))?;
    let config = suite.fixture_path().join("lonewolf.toml");
    let switch = |suite: &mut C2sSuite, from: &str, to: &str| -> TestResult<Client> {
        let text = fs::read_to_string(&config)?;
        assert!(text.contains(from));
        fs::write(&config, text.replace(from, to))?;
        suite.restart()?;
        suite.connect("alice", PASSWORD, "desk")
    };
    let rooms = [
        room("a@r", "A"),
        URL.into(),
        room("b@r", "B"),
        room("c@r", "C"),
    ]
    .concat();
    let as_stored = stored(&list(&rooms));

    let mut alice = user(&suite, "alice")?;
    assert!(!advertises_conversion(&mut alice)?);
    save(&mut alice, &rooms)?;
    expect_element(&mut alice, &list(""), &as_stored)?;
    alice.close()?;

    let mut alice = switch(&mut suite, WITHOUT, &with)?;
    let [a, b, c] = [("a@r", "A"), ("b@r", "B"), ("c@r", "C")].map(|(jid, name)| kept(jid, name));
    expect_items(&mut alice, NATIVE, &[&*a, &b, &c].concat())?;
    retract(&mut alice, NATIVE, "b@r")?;
    alice.close()?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    expect_items(&mut alice, NATIVE, &[a, c].concat())?;
    let shown = [room("a@r", "A"), room("c@r", "C"), URL.into()].concat();
    expect_list(&mut alice, &shown)?;
    alice.close()?;

    let mut alice = switch(&mut suite, &with, WITHOUT)?;
    expect_element(&mut alice, &list(""), &as_stored)?;
    alice.close()?;
    suite.stop()
}

#[test]
fn a_stored_list_that_is_no_text_hides_no_bookmark() -> TestResult {
    let mut suite =
        C2sSuite::with_extensions_and_setup(&format!("{EXTENSIONS}, 'private'"), |path| {
            seed(path, ALICE, &[(LEGACY, "storage", b"\xff\xfe")])
        })?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    expect_list(&mut alice, "")?;
    publish(&mut alice, NATIVE, PLAY, &native("The Play"))?;
    expect_list(&mut alice, &room(PLAY, "The Play"))?;
    expect_samples(
        &suite,
        &[
            r#"legacy_requests_total{method="private_xml",operation="read",outcome="ok"} 2"#,
            r#"imports_total{source="private_xml",outcome="nothing"} 1"#,
        ],
    )?;
    save(&mut alice, &room(ORCHARD, "Orchard"))?;
    expect_list(&mut alice, &room(ORCHARD, "Orchard"))?;
    alice.close()?;
    suite.stop()
}

#[test]
fn the_conversion_is_counted_by_method_and_outcome() -> TestResult {
    let mut suite = suite("max_items = 2")?;
    let mut desk = user(&suite, "alice")?;
    let [a, b] = ["a@r", "b@r"].map(|jid| room(jid, "A"));
    save(&mut desk, &format!("{a}{b}"))?;
    save(&mut desk, &room("a@r", "Renamed"))?;
    save(&mut desk, &room("a@r", "Renamed"))?;
    expect_refused(&mut desk, "<conference/>", "bad-request")?;
    expect_refused(
        &mut desk,
        &format!("{a}{b}{}", room("c@r", "C")),
        "resource-constraint",
    )?;
    expect_list(&mut desk, &room("a@r", "Renamed"))?;
    let samples = [
        r#"legacy_requests_total{method="private_xml",operation="read",outcome="ok"} 1"#,
        r#"legacy_requests_total{method="private_xml",operation="write",outcome="ok"} 3"#,
        r#"legacy_requests_total{method="private_xml",operation="write",outcome="invalid"} 1"#,
        r#"legacy_requests_total{method="private_xml",operation="write",outcome="limit"} 1"#,
        r#"changes_total{source="private_xml",change="added"} 2"#,
        r#"changes_total{source="private_xml",change="replaced"} 1"#,
        r#"changes_total{source="private_xml",change="removed"} 1"#,
        r#"changes_total{source="private_xml",change="unchanged"} 1"#,
    ];
    expect_samples(&suite, &samples)?;
    desk.close()?;

    let config = suite.fixture_path().join("lonewolf.toml");
    let with = fs::read_to_string(&config)?;
    fs::write(
        &config,
        with.replace(EXTENSIONS, "'disco'")
            .replace("[hosts.localhost.pep]\nmax_items = 2", ""),
    )?;
    suite.restart()?;
    suite.create_account("carol", PASSWORD)?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    save(
        &mut carol,
        &format!("{a}<conference/>{b}{}", room("c@r", "C")),
    )?;
    carol.close()?;
    fs::write(&config, with)?;
    suite.restart()?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    let samples = [
        r#"changes_total{source="import",change="added"} 2"#,
        r#"changes_total{source="import",change="skipped"} 2"#,
        r#"imports_total{source="private_xml",outcome="limit"} 1"#,
    ];
    expect_samples(&suite, &samples)?;
    carol.close()?;
    suite.stop()
}

/// Expects these samples of the conversion and no others.
pub(super) fn expect_samples(suite: &C2sSuite, samples: &[&str]) -> TestResult {
    let found = |body: &str| {
        body.lines()
            .filter_map(|line| line.strip_prefix("lonewolf_pep_bookmark_"))
            .map(String::from)
            .collect::<Vec<_>>()
    };
    let body = suite.wait_for_metrics(&samples.join(", "), |body| {
        found(body).len() == samples.len()
    })?;
    assert_eq!(found(&body), samples);
    Ok(())
}
