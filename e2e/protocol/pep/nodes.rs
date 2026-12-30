// SPDX-License-Identifier: Apache-2.0

use crate::support::{Client, TestResult};

use super::fixtures::{
    NOT_FOUND, OWNER, Refusal, TUNE, UNNAMED, configuration, configuration_form, configure, create,
    creation, expect_items, expect_nothing_found, expect_owner_refusal, expect_refusal,
    expect_settings, manage, publish, publish_options, publish_with, publishing, retrieve, suite,
    user,
};

const BAD_REQUEST: Refusal<'_> = ("modify", "bad-request", None);
const NOT_ACCEPTABLE: Refusal<'_> = ("modify", "not-acceptable", None);
const DEFAULT_FORM: &str = "<x xmlns='jabber:x:data' type='form'><field type='hidden' var='FORM_TYPE'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field label='Who may subscribe and retrieve items' type='list-single' var='pubsub#access_model'><value>presence</value><option label='open'><value>open</value></option><option label='presence'><value>presence</value></option><option label='roster'><value>roster</value></option><option label='whitelist'><value>whitelist</value></option></field><field label='Roster groups allowed to subscribe and retrieve items' type='list-multi' var='pubsub#roster_groups_allowed'/><field label='Persist items to storage' type='boolean' var='pubsub#persist_items'><value>1</value></field><field label='Max number of items to persist' type='text-single' var='pubsub#max_items'><value>1</value></field><field label='When to send the last published item' type='list-single' var='pubsub#send_last_published_item'><value>on_sub_and_presence</value><option label='never'><value>never</value></option><option label='on_sub'><value>on_sub</value></option><option label='on_sub_and_presence'><value>on_sub_and_presence</value></option></field><field label='Deliver event notifications' type='boolean' var='pubsub#deliver_notifications'><value>1</value></field><field label='Deliver payloads with event notifications' type='boolean' var='pubsub#deliver_payloads'><value>1</value></field><field label='Notify subscribers when items are removed from the node' type='boolean' var='pubsub#notify_retract'><value>0</value></field><field label='Notify subscribers when the node is deleted' type='boolean' var='pubsub#notify_delete'><value>1</value></field><field label='Who may publish items' type='list-single' var='pubsub#publish_model'><value>publishers</value><option label='publishers'><value>publishers</value></option></field><field label='A friendly name for the node' type='text-single' var='pubsub#title'><value/></field><field label='The type of node data' type='text-single' var='pubsub#type'><value/></field></x>";

fn ids(client: &mut Client, node: &str) -> TestResult<String> {
    let page = retrieve(client, &format!("<items node='{node}'/>"))?;
    Ok(page.ids().join(""))
}

fn fill(client: &mut Client, node: &str, ids: &[&str]) -> TestResult {
    for id in ids {
        publish(client, node, id, TUNE)?;
    }
    Ok(())
}

#[test]
fn a_node_created_without_a_form_has_the_default_configuration() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    configuration_form(&mut alice, None)?.assert_xml(&format!(
        "<default xmlns='{OWNER}'>{DEFAULT_FORM}</default>"
    ))?;
    create(&mut alice, "empty form", &[])?;
    alice.send("<iq type='set' id='create'><pubsub xmlns='http://jabber.org/protocol/pubsub'><create node='notes'/></pubsub></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='create' to='alice@localhost/desk'/>",
    )?;
    for node in ["notes", "empty form"] {
        configuration_form(&mut alice, Some(node))?.assert_xml(&format!(
            "<configure xmlns='{OWNER}' node='{node}'>{DEFAULT_FORM}</configure>"
        ))?;
        expect_items(&mut alice, node, "")?;
    }
    alice.close()
}

#[test]
fn a_creation_form_sets_every_field() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let settings = [
        ("pubsub#access_model", "roster"),
        ("pubsub#roster_groups_allowed", "Friends"),
        ("pubsub#persist_items", "0"),
        ("pubsub#max_items", "7"),
        ("pubsub#send_last_published_item", "never"),
        ("pubsub#deliver_notifications", "0"),
        ("pubsub#deliver_payloads", "0"),
        ("pubsub#notify_retract", "1"),
        ("pubsub#notify_delete", "1"),
        ("pubsub#publish_model", "publishers"),
        ("pubsub#title", "Princely Musings"),
        ("pubsub#type", "http://www.w3.org/2005/Atom"),
    ];
    create(&mut alice, "notes", &settings)?;
    let shown = settings.map(|(var, value)| (var, [value]));
    let shown = shown.each_ref().map(|(var, value)| (*var, &value[..]));
    expect_settings(&mut alice, "notes", &shown)?;
    alice.close()
}

#[test]
fn a_refused_creation_creates_nothing() -> TestResult {
    let suite = suite("max_nodes = 2")?;
    let mut alice = user(&suite, "alice")?;
    create(&mut alice, "first", &[("pubsub#title", "First")])?;
    publish(&mut alice, "first", "a", TUNE)?;
    for (actions, refusal) in [
        (
            creation("first", &[("pubsub#title", "Second")]),
            ("cancel", "conflict", None),
        ),
        (
            "<create/>".into(),
            ("modify", "not-acceptable", Some("nodeid-required")),
        ),
        (
            creation("notes", &[("pubsub#access_model", "authorize")]),
            ("modify", "not-acceptable", Some("unsupported-access-model")),
        ),
        ("<configure/><create node='notes'/>".into(), BAD_REQUEST),
        (
            "<create node='notes'/><configure node='notes'/>".into(),
            BAD_REQUEST,
        ),
        (
            creation("notes", &[]).replace("#node_config<", "#publish-options<"),
            BAD_REQUEST,
        ),
        (
            creation("notes", &[("pubsub#notify_config", "1")]),
            NOT_ACCEPTABLE,
        ),
        (
            creation("notes", &[("pubsub#notify_delete", "0")]),
            NOT_ACCEPTABLE,
        ),
        (
            creation("notes", &[("pubsub#max_items", "0")]),
            NOT_ACCEPTABLE,
        ),
        (creation(&"n".repeat(256), &[]), NOT_ACCEPTABLE),
    ] {
        expect_refusal(&mut alice, "set", &actions, refusal)?;
        expect_owner_refusal(&mut alice, "get", "<configure node='notes'/>", NOT_FOUND)?;
    }
    expect_settings(&mut alice, "first", &[("pubsub#title", &["First"])])?;
    assert_eq!(ids(&mut alice, "first")?, "a");

    create(&mut alice, "second", &[])?;
    expect_refusal(
        &mut alice,
        "set",
        &creation("notes", &[]),
        ("wait", "resource-constraint", None),
    )?;
    expect_owner_refusal(&mut alice, "get", "<configure node='notes'/>", NOT_FOUND)?;
    manage(&mut alice, "<delete node='second'/>")?;
    create(&mut alice, "notes", &[])?;
    alice.close()
}

#[test]
fn a_failed_precondition_is_repaired_by_configuring_the_node() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let node = "eu.siacs.conversations.axolotl.devicelist";
    publish(&mut alice, node, "current", TUNE)?;
    let open = [("pubsub#access_model", "open")];
    let publication = format!(
        "{}{}",
        publishing(node, "current", "<list xmlns='urn:test:devices'/>"),
        publish_options(&open)
    );
    expect_refusal(
        &mut alice,
        "set",
        &publication,
        ("cancel", "conflict", Some("precondition-not-met")),
    )?;
    expect_settings(&mut alice, node, &[("pubsub#access_model", &["presence"])])?;
    configure(&mut alice, node, &open)?;
    expect_settings(
        &mut alice,
        node,
        &[
            ("pubsub#access_model", &["open"]),
            ("pubsub#max_items", &["1"]),
        ],
    )?;
    publish_with(
        &mut alice,
        node,
        "current",
        "<list xmlns='urn:test:devices'/>",
        &publish_options(&open),
    )?;
    expect_items(
        &mut alice,
        node,
        "<item id='current'><list xmlns='urn:test:devices' xml:lang='' xml:space='default'/></item>",
    )?;
    alice.close()
}

#[test]
fn a_form_changes_the_settings_it_names_unless_it_is_cancelled_or_invalid() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    create(
        &mut alice,
        "notes",
        &[
            ("pubsub#access_model", "whitelist"),
            ("pubsub#title", "Musings"),
        ],
    )?;
    let unchanged: [(&str, &[&str]); 3] = [
        ("pubsub#access_model", &["whitelist"]),
        ("pubsub#title", &["Musings"]),
        ("pubsub#max_items", &["1"]),
    ];
    let other = [("pubsub#title", "Other")];
    manage(
        &mut alice,
        &configuration("notes", &other).replace("type='submit'", "type='cancel'"),
    )?;
    manage(
        &mut alice,
        "<configure node='notes'><x xmlns='jabber:x:data' type='cancel'/></configure>",
    )?;
    expect_settings(&mut alice, "notes", &unchanged)?;
    for (actions, refusal) in [
        (
            configuration("notes", &[other[0], ("pubsub#max_items", "none")]),
            NOT_ACCEPTABLE,
        ),
        (
            configuration("notes", &[other[0], ("pubsub#notify_delete", "false")]),
            NOT_ACCEPTABLE,
        ),
        (
            configuration("notes", &[other[0], ("pubsub#access_model", "authorize")]),
            ("modify", "not-acceptable", Some("unsupported-access-model")),
        ),
        (
            configuration("notes", &other).replace("#node_config<", "#other<"),
            BAD_REQUEST,
        ),
        ("<configure node='notes'/>".into(), BAD_REQUEST),
    ] {
        expect_owner_refusal(&mut alice, "set", &actions, refusal)?;
        expect_settings(&mut alice, "notes", &unchanged)?;
    }

    configure(&mut alice, "notes", &[("pubsub#max_items", "5")])?;
    expect_settings(
        &mut alice,
        "notes",
        &[unchanged[0], unchanged[1], ("pubsub#max_items", &["5"])],
    )?;
    alice.close()
}

#[test]
fn a_lowered_item_limit_keeps_the_newest_items() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    create(&mut alice, "notes", &[("pubsub#max_items", "5")])?;
    fill(&mut alice, "notes", &["a", "b", "c", "d", "e"])?;
    assert_eq!(ids(&mut alice, "notes")?, "abcde");
    configure(&mut alice, "notes", &[("pubsub#max_items", "2")])?;
    assert_eq!(ids(&mut alice, "notes")?, "de");
    configure(&mut alice, "notes", &[("pubsub#persist_items", "false")])?;
    assert_eq!(ids(&mut alice, "notes")?, "e");
    alice.close()
}

#[test]
fn a_node_without_a_limit_of_its_own_holds_what_the_host_allows() -> TestResult {
    let suite = suite("max_items = 3")?;
    let mut alice = user(&suite, "alice")?;
    fill(&mut alice, "notes", &["a", "b"])?;
    assert_eq!(ids(&mut alice, "notes")?, "b");
    configure(&mut alice, "notes", &[("pubsub#max_items", "max")])?;
    fill(&mut alice, "notes", &["c", "d", "e"])?;
    assert_eq!(ids(&mut alice, "notes")?, "cde");
    expect_settings(&mut alice, "notes", &[("pubsub#max_items", &["max"])])?;
    alice.close()
}

#[test]
fn a_purge_keeps_the_node_and_a_deletion_removes_it() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let settings = [("pubsub#max_items", "3"), ("pubsub#title", "Musings")];
    create(&mut alice, "notes", &settings)?;
    fill(&mut alice, "notes", &["a", "b"])?;
    publish(&mut alice, "other", "a", TUNE)?;
    for _ in 0..2 {
        manage(&mut alice, "<purge node='notes'/>")?;
        expect_items(&mut alice, "notes", "")?;
    }
    let kept: [(&str, &[&str]); 2] = [("pubsub#max_items", &["3"]), ("pubsub#title", &["Musings"])];
    expect_settings(&mut alice, "notes", &kept)?;

    fill(&mut alice, "notes", &["c", "d"])?;
    manage(
        &mut alice,
        "<delete node='notes'><redirect uri='xmpp:alice@localhost?;node=other'/></delete>",
    )?;
    expect_nothing_found(&mut alice, "<items node='notes'/>")?;
    create(&mut alice, "notes", &[("pubsub#access_model", "open")])?;
    expect_items(&mut alice, "notes", "")?;
    expect_settings(
        &mut alice,
        "notes",
        &[
            ("pubsub#access_model", &["open"]),
            ("pubsub#max_items", &["1"]),
            ("pubsub#title", &[""]),
        ],
    )?;
    assert_eq!(ids(&mut alice, "other")?, "a");
    alice.close()
}

#[test]
fn a_missing_node_and_a_missing_name_are_told_apart() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let submitted = configuration("missing", &[("pubsub#title", "Musings")]);
    let cancelled =
        "<configure node='missing'><x xmlns='jabber:x:data' type='cancel'/></configure>";
    for (kind, actions) in [
        ("get", "<configure node='missing'/>"),
        ("set", submitted.as_str()),
        ("set", cancelled),
        ("set", "<purge node='missing'/>"),
        ("set", "<delete node='missing'/>"),
    ] {
        expect_owner_refusal(&mut alice, kind, actions, NOT_FOUND)?;
        let unnamed = actions.replace(" node='missing'", "");
        expect_owner_refusal(&mut alice, kind, &unnamed, UNNAMED)?;
    }
    expect_nothing_found(&mut alice, "<items node='missing'/>")?;
    alice.close()
}
