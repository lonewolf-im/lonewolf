// SPDX-License-Identifier: Apache-2.0

use lonewolf_core::RunError;
use lonewolf_extension::RegistrationError;

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, TestResult, mutually_subscribe};

use super::fixtures::{
    PUBSUB, STORED_TUNE, TUNE, close, configure, create, expect_items, expect_silence, publish,
    publishing, receive_raw, regroup, request, suite, user,
};

const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";
const DISCO_ITEMS: &str = "http://jabber.org/protocol/disco#items";
const RSM: &str = "http://jabber.org/protocol/rsm";
const ALICE: &str = "alice@localhost";
const GHOST: &str = "ghost@localhost";

fn info(client: &mut Client, target: &str) -> TestResult<Element> {
    client.send(&format!(
        "<iq type='get' id='info' to='{target}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let mut reply = client.receive()?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    reply.children.pop().ok_or_else(|| "missing query".into())
}

/// What service discovery lists for every account that has personal eventing.
pub fn account_features() -> String {
    let features = [
        "access-open",
        "access-presence",
        "access-roster",
        "access-whitelist",
        "auto-create",
        "auto-subscribe",
        "config-node",
        "config-node-max",
        "create-and-configure",
        "create-nodes",
        "delete-items",
        "delete-nodes",
        "filtered-notifications",
        "item-ids",
        "last-published",
        "multi-items",
        "persistent-items",
        "presence-notifications",
        "presence-subscribe",
        "publish",
        "publish-options",
        "pubsub-on-a-jid",
        "purge-nodes",
        "retract-items",
        "retrieve-default",
        "retrieve-items",
        "rsm",
        "subscribe",
    ]
    .map(|feature| format!("<feature var='{PUBSUB}#{feature}'/>"))
    .concat();
    format!("<feature var='{PUBSUB}'/>{features}")
}

#[test]
fn accounts_and_the_server_advertise_personal_eventing() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let features = account_features();
    info(&mut alice, "alice@localhost")?.assert_xml(&format!(
        "<query xmlns='{DISCO_INFO}'><identity category='account' type='registered'/><identity category='pubsub' type='pep'/><feature var='{DISCO_INFO}'/><feature var='http://jabber.org/protocol/disco#items'/>{features}<feature var='urn:xmpp:bookmarks:1#compat-pep'/></query>"
    ))?;
    info(&mut alice, "localhost")?.assert_xml(&format!(
        "<query xmlns='{DISCO_INFO}'><identity category='pubsub' type='pep'/><identity category='server' type='im'/><feature var='{DISCO_INFO}'/><feature var='http://jabber.org/protocol/disco#items'/><feature var='http://jabber.org/protocol/pubsub#publish-options'/><feature var='jabber:iq:roster'/></query>"
    ))?;
    alice.close()
}

#[test]
fn a_host_that_sets_no_extensions_has_personal_eventing() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    for target in [ALICE, "localhost"] {
        let info = info(&mut alice, target)?;
        assert!(
            info.children.iter().any(|child| {
                child.attribute("category") == Some("pubsub")
                    && child.attribute("type") == Some("pep")
            }),
            "{info:?}"
        );
    }
    publish(&mut alice, "tune", "1", TUNE)?;
    expect_items(
        &mut alice,
        "tune",
        &format!("<item id='1'>{STORED_TUNE}</item>"),
    )?;
    alice.close()
}

#[test]
fn a_host_that_leaves_the_extension_out_has_no_personal_eventing() -> TestResult {
    let suite = C2sSuite::with_extensions(
        "'roster', 'offline', 'disco', 'ping', 'vcard', 'carbons', 'version', 'private', 'blocking'",
    )?;
    let mut alice = user(&suite, "alice")?;
    for target in ["alice@localhost", "localhost"] {
        let info = info(&mut alice, target)?;
        assert!(
            info.children.iter().all(|child| {
                child.attribute("category") != Some("pubsub")
                    && child
                        .attribute("var")
                        .is_none_or(|feature| !feature.contains("pubsub"))
            }),
            "{info:?}"
        );
    }
    for (kind, actions) in [
        ("set", publishing("tune", "1", TUNE)),
        ("get", "<items node='tune'/>".into()),
    ] {
        alice.send(&request(kind, None, &actions))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='pep' to='alice@localhost/desk'><pubsub xmlns='http://jabber.org/protocol/pubsub'>{actions}</pubsub><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>"))?;
    }
    alice.close()
}

#[test]
fn an_unknown_option_stops_the_server_from_starting() -> TestResult {
    let error = suite("max_node = 1")
        .err()
        .ok_or("started with an unknown option")?;
    let error = error
        .downcast::<RunError>()
        .map_err(|error| format!("missing typed startup failure: {error}"))?;
    assert!(
        matches!(
            *error,
            RunError::Extensions {
                source: RegistrationError::InvalidOptions {
                    extension: "pep",
                    ..
                },
                ..
            }
        ),
        "{error:?}"
    );
    Ok(())
}

fn query(namespace: &str, target: &str, node: Option<&str>, content: &str) -> String {
    let node = node
        .map(|node| format!(" node='{node}'"))
        .unwrap_or_default();
    format!(
        "<iq type='get' id='query' to='{target}'><query xmlns='{namespace}'{node}>{content}</query></iq>"
    )
}

fn answer(client: &mut Client, namespace: &str, node: Option<&str>) -> TestResult<Element> {
    client.send(&query(namespace, ALICE, node, ""))?;
    let mut reply = client.receive()?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    reply.children.pop().ok_or_else(|| "missing query".into())
}

/// Checks that the client cannot tell alice from an account that does not exist, and returns the reply.
fn hidden(client: &mut Client, namespace: &str, node: Option<&str>) -> TestResult<String> {
    client.send(&query(namespace, ALICE, node, ""))?;
    let hidden = receive_raw(client)?;
    client.send(&query(namespace, GHOST, node, ""))?;
    assert_eq!(hidden, receive_raw(client)?.replace("ghost@", "alice@"));
    Ok(hidden)
}

/// Starts a server where bob is a contact of alice, who has a node for each access model.
fn start() -> TestResult<(C2sSuite, [Client; 3])> {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let stranger = user(&suite, "stranger")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    for model in ["presence", "roster", "whitelist"] {
        create(
            &mut alice,
            model,
            &[
                ("pubsub#access_model", model),
                ("pubsub#roster_groups_allowed", "Friends"),
            ],
        )?;
    }
    Ok((suite, [alice, bob, stranger]))
}

#[test]
fn an_account_lists_its_nodes_to_those_who_may_read_them() -> TestResult {
    let (_suite, [mut alice, mut bob, mut stranger]) = start()?;
    let listed = |resources: &[&str], nodes: &[&str]| {
        let resources = resources
            .iter()
            .map(|resource| format!("<item jid='{ALICE}/{resource}'/>"));
        let nodes = nodes
            .iter()
            .map(|node| format!("<item jid='{ALICE}' node='{node}'/>"));
        let items: String = resources.chain(nodes).collect();
        format!("<query xmlns='{DISCO_ITEMS}'>{items}</query>")
    };
    let nothing = hidden(&mut stranger, DISCO_ITEMS, None)?;
    assert!(!nothing.contains("<item "), "{nothing}");
    let expect = |client: &mut Client, resources: &[&str], nodes: &[&str]| {
        answer(client, DISCO_ITEMS, None)?.assert_xml(&listed(resources, nodes))
    };
    expect(&mut alice, &["desk"], &["presence", "roster", "whitelist"])?;
    expect(&mut bob, &[], &["presence"])?;

    create(&mut alice, "open", &[("pubsub#access_model", "open")])?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    alice.send("<presence/>")?;
    expect_silence(&mut alice)?;
    let all = ["open", "presence", "roster", "whitelist"];
    expect(&mut alice, &["desk"], &all)?;
    expect(&mut bob, &["desk"], &all[..3])?;
    expect(&mut stranger, &[], &all[..1])?;
    close([alice, bob, stranger])
}

#[test]
fn a_node_describes_itself_and_its_items_to_those_who_may_read_it() -> TestResult {
    let (_suite, [mut alice, mut bob, mut stranger]) = start()?;
    create(
        &mut alice,
        "open",
        &[("pubsub#access_model", "open"), ("pubsub#max_items", "3")],
    )?;
    for id in ["1", "2", "3"] {
        publish(&mut alice, "open", id, TUNE)?;
    }
    let leaf = format!(
        "<query xmlns='{DISCO_INFO}' node='open'><identity category='pubsub' type='leaf'/><feature var='http://jabber.org/protocol/pubsub'/></query>"
    );
    let items = ["1", "2", "3"].map(|id| format!("<item jid='{ALICE}' name='{id}'/>"));
    let items = format!(
        "<query xmlns='{DISCO_ITEMS}' node='open'>{}</query>",
        items.concat()
    );
    for client in [&mut alice, &mut bob, &mut stranger] {
        answer(client, DISCO_INFO, Some("open"))?.assert_xml(&leaf)?;
        answer(client, DISCO_ITEMS, Some("open"))?.assert_xml(&items)?;
    }
    for node in ["presence", "roster", "whitelist"] {
        let info = answer(&mut alice, DISCO_INFO, Some(node))?;
        assert_eq!(info.children[0].attribute("type"), Some("leaf"));
    }
    let empty = answer(&mut bob, DISCO_ITEMS, Some("presence"))?;
    assert!(empty.children.is_empty(), "{empty:?}");

    for namespace in [DISCO_INFO, DISCO_ITEMS] {
        let mut refused = |node| {
            bob.send(&query(namespace, ALICE, Some(node), ""))?;
            receive_raw(&mut bob)
        };
        let missing = refused("missing")?;
        assert!(missing.contains("<item-not-found "), "{missing}");
        for node in ["roster", "whitelist"] {
            assert_eq!(refused(node)?.replace(node, "missing"), missing);
        }
        for node in ["presence", "roster", "whitelist", "missing"] {
            let hidden = hidden(&mut stranger, namespace, Some(node))?;
            assert_eq!(
                hidden.contains("<service-unavailable "),
                namespace == DISCO_INFO,
                "{hidden}"
            );
        }
    }
    close([alice, bob, stranger])
}

#[test]
fn a_long_list_of_items_is_read_in_pages() -> TestResult {
    let (_suite, [mut alice, mut bob, mut stranger]) = start()?;
    configure(&mut alice, "presence", &[("pubsub#max_items", "3")])?;
    for id in ["1", "2", "3"] {
        publish(&mut alice, "presence", id, TUNE)?;
    }
    let mut page = |position: &str| {
        let set = format!("<set xmlns='{RSM}'><max>2</max>{position}</set>");
        bob.send(&query(DISCO_ITEMS, ALICE, Some("presence"), &set))?;
        let reply = bob.receive()?;
        assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
        let query = reply.child(DISCO_ITEMS, "query")?;
        let ids: Vec<_> = query
            .children
            .iter()
            .filter_map(|item| item.attribute("name").map(String::from))
            .collect();
        let set = query.child(RSM, "set")?;
        assert_eq!(set.child(RSM, "count")?.text, "3");
        TestResult::Ok((ids, set.child(RSM, "first")?.text.clone()))
    };
    let (newest, first) = page("")?;
    assert_eq!(newest, ["2", "3"]);
    let (rest, _) = page(&format!("<before>{first}</before>"))?;
    assert_eq!(rest, ["1"]);

    // A stranger gets the same answer for a malformed page as for a missing node.
    let malformed = format!("<set xmlns='{RSM}'><max>x</max></set>");
    let mut replies = Vec::new();
    for (target, node) in [(ALICE, "presence"), (ALICE, "missing"), (GHOST, "presence")] {
        stranger.send(&query(DISCO_ITEMS, target, Some(node), &malformed))?;
        let reply = receive_raw(&mut stranger)?;
        replies.push(
            reply
                .replace("ghost@", "alice@")
                .replace("missing", "presence"),
        );
    }
    assert_eq!(replies[0], replies[1]);
    assert_eq!(replies[0], replies[2]);
    close([alice, bob, stranger])
}
