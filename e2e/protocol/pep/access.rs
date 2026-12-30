// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::{C2sSuite, PASSWORD, TestResult, barrier, mutually_subscribe};

use super::fixtures::{
    EXTENSIONS, OWNER, PUBSUB, TUNE, ask_at, assert_nothing_found, assert_refused, close,
    configuration, configure, create, creation, expect_items, expect_settings, page_of, publish,
    publish_options, publish_with, publishing, receive_raw, regroup, remove_contact, request,
    request_in, retrieve_from, subscribe, subscription, suite, user, write_transactions,
};

const ALICE: &str = "alice@localhost";
const KEPT: &str = "<item id='1'><tune xmlns='http://jabber.org/protocol/tune' xml:lang='' xml:space='default'/></item>";
const MODELS: [&str; 4] = ["open", "presence", "roster", "whitelist"];

/// The options of a node with this access model, which lets friends in when it goes by roster group.
fn model(model: &str) -> [(&str, &str); 2] {
    [
        ("pubsub#access_model", model),
        ("pubsub#roster_groups_allowed", "Friends"),
    ]
}

/// What only the owner may do to `node`, all of it well-formed.
fn changes(node: &str) -> [(&'static str, &'static str, String); 9] {
    let title = [("pubsub#title", "Other")];
    [
        (PUBSUB, "set", publishing(node, "2", TUNE)),
        (
            PUBSUB,
            "set",
            format!("<retract node='{node}'><item id='1'/></retract>"),
        ),
        (PUBSUB, "set", format!("<create node='{node}'/>")),
        (PUBSUB, "set", creation(node, &title)),
        (OWNER, "get", format!("<configure node='{node}'/>")),
        (OWNER, "set", configuration(node, &title)),
        (OWNER, "set", format!("<purge node='{node}'/>")),
        (OWNER, "set", format!("<delete node='{node}'/>")),
        (OWNER, "get", format!("<subscriptions node='{node}'/>")),
    ]
}

#[test]
fn contacts_change_nothing_and_strangers_see_no_service() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut contact = user(&suite, "contact")?;
    let mut stranger = user(&suite, "stranger")?;
    for name in MODELS {
        publish_with(&mut alice, name, "1", TUNE, &publish_options(&model(name)))?;
    }
    alice.send("<presence type='subscribed' to='contact@localhost'/>")?;
    barrier(&mut alice)?;
    contact.send("<presence type='subscribe' to='alice@localhost'/>")?;
    barrier(&mut contact)?;
    // Alice may see the stranger's presence, which gives the stranger nothing in return.
    stranger.send("<presence type='subscribed' to='alice@localhost'/>")?;
    barrier(&mut stranger)?;
    alice.send("<presence type='subscribe' to='stranger@localhost'/>")?;
    barrier(&mut alice)?;

    let mut hidden = vec![
        (PUBSUB, "get", "<subscriptions/>".to_owned()),
        (PUBSUB, "set", "<create/>".into()),
        (PUBSUB, "set", "<subscribe/>".into()),
        (PUBSUB, "set", "<subscribe node='open'/><options/>".into()),
        (PUBSUB, "get", "<items/>".into()),
        (PUBSUB, "get", String::new()),
        (OWNER, "get", "<default/>".into()),
        (OWNER, "get", "<configure/>".into()),
        (OWNER, "set", "<affiliations node='open'/>".into()),
        (OWNER, "set", "<delete/>".into()),
        (OWNER, "set", String::new()),
    ];
    for node in MODELS.into_iter().chain(["missing"]) {
        for (namespace, kind, actions) in changes(node) {
            let reply = ask_at(&mut contact, Some(ALICE), namespace, kind, &actions)?;
            assert_refused(&reply, ("auth", "forbidden", None))?;
            hidden.push((namespace, kind, actions));
        }
        let unsubscribe = subscription("unsubscribe", node, "stranger@localhost/desk");
        hidden.push((PUBSUB, "set", unsubscribe));
        if node != "open" {
            hidden.extend([
                (PUBSUB, "get", format!("<items node='{node}'/>")),
                (
                    PUBSUB,
                    "get",
                    format!("<items node='{node}'><item id='1'/></items>"),
                ),
                (
                    PUBSUB,
                    "set",
                    subscription("subscribe", node, "stranger@localhost/desk"),
                ),
                (PUBSUB, "set", subscription("subscribe", node, ALICE)),
            ]);
        }
    }
    for (namespace, kind, actions) in hidden {
        let mut ask = |target| {
            stranger.send(&request_in(namespace, kind, Some(target), &actions))?;
            receive_raw(&mut stranger)
        };
        let hidden = ask(ALICE)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        assert!(!hidden.contains("pubsub#errors"), "{hidden}");
        assert_eq!(hidden, ask("ghost@localhost")?.replace("ghost@", "alice@"));
    }
    for node in MODELS {
        expect_items(&mut alice, node, KEPT)?;
        expect_settings(&mut alice, node, &[("pubsub#title", &[""])])?;
    }

    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    phone.send(&request("get", Some(ALICE), "<items node='whitelist'/>"))?;
    let own = phone.receive()?;
    assert_eq!(own.attribute("type"), Some("result"), "{own:?}");
    for client in [&mut phone, &mut stranger, &mut contact, &mut alice] {
        client.close()?;
    }
    Ok(())
}

#[test]
fn a_stranger_reads_open_nodes_only_and_must_become_a_contact_to_subscribe() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut stranger = user(&suite, "stranger")?;
    create(&mut alice, "open", &model("open"))?;
    publish(&mut alice, "open", "1", TUNE)?;
    let page = retrieve_from(&mut stranger, Some(ALICE), "<items node='open'/>")?;
    assert_eq!(page.ids(), ["1"]);
    for jid in ["stranger@localhost/desk", ALICE] {
        let subscribe = subscription("subscribe", "open", jid);
        let reply = ask_at(&mut stranger, Some(ALICE), PUBSUB, "set", &subscribe)?;
        assert_refused(
            &reply,
            (
                "auth",
                "not-authorized",
                Some("presence-subscription-required"),
            ),
        )?;
    }
    close([alice, stranger])
}

#[test]
fn a_change_that_a_stranger_asks_for_opens_no_write_transaction() -> TestResult {
    const STRANGER: &str = "stranger@localhost/desk";
    const REMOVED: &str = "removed@localhost/desk";
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut stranger = user(&suite, "stranger")?;
    let mut removed = user(&suite, "removed")?;
    for name in MODELS {
        create(&mut alice, name, &model(name))?;
    }
    mutually_subscribe(&mut alice, "alice", &mut removed, "removed")?;
    subscribe(&mut removed, ALICE, "open", REMOVED)?;
    subscribe(&mut removed, ALICE, "presence", REMOVED)?;
    remove_contact(&mut alice, "removed@localhost")?;

    let before = write_transactions(&suite)?;
    for node in MODELS.into_iter().chain(["missing"]) {
        for (client, jid) in [(&mut stranger, STRANGER), (&mut removed, REMOVED)] {
            for (actions, hides) in [
                (publishing(node, "1", TUNE), true),
                (subscription("unsubscribe", node, jid), true),
                (subscription("subscribe", node, jid), node != "open"),
            ] {
                let mut ask = |target| {
                    client.send(&request("set", Some(target), &actions))?;
                    receive_raw(client)
                };
                let answer = ask(ALICE)?;
                let missing = ask("ghost@localhost")?.replace("ghost@", "alice@");
                assert!(missing.contains("<service-unavailable "), "{missing}");
                if hides {
                    assert_eq!(answer, missing, "{actions}");
                } else {
                    assert!(answer.contains("<not-authorized "), "{answer}");
                    assert!(
                        answer.contains("<presence-subscription-required "),
                        "{answer}"
                    );
                }
            }
        }
    }
    assert_eq!(write_transactions(&suite)?, before);

    publish(&mut alice, "open", "1", TUNE)?;
    assert_eq!(write_transactions(&suite)?, before + 1);
    close([alice, stranger, removed])
}

#[test]
fn a_contact_retrieves_the_items_of_every_node_that_it_may_read() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    for name in MODELS {
        create(&mut alice, name, &model(name))?;
    }
    for name in ["open", "presence"] {
        let options = [("pubsub#max_items", "3")];
        configure(&mut alice, name, &options)?;
        for id in ["1", "2", "3"] {
            publish(&mut alice, name, id, TUNE)?;
        }
        for (items, expected) in [
            (format!("<items node='{name}'/>"), &["1", "2", "3"][..]),
            (format!("<items node='{name}' max_items='2'/>"), &["2", "3"]),
            (
                format!("<items node='{name}'><item id='1'/><item id='3'/></items>"),
                &["1", "3"],
            ),
        ] {
            let page = retrieve_from(&mut bob, Some(ALICE), &items)?;
            assert_eq!(page.ids(), expected, "{items}");
        }
    }

    publish(&mut alice, "roster", "1", TUNE)?;
    let ask = |bob: &mut _, node: &str| {
        let items = format!("<items node='{node}'/>");
        ask_at(bob, Some(ALICE), PUBSUB, "get", &items)
    };
    assert_refused(
        &ask(&mut bob, "whitelist")?,
        ("cancel", "not-allowed", Some("closed-node")),
    )?;
    assert_nothing_found(ask(&mut bob, "missing")?, "<items node='missing'/>")?;
    let outside = ("auth", "not-authorized", Some("not-in-roster-group"));
    assert_refused(&ask(&mut bob, "roster")?, outside)?;
    regroup(&mut alice, "bob@localhost", "Friends")?;
    assert_eq!(page_of(ask(&mut bob, "roster")?)?.ids(), ["1"]);
    regroup(&mut alice, "bob@localhost", "Work")?;
    assert_refused(&ask(&mut bob, "roster")?, outside)?;

    remove_contact(&mut alice, "bob@localhost")?;
    let mut hidden = |target| {
        bob.send(&request("get", Some(target), "<items node='presence'/>"))?;
        receive_raw(&mut bob)
    };
    let removed = hidden(ALICE)?;
    assert!(removed.contains("<service-unavailable "), "{removed}");
    assert_eq!(
        removed,
        hidden("ghost@localhost")?.replace("ghost@", "alice@")
    );
    assert_eq!(page_of(ask(&mut bob, "open")?)?.ids(), ["1", "2", "3"]);
    close([alice, bob])
}

#[test]
fn a_blocked_contact_learns_nothing_about_the_nodes() -> TestResult {
    let suite = C2sSuite::with_extensions(&format!("{EXTENSIONS}, 'blocking'"))?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    create(&mut alice, "tune", &model("open"))?;
    publish(&mut alice, "tune", "1", TUNE)?;
    change_rule(&mut alice, "block", "bob@localhost")?;
    barrier(&mut bob)?;
    for (kind, actions) in [
        ("get", "<items node='tune'/>".to_owned()),
        (
            "set",
            subscription("subscribe", "tune", "bob@localhost/desk"),
        ),
    ] {
        let mut ask = |actions: &str| {
            bob.send(&request(kind, Some(ALICE), actions))?;
            receive_raw(&mut bob)
        };
        let existing = ask(&actions)?;
        assert!(existing.contains("<error "), "{existing}");
        let missing = ask(&actions.replace("'tune'", "'missing'"))?;
        assert_eq!(existing.replace("tune", "missing"), missing);
    }
    close([alice, bob])
}
