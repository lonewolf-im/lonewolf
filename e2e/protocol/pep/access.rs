// SPDX-License-Identifier: Apache-2.0

use crate::support::{PASSWORD, TestResult, barrier};

use super::fixtures::{
    TUNE, assert_refused, expect_items, publish, publish_options, publish_with, publishing,
    receive_raw, request, suite, user,
};

const KEPT: &str = "<item id='1'><tune xmlns='http://jabber.org/protocol/tune' xml:lang='' xml:space='default'/></item>";

fn actions() -> Vec<(&'static str, String)> {
    let mut actions = vec![
        ("get", "<subscriptions/>".to_owned()),
        ("set", "<create node='new'/>".into()),
        ("set", "<subscribe node='tune'/>".into()),
        ("get", "<items/>".into()),
        ("get", String::new()),
    ];
    for node in ["tune", "open", "missing"] {
        actions.push(("set", publishing(node, "2", TUNE)));
        actions.push((
            "set",
            format!("<retract node='{node}'><item id='1'/></retract>"),
        ));
        actions.push(("get", format!("<items node='{node}'/>")));
    }
    actions
}

#[test]
fn contacts_are_forbidden_and_strangers_see_no_service() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut contact = user(&suite, "contact")?;
    let mut stranger = user(&suite, "stranger")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    let open = publish_options(&[("pubsub#access_model", "open")]);
    publish_with(&mut alice, "open", "1", TUNE, &open)?;
    alice.send("<presence type='subscribed' to='contact@localhost'/>")?;
    barrier(&mut alice)?;
    contact.send("<presence type='subscribe' to='alice@localhost'/>")?;
    barrier(&mut contact)?;
    // Alice may see the stranger's presence, which gives the stranger nothing in return.
    stranger.send("<presence type='subscribed' to='alice@localhost'/>")?;
    barrier(&mut stranger)?;
    alice.send("<presence type='subscribe' to='stranger@localhost'/>")?;
    barrier(&mut alice)?;

    for (kind, actions) in actions() {
        contact.send(&request(kind, Some("alice@localhost"), &actions))?;
        assert_refused(&contact.receive()?, ("auth", "forbidden", None))?;

        stranger.send(&request(kind, Some("alice@localhost"), &actions))?;
        let hidden = receive_raw(&mut stranger)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        assert!(!hidden.contains("pubsub#errors"), "{hidden}");
        stranger.send(&request(kind, Some("ghost@localhost"), &actions))?;
        let missing = receive_raw(&mut stranger)?;
        assert_eq!(hidden, missing.replace("ghost@", "alice@"));
    }
    expect_items(&mut alice, "tune", KEPT)?;
    expect_items(&mut alice, "open", KEPT)?;

    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    phone.send(&request(
        "get",
        Some("alice@localhost"),
        "<items node='tune'/>",
    ))?;
    let own = phone.receive()?;
    assert_eq!(own.attribute("type"), Some("result"), "{own:?}");
    for client in [&mut phone, &mut stranger, &mut contact, &mut alice] {
        client.close()?;
    }
    Ok(())
}
