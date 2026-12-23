// SPDX-License-Identifier: Apache-2.0

use crate::support::{PASSWORD, TestResult, barrier};

use super::fixtures::{
    OWNER, PUBSUB, TUNE, assert_refused, configuration, creation, expect_items, expect_settings,
    publish, publish_options, publish_with, publishing, receive_raw, request, request_in, suite,
    user,
};

const KEPT: &str = "<item id='1'><tune xmlns='http://jabber.org/protocol/tune' xml:lang='' xml:space='default'/></item>";

fn actions() -> Vec<(&'static str, &'static str, String)> {
    let mut actions = vec![
        (PUBSUB, "get", "<subscriptions/>".to_owned()),
        (PUBSUB, "set", "<create/>".into()),
        (PUBSUB, "set", "<subscribe node='tune'/>".into()),
        (PUBSUB, "get", "<items/>".into()),
        (PUBSUB, "get", String::new()),
        (OWNER, "get", "<default/>".into()),
        (OWNER, "get", "<configure/>".into()),
        (OWNER, "get", "<subscriptions node='tune'/>".into()),
        (OWNER, "set", "<affiliations node='tune'/>".into()),
        (OWNER, "set", "<delete/>".into()),
        (OWNER, "set", String::new()),
    ];
    let one = [("pubsub#title", "Other")];
    for node in ["tune", "open", "missing"] {
        actions.extend([
            (PUBSUB, "set", publishing(node, "2", TUNE)),
            (
                PUBSUB,
                "set",
                format!("<retract node='{node}'><item id='1'/></retract>"),
            ),
            (PUBSUB, "get", format!("<items node='{node}'/>")),
            (PUBSUB, "set", format!("<create node='{node}'/>")),
            (PUBSUB, "set", creation(node, &one)),
            (OWNER, "get", format!("<configure node='{node}'/>")),
            (OWNER, "set", configuration(node, &one)),
            (OWNER, "set", format!("<purge node='{node}'/>")),
            (OWNER, "set", format!("<delete node='{node}'/>")),
        ]);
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

    for (namespace, kind, actions) in actions() {
        let to = |target| request_in(namespace, kind, Some(target), &actions);
        contact.send(&to("alice@localhost"))?;
        assert_refused(&contact.receive()?, ("auth", "forbidden", None))?;

        stranger.send(&to("alice@localhost"))?;
        let hidden = receive_raw(&mut stranger)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        assert!(!hidden.contains("pubsub#errors"), "{hidden}");
        stranger.send(&to("ghost@localhost"))?;
        let missing = receive_raw(&mut stranger)?;
        assert_eq!(hidden, missing.replace("ghost@", "alice@"));
    }
    for node in ["tune", "open"] {
        expect_items(&mut alice, node, KEPT)?;
        expect_settings(&mut alice, node, &[("pubsub#title", &[""])])?;
    }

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
