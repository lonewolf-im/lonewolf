// SPDX-License-Identifier: Apache-2.0

use lonewolf_core::RunError;
use lonewolf_extension::RegistrationError;

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, TestResult};

use super::fixtures::{TUNE, publishing, request, suite, user};

const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";

fn info(client: &mut Client, target: &str) -> TestResult<Element> {
    client.send(&format!(
        "<iq type='get' id='info' to='{target}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let mut reply = client.receive()?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    reply.children.pop().ok_or_else(|| "missing query".into())
}

#[test]
fn accounts_and_the_server_advertise_personal_eventing() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let features: String = [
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
    .map(|feature| format!("<feature var='http://jabber.org/protocol/pubsub#{feature}'/>"))
    .concat();
    info(&mut alice, "alice@localhost")?.assert_xml(&format!(
        "<query xmlns='{DISCO_INFO}'><identity category='account' type='registered'/><identity category='pubsub' type='pep'/><feature var='{DISCO_INFO}'/><feature var='http://jabber.org/protocol/disco#items'/>{features}</query>"
    ))?;
    info(&mut alice, "localhost")?.assert_xml(&format!(
        "<query xmlns='{DISCO_INFO}'><identity category='pubsub' type='pep'/><identity category='server' type='im'/><feature var='{DISCO_INFO}'/><feature var='http://jabber.org/protocol/disco#items'/><feature var='http://jabber.org/protocol/pubsub#publish-options'/><feature var='jabber:iq:roster'/></query>"
    ))?;
    alice.close()
}

#[test]
fn a_host_without_the_extension_has_no_personal_eventing() -> TestResult {
    let suite = C2sSuite::start()?;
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
