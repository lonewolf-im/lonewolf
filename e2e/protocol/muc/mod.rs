// SPDX-License-Identifier: Apache-2.0

mod s2s;

use lonewolf_core::RunError;
use lonewolf_extension::RegistrationError;

use crate::support::component::room::{CONFIG as COMPONENT, ping, through_ping};
use crate::support::component::{ComponentClient, NAMESPACE as COMPONENT_NAMESPACE, write_secret};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";
const DISCO_ITEMS: &str = "http://jabber.org/protocol/disco#items";
const MUC: &str = "http://jabber.org/protocol/muc";
const SERVICE: &str = "conference.localhost";
const ROOM: &str = "room@conference.localhost";
const ALICE: &str = "alice@localhost/desk";
const OTHER_HOST: &str = "[hosts.'other.localhost'.tls]\ncertificate_chain_path='certificate.pem'\nprivate_key_path='private-key.pem'";

fn alice(suite: &C2sSuite) -> TestResult<Client> {
    suite.create_account("alice", PASSWORD)?;
    suite.connect("alice", PASSWORD, "desk")
}

fn expect_error(
    stanza: &Element,
    namespace: &str,
    kind: &str,
    (id, from, to): (&str, &str, &str),
    (condition, error_type): (&str, &str),
) -> TestResult {
    stanza.assert_name(namespace, kind);
    assert_eq!(stanza.attribute("type"), Some("error"), "{stanza:?}");
    assert_eq!(stanza.attribute("id"), Some(id), "{stanza:?}");
    assert_eq!(stanza.attribute("from"), Some(from), "{stanza:?}");
    assert_eq!(stanza.attribute("to"), Some(to), "{stanza:?}");
    let error = stanza.child(namespace, "error")?;
    assert_eq!(error.attribute("type"), Some(error_type), "{stanza:?}");
    error.child(STANZAS, condition)?;
    Ok(())
}

fn service_info(client: &mut Client, id: &str, service: &str, to: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{service}' id='{id}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let reply = client.receive()?;
    assert_service_info(&reply, CLIENT, (id, service, to))
}

fn assert_service_info(
    reply: &Element,
    namespace: &str,
    (id, service, to): (&str, &str, &str),
) -> TestResult {
    reply.assert_name(namespace, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(service), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(to), "{reply:?}");
    let query = reply.child(DISCO_INFO, "query")?;
    let identities = query
        .children
        .iter()
        .filter(|child| child.name == "identity")
        .map(|identity| (identity.attribute("category"), identity.attribute("type")))
        .collect::<Vec<_>>();
    assert_eq!(
        identities,
        [(Some("conference"), Some("text"))],
        "{reply:?}"
    );
    let mut features = query
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var"))
        .collect::<Vec<_>>();
    features.sort_unstable();
    assert_eq!(features, [DISCO_INFO, DISCO_ITEMS, MUC], "{reply:?}");
    Ok(())
}

fn startup_error(started: TestResult<C2sSuite>) -> TestResult<RunError> {
    let error = started
        .err()
        .ok_or("started with a conflicting configuration")?;
    Ok(*error
        .downcast::<RunError>()
        .map_err(|error| format!("missing typed startup failure: {error}"))?)
}

fn assert_invalid_muc_options(error: &RunError, hosts: &[&str]) {
    assert!(
        matches!(
            error,
            RunError::Extensions {
                host,
                source: RegistrationError::InvalidOptions { extension: "muc", .. },
            } if hosts.contains(&host.as_str())
        ),
        "{error:?}"
    );
}

#[test]
fn host_items_list_the_conference_service() -> TestResult {
    for (options, service) in [
        ("", SERVICE),
        (
            "[hosts.localhost.muc]\ndomain='rooms.localhost'",
            "rooms.localhost",
        ),
    ] {
        let suite = C2sSuite::with_hosts(&format!(
            "[hosts.localhost]\nextensions=['disco', 'muc']\n{options}"
        ))?;
        let mut alice = alice(&suite)?;
        alice.send(&format!(
            "<iq type='get' to='localhost' id='host-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='host-items' from='localhost' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'><item jid='{service}'/></query></iq>"))?;
        service_info(&mut alice, "service-info", service, ALICE)?;
        alice.close()?;
    }
    Ok(())
}

#[test]
fn service_info_reports_conference_text() -> TestResult {
    let suite = C2sSuite::with_extensions("'muc'")?;
    let mut alice = alice(&suite)?;
    service_info(&mut alice, "lx09df27", SERVICE, ALICE)?;
    alice.close()
}

#[test]
fn service_items_list_no_rooms() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<iq type='get' to='{SERVICE}' id='service-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='service-items' from='{SERVICE}' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"))?;
    alice.close()
}

#[test]
fn disabled_muc_has_no_discovery_entry_and_no_route() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<iq type='get' to='localhost' id='host-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='host-items' from='localhost' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"))?;
    for target in [SERVICE, ROOM] {
        alice.send(&format!(
            "<iq type='get' to='{target}' id='unrouted'><query xmlns='{DISCO_INFO}'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='unrouted' from='{target}'><query xmlns='{DISCO_INFO}'/><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></iq>"))?;
    }
    alice.close()
}

#[test]
fn room_and_occupant_requests_get_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for (kind, target, payload) in [
        ("get", ROOM, format!("<query xmlns='{DISCO_INFO}'/>")),
        ("get", ROOM, format!("<query xmlns='{DISCO_ITEMS}'/>")),
        ("get", ROOM, format!("<query xmlns='{MUC}#owner'/>")),
        (
            "set",
            ROOM,
            format!("<query xmlns='{MUC}#owner'><x xmlns='jabber:x:data' type='submit'/></query>"),
        ),
        (
            "get",
            "room@conference.localhost/thirdwitch",
            format!("<query xmlns='{DISCO_INFO}'/>"),
        ),
        (
            "get",
            "conference.localhost/thirdwitch",
            format!("<query xmlns='{DISCO_INFO}'/>"),
        ),
    ] {
        alice.send(&format!(
            "<iq type='{kind}' to='{target}' id='absent'>{payload}</iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("absent", target, ALICE),
            ("item-not-found", "cancel"),
        )?;
    }
    alice.close()
}

#[test]
fn other_service_requests_get_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for (kind, payload) in [
        ("get", "<ping xmlns='urn:xmpp:ping'/>".to_owned()),
        ("get", "<query xmlns='jabber:iq:version'/>".to_owned()),
        ("set", format!("<query xmlns='{DISCO_INFO}'/>")),
        ("set", format!("<query xmlns='{DISCO_ITEMS}'/>")),
    ] {
        alice.send(&format!(
            "<iq type='{kind}' to='{SERVICE}' id='unsupported'>{payload}</iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("unsupported", SERVICE, ALICE),
            ("service-unavailable", "cancel"),
        )?;
    }
    alice.close()
}

#[test]
fn groupchat_to_an_absent_room_gets_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='hysktf'><body>Harpier cries: 'tis time, 'tis time.</body></message>"
    ))?;
    expect_error(
        &alice.receive()?,
        CLIENT,
        "message",
        ("hysktf", ROOM, ALICE),
        ("item-not-found", "cancel"),
    )?;
    alice.close()
}

#[test]
fn presence_and_non_requests_to_the_service_are_ignored() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<presence to='{SERVICE}' id='service-available'/>"
    ))?;
    alice.send(&format!(
        "<presence type='unavailable' to='{SERVICE}' id='service-unavailable'/>"
    ))?;
    alice.send(&format!(
        "<presence type='unavailable' to='{ROOM}/thirdwitch' id='absent-leave'/>"
    ))?;
    alice.send(&format!(
        "<iq type='result' to='{ROOM}' id='stray-result'/>"
    ))?;
    alice.send(&format!("<iq type='error' to='{SERVICE}' id='stray-error'><error type='cancel'><item-not-found xmlns='{STANZAS}'/></error></iq>"))?;
    alice.send(&format!("<message type='error' to='{ROOM}' id='stray-message'><error type='cancel'><item-not-found xmlns='{STANZAS}'/></error></message>"))?;
    service_info(&mut alice, "after-ignored", SERVICE, ALICE)?;
    alice.close()
}

#[test]
fn component_senders_get_service_unavailable_and_their_presence_is_ignored() -> TestResult {
    let mut suite = C2sSuite::with_components(&format!(
        "{COMPONENT}\n[hosts.localhost]\nextensions=['disco', 'ping', 'muc']"
    ))?;
    let mut component =
        ComponentClient::authenticated(&suite, "muc.localhost", "component-test-secret-0001")?;
    let sender = "hag66@muc.localhost/pda";
    component.send(&format!(
        "<presence from='{sender}' to='{ROOM}/thirdwitch' id='join'><x xmlns='{MUC}'/></presence>"
    ))?;
    component.send(&format!(
        "<presence type='unavailable' from='{sender}' to='{ROOM}/thirdwitch' id='leave'/>"
    ))?;
    component.send(&format!(
        "<iq type='get' from='{sender}' to='{ROOM}' id='room-info'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    expect_error(
        &component.receive()?,
        COMPONENT_NAMESPACE,
        "iq",
        ("room-info", ROOM, sender),
        ("service-unavailable", "cancel"),
    )?;
    component.send(&format!(
        "<message type='groupchat' from='{sender}' to='{ROOM}' id='room-message'><body>Harpier cries: 'tis time, 'tis time.</body></message>"
    ))?;
    expect_error(
        &component.receive()?,
        COMPONENT_NAMESPACE,
        "message",
        ("room-message", ROOM, sender),
        ("service-unavailable", "cancel"),
    )?;
    ping(&mut component, "after-component")?;
    assert!(through_ping(&mut component, "after-component")?.is_empty());
    component.close()?;
    suite.stop()
}

#[test]
fn invalid_muc_options_prevent_startup() -> TestResult {
    for options in [
        "rooms=1",
        "max_rooms=0",
        "max_occupants_per_room=0",
        "max_rooms=-1",
        "domain='Conference.localhost'",
        "domain='conference..localhost'",
        "domain='localhost'",
    ] {
        let error = startup_error(C2sSuite::with_hosts(&format!(
            "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\n{options}"
        )))?;
        assert_invalid_muc_options(&error, &["localhost"]);
    }
    Ok(())
}

#[test]
fn conference_domain_collisions_prevent_startup() -> TestResult {
    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\ndomain='other.localhost'\n[hosts.'other.localhost']\nextensions=['disco']\n{OTHER_HOST}"
    )))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == "other.localhost"),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\ndomain='echo.other.localhost'\n[hosts.'other.localhost']\nextensions=['test-service']\n{OTHER_HOST}"
    )))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == "echo.other.localhost"),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_components_and_setup(
        "[components.domains.'conference.localhost']\nsecret_file='component-secret'",
        "[hosts.localhost]\nextensions=['muc']",
        write_secret,
    ))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == SERVICE),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.'other.localhost']\nextensions=['muc']\n[hosts.'other.localhost'.muc]\ndomain='conference.localhost'\n{OTHER_HOST}"
    )))?;
    assert_invalid_muc_options(&error, &["localhost", "other.localhost"]);

    let error = startup_error(C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['muc']\n[s2s.routes]\n'conference.localhost'=['127.0.0.1:5269']",
    ))?;
    assert!(
        matches!(error, RunError::ServiceRoute { ref domain } if domain == SERVICE),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn service_discovery_with_a_node_gets_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for namespace in [DISCO_INFO, DISCO_ITEMS] {
        alice.send(&format!(
            "<iq type='get' to='{SERVICE}' id='node'><query xmlns='{namespace}' node='x'/></iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("node", SERVICE, ALICE),
            ("item-not-found", "cancel"),
        )?;
    }
    alice.close()
}
