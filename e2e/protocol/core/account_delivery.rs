// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::account_delivery::{ask_as, headline, log, wait_for_log};
use crate::support::component::{ComponentClient, NAMESPACE, room};
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

const HEADLINE: &str = "<message xmlns='jabber:client' type='headline' id='from-account' from='alice@localhost' to='bob@localhost/desk'><event xmlns='urn:test:event'/></message>";
const AVAILABLE: &str = "/>";
const UNAVAILABLE: &str = " type='unavailable'/>";
const ERROR: &str = " type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence>";
const FRIEND: &str = "friend@muc.localhost";
const TO_BOB: &str = "from='alice@localhost' to='bob@localhost/desk'";

fn client(suite: &C2sSuite, name: &str, resource: &str) -> TestResult<Client> {
    let mut client = suite.connect(name, PASSWORD, resource)?;
    client.send("<presence/>")?;
    client.receive()?.assert_name("jabber:client", "presence");
    Ok(client)
}

#[test]
fn account_headline_reaches_only_the_addressed_resource() -> TestResult {
    let mut suite = C2sSuite::with_extensions(
        "'test-account-delivery', 'carbons', 'offline', 'blocking', 'roster'",
    )?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;
    let mut copied = suite.connect("bob", PASSWORD, "copied")?;
    copied.send("<iq type='set' id='carbons'><enable xmlns='urn:xmpp:carbons:2'/></iq>")?;
    assert_eq!(copied.receive()?.attribute("type"), Some("result"));
    let mut desk = suite.connect("bob", PASSWORD, "desk")?;

    headline(&mut alice, TO_BOB)?;

    assert_eq!(log(&mut alice, "localhost")?, ["headline Delivered"]);
    desk.expect_xml(HEADLINE)?;
    barrier(&mut desk)?;
    barrier(&mut copied)?;
    barrier(&mut alice)?;
    for client in [&mut alice, &mut copied, &mut desk] {
        client.close()?;
    }
    suite.stop()
}

#[test]
fn account_headline_to_an_unbound_resource_is_gone_and_never_stored() -> TestResult {
    let mut suite =
        C2sSuite::with_extensions("'test-account-delivery', 'offline', 'blocking', 'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;

    headline(&mut alice, TO_BOB)?;
    let mut phone = client(&suite, "bob", "phone")?;
    barrier(&mut phone)?;
    headline(&mut alice, TO_BOB)?;
    barrier(&mut phone)?;
    let mut desk = client(&suite, "bob", "desk")?;
    for client in [&mut desk, &mut phone] {
        client.receive()?.assert_name("jabber:client", "presence");
        barrier(client)?;
    }

    assert_eq!(
        log(&mut alice, "localhost")?,
        ["headline Gone", "headline Gone"]
    );
    barrier(&mut alice)?;
    alice.close()?;
    desk.close()?;
    phone.receive()?.assert_name("jabber:client", "presence");
    phone.close()?;
    suite.stop()
}

#[test]
fn account_headline_is_dropped_silently_when_either_account_blocks_the_other() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'test-account-delivery', 'blocking', 'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;

    change_rule(&mut alice, "block", "bob@localhost")?;
    headline(&mut alice, TO_BOB)?;
    change_rule(&mut alice, "unblock", "bob@localhost")?;
    change_rule(&mut bob, "block", "alice@localhost")?;
    headline(&mut alice, TO_BOB)?;
    barrier(&mut bob)?;
    barrier(&mut alice)?;
    barrier(&mut tablet)?;
    change_rule(&mut bob, "unblock", "alice@localhost")?;
    headline(&mut alice, TO_BOB)?;

    assert_eq!(
        log(&mut alice, "localhost")?,
        [
            "headline Filtered",
            "headline Filtered",
            "headline Delivered"
        ]
    );
    bob.expect_xml(HEADLINE)?;
    for client in [&mut alice, &mut tablet, &mut bob] {
        client.close()?;
    }
    suite.stop()
}

#[test]
fn invalid_account_headlines_fail_without_sending() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'test-account-delivery'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;
    let mut bob = client(&suite, "bob", "desk")?;
    let invalid = [
        "from='alice@localhost' to='bob@localhost/desk' type='chat'",
        "from='alice@localhost/desk' to='bob@localhost/desk'",
        "from='alice@remote.test' to='bob@localhost/desk'",
        "from='localhost' to='bob@localhost/desk'",
        "from='alice@localhost' to='bob@localhost'",
    ];
    for attributes in invalid {
        headline(&mut alice, attributes)?;
    }
    assert_eq!(
        log(&mut alice, "localhost")?,
        ["headline Failed"; 5],
        "{invalid:?}"
    );
    barrier(&mut bob)?;
    barrier(&mut alice)?;
    alice.close()?;
    bob.close()?;
    suite.stop()
}

#[test]
fn component_receives_headlines_and_requests_from_an_account() -> TestResult {
    let mut suite = C2sSuite::with_components_and_setup(
        room::CONFIG,
        "[hosts.localhost]\nextensions=['test-account-delivery','blocking','roster','ping']",
        |_| Ok(()),
    )?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;
    let occupant = "room@muc.localhost/nick";
    let to_occupant = format!("from='alice@localhost' to='{occupant}'");

    headline(&mut alice, &to_occupant)?;
    wait_for_log(&mut alice, "localhost", &["headline Unroutable"])?;

    let mut component = room::connect(&suite)?;
    headline(&mut alice, &to_occupant)?;
    component.expect_xml(&format!("<message xmlns='{NAMESPACE}' type='headline' id='from-account' from='alice@localhost' to='{occupant}'><event xmlns='urn:test:event'/></message>"))?;
    ask_as(&mut alice, "alice@localhost", occupant, 30)?;
    let id = component_request(&mut component, occupant)?;
    component.send(&format!(
        "<iq type='result' from='room@muc.localhost/other' to='alice@localhost' id='{id}'/>"
    ))?;
    component.send(&format!(
        "<iq type='result' from='{occupant}' to='alice@localhost' id='{id}'><pong xmlns='urn:test:pong'/></iq>"
    ))?;
    wait_for_log(
        &mut alice,
        "localhost",
        &[
            "headline Unroutable",
            "headline Delivered",
            "ask Iq(Result) pong",
        ],
    )?;

    change_rule(&mut alice, "block", "room@muc.localhost")?;
    headline(&mut alice, &to_occupant)?;
    ask_as(&mut alice, "alice@localhost", occupant, 30)?;
    wait_for_log(
        &mut alice,
        "localhost",
        &[
            "headline Unroutable",
            "headline Delivered",
            "ask Iq(Result) pong",
            "headline Filtered",
            "ask failed",
        ],
    )?;
    room::ping(&mut component, "nothing-sent")?;
    room::ping_result(&mut component, "nothing-sent")?;
    barrier(&mut alice)?;
    alice.close()?;
    component.close()?;
    suite.stop()
}

fn component_request(component: &mut ComponentClient, to: &str) -> TestResult<String> {
    let request = component.receive()?;
    request.assert_name(NAMESPACE, "iq");
    assert_eq!(request.attribute("from"), Some("alice@localhost"));
    assert_eq!(request.attribute("to"), Some(to));
    let id = request.attribute("id").ok_or("missing request ID")?;
    assert!(id.starts_with("lw-iq-"), "{id}");
    Ok(id.into())
}

fn send_presence_kinds(
    component: &mut ComponentClient,
    alice: &mut Client,
    accepted: bool,
) -> TestResult {
    for (to, kind) in [
        ("alice@localhost", AVAILABLE),
        ("alice@localhost/desk", AVAILABLE),
        ("alice@localhost", UNAVAILABLE),
        ("alice@localhost/desk", ERROR),
    ] {
        component.send(&format!("<presence from='{FRIEND}/phone' to='{to}'{kind}"))?;
        if accepted || (to, kind) != ("alice@localhost", AVAILABLE) {
            let presence = alice.receive()?;
            presence.assert_name("jabber:client", "presence");
            assert_eq!(
                presence.attribute("from"),
                Some("friend@muc.localhost/phone")
            );
            assert_eq!(presence.attribute("to"), Some(to));
        }
    }
    room::ping(component, "settled")?;
    room::ping_result(component, "settled")
}

#[test]
fn component_presence_is_observed_only_from_a_contact_the_account_is_subscribed_to() -> TestResult {
    let mut suite = C2sSuite::with_components_and_setup(
        room::CONFIG,
        "[hosts.localhost]\nextensions=['test-failing-contact-presence','test-contact-presence','test-account-delivery','roster','ping']",
        |_| Ok(()),
    )?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = client(&suite, "alice", "desk")?;
    let mut component = room::connect(&suite)?;
    send_presence_kinds(&mut component, &mut alice, true)?;
    assert!(log(&mut alice, "localhost")?.is_empty());

    alice.send(&format!("<iq type='set' id='add'><query xmlns='jabber:iq:roster'><item jid='{FRIEND}'/></query></iq>"))?;
    assert_eq!(alice.receive()?.attribute("type"), Some("result"));
    send_presence_kinds(&mut component, &mut alice, false)?;
    assert!(log(&mut alice, "localhost")?.is_empty());

    component.send(&format!(
        "<presence type='subscribe' from='{FRIEND}' to='alice@localhost'/>"
    ))?;
    assert_eq!(alice.receive()?.attribute("type"), Some("subscribe"));
    alice.send(&format!("<presence type='subscribed' to='{FRIEND}'/>"))?;
    assert_eq!(component.receive()?.attribute("type"), Some("subscribed"));
    let presence = component.receive()?;
    presence.assert_name(NAMESPACE, "presence");
    assert_eq!(presence.attribute("from"), Some("alice@localhost/desk"));
    send_presence_kinds(&mut component, &mut alice, false)?;
    assert!(log(&mut alice, "localhost")?.is_empty());

    alice.send(&format!("<presence type='subscribe' to='{FRIEND}'/>"))?;
    assert_eq!(component.receive()?.attribute("type"), Some("subscribe"));
    component.send(&format!(
        "<presence type='subscribed' from='{FRIEND}' to='alice@localhost'/>"
    ))?;
    room::ping(&mut component, "subscribed")?;
    room::ping_result(&mut component, "subscribed")?;
    send_presence_kinds(&mut component, &mut alice, true)?;
    let expected = ["Available", "Available", "Unavailable", "Error"]
        .iter()
        .flat_map(|kind| {
            ["test-failing-contact-presence", "test-contact-presence"]
                .map(|observer| format!("{observer} alice@localhost {kind} {FRIEND}/phone"))
        })
        .collect::<Vec<_>>();
    assert_eq!(log(&mut alice, "localhost")?, expected);
    alice.close()?;
    assert_eq!(component.receive()?.attribute("type"), Some("unavailable"));
    component.close()?;
    suite.stop()
}
