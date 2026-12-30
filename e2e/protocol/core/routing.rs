// SPDX-License-Identifier: Apache-2.0

use crate::support::{ALTERNATE_PASSWORD, OTHER_PASSWORD, PASSWORD};

use crate::support::{C2sSuite, Client, TestResult, barrier};

#[test]
fn ipv6_zone_destinations_return_recoverable_jid_malformed_errors() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;

    for destination in ["bob@[fe80::1%eth0]", "bob@[fe80::1%25eth0]/phone"] {
        for (kind, attributes, payload) in [
            ("message", "type='chat'", "<body>Hello</body>"),
            ("presence", "", ""),
            ("iq", "type='get'", "<query xmlns='test:query'/>"),
        ] {
            alice.send(&format!(
                "<{kind} {attributes} to='{destination}' id='scoped'>{payload}</{kind}>"
            ))?;
            alice.expect_xml(&format!("<{kind} xmlns='jabber:client' from='localhost' type='error' id='scoped' to='alice@localhost/desktop'><error type='modify'><jid-malformed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>An address is invalid. Use a valid XMPP address.</text></error></{kind}>"))?;
            alice.send("<message to='alice@localhost/desktop' type='chat' id='sentinel'/>")?;
            alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost/desktop' type='chat' id='sentinel'/>")?;
        }
    }
    alice.close()
}

#[test]
fn full_jid_normal_and_chat_reach_unavailable_and_negative_priority_resources() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", OTHER_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;

    for priority in [None, Some(-1)] {
        if let Some(priority) = priority {
            bob.send(&format!(
                "<presence><priority>{priority}</priority></presence>"
            ))?;
            bob.expect_xml(&format!("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>{priority}</priority><x xmlns='vcard-temp:x:update'><photo/></x></presence>"))?;
        }
        for kind in ["normal", "chat"] {
            alice.send(&format!("<message to='bob@localhost/phone' type='{kind}' id='hello'><body>Hello</body></message>"))?;
            bob.expect_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desktop' to='bob@localhost/phone' type='{kind}' id='hello'><body>Hello</body></message>"))?;
        }
    }
    alice.close()?;
    bob.close()
}

#[test]
fn bare_chat_reaches_the_highest_priority_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>5</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    desktop.send(r#"<message to='alice@localhost' type='chat' id='hello'/>"#)?;
    phone.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='hello' type='chat'/>"#)?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn bare_normal_reaches_the_highest_priority_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>5</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    desktop.send(r#"<message to='alice@localhost' type='normal' id='hello'/>"#)?;
    phone.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='hello' type='normal'/>"#)?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn unavailable_resource_stops_receiving_bare_messages() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>5</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    phone.send(r#"<presence type='unavailable'/>"#)?;
    desktop.expect_xml(r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>"#)?;
    phone.expect_xml(r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>"#)?;

    desktop.send(r#"<message to='alice@localhost' type='normal' id='hello'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='hello' type='normal'/>"#)?;
    phone.close()?;
    desktop.close()
}

#[test]
fn full_jid_delivery_ignores_unavailable_presence() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    alice.send(r#"<presence type='unavailable'/>"#)?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost' type='unavailable'/>"#)?;

    alice.send(r#"<message to='alice@localhost/desk' type='chat' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='hello' type='chat'/>"#)?;
    alice.close()
}

#[test]
fn negative_priority_excludes_a_resource_from_bare_delivery() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence>
        <priority>-1</priority>
     </presence>"#,
    )?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'>
        <priority>-1</priority>
     </presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost' type='chat' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='hello' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn full_jid_delivery_ignores_negative_priority() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence>
        <priority>-1</priority>
     </presence>"#,
    )?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'>
        <priority>-1</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost/desk' type='chat' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='hello' type='chat'/>"#)?;
    alice.close()
}

#[test]
fn equal_priorities_route_chat_to_the_oldest_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>0</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>0</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>0</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    desktop.send(r#"<message to='alice@localhost' type='chat' id='hello'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='hello' type='chat'/>"#)?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn headline_reaches_every_available_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>0</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>0</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>0</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    desktop.send(r#"<message to='alice@localhost' type='headline' id='news'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='news' type='headline'/>"#)?;
    phone.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='news' type='headline'/>"#)?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn headline_skips_a_negative_priority_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>-1</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>-1</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>-1</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    desktop.send(r#"<message to='alice@localhost' type='headline' id='news'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='news' type='headline'/>"#)?;
    desktop.send(r#"<message to='alice@localhost/phone' type='normal' id='sentinel'/>"#)?;
    phone.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost/phone' id='sentinel' type='normal'/>"#)?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn missing_full_jid_chat_falls_back_without_changing_the_destination() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost/missing' type='chat' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/missing' id='hello' type='chat'/>"#)?;
    alice.close()
}

#[test]
fn missing_full_jid_normal_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost/missing' type='normal' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='hello' from='alice@localhost/missing' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn missing_full_jid_headline_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost/missing' type='headline' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='hello' from='alice@localhost/missing' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn missing_full_jid_groupchat_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost/missing' type='groupchat' id='hello'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='hello' from='alice@localhost/missing' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn unavailable_account_returns_service_unavailable_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='alice@localhost' from='mallory@localhost' type='chat' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='alice@localhost' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn offline_account_returns_service_unavailable_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("offline", OTHER_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='offline@localhost' from='mallory@localhost' type='normal' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='offline@localhost' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn unknown_account_returns_service_unavailable_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='missing@localhost' from='mallory@localhost' type='chat' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='missing@localhost' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn missing_full_jid_without_fallback_returns_service_unavailable_with_the_original_payload()
-> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='alice@localhost/missing' from='mallory@localhost' type='chat' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='alice@localhost/missing' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn remote_messages_return_remote_server_not_found_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    for target in [
        "alice@remote.example",
        "alice@remote.example/phone",
        "remote.example",
        "remote.example/phone",
    ] {
        for kind in ["normal", "chat", "headline", "groupchat"] {
            alice.send(&format!("<message to='{target}' from='mallory@localhost/spy' type='{kind}' id='failed'><body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra></message>"))?;
            alice.expect_xml(&format!("<message xmlns='jabber:client' type='error' id='failed' from='{target}' to='alice@localhost/desk'><body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></message>"))?;
        }
    }
    alice.close()
}

#[test]
fn remote_error_stanzas_and_iq_results_are_silent_in_a_mixed_sequence() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    for target in [
        "bob@remote.example",
        "bob@remote.example/phone",
        "remote.example",
        "remote.example/phone",
    ] {
        alice.send(&format!("<message type='error' to='{target}' id='silent'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message><presence type='error' to='{target}' id='silent'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></presence><iq type='result' to='{target}' id='silent'/><iq type='error' to='{target}' id='silent'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq><message type='chat' to='{target}' id='message'/><iq type='get' to='{target}' id='iq'><query xmlns='urn:test'/></iq><presence to='{target}' id='presence'/>"))?;
        for (kind, id, payload) in [
            ("message", "message", ""),
            ("iq", "iq", "<query xmlns='urn:test'/>"),
            (
                "presence",
                "presence",
                "<x xmlns='vcard-temp:x:update'><photo/></x>",
            ),
        ] {
            alice.expect_xml(&format!("<{kind} xmlns='jabber:client' type='error' from='{target}' id='{id}' to='alice@localhost/desk'>{payload}<error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></{kind}>"))?;
        }
    }
    alice.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel'/>")?;
    alice.close()
}

#[test]
fn remote_bare_groupchat_keeps_policy_rejections() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-policy'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<message type='groupchat' to='blocked@remote.example' id='blocked'><body>Keep</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' type='error' id='blocked' from='blocked@remote.example' to='alice@localhost/desk'><body>Keep</body><error type='modify'><not-acceptable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>A request value exceeds an allowed limit or has an unsupported format.</text><blocked xmlns='urn:lonewolf:test:policy'/></error></message>")?;
    alice.close()
}

#[test]
fn server_domain_returns_service_unavailable_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='localhost' from='mallory@localhost' type='chat' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='localhost' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn bare_groupchat_returns_service_unavailable_with_the_original_payload() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<message to='alice@localhost' from='mallory@localhost' type='groupchat' id='failed'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra>
     </message>"#,
    )?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='failed' from='alice@localhost' to='alice@localhost/desk'>
        <body>Keep &amp; escape</body><extra xmlns='urn:test:payload'>value</extra><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn bare_error_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='alice@localhost' type='error' id='silent'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn unknown_account_error_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='missing@localhost' type='error' id='silent'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn missing_full_jid_error_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='alice@localhost/missing' type='error' id='silent'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn remote_error_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='alice@remote.example' type='error' id='silent'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn unavailable_account_headline_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='alice@localhost' type='headline' id='silent'/>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn unknown_account_headline_is_silently_dropped() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message to='missing@localhost' type='headline' id='silent'/>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='normal' id='sentinel'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel' type='normal'/>"#)?;
    alice.close()
}

#[test]
fn bare_error_is_dropped_but_full_jid_error_is_delivered() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message to='alice@localhost' type='error' id='bare-error'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.send(r#"<message to='alice@localhost/desk' type='error' id='full-error'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='full-error' type='error'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn message_without_destination_routes_to_own_bare_jid() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence/>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    alice.send(r#"<message id='self' xml:lang='es'><body>Hola &amp; adiós</body><x xmlns='urn:test:outer'><value xmlns='urn:test:inner'>✓</value></x></message>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost' id='self' xml:lang='es'>
        <body>Hola &amp; adiós</body>
        <x xmlns='urn:test:outer'><value xmlns='urn:test:inner'>✓</value></x>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_sender_is_replaced_with_the_authenticated_full_jid() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence from='mallory@localhost/spy'><priority>7</priority></presence>"#)?;
    alice.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'>
        <priority>7</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    alice.close()
}

#[test]
fn presence_priority_above_maximum_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority>128</priority>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority>128</priority><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_priority_below_minimum_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority>-129</priority>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority>-129</priority><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_priority_nonnumeric_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority>many</priority>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority>many</priority><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_priority_empty_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority/>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority/><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_priority_with_attributes_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority extra='1'>1</priority>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority extra='1'>1</priority><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn presence_priority_duplicate_does_not_make_the_resource_available() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<presence id='priority'>
        <priority>1</priority><priority>2</priority>
     </presence>"#,
    )?;
    alice.expect_xml(r#"<presence xmlns='jabber:client' type='error' id='priority' from='alice@localhost' to='alice@localhost/desk'>
        <priority>1</priority><priority>2</priority><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn directed_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence to='alice@localhost'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn subscribe_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='subscribe'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn subscribed_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='subscribed'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn unsubscribe_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='unsubscribe'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn unsubscribed_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='unsubscribed'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn probe_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='probe'/>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn error_presence_does_not_change_local_availability() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<presence type='error'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </presence>"#)?;
    alice.send(r#"<message to='alice@localhost' type='chat' id='unavailable'/>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' type='error' id='unavailable' from='alice@localhost' to='alice@localhost/desk'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </message>"#)?;
    alice.close()
}

#[test]
fn stream_close_broadcasts_unavailable_and_releases_the_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>5</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    phone.close()?;
    drop(phone);
    desktop.expect_xml(r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>"#)?;

    desktop.send(r#"<message to='alice@localhost' type='chat' id='remaining'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='remaining' type='chat'/>"#)?;
    let mut rebound = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;
    rebound.close()?;
    desktop.close()
}

#[test]
fn tcp_disconnect_broadcasts_unavailable_and_releases_the_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut desktop = suite.connect("alice", ALTERNATE_PASSWORD, "desktop")?;
    let mut phone = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;

    desktop.send(r#"<presence/>"#)?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.send(
        r#"<presence>
        <priority>5</priority>
     </presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    phone.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;
    desktop.expect_xml(
        r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost'>
        <priority>5</priority>
     <x xmlns='vcard-temp:x:update'><photo/></x></presence>"#,
    )?;

    drop(phone);
    desktop.expect_xml(r#"<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>"#)?;

    desktop.send(r#"<message to='alice@localhost' type='chat' id='remaining'/>"#)?;
    desktop.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desktop' to='alice@localhost' id='remaining' type='chat'/>"#)?;
    let mut rebound = suite.connect("alice", ALTERNATE_PASSWORD, "phone")?;
    rebound.close()?;
    desktop.close()
}

#[test]
fn unsupported_unaddressed_iq_get_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='get' id='unsupported'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_server_iq_get_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='get' id='unsupported' to='localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_remote_server_iq_get_returns_remote_server_not_found() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='get' id='unsupported' to='remote.example'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='remote.example'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_bare_jid_iq_get_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='get' id='unsupported' to='alice@localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='alice@localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn full_jid_iq_get_reaches_its_sender_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='get' id='unsupported' to='alice@localhost/desk'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='get' id='unsupported' from='alice@localhost/desk' to='alice@localhost/desk'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_unaddressed_iq_set_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='set' id='unsupported'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_server_iq_set_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='set' id='unsupported' to='localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_remote_server_iq_set_returns_remote_server_not_found() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='set' id='unsupported' to='remote.example'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='remote.example'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsupported_bare_jid_iq_set_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='set' id='unsupported' to='alice@localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unsupported' from='alice@localhost'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn full_jid_iq_set_reaches_its_sender_resource() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(
        r#"<iq from='mallory@localhost/spy' type='set' id='unsupported' to='alice@localhost/desk'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#,
    )?;
    alice.expect_xml(r#"<iq xmlns='jabber:client' type='set' id='unsupported' from='alice@localhost/desk' to='alice@localhost/desk'>
        <query xmlns='urn:test:outer'><child xmlns='urn:test:inner'/></query>
     </iq>"#)?;
    alice.close()
}

#[test]
fn unsolicited_iq_result_is_ignored() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<iq type='result' id='orphan'/>"#)?;
    alice.close()
}

#[test]
fn unsolicited_iq_error_is_ignored() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<iq type='error' id='orphan'>
        <error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>
     </iq>"#)?;
    alice.close()
}

#[test]
fn pipelined_self_messages_drain_the_outbound_mailbox_in_order() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut client = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut batch = String::new();
    for index in 0..64 {
        use std::fmt::Write;
        write!(
            batch,
            "<message to='alice@localhost/desk' type='chat' id='{index}'/>"
        )?;
    }
    client.send(&batch)?;
    for index in 0..64 {
        client.expect_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' type='chat' id='{index}'/>"))?;
    }
    client.close()
}

#[test]
fn message_sender_is_replaced_with_the_authenticated_full_jid() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;

    alice.send(r#"<message from='mallory@localhost/spy' to='alice@localhost/desk' type='chat' id='spoof'><body>Hello</body></message>"#)?;
    alice.expect_xml(r#"<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='spoof' type='chat'>
        <body>Hello</body>
     </message>"#)?;
    alice.close()
}

#[test]
fn unknown_message_type_uses_normal_routing_and_preserves_the_original_xml() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", OTHER_PASSWORD)?;
    let mut alice = suite.unauthenticated_client()?;
    alice.authenticate("alice", ALTERNATE_PASSWORD)?;
    let mut alice = alice.restart();
    alice.open_with(&crate::support::OPEN.replace('>', " xml:lang='es'>"))?;
    alice.features()?;
    alice.bind(Some("sender"))?;
    let mut desktop = suite.connect("bob", OTHER_PASSWORD, "desktop")?;
    let mut phone = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    desktop.send("<presence/>")?;
    desktop.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desktop' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    phone.send("<presence><priority>5</priority></presence>")?;
    phone.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desktop' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    phone.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>5</priority><x xmlns='vcard-temp:x:update'><photo/></x></presence>")?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>5</priority><x xmlns='vcard-temp:x:update'><photo/></x></presence>")?;

    alice.send("<message to='bob@localhost' from='mallory@localhost' type='future-type' id='bare' custom='kept'><body>Hello</body><extra xmlns='urn:test:payload'>value</extra></message>")?;
    phone.expect_xml("<message xmlns='jabber:client' from='alice@localhost/sender' to='bob@localhost' type='future-type' id='bare' custom='kept' xml:lang='es'><body>Hello</body><extra xmlns='urn:test:payload'>value</extra></message>")?;
    alice.send("<message to='bob@localhost/desktop' type='future-type' id='full'><body>Exact</body></message>")?;
    desktop.expect_xml("<message xmlns='jabber:client' from='alice@localhost/sender' to='bob@localhost/desktop' type='future-type' id='full' xml:lang='es'><body>Exact</body></message>")?;
    alice.send("<message to='bob@localhost/desktop' id='absent' xml:lang=''/>")?;
    desktop.expect_xml("<message xmlns='jabber:client' from='alice@localhost/sender' to='bob@localhost/desktop' id='absent' xml:lang=''/>")?;
    alice.close()?;
    phone.close()?;
    desktop.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    desktop.close()
}

#[test]
fn directed_full_jid_iq_exchanges_preserve_envelopes_and_sender_order() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-iq'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send("<presence to='alice@localhost/desk'/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost/desk'/>",
    )?;

    alice.send("<iq type='get' from='mallory@localhost/spy' to='bob@localhost/phone' id='get' xml:lang='es'><query xmlns='urn:lonewolf:test:iq'><value>kept</value></query></iq>")?;
    alice.send("<iq type='set' to='bob@localhost/phone' id='set' xml:lang='fr'><query xmlns='urn:lonewolf:test:iq'><value>changed</value></query></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' type='get' from='alice@localhost/desk' to='bob@localhost/phone' id='get' xml:lang='es'><query xmlns='urn:lonewolf:test:iq'><value>kept</value></query></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' type='set' from='alice@localhost/desk' to='bob@localhost/phone' id='set' xml:lang='fr'><query xmlns='urn:lonewolf:test:iq'><value>changed</value></query></iq>")?;
    bob.send("<iq type='result' from='mallory@localhost/spy' to='alice@localhost/desk' id='get' xml:lang='es'><query xmlns='urn:lonewolf:test:iq'><value>answer</value></query></iq>")?;
    bob.send("<iq type='error' to='alice@localhost/desk' id='set' xml:lang='fr'><query xmlns='urn:lonewolf:test:iq'><value>changed</value></query><error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' from='bob@localhost/phone' to='alice@localhost/desk' id='get' xml:lang='es'><query xmlns='urn:lonewolf:test:iq'><value>answer</value></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' from='bob@localhost/phone' to='alice@localhost/desk' id='set' xml:lang='fr'><query xmlns='urn:lonewolf:test:iq'><value>changed</value></query><error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>")?;
    bob.send("<presence to='alice@localhost/desk' type='unavailable'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unavailable' from='bob@localhost/phone' to='alice@localhost/desk'/>")?;
    alice.send(
        "<iq type='get' to='bob@localhost/phone' id='revoked'><query xmlns='urn:test:iq'/></iq>",
    )?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' from='bob@localhost/phone' to='alice@localhost/desk' id='revoked'><query xmlns='urn:test:iq'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>")?;
    alice.close()?;
    bob.close()
}

#[test]
fn missing_and_unauthorized_full_jid_iq_requests_have_the_same_error() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    for target in [
        "bob@localhost/phone",
        "bob@localhost/missing",
        "nobody@localhost/phone",
    ] {
        alice.send(&format!(
            "<iq type='get' to='{target}' id='denied'><query xmlns='urn:test:iq'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' from='{target}' to='alice@localhost/desk' id='denied'><query xmlns='urn:test:iq'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>"))?;
    }
    alice.close()?;
    bob.close()
}

#[test]
fn full_jid_iq_responses_ignore_presence_and_do_not_generate_error_loops() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-iq'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    for priority in ["", "<priority>-1</priority>"] {
        if !priority.is_empty() {
            bob.send(&format!("<presence>{priority}</presence>"))?;
            bob.expect_xml(&format!("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'>{priority}</presence>"))?;
        }
        alice.send("<iq type='result' to='bob@localhost/phone' id='answer'><query xmlns='urn:test:iq'/></iq>")?;
        alice.send("<iq type='error' to='bob@localhost/phone' id='failure'><error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>")?;
        bob.expect_xml("<iq xmlns='jabber:client' type='result' from='alice@localhost/desk' to='bob@localhost/phone' id='answer'><query xmlns='urn:test:iq'/></iq>")?;
        bob.expect_xml("<iq xmlns='jabber:client' type='error' from='alice@localhost/desk' to='bob@localhost/phone' id='failure'><error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>")?;
    }
    for target in [
        "bob@localhost/missing",
        "bob@remote.example/phone",
        "localhost",
        "bob@localhost",
    ] {
        alice.send(&format!("<iq type='result' to='{target}' id='discard'/><iq type='error' to='{target}' id='discard'><error type='cancel'><not-allowed xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>"))?;
    }
    alice.send("<iq type='get' id='sentinel'><query xmlns='urn:lonewolf:test:iq'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='sentinel' to='alice@localhost/desk'><query xmlns='urn:lonewolf:test:iq' sender='alice@localhost/desk' target='alice@localhost'/></iq>")?;
    alice.close()?;
    bob.close()
}

#[test]
fn routed_stanzas_preserve_stream_qnames_after_authentication() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", ALTERNATE_PASSWORD)?;
    let mut bob = suite.connect("bob", ALTERNATE_PASSWORD, "phone")?;
    for prefix in ["s", "stream", "ns0"] {
        let mut alice = suite.unauthenticated_client()?;
        alice.authenticate("alice", ALTERNATE_PASSWORD)?;
        let mut alice = alice.restart();
        alice.open_with(&format!("<{prefix}:stream xmlns:{prefix}='http://etherx.jabber.org/streams' xmlns='jabber:client' xmlns:xml='http://www.w3.org/XML/1998/namespace' to='localhost' version='1.0'>"))?;
        alice.features()?;
        assert_eq!(alice.bind(Some("desk"))?, "alice@localhost/desk");
        let value = format!("{prefix}:stream");
        alice.send(&format!("<message to='bob@localhost/phone' id='stream-qname' xmlns:a='urn:types'><x xmlns='urn:example:qname' kind='{value}'>{value}</x><payload xmlns='urn:x' type='a:Example'/></message>"))?;
        let delivered = bob.receive()?;
        delivered.assert_name("jabber:client", "message");
        assert_eq!(delivered.attribute("from"), Some("alice@localhost/desk"));
        assert_eq!(delivered.attribute("to"), Some("bob@localhost/phone"));
        assert_eq!(delivered.attribute("id"), Some("stream-qname"));
        assert_eq!(delivered.attribute("xmlns:xml"), None);
        let payload = delivered.child("urn:x", "payload")?;
        assert_eq!(
            payload.resolve_qname(payload.attribute("type").ok_or("type")?)?,
            ("urn:types", "Example")
        );
        let opaque = delivered.child("urn:example:qname", "x")?;
        assert_eq!(opaque.attribute("kind"), Some(value.as_str()));
        assert_eq!(opaque.text, value);
        for qname in [opaque.attribute("kind").ok_or("kind")?, &opaque.text] {
            assert_eq!(
                opaque.resolve_qname(qname)?,
                (crate::support::xml::STREAM_NAMESPACE, "stream")
            );
        }
        alice.send(&format!("<iq type='get' to='localhost' id='stream-qname-error'><x xmlns='urn:example:qname' kind='{value}'>{value}</x></iq>"))?;
        let error = alice.receive()?;
        error.assert_name("jabber:client", "iq");
        assert_eq!(error.attribute("type"), Some("error"));
        assert_eq!(error.attribute("id"), Some("stream-qname-error"));
        assert_eq!(error.attribute("from"), Some("localhost"));
        error
            .child("jabber:client", "error")?
            .child("urn:ietf:params:xml:ns:xmpp-stanzas", "service-unavailable")?;
        let opaque = error.child("urn:example:qname", "x")?;
        assert_eq!(opaque.attribute("kind"), Some(value.as_str()));
        assert_eq!(opaque.text, value);
        for qname in [opaque.attribute("kind").ok_or("kind")?, &opaque.text] {
            assert_eq!(
                opaque.resolve_qname(qname)?,
                (crate::support::xml::STREAM_NAMESPACE, "stream")
            );
        }
        alice.close_with_footer(&format!("</{prefix}:stream>"))?;
    }
    bob.close()
}

#[test]
fn opaque_extension_qnames_retain_namespace_context_after_authenticated_routing() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='alice@localhost/desk' id='namespace-qname' xmlns:a='urn:ancestor'><payload xmlns='urn:example:payload' xmlns:t='urn:example:types' xmlns:xsi='http://www.w3.org/2001/XMLSchema-instance' xsi:type='t:Example'><inherited xsi:type='a:Example'/><nested xmlns:a='urn:nested' xsi:type='a:Example'/><collision xmlns:ns0='urn:reserved' xsi:type='ns0:Example'/><textual>t:Example</textual><p:prefixed xmlns:p='urn:element' xmlns='urn:default' xsi:type='Example'/></payload></message>")?;
    let delivered = alice.receive()?;
    delivered.assert_name("jabber:client", "message");
    assert_eq!(
        delivered.resolve_qname("stream:stream")?,
        (crate::support::xml::STREAM_NAMESPACE, "stream")
    );
    assert_eq!(delivered.attribute("from"), Some("alice@localhost/desk"));
    assert_eq!(delivered.attribute("to"), Some("alice@localhost/desk"));
    assert_eq!(delivered.attribute("id"), Some("namespace-qname"));
    let payload = delivered.child("urn:example:payload", "payload")?;
    let xsi = "http://www.w3.org/2001/XMLSchema-instance";
    for (element, expected) in [
        (payload, "urn:example:types"),
        (
            payload.child("urn:example:payload", "inherited")?,
            "urn:ancestor",
        ),
        (
            payload.child("urn:example:payload", "nested")?,
            "urn:nested",
        ),
        (
            payload.child("urn:example:payload", "collision")?,
            "urn:reserved",
        ),
        (payload.child("urn:element", "prefixed")?, "urn:default"),
    ] {
        let value = element
            .attribute_in("type", xsi)?
            .ok_or("missing xsi:type")?;
        assert_eq!(element.resolve_qname(value)?, (expected, "Example"));
    }
    let textual = payload.child("urn:example:payload", "textual")?;
    assert_eq!(
        textual.resolve_qname(&textual.text)?,
        ("urn:example:types", "Example")
    );
    alice.close()
}

#[test]
fn forwarded_error_conditions_and_peer_text_are_not_replaced_or_supplemented() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", ALTERNATE_PASSWORD, "phone")?;
    for (kind, payload) in [
        ("message", "<body>original</body>"),
        ("iq", "<query xmlns='urn:test'/>"),
    ] {
        for detail in [
            "",
            "<text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='fr'>Texte du correspondant &amp; détail.</text><extra xmlns='urn:test:peer-error'/>",
        ] {
            let error = format!(
                "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/>{detail}</error>"
            );
            alice.send(&format!("<{kind} type='error' id='peer-error' to='bob@localhost/phone' xml:lang='es'>{payload}{error}</{kind}>"))?;
            bob.expect_xml(&format!("<{kind} xmlns='jabber:client' type='error' id='peer-error' from='alice@localhost/desk' to='bob@localhost/phone' xml:lang='es'>{payload}{error}</{kind}>"))?;
        }
    }
    alice.close()?;
    bob.close()
}

const UNAVAILABLE: &str = "<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error>";

fn alice_and_available_bob(priority: i8) -> TestResult<(C2sSuite, Client, Client)> {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    bob.send(&format!(
        "<presence><priority>{priority}</priority></presence>"
    ))?;
    bob.expect_xml(&format!("<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost'><priority>{priority}</priority><x xmlns='vcard-temp:x:update'><photo/></x></presence>"))?;
    Ok((suite, alice, bob))
}

#[test]
fn pipelined_bare_and_full_jid_messages_keep_their_order() -> TestResult {
    let (_suite, mut alice, mut bob) = alice_and_available_bob(0)?;
    let targets = [
        ("1", "bob@localhost"),
        ("2", "bob@localhost/desk"),
        ("3", "bob@localhost"),
    ];
    let mut batch = String::new();
    for (id, to) in targets {
        use std::fmt::Write;
        write!(batch, "<message to='{to}' type='chat' id='{id}'/>")?;
    }
    alice.send(&batch)?;
    for (id, to) in targets {
        bob.expect_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='{to}' type='chat' id='{id}'/>"))?;
    }
    alice.close()?;
    bob.close()
}

#[test]
fn unhandled_bare_jid_iq_is_answered_for_an_available_account() -> TestResult {
    let (_suite, mut alice, mut bob) = alice_and_available_bob(0)?;
    alice
        .send("<iq type='get' to='bob@localhost' id='u'><query xmlns='urn:test:unknown'/></iq>")?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='u' from='bob@localhost'><query xmlns='urn:test:unknown'/>{UNAVAILABLE}</iq>"))?;
    barrier(&mut bob)?;
    alice.close()?;
    bob.close()
}

#[test]
fn unhandled_bare_jid_iq_is_answered_for_an_offline_account() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice
        .send("<iq type='get' to='bob@localhost' id='u'><query xmlns='urn:test:unknown'/></iq>")?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='u' from='bob@localhost'><query xmlns='urn:test:unknown'/>{UNAVAILABLE}</iq>"))?;
    alice.close()
}

#[test]
fn bare_groupchat_to_an_available_account_returns_service_unavailable() -> TestResult {
    let (_suite, mut alice, mut bob) = alice_and_available_bob(0)?;
    alice
        .send("<message to='bob@localhost' type='groupchat' id='g'><body>Hello</body></message>")?;
    alice.expect_xml(&format!("<message xmlns='jabber:client' type='error' id='g' from='bob@localhost' to='alice@localhost/desk'><body>Hello</body>{UNAVAILABLE}</message>"))?;
    barrier(&mut bob)?;
    alice.close()?;
    bob.close()
}

#[test]
fn bare_headline_to_an_only_negative_priority_resource_is_silently_ignored() -> TestResult {
    let (_suite, mut alice, mut bob) = alice_and_available_bob(-1)?;
    alice.send(
        "<message to='bob@localhost' type='headline' id='news'><body>News</body></message>",
    )?;
    alice.send("<message to='alice@localhost/desk' type='normal' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' type='normal' id='sentinel'/>")?;
    barrier(&mut bob)?;
    alice.close()?;
    bob.close()
}

const DELAYS: &str = "<delay xmlns='urn:xmpp:delay' from='localhost' stamp='2000-01-01T00:00:00Z'/><delay xmlns='urn:xmpp:delay' from='muc.example' stamp='2001-01-01T00:00:00Z'/><delay xmlns='urn:xmpp:delay' stamp='2002-01-01T00:00:00Z'/>";
const KEPT_DELAYS: &str = "<delay xmlns='urn:xmpp:delay' from='muc.example' stamp='2001-01-01T00:00:00Z'/><delay xmlns='urn:xmpp:delay' stamp='2002-01-01T00:00:00Z'/>";

#[test]
fn client_delays_claiming_the_server_are_discarded_before_delivery() -> TestResult {
    let (_suite, mut alice, mut bob) = alice_and_available_bob(0)?;
    alice.send(&format!(
        "<message to='bob@localhost' type='chat' id='d'><body>Hello</body>{DELAYS}</message>"
    ))?;
    bob.expect_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='d'><body>Hello</body>{KEPT_DELAYS}</message>"))?;
    alice.close()?;
    bob.close()
}

#[test]
fn iq_errors_carry_the_full_client_address_for_every_destination() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let unavailable = "<service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text>";
    let unreachable = "<remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text>";
    for (target, error) in [
        (None, unavailable),
        (Some("alice@localhost"), unavailable),
        (Some("alice@localhost/missing"), unavailable),
        (Some("bob@localhost"), unavailable),
        (Some("bob@localhost/missing"), unavailable),
        (Some("missing@localhost"), unavailable),
        (Some("missing@localhost/desk"), unavailable),
        (Some("localhost"), unavailable),
        (Some("localhost/missing"), unavailable),
        (Some("remote.example"), unreachable),
        (Some("bob@remote.example/desk"), unreachable),
    ] {
        let to = target.map_or_else(String::new, |target| format!(" to='{target}'"));
        let from = target.map_or_else(String::new, |target| format!(" from='{target}'"));
        for kind in ["get", "set"] {
            alice.send(&format!(
                "<iq type='{kind}'{to} id='u'><query xmlns='urn:test'/></iq>"
            ))?;
            alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='u'{from} to='alice@localhost/desk'><query xmlns='urn:test'/><error type='cancel'>{error}</error></iq>"))?;
        }
    }
    alice.close()
}
