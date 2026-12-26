// SPDX-License-Identifier: Apache-2.0

use super::component::{CONFIG, DOMAIN, attach};
use super::{expect_roster_push, request_roster};
use crate::support::component::NAMESPACE;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

const CLIENT: &str = "jabber:client";
const DESK: &str = "alice@localhost/desk";
const REQUESTS: [(&str, &str); 4] = [
    ("get", "<query xmlns='jabber:iq:roster'/>"),
    (
        "set",
        "<query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query>",
    ),
    (
        "set",
        "<query xmlns='jabber:iq:roster'><item jid='carol@localhost' subscription='remove'/></query>",
    ),
    ("set", "<query xmlns='jabber:iq:roster'/>"),
];

/// How many write transactions the server opened.
fn write_transactions(suite: &C2sSuite) -> TestResult<u64> {
    suite.metric_value("lonewolf_storage_write_wait_duration_seconds_count{store=\"primary\"}")
}

fn refusal(namespace: &str, target: &str, sender: &str, query: &str) -> String {
    format!(
        "<iq xmlns='{namespace}' type='error' id='other' xml:lang='en' from='{target}' to='{sender}'>{query}<error type='auth'><forbidden xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>You do not have permission to perform this operation.</text></error></iq>"
    )
}

fn expect_refusals(client: &mut Client, sender: &str, targets: [&str; 2]) -> TestResult {
    for (kind, query) in REQUESTS {
        for target in targets {
            client.send(&format!(
                "<iq type='{kind}' id='other' xml:lang='en' to='{target}'>{query}</iq>"
            ))?;
            client.expect_xml(&refusal(CLIENT, target, sender, query))?;
        }
    }
    Ok(())
}

#[test]
fn a_client_gets_one_refusal_for_an_existing_and_a_missing_account() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    let before = write_transactions(&suite)?;
    expect_refusals(&mut alice, DESK, ["bob@localhost", "missing@localhost"])?;
    assert_eq!(write_transactions(&suite)?, before);

    alice.send("<iq type='set' id='own'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='own' to='alice@localhost/desk'/>",
    )?;
    assert_eq!(write_transactions(&suite)?, before + 1);
    alice.close()
}

#[test]
fn a_remote_client_gets_one_refusal_for_an_existing_and_a_missing_account() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: "'roster'".into(),
            b_extensions: "'roster'".into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("romeo", PASSWORD)?;
    pair.b.create_account("bob", PASSWORD)?;
    let mut romeo = pair.a.connect("romeo", PASSWORD, "desk")?;

    let before = write_transactions(&pair.b)?;
    expect_refusals(
        &mut romeo,
        "romeo@a.test/desk",
        ["bob@b.test", "missing@b.test"],
    )?;
    assert_eq!(write_transactions(&pair.b)?, before);
    romeo.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn a_component_gets_one_refusal_for_an_existing_and_a_missing_account() -> TestResult {
    let suite = C2sSuite::with_components(CONFIG)?;
    suite.create_account("bob", PASSWORD)?;
    let mut component = attach(&suite)?;

    let before = write_transactions(&suite)?;
    for sender in [DOMAIN, "user@irc.example.test/client"] {
        for (kind, query) in REQUESTS {
            for target in ["bob@localhost", "missing@localhost"] {
                component.send(&format!(
                    "<iq type='{kind}' id='other' xml:lang='en' from='{sender}' to='{target}'>{query}</iq>"
                ))?;
                component.expect_xml(&refusal(NAMESPACE, target, sender, query))?;
            }
        }
    }
    assert_eq!(write_transactions(&suite)?, before);
    component.close()
}

#[test]
fn the_own_bare_address_reaches_the_roster_like_no_address() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "empty",
        "<iq xmlns='jabber:client' type='result' id='empty' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    for (contact, to, from) in [
        ("bob@localhost", "", ""),
        (
            "carol@localhost",
            " to='alice@localhost'",
            " from='alice@localhost'",
        ),
    ] {
        alice.send(&format!("<iq type='set' id='add'{to}><query xmlns='jabber:iq:roster'><item jid='{contact}'/></query></iq>"))?;
        alice.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='add'{from} to='{DESK}'/>"
        ))?;
        let item = format!("<item xmlns='jabber:iq:roster' jid='{contact}' subscription='none'/>");
        let push = expect_roster_push(&mut alice, DESK, &item)?;
        alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    }
    for (to, from) in [
        ("", ""),
        (" to='alice@localhost'", " from='alice@localhost'"),
    ] {
        alice.send(&format!(
            "<iq type='get' id='all'{to}><query xmlns='jabber:iq:roster'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='all'{from} to='{DESK}'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/><item jid='carol@localhost' subscription='none'/></query></iq>"))?;
    }
    alice.close()
}

#[test]
fn a_roster_request_to_an_own_session_reaches_that_session() -> TestResult {
    const PHONE: &str = "alice@localhost/phone";
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    for (kind, query) in REQUESTS {
        desk.send(&format!(
            "<iq type='{kind}' id='session' to='{PHONE}'>{query}</iq>"
        ))?;
        phone.expect_xml(&format!("<iq xmlns='jabber:client' type='{kind}' id='session' from='{DESK}' to='{PHONE}'>{query}</iq>"))?;
        phone.send(&format!("<iq type='result' id='session' to='{DESK}'/>"))?;
        desk.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='session' from='{PHONE}' to='{DESK}'/>"
        ))?;
    }
    desk.close()?;
    phone.close()
}

#[test]
fn a_block_answers_a_roster_request_before_the_roster_does() -> TestResult {
    const BOB: &str = "bob@localhost/desk";
    let suite = C2sSuite::with_extensions("'roster', 'blocking'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    alice.send("<iq type='set' id='block'><block xmlns='urn:xmpp:blocking'><item jid='bob@localhost'/></block></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='block' to='alice@localhost/desk'/>",
    )?;
    let before = write_transactions(&suite)?;
    for (kind, query) in REQUESTS {
        alice.send(&format!(
            "<iq type='{kind}' id='blocked' to='bob@localhost'>{query}</iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='blocked' from='bob@localhost' to='{DESK}'>{query}<error type='cancel'><not-acceptable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>You have blocked communication with this address.</text><blocked xmlns='urn:xmpp:blocking:errors'/></error></iq>"))?;
        bob.send(&format!(
            "<iq type='{kind}' id='blocked' to='alice@localhost'>{query}</iq>"
        ))?;
        bob.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='blocked' from='alice@localhost' to='{BOB}'>{query}<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>"))?;
    }
    assert_eq!(write_transactions(&suite)?, before);
    alice.close()?;
    bob.close()
}
