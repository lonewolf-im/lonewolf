// SPDX-License-Identifier: Apache-2.0

use super::{HELLO, MAM, accounts, barrier, condition, forbidden, request};
use crate::blocking::host_reader;
use crate::support::component::{ComponentClient, NAMESPACE};
use crate::support::{C2sSuite, PASSWORD, TestResult};

const COMPONENT: &str = "irc.example.test";
const SECRET: &str = "component-test-secret-0001";
const CONFIG: &str = "[components.domains.'irc.example.test']\nsecret='component-test-secret-0001'";
const HOST: &str = "[hosts.localhost]\nextensions=['mam']";
const OTHER_TLS: &str = "[hosts.'other.localhost'.tls]\ncertificate_chain_path='certificate.pem'\nprivate_key_path='private-key.pem'";

fn requests(attributes: &str) -> [String; 3] {
    let get =
        |name: &str| format!("<iq type='get' id='query'{attributes}><{name} xmlns='{MAM}'/></iq>");
    [
        request("query", attributes, ""),
        get("query"),
        get("metadata"),
    ]
}

#[test]
fn a_local_account_reads_only_its_own_archive_at_its_bare_address() -> TestResult {
    let suite = C2sSuite::with_hosts(&format!(
        "{HOST}\n[hosts.'other.localhost']\nextensions = ['mam']\n{OTHER_TLS}"
    ))?;
    accounts(&suite)?;
    suite.create_account_jid("alice@other.localhost", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send(&format!(
        "<message type='chat' to='alice@localhost/desk' id='m1'>{HELLO}</message>"
    ))?;
    alice.receive()?;
    for to in [
        "bob@localhost",
        "nobody@localhost",
        "bob@localhost/phone",
        "nobody@localhost/phone",
        "alice@localhost/desk",
        "alice@localhost/other",
        "localhost",
        "alice@other.localhost",
        "nobody@other.localhost",
    ] {
        for request in requests(&format!(" to='{to}'")) {
            alice.send(&request)?;
            alice
                .expect_xml(&forbidden("alice@localhost/desk", to))
                .map_err(|error| format!("{request}: {error}"))?;
        }
    }
    for to in ["", " to='alice@localhost'", " to='ALICE@localhost'"] {
        for request in requests(to) {
            alice.send(&request)?;
            let mut reply = alice.receive()?;
            if reply.name == "message" {
                reply = alice.receive()?;
            }
            assert_eq!(reply.attribute("type"), Some("result"), "{request}");
        }
    }
    alice.close()?;
    bob.close()
}

#[test]
fn an_address_without_an_archive_has_no_such_service() -> TestResult {
    let suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = ['mam', 'muc']\n[hosts.'other.localhost']\nextensions = []\n{OTHER_TLS}"
    ))?;
    accounts(&suite)?;
    suite.create_account_jid("alice@other.localhost", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut other = host_reader(&suite, "other.localhost")?;
    for (client, targets) in [
        (
            &mut alice,
            &[
                "conference.localhost",
                "alice@other.localhost",
                "nobody@other.localhost",
            ][..],
        ),
        (
            &mut other,
            &[
                "alice@other.localhost",
                "other.localhost",
                "nobody@other.localhost",
            ],
        ),
    ] {
        for to in targets {
            for request in requests(&format!(" to='{to}'")) {
                client.send(&request)?;
                let reply = client.receive()?;
                assert_eq!(condition(&reply)?, "service-unavailable", "{request}");
                assert_eq!(reply.attribute("from"), Some(*to));
            }
        }
    }
    alice.close()?;
    other.close()
}

#[test]
fn a_component_reads_no_archive() -> TestResult {
    let suite = C2sSuite::with_components(&format!("{CONFIG}\n{HOST}"))?;
    accounts(&suite)?;
    let mut component = ComponentClient::authenticated(&suite, COMPONENT, SECRET)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    for from in [COMPONENT, "alice@irc.example.test/desk"] {
        for to in [
            "alice@localhost",
            "nobody@localhost",
            "alice@localhost/desk",
            "nobody@localhost/desk",
        ] {
            for request in requests(&format!(" from='{from}' to='{to}'")) {
                component.send(&request)?;
                let expected = forbidden(from, to);
                component
                    .expect_xml(&expected.replacen("jabber:client", NAMESPACE, 1))
                    .map_err(|error| format!("{request}: {error}"))?;
            }
        }
    }
    component.close()?;
    barrier(&mut alice)?;
    alice.close()
}

#[test]
fn a_query_for_an_archive_outside_the_server_reaches_it() -> TestResult {
    let suite = C2sSuite::with_components(&format!("{CONFIG}\n{HOST}"))?;
    accounts(&suite)?;
    let mut component = ComponentClient::authenticated(&suite, COMPONENT, SECRET)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let room = "room@irc.example.test";
    for request in requests(&format!(" to='{room}'")) {
        alice.send(&request)?;
        let received = component.receive()?;
        assert_eq!(received.attribute("from"), Some("alice@localhost/desk"));
        assert_eq!(received.attribute("to"), Some(room));
        assert_eq!(received.children[0].namespace, MAM);
        component.send(&format!(
            "<iq type='result' id='query' from='{room}' to='alice@localhost/desk'/>"
        ))?;
        alice.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='query' from='{room}' to='alice@localhost/desk'/>"
        ))?;
    }
    component.close()?;
    alice.close()
}
