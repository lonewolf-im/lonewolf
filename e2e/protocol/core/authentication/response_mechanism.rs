// SPDX-License-Identifier: Apache-2.0

use super::*;

const NOT_AUTHORIZED: &str =
    "<failure xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><not-authorized/></failure>";
const MALFORMED_REQUEST: &str =
    "<failure xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><malformed-request/></failure>";

fn binding(mechanism: &str) -> Option<&'static str> {
    mechanism.ends_with("-PLUS").then_some("tls-exporter")
}

#[test]
fn every_scram_mechanism_accepts_its_name_on_the_response() -> TestResult {
    let suite = C2sSuite::with_auth_mechanisms(ALL_SCRAM_MECHANISMS)?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    for mechanism in ALL_SCRAM_MECHANISMS {
        let mut client = suite.unauthenticated_client()?;
        let exchange = client.begin_scram(
            "alice",
            ALTERNATE_PASSWORD,
            mechanism,
            binding(mechanism),
            None,
        )?;
        client
            .finish_scram_with_attributes(exchange, &format!("mechanism='{mechanism}'"))?
            .assert_name(SASL_NAMESPACE, "success");
        let mut client = client.restart();
        client.open()?;
        assert_eq!(client.bind(Some("desk"))?, "alice@localhost/desk");
        client.close()?;
    }
    Ok(())
}

#[test]
fn login_without_an_initial_response_accepts_the_name_on_both_responses() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut client = suite.unauthenticated_client()?;

    let exchange = client.begin_scram_without_initial_response(
        "alice",
        ALTERNATE_PASSWORD,
        "SCRAM-SHA-1",
        "mechanism='SCRAM-SHA-1'",
    )?;
    client
        .finish_scram_with_attributes(exchange, "mechanism='SCRAM-SHA-1'")?
        .assert_name(SASL_NAMESPACE, "success");
    let mut client = client.restart();
    client.open()?;
    assert_eq!(client.bind(Some("desk"))?, "alice@localhost/desk");
    client.close()
}

#[test]
fn right_password_succeeds_whatever_the_response_names() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    for mechanism in ["SCRAM-SHA-256", "SCRAM-SHA-256-PLUS"] {
        for attributes in [
            "mechanism='SCRAM-SHA-1'",
            "mechanism='SCRAM-SHA-1-PLUS'",
            "mechanism='EXTERNAL'",
            "mechanism='UNKNOWN'",
            "mechanism=''",
            "mechanism='SCRAM-SHA-1' xml:lang='en'",
        ] {
            let mut client = suite.unauthenticated_client()?;
            let exchange = client.begin_scram(
                "alice",
                ALTERNATE_PASSWORD,
                mechanism,
                binding(mechanism),
                None,
            )?;
            client
                .finish_scram_with_attributes(exchange, attributes)?
                .assert_name(SASL_NAMESPACE, "success");
            let mut client = client.restart();
            client.open()?;
            assert_eq!(client.bind(Some("desk"))?, "alice@localhost/desk");
            client.close()?;
        }
    }
    Ok(())
}

#[test]
fn certificate_login_succeeds_whatever_the_response_names() -> TestResult {
    let (suite, certificates, _) = external_suite("")?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    for value in ["EXTERNAL", "SCRAM-SHA-1", ""] {
        let mut client =
            certificate_client(&suite, std::sync::Arc::clone(&certificates.trusted), None)?;
        client.send_external_auth(None)?;
        client.expect_xml("<challenge xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>")?;
        client.send_sasl_response_with_attributes("", &format!("mechanism='{value}'"))?;
        client.expect_xml("<success xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>")?;
        let mut client = client.restart();
        client.open()?;
        assert_eq!(client.bind(Some("desk"))?, "alice@localhost/desk");
        client.close()?;
    }
    Ok(())
}

#[test]
fn wrong_password_fails_and_counts_whatever_the_response_names() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    for values in [
        ["SCRAM-SHA-256", "SCRAM-SHA-1", "SCRAM-SHA-256-PLUS"],
        ["EXTERNAL", "UNKNOWN", ""],
    ] {
        let mut client = suite.unauthenticated_client()?;
        for value in values {
            let exchange = client.begin_scram("alice", "wrong", "SCRAM-SHA-256", None, None)?;
            client
                .finish_scram_with_attributes(exchange, &format!("mechanism='{value}'"))?
                .assert_xml(NOT_AUTHORIZED)?;
        }
        client.expect_stream_error("policy-violation")?;
    }
    Ok(())
}

#[test]
fn wrong_channel_binding_fails_when_the_response_names_a_mechanism_without_it() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    let mut client = suite.unauthenticated_client()?;

    let exchange = client.begin_scram_with_channel_binding(
        "alice",
        ALTERNATE_PASSWORD,
        "SCRAM-SHA-256-PLUS",
        "tls-exporter",
        &[0; 32],
    )?;
    client
        .finish_scram_with_attributes(exchange, "mechanism='SCRAM-SHA-256'")?
        .assert_xml(NOT_AUTHORIZED)?;
    client.close()
}

#[test]
fn other_response_attributes_return_malformed_request() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    for attributes in [
        "extra='1'",
        "mechanism='SCRAM-SHA-256' extra='1'",
        "xmlns:other='urn:example:other' other:mechanism='SCRAM-SHA-256'",
        "mechanism='SCRAM-SHA-256' xmlns:other='urn:example:other' other:mechanism='SCRAM-SHA-256'",
    ] {
        let mut client = suite.unauthenticated_client()?;
        let exchange =
            client.begin_scram("alice", ALTERNATE_PASSWORD, "SCRAM-SHA-256", None, None)?;
        client
            .finish_scram_with_attributes(exchange, attributes)?
            .assert_xml(MALFORMED_REQUEST)?;
        client.close()?;
    }
    Ok(())
}

#[test]
fn abort_with_a_mechanism_returns_malformed_request() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut client = suite.unauthenticated_client()?;

    client.send_sasl_auth("SCRAM-SHA-256", "n,,n=alice,r=nonce")?;
    client.receive_sasl_challenge()?;
    client.send("<abort xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='SCRAM-SHA-256'/>")?;
    client.expect_xml(MALFORMED_REQUEST)?;
    client.close()
}

#[test]
fn response_before_auth_closes_the_stream_with_or_without_a_mechanism() -> TestResult {
    let suite = C2sSuite::start()?;
    for attributes in ["", "mechanism='SCRAM-SHA-256'"] {
        let mut client = suite.unauthenticated_client()?;
        client.send_sasl_response_with_attributes("", attributes)?;
        client.expect_stream_error("not-authorized")?;
    }
    Ok(())
}
