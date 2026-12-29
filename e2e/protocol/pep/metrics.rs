// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::{C2sSuite, TestResult, mutually_subscribe};

use super::fixtures::{
    CLIENT_NODE, EXTENSIONS, TUNE, answer, capabilities, close, configuration_form, configure,
    create, expect_last_item, expect_news, expect_refusal, expect_request, item, manage, publish,
    publishing, receive_raw, request, user,
};

#[test]
fn requests_are_counted_once_for_all_hosts() -> TestResult {
    let suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = [{EXTENSIONS}]\n[hosts.localhost.pep]\nmax_item_bytes = 200\n[hosts.'other.localhost']\nextensions = [{EXTENSIONS}]\n[hosts.'other.localhost'.tls]\ncertificate_chain_path='certificate.pem'\nprivate_key_path='private-key.pem'\n"
    ))?;
    let mut alice = user(&suite, "alice")?;
    let mut stranger = user(&suite, "stranger")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    let large = format!("<a xmlns='urn:a'>{}</a>", "x".repeat(200));
    expect_refusal(
        &mut alice,
        "set",
        &publishing("tune", "1", &large),
        ("modify", "not-acceptable", Some("payload-too-big")),
    )?;
    for target in [
        "alice@localhost",
        "ghost@localhost",
        "ghost@other.localhost",
    ] {
        stranger.send(&request("get", Some(target), "<items node='tune'/>"))?;
        receive_raw(&mut stranger)?;
    }
    create(&mut alice, "notes", &[])?;
    configure(&mut alice, "notes", &[("pubsub#max_items", "2")])?;
    configuration_form(&mut alice, Some("notes"))?;
    configuration_form(&mut alice, None)?;
    manage(&mut alice, "<purge node='notes'/>")?;
    manage(&mut alice, "<delete node='notes'/>")?;
    let samples = [
        "lonewolf_pep_requests_total{operation=\"publish\",outcome=\"ok\"} 1",
        "lonewolf_pep_requests_total{operation=\"publish\",outcome=\"limit\"} 1",
        "lonewolf_pep_requests_total{operation=\"items\",outcome=\"hidden\"} 3",
        "lonewolf_pep_requests_total{operation=\"create\",outcome=\"ok\"} 1",
        "lonewolf_pep_requests_total{operation=\"configure\",outcome=\"ok\"} 2",
        "lonewolf_pep_requests_total{operation=\"default\",outcome=\"ok\"} 1",
        "lonewolf_pep_requests_total{operation=\"delete\",outcome=\"ok\"} 1",
        "lonewolf_pep_requests_total{operation=\"purge\",outcome=\"ok\"} 1",
        "lonewolf_pep_tracked_resources{origin=\"local\"} 0",
    ];
    let body = suite.wait_for_metrics(&samples.join(", "), |body| {
        samples
            .iter()
            .all(|sample| body.lines().any(|line| line == *sample))
    })?;
    assert_eq!(
        body.matches("# TYPE lonewolf_pep_requests counter").count(),
        1,
        "{body}"
    );
    assert!(!body.contains("lonewolf_pep_notifications_total"), "{body}");
    stranger.close()?;
    alice.close()
}

#[test]
fn notifications_are_counted_by_kind_and_outcome() -> TestResult {
    let suite = C2sSuite::with_extensions(&format!("{EXTENSIONS}, 'blocking'"))?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    // Bob gets no notification of this item, however late it goes out, because he is approved after it.
    publish(&mut alice, "tune", "1", TUNE)?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    let sample = |kind, outcome| {
        format!("lonewolf_pep_notifications_total{{kind=\"{kind}\",outcome=\"{outcome}\"}} 1")
    };
    let to_bob = [
        "alice@localhost",
        "bob@localhost/desk",
        "alice@localhost/desk",
    ];
    let announced = capabilities(Some("sha-256"), CLIENT_NODE, "one");
    bob.send(&format!("<presence>{announced}</presence>"))?;
    let id = expect_request(&mut bob, to_bob[1], "one")?;
    answer(&mut bob, "localhost", &id, &["tune"])?;
    expect_last_item(&mut bob, to_bob, &item("tune", "1"))?;
    suite.wait_for_metric(&sample("last_item", "delivered"))?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut bob, to_bob, &item("tune", "2"))?;
    suite.wait_for_metric(&sample("item", "delivered"))?;
    change_rule(&mut alice, "block", "bob@localhost")?;
    publish(&mut alice, "tune", "3", TUNE)?;
    let body = suite.wait_for_metric(&sample("item", "filtered"))?;
    assert!(body.contains(&sample("item", "delivered")), "{body}");
    close([alice, bob])
}
