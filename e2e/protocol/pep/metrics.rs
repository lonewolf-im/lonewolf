// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, TestResult};

use super::fixtures::{
    EXTENSIONS, TUNE, configuration_form, configure, create, expect_refusal, manage, publish,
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
