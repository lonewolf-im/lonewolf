// SPDX-License-Identifier: Apache-2.0

use super::query::{answer, result_ids};
use super::{HELLO, MAM, accounts, request, stanza_id};
use crate::support::clock::{Clock, with_clock};
use crate::support::{C2sSuite, PASSWORD, TestResult};

const MINUTE: u64 = 60_000;
const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
const PASSES: &str = r#"lonewolf_archive_expiry_passes_total{outcome="completed"}"#;
const REMOVED: &str = "lonewolf_archive_expiry_removed_entries_total";

fn found_by_bob(suite: &C2sSuite) -> TestResult<Vec<String>> {
    let mut bob = suite.connect("bob", PASSWORD, "tablet")?;
    bob.send(&request("q1", "", ""))?;
    let (results, _) = answer(&mut bob, "q1")?;
    bob.close()?;
    Ok(result_ids(&results)?.into_iter().map(Into::into).collect())
}

#[test]
fn an_expired_message_is_hidden_at_once_and_removed_by_the_next_pass() -> TestResult {
    let mut suite = with_clock(|| {
        C2sSuite::with_hosts(
            "[hosts.localhost]\nextensions = ['mam']\n[hosts.localhost.mam]\nretention_days = 1",
        )
    })?;
    accounts(&suite)?;
    let clock = Clock::at(suite.fixture_path());
    clock.expire_ms(MINUTE)?;
    suite.wait_for_metric(&format!("{PASSES} 1"))?;
    clock.wait_timers(HOUR, 1)?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    alice.send(&format!(
        "<message type='chat' to='bob@localhost/phone' id='m1'>{HELLO}</message>"
    ))?;
    let id = stanza_id(&bob.receive()?, "bob@localhost")?;
    alice.close()?;
    bob.close()?;
    assert_eq!(found_by_bob(&suite)?, [id.as_str()]);

    clock.advance_ms(DAY)?;
    suite.wait_for_metric(&format!("{PASSES} 2"))?;
    clock.wait_timers(HOUR, 1)?;
    assert_eq!(found_by_bob(&suite)?, [id.as_str()]);

    clock.advance_ms(1)?;
    assert!(found_by_bob(&suite)?.is_empty());
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send(&format!(
        "<iq type='get' id='m1'><metadata xmlns='{MAM}'/></iq>"
    ))?;
    bob.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='m1' to='bob@localhost/phone'><metadata xmlns='{MAM}'/></iq>"))?;
    bob.close()?;
    let metrics = suite.scrape_metrics()?;
    assert!(!metrics.contains(REMOVED), "{metrics}");

    clock.expire_ms(HOUR - 1)?;
    suite.wait_for_metric(&format!("{PASSES} 3"))?;
    assert_eq!(
        suite.metric_value(&format!(r#"{REMOVED}{{reason="expired"}}"#))?,
        2
    );
    suite.stop()
}
