// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use lonewolf_util::arena::GlobalChunkAllocator;
use prometheus_client::encoding::text::encode;
use prometheus_client::registry::Registry;

use super::{JULIET, TestResult, key};
use crate::archive::{ArchiveHandler, ArchiveReport};
use crate::mam::Mam;
use crate::mam::metrics::{MamCollector, MamMetrics, QueryKind, QueryOutcome};

fn render(metrics: &Arc<MamMetrics>) -> TestResult<String> {
    let mut registry = Registry::default();
    registry.register_collector(Box::new(MamCollector(Arc::clone(metrics))));
    let mut output = String::new();
    encode(&mut output, &registry)?;
    Ok(output)
}

pub(super) fn samples(metrics: &Arc<MamMetrics>) -> TestResult<Vec<String>> {
    Ok(render(metrics)?
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(Into::into)
        .collect())
}

#[test]
fn families_without_a_sample_are_left_out() -> TestResult {
    assert_eq!(render(&Arc::default())?, "# EOF\n");
    Ok(())
}

#[test]
fn each_report_counts_one_outcome() -> TestResult {
    let owner = key(JULIET)?;
    for (report, expected) in [
        (
            ArchiveReport::Stored { evicted: 0 },
            vec![r#"mam_messages_total{outcome="stored"} 1"#],
        ),
        (
            ArchiveReport::Stored { evicted: 3 },
            vec![
                r#"mam_messages_total{outcome="stored"} 1"#,
                r#"mam_removed_entries_total{reason="quota"} 3"#,
            ],
        ),
        (
            ArchiveReport::NoAccount,
            vec![r#"mam_messages_total{outcome="no_account"} 1"#],
        ),
        (
            ArchiveReport::TooLarge,
            vec![r#"mam_messages_total{outcome="not_kept"} 1"#],
        ),
        (
            ArchiveReport::Failed,
            vec![r#"mam_messages_total{outcome="failed"} 1"#],
        ),
    ] {
        let mam = Mam::new(BTreeMap::new());
        ArchiveHandler::<GlobalChunkAllocator>::report(&mam, &owner, report);
        assert_eq!(samples(&mam.metrics)?, expected);
    }
    Ok(())
}

#[test]
fn query_families_have_their_names_and_labels() -> TestResult {
    let metrics = Arc::<MamMetrics>::default();
    for kind in QueryKind::ALL {
        for outcome in QueryOutcome::ALL {
            metrics.queries[kind as usize][outcome as usize].store(1, Ordering::Relaxed);
        }
    }
    metrics.results.store(7, Ordering::Relaxed);
    let mut expected = Vec::new();
    for kind in ["page", "ids", "metadata", "form"] {
        for outcome in [
            "ok",
            "forbidden",
            "not_found",
            "invalid",
            "unsupported",
            "failed",
        ] {
            expected.push(format!(
                r#"mam_queries_total{{kind="{kind}",outcome="{outcome}"}} 1"#
            ));
        }
    }
    expected.push("mam_results_total 7".into());
    assert_eq!(samples(&metrics)?, expected);
    Ok(())
}
