// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::report::{
    RESULT_FILE, ReasonCode, RunReason, summary,
    tests::{TestResult, sample_report},
};
use std::os::unix::fs::PermissionsExt;

fn metric<'a>(report: &'a ComparisonReport, key: &str) -> Option<&'a MetricComparison> {
    report.metrics.iter().find(|metric| metric.key == key)
}

#[test]
fn identical_runs_are_comparable_with_zero_change_and_an_a_a_warning() -> TestResult {
    for scenario in ["idle", "messages", "churn"] {
        let run = sample_report(scenario)?;
        let report = compare_runs(&run, &run);
        assert!(report.comparable, "{scenario}");
        assert!(report.refusals.is_empty());
        assert!(
            report
                .warnings
                .iter()
                .any(|warning| warning.contains("same server binary"))
        );
        assert!(!report.metrics.is_empty());
        assert!(
            report
                .metrics
                .iter()
                .all(|m| m.delta.is_none_or(|delta| delta == 0.0))
        );
    }
    Ok(())
}

#[test]
fn deltas_and_percentages_are_candidate_minus_baseline() -> TestResult {
    let baseline = sample_report("messages")?;
    let mut candidate = baseline.clone();
    candidate.target.server_binary_sha256 = Some("c".repeat(64));
    if let Some(histogram) = candidate
        .latencies
        .get_mut(&LatencyKind::MessageScheduleToReceive)
    {
        histogram.p99_us = Some(3000);
    }
    candidate.telemetry.server.cpu_average_cores.value = Some(0.25);
    let report = compare_runs(&baseline, &candidate);
    assert!(report.comparable);
    assert!(
        !report
            .warnings
            .iter()
            .any(|warning| warning.contains("same server binary"))
    );
    let p99 = metric(&report, "latencies.message_schedule_to_receive.p99").ok_or("p99")?;
    assert_eq!((p99.baseline, p99.candidate), (Some(1500.0), Some(3000.0)));
    assert_eq!((p99.delta, p99.percent), (Some(1500.0), Some(100.0)));
    let cpu = metric(&report, "telemetry.server.cpu_average_cores").ok_or("cpu")?;
    assert_eq!((cpu.delta, cpu.percent), (Some(-0.25), Some(-50.0)));
    let markdown = render(&report);
    assert!(
        markdown.contains("| Schedule to receive p99 | 1.50 ms | 3.00 ms | +1.50 ms (+100.0%) |")
    );
    assert!(markdown.contains("| Server CPU | 0.50 cores | 0.25 cores | -0.25 cores (-50.0%) |"));
    assert!(!markdown.contains("Timed out"));
    Ok(())
}

#[test]
fn degraded_runs_compare_with_a_warning() -> TestResult {
    let baseline = sample_report("messages")?;
    let mut candidate = baseline.clone();
    candidate.counters.skipped_writer_busy = 10;
    candidate.counters.unreceived_timeout = 4;
    candidate.reasons.push(RunReason {
        code: ReasonCode::DriverLimited,
        context: Some("message_operations_skipped".into()),
    });
    candidate.status = RunStatus::Degraded;
    let report = compare_runs(&baseline, &candidate);
    assert!(report.comparable);
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.starts_with("The candidate run is degraded"))
    );
    let skips = metric(&report, "counters.driver_skips").ok_or("skips")?;
    assert_eq!(skips.candidate, Some(10.0));
    assert!(render(&report).contains("| Timed out | 0 | 4 | +4 |"));
    Ok(())
}

#[test]
fn runs_without_a_complete_measurement_or_with_different_workloads_are_refused() -> TestResult {
    let baseline = sample_report("messages")?;
    for status in [
        RunStatus::Failed,
        RunStatus::Interrupted,
        RunStatus::Invalid,
    ] {
        let mut candidate = baseline.clone();
        candidate.status = status;
        let report = compare_runs(&baseline, &candidate);
        assert!(!report.comparable);
        assert!(report.metrics.is_empty());
        assert!(report.refusals[0].contains(status.as_str()));
    }
    let mut candidate = baseline.clone();
    candidate.config.scenario = ScenarioConfig::Messages {
        pairs: 50,
        rate_per_second: 2000,
        body_bytes: 256,
    };
    assert!(!compare_runs(&baseline, &candidate).comparable);
    let mut candidate = baseline.clone();
    candidate.config.measurement.duration_ms += 1;
    assert!(!compare_runs(&baseline, &candidate).comparable);
    let report = compare_runs(&baseline, &sample_report("idle")?);
    assert!(!report.comparable);
    assert!(report.refusals[0].contains("workloads differ"));
    Ok(())
}

#[test]
fn environment_differences_only_warn() -> TestResult {
    let baseline = sample_report("churn")?;
    let mut candidate = baseline.clone();
    candidate.driver.executable_sha256 = Some("d".repeat(64));
    candidate.driver.system.logical_cpus = Some(99);
    candidate.driver.build_profile = "debug".into();
    candidate.config.metrics.interval_ms = 2000;
    let report = compare_runs(&baseline, &candidate);
    assert!(report.comparable);
    for expected in [
        "different lonewolfbench builds",
        "different driver hosts",
        "debug build",
        "metrics sampling settings differ",
    ] {
        assert!(
            report
                .warnings
                .iter()
                .any(|warning| warning.contains(expected)),
            "{expected}"
        );
    }
    Ok(())
}

#[test]
fn directories_write_private_reports_and_refuse_unreadable_inputs() -> TestResult {
    let directory = tempfile::tempdir()?;
    let run = directory.path().join("run");
    ArtifactWriter::create(&run)?.write_json(RESULT_FILE, &sample_report("idle")?)?;
    let output = directory.path().join("comparison");
    let report = compare_directories(&run, &run, &output)?;
    assert!(report.comparable);
    assert_eq!(
        std::fs::metadata(&output)?.permissions().mode() & 0o777,
        0o700
    );
    let saved: ComparisonReport =
        serde_json::from_slice(&std::fs::read(output.join("comparison.json"))?)?;
    assert_eq!(saved, report);
    assert!(std::fs::read_to_string(output.join("comparison.md"))?.starts_with("# Comparison"));
    let missing = compare_directories(
        &directory.path().join("absent"),
        &run,
        &directory.path().join("refused"),
    )?;
    assert!(!missing.comparable);
    assert!(missing.refusals[0].contains("baseline"));
    assert!(compare_directories(&run, &run, &output).is_err());
    Ok(())
}

#[test]
fn room_comparisons_list_delivery_metrics_and_cpu_per_delivery() -> TestResult {
    let mut run = sample_report("rooms")?;
    run.counters.deliveries_expected = 50_000;
    run.counters.deliveries_on_time = 40_000;
    run.rates.window_seconds = Some(60.0);
    let report = compare_runs(&run, &run);
    let keys: Vec<_> = report
        .metrics
        .iter()
        .filter(|metric| metric.section != Section::Resources)
        .map(|metric| metric.key.as_str())
        .collect();
    let mut expected = vec![
        "rates.offered_rate_per_second".to_owned(),
        "rates.dispatched_in_window_per_second".into(),
        "counters.driver_skips".into(),
        "rates.deliveries_per_second".into(),
        "ratios.deliveries_on_time".into(),
        "counters.deliveries_late".into(),
        "counters.deliveries_missing".into(),
        "counters.unexpected_disconnects".into(),
    ];
    for kind in [
        "message_schedule_to_occupant",
        "message_schedule_to_receive",
    ] {
        for quantile in ["p50", "p95", "p99", "max"] {
            expected.push(format!("latencies.{kind}.{quantile}"));
        }
    }
    expected.push("latencies.dispatch_scheduling_lag.p99".into());
    assert_eq!(keys, expected);
    let ratio = metric(&report, "ratios.deliveries_on_time").ok_or("ratio")?;
    assert_eq!(ratio.baseline, Some(0.8));
    let cpu = metric(&report, "ratios.server_cpu_per_delivery_us").ok_or("cpu")?;
    assert_eq!(cpu.label, "Server CPU per delivery");
    assert_eq!(cpu.unit, Unit::Microseconds);
    assert_eq!(cpu.baseline, Some(750.0));

    for (on_time, cores) in [(0, Some(0.5)), (40_000, None)] {
        run.counters.deliveries_on_time = on_time;
        run.telemetry.server.cpu_average_cores.value = cores;
        let report = compare_runs(&run, &run);
        let cpu = metric(&report, "ratios.server_cpu_per_delivery_us").ok_or("cpu")?;
        assert_eq!(cpu.baseline, None);
    }
    Ok(())
}

#[test]
fn every_counter_of_a_publish_shows_in_the_summary_and_the_comparison() -> TestResult {
    let mut run = sample_report("pep")?;
    run.counters.deliveries_expected = 20_000;
    run.counters.deliveries_on_time = 15_000;
    let counters = serde_json::to_value(&run.counters)?;
    for (name, value) in counters.as_object().ok_or("counters")? {
        let is_shown = ["replies_", "publishes_", "deliveries_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
            || ["received_on_time", "unreceived_send_failed"].contains(&name.as_str());
        if !is_shown {
            continue;
        }
        let mut changed = counters.clone();
        changed[name] = (value.as_u64().ok_or("count")? * 2 + 100).into();
        let mut other = run.clone();
        other.counters = serde_json::from_value(changed)?;
        let has_row = compare_runs(&run, &other).metrics.iter().any(|metric| {
            metric.section == Section::Outcome && metric.baseline != metric.candidate
        });
        assert!(has_row, "{name}");
        assert_ne!(summary::render(&run), summary::render(&other), "{name}");
    }
    Ok(())
}

#[test]
fn pep_comparisons_list_replies_refusals_notifications_and_cpu_per_publish() -> TestResult {
    let mut run = sample_report("pep")?;
    run.counters.replies_on_time = 800;
    run.counters.publishes_refused = 3;
    run.counters.deliveries_expected = 20_000;
    run.counters.deliveries_on_time = 15_000;
    run.rates.window_seconds = Some(60.0);
    let report = compare_runs(&run, &run);
    let keys: Vec<_> = report
        .metrics
        .iter()
        .filter(|metric| metric.section != Section::Resources)
        .map(|metric| metric.key.as_str())
        .collect();
    let mut expected = vec![
        "rates.offered_rate_per_second".to_owned(),
        "rates.dispatched_in_window_per_second".into(),
        "counters.driver_skips".into(),
        "ratios.replies_on_time".into(),
        "counters.replies_late".into(),
        "counters.replies_missing".into(),
        "counters.publishes_refused".into(),
        "counters.failed".into(),
        "ratios.on_time".into(),
        "rates.deliveries_per_second".into(),
        "ratios.deliveries_on_time".into(),
        "counters.deliveries_late".into(),
        "counters.deliveries_missing".into(),
        "counters.unexpected_disconnects".into(),
    ];
    for kind in [
        "publish_schedule_to_reply",
        "publish_schedule_to_notification",
        "message_schedule_to_receive",
    ] {
        for quantile in ["p50", "p95", "p99", "max"] {
            expected.push(format!("latencies.{kind}.{quantile}"));
        }
    }
    expected.push("latencies.dispatch_scheduling_lag.p99".into());
    assert_eq!(keys, expected);
    for (key, value) in [
        ("ratios.replies_on_time", 0.8),
        ("counters.publishes_refused", 3.0),
        ("ratios.deliveries_on_time", 0.75),
        ("ratios.server_cpu_per_publish_us", 37_500.0),
    ] {
        assert_eq!(
            metric(&report, key).ok_or(key)?.baseline,
            Some(value),
            "{key}"
        );
    }
    assert!(metric(&report, "ratios.server_cpu_per_delivery_us").is_none());

    let mut other = run.clone();
    other.config.scenario = ScenarioConfig::Pep {
        groups: 10,
        accounts_per_group: 20,
        rate_per_second: 100,
        item_bytes: 100_000,
    };
    let report = compare_runs(&run, &other);
    assert!(!report.comparable);
    assert!(
        report.refusals[0]
            .contains("pep with 10 groups of 20 accounts at 100/s and 100000-byte items")
    );
    Ok(())
}
