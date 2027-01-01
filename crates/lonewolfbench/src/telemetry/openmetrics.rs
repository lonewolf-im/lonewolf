// SPDX-License-Identifier: Apache-2.0

use crate::error::{BenchError, BenchResult, ErrorCode};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MetricSnapshot {
    pub process_start: Option<f64>,
    pub cpu_seconds: Option<f64>,
    pub rss_bytes: Option<u64>,
    pub open_fds: Option<u64>,
    pub max_fds: Option<u64>,
    pub build: Option<BTreeMap<String, String>>,
    pub policy_rejections: BTreeMap<String, u64>,
    pub connections: Option<u64>,
    pub router_sessions: Option<u64>,
    pub dropped_logs: Option<u64>,
    pub storage_commits: Option<HistogramTotals>,
    pub storage_write_waits: Option<HistogramTotals>,
    pub invalid_samples: bool,
}

/// The totals of every store of the server together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub struct HistogramTotals {
    pub count: u64,
    pub sum_seconds: f64,
}

#[derive(Debug, Default, PartialEq)]
pub struct DerivedMetrics {
    pub cpu_seconds: Option<f64>,
    pub identity_changed: bool,
    pub counter_decreased: bool,
    pub policy_rejections: BTreeMap<String, u64>,
}

fn invalid() -> BenchError {
    BenchError::new(ErrorCode::Runtime, "metrics_syntax")
}

fn labels(input: &str) -> BenchResult<(BTreeMap<String, String>, &str)> {
    let mut rest = input;
    let mut output = BTreeMap::new();
    if !rest.starts_with('{') {
        return Ok((output, rest));
    }
    rest = &rest[1..];
    loop {
        rest = rest.trim_start();
        if let Some(tail) = rest.strip_prefix('}') {
            return Ok((output, tail));
        }
        let end = rest.find('=').ok_or_else(invalid)?;
        let key = rest[..end].trim();
        if key.is_empty()
            || key.len() > 128
            || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            || output.len() >= 32
        {
            return Err(invalid());
        }
        rest = rest[end + 1..]
            .trim_start()
            .strip_prefix('"')
            .ok_or_else(invalid)?;
        let mut value = String::new();
        let mut chars = rest.char_indices();
        let tail = loop {
            let (at, ch) = chars.next().ok_or_else(invalid)?;
            match ch {
                '"' => break &rest[at + 1..],
                '\\' => value.push(match chars.next().ok_or_else(invalid)?.1 {
                    'n' => '\n',
                    '\\' => '\\',
                    '"' => '"',
                    _ => return Err(invalid()),
                }),
                '\n' | '\r' => return Err(invalid()),
                ch => value.push(ch),
            }
            if value.len() > 1024 {
                return Err(invalid());
            }
        };
        if output.insert(key.to_owned(), value).is_some() {
            return Err(invalid());
        }
        rest = tail.trim_start();
        if let Some(tail) = rest.strip_prefix(',') {
            rest = tail;
        } else if !rest.starts_with('}') {
            return Err(invalid());
        }
    }
}

pub(crate) fn has_eof(body: &str) -> bool {
    body.trim_end().lines().last() == Some("# EOF")
}

pub fn parse_snapshot(body: &str) -> BenchResult<MetricSnapshot> {
    if body.len() > 1_048_576 || !has_eof(body) {
        return Err(invalid());
    }
    let mut parser = SnapshotParser::default();
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let end = line.find(['{', ' ', '\t']).unwrap_or(line.len());
        let name = &line[..end];
        if !matches!(
            name,
            "process_start_time_seconds"
                | "process_cpu_seconds_total"
                | "process_resident_memory_bytes"
                | "process_open_fds"
                | "process_max_fds"
                | "lonewolf_build_info"
                | "lonewolf_c2s_connections_rejected_total"
                | "lonewolf_c2s_connections"
                | "lonewolf_router_sessions"
                | "lonewolf_log_dropped_lines_total"
                | "lonewolf_storage_commit_duration_seconds_count"
                | "lonewolf_storage_commit_duration_seconds_sum"
                | "lonewolf_storage_write_wait_duration_seconds_count"
                | "lonewolf_storage_write_wait_duration_seconds_sum"
        ) {
            continue;
        }
        let (labels, value) = labels(&line[end..])?;
        let (number, integer) = sample_value(value);
        match name {
            "lonewolf_c2s_connections" => parser.connections(&labels, integer),
            "lonewolf_c2s_connections_rejected_total" => parser.rejections(&labels, integer),
            "lonewolf_storage_commit_duration_seconds_count" => {
                parser.commits.count(labels, integer)
            }
            "lonewolf_storage_commit_duration_seconds_sum" => parser.commits.sum(labels, number),
            "lonewolf_storage_write_wait_duration_seconds_count" => {
                parser.write_waits.count(labels, integer)
            }
            "lonewolf_storage_write_wait_duration_seconds_sum" => {
                parser.write_waits.sum(labels, number)
            }
            _ => parser.sample(name, labels, number, integer),
        }
    }
    Ok(parser.finish())
}

#[derive(Default)]
struct SnapshotParser<'a> {
    result: MetricSnapshot,
    seen: BTreeSet<&'a str>,
    duplicate: BTreeSet<&'a str>,
    policies: BTreeSet<(String, Option<String>)>,
    bad_policies: BTreeSet<String>,
    connection_listeners: BTreeSet<u64>,
    connection_total: u64,
    invalid_connections: bool,
    commits: StoreHistogram,
    write_waits: StoreHistogram,
}

#[derive(Default)]
struct StoreHistogram {
    counts: BTreeMap<String, u64>,
    sums: BTreeMap<String, f64>,
    invalid: bool,
}

impl StoreHistogram {
    fn count(&mut self, labels: BTreeMap<String, String>, value: Option<u64>) {
        self.invalid |= !insert_store(&mut self.counts, labels, value);
    }

    fn sum(&mut self, labels: BTreeMap<String, String>, value: Option<f64>) {
        self.invalid |= !insert_store(&mut self.sums, labels, value);
    }

    /// `Ok(None)` means that the server does not have the histogram.
    fn totals(&self) -> Result<Option<HistogramTotals>, InvalidHistogram> {
        if self.invalid || !self.counts.keys().eq(self.sums.keys()) {
            return Err(InvalidHistogram);
        }
        if self.counts.is_empty() {
            return Ok(None);
        }
        let count = self
            .counts
            .values()
            .try_fold(0u64, |total, count| total.checked_add(*count))
            .ok_or(InvalidHistogram)?;
        let sum_seconds = self.sums.values().sum::<f64>();
        if !sum_seconds.is_finite() {
            return Err(InvalidHistogram);
        }
        Ok(Some(HistogramTotals { count, sum_seconds }))
    }
}

struct InvalidHistogram;

fn insert_store<T>(
    stores: &mut BTreeMap<String, T>,
    mut labels: BTreeMap<String, String>,
    value: Option<T>,
) -> bool {
    match (labels.remove("store"), value) {
        (Some(store), Some(value)) if labels.is_empty() => stores.insert(store, value).is_none(),
        _ => false,
    }
}

impl<'a> SnapshotParser<'a> {
    fn connections(&mut self, labels: &BTreeMap<String, String>, integer: Option<u64>) {
        let listener = (labels.len() == 1)
            .then(|| labels.get("listener"))
            .flatten()
            .and_then(|listener| listener.parse::<u64>().ok());
        if let Some((listener, value)) = listener.zip(integer) {
            if !self.connection_listeners.insert(listener) {
                self.invalid_connections = true;
            }
            if let Some(total) = self.connection_total.checked_add(value) {
                self.connection_total = total;
            } else {
                self.invalid_connections = true;
            }
        } else {
            self.invalid_connections = true;
        }
    }

    fn rejections(&mut self, labels: &BTreeMap<String, String>, integer: Option<u64>) {
        if let Some(reason) = labels.get("reason").filter(|v| {
            matches!(
                v.as_str(),
                "connection_attempts_per_ip"
                    | "attempt_tracking_full"
                    | "max_unauthenticated_connections"
                    | "max_connections_per_ip"
                    | "connection_tracking_full"
            )
        }) {
            let key = (reason.clone(), labels.get("listener").cloned());
            if !self.policies.insert(key) || integer.is_none() {
                self.bad_policies.insert(reason.clone());
                self.result.invalid_samples = true;
            } else if let Some(number) = integer {
                let previous = self
                    .result
                    .policy_rejections
                    .entry(reason.clone())
                    .or_default();
                if let Some(sum) = previous.checked_add(number) {
                    *previous = sum;
                } else {
                    self.bad_policies.insert(reason.clone());
                }
            }
        }
    }

    fn sample(
        &mut self,
        name: &'a str,
        labels: BTreeMap<String, String>,
        number: Option<f64>,
        integer: Option<u64>,
    ) {
        if !self.seen.insert(name) {
            self.duplicate.insert(name);
            self.result.invalid_samples = true;
        }
        if number.is_none() {
            self.result.invalid_samples = true;
        }
        match name {
            "process_start_time_seconds" if labels.is_empty() => self.result.process_start = number,
            "process_cpu_seconds_total" if labels.is_empty() => self.result.cpu_seconds = number,
            "process_resident_memory_bytes" if labels.is_empty() => self.result.rss_bytes = integer,
            "process_open_fds" if labels.is_empty() => self.result.open_fds = integer,
            "process_max_fds" if labels.is_empty() => self.result.max_fds = integer,
            "lonewolf_build_info" => {
                if number == Some(1.0)
                    && ["version", "branch", "commit"].iter().all(|key| {
                        labels
                            .get(*key)
                            .is_some_and(|v| crate::config::printable(v, 1024))
                    })
                {
                    self.result.build = Some(labels);
                } else {
                    self.result.invalid_samples = true;
                }
            }
            "lonewolf_router_sessions" => self.result.router_sessions = integer,
            "lonewolf_log_dropped_lines_total" if labels.is_empty() => {
                self.result.dropped_logs = integer
            }
            _ => self.result.invalid_samples = true,
        }
    }

    fn finish(mut self) -> MetricSnapshot {
        if self.invalid_connections {
            self.result.invalid_samples = true;
        } else if !self.connection_listeners.is_empty() {
            self.result.connections = Some(self.connection_total);
        }
        for (histogram, totals) in [
            (&self.commits, &mut self.result.storage_commits),
            (&self.write_waits, &mut self.result.storage_write_waits),
        ] {
            match histogram.totals() {
                Ok(value) => *totals = value,
                Err(InvalidHistogram) => self.result.invalid_samples = true,
            }
        }
        for name in self.duplicate {
            match name {
                "process_start_time_seconds" => self.result.process_start = None,
                "process_cpu_seconds_total" => self.result.cpu_seconds = None,
                "process_resident_memory_bytes" => self.result.rss_bytes = None,
                "process_open_fds" => self.result.open_fds = None,
                "process_max_fds" => self.result.max_fds = None,
                "lonewolf_build_info" => self.result.build = None,
                "lonewolf_router_sessions" => self.result.router_sessions = None,
                "lonewolf_log_dropped_lines_total" => self.result.dropped_logs = None,
                _ => {}
            }
        }
        for reason in self.bad_policies {
            self.result.policy_rejections.remove(&reason);
        }
        self.result
    }
}

fn sample_value(value: &str) -> (Option<f64>, Option<u64>) {
    let mut values = value.split_ascii_whitespace();
    let token = values.next();
    let number = token
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0);
    let number = if values.next().is_some() {
        None
    } else {
        number
    };
    let integer = number.and_then(|number| {
        token
            .and_then(|token| token.parse::<u64>().ok())
            .or_else(|| {
                (number.fract() == 0.0 && number <= (1u64 << 53) as f64).then_some(number as u64)
            })
    });
    (number, integer)
}

pub fn derive_interval(previous: &MetricSnapshot, current: &MetricSnapshot) -> DerivedMetrics {
    let mut result = DerivedMetrics {
        identity_changed: previous
            .process_start
            .zip(current.process_start)
            .is_some_and(|(a, b)| a != b)
            || previous
                .build
                .as_ref()
                .zip(current.build.as_ref())
                .is_some_and(|(a, b)| a != b),
        ..DerivedMetrics::default()
    };
    if let Some((a, b)) = previous.cpu_seconds.zip(current.cpu_seconds) {
        result.counter_decreased |= b < a;
        if !result.identity_changed && b >= a {
            result.cpu_seconds = Some(b - a);
        }
    }
    for (reason, &current) in &current.policy_rejections {
        if let Some(&previous) = previous.policy_rejections.get(reason) {
            if let Some(delta) = current.checked_sub(previous) {
                result.policy_rejections.insert(reason.clone(), delta);
            } else {
                result.counter_decreased = true;
            }
        }
    }
    if result.identity_changed {
        result.policy_rejections.clear();
    }
    result.counter_decreased |= previous
        .dropped_logs
        .zip(current.dropped_logs)
        .is_some_and(|(a, b)| b < a);
    result
}
