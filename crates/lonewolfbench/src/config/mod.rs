// SPDX-License-Identifier: Apache-2.0

use crate::error::{BenchError, BenchResult, ErrorCode};
use serde::{Deserialize, Serialize};
use std::{
    fs,
    net::IpAddr,
    path::{Path, PathBuf},
};

pub const MAX_ACCOUNTS: usize = 100_000;
pub const MAX_PHASE_OPERATIONS: u64 = 10_000_000;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunConfig {
    pub target: TargetConfig,
    pub scenario: ScenarioConfig,
    #[serde(default)]
    pub measurement: MeasurementConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum TargetConfig {
    Local {
        server_binary: PathBuf,
        #[serde(default = "two")]
        server_workers: u16,
        #[serde(default = "pool_size")]
        stanza_pool_size_mib: u64,
        #[serde(default = "default_extensions")]
        extensions: Vec<String>,
    },
    Remote {
        connect_host: String,
        port: u16,
        xmpp_domain: String,
        credentials_file: PathBuf,
        #[serde(default)]
        ca_pem: Option<PathBuf>,
        #[serde(default)]
        metrics_url: Option<String>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScenarioConfig {
    Idle {
        #[serde(default = "connections")]
        connections: usize,
    },
    Messages {
        #[serde(default = "pairs")]
        pairs: usize,
        #[serde(default = "message_rate")]
        rate_per_second: u32,
        #[serde(default = "body_size")]
        body_bytes: usize,
    },
    Churn {
        #[serde(default = "accounts")]
        accounts: usize,
        #[serde(default = "churn_rate")]
        rate_per_second: u32,
    },
    Rooms {
        #[serde(default = "rooms")]
        rooms: usize,
        #[serde(default = "occupants_per_room")]
        occupants_per_room: usize,
        /// The total over all rooms.
        #[serde(default = "room_message_rate")]
        rate_per_second: u32,
        #[serde(default = "body_size")]
        body_bytes: usize,
        #[serde(default)]
        persistent: bool,
    },
    Pep {
        #[serde(default = "groups")]
        groups: usize,
        #[serde(default = "accounts_per_group")]
        accounts_per_group: usize,
        /// Publishes over all groups.
        #[serde(default = "publish_rate")]
        rate_per_second: u32,
        #[serde(default = "body_size")]
        item_bytes: usize,
    },
}

impl ScenarioConfig {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Idle { .. } => "idle",
            Self::Messages { .. } => "messages",
            Self::Churn { .. } => "churn",
            Self::Rooms { .. } => "rooms",
            Self::Pep { .. } => "pep",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MeasurementConfig {
    pub warmup_ms: u64,
    pub duration_ms: u64,
    pub operation_timeout_ms: u64,
    pub setup_timeout_ms: u64,
    pub shutdown_timeout_ms: u64,
    pub ramp_rate_per_second: u32,
    pub connect_concurrency: usize,
    pub driver_workers: usize,
    pub max_in_flight: usize,
    pub max_schedule_lag_ms: u64,
}

impl Default for MeasurementConfig {
    fn default() -> Self {
        Self {
            warmup_ms: 10_000,
            duration_ms: 60_000,
            operation_timeout_ms: 10_000,
            setup_timeout_ms: 900_000,
            shutdown_timeout_ms: 10_000,
            ramp_rate_per_second: 10,
            connect_concurrency: 16,
            driver_workers: 2,
            max_in_flight: 4096,
            max_schedule_lag_ms: 100,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MetricsConfig {
    pub interval_ms: u64,
    pub timeout_ms: u64,
}
impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            interval_ms: 1000,
            timeout_ms: 2000,
        }
    }
}

fn two() -> u16 {
    2
}
fn pool_size() -> u64 {
    256
}

fn default_extensions() -> Vec<String> {
    vec!["roster".into(), "offline".into()]
}

fn connections() -> usize {
    100
}
fn pairs() -> usize {
    50
}
fn message_rate() -> u32 {
    1000
}
fn body_size() -> usize {
    256
}
fn accounts() -> usize {
    64
}
fn churn_rate() -> u32 {
    20
}
fn rooms() -> usize {
    10
}
fn occupants_per_room() -> usize {
    50
}
fn room_message_rate() -> u32 {
    100
}
fn groups() -> usize {
    10
}
fn accounts_per_group() -> usize {
    20
}
fn publish_rate() -> u32 {
    100
}

fn invalid(context: &'static str) -> BenchError {
    BenchError::new(ErrorCode::InvalidConfig, context)
}
fn require(condition: bool, context: &'static str) -> BenchResult<()> {
    if condition {
        Ok(())
    } else {
        Err(invalid(context))
    }
}

pub fn printable(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.chars().count() <= max
        && !value.trim().is_empty()
        && value.chars().all(|c| !c.is_control())
}

pub fn normalize_dns(value: &str) -> BenchResult<String> {
    let value = value.strip_suffix('.').unwrap_or(value);
    require(
        !value.is_empty() && value.len() <= 253 && value.is_ascii(),
        "invalid DNS name",
    )?;
    for label in value.split('.') {
        require(
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid DNS name",
        )?;
    }
    require(
        value.parse::<IpAddr>().is_err(),
        "DNS name cannot be an IP address",
    )?;
    Ok(value.to_ascii_lowercase())
}

pub fn validate_metrics_url(value: &str) -> BenchResult<()> {
    let uri: http::Uri = value.parse().map_err(|_| invalid("invalid metrics URL"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| invalid("metrics URL requires a host"))?;
    let host = authority.host();
    require(
        !host.is_empty() && !authority.as_str().contains('@'),
        "invalid metrics authority",
    )?;
    let port_suffix = authority
        .as_str()
        .strip_prefix(host)
        .ok_or_else(|| invalid("invalid metrics authority"))?;
    require(
        port_suffix.is_empty()
            || port_suffix
                .strip_prefix(':')
                .and_then(|port| port.parse::<u16>().ok())
                .is_some_and(|port| port != 0),
        "invalid metrics port",
    )?;
    if let Some(address) = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        require(
            address.parse::<std::net::Ipv6Addr>().is_ok(),
            "invalid metrics IPv6 address",
        )?;
    } else if host.parse::<IpAddr>().is_err() {
        normalize_dns(host)?;
    }
    require(
        uri.scheme_str() == Some("http")
            && uri.path() == "/metrics"
            && uri.query().is_none()
            && !value.contains('#'),
        "metrics URL must be explicit HTTP with path /metrics",
    )
}

pub fn absolute_path(base: &Path, path: &Path) -> BenchResult<PathBuf> {
    require(!path.as_os_str().is_empty(), "path must not be empty")?;
    Ok(if path.is_absolute() {
        path.to_path_buf()
    } else {
        base.join(path)
    })
}

pub fn validate_new_output(path: &Path) -> BenchResult<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => Err(BenchError::new(
            ErrorCode::OutputExists,
            "output path already exists",
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let parent = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            if parent.is_dir() && path.file_name().is_some() {
                Ok(())
            } else {
                Err(BenchError::new(
                    ErrorCode::InvalidPath,
                    "output parent directory is unavailable",
                ))
            }
        }
        Err(_) => Err(BenchError::new(
            ErrorCode::InvalidPath,
            "cannot inspect output path",
        )),
    }
}

impl RunConfig {
    pub fn load(path: &Path, server_override: Option<&Path>) -> BenchResult<Self> {
        let cwd =
            std::env::current_dir().map_err(|_| invalid("working directory is unavailable"))?;
        let path = absolute_path(&cwd, path)?;
        let metadata = fs::metadata(&path)
            .map_err(|_| BenchError::new(ErrorCode::ConfigRead, "cannot read configuration"))?;
        require(
            metadata.len() <= 1_048_576,
            "configuration exceeds size limit",
        )?;
        let text = fs::read_to_string(&path)
            .map_err(|_| BenchError::new(ErrorCode::ConfigRead, "cannot read configuration"))?;
        let mut config: Self =
            toml::from_str(&text).map_err(|_| invalid("invalid configuration syntax or fields"))?;
        let base = path
            .parent()
            .ok_or_else(|| invalid("configuration directory is unavailable"))?;
        match &mut config.target {
            TargetConfig::Local { server_binary, .. } => {
                *server_binary = match server_override {
                    Some(value) => absolute_path(&cwd, value)?,
                    None => absolute_path(base, server_binary)?,
                };
            }
            TargetConfig::Remote {
                connect_host,
                xmpp_domain,
                credentials_file,
                ca_pem,
                ..
            } => {
                require(
                    server_override.is_none(),
                    "server override requires a local target",
                )?;
                *xmpp_domain = normalize_dns(xmpp_domain)?;
                if connect_host.parse::<IpAddr>().is_err() {
                    *connect_host = normalize_dns(connect_host)?;
                }
                *credentials_file = absolute_path(base, credentials_file)?;
                if let Some(ca) = ca_pem {
                    *ca = absolute_path(base, ca)?;
                }
            }
        }
        config.validate()?;
        Ok(config)
    }

    pub fn account_count(&self) -> usize {
        match self.scenario {
            ScenarioConfig::Idle { connections } => connections,
            ScenarioConfig::Messages { pairs, .. } => pairs.checked_mul(2).unwrap_or_default(),
            ScenarioConfig::Churn { accounts, .. } => accounts,
            ScenarioConfig::Rooms {
                rooms,
                occupants_per_room,
                ..
            } => rooms.checked_mul(occupants_per_room).unwrap_or_default(),
            ScenarioConfig::Pep {
                groups,
                accounts_per_group,
                ..
            } => groups.checked_mul(accounts_per_group).unwrap_or_default(),
        }
    }

    pub fn offered_rate(&self) -> Option<u32> {
        match self.scenario {
            ScenarioConfig::Idle { .. } => None,
            ScenarioConfig::Messages {
                rate_per_second, ..
            }
            | ScenarioConfig::Churn {
                rate_per_second, ..
            }
            | ScenarioConfig::Rooms {
                rate_per_second, ..
            }
            | ScenarioConfig::Pep {
                rate_per_second, ..
            } => Some(rate_per_second),
        }
    }

    /// Message copies or notifications that the server is asked to deliver each second.
    pub fn delivery_rate(&self) -> usize {
        match self.scenario {
            ScenarioConfig::Rooms {
                occupants_per_room: members,
                rate_per_second,
                ..
            }
            | ScenarioConfig::Pep {
                accounts_per_group: members,
                rate_per_second,
                ..
            } => members.saturating_mul(rate_per_second as usize),
            _ => 0,
        }
    }

    fn validate_rooms(&self) -> BenchResult<()> {
        let ScenarioConfig::Rooms {
            rooms,
            occupants_per_room,
            body_bytes,
            persistent,
            ..
        } = self.scenario
        else {
            return Ok(());
        };
        require((1..=1000).contains(&rooms), "room count is out of bounds")?;
        require(
            (2..=1000).contains(&occupants_per_room),
            "occupants per room are out of bounds",
        )?;
        require(
            (1..=7168).contains(&body_bytes),
            "room body size is out of bounds",
        )?;
        require(
            self.delivery_rate() <= 250_000,
            "delivery rate is out of bounds",
        )?;
        match &self.target {
            TargetConfig::Local { extensions, .. } => require(
                extensions.iter().any(|extension| extension == "muc"),
                "rooms require the muc extension",
            ),
            TargetConfig::Remote { .. } => {
                require(!persistent, "persistent rooms require a local target")
            }
        }
    }

    fn validate_pep(&self) -> BenchResult<()> {
        let ScenarioConfig::Pep {
            groups,
            accounts_per_group,
            item_bytes,
            ..
        } = self.scenario
        else {
            return Ok(());
        };
        require((1..=1000).contains(&groups), "group count is out of bounds")?;
        require(
            (2..=200).contains(&accounts_per_group),
            "accounts per group are out of bounds",
        )?;
        require(
            (1..=240_000).contains(&item_bytes),
            "item size is out of bounds",
        )?;
        // A session gets the newest items of its group at once, and the server queues 16 MiB for it.
        require(
            accounts_per_group * item_bytes <= 12_000_000,
            "items of a group are too large together",
        )?;
        require(
            self.delivery_rate() <= 250_000,
            "notification rate is out of bounds",
        )?;
        let TargetConfig::Local { extensions, .. } = &self.target else {
            return Err(invalid("pep requires a local target"));
        };
        require(
            ["roster", "disco", "pep"]
                .iter()
                .all(|required| extensions.iter().any(|extension| extension == required)),
            "pep requires the roster, disco and pep extensions",
        )
    }

    pub fn validate(&self) -> BenchResult<()> {
        self.validate_rooms()?;
        self.validate_pep()?;
        require(
            (1..=MAX_ACCOUNTS).contains(&self.account_count()),
            "account count is out of bounds",
        )?;
        if let ScenarioConfig::Messages { body_bytes, .. } = self.scenario {
            require(
                (1..=65_536).contains(&body_bytes),
                "body size is out of bounds",
            )?;
        }
        match &self.target {
            TargetConfig::Local {
                server_binary,
                server_workers,
                stanza_pool_size_mib,
                extensions,
            } => {
                require(
                    !server_binary.as_os_str().is_empty(),
                    "server binary path is empty",
                )?;
                require(
                    (1..=256).contains(server_workers),
                    "server workers are out of bounds",
                )?;
                require(
                    *stanza_pool_size_mib >= 8
                        && stanza_pool_size_mib.is_power_of_two()
                        && stanza_pool_size_mib
                            .checked_mul(1_048_576)
                            .and_then(|v| usize::try_from(v).ok())
                            .is_some(),
                    "invalid stanza pool size",
                )?;
                require(
                    (1..=16).contains(&extensions.len()),
                    "server extension count is out of bounds",
                )?;
                for (index, extension) in extensions.iter().enumerate() {
                    require(
                        !extension.is_empty()
                            && extension.bytes().all(|byte| {
                                byte.is_ascii_lowercase()
                                    || byte.is_ascii_digit()
                                    || matches!(byte, b'_' | b'-')
                            }),
                        "invalid server extension name",
                    )?;
                    require(
                        !extensions[..index].contains(extension),
                        "duplicate server extension",
                    )?;
                }
            }
            TargetConfig::Remote {
                connect_host,
                port,
                xmpp_domain,
                credentials_file,
                ca_pem,
                metrics_url,
            } => {
                require(*port != 0, "target port must be nonzero")?;
                normalize_dns(xmpp_domain)?;
                if connect_host.parse::<IpAddr>().is_err() {
                    normalize_dns(connect_host)?;
                }
                require(
                    !credentials_file.as_os_str().is_empty()
                        && ca_pem.as_ref().is_none_or(|p| !p.as_os_str().is_empty()),
                    "remote input path is empty",
                )?;
                if let Some(url) = metrics_url {
                    validate_metrics_url(url)?;
                }
            }
        }
        let m = &self.measurement;
        require(
            (1..=3_600_000).contains(&m.duration_ms),
            "measurement duration is out of bounds",
        )?;
        require(
            (1..=600_000).contains(&m.operation_timeout_ms)
                && (1..=600_000).contains(&m.shutdown_timeout_ms)
                && (1..=86_400_000).contains(&m.setup_timeout_ms),
            "timeout is out of bounds",
        )?;
        require(
            (1..=256).contains(&m.driver_workers),
            "driver workers are out of bounds",
        )?;
        require(
            (1..=65_536).contains(&m.connect_concurrency)
                && (1..=65_536).contains(&m.max_in_flight),
            "concurrency is out of bounds",
        )?;
        require(
            (1..=1000).contains(&m.max_schedule_lag_ms)
                && m.max_schedule_lag_ms < m.operation_timeout_ms,
            "schedule lag must be between 1 and 1000 ms and below the operation timeout",
        )?;
        for rate in std::iter::once(m.ramp_rate_per_second).chain(self.offered_rate()) {
            require((1..=1_000_000).contains(&rate), "rate is out of bounds")?;
        }
        for duration in [m.warmup_ms, m.duration_ms] {
            require(
                duration
                    .checked_add(m.operation_timeout_ms)
                    .and_then(|v| v.checked_add(m.shutdown_timeout_ms))
                    .and_then(|v| v.checked_mul(1_000_000))
                    .is_some(),
                "phase duration overflow",
            )?;
            if let Some(rate) = self.offered_rate() {
                let count = (u128::from(duration) * u128::from(rate)).div_ceil(1000);
                require(
                    count <= u128::from(MAX_PHASE_OPERATIONS),
                    "phase operation limit exceeded",
                )?;
            }
        }
        require(
            (1000..=60_000).contains(&self.metrics.interval_ms)
                && (1..=10_000).contains(&self.metrics.timeout_ms),
            "metrics timing is out of bounds",
        )?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
