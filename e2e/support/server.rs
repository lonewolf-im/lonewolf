// SPDX-License-Identifier: Apache-2.0

use std::fs;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use lonewolf_core::test_support::spawn_child;
use lonewolf_extension::RegistrationError;
use lonewolf_storage::{RedbStorage, StorageError, StorageErrorKind};
use lonewolf_util::arena::GlobalChunkAllocator;
use parking_lot::{Condvar as PlCondvar, Mutex as PlMutex};
use rustls::{ClientConfig, RootCertStore, SupportedProtocolVersion};

use super::readiness::ReadinessSocket;
use super::{Client, PlainClient, Signal, TIMEOUT, TestResult, tls};

const MAX_ACTIVE_SERVERS: usize = 4;

struct ServerSlots {
    active: usize,
    holders: Vec<thread::ThreadId>,
}

static SERVER_SLOTS: PlMutex<ServerSlots> = PlMutex::new(ServerSlots {
    active: 0,
    holders: Vec::new(),
});
static SERVER_SLOT: PlCondvar = PlCondvar::new();

const RUN_FAILURE: &str = "run-failure.json";

#[derive(serde::Deserialize, serde::Serialize)]
enum RunFailure {
    ComponentSecret {
        domain: String,
        message: String,
        invalid_data: bool,
        raw_os_error: Option<i32>,
    },
    ServiceDomain {
        domain: String,
    },
    ServiceRoute {
        domain: String,
    },
    Extensions {
        host: String,
        source: RegistrationFailure,
    },
    RouterFailed {
        shard_id: usize,
    },
    ServiceStart {
        domain: String,
        kind: String,
    },
}

#[derive(serde::Deserialize, serde::Serialize)]
enum RegistrationFailure {
    InvalidOptions { extension: String, reason: String },
}

fn builtin_extension(name: &str) -> Option<&'static str> {
    lonewolf_extension::builtin::<GlobalChunkAllocator, RedbStorage>("")
        .iter()
        .map(|factory| factory.name())
        .find(|builtin| *builtin == name)
}

impl RunFailure {
    fn from_error(error: &lonewolf_core::RunError) -> Option<Self> {
        match error {
            lonewolf_core::RunError::ComponentSecret { domain, source } => {
                Some(Self::ComponentSecret {
                    domain: domain.clone(),
                    message: source.to_string(),
                    invalid_data: source.kind() == io::ErrorKind::InvalidData,
                    raw_os_error: source.raw_os_error(),
                })
            }
            lonewolf_core::RunError::ServiceDomain { domain } => Some(Self::ServiceDomain {
                domain: domain.clone(),
            }),
            lonewolf_core::RunError::ServiceRoute { domain } => Some(Self::ServiceRoute {
                domain: domain.clone(),
            }),
            lonewolf_core::RunError::Extensions {
                host,
                source: RegistrationError::InvalidOptions { extension, reason },
            } if builtin_extension(extension).is_some() => Some(Self::Extensions {
                host: host.clone(),
                source: RegistrationFailure::InvalidOptions {
                    extension: (*extension).into(),
                    reason: reason.clone(),
                },
            }),
            lonewolf_core::RunError::RouterFailed(failure) => Some(Self::RouterFailed {
                shard_id: failure.shard_id,
            }),
            lonewolf_core::RunError::ServiceStart { domain, source } => Some(Self::ServiceStart {
                domain: domain.clone(),
                kind: source.kind().as_str().into(),
            }),
            _ => None,
        }
    }

    fn into_error(self) -> lonewolf_core::RunError {
        match self {
            Self::ServiceDomain { domain } => lonewolf_core::RunError::ServiceDomain { domain },
            Self::ServiceRoute { domain } => lonewolf_core::RunError::ServiceRoute { domain },
            Self::Extensions {
                host,
                source: RegistrationFailure::InvalidOptions { extension, reason },
            } => lonewolf_core::RunError::Extensions {
                host,
                source: RegistrationError::InvalidOptions {
                    extension: builtin_extension(&extension).unwrap_or_default(),
                    reason,
                },
            },
            Self::RouterFailed { shard_id } => {
                lonewolf_core::RunError::RouterFailed(lonewolf_core::RouterFailure { shard_id })
            }
            Self::ServiceStart { domain, kind } => lonewolf_core::RunError::ServiceStart {
                domain,
                source: StorageError::new(
                    StorageErrorKind::ALL
                        .into_iter()
                        .find(|known| known.as_str() == kind)
                        .unwrap_or(StorageErrorKind::Other),
                ),
            },
            Self::ComponentSecret {
                domain,
                message,
                invalid_data,
                raw_os_error,
            } => {
                let source = match raw_os_error {
                    Some(code) => io::Error::from_raw_os_error(code),
                    None => io::Error::new(
                        if invalid_data {
                            io::ErrorKind::InvalidData
                        } else {
                            io::ErrorKind::Other
                        },
                        message,
                    ),
                };
                lonewolf_core::RunError::ComponentSecret { domain, source }
            }
        }
    }
}

pub(super) struct C2sSuitePermit {
    owner: thread::ThreadId,
}

impl C2sSuitePermit {
    pub(super) fn acquire() -> Self {
        let [permit] = Self::take();
        permit
    }

    pub(super) fn pair() -> [Self; 2] {
        Self::take()
    }

    /// Takes all `N` slots at once, and refuses to wait while the calling thread already holds one.
    ///
    /// Waiting while holding a slot deadlocks the shared-process run as soon as every slot belongs
    /// to a test that waits for another, so that misuse fails deterministically instead.
    fn take<const N: usize>() -> [Self; N] {
        let owner = thread::current().id();
        let mut slots = SERVER_SLOTS.lock();
        assert!(
            !slots.holders.contains(&owner),
            "this test already holds a protocol server; drop it before starting another \
             (a shadowed or reassigned suite stays alive until the end of its scope), \
             or start federated servers together"
        );
        SERVER_SLOT.wait_while(&mut slots, |slots| slots.active + N > MAX_ACTIVE_SERVERS);
        slots.active += N;
        slots.holders.extend([owner; N]);
        [(); N].map(|()| Self { owner })
    }
}

fn spawn_process(directory: &Path, readiness: &ReadinessSocket) -> TestResult<Child> {
    super::clock::prepare(directory)?;
    super::federation::remove_shutdown_receipt(directory)?;
    match fs::remove_file(directory.join(RUN_FAILURE)) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let mut command = Command::new(std::env::current_exe()?);
    readiness
        .configure(&mut command)
        .args([
            "--exact",
            "support::server::server_process",
            "--ignored",
            "--nocapture",
        ])
        .env("LONEWOLF_PROTOCOL_TEST_SERVER", "1")
        .current_dir(directory)
        .env("LONEWOLF_WORKER_COUNT", "2")
        .stdout(Stdio::null())
        .stderr(fs::File::create(directory.join("server.log"))?);
    spawn_child(&mut command).map_err(|error| super::context("spawn protocol server", error.into()))
}

impl Drop for C2sSuitePermit {
    fn drop(&mut self) {
        let mut slots = SERVER_SLOTS.lock();
        slots.active -= 1;
        if let Some(index) = slots.holders.iter().position(|owner| *owner == self.owner) {
            slots.holders.swap_remove(index);
        }
        SERVER_SLOT.notify_all();
    }
}

pub struct C2sSuite {
    permit: Option<C2sSuitePermit>,
    pub domain: String,
    completion: Option<super::federation::ProcessReceipts>,
    reaped: bool,
    child: Child,
    directory: tempfile::TempDir,
    readiness: ReadinessSocket,
    pub address: SocketAddr,
    pub s2s: Option<Vec<SocketAddr>>,
    pub component: Option<Vec<SocketAddr>>,
    federation_enabled: bool,
    listeners: Vec<SocketAddr>,
    metrics: SocketAddr,
    pub tls: Arc<ClientConfig>,
    tls_roots: RootCertStore,
}

impl C2sSuite {
    #[expect(
        clippy::unnecessary_wraps,
        reason = "The ACME fixture implements this shared client interface with no override."
    )]
    pub(super) fn client_domain_override(&self) -> Option<&str> {
        Some(&self.domain)
    }

    pub fn fixture_path(&self) -> &Path {
        self.directory.path()
    }

    pub fn start() -> TestResult<Self> {
        Self::configured("", "")
    }

    pub fn direct_tls() -> TestResult<Self> {
        Self::configured("tls_mode = 'direct'", "")
    }

    pub fn metrics_address(&self) -> SocketAddr {
        self.metrics
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn scrape_metrics(&self) -> TestResult<String> {
        let mut stream = TcpStream::connect_timeout(&self.metrics_address(), TIMEOUT)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        stream
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        let (_, body) = response
            .split_once("\r\n\r\n")
            .ok_or("missing metrics response body")?;
        Ok(body.to_owned())
    }

    pub fn wait_for_metric(&self, sample: &str) -> TestResult<String> {
        self.wait_for_metrics(sample, |body| body.lines().any(|line| line == sample))
    }

    pub fn metric_value(&self, series: &str) -> TestResult<u64> {
        let metrics = self.scrape_metrics()?;
        let value = metrics
            .lines()
            .filter_map(|line| line.split_once(' '))
            .find_map(|(name, value)| (name == series).then_some(value))
            .ok_or_else(|| format!("missing metric {series}"))?;
        Ok(value.parse()?)
    }

    pub fn wait_for_metrics(
        &self,
        expected: &str,
        ready: impl Fn(&str) -> bool,
    ) -> TestResult<String> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let body = self.scrape_metrics()?;
            if ready(&body) {
                return Ok(body);
            }
            if Instant::now() >= deadline {
                return Err(format!("missing metrics {expected}: {body}").into());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn wait_for_closed(&self, outcome: &str, count: u64) -> TestResult {
        let series = format!(",outcome=\"{outcome}\"}} ");
        self.wait_for_metrics(
            &format!("{count} connections closed with {outcome}"),
            |body| {
                body.lines()
                    .filter(|line| line.starts_with("lonewolf_c2s_connections_closed_total{"))
                    .filter_map(|line| line.split_once(&series))
                    .filter_map(|(_, value)| value.parse::<u64>().ok())
                    .sum::<u64>()
                    >= count
            },
        )?;
        Ok(())
    }

    pub fn wait_for_signal(&self, signal: Signal, count: u64) -> TestResult {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let raised = self.signal_count(signal)?;
            if raised >= count {
                return Ok(());
            }
            if Instant::now() >= deadline {
                let logs = fs::read_to_string(self.directory.path().join("server.log"))?;
                return Err(format!("{signal:?} raised {raised} of {count} times: {logs}").into());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn signal_count(&self, signal: Signal) -> TestResult<u64> {
        match fs::metadata(signal.path(self.fixture_path())) {
            Ok(metadata) => Ok(metadata.len()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(0),
            Err(error) => Err(error.into()),
        }
    }

    pub fn stop_with_s2s_state(
        &mut self,
    ) -> TestResult<Option<lonewolf_core::test_support::S2sShutdownState>> {
        self.stop()?;
        let status = self.child.try_wait()?.ok_or("server has not been reaped")?;
        if !self.reaped || !status.success() {
            return Err("server did not complete successfully".into());
        }
        super::federation::read_shutdown_receipt(self.directory.path(), self.child.id())
    }

    pub fn stop_with_component_state(
        &mut self,
    ) -> TestResult<Option<lonewolf_core::test_support::ComponentShutdownState>> {
        self.stop()?;
        let status = self.child.try_wait()?.ok_or("server has not been reaped")?;
        if !self.reaped || !status.success() {
            return Err("server did not complete successfully".into());
        }
        super::federation::read_component_shutdown_receipt(self.directory.path(), self.child.id())
    }

    pub fn with_extensions(extensions: &str) -> TestResult<Self> {
        Self::with_hosts(&format!("[hosts.localhost]\nextensions = [{extensions}]"))
    }

    pub fn with_extensions_and_setup(
        extensions: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_setup(
            "",
            "",
            10,
            &format!("[hosts.localhost]\nextensions = [{extensions}]"),
            setup,
        )
    }

    pub fn with_extensions_limits_and_setup(
        extensions: &str,
        limits: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_setup(
            "",
            limits,
            10,
            &format!("[hosts.localhost]\nextensions = [{extensions}]"),
            setup,
        )
    }

    pub fn with_hosts_limits_and_setup(
        hosts: &str,
        limits: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_setup("", limits, 10, hosts, setup)
    }

    pub fn with_hosts(hosts: &str) -> TestResult<Self> {
        Self::settings("", "", 10, hosts)
    }

    pub fn with_components(domains: &str) -> TestResult<Self> {
        Self::with_components_and_setup(domains, "", |_| Ok(()))
    }

    pub fn with_components_and_setup(
        domains: &str,
        hosts: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::component_settings(domains, hosts, "", setup)
    }

    pub fn with_components_limits(domains: &str, limits: &str) -> TestResult<Self> {
        Self::component_settings(domains, "", limits, |_| Ok(()))
    }

    fn component_settings(
        domains: &str,
        hosts: &str,
        limits: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_setup("", limits, 10, hosts, |directory| {
            let mut file = fs::OpenOptions::new()
                .append(true)
                .open(directory.join("lonewolf.toml"))?;
            writeln!(
                file,
                "\n[[components.listeners]]\naddress = \"127.0.0.1:0\"\n{domains}"
            )?;
            setup(directory)
        })
    }

    pub fn with_hosts_and_setup(
        hosts: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_setup("", "", 10, hosts, setup)
    }

    pub fn with_hosts_and_profile(hosts: &str, default: &str) -> TestResult<Self> {
        Self::settings_with_profile("", "", 10, hosts, Some(default), |_| Ok(()))
    }

    pub fn with_limits(limits: &str) -> TestResult<Self> {
        Self::configured("", limits)
    }

    pub fn with_profile_settings(default: &str, limits: &str) -> TestResult<Self> {
        Self::settings_with_profile("", limits, 10, "", Some(default), |_| Ok(()))
    }

    pub fn with_auth_mechanisms(mechanisms: &[&str]) -> TestResult<Self> {
        let listener = format!(
            "auth_mechanisms = [{}]",
            mechanisms
                .iter()
                .map(|name| format!("'{name}'"))
                .collect::<Vec<_>>()
                .join(", ")
        );
        Self::configured(&listener, "")
    }

    fn configured(listener: &str, limits: &str) -> TestResult<Self> {
        Self::settings(listener, limits, 10, "")
    }

    pub fn with_listener_setup(
        listener: &str,
        limits: &str,
        hosts: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_profile(listener, limits, 10, hosts, Some("default"), setup)
    }

    pub fn resource_limit(limit: usize) -> TestResult<Self> {
        Self::settings("", "", limit, "")
    }

    fn settings(listener: &str, limits: &str, resources: usize, hosts: &str) -> TestResult<Self> {
        Self::settings_with_setup(listener, limits, resources, hosts, |_| Ok(()))
    }

    fn settings_with_setup(
        listener: &str,
        limits: &str,
        resources: usize,
        hosts: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_profile(listener, limits, resources, hosts, None, setup)
    }

    fn settings_with_profile(
        listener: &str,
        limits: &str,
        resources: usize,
        hosts: &str,
        default: Option<&str>,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_federation(listener, limits, resources, hosts, default, None, setup)
    }

    pub fn with_federation_and_setup(
        hosts: &str,
        federation: &str,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        Self::settings_with_federation("", "", 10, hosts, None, Some(federation), setup)
    }

    fn settings_with_federation(
        listener: &str,
        limits: &str,
        resources: usize,
        hosts: &str,
        default: Option<&str>,
        federation: Option<&str>,
        setup: impl FnOnce(&Path) -> TestResult,
    ) -> TestResult<Self> {
        let federation_enabled = federation.is_some();
        let federation = federation.unwrap_or("[s2s]\nenabled = false");
        let permit = C2sSuitePermit::acquire();
        let directory = tempfile::tempdir()?;
        let tls_roots = tls::configure(directory.path())?;
        let tls = tls::client_config(tls_roots.clone(), rustls::DEFAULT_VERSIONS)?;
        let default = default.map_or_else(String::new, |name| format!("default = {name:?}"));
        fs::write(
            directory.path().join("lonewolf.toml"),
            format!(
                r#"
[xmpp]
stanza_pool_size_mib = 8
default_host = "localhost"
[metrics]
enabled = true
address = "127.0.0.1:0"
[[c2s.listeners]]
address = "127.0.0.1:0"
{listener}
{hosts}
{federation}
[hosts.localhost.tls]
certificate_chain_path = "certificate.pem"
private_key_path = "private-key.pem"
[limits.c2s]
max_resources_per_account = {resources}
{default}
[limits.c2s.profiles.default]
{limits}
"#
            ),
        )?;
        setup(directory.path())?;
        let readiness = ReadinessSocket::bind()?;
        let child = spawn_process(directory.path(), &readiness)?;
        let mut server = Self {
            permit: Some(permit),
            domain: "localhost".into(),
            completion: None,
            reaped: false,
            child,
            directory,
            readiness,
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            listeners: Vec::new(),
            s2s: None,
            component: None,
            federation_enabled,
            metrics: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            tls: Arc::new(tls),
            tls_roots,
        };
        server.wait_until_ready()?;
        Ok(server)
    }

    pub fn federated(host: super::federation::FederatedHost) -> TestResult<Self> {
        Self::federated_with_permit(host, C2sSuitePermit::acquire())
    }

    pub(super) fn federated_with_permit(
        host: super::federation::FederatedHost,
        permit: C2sSuitePermit,
    ) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let mut certificate_names = Vec::with_capacity(1 + host.certificate_names.len());
        certificate_names.push(host.domain.as_str());
        certificate_names.extend(host.certificate_names.iter().map(String::as_str));
        if let Some(url) = &host.revocation.crl_url {
            host.ca.server_with_crl_urls(
                directory.path(),
                "host",
                &certificate_names,
                std::slice::from_ref(url),
            )?;
        } else {
            host.ca
                .server(directory.path(), "host", &certificate_names)?;
        }
        if host.revocation.public_destinations_only {
            fs::write(directory.path().join("crl-public-destinations-only"), [])?;
        }
        if let Some(interval) = host.revocation.revalidation_interval {
            let millis = interval.as_millis();
            let value = u64::try_from(millis)
                .map_err(|_| "revalidation interval exceeds u64 milliseconds")?;
            if value == 0 || std::time::Duration::from_millis(value) != interval {
                return Err(
                    "revalidation interval must contain positive whole milliseconds".into(),
                );
            }
            fs::write(
                directory.path().join("s2s-revalidation-interval-ms"),
                value.to_string(),
            )?;
        }
        let tls_roots = host.ca.roots()?;
        let tls = tls::client_config(tls_roots.clone(), rustls::DEFAULT_VERSIONS)?;
        let config = format!(
            r#"
[xmpp]
stanza_pool_size_mib = 8
default_host = {domain:?}
[metrics]
enabled = true
address = "127.0.0.1:0"
[[c2s.listeners]]
address = "127.0.0.1:0"
[hosts.{domain:?}]
{host_federation}
extensions = [{extensions}]
[hosts.{domain:?}.tls]
certificate_chain_path = "certificate-host.pem"
private_key_path = "private-key-host.pem"
[s2s]
{enabled}
{bidirectional}
listeners = [{{ address = "127.0.0.1:0" }}]
[s2s.tls]
trust_anchors_path = {anchors:?}
{fetch_crls}
{crls_path}
[s2s.dns]
nameservers = [{dns:?}]
timeout_secs = 1
{extra}
"#,
            domain = host.domain,
            extensions = host.extensions,
            anchors = host.ca.trust_anchors_path(),
            crls_path = host
                .revocation
                .crls_path
                .as_ref()
                .map(|path| format!("crls_path = {path:?}"))
                .unwrap_or_default(),
            fetch_crls = host
                .revocation
                .fetch_crls
                .map(|value| format!("fetch_crls = {value}"))
                .unwrap_or_default(),
            dns = host.dns.to_string(),
            extra = host.extra_toml,
            host_federation = host
                .federation
                .map(|enabled| format!("federation = {enabled}"))
                .unwrap_or_default(),
            enabled = host
                .enabled
                .map(|enabled| format!("enabled = {enabled}"))
                .unwrap_or_default(),
            bidirectional = host
                .bidirectional
                .map(|value| format!("bidirectional = {value}"))
                .unwrap_or_default(),
        );
        let federation_enabled = host.enabled.unwrap_or(true) && host.federation.unwrap_or(true);
        fs::write(directory.path().join("lonewolf.toml"), config)?;
        let readiness = ReadinessSocket::bind()?;
        let child = spawn_process(directory.path(), &readiness)?;
        if let Some(receipts) = &host.completion {
            receipts.lock().spawned.push(child.id());
        }
        let mut server = Self {
            permit: Some(permit),
            domain: host.domain,
            completion: host.completion,
            reaped: false,
            child,
            directory,
            readiness,
            address: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            s2s: None,
            component: None,
            federation_enabled,
            listeners: Vec::new(),
            metrics: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            tls: Arc::new(tls),
            tls_roots,
        };
        server.wait_until_ready()?;
        Ok(server)
    }

    pub fn component_address(&self, listener_id: usize) -> TestResult<SocketAddr> {
        self.component
            .as_ref()
            .and_then(|addresses| addresses.get(listener_id))
            .copied()
            .ok_or_else(|| "missing component listener".into())
    }

    pub fn s2s_addresses(&self) -> TestResult<&[SocketAddr]> {
        self.s2s
            .as_deref()
            .ok_or_else(|| "missing S2S listeners".into())
    }

    fn record_reaped(&mut self, status: std::process::ExitStatus) {
        if !self.reaped {
            if let Some(receipts) = &self.completion {
                receipts.lock().reaped.push((self.child.id(), status));
            }
            self.reaped = true;
        }
    }

    pub fn restart(&mut self) -> TestResult {
        self.stop()?;
        self.child = spawn_process(self.directory.path(), &self.readiness)?;
        self.reaped = false;
        if let Some(receipts) = &self.completion {
            receipts.lock().spawned.push(self.child.id());
        }
        self.wait_until_ready()
    }

    /// Restarts the server with the default pool, which holds several stanzas of the largest size.
    pub fn use_default_stanza_pool(&mut self) -> TestResult {
        let path = self.fixture_path().join("lonewolf.toml");
        let config = fs::read_to_string(&path)?;
        let pool = "stanza_pool_size_mib = 8\n";
        assert!(config.contains(pool));
        fs::write(path, config.replacen(pool, "", 1))?;
        self.restart()
    }

    pub fn tls_with_versions(
        &self,
        versions: &[&'static SupportedProtocolVersion],
    ) -> TestResult<Arc<ClientConfig>> {
        Ok(Arc::new(tls::client_config(
            self.tls_roots.clone(),
            versions,
        )?))
    }

    fn wait_until_ready(&mut self) -> TestResult {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait()? {
                self.record_reaped(status);
                match fs::read(self.directory.path().join(RUN_FAILURE)) {
                    Ok(bytes) => {
                        assert!(!status.success(), "{status}");
                        let failure: RunFailure = serde_json::from_slice(&bytes)?;
                        return Err(failure.into_error().into());
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                let logs = fs::read_to_string(self.directory.path().join("server.log"))?;
                return Err(format!("server exited before readiness: {logs}").into());
            }
            if let Some(readiness) = self.readiness.receive(Duration::from_millis(10))? {
                assert_eq!(readiness.s2s.is_some(), self.federation_enabled);
                self.s2s = readiness.s2s;
                self.component = readiness.component;
                self.address = *readiness.c2s.first().ok_or("no C2S listener is ready")?;
                self.metrics = readiness.metrics.ok_or("metrics service is not ready")?;
                self.listeners = readiness.c2s;
                if let Some(receipts) = &self.completion {
                    receipts.lock().ready.push(self.child.id());
                }
                return Ok(());
            }
            if Instant::now() >= deadline {
                let logs = fs::read_to_string(self.directory.path().join("server.log"))?;
                return Err(format!("server did not become ready: {logs}").into());
            }
        }
    }

    pub fn listener_address(&self, listener_id: usize) -> TestResult<SocketAddr> {
        Ok(*self
            .listeners
            .get(listener_id)
            .ok_or("missing listener address")?)
    }

    pub fn wait_for_failure(&mut self) -> TestResult<lonewolf_core::RunError> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait()? {
                self.record_reaped(status);
                assert_eq!(status.code(), Some(101), "{status}");
                let failure: RunFailure =
                    serde_json::from_slice(&fs::read(self.directory.path().join(RUN_FAILURE))?)?;
                return Ok(failure.into_error());
            }
            if Instant::now() >= deadline {
                return Err("server did not exit after failure".into());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn stop(&mut self) -> TestResult {
        if let Some(status) = self.child.try_wait()? {
            self.record_reaped(status);
            assert!(status.success(), "{status}");
            return Ok(());
        }
        nix::sys::signal::kill(
            nix::unistd::Pid::from_raw(self.child.id().try_into()?),
            nix::sys::signal::Signal::SIGINT,
        )?;
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait()? {
                self.record_reaped(status);
                assert!(status.success(), "{status}");
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err("server did not stop".into());
            }
            thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn tcp_client(&self) -> TestResult<PlainClient> {
        PlainClient::tcp(self)
    }

    pub fn tls_client(&self) -> TestResult<Client> {
        Client::encrypted(self)
    }

    pub fn unauthenticated_client(&self) -> TestResult<Client> {
        Client::secure(self)
    }

    pub fn authenticated_client(&self, username: &str, password: &str) -> TestResult<Client> {
        Client::authenticated(self, username, password)
    }

    pub fn connect(&self, username: &str, password: &str, resource: &str) -> TestResult<Client> {
        Client::connect(self, username, password, resource)
    }

    pub fn admin_get(&self, target: &str) -> TestResult<(u16, serde_json::Value)> {
        let (status, body) = self.admin_exchange(&format!(
            "GET {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ))?;
        Ok((status, serde_json::from_str(&body)?))
    }

    pub fn admin_delete(
        &self,
        target: &str,
        body: Option<&str>,
    ) -> TestResult<(u16, Option<serde_json::Value>)> {
        let request = match body {
            Some(body) => format!(
                "DELETE {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len(),
            ),
            None => {
                format!("DELETE {target} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            }
        };
        let (status, body) = self.admin_exchange(&request)?;
        let body = (!body.is_empty())
            .then(|| serde_json::from_str(&body))
            .transpose()?;
        Ok((status, body))
    }

    fn admin_exchange(&self, request: &str) -> TestResult<(u16, String)> {
        let mut stream = UnixStream::connect(self.fixture_path().join("run/lonewolf/admin.sock"))?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        stream.write_all(request.as_bytes())?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        let (headers, body) = response
            .split_once("\r\n\r\n")
            .ok_or("missing HTTP headers")?;
        let status = headers
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .ok_or("missing HTTP status")?;
        Ok((status.parse()?, body.to_owned()))
    }

    pub fn create_account(&self, username: &str, password: &str) -> TestResult {
        self.create_account_jid(&format!("{username}@{}", self.domain), password)
    }

    pub fn create_account_jid(&self, jid: &str, password: &str) -> TestResult {
        let mut stream = UnixStream::connect(self.fixture_path().join("run/lonewolf/admin.sock"))?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let body = serde_json::json!({
            "jid": jid,
            "password": password,
        })
        .to_string();
        write!(
            stream,
            "POST /v1/accounts HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        assert!(response.starts_with("HTTP/1.1 201 "), "{response}");
        Ok(())
    }

    pub fn change_password(&self, username: &str, password: &str) -> TestResult {
        assert!(
            self.password_change_response(username, password)?
                .starts_with("HTTP/1.1 204 ")
        );
        Ok(())
    }

    pub fn reject_weak_password_change(&self, username: &str, password: &str) -> TestResult {
        let response = self.password_change_response(username, password)?;
        assert!(response.starts_with("HTTP/1.1 400 "));
        let (_, body) = response
            .split_once("\r\n\r\n")
            .ok_or("missing response body")?;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body)?,
            serde_json::json!({"error":{"code":"weak_password"}})
        );
        Ok(())
    }

    fn password_change_response(&self, username: &str, password: &str) -> TestResult<String> {
        let mut stream = UnixStream::connect(self.fixture_path().join("run/lonewolf/admin.sock"))?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let body = serde_json::json!({ "password": password }).to_string();
        write!(
            stream,
            "PUT /v1/accounts/{username}%40{domain}/password HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len(),
            domain = self.domain,
        )?;
        let mut response = String::new();
        stream.read_to_string(&mut response)?;
        Ok(response)
    }

    pub fn delete_account(&self, username: &str) -> TestResult {
        let (status, body) = self.admin_delete(
            &format!("/v1/accounts/{username}%40{domain}", domain = self.domain),
            None,
        )?;
        assert_eq!(status, 204, "{body:?}");
        Ok(())
    }
}

impl C2sSuite {
    pub(super) fn terminate_and_reap(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
            if let Ok(status) = self.child.wait() {
                self.record_reaped(status);
            }
        }
        if self.reaped {
            self.permit.take();
        }
    }
}

impl Drop for C2sSuite {
    fn drop(&mut self) {
        self.terminate_and_reap();
    }
}

#[test]
#[ignore = "subprocess entry point for the protocol fixture"]
fn server_process() -> TestResult {
    if std::env::var_os("LONEWOLF_PROTOCOL_TEST_SERVER").is_none() {
        return Ok(());
    }
    super::clock::serve()?;
    match fs::read_to_string("s2s-revalidation-interval-ms") {
        Ok(marker) => {
            if marker.is_empty() || !marker.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err("invalid revalidation interval marker".into());
            }
            let value: u64 = marker.parse()?;
            if value == 0 {
                return Err("revalidation interval marker must be positive".into());
            }
            lonewolf_core::test_support::set_s2s_revalidation_interval(Duration::from_millis(
                value,
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    match fs::metadata("crl-public-destinations-only") {
        Ok(_) => lonewolf_core::test_support::set_s2s_crl_public_destinations_only(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let state = match lonewolf_core::test_support::run_with_extensions_and_shutdown_state(
        None,
        lonewolf_core::BuildInfo {
            version: "integration-test",
            branch: "test",
            commit: "test",
        },
        super::extensions::catalog()?,
    ) {
        Ok(state) => state,
        Err(error) => {
            if let Some(failure) = RunFailure::from_error(&error) {
                fs::write(RUN_FAILURE, serde_json::to_vec(&failure)?)?;
            }
            return Err(error.to_string().into());
        }
    };
    super::federation::write_shutdown_receipt(&std::env::current_dir()?, state)
}
