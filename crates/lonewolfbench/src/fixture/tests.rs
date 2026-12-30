// SPDX-License-Identifier: Apache-2.0

use super::*;
use lonewolf_storage::{account::AccountReads, offline::OfflineReads, roster::RosterReads};
use std::io::{Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::{num::NonZeroUsize, os::unix::fs::PermissionsExt};

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn config() -> BenchResult<RunConfig> {
    let mut config: RunConfig = toml::from_str("[target]\nmode='local'\nserver_binary='test-executable'\nserver_workers=1\nstanza_pool_size_mib=8\n[scenario]\nkind='idle'\nconnections=1\n[measurement]\nsetup_timeout_ms=10000").map_err(|_| failure("test_config"))?;
    let TargetConfig::Local { server_binary, .. } = &mut config.target else {
        return Err(failure("test_config"));
    };
    *server_binary = std::env::current_exe().map_err(|_| failure("test_executable"))?;
    Ok(config)
}

#[test]
fn server_config_preserves_explicit_extensions() -> TestResult {
    let extensions = ["roster", "offline", "blocking"];
    let configured = extensions.map(String::from);
    let scenario = ScenarioConfig::Idle { connections: 1 };
    let config: toml::Value = toml::from_str(&server_config(64, &configured, &scenario))?;
    let actual = config["hosts"]["localhost"]["extensions"]
        .as_array()
        .ok_or("missing extensions")?
        .iter()
        .map(toml::Value::as_str)
        .collect::<Option<Vec<_>>>()
        .ok_or("invalid extension")?;
    assert_eq!(actual, extensions);
    Ok(())
}

#[test]
fn server_config_bounds_room_occupants_only_for_rooms() -> TestResult {
    let extensions = ["muc".to_string()];
    let rooms = |occupants_per_room| ScenarioConfig::Rooms {
        rooms: 1,
        occupants_per_room,
        rate_per_second: 1,
        body_bytes: 1,
        persistent: false,
    };
    for (occupants, limit) in [(2, 256), (256, 256), (1000, 1000)] {
        let config: toml::Value =
            toml::from_str(&server_config(64, &extensions, &rooms(occupants)))?;
        assert_eq!(
            config["hosts"]["localhost"]["muc"]["max_occupants_per_room"].as_integer(),
            Some(limit)
        );
    }
    for scenario in [
        ScenarioConfig::Idle { connections: 1 },
        ScenarioConfig::Messages {
            pairs: 1,
            rate_per_second: 1,
            body_bytes: 1,
        },
        ScenarioConfig::Churn {
            accounts: 1,
            rate_per_second: 1,
        },
    ] {
        let config: toml::Value = toml::from_str(&server_config(64, &extensions, &scenario))?;
        assert!(config["hosts"]["localhost"].get("muc").is_none());
    }
    Ok(())
}

#[tokio::test]
async fn fixture_seeds_exactly_requested_accounts_and_releases_storage() -> TestResult {
    let cpu = CpuPool::new(NonZeroUsize::MIN);
    let mut fixture = LocalFixture::prepare(&config()?, &cpu).await?;
    let directory = fixture
        .directory
        .as_ref()
        .ok_or("directory")?
        .path()
        .to_owned();
    assert_eq!(
        std::fs::metadata(&directory)?.permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        std::fs::metadata(directory.join("key.pem"))?
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let storage = RedbStorage::open(directory.join("accounts.redb"))?;
    let read = storage.begin_read().await?;
    let accounts = read
        .accounts_after(None, const { NonZeroUsize::new(2).unwrap() })
        .await?;
    assert_eq!(accounts.len(), 1);
    assert_eq!(accounts[0].key.as_str(), "bench-000000@localhost");
    assert_eq!(read.offline_count(&accounts[0].key).await?, 0);
    assert!(
        read.roster(&accounts[0].key, Default::default())
            .await?
            .items
            .is_empty()
    );
    drop(read);
    drop(storage);
    assert_eq!(fixture.credentials().len(), 1);
    assert!(fixture.server_log().is_none());
    assert_eq!(
        fixture.stop(Duration::from_secs(1)).await?,
        StopOutcome::NotStarted
    );
    assert!(!directory.exists());
    assert!(fixture.credentials().is_empty());
    Ok(())
}

#[test]
fn fixture_profile_rejects_workloads_above_declared_limits() -> TestResult {
    let mut config = config()?;
    config.scenario = ScenarioConfig::Churn {
        accounts: 1,
        rate_per_second: 1_000_001,
    };
    assert!(validate_limits(&config).is_err());
    config.scenario = ScenarioConfig::Messages {
        pairs: 1,
        rate_per_second: 1_000_000,
        body_bytes: 65_536,
    };
    assert!(validate_limits(&config).is_err());
    Ok(())
}

#[tokio::test]
async fn failed_start_remains_owned_until_stop() -> TestResult {
    let cpu = CpuPool::new(NonZeroUsize::MIN);
    let mut fixture = LocalFixture::prepare(&config()?, &cpu).await?;
    let directory = fixture
        .directory
        .as_ref()
        .ok_or("directory")?
        .path()
        .to_owned();
    let error = fixture
        .start(Instant::now() + Duration::from_secs(10))
        .await
        .err()
        .ok_or("test executable unexpectedly started as a server")?;
    assert_eq!(error.context(), "fixture_startup_exit");
    fixture.stop(Duration::from_secs(1)).await?;
    assert!(fixture.server_log().is_some());
    assert!(!directory.exists());
    Ok(())
}

#[tokio::test]
async fn exit_after_closing_stderr_is_reported_as_a_startup_exit() -> TestResult {
    let scripts = tempfile::tempdir()?;
    let server = scripts.path().join("server");
    std::fs::write(&server, "#!/bin/sh\nexec 2>&-\nsleep 0.3\nexit 3\n")?;
    std::fs::set_permissions(&server, std::fs::Permissions::from_mode(0o755))?;
    let mut config = config()?;
    let TargetConfig::Local { server_binary, .. } = &mut config.target else {
        return Err("local target".into());
    };
    *server_binary = server;
    let cpu = CpuPool::new(NonZeroUsize::MIN);
    let mut fixture = LocalFixture::prepare(&config, &cpu).await?;
    let error = fixture
        .start(Instant::now() + Duration::from_secs(10))
        .await
        .err()
        .ok_or("script unexpectedly started as a server")?;
    assert_eq!(error.context(), "fixture_startup_exit");
    fixture.stop(Duration::from_secs(1)).await?;
    Ok(())
}

#[test]
#[ignore = "subprocess entry point for the owned-child force-kill fixture"]
fn owned_child_helper() -> TestResult {
    if std::env::var_os("LONEWOLF_BENCH_TEST_CHILD").is_none() {
        return Ok(());
    }
    // This helper must ignore SIGTERM to exercise the owner's force-kill path.
    unsafe {
        nix::libc::signal(nix::libc::SIGTERM, nix::libc::SIG_IGN);
    }
    let mut parent = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned()?);
    parent.write_all(&[1])?;
    std::io::copy(&mut parent, &mut std::io::sink())?;
    Ok(())
}

fn attach_ignoring_child(
    fixture: &mut LocalFixture,
) -> Result<UnixStream, Box<dyn std::error::Error>> {
    let (mut parent, child_socket) = UnixStream::pair()?;
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "fixture::tests::owned_child_helper",
            "--ignored",
            "--nocapture",
        ])
        .env("LONEWOLF_BENCH_TEST_CHILD", "1")
        .stdin(Stdio::from(OwnedFd::from(child_socket)))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()?;
    let stderr = child.stderr.take().ok_or("stderr")?;
    fixture.child = Some(child);
    fixture.collector = Some(Collector::start(stderr)?);
    parent.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut ready = [0];
    parent.read_exact(&mut ready)?;
    assert_eq!(ready, [1]);
    Ok(parent)
}

fn cancel_pending_stop(fixture: &mut LocalFixture) {
    {
        use std::future::Future as _;
        let mut stop = std::pin::pin!(fixture.stop(Duration::from_secs(2)));
        assert!(
            stop.as_mut()
                .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                .is_pending()
        );
    }
    assert!(fixture.stop_requested);
}

#[tokio::test]
async fn cancelled_stop_keeps_owners_for_resumed_force_kill_and_reap() -> TestResult {
    let cpu = CpuPool::new(NonZeroUsize::MIN);
    let mut fixture = LocalFixture::prepare(&config()?, &cpu).await?;
    let _parent = attach_ignoring_child(&mut fixture)?;
    tokio::time::pause();
    let directory = fixture
        .directory
        .as_ref()
        .ok_or("directory")?
        .path()
        .to_owned();
    cancel_pending_stop(&mut fixture);
    assert!(fixture.child.is_some());
    assert!(fixture.collector.is_some());
    assert_eq!(
        fixture.stop(Duration::from_millis(10)).await?,
        StopOutcome::Forced
    );
    assert!(fixture.reaped);
    assert!(!directory.exists());
    assert!(
        fixture
            .server_log()
            .is_some_and(|log| log.ends_with(b"[server killed after the shutdown timeout]\n"))
    );
    Ok(())
}

#[tokio::test]
async fn drop_kills_and_reaps_after_cancelled_stop() -> TestResult {
    let cpu = CpuPool::new(NonZeroUsize::MIN);
    let mut fixture = LocalFixture::prepare(&config()?, &cpu).await?;
    let _parent = attach_ignoring_child(&mut fixture)?;
    tokio::time::pause();
    let directory = fixture
        .directory
        .as_ref()
        .ok_or("directory")?
        .path()
        .to_owned();
    let pid = i32::try_from(fixture.child.as_ref().ok_or("child")?.id())?;
    cancel_pending_stop(&mut fixture);
    drop(fixture);
    assert!(!directory.exists());
    let mut status = 0;
    assert_eq!(
        unsafe { nix::libc::waitpid(pid, &mut status, nix::libc::WNOHANG) },
        -1
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(nix::libc::ECHILD)
    );
    Ok(())
}

#[derive(Default)]
pub(super) struct PreparationProbe {
    pub(super) prepared_credentials: Option<ScramCredentials>,
    directory: std::sync::Mutex<Option<PathBuf>>,
    dropped: AtomicBool,
    cpu_steps: std::sync::atomic::AtomicUsize,
    transactions: std::sync::atomic::AtomicUsize,
    commits: std::sync::atomic::AtomicUsize,
    pause_cpu: Option<usize>,
    admission: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    cpu_release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    transaction_release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<BenchResult<()>>>>,
}

pub(super) struct PreparationOwners(Arc<PreparationProbe>);
impl Drop for PreparationOwners {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::Release);
    }
}

impl PreparationProbe {
    pub(super) fn owners(
        self: &Arc<Self>,
        directory: &std::path::Path,
    ) -> BenchResult<PreparationOwners> {
        *self
            .directory
            .lock()
            .map_err(|_| failure("test_probe_lock"))? = Some(directory.to_owned());
        Ok(PreparationOwners(self.clone()))
    }
    fn admit(&self) -> BenchResult<()> {
        let sender = self
            .admission
            .lock()
            .map_err(|_| failure("test_probe_lock"))?
            .take()
            .ok_or_else(|| failure("test_probe_admission"))?;
        sender.send(()).map_err(|_| failure("test_probe_admission"))
    }
    pub(super) fn cpu_started(&self) -> BenchResult<()> {
        let step = self.cpu_steps.fetch_add(1, Ordering::AcqRel) + 1;
        if self.pause_cpu == Some(step) {
            self.admit()?;
            let release = self
                .cpu_release
                .lock()
                .map_err(|_| failure("test_probe_lock"))?
                .take()
                .ok_or_else(|| failure("test_probe_release"))?;
            release.recv().map_err(|_| failure("test_probe_release"))?;
        }
        Ok(())
    }
    pub(super) async fn transaction_started(&self) -> BenchResult<()> {
        self.transactions.fetch_add(1, Ordering::AcqRel);
        let release = self
            .transaction_release
            .lock()
            .map_err(|_| failure("test_probe_lock"))?
            .take();
        if let Some(release) = release {
            self.admit()?;
            release.await.map_err(|_| failure("test_probe_release"))??;
        }
        Ok(())
    }
    pub(super) fn transaction_finished(&self) {
        self.commits.fetch_add(1, Ordering::AcqRel);
    }
}

async fn poll_once<F: std::future::Future>(
    mut work: std::pin::Pin<&mut F>,
) -> std::task::Poll<F::Output> {
    std::future::poll_fn(|cx| std::task::Poll::Ready(work.as_mut().poll(cx))).await
}

async fn poll_to_admission<F: std::future::Future<Output = BenchResult<LocalFixture>>>(
    mut work: std::pin::Pin<&mut F>,
    admission: &mut tokio::sync::oneshot::Receiver<()>,
) -> TestResult {
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    loop {
        match admission.try_recv() {
            Ok(()) => return Ok(()),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed) => {
                return Err("admission closed".into());
            }
            Err(tokio::sync::oneshot::error::TryRecvError::Empty) => {}
        }
        if let std::task::Poll::Ready(result) = poll_once(work.as_mut()).await {
            return Err(match result {
                Err(error) => error.into(),
                Ok(_) => "preparation completed before admission".into(),
            });
        }
        if std::time::Instant::now() >= deadline {
            return Err("admission wall deadline".into());
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test(start_paused = true)]
async fn preparation_stops_retain_resources_until_the_admitted_cpu_unit_finishes() -> TestResult {
    for mode in ["standalone_deadline", "run_deadline", "interruption"] {
        let config = config()?;
        let cpu = CpuPool::new(NonZeroUsize::MIN);
        let (admission, mut admitted) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let probe = Arc::new(PreparationProbe {
            pause_cpu: Some(3),
            admission: std::sync::Mutex::new(Some(admission)),
            cpu_release: std::sync::Mutex::new(Some(blocked)),
            ..Default::default()
        });
        let (signal, mut interruption) = watch::channel(false);
        let context = if mode == "standalone_deadline" {
            "fixture_setup_deadline"
        } else {
            "setup_deadline"
        };
        let mut control = PreparationControl {
            deadline: Instant::now() + Duration::from_secs(10),
            interruption: (mode != "standalone_deadline").then_some(&mut interruption),
            deadline_context: context,
            cancelled: Arc::new(AtomicBool::new(false)),
            probe: Some(probe.clone()),
        };
        let cancelled = control.cancelled.clone();
        let mut work = Box::pin(LocalFixture::prepare_inner(&config, &cpu, &mut control));
        poll_to_admission(work.as_mut(), &mut admitted).await?;
        let directory = probe
            .directory
            .lock()
            .map_err(|_| "probe lock")?
            .clone()
            .ok_or("directory")?;
        if mode == "interruption" {
            signal.send_replace(true);
        } else {
            tokio::time::advance(Duration::from_secs(11)).await;
        }
        assert!(poll_once(work.as_mut()).await.is_pending());
        assert!(cancelled.load(Ordering::Acquire));
        assert!(directory.exists());
        assert!(!probe.dropped.load(Ordering::Acquire));
        assert!(RedbStorage::open(directory.join("accounts.redb")).is_err());
        release.send(())?;
        let Err(error) = work.await else {
            return Err("stopped preparation succeeded".into());
        };
        assert_eq!(
            error.context(),
            if mode == "interruption" {
                "interrupted"
            } else {
                context
            }
        );
        assert!(probe.dropped.load(Ordering::Acquire));
        assert!(!directory.exists());
        assert_eq!(probe.cpu_steps.load(Ordering::Acquire), 3);
        assert_eq!(probe.transactions.load(Ordering::Acquire), 0);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn standalone_expiry_and_queued_cancellation_do_not_run_unadmitted_cpu_work() -> TestResult {
    for standalone in [true, false] {
        let cpu = CpuPool::new(NonZeroUsize::MIN);
        let occupied_cpu = cpu.clone();
        let (entered, mut started) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let occupied = tokio::spawn(async move {
            let _ = occupied_cpu
                .run(move || {
                    let _ = entered.send(());
                    let _ = blocked.recv();
                    Ok(())
                })
                .await;
        });
        while started.try_recv().is_err() {
            tokio::task::yield_now().await;
        }
        if standalone {
            let mut config = config()?;
            config.measurement.setup_timeout_ms = 1;
            let mut work = Box::pin(LocalFixture::prepare(&config, &cpu));
            assert!(poll_once(work.as_mut()).await.is_pending());
            tokio::time::advance(Duration::from_millis(2)).await;
            assert!(poll_once(work.as_mut()).await.is_pending());
            release.send(())?;
            let Err(error) = work.await else {
                return Err("expired preparation succeeded".into());
            };
            assert_eq!(error.context(), "fixture_setup_deadline");
        } else {
            let (signal, mut interruption) = watch::channel(false);
            let mut control = PreparationControl {
                deadline: Instant::now() + Duration::from_secs(10),
                interruption: Some(&mut interruption),
                deadline_context: "setup_deadline",
                cancelled: Arc::new(AtomicBool::new(false)),
                probe: None,
            };
            let meaningful = Arc::new(AtomicBool::new(false));
            let ran = meaningful.clone();
            let mut work = Box::pin(control.run_cpu(&cpu, move |_| {
                ran.store(true, Ordering::Release);
                Ok(())
            }));
            assert!(poll_once(work.as_mut()).await.is_pending());
            signal.send_replace(true);
            assert!(poll_once(work.as_mut()).await.is_pending());
            release.send(())?;
            assert!(
                work.await
                    .is_err_and(|error| error.context() == "interrupted")
            );
            assert!(!meaningful.load(Ordering::Acquire));
        }
        occupied.await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stopped_preparation_finishes_the_whole_transaction_without_starting_the_next_batch()
-> TestResult {
    let credentials = ScramCredentials::provision(
        "transaction-fixture-password",
        ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?,
    )?;
    for (interrupt, storage_error) in [(true, false), (true, true), (false, true)] {
        let mut config = config()?;
        config.scenario = ScenarioConfig::Idle { connections: 257 };
        config.measurement.setup_timeout_ms = 120_000;
        let cpu = CpuPool::new(NonZeroUsize::MIN);
        let (admission, mut admitted) = tokio::sync::oneshot::channel();
        let (release, blocked) = tokio::sync::oneshot::channel();
        let probe = Arc::new(PreparationProbe {
            prepared_credentials: Some(credentials.clone()),
            admission: std::sync::Mutex::new(Some(admission)),
            transaction_release: std::sync::Mutex::new(Some(blocked)),
            ..Default::default()
        });
        let (signal, mut interruption) = watch::channel(false);
        let mut control = PreparationControl {
            deadline: Instant::now() + Duration::from_secs(120),
            interruption: Some(&mut interruption),
            deadline_context: "setup_deadline",
            cancelled: Arc::new(AtomicBool::new(false)),
            probe: Some(probe.clone()),
        };
        let mut work = Box::pin(LocalFixture::prepare_inner(&config, &cpu, &mut control));
        poll_to_admission(work.as_mut(), &mut admitted).await?;
        let directory = probe
            .directory
            .lock()
            .map_err(|_| "probe lock")?
            .clone()
            .ok_or("directory")?;
        if interrupt {
            signal.send_replace(true);
        }
        assert!(poll_once(work.as_mut()).await.is_pending());
        assert!(directory.exists());
        assert!(!probe.dropped.load(Ordering::Acquire));
        assert!(!directory.join("lonewolf.toml").exists());
        release
            .send(if storage_error {
                Err(failure("test_storage_failure"))
            } else {
                Ok(())
            })
            .map_err(|_| "release closed")?;
        let Err(error) = work.await else {
            return Err("stopped transaction succeeded".into());
        };
        assert_eq!(
            error.context(),
            if interrupt {
                "interrupted"
            } else {
                "test_storage_failure"
            }
        );
        assert!(!directory.exists());
        assert!(probe.dropped.load(Ordering::Acquire));
        assert_eq!(probe.cpu_steps.load(Ordering::Acquire), 3);
        assert_eq!(probe.transactions.load(Ordering::Acquire), 1);
        assert_eq!(
            probe.commits.load(Ordering::Acquire),
            usize::from(!storage_error)
        );
    }
    Ok(())
}

fn pep(groups: usize, accounts_per_group: usize, item_bytes: usize) -> ScenarioConfig {
    ScenarioConfig::Pep {
        groups,
        accounts_per_group,
        rate_per_second: 1,
        item_bytes,
    }
}

#[test]
fn server_config_leaves_room_for_the_markup_of_an_item() -> TestResult {
    let extensions = ["roster", "disco", "pep"].map(String::from);
    for (item_bytes, limit) in [(1, 1025), (240_000, 241_024)] {
        let config: toml::Value =
            toml::from_str(&server_config(64, &extensions, &pep(1, 2, item_bytes)))?;
        let host = &config["hosts"]["localhost"];
        assert_eq!(host["pep"]["max_item_bytes"].as_integer(), Some(limit));
        assert!(host.get("muc").is_none());
    }
    Ok(())
}

#[test]
fn fixture_profile_rejects_publishers_above_the_byte_rate() -> TestResult {
    let mut config = config()?;
    for (rate_per_second, accepted) in [(8900, true), (9000, false)] {
        config.scenario = ScenarioConfig::Pep {
            groups: 1,
            accounts_per_group: 2,
            rate_per_second,
            item_bytes: 240_000,
        };
        assert_eq!(validate_limits(&config).is_ok(), accepted);
    }
    Ok(())
}

#[tokio::test]
async fn accounts_of_a_group_are_contacts_of_each_other_and_of_nobody_else() -> TestResult {
    let mut config = config()?;
    config.scenario = pep(2, 3, 1);
    let TargetConfig::Local { extensions, .. } = &mut config.target else {
        return Err("local target".into());
    };
    *extensions = ["roster", "disco", "pep"].map(String::from).into();
    let mut fixture = LocalFixture::prepare(&config, &CpuPool::new(NonZeroUsize::MIN)).await?;
    let directory = fixture.directory.as_ref().ok_or("directory")?.path();
    let storage = RedbStorage::open(directory.join("accounts.redb"))?;
    let read = storage.begin_read().await?;
    let accounts = read
        .accounts_after(None, const { NonZeroUsize::new(7).unwrap() })
        .await?;
    assert_eq!(accounts.len(), 6);
    for (index, account) in accounts.iter().enumerate() {
        let group = &accounts[index / 3 * 3..][..3];
        let mut contacts: Vec<_> = read
            .roster(&account.key, RosterQuota::default())
            .await?
            .items
            .into_iter()
            .map(|item| {
                assert_eq!(item.subscription.state, SubscriptionState::Both);
                item.jid.as_str().to_owned()
            })
            .collect();
        contacts.sort_unstable();
        let expected: Vec<_> = group
            .iter()
            .filter(|contact| contact.key != account.key)
            .map(|contact| contact.key.as_str())
            .collect();
        assert_eq!(contacts, expected);
    }
    drop(read);
    drop(storage);
    fixture.stop(Duration::from_secs(1)).await?;
    Ok(())
}
