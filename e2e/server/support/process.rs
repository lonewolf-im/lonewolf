// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::fs;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use lonewolf_core::test_support::spawn_child;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;

#[path = "../../support/readiness.rs"]
mod readiness;

#[expect(
    dead_code,
    reason = "Each test target uses a different subset of this fixture."
)]
#[path = "../../support/clock.rs"]
pub(super) mod clock;

use readiness::{Readiness, ReadinessSocket};

pub(super) const TIMEOUT: Duration = Duration::from_secs(10);
const EXECUTABLE: &str = env!("CARGO_BIN_EXE_lonewolf");
type TestResult = Result<(), Box<dyn Error>>;

pub(super) struct Server {
    child: Child,
    pub(super) directory: tempfile::TempDir,
    log: PathBuf,
    readiness: ReadinessSocket,
    metrics: Option<SocketAddr>,
}

impl Server {
    pub(super) fn start(config: &str, workers: usize) -> Result<Self, Box<dyn Error>> {
        Self::start_with_log(config, workers, None)
    }

    pub(super) fn start_with_descriptor_limit(
        config: &str,
        workers: usize,
        limit: usize,
    ) -> Result<Self, Box<dyn Error>> {
        let mut command = Command::new("sh");
        command
            .args(["-c", "ulimit -n \"$1\" && exec \"$0\"", EXECUTABLE])
            .arg(limit.to_string());
        Self::launch(config, workers, None, command)
    }

    /// The log is deleted with the server's directory unless `log` names a file outside it.
    pub(super) fn start_with_log(
        config: &str,
        workers: usize,
        log: Option<PathBuf>,
    ) -> Result<Self, Box<dyn Error>> {
        Self::launch(config, workers, log, Command::new(EXECUTABLE))
    }

    fn launch(
        config: &str,
        workers: usize,
        log: Option<PathBuf>,
        command: Command,
    ) -> Result<Self, Box<dyn Error>> {
        let directory = tempfile::tempdir()?;
        let log = log.unwrap_or_else(|| directory.path().join("server.log"));
        fs::write(
            directory.path().join("lonewolf.toml"),
            format!("[xmpp]\nstanza_pool_size_mib = 8\n{config}"),
        )?;
        let readiness = ReadinessSocket::bind()?;
        let mut command = if clock::prepare(directory.path())? {
            let mut child = Command::new(std::env::current_exe()?);
            child.args(["--exact", "clocked_server", "--ignored", "--nocapture"]);
            child
        } else {
            command
        };
        readiness
            .configure(&mut command)
            .current_dir(directory.path())
            .env("LONEWOLF_WORKER_COUNT", workers.to_string())
            .stdout(Stdio::null())
            .stderr(fs::File::create(&log)?);
        let child = spawn_child(&mut command)?;
        Ok(Self {
            child,
            directory,
            log,
            readiness,
            metrics: None,
        })
    }

    pub(super) fn logs(&self) -> std::io::Result<String> {
        fs::read_to_string(&self.log)
    }

    pub(super) fn ready(&mut self) -> Result<Vec<SocketAddr>, Box<dyn Error>> {
        self.ready_with(|readiness| {
            assert!(readiness.s2s.is_none());
            readiness.c2s
        })
    }

    pub(super) fn ready_with<T>(
        &mut self,
        take: impl FnOnce(Readiness) -> T,
    ) -> Result<T, Box<dyn Error>> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if self.child.try_wait()?.is_some() {
                return Err(format!("server exited before readiness: {}", self.logs()?).into());
            }
            if let Some(readiness) = self.readiness.receive(Duration::from_millis(10))? {
                assert!(readiness.component.is_none());
                self.metrics = readiness.metrics;
                return Ok(take(readiness));
            }
            if Instant::now() >= deadline {
                return Err(format!("server did not become ready: {}", self.logs()?).into());
            }
        }
    }

    pub(super) fn has_readiness(&self) -> std::io::Result<bool> {
        Ok(self.readiness.receive(Duration::from_millis(1))?.is_some())
    }

    pub(super) fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics
    }

    pub(super) fn wait(&mut self) -> Result<ExitStatus, Box<dyn Error>> {
        if let Some(status) = self.child.try_wait()? {
            return Ok(status);
        }
        let pid = Pid::from_raw(self.child.id().try_into()?);
        let result = thread::scope(|scope| {
            let (completed, completion) = std::sync::mpsc::sync_channel(1);
            scope.spawn(move || {
                // Keep the child unreaped while the timeout path can signal its PID.
                let _ = completed.send(wait_unreaped(pid));
            });
            match completion.recv_timeout(TIMEOUT) {
                Ok(result) => result,
                Err(_) => {
                    let _ = kill(pid, Signal::SIGKILL);
                    Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "server did not exit",
                    ))
                }
            }
        });
        match result {
            Ok(()) => Ok(self.child.wait()?),
            Err(error) => Err(format!("{error}: {}", self.logs()?).into()),
        }
    }

    pub(super) fn signal(&self, signal: Signal) -> TestResult {
        kill(Pid::from_raw(self.child.id().try_into()?), signal)?;
        Ok(())
    }

    pub(super) fn stop(&mut self, signal: Signal) -> TestResult {
        self.signal(signal)?;
        assert!(self.wait()?.success(), "{}", self.logs()?);
        Ok(())
    }
}

fn wait_unreaped(pid: Pid) -> std::io::Result<()> {
    let mut info = std::mem::MaybeUninit::<nix::libc::siginfo_t>::uninit();
    loop {
        // waitid writes to this live buffer and does not retain its pointer.
        let result = unsafe {
            nix::libc::waitid(
                nix::libc::P_PID,
                pid.as_raw() as nix::libc::id_t,
                info.as_mut_ptr(),
                nix::libc::WEXITED | nix::libc::WNOWAIT,
            )
        };
        if result == 0 {
            return Ok(());
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

pub(super) fn field(line: &str, key: &str) -> Result<usize, Box<dyn Error>> {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix(key))
        .ok_or_else(|| format!("missing {key} in {line}").into())
        .and_then(|value| value.parse().map_err(Into::into))
}

pub(super) fn request(address: SocketAddr, path: &str) -> Result<String, Box<dyn Error>> {
    let mut stream = TcpStream::connect_timeout(&address, TIMEOUT)?;
    stream.set_read_timeout(Some(TIMEOUT))?;
    stream.set_write_timeout(Some(TIMEOUT))?;
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response)
}
