// SPDX-License-Identifier: Apache-2.0

use std::io::{self, Read as _};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal;
use socket2::{Domain, Protocol, Socket, Type};

use super::{AcmeFault, AcmeStage, C2sSuite, FakeAcmeCa, TestResult, ports, support};

const CLIENTS: usize = 48;
const SERVER_TIMEOUT: Duration = Duration::from_secs(5);

fn connect(source: IpAddr, target: SocketAddr) -> io::Result<TcpStream> {
    let socket = Socket::new(
        Domain::for_address(target),
        Type::STREAM,
        Some(Protocol::TCP),
    )?;
    // Set before the connection, because macOS refuses options on a socket that the peer closed.
    socket.set_linger(Some(Duration::ZERO))?;
    socket.set_read_timeout(Some(Duration::from_millis(50)))?;
    socket.bind(&SocketAddr::new(source, 0).into())?;
    socket.connect_timeout(&target.into(), support::TIMEOUT)?;
    Ok(socket.into())
}

struct IdleClients {
    stop: Arc<AtomicBool>,
    closed: Receiver<Duration>,
    threads: Vec<JoinHandle<()>>,
}

impl IdleClients {
    fn start(source: IpAddr, target: SocketAddr) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (sender, closed) = channel();
        let threads = (0..CLIENTS)
            .map(|_| {
                let (stop, sender) = (stop.clone(), sender.clone());
                thread::spawn(move || hold_connections(source, target, &stop, &sender))
            })
            .collect();
        Self {
            stop,
            closed,
            threads,
        }
    }

    fn wait_replaced(&self) -> TestResult {
        self.closed.try_iter().for_each(drop);
        for _ in 0..CLIENTS {
            let lifetime = self.closed.recv_timeout(support::TIMEOUT)?;
            assert!(lifetime < SERVER_TIMEOUT, "{lifetime:?}");
        }
        Ok(())
    }
}

impl Drop for IdleClients {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

fn hold_connections(
    source: IpAddr,
    target: SocketAddr,
    stop: &AtomicBool,
    closed: &Sender<Duration>,
) {
    while !stop.load(Ordering::Relaxed) {
        let Ok(mut connection) = connect(source, target) else {
            continue;
        };
        let connected_at = Instant::now();
        while let Err(error) = connection.read(&mut [0])
            && matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            )
        {
            if stop.load(Ordering::Relaxed) {
                return;
            }
        }
        if closed.send(connected_at.elapsed()).is_err() {
            return;
        }
    }
}

fn assert_validation_succeeds(
    idle_source: IpAddr,
    idle_target: IpAddr,
    validated: IpAddr,
) -> TestResult {
    let ca = FakeAcmeCa::start()?;
    ca.set_fault(AcmeStage::Authorization, AcmeFault::Hold);
    let mut server = C2sSuite::managed(&ca)?;
    let (reservation, address) = ports::reserve_loopback_address(validated)?;
    server.reserve_listener(reservation, address)?;
    let mut target = address;
    let mut _idle_reservation = None;
    if idle_target != validated {
        let (reservation, address) = ports::reserve_loopback_address(idle_target)?;
        _idle_reservation = Some(reservation);
        target = address;
        server.replace_config(&server.config()?.replace(
            &format!("listen = [\"{}\"]", server.challenge),
            &format!("listen = [\"{}\", \"{target}\"]", server.challenge),
        ))?;
    }
    server.start(&ca)?;
    ca.wait_for(AcmeStage::Authorization)?;
    let idle = IdleClients::start(idle_source, target);
    idle.wait_replaced()?;
    ca.release(AcmeStage::Authorization);
    server.wait_certificate(None)?;
    idle.wait_replaced()?;
    assert_eq!(ca.counts().callbacks.len(), 1);
    assert_eq!(ca.counts().at(AcmeStage::NewOrder), 1);
    drop(idle);
    assert!(server.stop(Signal::SIGTERM)?.success());
    Ok(())
}

#[test]
fn idle_connections_from_another_address_family_do_not_stop_a_validation() -> TestResult {
    let ipv4 = Ipv4Addr::LOCALHOST.into();
    assert_validation_succeeds(ipv4, ipv4, Ipv6Addr::LOCALHOST.into())
}

// Only Linux accepts every address in 127.0.0.0/8 as a source without more setup.
#[cfg(target_os = "linux")]
#[test]
fn idle_connections_from_another_address_do_not_stop_a_validation_on_the_same_listener()
-> TestResult {
    let listener = Ipv4Addr::LOCALHOST.into();
    assert_validation_succeeds(Ipv4Addr::new(127, 0, 0, 2).into(), listener, listener)
}
