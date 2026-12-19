// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

use nix::sys::signal::Signal;
use socket2::SockRef;

// Two batches must fit in the listen queue of one worker.
const BATCH: usize = 50;
const TIMEOUT: Duration = Duration::from_secs(10);

fn reset_batch(address: SocketAddr) -> io::Result<()> {
    let mut connections = Vec::with_capacity(BATCH);
    for _ in 0..BATCH {
        let connection = TcpStream::connect_timeout(&address, TIMEOUT)?;
        SockRef::from(&connection).set_linger(Some(Duration::ZERO))?;
        connections.push(connection);
    }
    Ok(())
}

pub fn reset_before_and_during_accept(
    address: SocketAddr,
    signal_server: impl Fn(Signal) -> Result<(), Box<dyn Error>>,
) -> Result<(), Box<dyn Error>> {
    // A suspended server leaves the whole batch in the listen queue until after the resets.
    signal_server(Signal::SIGSTOP)?;
    let reset = reset_batch(address);
    signal_server(Signal::SIGCONT)?;
    reset?;
    Ok(reset_batch(address)?)
}
