// SPDX-License-Identifier: Apache-2.0

use std::io::{Read as _, Write as _};
use std::time::Instant;

use nix::sys::signal::Signal;

use super::{
    c2s_outbound as client,
    process::{Server, TIMEOUT},
    support::*,
};

// The connections that the server cannot accept must fit in the listen queue of one worker.
const DESCRIPTORS: usize = 64;
const LIMITS: &str = "[limits.c2s.profiles.default]\nconnection_attempts_per_ip={per_second=1000,burst=1000}\nconnection_establishment_timeout_secs=600\nincoming_stanzas_per_connection={per_second=1000,burst=1000}\n";

#[test]
fn server_without_free_descriptors_answers_an_established_client() -> Result {
    let fixture = Fixture::new()?;
    let server = Server::start_with_descriptor_limit(
        &format!("{}{LIMITS}", fixture.config),
        1,
        DESCRIPTORS,
    )?;
    let (mut server, mut established, address, _) = client::log_in_first_client(&fixture, server)?;
    let mut waiting = Vec::with_capacity(DESCRIPTORS);
    for _ in 0..DESCRIPTORS {
        waiting.push(connect(address)?);
    }
    let last = waiting.last_mut().ok_or("no waiting connection")?;
    last.write_all(client::HEADER.as_bytes())?;

    let started = Instant::now();
    // The server accepts at least one connection between two replies while it can.
    for _ in 0..2 * DESCRIPTORS {
        client::barrier(&mut established)?;
        assert!(started.elapsed() < TIMEOUT, "{}", server.logs()?);
    }
    last.set_nonblocking(true)?;
    assert!(!matches!(last.read(&mut [0; 1]), Ok(1)));

    drop(waiting);
    let mut later = connect(address)?;
    later.write_all(client::HEADER.as_bytes())?;
    until(&mut later, "</stream:features>")?;
    drop(later);
    client::close(&mut established)?;
    server.stop(Signal::SIGTERM)
}
