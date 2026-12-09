// SPDX-License-Identifier: Apache-2.0

use std::io::{self, Write};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};

use super::{DRAIN_LIMIT, non_blocking};

#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    opened: Condvar,
    written: Mutex<Vec<u8>>,
}

impl Gate {
    fn open(&self) {
        *self.open.lock() = true;
        self.opened.notify_all();
    }
}

/// Holds every write until the gate opens.
struct Gated(Arc<Gate>);

impl Write for Gated {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut open = self.0.open.lock();
        while !*open {
            self.0.opened.wait(&mut open);
        }
        self.0.written.lock().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Takes one byte per `write`, so only `write_all` receives a line whole.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Vec<u8>>>>);

impl Write for Calls {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let Some(&first) = bytes.first() else {
            return Ok(0);
        };
        self.0.lock().push(vec![first]);
        Ok(1)
    }

    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.lock().push(bytes.to_vec());
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn dropping_the_guard_waits_for_every_queued_line() {
    let gate = Arc::new(Gate::default());
    let (mut writer, guard) = non_blocking(Gated(Arc::clone(&gate)), DRAIN_LIMIT);
    writer.write_all(b"core dispatcher stopped\n").unwrap();

    let shutdown = thread::spawn(move || drop(guard));
    // Longer than the non-blocking worker's own shutdown wait.
    thread::sleep(Duration::from_millis(1_500));
    assert!(
        !shutdown.is_finished(),
        "the guard returned before the queued line was written"
    );
    gate.open();
    shutdown.join().unwrap();
    assert_eq!(*gate.written.lock(), b"core dispatcher stopped\n");
}

#[test]
fn dropping_the_guard_stops_waiting_at_its_limit() {
    let limit = Duration::from_millis(1_500);
    let gate = Arc::new(Gate::default());
    let (mut writer, guard) = non_blocking(Gated(Arc::clone(&gate)), limit);
    writer.write_all(b"core dispatcher stopped\n").unwrap();

    let (returned, shutdown) = mpsc::channel();
    let started = Instant::now();
    thread::spawn(move || {
        drop(guard);
        let _ = returned.send(());
    });
    let outcome = shutdown.recv_timeout(Duration::from_secs(8));
    let elapsed = started.elapsed();
    gate.open();
    assert!(
        outcome.is_ok(),
        "the guard was still waiting after {elapsed:?}"
    );
    assert!(
        elapsed >= limit,
        "the guard returned after {elapsed:?}, before its limit"
    );
}

#[test]
fn each_line_reaches_the_writer_in_one_call() {
    let calls = Calls::default();
    let (mut writer, guard) = non_blocking(calls.clone(), DRAIN_LIMIT);
    writer.write_all(b"core dispatcher stopped\n").unwrap();
    drop(guard);
    assert_eq!(*calls.0.lock(), [b"core dispatcher stopped\n".to_vec()]);
}
