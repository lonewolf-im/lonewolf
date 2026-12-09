// SPDX-License-Identifier: Apache-2.0

use std::io::{self, Write};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use parking_lot::{Condvar, Mutex};

use super::non_blocking;

#[derive(Default)]
struct Gate {
    open: Mutex<bool>,
    opened: Condvar,
    written: Mutex<Vec<u8>>,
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

#[test]
fn dropping_the_guard_waits_for_every_queued_line() {
    let gate = Arc::new(Gate::default());
    let (mut writer, guard) = non_blocking(Gated(Arc::clone(&gate)));
    writer.write_all(b"core dispatcher stopped\n").unwrap();

    let shutdown = thread::spawn(move || drop(guard));
    // Longer than the non-blocking worker's own shutdown wait.
    thread::sleep(Duration::from_millis(1_500));
    assert!(
        !shutdown.is_finished(),
        "the guard returned before the queued line was written"
    );
    *gate.open.lock() = true;
    gate.opened.notify_all();
    shutdown.join().unwrap();
    assert_eq!(*gate.written.lock(), b"core dispatcher stopped\n");
}
