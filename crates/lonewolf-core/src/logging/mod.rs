// SPDX-License-Identifier: Apache-2.0

use std::env;
use std::error::Error;
use std::io::{self, IsTerminal, Write};
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

use time::macros::format_description;
use tracing_appender::non_blocking::{ErrorCounter, NonBlocking, NonBlockingBuilder, WorkerGuard};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt::time::UtcTime;

use crate::config::LogLevel;

/// How long stopping waits in all for the log writer to catch up: long enough for a stalled machine, short enough
/// not to hold up a restart.
const DRAIN_LIMIT: Duration = Duration::from_secs(10);

/// Stops the log writer when dropped, and returns once it has written every line queued before, or once its limit
/// has passed. Whatever the process prints after that follows the last log line.
pub(crate) struct LoggingGuard {
    worker: Option<WorkerGuard>,
    drained: Receiver<()>,
    limit: Duration,
}

impl Drop for LoggingGuard {
    fn drop(&mut self) {
        let started = Instant::now();
        drop(self.worker.take());
        // The worker guard stops waiting after one second and does not say so. Lines still queued then would come
        // after the fatal error, or be lost when the process exits.
        let _ = self
            .drained
            .recv_timeout(self.limit.saturating_sub(started.elapsed()));
    }
}

/// The log thread's writer. The thread drops it only after it has handled every line queued before it was told to
/// stop, and dropping it is what the guard waits for.
struct Drained<W> {
    writer: W,
    _drained: Sender<()>,
}

impl<W: Write> Write for Drained<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.writer.write(bytes)
    }

    // Stderr takes its lock once per call here, so other output cannot split a line that needs several writes.
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writer.write_all(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

/// Drops excess events when the queue is full instead of blocking callers.
/// The caller must retain the guard until all log producers have stopped.
pub(crate) fn init(
    level: LogLevel,
) -> Result<(LoggingGuard, ErrorCounter), Box<dyn Error + Send + Sync>> {
    let filter = match level {
        LogLevel::Off => LevelFilter::OFF,
        LogLevel::Error => LevelFilter::ERROR,
        LogLevel::Warn => LevelFilter::WARN,
        LogLevel::Info => LevelFilter::INFO,
        LogLevel::Debug => LevelFilter::DEBUG,
        LogLevel::Trace => LevelFilter::TRACE,
    };
    let ansi = std::io::stderr().is_terminal()
        && env::var_os("NO_COLOR").is_none_or(|value| value.is_empty())
        && env::var_os("TERM").is_none_or(|value| value != "dumb");
    let (writer, guard) = non_blocking(std::io::stderr(), DRAIN_LIMIT);
    let dropped_logs = writer.error_counter();
    tracing_subscriber::fmt()
        .with_timer(UtcTime::new(format_description!(
            "[year]:[month]:[day] [hour]:[minute]:[second]"
        )))
        .with_max_level(filter)
        .with_ansi(ansi)
        .with_writer(writer)
        .try_init()?;
    Ok((guard, dropped_logs))
}

fn non_blocking<W: Write + Send + 'static>(
    writer: W,
    limit: Duration,
) -> (NonBlocking, LoggingGuard) {
    let (sender, drained) = mpsc::channel();
    let (writer, worker) = NonBlockingBuilder::default()
        .buffered_lines_limit(1024)
        .lossy(true)
        .finish(Drained {
            writer,
            _drained: sender,
        });
    (
        writer,
        LoggingGuard {
            worker: Some(worker),
            drained,
            limit,
        },
    )
}

#[cfg(test)]
mod tests;
