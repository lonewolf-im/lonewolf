// SPDX-License-Identifier: Apache-2.0

//! Limits consumed wire bytes without charging inter-event whitespace.

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use tokio::io::{AsyncBufRead, AsyncRead, ReadBuf};

/// Where the next bytes come from.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Source {
    /// The input, after any whitespace.
    Trimmed,
    Input,
    Replay,
}

pub(super) struct LimitedReader<R> {
    pub(super) inner: R,
    remaining: usize,
    limit: usize,
    source: Source,
    pub(super) whitespace_skipped: bool,
    opening_bracket: bool,
    /// Read before the input, and not charged to the limit again.
    replay: Vec<u8>,
    replayed: usize,
}

#[derive(Debug)]
pub(super) struct InputLimit(pub(super) usize);

impl fmt::Display for InputLimit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("XML input exceeds the byte limit")
    }
}

impl std::error::Error for InputLimit {}

impl<R> LimitedReader<R> {
    pub(super) fn new(inner: R, limit: usize) -> Self {
        Self {
            inner,
            remaining: limit,
            limit,
            source: Source::Trimmed,
            whitespace_skipped: false,
            opening_bracket: false,
            replay: Vec::new(),
            replayed: 0,
        }
    }

    pub(super) fn replay(&mut self, bytes: &[u8]) {
        self.replay.clear();
        self.replay.extend_from_slice(bytes);
        self.replayed = 0;
        self.source = Source::Replay;
    }

    pub(super) fn release_replay(&mut self) {
        self.replay = Vec::new();
        self.replayed = 0;
    }

    pub(super) fn reset(&mut self, limit: usize) {
        self.remaining = limit;
        self.limit = limit;
        self.source = Source::Trimmed;
        self.whitespace_skipped = false;
        self.opening_bracket = false;
    }
}

impl<R: AsyncBufRead + Unpin> AsyncBufRead for LimitedReader<R> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        let mut skipped = 0;
        while this.source != Source::Input {
            if this.source == Source::Replay {
                return Poll::Ready(Ok(&this.replay[this.replayed..]));
            }
            let available = ready!(Pin::new(&mut this.inner).poll_fill_buf(cx))?;
            let whitespace = available
                .iter()
                .take_while(|byte| is_whitespace(**byte))
                .count();
            if whitespace == 0 {
                this.source = Source::Input;
                break;
            }
            Pin::new(&mut this.inner).consume(whitespace);
            this.whitespace_skipped = true;
            skipped += 1;
            // Endless stream whitespace must not monopolize the executor.
            if skipped == 64 {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
        }
        if this.remaining == 0 && !(this.limit == 1 && this.opening_bracket) {
            return Poll::Ready(Err(io::Error::other(InputLimit(this.limit))));
        }
        let available = ready!(Pin::new(&mut this.inner).poll_fill_buf(cx))?;
        let consumed = this.limit - this.remaining;
        if consumed == 0 {
            this.opening_bracket = available.first() == Some(&b'<');
        }
        if (consumed == 0 && available.starts_with(b"</"))
            || (consumed == 1 && this.opening_bracket && available.first() == Some(&b'/'))
        {
            // The stream footer has its own budget, independent of stanza size.
            this.limit = super::MAX_STREAM_HEADER_BYTES;
            this.remaining = this.limit - consumed;
        }
        if this.remaining == 0 {
            return Poll::Ready(Err(io::Error::other(InputLimit(this.limit))));
        }
        Poll::Ready(Ok(&available[..available.len().min(this.remaining)]))
    }

    fn consume(self: Pin<&mut Self>, amount: usize) {
        let this = self.get_mut();
        if this.source == Source::Replay {
            this.replayed += amount;
            if this.replayed >= this.replay.len() {
                this.source = Source::Input;
            }
            return;
        }
        this.remaining -= amount;
        Pin::new(&mut this.inner).consume(amount);
    }
}

impl<R: AsyncBufRead + Unpin> AsyncRead for LimitedReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        output: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if output.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let available = ready!(self.as_mut().poll_fill_buf(cx))?;
        let amount = available.len().min(output.remaining());
        output.put_slice(&available[..amount]);
        self.consume(amount);
        Poll::Ready(Ok(()))
    }
}

pub(super) fn is_whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}
