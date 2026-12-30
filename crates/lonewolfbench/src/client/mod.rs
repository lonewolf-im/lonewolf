// SPDX-License-Identifier: Apache-2.0

mod scram;
mod transport;
mod xml;

#[cfg(test)]
mod tests;

use std::{
    collections::HashMap,
    fmt,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{sync::mpsc, time::Instant};

use crate::error::{BenchError, BenchResult, ErrorCode};

pub use scram::{KeyMode, PreparedAccount};
pub use transport::{
    ClientSession, SessionReader, SessionWriter, TlsTransport, connect, local_tls_config,
    remote_tls_config, shutdown,
};
pub(crate) use transport::{MessageSetup, connect_observed};
pub(crate) use xml::{available, capabilities, publish_first, room_configuration, room_join};

pub struct ResolvedTarget {
    pub address: SocketAddr,
    /// Controls stream addressing, SNI and certificate identity, including through a tunnel.
    pub xmpp_domain: String,
    /// Use `local_tls_config` or `remote_tls_config` to select the permitted trust policy and provider.
    pub tls: Arc<rustls::ClientConfig>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ConnectTimings {
    pub tcp_us: u64,
    pub starttls_us: u64,
    pub authenticate_us: u64,
    pub bind_us: u64,
    pub total_us: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectStage {
    Tcp,
    Starttls,
    Authenticate,
    Bind,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectFailureKind {
    Error,
    Deadline,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ConnectObservation {
    pub(crate) stage: Option<ConnectStage>,
    pub(crate) connect_started_at: Option<Instant>,
    pub(crate) tcp_connected_at: Option<Instant>,
    pub(crate) tls_ready_at: Option<Instant>,
    pub(crate) authenticated_at: Option<Instant>,
    pub(crate) bound_at: Option<Instant>,
}

#[derive(Clone, Debug)]
pub(crate) struct StageFailure {
    pub(crate) stage: Option<ConnectStage>,
    pub(crate) kind: ConnectFailureKind,
    pub(crate) at: Instant,
    pub(crate) error: BenchError,
}

#[derive(Clone, Debug)]
pub struct NegotiatedTls {
    pub version: rustls::ProtocolVersion,
    pub cipher: rustls::CipherSuite,
}

#[derive(Clone, Debug)]
pub struct SessionIdentity {
    pub bound_jid: String,
    pub tls: NegotiatedTls,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum TrafficPhase {
    Warmup,
    Measurement,
}

#[derive(Clone, Copy, Eq, PartialEq, Hash)]
pub struct CorrelationId {
    pub run_nonce: [u8; 16],
    pub phase: TrafficPhase,
    pub sequence: u64,
}

pub type OperationId = CorrelationId;

impl CorrelationId {
    pub fn parse(value: &str) -> Option<Self> {
        if value.len() > 55 {
            return None;
        }
        let mut parts = value.split('.');
        let nonce = parts.next()?;
        let phase = match parts.next()? {
            "w" => TrafficPhase::Warmup,
            "m" => TrafficPhase::Measurement,
            _ => return None,
        };
        let sequence = parts.next()?;
        if parts.next().is_some()
            || nonce.len() != 32
            || sequence.is_empty()
            || (sequence.len() > 1 && sequence.starts_with('0'))
            || !sequence.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let sequence = sequence.parse().ok()?;
        if sequence >= 10_000_000 {
            return None;
        }
        let mut run_nonce = [0; 16];
        for (i, pair) in nonce.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            fn digit(byte: u8) -> Option<u8> {
                match byte {
                    b'0'..=b'9' => Some(byte - b'0'),
                    b'a'..=b'f' => Some(byte - b'a' + 10),
                    _ => None,
                }
            }
            run_nonce[i] = digit(pair[0])? * 16 + digit(pair[1])?;
        }
        Some(Self {
            run_nonce,
            phase,
            sequence,
        })
    }
}

impl fmt::Debug for CorrelationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CorrelationId([redacted])")
    }
}

impl fmt::Display for CorrelationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.run_nonce {
            write!(f, "{byte:02x}")?;
        }
        write!(
            f,
            ".{}.{}",
            match self.phase {
                TrafficPhase::Warmup => 'w',
                TrafficPhase::Measurement => 'm',
            },
            self.sequence
        )
    }
}

#[derive(Clone, Debug)]
pub struct MessageRoute {
    pub to: String,
}

#[derive(Clone, Debug)]
pub struct ReceiveRoute {
    pub from: String,
    pub body_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct RoomRoute {
    pub room: String,
    pub nickname: String,
    pub body_bytes: usize,
}

#[derive(Clone, Debug)]
pub struct PepRoute {
    /// The index of each account, by its bare JID.
    pub accounts: Arc<HashMap<String, u32>>,
    pub item_bytes: usize,
}

#[derive(Clone, Copy, Debug)]
pub struct MessageCommand {
    pub operation: OperationId,
    pub scheduled_at: Instant,
    pub route_index: u32,
    pub phase: TrafficPhase,
}

#[derive(Clone, Debug)]
pub enum WriteCommand {
    Message(MessageCommand),
    /// A ready stanza. Its reply, not a writer event, reports the outcome.
    Setup(Arc<str>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BodyValidation {
    pub bytes: usize,
    pub ascii_x: bool,
}

#[derive(Clone, Debug)]
pub enum ReceivedKind {
    Chat {
        correlation: Option<CorrelationId>,
        from: Option<String>,
        to: Option<String>,
        body: BodyValidation,
        route_valid: bool,
    },
    StanzaError {
        correlation: Option<CorrelationId>,
        condition: &'static str,
    },
    /// The room confirmed this session's own join.
    RoomJoined {
        created: bool,
    },
    /// The room accepted the owner's configuration.
    RoomConfigured,
    Groupchat {
        correlation: Option<CorrelationId>,
        /// The account number in the sender's nickname.
        sender: Option<u32>,
        /// The addresses and the body are the expected ones.
        valid: bool,
    },
    /// The server asks what the capabilities of this session stand for.
    CapabilitiesRequest {
        id: Box<str>,
    },
    /// The server stored the item of this publish.
    Published {
        correlation: Option<CorrelationId>,
    },
    Notification {
        correlation: Option<CorrelationId>,
        /// The index of the account that owns the node.
        owner: Option<u32>,
        /// The item is older than this session.
        newest: bool,
        /// The recipient, the node and the item are the expected ones.
        valid: bool,
    },
    StreamEnd,
    StreamError,
    Unexpected,
}

#[derive(Clone, Debug)]
pub struct ReceivedEvent {
    pub at: Instant,
    pub kind: ReceivedKind,
}

#[derive(Clone, Debug)]
pub enum WriterEvent {
    WriteStarted {
        operation: OperationId,
        at: Instant,
    },
    WriteCompleted {
        operation: OperationId,
        at: Instant,
        bytes: usize,
    },
    WriteFailed {
        operation: OperationId,
        at: Instant,
    },
}

#[derive(Clone)]
pub struct EventSink {
    sender: mpsc::Sender<WriterEvent>,
    invalid: Arc<AtomicBool>,
}

impl EventSink {
    pub fn bounded(
        capacity: std::num::NonZeroUsize,
        invalid: Arc<AtomicBool>,
    ) -> (Self, mpsc::Receiver<WriterEvent>) {
        let (sender, receiver) = mpsc::channel(capacity.get());
        (Self { sender, invalid }, receiver)
    }

    pub fn emit(&self, event: WriterEvent) -> BenchResult<()> {
        self.sender.try_send(event).map_err(|_| {
            self.invalid.store(true, Ordering::Release);
            failure("event_queue_overflow")
        })
    }

    pub fn run_invalid(&self) -> bool {
        self.invalid.load(Ordering::Acquire)
    }
}

fn failure(context: &'static str) -> BenchError {
    BenchError::new(ErrorCode::Runtime, context)
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}
