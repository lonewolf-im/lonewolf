// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};

use compio::io::compat::AsyncStream;
use compio::net::TcpStream;
use compio::time::timeout;
use futures_rustls::{TlsAcceptor, TlsConnector};
use futures_util::future::{LocalBoxFuture, join_all};
use futures_util::io::{AsyncReadExt as _, AsyncWriteExt as _};
use lonewolf_extension::Extensions;
use lonewolf_extension::roster::Roster;
use lonewolf_storage::roster::{PendingSubscription, RosterReads as _, RosterWrites as _};
use lonewolf_util::rate_limited_reader::RateLimitedReader;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use socket2::SockRef;
use tokio_util::compat::FuturesAsyncReadCompatExt as _;

use super::super::super::renegotiation::RecordGuard;
use super::super::super::session::{ClosingInput, ReadMode};
use super::super::super::traffic::C2sTraffic;
use super::*;
use crate::clock::FrozenClock;
use crate::retention_fixtures::parse;
use crate::xml_stream::limiter::StanzaLimiter;
use crate::xml_stream::traffic::ObservedIo;
use crate::{STOP_FLUSH_GRACE, WORKER_SHUTDOWN_GRACE};

const TICK: Duration = Duration::from_millis(1);
const STANZAS: usize = 40;
const RECORDS: usize = 2 * STANZAS;
const SOCKET_BUFFER: usize = 64 * 1024;
/// Makes the queued stanzas larger than everything that the sockets can buffer.
const LARGE_BODY: usize = 16 * 1024;
const OPEN: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' to='localhost' version='1.0'>";
const CLOSE: &str = "</stream:stream>";
const STOPPED: &str = "<stream:error><system-shutdown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error></stream:stream>";

type Stream = LocalBoxFuture<'static, CloseOutcome>;

struct Client(futures_rustls::client::TlsStream<Pin<Box<AsyncStream<TcpStream>>>>);

impl Client {
    async fn start_replay(&mut self, stream: &mut Stream) -> TestResult<String> {
        self.0.write_all(b"<presence/>").await?;
        self.0.flush().await?;
        let mut output = Vec::new();
        let mut buffer = [0; 4096];
        while !String::from_utf8_lossy(&output).contains(" id=\"0\"") {
            match select(&mut *stream, self.0.read(&mut buffer)).await {
                Either::Left((outcome, _)) => {
                    return Err(format!("the stream ended early: {outcome:?}").into());
                }
                Either::Right((count, _)) => output.extend_from_slice(&buffer[..count?]),
            }
        }
        Ok(String::from_utf8(output)?)
    }

    async fn read_available(&mut self) -> TestResult<String> {
        let mut output = Vec::new();
        let mut buffer = [0; 4096];
        while !output.ends_with(CLOSE.as_bytes()) {
            match self.0.read(&mut buffer).await {
                Ok(0) | Err(_) => break,
                Ok(count) => output.extend_from_slice(&buffer[..count]),
            }
        }
        Ok(String::from_utf8(output)?)
    }

    async fn read_until_closed(&mut self) -> TestResult<String> {
        let output = self.read_available().await?;
        self.0.write_all(CLOSE.as_bytes()).await?;
        self.0.close().await?;
        assert_eq!(self.0.read(&mut [0]).await?, 0);
        Ok(output)
    }
}

fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(60), test))?
}

fn stop_signal() -> (oneshot::Sender<Instant>, close::ShutdownSignal) {
    let (stop, stopped) = oneshot::channel();
    let stopped = async move { stopped.await.unwrap_or_else(|_| crate::clock::now()) };
    (stop, stopped.boxed_local().shared())
}

fn request(stop: oneshot::Sender<Instant>) -> TestResult {
    stop.send(crate::clock::now() + WORKER_SHUTDOWN_GRACE)
        .map_err(|_| "the stream does not wait for a stop".into())
}

async fn register(
    fixture: &Fixture,
    resource: &str,
) -> TestResult<Registration<GlobalChunkAllocator>> {
    Ok(fixture
        .router
        .handle()
        .register(
            fixture.registration.account(),
            Some(resource),
            NonZeroUsize::MAX,
        )
        .await?)
}

async fn message(
    resource: &str,
    id: usize,
    body: usize,
) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let xml = format!(
        "<message from='alice@localhost/desk' to='bob@localhost/{resource}' id='{id}'><body>{}</body></message>",
        "x".repeat(body)
    );
    Ok(RoutedStanza::from_parsed(
        parse(&xml, GlobalChunkAllocator).await?,
    ))
}

async fn deliver(
    fixture: &Fixture,
    resource: &str,
    ids: std::ops::Range<usize>,
    body: usize,
) -> TestResult {
    for id in ids {
        fixture
            .router
            .handle()
            .route_full(message(resource, id, body).await?)
            .await?;
    }
    Ok(())
}

async fn deliver_stored(fixture: &Fixture, resource: &str, first_id: usize) -> TestResult {
    for (index, (entry, _)) in fixture.backlog().await?.page.iter().enumerate() {
        let release = StoredRelease {
            handler: Arc::new(Offline::new(Default::default())),
            sequence: entry.sequence,
        };
        fixture
            .router
            .handle()
            .route_stored_message(message(resource, first_id + index, 0).await?, release)
            .await?;
    }
    Ok(())
}

async fn replay_fixture(messages: usize, requests: usize, body: usize) -> TestResult<Fixture> {
    let body = "x".repeat(body);
    let messages: Vec<_> = (0..messages)
        .map(|id| format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' id='{id}'><body>{body}</body></message>"))
        .collect();
    let messages: Vec<_> = messages.iter().map(String::as_bytes).collect();
    let mut fixture = Fixture::new(&messages).await?;
    let mut extensions = Extensions::default();
    extensions.register(Arc::new(Offline::new(Default::default())))?;
    extensions.register(Arc::new(Roster::new(BTreeMap::new())))?;
    fixture.router = fixture.router.with_extensions(BTreeMap::from([(
        "localhost".into(),
        extensions.enable_host("localhost", ["offline", "roster"])?,
    )]));
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut transaction = fixture.storage.begin_write().await?;
    for id in 0..requests {
        let sender = format!("contact{id:02}@remote.test");
        let stanza = format!(
            "<presence xmlns='jabber:client' from='{sender}' to='bob@localhost' type='subscribe' id='{id}'><status>{body}</status></presence>"
        );
        let request = PendingSubscription {
            sender: RosterJid::from(Jid::parse_in(&sender, &mut arena)?.resolve(&arena)?),
            stanza: stanza.into_bytes().into(),
        };
        transaction
            .put_pending_request(fixture.registration.account(), request, NonZeroUsize::MAX)
            .await?;
    }
    transaction.commit().await?;
    Ok(fixture)
}

fn written(output: &str) -> Vec<usize> {
    written_as("<message", output)
}

fn written_as(tag: &str, output: &str) -> Vec<usize> {
    output
        .split(tag)
        .skip(1)
        .filter_map(|stanza| {
            let (start, _) = stanza.split_once('>')?;
            let (_, id) = start.split_once(" id=\"")?;
            id.split_once('"')?.0.parse().ok()
        })
        .collect()
}

async fn tls_pair() -> TestResult<(
    super::super::super::session::TlsTransport,
    TcpStream,
    Client,
)> {
    let config = Config::default();
    let hosts = Hosts::new(&config.hosts, None)?;
    let key = hosts.certified_key("localhost").ok_or("certificate")?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(rustls::sign::SingleCertAndKey::from(
            rustls::sign::CertifiedKey::new(key.cert.clone(), Arc::clone(&key.key)),
        )));
    let mut roots = RootCertStore::empty();
    roots.add(key.cert[0].clone())?;
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
    let connected = TcpStream::connect(listener.local_addr()?).await?;
    SockRef::from(&connected).set_recv_buffer_size(SOCKET_BUFFER)?;
    let (socket, _) = listener.accept().await?;
    SockRef::from(&socket).set_send_buffer_size(SOCKET_BUFFER)?;
    let guarded = RecordGuard::new(
        Box::pin(AsyncStream::new(ObservedIo::new(
            socket.clone(),
            C2sTraffic::detached(),
        ))),
        socket.clone(),
    );
    let (transport, client) = join(
        TlsAcceptor::from(Arc::new(server)).accept(guarded),
        TlsConnector::from(Arc::new(client)).connect(
            ServerName::try_from("localhost")?,
            Box::pin(AsyncStream::new(connected)),
        ),
    )
    .await;
    let mut transport = transport?;
    let version = transport.get_ref().1.protocol_version();
    transport.get_mut().0.handshake_complete(version);
    Ok((transport, socket, Client(client?)))
}

async fn start(
    fixture: &Fixture,
    registration: Registration<GlobalChunkAllocator>,
    shutdown: close::ShutdownSignal,
) -> TestResult<(Stream, Client)> {
    let (transport, socket, mut client) = tls_pair().await?;
    let (read, write) = transport.split();
    let closing = Rc::new(Cell::new(ReadMode::Open));
    let parser = XmppParser::new(
        ClosingInput::new(
            RateLimitedReader::new(
                tokio::io::BufReader::new(read.compat()),
                NonZeroUsize::MAX,
                NonZeroUsize::MAX,
            ),
            Rc::clone(&closing),
        ),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(16384).ok_or("stanza size")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    let mut session = Session::new(
        parser,
        write,
        "localhost".into(),
        StanzaLimiter::new(NonZeroUsize::MIN, NonZeroUsize::MIN),
        closing,
        close::CloseContext {
            socket,
            shutdown,
            phase_deadline: None,
        },
        C2sTraffic::detached(),
    );
    client.0.write_all(OPEN.as_bytes()).await?;
    client.0.flush().await?;
    let config = Config::default();
    let header = session
        .read_header(&Hosts::new(&config.hosts, None)?)
        .await
        .map_err(|outcome| format!("{outcome:?}"))?;
    session
        .writer
        .send_header(&header)
        .await
        .map_err(|outcome| format!("{outcome:?}"))?;
    let bound = Bound {
        session,
        monitor: None,
        registration,
        router: fixture.router.handle(),
        storage: fixture.storage.clone(),
        allocator: GlobalChunkAllocator,
        resource_requested: true,
    };
    let stream = async move {
        let recipients = RecipientLimiter::new(
            NonZeroUsize::MIN,
            NonZeroUsize::MIN,
            crate::clock::now(),
            C2sWorkerMetrics::detached(),
        );
        Box::pin(bound_stream(
            bound,
            &mut WorkGroup::new(),
            recipients,
            Duration::from_secs(60),
            C2sWorkerMetrics::detached(),
        ))
        .await
    };
    Ok((stream.boxed_local(), client))
}

/// Lets the stream make all the progress that does not need more time or a reading client.
async fn settle(stream: &mut Stream) -> Option<CloseOutcome> {
    timeout(Duration::from_millis(20), stream).await.ok()
}

#[test]
fn a_stop_writes_the_mailbox_in_order_before_the_stream_error() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let fixture = Fixture::new(&[MESSAGE; 3]).await?;
        let registration = register(&fixture, "desk").await?;
        deliver_stored(&fixture, "desk", 0).await?;
        deliver(&fixture, "desk", 3..STANZAS, 0).await?;
        let (stop, shutdown) = stop_signal();
        request(stop)?;
        let (stream, mut client) = start(&fixture, registration, shutdown).await?;
        let (outcome, output) = join(stream, client.read_until_closed()).await;
        let output = output?;
        assert_eq!(outcome, CloseOutcome::SystemShutdown);
        assert_eq!(written(&output), Vec::from_iter(0..STANZAS));
        assert!(output.ends_with(&format!("</message>{STOPPED}")));
        assert_eq!(fixture.count().await?, 0);
        fixture.finish().await
    })
}

#[test]
fn a_stop_during_a_flush_writes_the_rest_without_a_gap() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        for (flushing, body, waiting) in [(STANZAS, LARGE_BODY, 5), (10, 4 * LARGE_BODY, 0)] {
            let fixture = Fixture::new(&[]).await?;
            let registration = register(&fixture, "desk").await?;
            deliver(&fixture, "desk", 0..flushing, body).await?;
            let (stop, shutdown) = stop_signal();
            let (mut stream, mut client) = start(&fixture, registration, shutdown).await?;
            assert_eq!(settle(&mut stream).await, None);
            deliver(&fixture, "desk", flushing..flushing + waiting, 0).await?;
            request(stop)?;
            assert!(poll!(stream.as_mut()).is_pending());
            let (outcome, output) = join(stream, client.read_until_closed()).await;
            let output = output?;
            assert_eq!(outcome, CloseOutcome::SystemShutdown);
            assert_eq!(written(&output), Vec::from_iter(0..flushing + waiting));
            assert!(output.ends_with(&format!("</message>{STOPPED}")));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_delivery_after_the_stop_is_not_written() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let fixture = Fixture::new(&[]).await?;
        let registration = register(&fixture, "desk").await?;
        deliver(&fixture, "desk", 0..2, 0).await?;
        let (stop, shutdown) = stop_signal();
        request(stop)?;
        let (mut stream, mut client) = start(&fixture, registration, shutdown).await?;
        assert!(poll!(stream.as_mut()).is_pending());
        deliver(&fixture, "desk", 2..3, 0).await?;
        let (outcome, output) = join(stream, client.read_until_closed()).await;
        let output = output?;
        assert_eq!(outcome, CloseOutcome::SystemShutdown);
        assert_eq!(written(&output), [0, 1]);
        assert!(output.ends_with(&format!("</message>{STOPPED}")));
        fixture.finish().await
    })
}

#[test]
fn a_client_that_does_not_read_delays_the_stop_by_one_grace() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let fixture = Fixture::new(&[MESSAGE]).await?;
        let registration = register(&fixture, "desk").await?;
        let liveness = registration.liveness();
        deliver(&fixture, "desk", 0..STANZAS, LARGE_BODY).await?;
        deliver_stored(&fixture, "desk", STANZAS).await?;
        let (stop, shutdown) = stop_signal();
        request(stop)?;
        let (mut stream, mut client) = start(&fixture, registration, shutdown).await?;
        assert_eq!(settle(&mut stream).await, None);
        clock.advance(STOP_FLUSH_GRACE.saturating_sub(TICK));
        assert_eq!(settle(&mut stream).await, None);
        assert!(liveness.is_alive());
        clock.advance(TICK);
        while liveness.is_alive() {
            assert_eq!(settle(&mut stream).await, None);
        }
        clock.advance(close::CLOSE_TIMEOUT);
        assert_eq!(stream.await, CloseOutcome::SystemShutdown);
        let output = client.read_available().await?;
        assert!(written(&output).len() < STANZAS);
        // The grace can also end between two stanzas, and only then may the stream error follow.
        let (_, last) = output.rsplit_once("<message").ok_or("no stanza")?;
        match last.split_once("</message>") {
            Some((_, end)) => assert!(STOPPED.starts_with(end), "{end}"),
            None => assert!(!last.contains("<stream:error>") && !last.contains(CLOSE)),
        }
        assert_eq!(fixture.count().await?, 1);
        fixture.finish().await
    })
}

#[test]
fn a_retirement_during_the_last_flush_gives_the_outcome() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let fixture = Fixture::new(&[]).await?;
        let registration = register(&fixture, "desk").await?;
        let liveness = registration.liveness();
        deliver(&fixture, "desk", 0..STANZAS, LARGE_BODY).await?;
        let (stop, shutdown) = stop_signal();
        request(stop)?;
        let (mut stream, _client) = start(&fixture, registration, shutdown).await?;
        assert_eq!(settle(&mut stream).await, None);
        assert!(liveness.is_alive());
        fixture
            .router
            .handle()
            .retire_account(fixture.registration.account())
            .await?;
        assert_eq!(settle(&mut stream).await, None);
        clock.advance(close::CLOSE_TIMEOUT);
        assert_eq!(stream.await, CloseOutcome::AccountDeleted);
        fixture.finish().await
    })
}

async fn stop_behind_a_replay(
    fixture: &Fixture,
    live: std::ops::Range<usize>,
    body: usize,
) -> TestResult<String> {
    let registration = register(fixture, "desk").await?;
    let (stop, shutdown) = stop_signal();
    let (mut stream, mut client) = start(fixture, registration, shutdown).await?;
    let mut output = client.start_replay(&mut stream).await?;
    assert_eq!(settle(&mut stream).await, None);
    deliver(fixture, "desk", live, body).await?;
    assert_eq!(settle(&mut stream).await, None);
    request(stop)?;
    assert!(poll!(stream.as_mut()).is_pending());
    let (outcome, rest) = join(stream, client.read_until_closed()).await;
    output.push_str(&rest?);
    assert_eq!(outcome, CloseOutcome::SystemShutdown);
    assert!(output.ends_with(&format!(">{STOPPED}")));
    Ok(output)
}

#[test]
fn a_stop_during_an_offline_replay_writes_nothing_behind_it() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let fixture = replay_fixture(RECORDS, 0, LARGE_BODY).await?;
        let output = stop_behind_a_replay(&fixture, 100..101, 0).await?;
        let received = written(&output);
        assert!(received.len() < RECORDS);
        assert_eq!(received, Vec::from_iter(0..received.len()));
        let kept = stored_sequences(&fixture).await?;
        let removed = RECORDS - kept.len();
        assert!(removed <= received.len());
        assert_eq!(
            kept,
            Vec::from_iter((removed..RECORDS).map(|id| id as u64 + 1))
        );
        fixture.finish().await
    })
}

#[test]
fn a_stop_during_a_replay_of_subscription_requests_writes_nothing_behind_it() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        let fixture = replay_fixture(2, RECORDS, LARGE_BODY).await?;
        let output = stop_behind_a_replay(&fixture, 100..101, 0).await?;
        let received = written_as("<presence", &output);
        assert!(received.len() < RECORDS);
        assert_eq!(received, Vec::from_iter(0..received.len()));
        assert!(written(&output).is_empty());
        assert_eq!(stored_sequences(&fixture).await?, [1, 2]);
        let pending = fixture
            .storage
            .begin_read()
            .await?
            .pending_requests(fixture.registration.account())
            .await?;
        assert_eq!(pending.len(), RECORDS);
        fixture.finish().await
    })
}

#[test]
fn a_stop_after_a_replay_writes_what_is_behind_it() -> TestResult {
    run(async {
        let _clock = FrozenClock::start();
        for (messages, requests) in [(3, 0), (0, 3)] {
            let fixture = replay_fixture(messages, requests, 0).await?;
            let output = stop_behind_a_replay(&fixture, messages..STANZAS, LARGE_BODY).await?;
            assert_eq!(
                written_as("<presence", &output),
                Vec::from_iter(0..requests)
            );
            assert_eq!(written(&output), Vec::from_iter(0..STANZAS));
            assert_eq!(fixture.count().await?, 0);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn many_clients_that_do_not_read_stop_inside_the_worker_grace() -> TestResult {
    run(async {
        let clock = FrozenClock::start();
        let fixture = Fixture::new(&[]).await?;
        let (stop, shutdown) = stop_signal();
        let mut streams = Vec::new();
        let mut clients = Vec::new();
        for index in 0..20 {
            let resource = format!("desk{index}");
            let registration = register(&fixture, &resource).await?;
            let stanza = message(&resource, 0, LARGE_BODY).await?;
            for _ in 0..STANZAS {
                fixture.router.handle().route_full(stanza.clone()).await?;
            }
            let (stream, client) = start(&fixture, registration, shutdown.clone()).await?;
            streams.push(stream);
            clients.push(client);
        }
        request(stop)?;
        let deadline = clock.now() + WORKER_SHUTDOWN_GRACE;
        let mut streams = join_all(streams).boxed_local();
        let outcomes = loop {
            if let Ok(outcomes) = timeout(Duration::from_millis(20), streams.as_mut()).await {
                break outcomes;
            }
            clock.advance(Duration::from_secs(1));
            assert!(clock.now() < deadline, "the streams outlived the stop");
        };
        assert!(
            outcomes
                .iter()
                .all(|outcome| *outcome == CloseOutcome::SystemShutdown)
        );
        fixture.finish().await
    })
}

async fn last_flush(
    outbox: &mut Outbox<'_, GlobalChunkAllocator, LinkWriter<GlobalChunkAllocator>>,
    transport: &link::LinkTransport<GlobalChunkAllocator>,
) -> TestResult<ControlledWriter> {
    let mut controlled = ControlledWriter::default();
    {
        let flushing = pin!(outbox.flush_written());
        let writing = pin!(transport.write(&mut controlled, None));
        match select(flushing, writing).await {
            Either::Left((flushed, _)) => assert_eq!(flushed, Ok(())),
            Either::Right(_) => return Err("the transport ended early".into()),
        }
    }
    Ok(controlled)
}

#[test]
fn a_flush_cancelled_while_the_writer_is_full_keeps_every_stanza() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[]).await?;
        let (writer, _incoming, transport) = link::link();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, writer);
        for id in 0..STANZAS {
            outbox.push(Output::Routed(message("phone", id, 0).await?));
        }
        assert!(poll!(pin!(outbox.flush())).is_pending());
        assert!(!outbox.queue.is_empty());
        let controlled = last_flush(&mut outbox, &transport).await?;
        assert_eq!(written(&controlled.bytes), Vec::from_iter(0..STANZAS));
        drop(outbox);
        fixture.finish().await
    })
}

#[test]
fn a_last_flush_covers_stanzas_that_the_writer_already_took() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[]).await?;
        let (writer, _incoming, transport) = link::link();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, writer);
        for id in 0..2 {
            outbox.push(Output::Routed(message("phone", id, 0).await?));
        }
        assert!(poll!(pin!(outbox.flush())).is_pending());
        assert!(outbox.queue.is_empty());
        let controlled = last_flush(&mut outbox, &transport).await?;
        assert_eq!(written(&controlled.bytes), [0, 1]);
        assert_eq!(controlled.flushed.last(), Some(&OutputSequence::new(2)));
        drop(outbox);
        fixture.finish().await
    })
}
