// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::error::Error;
use std::io::{self, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream as StdTcpStream};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use compio::runtime::Runtime;
use compio::time::timeout;
use hmac::{Hmac, KeyInit, Mac};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramHash, ScramIterations, ScramVerifier,
};
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::GlobalChunkAllocator;
use redb::{ReadableTable, TableDefinition};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use sha1::Sha1;
use sha2::{Digest, Sha256};

use super::authenticate::{SASL_NAMESPACE, account_key, decoy_identity};
use super::establish::{STARTTLS_FEATURES, STARTTLS_NAMESPACE, STARTTLS_PROCEED};
use super::*;
use crate::admission::connection_limit::{ConnectionAdmission, ConnectionLimiter};
use crate::c2s::unauthenticated_limit::{
    Admission as UnauthenticatedAdmission, UnauthenticatedLimiter,
};
use crate::config::Config;
use crate::config::limits::ByteRate;
use crate::hosts::HostsError;
use crate::router::Router;
use crate::router::local::LocalRouter;
use crate::xml_stream::STREAM_FOOTER;

const TIMEOUT: Duration = Duration::from_secs(5);
const OPEN: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' to='localhost' version='1.0'>";
const PSI_OPEN: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' to='localhost' version='1.0' xmlns='jabber:client' xml:lang='es' xmlns:xml='http://www.w3.org/XML/1998/namespace'>";
const CLOSE: &str = "</stream:stream>";
const MAX_STANZA_BYTES: NonZeroUsize = NonZeroUsize::new(10_000).unwrap();

fn hosts() -> Result<Hosts, HostsError> {
    let config = Config::default();
    Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())
}

fn test_router(hosts: &Hosts) -> Router<GlobalChunkAllocator> {
    Router::new(hosts.clone(), LocalRouter::new(GlobalChunkAllocator))
}

fn auth() -> std::io::Result<(Arc<AuthService>, tempfile::TempDir)> {
    let (auth, _database, directory) = auth_with_database()?;
    Ok((auth, directory))
}

fn auth_with_database() -> std::io::Result<(Arc<AuthService>, RedbStorage, tempfile::TempDir)> {
    let directory = tempfile::tempdir()?;
    let storage =
        RedbStorage::open(directory.path().join("accounts.redb")).map_err(std::io::Error::other)?;
    Ok((
        Arc::new(AuthService {
            storage: storage.clone(),
        }),
        storage,
        directory,
    ))
}

fn run_case_with_rate(
    input: &[u8],
    shutdown_write: bool,
    max_stanza_bytes: NonZeroUsize,
    xml_rate: &ByteRate,
) -> Result<(CloseOutcome, Duration, String), Box<dyn Error>> {
    run_case_with_timeouts(
        input,
        shutdown_write,
        max_stanza_bytes,
        xml_rate,
        Duration::from_secs(10),
        Duration::from_secs(10),
    )
}

fn run_case_with_timeouts(
    input: &[u8],
    shutdown_write: bool,
    max_stanza_bytes: NonZeroUsize,
    xml_rate: &ByteRate,
    establishment_timeout: Duration,
    authentication_timeout: Duration,
) -> Result<(CloseOutcome, Duration, String), Box<dyn Error>> {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let address = listener.local_addr()?;
        let mut client = StdTcpStream::connect(address)?;
        client.set_read_timeout(Some(TIMEOUT))?;
        client.write_all(input)?;
        if shutdown_write {
            client.shutdown(Shutdown::Write)?;
        }
        let (transport, peer) = listener.accept().await?;
        let limiter = ConnectionLimiter::new(1);
        let ConnectionAdmission::Allowed(permit) = limiter.reserve(peer.ip(), Instant::now()).await
        else {
            return Err("first connection was denied".into());
        };
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
            unauthenticated.reserve(Instant::now()).await
        else {
            return Err("first unauthenticated connection was denied".into());
        };
        let hosts = hosts()?;
        let (auth, _directory) = auth()?;
        let router = test_router(&hosts);
        let started = Instant::now();
        let stream = XmppStream::new(
            transport,
            StreamAdmission::new(
                permit,
                unauthenticated_permit,
                0,
                0,
                C2sWorkerMetrics::detached(),
            ),
            hosts.clone(),
            auth,
            router.handle(),
            StreamSettings::new(
                AuthMechanisms::ALL,
                &crate::config::limits::C2sLimitProfile {
                    max_stanza_bytes,
                    incoming_xml_per_connection: ByteRate {
                        bytes_per_second: xml_rate.bytes_per_second,
                        burst_bytes: xml_rate.burst_bytes,
                    },
                    ..crate::config::limits::C2sLimitProfile::default()
                },
                StreamTimeouts {
                    establishment: establishment_timeout,
                    authentication: authentication_timeout,
                    binding: Duration::from_secs(10),
                },
                NonZeroUsize::new(10).unwrap(),
                GlobalChunkAllocator,
                C2sWorkerMetrics::detached(),
            ),
        );
        let outcome = Box::pin(stream.run()).await;
        router.shutdown().await?;
        let elapsed = started.elapsed();
        assert!(matches!(
            limiter.reserve(peer.ip(), Instant::now()).await,
            ConnectionAdmission::Allowed(_)
        ));
        assert!(matches!(
            unauthenticated.reserve(Instant::now()).await,
            UnauthenticatedAdmission::Allowed(_)
        ));
        let mut response = Vec::new();
        let mut buffer = [0; 1024];
        loop {
            match client.read(&mut buffer) {
                Ok(0) => break,
                Ok(amount) => response.extend_from_slice(&buffer[..amount]),
                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => break,
                Err(error) => return Err(error.into()),
            }
        }
        let response = String::from_utf8(response)?;
        listener.close().await?;
        Ok((outcome, elapsed, response))
    }))?
}

async fn phase_socket_pair() -> io::Result<(TcpStream, StdTcpStream)> {
    let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
    let peer = StdTcpStream::connect(listener.local_addr()?)?;
    peer.set_read_timeout(Some(TIMEOUT))?;
    let (socket, _) = listener.accept().await?;
    listener.close().await?;
    Ok((socket, peer))
}

#[test]
fn elapsed_and_overflowed_phase_deadlines_leave_transport_with_the_close_owner() -> io::Result<()> {
    use compio::io::AsyncReadExt as _;

    Runtime::new()?.block_on(async {
        for outcome in [
            CloseOutcome::EstablishmentTimeout,
            CloseOutcome::AuthenticationTimeout,
            CloseOutcome::BindingTimeout,
        ] {
            for deadline in [
                Some(Instant::now()),
                Instant::now().checked_add(Duration::MAX),
            ] {
                let (mut socket, mut peer) = phase_socket_pair().await?;
                let polled = Cell::new(false);
                let result = run_phase(
                    deadline,
                    outcome,
                    pin!(async {
                        polled.set(true);
                        Ok(())
                    }),
                )
                .await;
                assert_eq!(result, Err(outcome));
                assert!(!polled.get());
                peer.write_all(&[42])?;
                let compio::BufResult(received, byte) = socket.read_exact([0; 1]).await;
                received?;
                assert_eq!(byte, [42]);
            }
        }
        Ok(())
    })
}

#[test]
fn phase_work_ready_after_expiry_is_not_polled_again() -> io::Result<()> {
    use compio::io::AsyncReadExt as _;

    Runtime::new()?.block_on(async {
        for outcome in [
            CloseOutcome::EstablishmentTimeout,
            CloseOutcome::AuthenticationTimeout,
            CloseOutcome::BindingTimeout,
        ] {
            let (mut socket, mut peer) = phase_socket_pair().await?;
            let clock = crate::clock::FrozenClock::start();
            let deadline = clock.now() + Duration::from_millis(20);
            let ready = Cell::new(false);
            let polls = Cell::new(0);
            let operation = pin!(std::future::poll_fn(|_| {
                polls.set(polls.get() + 1);
                if ready.get() {
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }));
            let mut phase = pin!(run_phase(Some(deadline), outcome, operation));
            assert!(futures_util::poll!(phase.as_mut()).is_pending());
            assert_eq!(polls.get(), 1);
            clock.advance(Duration::from_millis(20));
            ready.set(true);
            assert_eq!(phase.await, Err(outcome));
            assert_eq!(polls.get(), 1);
            peer.write_all(&[42])?;
            let compio::BufResult(received, byte) = socket.read_exact([0; 1]).await;
            received?;
            assert_eq!(byte, [42]);
        }
        Ok(())
    })
}

#[test]
fn timely_phase_results_keep_the_socket_open() -> io::Result<()> {
    use compio::io::AsyncReadExt as _;

    Runtime::new()?.block_on(async {
        for result in [Ok(42), Err(CloseOutcome::TransportError)] {
            let (mut socket, mut peer) = phase_socket_pair().await?;
            let deadline = Instant::now() + TIMEOUT;
            assert_eq!(
                run_phase(
                    Some(deadline),
                    CloseOutcome::BindingTimeout,
                    pin!(std::future::ready(result))
                )
                .await,
                result
            );
            peer.write_all(&[42])?;
            let compio::BufResult(received, byte) = socket.read_exact([0; 1]).await;
            received?;
            assert_eq!(byte, [42]);
        }
        Ok(())
    })
}

fn read_through(stream: &mut impl Read, marker: &[u8]) -> std::io::Result<Vec<u8>> {
    let mut response = Vec::new();
    let mut byte = [0];
    while response.len() < 16 * 1024 && !response.ends_with(marker) {
        stream.read_exact(&mut byte)?;
        response.push(byte[0]);
    }
    if response.ends_with(marker) {
        Ok(response)
    } else {
        Err(std::io::Error::other("response marker missing"))
    }
}

fn run_starttls_restart_case_with_timeout(
    restart_open: &str,
    authentication_timeout: Duration,
    wait_for_timeout: bool,
) -> Result<(CloseOutcome, String, String), Box<dyn Error + Send + Sync>> {
    let restart_open = restart_open.to_owned();
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let hosts = hosts()?;
        let mut roots = RootCertStore::empty();
        let certificate = hosts
            .certified_key("localhost")
            .ok_or("missing certificate")?
            .cert[0]
            .clone();
        roots.add(certificate)?;
        let tls_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let address = listener.local_addr()?;
        let client = std::thread::spawn(
            move || -> Result<(String, String), Box<dyn Error + Send + Sync>> {
                let mut socket = StdTcpStream::connect(address)?;
                socket.set_read_timeout(Some(TIMEOUT))?;
                socket.set_write_timeout(Some(TIMEOUT))?;
                socket.write_all(PSI_OPEN.as_bytes())?;
                let response = read_through(&mut socket, b"</stream:features>")?;
                let before_tls = String::from_utf8(response)?;
                socket.write_all(format!("<starttls xmlns='{STARTTLS_NAMESPACE}'/>").as_bytes())?;
                assert_eq!(
                    read_through(&mut socket, STARTTLS_PROCEED.as_bytes())?,
                    STARTTLS_PROCEED.as_bytes()
                );
                let connection = ClientConnection::new(
                    Arc::new(tls_config),
                    ServerName::try_from("localhost")?,
                )?;
                let mut tls = StreamOwned::new(connection, socket);
                tls.write_all(restart_open.as_bytes())?;
                let mut after_tls = if restart_open == PSI_OPEN {
                    let features = read_through(&mut tls, b"</stream:features>")?;
                    if !wait_for_timeout {
                        tls.write_all(CLOSE.as_bytes())?;
                    }
                    String::from_utf8(features)?
                } else {
                    String::new()
                };
                after_tls.push_str(&String::from_utf8(read_through(
                    &mut tls,
                    CLOSE.as_bytes(),
                )?)?);
                if restart_open != PSI_OPEN || wait_for_timeout {
                    tls.write_all(CLOSE.as_bytes())?;
                }
                tls.conn.send_close_notify();
                tls.flush()?;
                tls.read_to_string(&mut after_tls)?;
                Ok((before_tls, after_tls))
            },
        );
        let (transport, peer) = listener.accept().await?;
        let limiter = ConnectionLimiter::new(1);
        let ConnectionAdmission::Allowed(permit) = limiter.reserve(peer.ip(), Instant::now()).await
        else {
            return Err("first connection was denied".into());
        };
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
            unauthenticated.reserve(Instant::now()).await
        else {
            return Err("first unauthenticated connection was denied".into());
        };
        let (auth, _directory) = auth()?;
        let router = test_router(&hosts);
        let stream = XmppStream::new(
            transport,
            StreamAdmission::new(
                permit,
                unauthenticated_permit,
                0,
                0,
                C2sWorkerMetrics::detached(),
            ),
            hosts,
            auth,
            router.handle(),
            StreamSettings::new(
                AuthMechanisms::ALL,
                &crate::config::limits::C2sLimitProfile {
                    max_stanza_bytes: MAX_STANZA_BYTES,
                    ..crate::config::limits::C2sLimitProfile::default()
                },
                StreamTimeouts {
                    establishment: Duration::from_secs(10),
                    authentication: authentication_timeout,
                    binding: Duration::from_secs(10),
                },
                NonZeroUsize::new(10).unwrap(),
                GlobalChunkAllocator,
                C2sWorkerMetrics::detached(),
            ),
        );
        let outcome = Box::pin(stream.run()).await;
        router.shutdown().await?;
        let (before_tls, after_tls) = client.join().map_err(|_| "client thread panicked")??;
        listener.close().await?;
        Ok::<_, Box<dyn Error + Send + Sync>>((outcome, before_tls, after_tls))
    }))?
}

#[test]
fn blocked_certificate_preparation_cancels_without_losing_completed_tls()
-> Result<(), Box<dyn Error + Send + Sync>> {
    use compio::io::compat::AsyncStream;
    use futures_rustls::TlsAcceptor;
    use futures_util::FutureExt as _;
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let hosts = hosts()?;
        let mut roots = RootCertStore::empty();
        roots.add(
            hosts
                .certified_key("localhost")
                .ok_or("no certificate")?
                .cert[0]
                .clone(),
        )?;
        let client_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let address = listener.local_addr()?;
        let client = std::thread::spawn(move || -> Result<(), Box<dyn Error + Send + Sync>> {
            let socket = StdTcpStream::connect(address)?;
            socket.set_read_timeout(Some(TIMEOUT))?;
            socket.set_write_timeout(Some(TIMEOUT))?;
            let connection =
                ClientConnection::new(Arc::new(client_config), ServerName::try_from("localhost")?)?;
            let mut tls = StreamOwned::new(connection, socket);
            assert_eq!(tls.read(&mut [0; 1])?, 0);
            assert!(!tls.conn.is_handshaking());
            tls.conn.send_close_notify();
            tls.flush()?;
            assert_eq!(tls.sock.read(&mut [0; 1])?, 0);
            Ok(())
        });
        let (socket, _) = listener.accept().await?;
        let mut transport = TlsAcceptor::from(
            hosts
                .tls_handshake("localhost")
                .await
                .ok_or("no TLS config")?
                .config,
        )
        .accept(super::renegotiation::RecordGuard::new(
            Box::pin(AsyncStream::new(
                crate::xml_stream::traffic::ObservedIo::new(
                    socket.clone(),
                    crate::c2s::stream::traffic::C2sTraffic::detached(),
                ),
            )),
            socket.clone(),
        ))
        .await?;
        let version = transport.get_ref().1.protocol_version();
        transport.get_mut().0.handshake_complete(version);
        let clock = crate::clock::FrozenClock::start();
        let phase = Duration::from_millis(20);
        let context = close::CloseContext {
            socket,
            shutdown: std::future::pending::<Instant>().boxed_local().shared(),
            phase_deadline: Some(clock.now() + phase),
        };
        let entered = Cell::new(false);
        let cancelled = Cell::new(false);
        struct Cancellation<'a>(&'a Cell<bool>);
        impl Drop for Cancellation<'_> {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        let result = establish::prepare_tls(&mut transport, &context, async |_| {
            entered.set(true);
            clock.advance(phase);
            let _cancellation = Cancellation(&cancelled);
            std::future::pending::<Result<(), CloseOutcome>>().await
        })
        .await;
        assert_eq!(result, Err(CloseOutcome::EstablishmentTimeout));
        assert!(entered.get());
        assert!(cancelled.get());
        client.join().map_err(|_| "client thread panicked")??;
        listener.close().await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(())
    }))?
}

#[test]
fn authentication_deadline_starts_after_sasl_offer() -> Result<(), Box<dyn Error + Send + Sync>> {
    let (outcome, before_tls, after_tls) =
        run_starttls_restart_case_with_timeout(PSI_OPEN, Duration::from_millis(50), true)?;
    assert_eq!(outcome, CloseOutcome::AuthenticationTimeout);
    assert!(before_tls.contains(STARTTLS_FEATURES));
    assert!(
        after_tls
            .contains(&sasl_features(AuthMechanisms::ALL, false).ok_or("missing SCRAM offer")?)
    );
    Ok(())
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> Result<[u8; 32], Box<dyn Error + Send + Sync>> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key)?;
    mac.update(message);
    Ok(mac.finalize().into_bytes().into())
}

fn hmac_scram(
    hash: ScramHash,
    key: &[u8],
    message: &[u8],
) -> Result<Vec<u8>, Box<dyn Error + Send + Sync>> {
    match hash {
        ScramHash::Sha1 => {
            let mut mac = Hmac::<Sha1>::new_from_slice(key)?;
            mac.update(message);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        ScramHash::Sha256 => Ok(hmac_sha256(key, message)?.to_vec()),
        ScramHash::Sha512 => {
            let mut mac = Hmac::<sha2::Sha512>::new_from_slice(key)?;
            mac.update(message);
            Ok(mac.finalize().into_bytes().to_vec())
        }
    }
}

fn run_sasl_case_with_iterations<F>(
    tls_open: &str,
    stored_iterations: Option<u32>,
    mechanisms: AuthMechanisms,
    exchange: F,
) -> Result<CloseOutcome, Box<dyn Error + Send + Sync>>
where
    F: FnOnce(
            &mut StreamOwned<ClientConnection, StdTcpStream>,
        ) -> Result<(), Box<dyn Error + Send + Sync>>
        + Send
        + 'static,
{
    let tls_open = tls_open.to_owned();
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, async {
        let hosts = hosts()?;
        let mut roots = RootCertStore::empty();
        roots.add(
            hosts
                .certified_key("localhost")
                .ok_or("no certificate")?
                .cert[0]
                .clone(),
        )?;
        let tls_config = ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let address = listener.local_addr()?;
        let client = std::thread::spawn(move || -> Result<(), Box<dyn Error + Send + Sync>> {
            let mut socket = StdTcpStream::connect(address)?;
            socket.set_read_timeout(Some(TIMEOUT))?;
            socket.set_write_timeout(Some(TIMEOUT))?;
            socket.write_all(PSI_OPEN.as_bytes())?;
            read_through(&mut socket, b"</stream:features>")?;
            socket.write_all(format!("<starttls xmlns='{STARTTLS_NAMESPACE}'/>").as_bytes())?;
            read_through(&mut socket, STARTTLS_PROCEED.as_bytes())?;
            let connection =
                ClientConnection::new(Arc::new(tls_config), ServerName::try_from("localhost")?)?;
            let mut tls = StreamOwned::new(connection, socket);
            tls.write_all(tls_open.as_bytes())?;
            read_through(&mut tls, b"</stream:features>")?;
            exchange(&mut tls)
        });
        let (transport, peer) = listener.accept().await?;
        let limiter = ConnectionLimiter::new(1);
        let ConnectionAdmission::Allowed(permit) = limiter.reserve(peer.ip(), Instant::now()).await
        else {
            return Err("connection denied".into());
        };
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
            unauthenticated.reserve(Instant::now()).await
        else {
            return Err("unauthenticated connection denied".into());
        };
        let (auth, database, _directory) = auth_with_database()?;
        if let Some(stored_iterations) = stored_iterations {
            let key = account_key("alice", "localhost").ok_or("invalid account key")?;
            let verifier = ScramVerifier::derive(
                ScramHash::Sha256,
                "pencil",
                [7; 16],
                ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?,
            )?;
            let mut transaction = auth.storage.begin_write().await?;
            transaction
                .create_account(NewAccount {
                    key: key.clone(),
                    credentials: ScramCredentials::new(verifier),
                })
                .await?;
            transaction.commit().await?;
            if stored_iterations != SCRAM_POLICY_ITERATIONS.get() {
                let transaction = database.as_ref().begin_write()?;
                {
                    let mut table = transaction
                        .open_table(TableDefinition::<&str, &[u8]>::new("lonewolf_accounts"))?;
                    let mut record = table
                        .get(key.as_str())?
                        .ok_or("missing account record")?
                        .value()
                        .to_vec();
                    record[18..22].copy_from_slice(&stored_iterations.to_le_bytes());
                    table.insert(key.as_str(), record.as_slice())?;
                }
                transaction.commit()?;
            }
        }
        let router = test_router(&hosts);
        let stream = XmppStream::new(
            transport,
            StreamAdmission::new(
                permit,
                unauthenticated_permit,
                0,
                0,
                C2sWorkerMetrics::detached(),
            ),
            hosts,
            auth,
            router.handle(),
            StreamSettings::new(
                mechanisms,
                &crate::config::limits::C2sLimitProfile {
                    max_stanza_bytes: MAX_STANZA_BYTES,
                    ..crate::config::limits::C2sLimitProfile::default()
                },
                StreamTimeouts {
                    establishment: Duration::from_secs(10),
                    authentication: Duration::from_secs(10),
                    binding: Duration::from_secs(10),
                },
                NonZeroUsize::new(10).unwrap(),
                GlobalChunkAllocator,
                C2sWorkerMetrics::detached(),
            ),
        );
        let outcome = Box::pin(stream.run()).await;
        router.shutdown().await?;
        client.join().map_err(|_| "client thread panicked")??;
        listener.close().await?;
        Ok::<_, Box<dyn Error + Send + Sync>>(outcome)
    }))?
}

fn sasl_auth(mechanism: &str, first: &str) -> String {
    format!(
        "<auth xmlns='{SASL_NAMESPACE}' mechanism='{mechanism}'>{}</auth>",
        STANDARD.encode(first)
    )
}

fn sasl_challenge(tls: &mut impl Read) -> Result<String, Box<dyn Error + Send + Sync>> {
    let challenge = String::from_utf8(read_through(tls, b"</challenge>")?)?;
    let encoded = challenge
        .split_once('>')
        .ok_or("invalid challenge")?
        .1
        .strip_suffix("</challenge>")
        .ok_or("invalid challenge")?;
    Ok(String::from_utf8(STANDARD.decode(encoded)?)?)
}

#[test]
fn legacy_iteration_account_gets_decoy_challenge_and_cannot_log_in()
-> Result<(), Box<dyn Error + Send + Sync>> {
    let outcome =
        run_sasl_case_with_iterations(PSI_OPEN, Some(4096), AuthMechanisms::ALL, |tls| {
            tls.write_all(sasl_auth("SCRAM-SHA-256", "n,,n=alice,r=clientnonce").as_bytes())?;
            let challenge = sasl_challenge(tls)?;
            let (nonce, parameters) = challenge
                .split_once(",s=")
                .ok_or("missing challenge salt")?;
            let (encoded_salt, iterations) = parameters
                .split_once(",i=")
                .ok_or("missing challenge iterations")?;
            assert_eq!(iterations, SCRAM_POLICY_ITERATIONS.get().to_string());
            assert_ne!(encoded_salt, STANDARD.encode([7; 16]));
            let salt = STANDARD.decode(encoded_salt)?;
            let mut salted = [0; 32];
            pbkdf2::pbkdf2_hmac::<Sha256>(
                b"pencil",
                &salt,
                SCRAM_POLICY_ITERATIONS.get(),
                &mut salted,
            );
            let client_key = hmac_scram(ScramHash::Sha256, &salted, b"Client Key")?;
            let stored_key = Sha256::digest(&client_key);
            let without_proof = format!("c=biws,{nonce}");
            let auth_message = format!("n=alice,r=clientnonce,{challenge},{without_proof}");
            let signature = hmac_scram(ScramHash::Sha256, &stored_key, auth_message.as_bytes())?;
            let mut proof = client_key;
            for (byte, signature) in proof.iter_mut().zip(signature) {
                *byte ^= signature;
            }
            let response = format!("{without_proof},p={}", STANDARD.encode(proof));
            tls.write_all(
                format!(
                    "<response xmlns='{SASL_NAMESPACE}'>{}</response>",
                    STANDARD.encode(response)
                )
                .as_bytes(),
            )?;
            let failure = String::from_utf8(read_through(tls, b"</failure>")?)?;
            assert!(failure.contains("<not-authorized/>"), "{failure}");
            tls.write_all(CLOSE.as_bytes())?;
            let rest = String::from_utf8(read_through(tls, CLOSE.as_bytes())?)?;
            tls.conn.send_close_notify();
            tls.flush()?;
            assert!(rest.ends_with(STREAM_FOOTER));
            Ok(())
        })?;
    assert_eq!(outcome, CloseOutcome::StreamEnd);
    Ok(())
}

#[test]
fn decoy_identity_separates_hosts_and_invalid_account_names()
-> Result<(), Box<dyn Error + Send + Sync>> {
    let localhost = account_key("Alice", "localhost").ok_or("invalid account key")?;
    let other_host = account_key("alice", "other.example").ok_or("invalid account key")?;
    assert_eq!(
        decoy_identity(Some(&localhost), "Alice", "localhost"),
        decoy_identity(Some(&localhost), "alice", "localhost")
    );
    assert_ne!(
        decoy_identity(Some(&localhost), "Alice", "localhost"),
        decoy_identity(Some(&other_host), "alice", "other.example")
    );
    assert_ne!(
        decoy_identity(None, "Alice", "localhost"),
        decoy_identity(Some(&localhost), "alice", "localhost")
    );
    Ok(())
}

#[test]
fn stream_whitespace_consumes_xml_allowance() -> Result<(), Box<dyn Error>> {
    let input = format!("{OPEN} {CLOSE}");
    let rate = ByteRate {
        bytes_per_second: NonZeroUsize::new(10).ok_or("invalid rate")?,
        burst_bytes: NonZeroUsize::new(OPEN.len() + CLOSE.len()).ok_or("invalid burst")?,
    };
    let (outcome, elapsed, _) =
        run_case_with_rate(input.as_bytes(), true, MAX_STANZA_BYTES, &rate)?;
    assert_eq!(outcome, CloseOutcome::StreamEnd);
    assert!(elapsed >= Duration::from_millis(50));
    Ok(())
}

#[test]
fn cancelled_rate_wait_releases_connection() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let mut client = StdTcpStream::connect(listener.local_addr()?)?;
        client.write_all(OPEN.as_bytes())?;
        let (transport, peer) = listener.accept().await?;
        let limiter = ConnectionLimiter::new(1);
        let ConnectionAdmission::Allowed(permit) = limiter.reserve(peer.ip(), Instant::now()).await
        else {
            return Err("first connection was denied".into());
        };
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
            unauthenticated.reserve(Instant::now()).await
        else {
            return Err("first unauthenticated connection was denied".into());
        };
        let rate = ByteRate {
            bytes_per_second: NonZeroUsize::MIN,
            burst_bytes: NonZeroUsize::MIN,
        };
        let hosts = hosts()?;
        let (auth, _directory) = auth()?;
        let router = test_router(&hosts);
        let stream = XmppStream::new(
            transport,
            StreamAdmission::new(
                permit,
                unauthenticated_permit,
                0,
                0,
                C2sWorkerMetrics::detached(),
            ),
            hosts.clone(),
            auth,
            router.handle(),
            StreamSettings::new(
                AuthMechanisms::ALL,
                &crate::config::limits::C2sLimitProfile {
                    max_stanza_bytes: MAX_STANZA_BYTES,
                    incoming_xml_per_connection: rate,
                    ..crate::config::limits::C2sLimitProfile::default()
                },
                StreamTimeouts {
                    establishment: Duration::from_secs(10),
                    authentication: Duration::from_secs(10),
                    binding: Duration::from_secs(10),
                },
                NonZeroUsize::new(10).unwrap(),
                GlobalChunkAllocator,
                C2sWorkerMetrics::detached(),
            ),
        );
        assert!(
            timeout(Duration::from_millis(20), Box::pin(stream.run()))
                .await
                .is_err()
        );
        assert!(matches!(
            limiter.reserve(peer.ip(), Instant::now()).await,
            ConnectionAdmission::Allowed(_)
        ));
        assert!(matches!(
            unauthenticated.reserve(Instant::now()).await,
            UnauthenticatedAdmission::Allowed(_)
        ));
        listener.close().await?;
        router.shutdown().await?;
        Ok::<_, Box<dyn Error>>(())
    })
}

#[test]
fn cancelled_binding_phase_records_a_cancelled_close() -> io::Result<()> {
    let metrics = crate::c2s::metrics::C2sMetrics::detached();
    drop(ConnectionLifecycle {
        tls_mode: crate::config::TlsMode::StartTls,
        connection_id: 7,
        listener_id: 2,
        worker_id: 3,
        accepted_at: Instant::now(),
        phase: StreamPhase::Binding,
        bound_at: None,
        metrics: metrics.worker(0, 0),
        outcome: None,
    });
    let output = metrics.render().map_err(io::Error::other)?;
    assert!(output.lines().any(|line| line == "lonewolf_c2s_connections_closed_total{listener=\"0\",phase=\"binding\",outcome=\"cancelled\"} 1"), "{output}");
    assert!(
        output
            .lines()
            .any(|line| line == "lonewolf_c2s_session_duration_seconds_count 0"),
        "{output}"
    );
    Ok(())
}

#[test]
fn unpolled_admission_records_a_cancelled_close() -> Result<(), Box<dyn Error>> {
    let metrics = crate::c2s::metrics::C2sMetrics::detached();
    Runtime::new()?.block_on(async {
        let limiter = ConnectionLimiter::new(1);
        let ConnectionAdmission::Allowed(permit) = limiter
            .reserve(Ipv4Addr::LOCALHOST.into(), Instant::now())
            .await
        else {
            return Err("connection denied".into());
        };
        let unauthenticated = Arc::new(UnauthenticatedLimiter::new(NonZeroUsize::MIN));
        let UnauthenticatedAdmission::Allowed(unauthenticated_permit) =
            unauthenticated.reserve(Instant::now()).await
        else {
            return Err("unauthenticated connection denied".into());
        };
        drop(StreamAdmission::new(
            permit,
            unauthenticated_permit,
            2,
            3,
            metrics.worker(0, 0),
        ));
        assert_eq!(unauthenticated.active_count(), 0);
        Ok::<_, Box<dyn Error>>(())
    })?;
    let output = metrics.render()?;
    assert!(output.lines().any(|line| line == "lonewolf_c2s_connections_closed_total{listener=\"0\",phase=\"establishing\",outcome=\"cancelled\"} 1"), "{output}");
    Ok(())
}

#[test]
fn internal_failure_sends_a_stream_error_before_closing() -> Result<(), Box<dyn Error>> {
    Runtime::new()?.block_on(async {
        let output = CloseOutcome::InternalError
            .stream_condition()
            .map(crate::xml_stream::stream_error_xml)
            .ok_or("missing error")?;
        assert_eq!(output, "<stream:error><internal-server-error xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error></stream:stream>");
        Ok(())
    })
}

#[test]
fn panicking_phase_closes_its_socket_before_waiting_for_tracked_work() -> Result<(), Box<dyn Error>>
{
    Runtime::new()?.block_on(async {
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let mut client = StdTcpStream::connect(listener.local_addr()?)?;
        client.set_read_timeout(Some(Duration::from_secs(1)))?;
        let (transport, _) = listener.accept().await?;
        let metrics = crate::c2s::metrics::C2sMetrics::detached();
        let worker_metrics = metrics.worker(0, 0);
        let mut work = crate::delivery::WorkGroup::new();
        let guard = work.start();
        let mut completion = Box::pin(async {
            let outcome = finish_phases(
                async { panic!("phase failure") },
                &transport,
                &worker_metrics,
            )
            .await;
            work.drain().await;
            outcome
        });
        assert!(futures_util::poll!(completion.as_mut()).is_pending());
        assert_eq!(client.read(&mut [0; 1])?, 0);
        drop(guard);
        assert_eq!(completion.await, CloseOutcome::InternalError);
        let output = metrics.render()?;
        assert!(
            output
                .lines()
                .any(|line| line == "lonewolf_c2s_connection_panics_total{listener=\"0\"} 1"),
            "{output}"
        );
        listener.close().await?;
        Ok(())
    })
}

#[test]
fn external_features_require_connection_candidates_and_precede_scram()
-> Result<(), Box<dyn Error + Send + Sync>> {
    let absent = sasl_features(AuthMechanisms::ALL, false).ok_or("missing SCRAM offer")?;
    assert!(!absent.contains("EXTERNAL"));
    let present = sasl_features(AuthMechanisms::ALL, true).ok_or("missing EXTERNAL offer")?;
    assert!(present.contains(concat!(
        "<mechanism>EXTERNAL</mechanism>",
        "<mechanism>SCRAM-SHA-512-PLUS</mechanism><mechanism>SCRAM-SHA-512</mechanism>",
        "<mechanism>SCRAM-SHA-256-PLUS</mechanism><mechanism>SCRAM-SHA-256</mechanism>",
        "<mechanism>SCRAM-SHA-1-PLUS</mechanism><mechanism>SCRAM-SHA-1</mechanism>",
    )));
    Ok(())
}

#[test]
fn external_only_features_require_a_usable_certificate() -> Result<(), Box<dyn Error + Send + Sync>>
{
    let listener: crate::config::TcpListenerConfig =
        toml::from_str("auth_mechanisms = ['EXTERNAL']")?;
    assert!(sasl_features(listener.auth_mechanisms, false).is_none());
    assert_eq!(
        sasl_features(listener.auth_mechanisms, true).as_deref(),
        Some(
            "<stream:features><mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms></stream:features>"
        )
    );
    let empty: crate::config::TcpListenerConfig = toml::from_str("auth_mechanisms = []")?;
    assert!(sasl_features(empty.auth_mechanisms, false).is_none());
    assert!(sasl_features(empty.auth_mechanisms, true).is_none());
    Ok(())
}

#[test]
fn cancelled_bound_lifecycle_records_one_close_and_session() -> Result<(), Box<dyn Error>> {
    let metrics = crate::c2s::metrics::C2sMetrics::detached();
    drop(ConnectionLifecycle {
        tls_mode: crate::config::TlsMode::StartTls,
        connection_id: 7,
        listener_id: 0,
        worker_id: 0,
        accepted_at: Instant::now(),
        phase: StreamPhase::Bound,
        bound_at: Some(Instant::now()),
        metrics: metrics.worker(0, 0),
        outcome: None,
    });
    let output = metrics.render()?;
    assert!(output.lines().any(|line| line == "lonewolf_c2s_connections_closed_total{listener=\"0\",phase=\"bound\",outcome=\"cancelled\"} 1"), "{output}");
    assert!(
        output
            .lines()
            .any(|line| line == "lonewolf_c2s_session_duration_seconds_count 1"),
        "{output}"
    );
    Ok(())
}

#[test]
fn hard_listener_deadline_aborts_socket_before_adapters_and_keeps_child_guard_alive()
-> Result<(), Box<dyn Error>> {
    struct Adapter {
        _stream: compio::io::compat::AsyncStream<TcpStream>,
        peer: StdTcpStream,
        dropped: std::rc::Rc<std::cell::Cell<bool>>,
    }
    impl Drop for Adapter {
        fn drop(&mut self) {
            assert!(matches!(self.peer.read(&mut [0; 1]), Ok(0)));
            self.dropped.set(true);
        }
    }
    Runtime::new()?.block_on(async {
        let listener = crate::connection::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let peer = StdTcpStream::connect(listener.local_addr()?)?;
        peer.set_read_timeout(Some(Duration::from_secs(5)))?;
        let (socket, _) = listener.accept().await?;
        let dropped = std::rc::Rc::new(std::cell::Cell::new(false));
        let adapter = Adapter {
            _stream: compio::io::compat::AsyncStream::new(socket.clone()),
            peer,
            dropped: std::rc::Rc::clone(&dropped),
        };
        let mut work = crate::delivery::WorkGroup::new();
        let guard = work.start();
        let (release, completion) = futures_channel::oneshot::channel::<()>();
        let (done, mut finished) = futures_channel::oneshot::channel::<()>();
        compio::runtime::spawn(guard.run(async move {
            let _ = completion.await;
            let _ = done.send(());
        }))
        .detach();
        let active = futures_util::stream::FuturesUnordered::new();
        active.push(crate::connection::socket::ConnectionTask {
            _socket: crate::connection::socket::ConnectionSocket(socket),
            future: Box::pin(async move {
                let _adapter = adapter;
                std::future::pending::<()>().await;
            }),
        });
        let mut draining = Box::pin(crate::connection::drain_connections(
            active,
            Instant::now() + Duration::from_secs(1),
            crate::connection::ListenerKind::C2s,
            |_| {},
        ));
        assert!(futures_util::poll!(draining.as_mut()).is_pending());
        assert!(matches!(draining.await, Err(error) if error.kind() == io::ErrorKind::TimedOut));
        assert!(dropped.get());
        let mut drained = Box::pin(work.drain());
        assert!(futures_util::poll!(drained.as_mut()).is_pending());
        assert!(futures_util::poll!(&mut finished).is_pending());
        release
            .send(())
            .map_err(|_| "admitted child destroyed with parent")?;
        finished.await?;
        drained.await;
        listener.close().await?;
        Ok(())
    })
}
