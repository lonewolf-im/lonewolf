// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::future::{Future, pending};
use std::net::Ipv4Addr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::pin;

use base64::Engine as _;
use compio::net::TcpListener;
use compio::runtime::Runtime;
use futures_rustls::TlsAcceptor;
use futures_util::io::{AsyncReadExt, AsyncWriteExt};
use futures_util::poll;
use lonewolf_admin::{S2sConnections, S2sDirection, S2sTlsMode};
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};
use prometheus_client::registry::Registry;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use super::*;
use crate::config::{Config, S2sRouteEndpoint};
use crate::retention_fixtures;
use crate::retention_fixtures::{charged_len, serialized_len};
use crate::router::{Router, RouterError, local::LocalRouter};
use crate::s2s::stream::response_header_xml;
use crate::test_allocator::ReservedBytes;
use crate::xml_stream::retained_charge;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Manager = RemoteRouter<GlobalChunkAllocator>;
const TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(compio::time::timeout(TIMEOUT, test))?
}

pub(super) fn manager(limits: S2sLimits) -> TestResult<Manager> {
    manager_with_allocator(limits, GlobalChunkAllocator)
}

pub(super) fn manager_with_allocator<A: ChunkAllocator + Clone>(
    limits: S2sLimits,
    allocator: A,
) -> TestResult<RemoteRouter<A>> {
    let config = Config::default();
    let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
    let trust = PeerTrust::load(&config.s2s.tls, hosts.crypto_provider())?;
    Ok(RemoteRouter::new(
        hosts,
        PeerVerification {
            trust,
            revocation: PeerRevocation::disabled(),
        },
        Arc::new(Resolver::new(&config.s2s)?),
        &limits,
        allocator,
        S2sMetrics::new(0),
        Arc::default(),
        None,
    ))
}

pub(super) async fn stanza(xml: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    stanza_in(xml, GlobalChunkAllocator).await
}

pub(super) async fn stanza_in<A: ChunkAllocator + Clone>(
    xml: &str,
    allocator: A,
) -> TestResult<RoutedStanza<A>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' version='1.0'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(65536).ok_or("invalid size")?,
            arena: ArenaConfig::default(),
        },
        allocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(parsed)) => Ok(RoutedStanza::from_parsed(parsed)),
        _ => Err("expected stanza".into()),
    }
}

pub(super) async fn message() -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    stanza("<message from='alice@localhost/desk' to='bob@remote.test/phone'><body>payload</body></message>").await
}

fn failure(
    started_at: Instant,
    delay: Duration,
    failures: u32,
    condition: RemoteFailure,
) -> Entry<GlobalChunkAllocator> {
    Entry::Backoff {
        started_at,
        delay,
        condition,
        failures,
    }
}

fn pair(remote: &str) -> Pair {
    ("localhost".into(), remote.into())
}

pub(super) fn render(metrics: &Arc<S2sMetrics>) -> TestResult<String> {
    let mut registry = Registry::default();
    metrics.register(&mut registry);
    let mut output = String::new();
    prometheus_client::encoding::text::encode(&mut output, &registry)?;
    Ok(output)
}

#[test]
fn queued_sparse_stanzas_are_copied_and_charge_the_larger_of_written_length_and_retained_charge()
-> TestResult {
    run(async {
        for sparse in [
            retention_fixtures::redundant_declarations(GlobalChunkAllocator).await?,
            retention_fixtures::removed_delay(GlobalChunkAllocator).await?,
        ] {
            let written =
                serialized_len(&sparse, StanzaNamespace::Server, usize::MAX).ok_or("length")?;
            assert!(sparse.reserved_bytes() > 16 * written);
            let manager = manager(S2sLimits::default())?;
            let task = manager
                .admit("localhost", "remote.test", sparse.clone())
                .map_err(|error| format!("{error:?}"))?
                .ok_or("launch")?;
            let charged = task.queue.counters.bytes.load(Ordering::Relaxed);
            let queued = task.queue.receiver.recv().await?.into_stanza();
            assert!(queued.reserved_bytes() <= sparse.reserved_bytes() / 4);
            assert_eq!(charged, written.max(retained_charge(&queued)));
            let (mut before, mut after) = (String::new(), String::new());
            sparse.resolve()?.write_xml(&mut before)?;
            queued.resolve()?.write_xml(&mut after)?;
            assert_eq!(after, before);
        }
        Ok(())
    })
}

#[test]
fn tight_stanzas_are_queued_without_copying() -> TestResult {
    run(async {
        let allocator = Arc::new(ReservedBytes::default());
        let manager = manager_with_allocator(S2sLimits::default(), allocator.clone())?;
        let tight = stanza_in(
            "<message from='alice@localhost/desk' to='bob@remote.test/phone'><body>payload</body></message>",
            allocator.clone(),
        )
        .await?;
        let before = allocator.allocations();
        let task = manager
            .admit("localhost", "remote.test", tight.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert_eq!(allocator.allocations(), before);
        let queued = task.queue.receiver.recv().await?.into_stanza();
        assert_eq!(queued.reserved_bytes(), tight.reserved_bytes());
        Ok(())
    })
}

#[test]
fn dense_stanzas_are_not_copied_and_an_empty_queue_takes_a_stanza_that_fits() -> TestResult {
    run(async {
        let allocator = Arc::new(ReservedBytes::default());
        let dense = retention_fixtures::dense_elements(allocator.clone()).await?;
        let written =
            serialized_len(&dense, StanzaNamespace::Server, usize::MAX).ok_or("length")?;
        assert!(dense.reserved_bytes() > 8 * written);
        let manager = manager_with_allocator(S2sLimits::default(), allocator.clone())?;
        let before = allocator.allocations();
        let task = manager
            .admit("localhost", "remote.test", dense.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert_eq!(allocator.allocations(), before);
        assert!(task.queue.counters.bytes.load(Ordering::Relaxed) > written);
        let limits = S2sLimits {
            max_queued_bytes_per_link: NonZeroUsize::new(written).ok_or("bytes")?,
            ..Default::default()
        };
        let manager = manager_with_allocator(limits, allocator)?;
        let task = manager
            .admit("localhost", "remote.test", dense.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), written);
        assert!(matches!(
            manager.admit("localhost", "remote.test", dense),
            Err(RemoteError::Busy)
        ));
        Ok(())
    })
}

#[test]
fn admission_charges_the_server_form_the_link_writes_for_rescoped_stanzas() -> TestResult {
    run(async {
        let text = "t".repeat(40_000);
        let foreign = "<q:z xmlns:q='urn:q'><body xmlns='jabber:server'/></q:z>".repeat(50);
        let xml = format!(
            "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server'><message from='alice@remote.test/desk' to='bob@localhost' type='chat' id='m'><body>{text}</body>{foreign}</message>"
        );
        let mut parser = XmppParser::new(
            xml.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("size")?,
                arena: ArenaConfig::default(),
            },
            GlobalChunkAllocator,
        );
        assert!(matches!(
            parser.next_event().await?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
            return Err("expected stanza".into());
        };
        let (stanza, mut arena) = parsed.into_parts();
        let stanza = stanza.rescope_derive_in(StanzaNamespace::Client, &mut arena)?;
        let routed = RoutedStanza::from_parts(stanza, arena);
        let mut written = Vec::new();
        routed
            .resolve()?
            .write_xml_async_as(StanzaNamespace::Server, &mut written)
            .await?;
        let client =
            serialized_len(&routed, StanzaNamespace::Client, usize::MAX).ok_or("client")?;
        assert_ne!(client, written.len());
        let manager = manager(S2sLimits::default())?;
        let task = manager
            .admit("localhost", "remote.test", routed)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert_eq!(
            task.queue.counters.bytes.load(Ordering::Relaxed),
            written.len()
        );
        Ok(())
    })
}

async fn peer_stanza(own_declarations: usize) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let declarations: String = (0..own_declarations)
        .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
        .collect();
    peer_xml(&format!(
        "<message from='alice@remote.test/desk' to='bob@localhost' type='chat' id='m'{declarations}><body>hi</body></message>"
    ))
    .await
}

async fn peer_xml(xml: &str) -> TestResult<RoutedStanza<GlobalChunkAllocator>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("size")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
        return Err("expected stanza".into());
    };
    let (stanza, mut arena) = parsed.into_parts();
    let stanza = stanza.rescope_derive_in(StanzaNamespace::Client, &mut arena)?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn relaying_a_stanza_that_the_next_hop_would_reject_for_its_declarations_is_refused() -> TestResult
{
    run(async {
        let manager = manager(S2sLimits::default())?;
        let refused = peer_stanza(61).await?;
        assert!(matches!(
            manager.admit("localhost", "remote.test", refused),
            Err(RemoteError::TooManyNamespaces)
        ));
        assert!(manager.inner.state.lock().entries.is_empty());
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_admission_rejections_total{reason=\"namespace_limit\"} 1")
        );
        let accepted = peer_stanza(60).await?;
        assert!(
            manager
                .admit("localhost", "remote.test", accepted)
                .map_err(|error| format!("{error:?}"))?
                .is_some()
        );
        Ok(())
    })
}

#[test]
fn an_iq_answer_refused_for_its_declarations_starts_a_link_that_carries_the_refusal() -> TestResult
{
    run(async {
        let manager = manager(S2sLimits::default())?;
        let declarations: String = (0..61)
            .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
            .collect();
        let answer = peer_xml(&format!(
            "<iq type='result' from='bob@localhost/phone' to='alice@remote.test/desk' id='answer'{declarations}><query xmlns='urn:q'/></iq>"
        ))
        .await?;
        let (task, result) = manager.admit_or_refuse("localhost", "remote.test", answer);
        assert!(matches!(result, Err(RemoteError::TooManyNamespaces)));
        let task = task.ok_or("launch")?;
        assert_eq!(task.queue.counters.count.load(Ordering::Relaxed), 1);
        assert_eq!(manager.inner.state.lock().entries.len(), 1);
        let refusal = task.queue.receiver.recv().await?.into_stanza();
        assert!(task.queue.receiver.try_recv().is_err());
        let view = refusal.resolve()?;
        assert!(view.stanza_type().is_error());
        assert_eq!(view.id()?, Some("answer"));
        assert_eq!(view.from()?.ok_or("from")?.as_str(), "bob@localhost/phone");
        assert_eq!(view.to()?.ok_or("to")?.as_str(), "alice@remote.test/desk");
        assert!(view.child("query", "urn:q")?.is_none());
        let error = view.child("error", "jabber:client")?.ok_or("error")?;
        assert_eq!(error.attribute("type", "")?, Some("cancel"));
        assert!(
            error
                .child("resource-constraint", "urn:ietf:params:xml:ns:xmpp-stanzas")?
                .is_some()
        );
        Ok(())
    })
}

#[test]
fn count_and_byte_refusals_release_only_their_own_reservations() -> TestResult {
    run(async {
        let mut limits = S2sLimits {
            max_queued_stanzas_per_link: NonZeroUsize::MIN,
            ..Default::default()
        };
        let manager = manager(limits.clone())?;
        let message = message().await?;
        let bytes = charged_len(&message, StanzaNamespace::Server, usize::MAX).ok_or("size")?;
        let task = manager
            .admit("localhost", "remote.test", message.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert!(matches!(
            manager.admit("localhost", "remote.test", message.clone()),
            Err(RemoteError::Busy)
        ));
        assert_eq!(task.queue.counters.count.load(Ordering::Relaxed), 1);
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), bytes);
        drop(task.queue.receiver.recv().await?.into_stanza());
        assert_eq!(task.queue.counters.count.load(Ordering::Relaxed), 0);
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), 0);
        assert!(
            manager
                .admit("localhost", "remote.test", message.clone())
                .map_err(|error| format!("{error:?}"))?
                .is_none()
        );
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_admission_rejections_total{reason=\"queue_full\"} 1")
        );
        drop(task.queue.receiver);
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), 0);
        assert!(matches!(
            manager.admit("localhost", "remote.test", message.clone()),
            Err(RemoteError::Busy)
        ));
        assert_eq!(task.queue.counters.count.load(Ordering::Relaxed), 0);
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), 0);
        drop(task.guard);
        manager.join(Instant::now() + TIMEOUT).await?;
        limits.max_queued_stanzas_per_link = NonZeroUsize::new(2).ok_or("count")?;
        limits.max_queued_bytes_per_link = NonZeroUsize::new(bytes).ok_or("bytes")?;
        let manager = self::manager(limits)?;
        let task = manager
            .admit("localhost", "remote.test", message.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        assert!(matches!(
            manager.admit("localhost", "remote.test", message.clone()),
            Err(RemoteError::Busy)
        ));
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), bytes);
        task.queue
            .counters
            .bytes
            .store(usize::MAX, Ordering::Relaxed);
        assert!(matches!(
            manager.admit("localhost", "remote.test", message),
            Err(RemoteError::Busy)
        ));
        task.queue.counters.bytes.store(bytes, Ordering::Relaxed);
        drop(task.queue.receiver);
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), 0);
        drop(task.guard);
        manager.join(Instant::now() + TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn retained_pairs_enforce_cached_precedence_and_expired_only_eviction() -> TestResult {
    run(async {
        let limits = S2sLimits {
            max_outbound_links: NonZeroUsize::new(3).ok_or("capacity")?,
            ..Default::default()
        };
        let manager = manager(limits)?;
        let now = Instant::now();
        let earlier = now.checked_sub(Duration::from_secs(10)).ok_or("clock")?;
        let live = manager
            .admit("localhost", "live.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        {
            let mut state = manager.inner.state.lock();
            state.entries.insert(
                pair("a.test"),
                failure(earlier, Duration::from_secs(5), 4, RemoteFailure::NotFound),
            );
            state.entries.insert(
                pair("b.test"),
                failure(earlier, Duration::from_secs(5), 7, RemoteFailure::Timeout),
            );
            assert_eq!(state.retry_count("localhost", "a.test", now, 3), Ok(4));
            assert_eq!(state.entries.len(), 3);
            assert_eq!(state.retry_count("localhost", "new.test", now, 3), Ok(0));
            assert!(!state.entries.contains_key(&pair("a.test")));
            assert!(state.entries.contains_key(&pair("b.test")));
            state.entries.insert(
                pair("new.test"),
                failure(now, TIMEOUT, 1, RemoteFailure::Timeout),
            );
            assert_eq!(
                state.retry_count("localhost", "new.test", now, 3),
                Err(RemoteError::Backoff(RemoteFailure::Timeout))
            );
            assert_eq!(state.retry_count("localhost", "next.test", now, 3), Ok(0));
            state.entries.insert(
                pair("next.test"),
                failure(now, TIMEOUT, 1, RemoteFailure::NotFound),
            );
            assert_eq!(
                state.retry_count("localhost", "blocked.test", now, 3),
                Err(RemoteError::Busy)
            );
        }
        assert!(matches!(
            manager.admit("localhost", "blocked.test", message().await?),
            Err(RemoteError::Busy)
        ));
        assert!(matches!(
            manager.admit("localhost", "new.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::Timeout))
        ));
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_admission_rejections_total{reason=\"link_limit\"} 1")
        );
        assert!(
            manager
                .admit("localhost", "live.test", message().await?)
                .map_err(|error| format!("{error:?}"))?
                .is_none()
        );
        drop(live.queue.receiver);
        drop(live.guard);
        manager.join(Instant::now() + TIMEOUT).await?;
        assert!(
            manager
                .inner
                .state
                .lock()
                .entries
                .values()
                .all(|entry| matches!(entry, Entry::Link(_)))
        );
        Ok(())
    })
}

#[test]
fn failure_retention_identity_and_expired_retry_use_one_slot() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let first = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        let now = Instant::now();
        let FailureDisposition::Bounce(first_queue) =
            manager
                .inner
                .failed(first.queue, u32::MAX, RemoteFailure::Timeout, now, 1000)
        else {
            return Err("first failure did not retain backoff".into());
        };
        assert!(matches!(
            manager.admit("localhost", "remote.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::Timeout))
        ));
        {
            let mut state = manager.inner.state.lock();
            if let Some(Entry::Backoff { delay, .. }) = state.entries.get_mut(&first_queue.pair) {
                *delay = Duration::ZERO;
            }
        }
        let second = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("retry")?;
        assert_eq!(second.failures, u32::MAX);
        assert_eq!(manager.inner.state.lock().entries.len(), 1);
        manager
            .inner
            .remove(&first_queue.pair, &first_queue.counters);
        let FailureDisposition::Shutdown(first_queue) =
            manager
                .inner
                .failed(first_queue, 0, RemoteFailure::NotFound, now, 1000)
        else {
            return Err("stale failure did not preserve the replacement".into());
        };
        assert!(
            manager
                .inner
                .state
                .lock()
                .owns(&second.queue.pair, &second.queue.counters)
        );
        let FailureDisposition::Bounce(second_queue) =
            manager
                .inner
                .failed(second.queue, 0, RemoteFailure::NotFound, now, 1000)
        else {
            return Err("replacement failure did not retain backoff".into());
        };
        assert!(matches!(
            manager.inner.state.lock().entries.get(&second_queue.pair),
            Some(Entry::Backoff { failures: 1, .. })
        ));
        let stopped = manager
            .admit(
                "localhost",
                "stopped.test",
                stanza("<message from='alice@localhost/desk' to='bob@stopped.test'/>").await?,
            )
            .map_err(|error| format!("{error:?}"))?
            .ok_or("stopped launch")?;
        manager.stop();
        let FailureDisposition::Shutdown(mut stopped_queue) =
            manager
                .inner
                .failed(stopped.queue, 0, RemoteFailure::Timeout, now, 1000)
        else {
            return Err("stopped failure did not retain the queue for shutdown".into());
        };
        assert!(manager.inner.state.lock().entries.is_empty());
        stopped_queue.receiver.close();
        link::shutdown_queue(
            &manager.inner,
            &stopped_queue.receiver,
            &stopped_queue.pair,
            &mut stopped_queue.current,
        );
        manager
            .inner
            .remove(&stopped_queue.pair, &stopped_queue.counters);
        assert_eq!(stopped_queue.counters.count.load(Ordering::Relaxed), 0);
        assert_eq!(stopped_queue.counters.bytes.load(Ordering::Relaxed), 0);
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_dropped_stanzas_total{reason=\"shutdown\"} 1")
        );
        drop((first_queue, second_queue, stopped_queue));
        drop((first.guard, second.guard, stopped.guard));
        manager.join(Instant::now() + TIMEOUT).await?;
        assert!(manager.inner.state.lock().entries.is_empty());
        assert!(manager.register().is_none());
        assert!(matches!(
            manager.admit("localhost", "remote.test", message().await?),
            Err(RemoteError::Stopped)
        ));
        Ok(())
    })
}

#[test]
fn jitter_is_capped_with_extreme_counts_and_elapsed_expiry() -> TestResult {
    let mut limits = S2sLimits::default();
    assert_eq!(backoff_delay(&limits, 1, 800), Duration::from_secs(24));
    assert_eq!(backoff_delay(&limits, 1, 1200), Duration::from_secs(36));
    assert_eq!(backoff_delay(&limits, 2, 1000), Duration::from_secs(60));
    assert_eq!(
        backoff_delay(&limits, u32::MAX, 1200),
        Duration::from_secs(900)
    );
    assert_eq!(
        backoff_delay(&limits, u32::MAX, 800),
        Duration::from_secs(720)
    );
    limits.failure_backoff_max_secs = NonZeroU64::new(u64::MAX).ok_or("max")?;
    limits.failure_backoff_initial_secs = limits.failure_backoff_max_secs;
    let delay = backoff_delay(&limits, u32::MAX, 1200);
    assert_eq!(delay, Duration::from_secs(u64::MAX));
    let now = Instant::now();
    assert!(now.checked_add(delay).is_none());
    let manager = manager(limits)?;
    let mut state = manager.inner.state.lock();
    state.entries.insert(
        pair("remote.test"),
        failure(now, delay, u32::MAX, RemoteFailure::Timeout),
    );
    assert_eq!(
        state.retry_count("localhost", "remote.test", now, 1),
        Err(RemoteError::Backoff(RemoteFailure::Timeout))
    );
    Ok(())
}

#[test]
fn joins_keep_the_group_through_cancellation_mutex_wait_and_drain_deadlines() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let guard = manager.register().ok_or("guard")?;
        {
            let mut joining = pin!(manager.join(Instant::now() + TIMEOUT));
            assert!(poll!(joining.as_mut()).is_pending());
            assert!(manager.register().is_none());
            assert!(
                matches!(manager.join(Instant::now()).await, Err(error) if error.kind() == io::ErrorKind::TimedOut)
            );
        }
        assert!(
            matches!(manager.join(Instant::now()).await, Err(error) if error.kind() == io::ErrorKind::TimedOut)
        );
        drop(guard);
        manager.join(Instant::now() + TIMEOUT).await?;
        manager.join(Instant::now() + TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn stop_interrupts_counted_component_work_and_prevents_late_registration() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let guard = manager.register().ok_or("guard")?;
        let stopped = manager.inner.stopped.clone();
        let (completed, completion) = oneshot::channel();
        compio::runtime::spawn(guard.run(async move {
            assert!(stopping(stopped, pending::<()>()).await.is_none());
            let _ = completed.send(());
        }))
        .detach();
        manager.stop();
        completion.await?;
        manager.join(Instant::now() + TIMEOUT).await?;
        assert!(manager.register().is_none());
        Ok(())
    })
}

#[test]
fn registered_catalog_observes_persistent_queue_link_and_failure_state() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let clone = manager.clone();
        let task = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        drop(manager);
        assert!(
            render(&clone.inner.metrics)?.contains("s2s_outbound_links{state=\"connecting\"} 1")
        );
        assert!(render(&clone.inner.metrics)?.contains("s2s_outbound_queued_stanzas 1"));
        let mut failures = 9;
        ready(&task.queue.counters, &mut failures);
        assert_eq!(failures, 0);
        assert!(render(&clone.inner.metrics)?.contains("s2s_outbound_links{state=\"ready\"} 1"));
        let FailureDisposition::Bounce(queue) =
            clone
                .inner
                .failed(task.queue, 0, RemoteFailure::Timeout, Instant::now(), 1000)
        else {
            return Err("catalog failure did not retain backoff".into());
        };
        assert!(render(&clone.inner.metrics)?.contains("s2s_outbound_links{state=\"backoff\"} 1"));
        clone.stop();
        drop(queue);
        drop(task.guard);
        clone.join(Instant::now() + TIMEOUT).await?;
        assert!(render(&clone.inner.metrics)?.contains("s2s_outbound_links{state=\"backoff\"} 0"));
        Ok(())
    })
}

#[test]
fn disabled_and_generated_localhost_refuse_remote_admission() -> TestResult {
    run(async {
        let remote = manager(S2sLimits::default())?;
        let router = Router::new(
            remote.inner.hosts.clone(),
            LocalRouter::new(GlobalChunkAllocator),
        );
        assert!(!router.handle().federation_enabled());
        assert_eq!(
            router.handle().route_remote(message().await?),
            Err(RouterError::RemoteUnsupported)
        );
        let router = router.with_remote(remote.clone());
        assert!(router.handle().federation_enabled());
        assert!(!router.handle().federates_domain("localhost"));
        assert_eq!(
            router.handle().route_remote(message().await?),
            Err(RouterError::RemoteUnsupported)
        );
        remote.join(Instant::now() + TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn bounce_delivery_uses_local_mailboxes_and_the_shared_catalog() -> TestResult {
    run(async {
        let remote = manager(S2sLimits::default())?;
        let router = Router::new(
            remote.inner.hosts.clone(),
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_remote(remote.clone());
        let handle = router.handle();
        let source = message().await?;
        let owner = lonewolf_storage::account::AccountKey::try_from(
            source.resolve()?.from()?.ok_or("sender")?.bare(),
        )?;
        let registration = handle
            .register(&owner, Some("desk"), NonZeroUsize::MIN)
            .await?;
        for xml in [
            "<message from='alice@localhost/desk' to='bob@remote.test'><body>payload</body></message>",
            "<iq from='alice@localhost/desk' to='bob@remote.test' type='get' id='request'><query xmlns='urn:test'/></iq>",
            "<presence from='alice@localhost/desk' to='bob@remote.test' type='subscribe'/>",
        ] {
            bounce(
                &handle,
                &stanza(xml).await?,
                lonewolf_xmpp::stanza::StanzaErrorCondition::RemoteServerTimeout,
            )
            .await;
            let reply = registration.recv().await.ok_or("missing bounce")?.stanza;
            assert!(reply.resolve()?.stanza_type().is_error());
            assert_eq!(
                reply.resolve()?.to()?.ok_or("to")?.resourcepart(),
                Some("desk")
            );
        }
        for xml in [
            "<presence from='alice@localhost/desk' to='bob@remote.test'/>",
            "<message from='alice@localhost/desk' to='bob@remote.test' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>",
        ] {
            bounce(
                &handle,
                &stanza(xml).await?,
                lonewolf_xmpp::stanza::StanzaErrorCondition::RemoteServerTimeout,
            )
            .await;
            assert!(registration.take_queued().is_empty());
        }
        let output = render(&remote.inner.metrics)?;
        assert!(output.contains("s2s_bounces_total{condition=\"remote_server_timeout\"} 3"));
        assert!(output.contains("s2s_dropped_stanzas_total{reason=\"not_bounceable\"} 2"));
        remote
            .bounce(
                &handle,
                source.clone(),
                lonewolf_xmpp::stanza::StanzaErrorCondition::ResourceConstraint,
            )
            .map_err(|error| format!("{error:?}"))?;
        let guard = remote.register().ok_or("bounce guard")?;
        remote.stop();
        assert!(remote.register().is_none());
        assert!(matches!(
            remote.bounce(
                &handle,
                source,
                lonewolf_xmpp::stanza::StanzaErrorCondition::ResourceConstraint
            ),
            Err(RemoteError::Stopped)
        ));
        drop(guard);
        remote.join(Instant::now() + TIMEOUT).await?;
        assert!(
            render(&remote.inner.metrics)?
                .contains("s2s_dropped_stanzas_total{reason=\"shutdown\"} 1")
        );
        assert!(
            render(&remote.inner.metrics)?
                .contains("s2s_bounces_total{condition=\"resource_constraint\"} 1")
        );
        assert!(
            registration
                .recv()
                .await
                .ok_or("detached bounce")?
                .stanza
                .resolve()?
                .stanza_type()
                .is_error()
        );
        drop(registration);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn jitter_rejects_biased_draws_and_uses_nominal_delay_on_source_failure() {
    assert_eq!(draw_jitter(|_| false), 1000);
    for (draw, expected) in [(0_u16, 800), (400, 1200)] {
        assert_eq!(
            draw_jitter(|bytes| {
                bytes.copy_from_slice(&draw.to_ne_bytes());
                true
            }),
            expected
        );
    }
    let mut draws = [u16::MAX, 400].into_iter();
    assert_eq!(
        draw_jitter(|bytes| {
            let Some(draw) = draws.next() else {
                return false;
            };
            bytes.copy_from_slice(&draw.to_ne_bytes());
            true
        }),
        1200
    );
    assert!(draws.next().is_none());
}

#[test]
fn eviction_uses_logical_expiry_instead_of_failure_start_time() -> TestResult {
    let manager = manager(S2sLimits::default())?;
    let now = Instant::now();
    let mut state = manager.inner.state.lock();
    state.entries.insert(
        pair("earlier-start.test"),
        failure(
            now.checked_sub(Duration::from_secs(20)).ok_or("clock")?,
            Duration::from_secs(19),
            3,
            RemoteFailure::Timeout,
        ),
    );
    state.entries.insert(
        pair("earlier-expiry.test"),
        failure(
            now.checked_sub(Duration::from_secs(10)).ok_or("clock")?,
            Duration::from_secs(5),
            7,
            RemoteFailure::NotFound,
        ),
    );
    assert_eq!(state.retry_count("localhost", "new.test", now, 2), Ok(0));
    assert!(!state.entries.contains_key(&pair("earlier-expiry.test")));
    assert!(state.entries.contains_key(&pair("earlier-start.test")));
    Ok(())
}

#[test]
fn spawned_link_tasks_keep_link_state_off_the_stack() -> TestResult {
    run(async {
        let remote = manager(S2sLimits::default())?;
        let router = Router::new(
            remote.inner.hosts.clone(),
            LocalRouter::new(GlobalChunkAllocator),
        )
        .with_remote(remote.clone());
        let (_sender, receiver) = async_channel::bounded(1);
        let task = link::task(
            remote.inner.work.start(),
            Arc::clone(&remote.inner),
            router.handle(),
            LinkQueue {
                pair: ("localhost".into(), "remote.test".into()),
                counters: Arc::new(QueueCounters::default()),
                receiver: QueueReceiver(receiver),
                current: None,
            },
            0,
        );
        let size = std::mem::size_of_val(&task);
        assert!(size <= 256, "spawned link task is {size} bytes");
        drop(task);
        remote.join(Instant::now() + TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}

async fn receive_on_outbound_peer(
    listener: &TcpListener,
    tls: &TlsAcceptor,
    connections: &ConnectionRegistry,
    stanza_id: &str,
) -> TestResult<u64> {
    let (tcp, _) = listener.accept().await?;
    let (reader, mut writer) = tls.accept(Box::pin(AsyncStream::new(tcp))).await?.split();
    let mut parser = XmppParser::new(
        BufReader::new(reader.compat()),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(65_536).ok_or("invalid stanza size")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    let header = response_header_xml("remote.test", Some("localhost"))
        .map_err(|error| format!("{error:?}"))?;
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    writer.write_all(header.as_bytes()).await?;
    writer
        .write_all(b"<stream:features><mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms></stream:features>")
        .await?;
    writer.flush().await?;
    let Some(StreamEvent::Element(auth)) = parser.next_event().await? else {
        return Err("missing SASL negotiation".into());
    };
    let auth = auth.value().resolve(auth.arena())?;
    assert_eq!(auth.name(), "auth");
    assert_eq!(auth.namespace(), "urn:ietf:params:xml:ns:xmpp-sasl");
    writer
        .write_all(b"<success xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>")
        .await?;
    writer.flush().await?;
    let mut parser = parser.restart()?;
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    writer.write_all(header.as_bytes()).await?;
    writer.write_all(b"<stream:features/>").await?;
    writer.flush().await?;
    let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
        return Err("missing routed stanza".into());
    };
    assert_eq!(
        RoutedStanza::from_parsed(parsed).resolve()?.id()?,
        Some(stanza_id)
    );

    let entries = connections.connections(None, None, NonZeroUsize::MIN.saturating_add(1));
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].direction, S2sDirection::Outbound);
    assert_eq!(entries[0].tls_mode, S2sTlsMode::Direct);
    assert_eq!(entries[0].remote_address, Some(listener.local_addr()?));
    assert!(entries[0].bytes_received > 0 && entries[0].bytes_sent > 0);
    let connection_id = entries[0].connection_id;

    writer.write_all(b"</stream:stream>").await?;
    writer.flush().await?;
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamEnd)
    ));
    writer.close().await?;
    Ok(connection_id)
}

#[test]
fn connected_link_is_listed_until_the_stream_closes() -> TestResult {
    run(async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let directory = tempfile::tempdir()?;
        let mut config = Config::default();
        config.s2s.routes.insert(
            "remote.test".into(),
            vec![S2sRouteEndpoint {
                address: listener.local_addr()?,
                tls_mode: TlsMode::Direct,
            }],
        );
        let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
        let mut parameters = rcgen::CertificateParams::new(vec!["remote.test".into()])?;
        parameters.key_usages = vec![rcgen::KeyUsagePurpose::DigitalSignature];
        parameters.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ServerAuth];
        let (cert, key) = crate::hosts::test_support::material(parameters)?;
        let anchors = directory.path().join("anchors.pem");
        let encoded = base64::engine::general_purpose::STANDARD.encode(cert.as_ref());
        std::fs::write(
            &anchors,
            format!("-----BEGIN CERTIFICATE-----\n{encoded}\n-----END CERTIFICATE-----\n"),
        )?;
        config.s2s.tls.trust_anchors_path = Some(anchors);
        let trust = PeerTrust::load(&config.s2s.tls, hosts.crypto_provider())?;
        let tls = TlsAcceptor::from(Arc::new(
            rustls::ServerConfig::builder_with_provider(hosts.crypto_provider())
                .with_safe_default_protocol_versions()?
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)?,
        ));
        let connections = Arc::new(ConnectionRegistry::default());
        let remote = RemoteRouter::new(
            hosts.clone(),
            PeerVerification {
                trust,
                revocation: PeerRevocation::disabled(),
            },
            Arc::new(Resolver::new(&config.s2s)?),
            &config.limits.s2s,
            GlobalChunkAllocator,
            S2sMetrics::new(0),
            Arc::clone(&connections),
            None,
        );
        let router =
            Router::new(hosts, LocalRouter::new(GlobalChunkAllocator)).with_remote(remote.clone());
        let mut previous_id = None;
        for stanza_id in ["first", "second"] {
            let outbound = stanza(&format!(
                "<message from='alice@localhost/desk' to='bob@remote.test/phone' id='{stanza_id}'/>"
            ))
            .await?;
            remote
                .route(&router.handle(), "localhost", "remote.test", outbound)
                .map_err(|error| format!("{error:?}"))?;
            let id = receive_on_outbound_peer(&listener, &tls, &connections, stanza_id).await?;
            if let Some(previous) = previous_id {
                assert!(id > previous);
            }
            previous_id = Some(id);
            remote.inner.group.lock().await.drain().await;
            assert!(
                connections
                    .connections(None, None, NonZeroUsize::MIN)
                    .is_empty()
            );
        }
        remote.join(Instant::now() + TIMEOUT).await?;
        router.shutdown().await?;
        Ok(())
    })
}
