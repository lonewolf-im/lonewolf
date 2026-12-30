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
use crate::retention_fixtures::{
    self, NOTIFICATION, REMOTE_CHAT, charged_len, declarations, rescoped, serialized_len,
};
use crate::router::{Router, RouterError, local::LocalRouter};
use crate::s2s::stream::response_header_xml;
use crate::xml_stream::retained_charge;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type Manager = RemoteRouter<GlobalChunkAllocator>;
const TIMEOUT: Duration = Duration::from_secs(5);

fn table(capacity: usize) -> TableLimits {
    TableLimits {
        capacity,
        connect_timeout: Duration::from_secs(10),
    }
}

pub(super) fn run(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(TIMEOUT, test))?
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
fn queued_stanzas_are_compacted_and_charged_at_most_the_link_limit() -> TestResult {
    run(async {
        let sparse = retention_fixtures::redundant(REMOTE_CHAT, GlobalChunkAllocator).await?;
        let dense = retention_fixtures::dense(REMOTE_CHAT, GlobalChunkAllocator).await?;
        let limit = serialized_len(&dense, StanzaNamespace::Server, usize::MAX).ok_or("length")?;
        let manager = manager(S2sLimits {
            max_queued_bytes_per_link: NonZeroUsize::new(limit).ok_or("bytes")?,
            ..Default::default()
        })?;
        let task = manager
            .admit("localhost", "remote.test", sparse.clone())
            .map_err(|error| format!("{error:?}"))?
            .ok_or("launch")?;
        let charged = task.queue.counters.bytes.load(Ordering::Relaxed);
        let queued = task.queue.receiver.recv().await?.into_stanza();
        assert!(queued.reserved_bytes() <= sparse.reserved_bytes() / 4);
        let written =
            serialized_len(&sparse, StanzaNamespace::Server, usize::MAX).ok_or("length")?;
        assert_eq!(charged, written.max(retained_charge(&queued)));
        drop(queued);
        manager
            .admit("localhost", "remote.test", dense.clone())
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(task.queue.counters.bytes.load(Ordering::Relaxed), limit);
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
        let routed = rescoped(
            StanzaNamespace::Server,
            &format!("<message from='alice@remote.test/desk' to='bob@localhost' type='chat' id='m'><body>{text}</body>{foreign}</message>"),
        )
        .await?;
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
    rescoped(
        StanzaNamespace::Server,
        &format!(
            "<message from='alice@remote.test/desk' to='bob@localhost' type='chat' id='m'{}><body>hi</body></message>",
            declarations(own_declarations)
        ),
    )
    .await
}

#[test]
fn relaying_a_stanza_that_the_next_hop_would_reject_for_its_declarations_is_refused() -> TestResult
{
    run(async {
        let manager = manager(S2sLimits::default())?;
        let refused = peer_stanza(62).await?;
        assert!(matches!(
            manager.admit("localhost", "remote.test", refused),
            Err(RemoteError::TooManyNamespaces)
        ));
        assert!(manager.inner.state.lock().entries.is_empty());
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_admission_rejections_total{reason=\"namespace_limit\"} 1")
        );
        let accepted = peer_stanza(61).await?;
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
        let answer = rescoped(
            StanzaNamespace::Server,
            &format!(
                "<iq type='result' from='bob@localhost/phone' to='alice@remote.test/desk' id='answer'{}><query xmlns='urn:q'/></iq>",
                declarations(61)
            ),
        )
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
fn notifications_leave_half_of_the_stanzas_of_a_link_to_others() -> TestResult {
    run(async {
        let manager = manager(S2sLimits {
            max_queued_stanzas_per_link: NonZeroUsize::new(9).ok_or("count")?,
            ..Default::default()
        })?;
        let [notification, message] = [stanza(NOTIFICATION).await?, message().await?];
        let admit =
            |stanza: &RoutedStanza<_>| manager.admit("localhost", "remote.test", stanza.clone());
        let task = admit(&notification).map_err(|_| "empty")?.ok_or("launch")?;
        for _ in 1..4 {
            admit(&notification).map_err(|_| "first half")?;
        }
        assert!(matches!(admit(&notification), Err(RemoteError::Busy)));
        for _ in 4..9 {
            admit(&message).map_err(|_| "second half")?;
        }
        assert!(matches!(admit(&message), Err(RemoteError::Busy)));
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_admission_rejections_total{reason=\"queue_full\"} 2")
        );
        for _ in 0..5 {
            drop(task.queue.receiver.recv().await?);
        }
        assert!(matches!(admit(&notification), Err(RemoteError::Busy)));
        drop(task.queue.receiver.recv().await?);
        admit(&notification).map_err(|_| "drained")?;
        Ok(())
    })
}

#[test]
fn notifications_leave_half_of_the_bytes_of_a_link_to_others() -> TestResult {
    run(async {
        let [notification, message] = [stanza(NOTIFICATION).await?, message().await?];
        let bytes = |stanza| charged_len(stanza, StanzaNamespace::Server, usize::MAX).ok_or("size");
        let [large, small] = [bytes(&notification)?, bytes(&message)?];
        for (limit, taken) in [(4 * large, 2), (4 * large - 1, 1)] {
            let manager = manager(S2sLimits {
                max_queued_bytes_per_link: NonZeroUsize::new(limit).ok_or("bytes")?,
                ..Default::default()
            })?;
            let admit = |stanza: &RoutedStanza<_>| {
                manager.admit("localhost", "remote.test", stanza.clone())
            };
            let task = admit(&notification).map_err(|_| "empty")?.ok_or("launch")?;
            for _ in 1..taken {
                admit(&notification).map_err(|_| "first half")?;
            }
            assert!(matches!(admit(&notification), Err(RemoteError::Busy)));
            let used = &task.queue.counters.bytes;
            assert_eq!(used.load(Ordering::Relaxed), taken * large);
            for _ in 0..(limit - taken * large) / small {
                admit(&message).map_err(|_| "second half")?;
            }
            assert!(matches!(admit(&message), Err(RemoteError::Busy)));
            while let Ok(queued) = task.queue.receiver.try_recv() {
                drop(queued);
            }
            admit(&notification).map_err(|_| "drained")?;
        }
        Ok(())
    })
}

#[test]
fn an_empty_link_queue_takes_a_notification_that_fills_it() -> TestResult {
    run(async {
        let notification = stanza(NOTIFICATION).await?;
        let bytes =
            charged_len(&notification, StanzaNamespace::Server, usize::MAX).ok_or("size")?;
        let manager = manager(S2sLimits {
            max_queued_stanzas_per_link: NonZeroUsize::MIN,
            max_queued_bytes_per_link: NonZeroUsize::new(bytes).ok_or("bytes")?,
            ..Default::default()
        })?;
        let admit = || manager.admit("localhost", "remote.test", notification.clone());
        let task = admit().map_err(|_| "empty")?.ok_or("launch")?;
        assert!(matches!(admit(), Err(RemoteError::Busy)));
        drop(task.queue.receiver.recv().await?);
        admit().map_err(|_| "drained")?;
        Ok(())
    })
}

#[test]
fn only_a_notification_from_an_account_leaves_room_to_others() -> TestResult {
    const EVENT: &str = "<event xmlns='http://jabber.org/protocol/pubsub#event'/>";
    run(async {
        for (from, kind, payload, fills) in [
            ("alice@localhost", "headline", EVENT, false),
            ("alice@localhost/desk", "headline", EVENT, true),
            ("localhost", "headline", EVENT, true),
            ("alice@localhost", "normal", EVENT, true),
            ("alice@localhost", "headline", "<body>news</body>", true),
        ] {
            let manager = manager(S2sLimits {
                max_queued_stanzas_per_link: NonZeroUsize::new(2).ok_or("count")?,
                ..Default::default()
            })?;
            let stanza = stanza(&format!(
                "<message from='{from}' to='bob@remote.test/phone' type='{kind}'>{payload}</message>"
            ))
            .await?;
            let admit = || manager.admit("localhost", "remote.test", stanza.clone());
            let _task = admit().map_err(|_| "empty")?.ok_or("launch")?;
            assert_eq!(admit().is_ok(), fills, "{from} {kind} {payload}");
        }
        Ok(())
    })
}

#[test]
fn retained_pairs_keep_their_slot_and_evict_failures_by_expiry_before_attempts() -> TestResult {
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
            assert_eq!(
                state.retry_count("localhost", "a.test", now, table(3)),
                Ok((4, None))
            );
            assert_eq!(state.entries.len(), 3);
            assert_eq!(
                state.retry_count("localhost", "new.test", now, table(3)),
                Ok((0, Some(LinkEviction::CachedFailure)))
            );
            assert!(!state.entries.contains_key(&pair("a.test")));
            assert!(state.entries.contains_key(&pair("b.test")));
            state.entries.insert(
                pair("new.test"),
                failure(now, TIMEOUT, 1, RemoteFailure::Timeout),
            );
            assert_eq!(
                state.retry_count("localhost", "new.test", now, table(3)),
                Err(RemoteError::Backoff(RemoteFailure::Timeout))
            );
            assert_eq!(
                state.retry_count("localhost", "next.test", now, table(3)),
                Ok((0, Some(LinkEviction::CachedFailure)))
            );
            assert!(!state.entries.contains_key(&pair("b.test")));
            state.entries.insert(
                pair("next.test"),
                failure(now, TIMEOUT * 2, 1, RemoteFailure::NotFound),
            );
            assert_eq!(
                state.retry_count("localhost", "third.test", now, table(3)),
                Ok((0, Some(LinkEviction::CachedFailure)))
            );
            assert!(!state.entries.contains_key(&pair("new.test")));
            assert!(state.entries.contains_key(&pair("next.test")));
            assert!(state.entries.contains_key(&pair("live.test")));
        }
        assert!(matches!(
            manager.admit("localhost", "next.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::NotFound))
        ));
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
        let FailureDisposition::Bounce(first_queue) =
            manager
                .inner
                .failed(first_queue, 0, RemoteFailure::NotFound, now, 1000)
        else {
            return Err("stale failure did not bounce its queue".into());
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
        state.retry_count("localhost", "remote.test", now, table(1)),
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
fn join_after_the_deadline_reports_a_drain_with_no_work_as_finished() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let deadline = Instant::now();
        // An unbiased race reports a finished drain as late about half the time.
        for _ in 0..64 {
            manager.join(deadline).await?;
        }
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
    assert_eq!(
        state.retry_count("localhost", "new.test", now, table(2)),
        Ok((0, Some(LinkEviction::CachedFailure)))
    );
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
        let (_handle, queue) = new_link(
            ("localhost".into(), "remote.test".into()),
            1,
            Instant::now(),
        );
        let task = link::task(
            remote.inner.work.start(),
            Arc::clone(&remote.inner),
            router.handle(),
            queue,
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

#[test]
fn a_stop_drops_the_queue_of_a_connecting_link_at_once() -> TestResult {
    run(async {
        let _clock = crate::clock::FrozenClock::start();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let mut config = Config::default();
        config.s2s.routes.insert(
            "remote.test".into(),
            vec![S2sRouteEndpoint {
                address: listener.local_addr()?,
                tls_mode: TlsMode::Direct,
            }],
        );
        let hosts = Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?;
        let remote = RemoteRouter::new(
            hosts.clone(),
            PeerVerification {
                trust: PeerTrust::load(&config.s2s.tls, hosts.crypto_provider())?,
                revocation: PeerRevocation::disabled(),
            },
            Arc::new(Resolver::new(&config.s2s)?),
            &config.limits.s2s,
            GlobalChunkAllocator,
            S2sMetrics::new(0),
            Arc::default(),
            None,
        );
        let router =
            Router::new(hosts, LocalRouter::new(GlobalChunkAllocator)).with_remote(remote.clone());
        for _ in 0..2 {
            remote
                .route(
                    &router.handle(),
                    "localhost",
                    "remote.test",
                    message().await?,
                )
                .map_err(|error| format!("{error:?}"))?;
        }
        let _silent_peer = listener.accept().await?;
        remote.join(Instant::now() + TIMEOUT).await?;
        let metrics = render(&remote.inner.metrics)?;
        assert!(metrics.contains("s2s_dropped_stanzas_total{reason=\"shutdown\"} 2"));
        assert!(!metrics.contains("s2s_stanzas_sent_total{"));
        assert!(remote.inner.state.lock().entries.is_empty());
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_full_table_without_failures_ends_the_longest_attempt() -> TestResult {
    run(async {
        let clock = crate::clock::FrozenClock::start();
        let limits = S2sLimits {
            max_outbound_links: NonZeroUsize::new(2).ok_or("capacity")?,
            ..Default::default()
        };
        let manager = manager(limits)?;
        let older = manager
            .admit("localhost", "older.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("older launch")?;
        clock.advance(Duration::from_secs(1));
        let younger = manager
            .admit("localhost", "younger.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("younger launch")?;
        clock.advance(Duration::from_secs(1));
        let newest = manager
            .admit("localhost", "newest.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("newest launch")?;
        assert!(
            !manager
                .inner
                .state
                .lock()
                .entries
                .contains_key(&pair("older.test"))
        );
        assert_eq!(older.queue.counters.eviction(), Some(Eviction::Abort));
        assert_eq!(younger.queue.counters.eviction(), None);
        assert!(
            !manager
                .inner
                .established(&older.queue, Ipv4Addr::LOCALHOST.into())
        );
        let FailureDisposition::Bounce(older_queue) =
            manager
                .inner
                .failed(older.queue, 0, RemoteFailure::Timeout, clock.now(), 1000)
        else {
            return Err("an evicted attempt did not bounce its queue".into());
        };
        assert!(
            !manager
                .inner
                .state
                .lock()
                .entries
                .contains_key(&older_queue.pair)
        );
        drop((older_queue, younger.queue, newest.queue));
        drop((older.guard, younger.guard, newest.guard));
        manager.join(clock.now() + TIMEOUT).await?;
        Ok(())
    })
}

fn insert_link(
    state: &mut State<GlobalChunkAllocator>,
    remote: &str,
    phase: Phase,
    last_used: Instant,
) -> LinkQueue<GlobalChunkAllocator> {
    let (mut handle, queue) = new_link(pair(remote), 4, last_used);
    handle.phase = phase;
    state.entries.insert(pair(remote), Entry::Link(handle));
    queue
}

fn established(address: [u8; 4]) -> Phase {
    Phase::Established(IpAddr::from(address))
}

fn evict_victim(
    state: &mut State<GlobalChunkAllocator>,
    now: Instant,
    table: TableLimits,
) -> Option<String> {
    let victim = state.eviction_victim(now, table)?;
    state.entries.remove(&victim);
    Some(victim.1.into())
}

#[test]
fn a_full_table_gives_way_in_tier_order() -> TestResult {
    let manager = manager(S2sLimits::default())?;
    let mut state = manager.inner.state.lock();
    let limits = table(32);
    let now = Instant::now();
    let ago = |seconds| now.checked_sub(Duration::from_secs(seconds)).ok_or("clock");
    let mut queues = vec![
        insert_link(
            &mut state,
            "crowded-1.test",
            established([10, 0, 0, 1]),
            ago(3)?,
        ),
        insert_link(
            &mut state,
            "crowded-2.test",
            established([10, 0, 0, 1]),
            ago(2)?,
        ),
        insert_link(
            &mut state,
            "crowded-3.test",
            established([10, 0, 0, 1]),
            ago(1)?,
        ),
        insert_link(
            &mut state,
            "quiet.test",
            established([10, 0, 0, 2]),
            ago(100)?,
        ),
        insert_link(&mut state, "young.test", Phase::Dialing(ago(1)?), ago(1)?),
        insert_link(
            &mut state,
            "stalled.test",
            Phase::Dialing(ago(11)?),
            ago(11)?,
        ),
        insert_link(&mut state, "inbound.test", Phase::Inbound, ago(500)?),
    ];
    state.entries.insert(
        pair("failure.test"),
        failure(now, Duration::from_secs(5), 1, RemoteFailure::Timeout),
    );
    for expected in [
        "failure.test",
        "stalled.test",
        "crowded-1.test",
        "quiet.test",
        "crowded-2.test",
    ] {
        assert_eq!(
            evict_victim(&mut state, now, limits).as_deref(),
            Some(expected)
        );
    }
    queues.push(insert_link(
        &mut state,
        "second-young.test",
        Phase::Dialing(now),
        now,
    ));
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("young.test"),
        "established links stopped giving way once attempts filled their share"
    );
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("crowded-3.test")
    );
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("second-young.test")
    );
    assert_eq!(evict_victim(&mut state, now, limits), None);
    assert!(state.entries.contains_key(&pair("inbound.test")));
    drop(queues);
    Ok(())
}

#[test]
fn crowded_groups_give_way_by_size_then_queue_then_last_use() -> TestResult {
    let manager = manager(S2sLimits::default())?;
    let mut state = manager.inner.state.lock();
    let limits = table(16);
    let now = Instant::now();
    let ago = |seconds| now.checked_sub(Duration::from_secs(seconds)).ok_or("clock");
    let queues = [
        insert_link(&mut state, "a1.test", established([10, 0, 0, 1]), ago(50)?),
        insert_link(&mut state, "a2.test", established([10, 0, 0, 1]), ago(10)?),
        insert_link(&mut state, "a3.test", established([10, 0, 0, 1]), ago(20)?),
        insert_link(&mut state, "b1.test", established([10, 0, 0, 2]), ago(100)?),
        insert_link(&mut state, "b2.test", established([10, 0, 0, 2]), ago(200)?),
    ];
    queues[0].counters.count.store(1, Ordering::Relaxed);
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("a3.test")
    );
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("b2.test")
    );
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("a2.test")
    );
    assert_eq!(
        evict_victim(&mut state, now, limits).as_deref(),
        Some("b1.test"),
        "a link with queued stanzas gave way before an idle one"
    );
    drop(queues);
    Ok(())
}

#[test]
fn address_groups_follow_ipv4_mapped_nat64_and_ipv6_prefixes() {
    let group = |address: &str| address.parse().map(address_group);
    let ipv4 = group("192.0.2.1");
    assert_eq!(group("::ffff:192.0.2.1"), ipv4);
    assert_eq!(group("64:ff9b::c000:201"), ipv4);
    assert_ne!(group("192.0.2.2"), ipv4);
    assert_eq!(group("2001:db8:1:2:3:4:5:6"), group("2001:db8:1:2:ffff::1"));
    assert_ne!(group("2001:db8:1:2::1"), group("2001:db8:1:3::1"));
    assert_eq!(group("64:ff9b:1::c000:201"), group("64:ff9b:1::1"));
    assert_ne!(group("64:ff9b:1::c000:201"), ipv4);
}

#[test]
fn evicted_established_links_close_in_order_only_within_their_share() -> TestResult {
    let manager = manager(S2sLimits::default())?;
    let mut state = manager.inner.state.lock();
    let now = Instant::now();
    let first = insert_link(&mut state, "first.test", established([10, 0, 0, 1]), now);
    assert_eq!(
        state.retry_count("localhost", "a.test", now, table(1)),
        Ok((0, Some(LinkEviction::Established)))
    );
    assert_eq!(first.counters.eviction(), Some(Eviction::Close));
    let mut share = ClosingShare {
        closing: Arc::clone(&state.closing),
        counters: Arc::clone(&first.counters),
        released: false,
    };
    let second = insert_link(&mut state, "second.test", established([10, 0, 0, 2]), now);
    assert_eq!(
        state.retry_count("localhost", "b.test", now, table(1)),
        Ok((0, Some(LinkEviction::Established)))
    );
    assert_eq!(second.counters.eviction(), Some(Eviction::Abort));
    share.release();
    assert_eq!(state.closing.load(Ordering::Acquire), 0);
    drop(share);
    assert_eq!(state.closing.load(Ordering::Acquire), 0);
    let third = insert_link(&mut state, "third.test", established([10, 0, 0, 3]), now);
    assert_eq!(
        state.retry_count("localhost", "c.test", now, table(1)),
        Ok((0, Some(LinkEviction::Established)))
    );
    assert_eq!(third.counters.eviction(), Some(Eviction::Close));
    Ok(())
}

#[test]
fn admitting_a_stanza_marks_its_link_as_used() -> TestResult {
    run(async {
        let limits = S2sLimits {
            max_outbound_links: NonZeroUsize::new(16).ok_or("capacity")?,
            ..Default::default()
        };
        let manager = manager(limits)?;
        let clock = crate::clock::FrozenClock::start();
        let older = manager
            .admit("localhost", "older.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("older launch")?;
        clock.advance(Duration::from_secs(1));
        let newer = manager
            .admit("localhost", "newer.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("newer launch")?;
        for task in [&older, &newer] {
            assert!(
                manager
                    .inner
                    .established(&task.queue, Ipv4Addr::LOCALHOST.into())
            );
            while task.queue.receiver.try_recv().is_ok() {}
        }
        clock.advance(Duration::from_secs(1));
        assert!(
            manager
                .admit("localhost", "older.test", message().await?)
                .map_err(|error| format!("{error:?}"))?
                .is_none()
        );
        while older.queue.receiver.try_recv().is_ok() {}
        assert_eq!(
            manager
                .inner
                .state
                .lock()
                .eviction_victim(clock.now(), table(16))
                .map(|pair| pair.1),
            Some("newer.test".into())
        );
        drop((older.queue, newer.queue));
        drop((older.guard, newer.guard));
        manager.join(clock.now() + TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn a_stanza_for_an_evicted_pair_starts_a_new_attempt() -> TestResult {
    run(async {
        let limits = S2sLimits {
            max_outbound_links: NonZeroUsize::MIN,
            ..Default::default()
        };
        let manager = manager(limits)?;
        let live = manager
            .admit("localhost", "live.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("live launch")?;
        assert!(
            manager
                .inner
                .established(&live.queue, Ipv4Addr::LOCALHOST.into())
        );
        let other = manager
            .admit("localhost", "other.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("other launch")?;
        assert_eq!(live.queue.counters.eviction(), Some(Eviction::Close));
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_outbound_evictions_total{entry=\"established\"} 1")
        );
        let again = manager
            .admit("localhost", "live.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("a stanza for the evicted pair did not start a new attempt")?;
        assert!(!Arc::ptr_eq(&again.queue.counters, &live.queue.counters));
        assert_eq!(other.queue.counters.eviction(), Some(Eviction::Abort));
        assert!(
            render(&manager.inner.metrics)?
                .contains("s2s_outbound_evictions_total{entry=\"attempt\"} 1")
        );
        drop((live.queue, other.queue, again.queue));
        drop((live.guard, other.guard, again.guard));
        manager.join(Instant::now() + TIMEOUT).await?;
        Ok(())
    })
}

fn wait(manager: &Manager, remote: &str) -> Option<Duration> {
    match manager.inner.state.lock().entries.get(&pair(remote)) {
        Some(Entry::Backoff { delay, .. }) => Some(*delay),
        _ => None,
    }
}

#[test]
fn ending_the_backoff_lets_the_next_stanza_dial_and_keeps_the_failure_count() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let clock = crate::clock::FrozenClock::start();
        let first = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("first launch")?;
        let FailureDisposition::Bounce(first_queue) = manager.inner.failed(
            first.queue,
            first.failures,
            RemoteFailure::Timeout,
            clock.now(),
            1000,
        ) else {
            return Err("the first failure did not start a backoff".into());
        };
        let first_wait = wait(&manager, "remote.test").ok_or("missing first backoff")?;
        assert!(matches!(
            manager.admit("localhost", "remote.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::Timeout))
        ));

        manager.end_backoff("localhost", "remote.test");
        let retry = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("the next stanza did not dial")?;
        assert_eq!(retry.failures, 1);
        let FailureDisposition::Bounce(retry_queue) = manager.inner.failed(
            retry.queue,
            retry.failures,
            RemoteFailure::Timeout,
            clock.now(),
            1000,
        ) else {
            return Err("the second failure did not start a backoff".into());
        };
        assert!(matches!(
            manager.inner.state.lock().entries.get(&pair("remote.test")),
            Some(Entry::Backoff { failures: 2, .. })
        ));
        let second_wait = wait(&manager, "remote.test").ok_or("missing second backoff")?;
        assert!(
            second_wait > first_wait,
            "{second_wait:?} after {first_wait:?}"
        );
        assert!(matches!(
            manager.admit("localhost", "remote.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::Timeout))
        ));
        drop((first_queue, retry_queue));
        drop((first.guard, retry.guard));
        manager.join(clock.now() + TIMEOUT).await?;
        Ok(())
    })
}

#[test]
fn ending_the_backoff_of_one_pair_leaves_other_pairs_and_live_links_alone() -> TestResult {
    run(async {
        let manager = manager(S2sLimits::default())?;
        let clock = crate::clock::FrozenClock::start();
        let other_local: Pair = ("conference.localhost".into(), "remote.test".into());
        let live = {
            let mut state = manager.inner.state.lock();
            for (pair, condition) in [
                (pair("remote.test"), RemoteFailure::Timeout),
                (pair("other.test"), RemoteFailure::NotFound),
                (other_local.clone(), RemoteFailure::Timeout),
            ] {
                state.entries.insert(
                    pair,
                    failure(clock.now(), Duration::from_secs(30), 3, condition),
                );
            }
            insert_link(
                &mut state,
                "live.test",
                established([192, 0, 2, 1]),
                clock.now(),
            )
        };

        manager.end_backoff("localhost", "remote.test");
        manager.end_backoff("localhost", "live.test");
        assert!(matches!(
            manager.admit("localhost", "other.test", message().await?),
            Err(RemoteError::Backoff(RemoteFailure::NotFound))
        ));
        assert!(matches!(
            manager.admit(&other_local.0, &other_local.1, message().await?),
            Err(RemoteError::Backoff(RemoteFailure::Timeout))
        ));
        assert!(
            manager
                .admit("localhost", "live.test", message().await?)
                .map_err(|error| format!("{error:?}"))?
                .is_none()
        );
        {
            let state = manager.inner.state.lock();
            assert!(state.owns(&pair("live.test"), &live.counters));
            assert!(matches!(
                state.entries.get(&pair("live.test")),
                Some(Entry::Link(link)) if link.phase == established([192, 0, 2, 1])
            ));
            assert!(matches!(
                state.entries.get(&other_local),
                Some(Entry::Backoff { failures: 3, .. })
            ));
        }
        let retry = manager
            .admit("localhost", "remote.test", message().await?)
            .map_err(|error| format!("{error:?}"))?
            .ok_or("the stanza for the pair whose backoff ended did not dial")?;
        assert_eq!(retry.failures, 3);
        drop((live, retry.queue, retry.guard));
        manager.join(clock.now() + TIMEOUT).await?;
        Ok(())
    })
}
