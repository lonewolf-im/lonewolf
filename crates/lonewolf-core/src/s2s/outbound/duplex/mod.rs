// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::{Duration, Instant};

use futures_util::future::{Either, select};
use futures_util::io::AsyncWrite;
use lonewolf_xmpp::parser::StreamEvent;
use lonewolf_xmpp::stream::StreamErrorCondition;
use tokio::io::AsyncBufRead;

use super::*;
use crate::connection::StopRequest;
use crate::s2s::ingress::{InboundPeer, IngressContext, IngressFailure, receive};
use crate::s2s::metrics::StreamClose;
use crate::s2s::stream::S2sError;
use crate::s2s::stream::traffic::{IdleClock, SystemIdleClock};
use crate::s2s::validity::LinkValidity;

pub(in crate::s2s) struct DuplexEnd {
    pub(in crate::s2s) reason: StreamClose,
    pub(in crate::s2s) violation: Option<StreamErrorCondition>,
    pub(in crate::s2s) peer_closed: bool,
    /// A failed transport cannot carry a closing tag.
    pub(in crate::s2s) abort: bool,
}

impl DuplexEnd {
    fn new(reason: StreamClose) -> Self {
        Self {
            reason,
            violation: None,
            peer_closed: false,
            abort: false,
        }
    }

    async fn finish(self, stop: &StopRequest, sending: impl Future<Output = SendEnd>) -> Self {
        stop.request();
        let abort = matches!(sending.await, SendEnd::Failed { abort: true, .. });
        Self {
            abort: self.abort || abort,
            ..self
        }
    }
}

pub(in crate::s2s) struct DuplexParameters<'a, A: ChunkAllocator> {
    pub(in crate::s2s) peer: &'a InboundPeer,
    pub(in crate::s2s) context: &'a IngressContext<A>,
    pub(in crate::s2s) validity: &'a LinkValidity,
    pub(in crate::s2s) idle_timeout: Duration,
}

async fn cooperate() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

struct Activity {
    at: Cell<Instant>,
    receiving: Cell<bool>,
    sending: Cell<bool>,
    stop: StopRequest,
    /// Makes a requested stop wait until the queue is written.
    draining: Cell<bool>,
}

enum QueueSource<'a, A: ChunkAllocator + Clone + 'static> {
    Owned(&'a mut LinkQueue<A>),
    Assigned(&'a BidiRegistration<A>, &'a mut Option<LinkQueue<A>>),
}
impl<A: ChunkAllocator + Clone + 'static> QueueSource<'_, A> {
    fn queue_mut(&mut self) -> Option<&mut LinkQueue<A>> {
        match self {
            Self::Owned(queue) => Some(queue),
            Self::Assigned(_, queue) => queue.as_mut(),
        }
    }
}

struct Session<'a, A: ChunkAllocator + Clone + 'static> {
    inner: &'a Inner<A>,
    source: QueueSource<'a, A>,
    outbound: bool,
}

enum SendEnd {
    Stopped,
    Failed { reason: StreamClose, abort: bool },
}

pub(in crate::s2s) async fn run_inbound<A, R, W, D>(
    registration: &BidiRegistration<A>,
    queue: &mut Option<LinkQueue<A>>,
    reader: &mut S2sReader<A, R>,
    writer: &mut S2sWriter<W>,
    parameters: DuplexParameters<'_, A>,
    shutdown: impl Future<Output = impl Sized>,
    dispatch: D,
) -> DuplexEnd
where
    A: ChunkAllocator + Clone + 'static,
    R: AsyncBufRead + Unpin + 'static,
    W: AsyncWrite + Unpin,
    D: for<'a> AsyncFnMut(
        &'a IngressContext<A>,
        &'a InboundPeer,
        RoutedStanza<A>,
    ) -> Result<(), IngressFailure>,
{
    run(
        Session {
            inner: registration.inner(),
            source: QueueSource::Assigned(registration, queue),
            outbound: false,
        },
        reader,
        writer,
        parameters,
        shutdown,
        dispatch,
        &SystemIdleClock,
    )
    .await
}

pub(super) async fn run_outbound<A, R, W, D>(
    inner: &Inner<A>,
    queue: &mut LinkQueue<A>,
    reader: &mut S2sReader<A, R>,
    writer: &mut S2sWriter<W>,
    parameters: DuplexParameters<'_, A>,
    dispatch: D,
) -> DuplexEnd
where
    A: ChunkAllocator + Clone + 'static,
    R: AsyncBufRead + Unpin + 'static,
    W: AsyncWrite + Unpin,
    D: for<'a> AsyncFnMut(
        &'a IngressContext<A>,
        &'a InboundPeer,
        RoutedStanza<A>,
    ) -> Result<(), IngressFailure>,
{
    run(
        Session {
            inner,
            source: QueueSource::Owned(queue),
            outbound: true,
        },
        reader,
        writer,
        parameters,
        inner.stopped.clone(),
        dispatch,
        &SystemIdleClock,
    )
    .await
}

async fn receiving<A, R, D>(
    reader: &mut S2sReader<A, R>,
    parameters: &DuplexParameters<'_, A>,
    metrics: &S2sMetrics,
    activity: &Activity,
    count_bidi: bool,
    mut dispatch: D,
    clock: &impl IdleClock,
) -> DuplexEnd
where
    A: ChunkAllocator + Clone + 'static,
    R: AsyncBufRead + Unpin + 'static,
    D: for<'a> AsyncFnMut(
        &'a IngressContext<A>,
        &'a InboundPeer,
        RoutedStanza<A>,
    ) -> Result<(), IngressFailure>,
{
    loop {
        let event = match reader.next_event().await {
            Ok(Some(StreamEvent::StreamEnd)) => {
                return DuplexEnd {
                    peer_closed: true,
                    ..DuplexEnd::new(StreamClose::StreamEnd)
                };
            }
            Ok(Some(event)) => event,
            Ok(None) | Err(S2sError::Eof | S2sError::Io | S2sError::Timeout) => {
                return DuplexEnd {
                    abort: true,
                    ..DuplexEnd::new(StreamClose::TransportError)
                };
            }
            Err(S2sError::PeerError(_)) => {
                return DuplexEnd {
                    abort: true,
                    ..DuplexEnd::new(StreamClose::PeerError)
                };
            }
            Err(S2sError::Stream(condition)) => {
                return DuplexEnd {
                    violation: Some(condition),
                    ..DuplexEnd::new(receive::reader_violation_close(condition))
                };
            }
            Err(S2sError::Internal) => {
                return DuplexEnd {
                    violation: Some(StreamErrorCondition::InternalServerError),
                    ..DuplexEnd::new(StreamClose::InternalError)
                };
            }
        };
        if matches!(
            event,
            StreamEvent::Stanza(_) | StreamEvent::RejectedStanza(_)
        ) {
            activity.at.set(clock.now());
        }
        activity.receiving.set(true);
        let result = receive::process(
            event,
            parameters.peer,
            metrics,
            parameters.context,
            count_bidi,
            async |stanza| {
                dispatch(parameters.context, parameters.peer, stanza)
                    .await
                    .map_err(|_| StreamErrorCondition::InternalServerError)
            },
        )
        .await;
        activity.receiving.set(false);
        if let Err(condition) = result {
            return DuplexEnd {
                violation: Some(condition),
                ..DuplexEnd::new(receive::violation_close(condition))
            };
        }
        cooperate().await;
    }
}

async fn sending<A, W>(
    source: &mut QueueSource<'_, A>,
    writer: &mut S2sWriter<W>,
    inner: &Inner<A>,
    parameters: &DuplexParameters<'_, A>,
    activity: &Activity,
    count_bidi: bool,
    clock: &impl IdleClock,
) -> SendEnd
where
    A: ChunkAllocator + Clone + 'static,
    W: AsyncWrite + Unpin,
{
    let queue = match source {
        QueueSource::Owned(queue) => &mut **queue,
        QueueSource::Assigned(registration, queue) => {
            if queue.is_none() {
                match select(pin!(activity.stop.wait()), pin!(registration.assigned())).await {
                    Either::Left(_) if activity.draining.get() => {
                        **queue = registration.assigned().now_or_never().flatten();
                        if queue.is_none() {
                            return SendEnd::Stopped;
                        }
                    }
                    Either::Left(_) => return SendEnd::Stopped,
                    Either::Right((Some(assigned), _)) => **queue = Some(assigned),
                    Either::Right((None, _)) => {
                        activity.stop.wait().await;
                        return SendEnd::Stopped;
                    }
                }
            }
            let Some(queue) = queue.as_mut() else {
                return SendEnd::Failed {
                    reason: StreamClose::InternalError,
                    abort: true,
                };
            };
            queue.counters.ready.store(true, Ordering::Relaxed);
            queue
        }
    };
    let mut buffered = false;
    loop {
        if queue.current.is_none() {
            match select(pin!(activity.stop.wait()), pin!(queue.receiver.recv())).await {
                Either::Left(_) if activity.draining.get() => {
                    queue.current = queue.receiver.try_recv().ok();
                    if queue.current.is_none() {
                        return SendEnd::Stopped;
                    }
                }
                Either::Left(_) => return SendEnd::Stopped,
                Either::Right((Ok(head), _)) => queue.current = Some(head),
                Either::Right((Err(_), _)) => {
                    return SendEnd::Failed {
                        reason: StreamClose::TransportError,
                        abort: true,
                    };
                }
            }
        }
        if activity.stop.is_requested() && !activity.draining.get() {
            return SendEnd::Stopped;
        }
        let Some(head) = queue.current.as_mut() else {
            return SendEnd::Failed {
                reason: StreamClose::InternalError,
                abort: true,
            };
        };
        activity.sending.set(true);
        let result = link::write(
            writer,
            head,
            inner,
            parameters.validity,
            queue.receiver.is_empty(),
            &mut buffered,
        )
        .await;
        activity.sending.set(false);
        match result {
            Ok(link::WriteOutcome::Written { kind, .. }) => {
                activity.at.set(clock.now());
                queue.current = None;
                if count_bidi {
                    inner.metrics.bidi_stanza_sent(kind);
                }
            }
            Ok(link::WriteOutcome::PeerSizeRejected) => {
                link::reject_peer_size(&parameters.context.router, &mut queue.current);
                activity.sending.set(true);
                let result =
                    link::flush_buffered(writer, inner, parameters.validity, &mut buffered).await;
                activity.sending.set(false);
                if let Err(reason) = result {
                    return SendEnd::Failed {
                        reason,
                        abort: true,
                    };
                }
            }
            Ok(link::WriteOutcome::Discarded) => queue.current = None,
            Err(reason) => {
                let started = head.reservation.is_none();
                if started {
                    queue.current = None;
                }
                return SendEnd::Failed {
                    reason,
                    abort: started
                        || !(matches!(reason, StreamClose::Shutdown)
                            || reason.certificate_invalid()),
                };
            }
        }
        cooperate().await;
    }
}

/// Stops sending, and lets a stanza being handled finish before the receiving half is dropped,
/// so an evicted link loses nothing the peer sent before its closing tag. Returns how the
/// receiving half ended, if it did, and how sending ended, if it did.
async fn released(
    mut receiver: Pin<&mut impl Future<Output = DuplexEnd>>,
    mut sender: Pin<&mut impl Future<Output = SendEnd>>,
    activity: &Activity,
) -> (Option<DuplexEnd>, Option<SendEnd>) {
    activity.stop.request();
    let mut sent = None;
    poll_fn(|cx| {
        if sent.is_none()
            && let Poll::Ready(end) = sender.as_mut().poll(cx)
        {
            sent = Some(end);
        }
        if let Poll::Ready(end) = receiver.as_mut().poll(cx) {
            return Poll::Ready((Some(end), sent.take()));
        }
        if sent.is_some() && !activity.receiving.get() {
            return Poll::Ready((None, sent.take()));
        }
        Poll::Pending
    })
    .await
}

enum FirstEvent {
    Received(DuplexEnd),
    Sent(SendEnd),
    Invalid(StreamClose),
    Shutdown,
    Evicted,
    Idle,
}

async fn run<A, R, W, D>(
    session: Session<'_, A>,
    reader: &mut S2sReader<A, R>,
    writer: &mut S2sWriter<W>,
    parameters: DuplexParameters<'_, A>,
    shutdown: impl Future<Output = impl Sized>,
    dispatch: D,
    clock: &impl IdleClock,
) -> DuplexEnd
where
    A: ChunkAllocator + Clone + 'static,
    R: AsyncBufRead + Unpin + 'static,
    W: AsyncWrite + Unpin,
    D: for<'a> AsyncFnMut(
        &'a IngressContext<A>,
        &'a InboundPeer,
        RoutedStanza<A>,
    ) -> Result<(), IngressFailure>,
{
    let Session {
        inner,
        mut source,
        outbound,
    } = session;
    let counters = match &source {
        QueueSource::Owned(queue) => Some(Arc::clone(&queue.counters)),
        QueueSource::Assigned(..) => None,
    };
    let activity = Activity {
        at: Cell::new(clock.now()),
        receiving: Cell::new(false),
        sending: Cell::new(false),
        stop: StopRequest::default(),
        draining: Cell::new(false),
    };
    let physical = reader.activity();
    let last_activity = || {
        physical.as_ref().map_or(activity.at.get(), |physical| {
            physical.last().max(activity.at.get())
        })
    };
    let end = {
        let mut receiving = pin!(Some(receiving(
            reader,
            &parameters,
            &inner.metrics,
            &activity,
            outbound,
            dispatch,
            clock
        )));
        let mut sending = pin!(Some(sending(
            &mut source,
            writer,
            inner,
            &parameters,
            &activity,
            !outbound,
            clock
        )));
        let mut invalid = pin!(parameters.validity.wait());
        let mut shutdown = pin!(shutdown);
        let mut evicted = pin!(async {
            match &counters {
                Some(counters) => {
                    counters.evicted().await;
                }
                None => std::future::pending().await,
            }
        });
        let mut deadline = last_activity() + parameters.idle_timeout;
        loop {
            let Some(receiver) = receiving.as_mut().as_pin_mut() else {
                break DuplexEnd::new(StreamClose::InternalError);
            };
            let Some(sender) = sending.as_mut().as_pin_mut() else {
                break DuplexEnd::new(StreamClose::InternalError);
            };
            let first = async {
                let traffic = async {
                    let idle = clock.sleep_until(deadline);
                    match select(receiver, pin!(select(sender, pin!(idle)))).await {
                        Either::Left((end, _)) => FirstEvent::Received(end),
                        Either::Right((Either::Left((end, _)), _)) => FirstEvent::Sent(end),
                        Either::Right((Either::Right(_), _)) => FirstEvent::Idle,
                    }
                };
                let authenticated = async {
                    match select(invalid.as_mut(), pin!(traffic)).await {
                        Either::Left((reason, _)) => FirstEvent::Invalid(reason),
                        Either::Right((event, _)) => event,
                    }
                };
                // An evicted link loses its sender, so eviction is checked before the closed queue reads as a failed transport.
                let kept = async {
                    match select(evicted.as_mut(), pin!(authenticated)).await {
                        Either::Left(_) => FirstEvent::Evicted,
                        Either::Right((event, _)) => event,
                    }
                };
                match select(shutdown.as_mut(), pin!(kept)).await {
                    Either::Left(_) => FirstEvent::Shutdown,
                    Either::Right((event, _)) => event,
                }
            }
            .await;
            let end = match first {
                FirstEvent::Received(end) => end,
                FirstEvent::Sent(SendEnd::Failed { reason, abort }) => {
                    receiving.as_mut().set(None);
                    break DuplexEnd {
                        abort,
                        ..DuplexEnd::new(reason)
                    };
                }
                FirstEvent::Sent(SendEnd::Stopped) => DuplexEnd::new(StreamClose::Shutdown),
                FirstEvent::Shutdown => {
                    // Only a stopped router admits no more stanzas and limits the time to write.
                    let draining = inner.state.lock().stopped
                        && parameters.validity.check(crate::clock::wall_now()).is_ok();
                    activity.draining.set(draining);
                    DuplexEnd::new(StreamClose::Shutdown)
                }
                FirstEvent::Invalid(reason) => DuplexEnd::new(reason),
                FirstEvent::Evicted => {
                    let Some(sender) = sending.as_mut().as_pin_mut() else {
                        break DuplexEnd::new(StreamClose::InternalError);
                    };
                    let Some(receiver) = receiving.as_mut().as_pin_mut() else {
                        break DuplexEnd::new(StreamClose::InternalError);
                    };
                    let (received, sent) = released(receiver, sender, &activity).await;
                    receiving.as_mut().set(None);
                    let end = received.unwrap_or_else(|| DuplexEnd::new(StreamClose::Evicted));
                    match sent {
                        Some(sent) => {
                            sending.as_mut().set(None);
                            break DuplexEnd {
                                abort: end.abort
                                    || matches!(sent, SendEnd::Failed { abort: true, .. }),
                                ..end
                            };
                        }
                        None if end.abort => {
                            sending.as_mut().set(None);
                            break end;
                        }
                        None => {
                            let Some(sender) = sending.as_mut().as_pin_mut() else {
                                break end;
                            };
                            break end.finish(&activity.stop, sender).await;
                        }
                    }
                }
                FirstEvent::Idle => {
                    let now = clock.now();
                    let idle_at = last_activity() + parameters.idle_timeout;
                    if now < idle_at {
                        deadline = idle_at;
                        continue;
                    }
                    if activity.receiving.get() || activity.sending.get() {
                        deadline = now + parameters.idle_timeout;
                        continue;
                    }
                    DuplexEnd::new(StreamClose::Idle)
                }
            };
            receiving.as_mut().set(None);
            if end.abort {
                sending.as_mut().set(None);
                break end;
            }
            let Some(sender) = sending.as_mut().as_pin_mut() else {
                break end;
            };
            break end.finish(&activity.stop, sender).await;
        }
    };
    if let Some(queue) = source.queue_mut() {
        link::discard_started(inner, &mut queue.current);
    }
    end
}

#[cfg(test)]
mod tests;
