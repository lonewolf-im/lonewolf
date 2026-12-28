// SPDX-License-Identifier: Apache-2.0

//! Learns which nodes each available resource wants, from the capabilities in its presence (XEP-0060 §9.2).

use std::mem;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::{RosterError, RosterJid, RosterReads, SubscriptionState};
use lonewolf_storage::{Storage, StorageErrorKind};
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_util::core_dispatcher::yield_to_runtime;
use lonewolf_xmpp::jid::{Jid, JidError, JidRef};
use lonewolf_xmpp::stanza::{
    BuildError, Element, IqType, RoutedStanza, Stanza, StanzaNamespace, StanzaType,
};

use super::metrics::{Origin, QueryOutcome};
use crate::account::AccountHandler;
use crate::caps::{self, Announced, Verification};
use crate::delivery::{
    DeliveryError, DeliveryFuture, DeliveryHandle, FailureKind, HandlerError, HostLookup,
};
use crate::discovery::INFO_NAMESPACE;
use crate::observer::{
    ContactPresence, ContactPresenceKind, ContactPresenceObserver, SessionChange, SessionEvent,
    SessionObserver,
};
use crate::presence::PresenceTransition;
use crate::{Deliver, Effects, ExtensionFuture};

mod directory;
mod line;
mod room;

use directory::{Admission, Answer, BATCH, Query, Report, Sighting, Target};
pub(super) use directory::{Directory, Introduction, NewItem, Receipt, Version};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(20);

/// Who a tracked resource is, from the service's point of view.
#[derive(Clone, Copy)]
pub(super) enum Tracked<'a> {
    /// A session on this server.
    Local { session: JidRef<'a> },
    /// A resource on another server or component, seen by `account`.
    Remote {
        account: &'a AccountKey,
        resource: JidRef<'a>,
    },
}

/// Called when interest becomes known or grows. `nodes` holds only the new node names, sorted.
///
/// The stream that sent the presence can wait for this call, so detach any work that reads storage or sends.
pub(super) trait InterestSink<A: ChunkAllocator, S: Storage>: Send + Sync {
    fn interest_added<'a>(
        &'a self,
        tracked: Tracked<'a>,
        nodes: &'a [&'a str],
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a>;
}

/// Keeps the directory up to date and asks resources for capabilities that it does not know.
pub(super) struct Observer<A: ChunkAllocator, S: Storage> {
    directory: Arc<Directory>,
    sink: Arc<dyn InterestSink<A, S>>,
    storage: Arc<OnceLock<S>>,
}

impl<A: ChunkAllocator, S: Storage> Observer<A, S> {
    /// Sets `storage` when the server starts.
    pub(super) fn new(
        directory: Arc<Directory>,
        sink: Arc<dyn InterestSink<A, S>>,
        storage: Arc<OnceLock<S>>,
    ) -> Self {
        Self {
            directory,
            sink,
            storage,
        }
    }

    async fn available(
        &self,
        tracked: Tracked<'_>,
        announced: Option<Announced<'_>>,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let mut admission = None;
        loop {
            match self.directory.sight(tracked, announced, admission) {
                Sighting::Unknown { epoch } => {
                    let Tracked::Remote { account, resource } = tracked else {
                        return Err(DeliveryError);
                    };
                    let Some(subscriber) = is_subscriber(account, resource, storage).await else {
                        self.directory.end(account.as_str(), resource.as_str());
                        return Ok(());
                    };
                    admission = Some(Admission { epoch, subscriber });
                }
                Sighting::Known(None) => return Ok(()),
                Sighting::Known(Some(added)) => {
                    let added: Vec<_> = added.iter().collect();
                    return self
                        .sink
                        .interest_added(tracked, &added, storage, delivery)
                        .await;
                }
                Sighting::Ask(query) => {
                    self.ask(query, storage, delivery);
                    self.ask_overlooked(storage, delivery);
                    return Ok(());
                }
            }
        }
    }

    pub(super) async fn introduce(
        &self,
        introduction: Introduction,
        delivery: &dyn DeliveryHandle<A>,
    ) -> Result<(), DeliveryError> {
        let Some(storage) = self.storage.get() else {
            return Ok(());
        };
        for query in introduction.queries {
            self.ask(query, storage, delivery);
        }
        for report in &introduction.known {
            deliver(report, &*self.sink, storage, delivery).await?;
        }
        self.ask_overlooked(storage, delivery);
        Ok(())
    }

    fn ask(&self, query: Query, storage: &S, delivery: &dyn DeliveryHandle<A>) {
        // Without room for the work, the dropped request leaves the resource without interest.
        self.detach(storage, delivery, move || Introduction {
            queries: vec![query],
            ..Introduction::default()
        });
    }

    /// Refused work frees its slot without a look at those that wait for it. They stay where they are until the server
    /// has room for the work.
    fn ask_overlooked(&self, storage: &S, delivery: &dyn DeliveryHandle<A>) {
        if self.directory.has_overlooked() {
            let directory = Arc::clone(&self.directory);
            self.detach(storage, delivery, move || directory.overlooked());
        }
    }

    fn detach(
        &self,
        storage: &S,
        delivery: &dyn DeliveryHandle<A>,
        introduction: impl FnOnce() -> Introduction + 'static,
    ) {
        let sink = Arc::clone(&self.sink);
        let storage = storage.clone();
        let _ = delivery.detach(Box::new(move |delivery| {
            Box::pin(async move { resolve(introduction(), &*sink, &storage, delivery).await })
        }));
    }
}

impl<A: ChunkAllocator, S: Storage> SessionObserver<A, S> for Observer<A, S> {
    fn start(&self, storage: &S) {
        self.storage.get_or_init(|| storage.clone());
    }

    fn session_changed<'a>(
        &'a self,
        change: SessionChange<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move {
            let session = change.session;
            let end = || {
                self.directory
                    .end(session.bare().as_str(), session.as_str())
            };
            let (transition, stanza) = match change.event {
                SessionEvent::Bound => return Ok(()),
                SessionEvent::Presence { transition, stanza } => (transition, stanza),
                SessionEvent::Ended => {
                    end();
                    return Ok(());
                }
            };
            match transition {
                PresenceTransition::Unavailable => {
                    end();
                    return Ok(());
                }
                PresenceTransition::Initial => end(),
                PresenceTransition::Update => {}
            }
            let view = stanza.resolve()?;
            self.available(
                Tracked::Local { session },
                caps::announced(&view),
                storage,
                delivery,
            )
            .await
        })
    }
}

impl<A: ChunkAllocator, S: Storage> ContactPresenceObserver<A, S> for Observer<A, S> {
    fn contact_presence<'a>(
        &'a self,
        presence: ContactPresence<'a, A>,
        storage: &'a S,
        delivery: &'a dyn DeliveryHandle<A>,
    ) -> DeliveryFuture<'a> {
        Box::pin(async move {
            let account = presence.account;
            let view = presence.stanza.resolve()?;
            let resource = view.from()?.ok_or(DeliveryError)?;
            match presence.kind {
                ContactPresenceKind::Unavailable | ContactPresenceKind::Error => {
                    self.directory.end(account.as_str(), resource.as_str());
                    Ok(())
                }
                ContactPresenceKind::Available if resource.is_full() => {
                    self.available(
                        Tracked::Remote { account, resource },
                        caps::announced(&view),
                        storage,
                        delivery,
                    )
                    .await
                }
                ContactPresenceKind::Available => Ok(()),
            }
        })
    }
}

impl<A: ChunkAllocator, S: Storage> AccountHandler<A, S> for Observer<A, S> {
    fn forget_account<'a>(
        &'a self,
        _transaction: &'a mut S::Write,
        account: &'a AccountKey,
        _before: Arc<S::Read>,
        _hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Deliver<A>, HandlerError>> {
        let directory = Arc::clone(&self.directory);
        let account = account.clone();
        Box::pin(async move {
            let effects = Effects::new(Vec::new(), move |_| {
                directory.forget(account.as_str());
                Box::pin(async { Ok(()) })
            });
            Ok(effects.deliver)
        })
    }
}

/// Whether the contact may see the account's presence. `None` when neither sees the other's, or when the roster cannot
/// be read.
async fn is_subscriber<S: Storage>(
    account: &AccountKey,
    resource: JidRef<'_>,
    storage: &S,
) -> Option<bool> {
    let contact = RosterJid::from(resource.bare());
    let subscription = async {
        storage
            .begin_read()
            .await
            .map_err(RosterError::Storage)?
            .roster_subscription(account, &contact)
            .await
    };
    match subscription.await {
        Ok(subscription) => match subscription?.state {
            SubscriptionState::From | SubscriptionState::Both => Some(true),
            SubscriptionState::To => Some(false),
            SubscriptionState::None => None,
        },
        Err(error) => {
            let kind = match error {
                RosterError::Storage(error) => error.kind(),
                _ => StorageErrorKind::Other,
            };
            tracing::error!(
                failure_kind = FailureKind::Storage(kind).as_str(),
                operation = "tracked_contact_roster_read",
                account_jid = ?account.as_str(),
                "internal operation failed"
            );
            None
        }
    }
}

/// What a detached task does. Each step can take long, so none may wait for another one.
enum Step {
    Ask(Query),
    Tell(Vec<Report>),
}

/// Asks one resource after another until one answers for all that wait, then reports what they want.
///
/// Also sends the requests that find room when one of these ends, so that no refused work can leave them behind. A
/// request can hold a lock that the whole server needs, so nothing is awaited here except all steps together.
async fn resolve<A: ChunkAllocator, S: Storage>(
    introduction: Introduction,
    sink: &dyn InterestSink<A, S>,
    storage: &S,
    delivery: &dyn DeliveryHandle<A>,
) -> Result<(), DeliveryError> {
    let mut running = FuturesUnordered::new();
    let mut next = introduction;
    let mut result = Ok(());
    loop {
        let Introduction { known, queries } = next;
        let told = (!known.is_empty()).then_some(Step::Tell(known));
        let steps = queries.into_iter().map(Step::Ask).chain(told);
        running.extend(steps.map(|step| take(step, sink, storage, delivery)));
        let Some(taken) = running.next().await else {
            return result;
        };
        next = taken.unwrap_or_else(|error| {
            result = Err(error);
            Introduction::default()
        });
    }
}

/// Returns what to do next.
async fn take<A: ChunkAllocator, S: Storage>(
    step: Step,
    sink: &dyn InterestSink<A, S>,
    storage: &S,
    delivery: &dyn DeliveryHandle<A>,
) -> Result<Introduction, DeliveryError> {
    match step {
        Step::Ask(query) => {
            let (mut query, answer) = ask(query, storage, delivery).await;
            let reports = query.finish(answer).await;
            let mut next = mem::take(&mut query.others);
            match reports {
                Some(reports) => next.known.extend(reports),
                None => next.queries.push(query),
            }
            // The answers to many requests of this task can arrive at once.
            yield_to_runtime().await;
            Ok(next)
        }
        Step::Tell(reports) => {
            let mut result = Ok(Introduction::default());
            for batch in reports.chunks(BATCH) {
                for report in batch {
                    if let Err(error) = deliver(report, sink, storage, delivery).await {
                        result = Err(error);
                    }
                }
                yield_to_runtime().await;
            }
            result
        }
    }
}

async fn deliver<A: ChunkAllocator, S: Storage>(
    report: &Report,
    sink: &dyn InterestSink<A, S>,
    storage: &S,
    delivery: &dyn DeliveryHandle<A>,
) -> Result<(), DeliveryError> {
    let mut arena = delivery.arena()?;
    let resource = tracked_jid(&report.resource, &mut arena)?;
    let account = tracked_jid(&report.account, &mut arena)?;
    let account = AccountKey::try_from(account.resolve(&arena)?).map_err(|_| DeliveryError)?;
    let resource = resource.resolve(&arena)?;
    let tracked = match report.origin {
        Origin::Local => Tracked::Local { session: resource },
        Origin::Remote => Tracked::Remote {
            account: &account,
            resource,
        },
    };
    let nodes: Vec<_> = report.nodes.iter().collect();
    sink.interest_added(tracked, &nodes, storage, delivery)
        .await
}

/// Returns the request with the answer to it.
async fn ask<A: ChunkAllocator, S: Storage>(
    mut query: Query,
    storage: &S,
    delivery: &dyn DeliveryHandle<A>,
) -> (Query, Answer) {
    let started = Instant::now();
    let answer = match withdrawn(&query, storage, delivery).await {
        Some(answer) => answer,
        None => send(&query, delivery).await,
    };
    query.held += started.elapsed();
    (query, answer)
}

/// Reads the roster again for a contact that waited, because the account may have stopped sharing its presence.
async fn withdrawn<A: ChunkAllocator, S: Storage>(
    query: &Query,
    storage: &S,
    delivery: &dyn DeliveryHandle<A>,
) -> Option<Answer> {
    let Target {
        origin,
        from,
        to,
        needs_check,
        ..
    } = &query.target;
    if !needs_check || *origin == Origin::Local {
        return None;
    }
    let subscriber = async {
        let mut arena = delivery.arena()?;
        let account = tracked_jid(from, &mut arena)?;
        let resource = tracked_jid(to, &mut arena)?;
        let account = AccountKey::try_from(account.resolve(&arena)?).map_err(|_| DeliveryError)?;
        Ok(is_subscriber(&account, resource.resolve(&arena)?, storage).await)
    };
    match subscriber.await {
        Ok(Some(true)) => {
            query.pass_check();
            None
        }
        Ok(subscriber) => Some(Answer::Withdrawn(subscriber)),
        Err(DeliveryError) => Some(Answer::Failed(QueryOutcome::Error)),
    }
}

async fn send<A: ChunkAllocator>(query: &Query, delivery: &dyn DeliveryHandle<A>) -> Answer {
    let started = Instant::now();
    let reply = match delivery
        .arena()
        .and_then(|arena| Ok(request(&query.target, arena)?))
    {
        Ok(request) => delivery.request_iq(request, REQUEST_TIMEOUT).await,
        Err(error) => Err(error),
    };
    let elapsed = started.elapsed();
    let answer = match &reply {
        Ok(reply) => read_answer(reply, query.ver.as_deref()),
        Err(_) => Answer::Failed(no_answer(elapsed)),
    };
    tracing::debug!(
        resource_jid = ?&*query.target.to,
        outcome = match &answer {
            Answer::Learned(_) => "learned",
            Answer::Failed(outcome) => outcome.as_str(),
            Answer::Withdrawn(_) => "withdrawn",
        },
        latency_ms = elapsed.as_millis() as u64,
        "capability request finished"
    );
    answer
}

/// The delivery gives one error for a request that it could not send and for one that nobody answered in time.
fn no_answer(elapsed: Duration) -> QueryOutcome {
    if elapsed >= REQUEST_TIMEOUT {
        QueryOutcome::Timeout
    } else {
        QueryOutcome::Error
    }
}

/// `ver` is the verification string that the answer must match, if it must match one.
fn read_answer<A: ChunkAllocator>(reply: &RoutedStanza<A>, ver: Option<&str>) -> Answer {
    let Ok(view) = reply.resolve() else {
        return Answer::Failed(QueryOutcome::Error);
    };
    if view.stanza_type() != StanzaType::Iq(IqType::Result) {
        return Answer::Failed(QueryOutcome::Error);
    }
    let Ok(Some(query)) = view.child("query", INFO_NAMESPACE) else {
        return Answer::Failed(QueryOutcome::Malformed);
    };
    match ver.map_or(Verification::Match, |ver| caps::verify(&query, ver)) {
        Verification::Match => Answer::Learned(caps::wanted_nodes(&query)),
        Verification::Mismatch => Answer::Failed(QueryOutcome::Mismatch),
        Verification::Malformed => Answer::Failed(QueryOutcome::Malformed),
    }
}

fn request<A: ChunkAllocator>(
    target: &Target,
    mut arena: Arena<A>,
) -> Result<RoutedStanza<A>, BuildError> {
    let from = tracked_jid(&target.from, &mut arena)?;
    let to = tracked_jid(&target.to, &mut arena)?;
    let query = Element::builder_in("query", INFO_NAMESPACE, &mut arena)?
        .attribute("node", "", &target.node)?
        .build()?;
    let stanza = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    // A request without an ID is invalid, but the delivery replaces this one.
    .id(Some("caps"))?
    .child(query)?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

/// Skips the preparation that the address already went through before it was tracked.
pub(super) fn tracked_jid<A: ChunkAllocator>(
    text: &str,
    arena: &mut Arena<A>,
) -> Result<Jid, JidError> {
    let (bare, resource) = text
        .split_once('/')
        .map_or((text, None), |(bare, resource)| (bare, Some(resource)));
    let (local, domain) = bare
        .split_once('@')
        .map_or((None, bare), |(local, domain)| (Some(local), domain));
    Jid::from_trusted_parts_in(local, domain, resource, arena)
}

#[cfg(test)]
mod tests;
