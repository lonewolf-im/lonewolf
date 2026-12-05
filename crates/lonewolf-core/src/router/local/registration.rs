// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::cell::RefCell;
use std::future::Future;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_channel::{Receiver, Sender, TrySendError, WeakSender};
use futures_channel::oneshot;
use futures_util::future::Shared;
use lonewolf_extension::delivery::{SessionId, SessionTag, TagChange};
use lonewolf_extension::message::MessageHandler;
use lonewolf_storage::RedbStorage;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::offline::OfflineSequence;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::{JidError, JidRef};
use lonewolf_xmpp::stanza::{PresenceType, StanzaType};
use parking_lot::Mutex as PlMutex;

use super::AvailabilityChange;
use super::shard::DirectedRecipient;
use super::shards::{LocalRouterHandle, PendingCleanup};
use crate::router::metrics::{MailboxOutcome, RouterMetrics};
use crate::router::{PresenceDelivery, RoutedStanza, RouterError};
use crate::xml_stream::{compact, retained_charge};

type Retirement<A> = Shared<oneshot::Receiver<Retired<A>>>;

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct ResourceMatch {
    pub(crate) token: u64,
}

pub(crate) struct DirectedWithdrawal {
    pub(crate) source_token: u64,
    pub(crate) recipients: Vec<DirectedRecipient>,
}

#[derive(Clone)]
pub(super) struct SharedDirectedWithdrawal(pub(super) Arc<PlMutex<Option<DirectedWithdrawal>>>);

impl SharedDirectedWithdrawal {
    pub(super) fn take(&self) -> Option<DirectedWithdrawal> {
        self.0.lock().take()
    }
}

pub(crate) struct Withdrawal<A: ChunkAllocator> {
    pub(crate) unavailable: Option<RoutedStanza<A>>,
    pub(crate) directed: DirectedWithdrawal,
}

/// Keeps a bound resource registered until this value is dropped.
pub(crate) struct Registration<A: ChunkAllocator> {
    pub(super) account: AccountKey,
    pub(super) resource: Box<str>,
    pub(super) token: u64,
    pub(super) alive: Arc<AtomicBool>,
    /// Defer these values during panic unwinding because dropping them wakes other tasks.
    pub(super) links: mem::ManuallyDrop<Links<A>>,
}

pub(super) struct Links<A: ChunkAllocator> {
    pub(super) retired: Retirement<A>,
    pub(super) inbound: Receiver<MailboxEntry<A>>,
    pub(super) blocked: Receiver<()>,
    pub(super) mailbox: WeakMailboxSender<A>,
    pub(super) shard: usize,
    pub(super) router: LocalRouterHandle<A>,
}

pub(crate) struct PresenceChange<A: ChunkAllocator> {
    pub(crate) availability: AvailabilityChange,
    /// Write these deliveries before the update's echo to preserve mailbox order.
    pub(crate) preceding: Vec<MailboxEntry<A>>,
    /// Includes sibling presence only when this resource becomes available.
    pub(crate) siblings: Vec<RoutedStanza<A>>,
    pub(crate) directed: DirectedWithdrawal,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetireCause {
    Evicted,
    MailboxOverflow,
    AccountDeleted,
    RouterStopped,
}

pub(crate) struct Retired<A: ChunkAllocator> {
    pub(crate) cause: RetireCause,
    pub(crate) unavailable: Option<RoutedStanza<A>>,
    pub(super) directed: SharedDirectedWithdrawal,
}

impl<A: ChunkAllocator> Clone for Retired<A> {
    fn clone(&self) -> Self {
        Self {
            cause: self.cause,
            unavailable: self.unavailable.clone(),
            directed: self.directed.clone(),
        }
    }
}

impl<A: ChunkAllocator> Registration<A> {
    #[cfg(test)]
    pub(crate) fn session_id(&self) -> SessionId {
        SessionId::new(self.token)
    }

    pub(crate) fn liveness(&self) -> SessionLiveness {
        SessionLiveness(Arc::clone(&self.alive))
    }
    pub(crate) fn account(&self) -> &AccountKey {
        &self.account
    }

    pub(crate) fn resource(&self) -> &str {
        &self.resource
    }

    pub(crate) fn full_jid(&self) -> String {
        format!("{}/{}", self.account.as_str(), self.resource)
    }

    pub(crate) async fn recv(&self) -> Option<MailboxEntry<A>> {
        self.links.inbound.recv().await.ok()
    }

    /// Receives one message whenever a block hands this session grants to withdraw.
    pub(crate) fn block_wakes(&self) -> Receiver<()> {
        self.links.blocked.clone()
    }

    pub(crate) fn has_blocked_withdrawals(&self) -> bool {
        !self.links.blocked.is_empty()
    }

    /// Call before reading the grants, so a block that lands afterwards wakes the session again.
    pub(crate) fn clear_blocked_wake(&self) {
        let _ = self.links.blocked.try_recv();
    }

    pub(crate) fn mailbox(&self) -> Mailbox<A> {
        Mailbox(self.links.inbound.clone())
    }

    pub(crate) fn take_queued(&self) -> Vec<MailboxEntry<A>> {
        take_queued(&self.links.inbound)
    }

    /// The returned future does not borrow the registration.
    pub(crate) fn wait_retired(
        &self,
    ) -> impl Future<Output = Result<Retired<A>, RouterError>> + use<A> {
        let retired = self.links.retired.clone();
        async move { retired.await.map_err(|_| RouterError::Stopped) }
    }

    #[cfg(test)]
    pub(crate) async fn end_presence(&self) -> Result<Withdrawal<A>, RouterError>
    where
        A: Clone,
    {
        self.handle().end_presence().await
    }

    #[cfg(test)]
    pub(crate) async fn finish_presence(&self) -> Result<(), RouterError>
    where
        A: Clone,
    {
        self.handle().finish_presence(self.token).await
    }

    pub(crate) fn handle(&self) -> SessionHandle<A>
    where
        A: Clone,
    {
        SessionHandle {
            account: self.account.clone(),
            resource: self.resource.clone(),
            token: self.token,
            shard: self.links.shard,
            retired: self.links.retired.clone(),
            router: self.links.router.clone(),
            liveness: self.liveness(),
            mailbox: self.links.mailbox.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SessionLiveness(pub(super) Arc<AtomicBool>);

impl SessionLiveness {
    pub(crate) fn is_alive(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// A stored copy that the receiving session removes once it flushes the delivery.
pub(crate) struct StoredRelease<A: ChunkAllocator> {
    pub(crate) handler: Arc<dyn MessageHandler<A, RedbStorage>>,
    pub(crate) sequence: OfflineSequence,
}

/// The least an entry is charged: one arena chunk, the least storage an entry keeps alive.
const ENTRY_CHARGE_FLOOR: usize = 4 * 1024;

/// The charged bytes one resource's queue may hold.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct MailboxBudget {
    /// Ordinary stanzas stop here.
    pub(crate) soft: usize,
    /// State-bearing stanzas stop here, and refusing one retires the resource.
    pub(crate) hard: usize,
}

impl MailboxBudget {
    pub(crate) const PRODUCTION: Self = Self {
        soft: 4 * 1024 * 1024,
        hard: 8 * 1024 * 1024,
    };

    /// A budget that takes `soft` one-chunk entries as ordinary and `hard` in total.
    #[cfg(test)]
    pub(crate) const fn entries(soft: usize, hard: usize) -> Self {
        Self {
            soft: soft * ENTRY_CHARGE_FLOOR,
            hard: hard * ENTRY_CHARGE_FLOOR,
        }
    }

    /// The one-chunk entries this budget takes as ordinary.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) const fn soft_entries(self) -> usize {
        self.soft / ENTRY_CHARGE_FLOOR
    }
}

/// Whether a queue that cannot take a stanza retires its resource or drops the stanza.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Delivery {
    Required,
    BestEffort,
}

#[derive(Default)]
pub(crate) struct MailboxCharge(Option<(Arc<AtomicUsize>, usize)>);

impl MailboxCharge {
    pub(crate) fn attached(used: Arc<AtomicUsize>, bytes: usize) -> Self {
        used.fetch_add(bytes, Ordering::Relaxed);
        Self(Some((used, bytes)))
    }
}

impl Drop for MailboxCharge {
    fn drop(&mut self) {
        if let Some((used, bytes)) = self.0.take() {
            used.fetch_sub(bytes, Ordering::Relaxed);
        }
    }
}

pub(crate) struct MailboxEntry<A: ChunkAllocator> {
    pub(crate) stanza: RoutedStanza<A>,
    pub(crate) release: Option<StoredRelease<A>>,
    pub(crate) charge: MailboxCharge,
}

impl<A: ChunkAllocator> MailboxEntry<A> {
    pub(crate) fn new(stanza: RoutedStanza<A>) -> Self {
        Self::with_release(stanza, None)
    }

    pub(crate) fn with_release(stanza: RoutedStanza<A>, release: Option<StoredRelease<A>>) -> Self {
        Self {
            stanza,
            release,
            charge: MailboxCharge::default(),
        }
    }
}

/// Charges each entry's retained storage against the resource's budget.
pub(super) struct MailboxSender<A: ChunkAllocator> {
    channel: Sender<MailboxEntry<A>>,
    used: Arc<AtomicUsize>,
    budget: MailboxBudget,
    metrics: Arc<RouterMetrics>,
}

pub(super) struct WeakMailboxSender<A: ChunkAllocator> {
    channel: WeakSender<MailboxEntry<A>>,
    used: Arc<AtomicUsize>,
    budget: MailboxBudget,
    metrics: Arc<RouterMetrics>,
}

impl<A: ChunkAllocator> MailboxSender<A> {
    pub(super) fn new(
        channel: Sender<MailboxEntry<A>>,
        budget: MailboxBudget,
        metrics: Arc<RouterMetrics>,
    ) -> Self {
        Self {
            channel,
            used: Arc::new(AtomicUsize::new(0)),
            budget,
            metrics,
        }
    }

    /// Counts refusals in metrics that nothing reads.
    #[cfg(test)]
    pub(super) fn with_private_metrics(channel: Sender<MailboxEntry<A>>) -> Self {
        Self::new(
            channel,
            MailboxBudget::PRODUCTION,
            Arc::new(RouterMetrics::new(1, std::num::NonZeroUsize::MIN)),
        )
    }

    /// Reports a stanza beyond the soft budget as a full mailbox.
    ///
    /// The bytes between the soft and the hard budget stay free for state-bearing stanzas.
    pub(super) fn try_send(
        &self,
        entry: MailboxEntry<A>,
    ) -> Result<(), TrySendError<MailboxEntry<A>>> {
        match self.charged(entry, self.budget.soft) {
            Ok(entry) => self.channel.try_send(entry),
            Err(entry) => {
                self.metrics.mailbox_rejection(MailboxOutcome::Refused);
                Err(TrySendError::Full(entry))
            }
        }
    }

    /// Admits state-bearing entries above the soft budget, up to the hard budget.
    ///
    /// A stanza beyond the hard budget reports a full mailbox.
    pub(super) fn try_send_stateful(
        &self,
        entry: MailboxEntry<A>,
    ) -> Result<(), TrySendError<MailboxEntry<A>>> {
        match self.charged(entry, self.budget.hard) {
            Ok(entry) => {
                let over = self.used.load(Ordering::Relaxed) > self.budget.soft;
                let sent = self.channel.try_send(entry);
                if over && sent.is_ok() {
                    self.metrics.mailbox_rejection(MailboxOutcome::OverBudget);
                }
                sent
            }
            Err(entry) => {
                self.metrics.mailbox_rejection(MailboxOutcome::Refused);
                Err(TrySendError::Full(entry))
            }
        }
    }

    /// Drops an entry beyond the soft budget.
    ///
    /// A drop is not an error, so the caller keeps the resource.
    pub(super) fn try_send_best_effort(
        &self,
        entry: MailboxEntry<A>,
    ) -> Result<(), TrySendError<MailboxEntry<A>>> {
        match self.charged(entry, self.budget.soft) {
            Ok(entry) => match self.channel.try_send(entry) {
                Err(TrySendError::Full(_)) => {
                    self.metrics.mailbox_rejection(MailboxOutcome::Dropped);
                    Ok(())
                }
                sent => sent,
            },
            Err(_) => {
                self.metrics.mailbox_rejection(MailboxOutcome::Dropped);
                Ok(())
            }
        }
    }

    /// Delivers presence by its kind and the caller's `delivery` class.
    ///
    /// Available presence, presence errors and subscription requests never retire the resource.
    /// The sender's next update replaces available presence, so dropping it is preferred over retiring the resource.
    /// Errors and subscription requests can come from any sender. Other kinds follow `delivery`.
    pub(super) fn try_send_presence(
        &self,
        entry: MailboxEntry<A>,
        delivery: Delivery,
    ) -> Result<(), TrySendError<MailboxEntry<A>>> {
        let best_effort = entry
            .stanza
            .resolve()
            .map_or(delivery == Delivery::BestEffort, |view| {
                match view.stanza_type() {
                    StanzaType::Presence(
                        PresenceType::Available
                        | PresenceType::Error
                        | PresenceType::Subscribe
                        | PresenceType::Subscribed
                        | PresenceType::Unsubscribe
                        | PresenceType::Unsubscribed,
                    ) => true,
                    _ => delivery == Delivery::BestEffort,
                }
            });
        if best_effort {
            self.try_send_best_effort(entry)
        } else {
            self.try_send_stateful(entry)
        }
    }

    fn charged(
        &self,
        mut entry: MailboxEntry<A>,
        cap: usize,
    ) -> Result<MailboxEntry<A>, MailboxEntry<A>> {
        let bytes = retained_charge(&entry.stanza).max(ENTRY_CHARGE_FLOOR);
        let reserved = self
            .used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                (used == 0 || used.saturating_add(bytes) <= cap)
                    .then_some(used.saturating_add(bytes))
            });
        if reserved.is_err() {
            return Err(entry);
        }
        entry.charge = MailboxCharge(Some((Arc::clone(&self.used), bytes)));
        Ok(entry)
    }

    pub(super) fn close(&self) -> bool {
        self.channel.close()
    }

    pub(super) fn is_closed(&self) -> bool {
        self.channel.is_closed()
    }

    pub(super) fn downgrade(&self) -> WeakMailboxSender<A> {
        WeakMailboxSender {
            channel: self.channel.downgrade(),
            used: Arc::clone(&self.used),
            budget: self.budget,
            metrics: Arc::clone(&self.metrics),
        }
    }
}

impl<A: ChunkAllocator> WeakMailboxSender<A> {
    pub(super) fn upgrade(&self) -> Option<MailboxSender<A>> {
        Some(MailboxSender {
            channel: self.channel.upgrade()?,
            used: Arc::clone(&self.used),
            budget: self.budget,
            metrics: Arc::clone(&self.metrics),
        })
    }
}

impl<A: ChunkAllocator> Clone for WeakMailboxSender<A> {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            used: Arc::clone(&self.used),
            budget: self.budget,
            metrics: Arc::clone(&self.metrics),
        }
    }
}

pub(crate) struct Mailbox<A: ChunkAllocator>(Receiver<MailboxEntry<A>>);

impl<A: ChunkAllocator> Mailbox<A> {
    pub(crate) fn take_queued(&self) -> Vec<MailboxEntry<A>> {
        take_queued(&self.0)
    }
}

pub(super) fn take_queued<A: ChunkAllocator>(
    inbound: &Receiver<MailboxEntry<A>>,
) -> Vec<MailboxEntry<A>> {
    let mut queued = Vec::new();
    while let Ok(delivery) = inbound.try_recv() {
        queued.push(delivery);
    }
    queued
}

pub(crate) struct SessionHandle<A: ChunkAllocator> {
    account: AccountKey,
    resource: Box<str>,
    pub(super) token: u64,
    pub(super) shard: usize,
    retired: Retirement<A>,
    pub(super) router: LocalRouterHandle<A>,
    pub(super) liveness: SessionLiveness,
    pub(super) mailbox: WeakMailboxSender<A>,
}

impl<A: ChunkAllocator + Clone> Clone for SessionHandle<A> {
    fn clone(&self) -> Self {
        Self {
            account: self.account.clone(),
            resource: self.resource.clone(),
            token: self.token,
            shard: self.shard,
            retired: self.retired.clone(),
            router: self.router.clone(),
            liveness: self.liveness.clone(),
            mailbox: self.mailbox.clone(),
        }
    }
}

impl<A: ChunkAllocator + Clone> SessionHandle<A> {
    pub(crate) fn account(&self) -> &AccountKey {
        &self.account
    }

    pub(crate) fn session_id(&self) -> SessionId {
        SessionId::new(self.token)
    }

    pub(crate) fn liveness(&self) -> &SessionLiveness {
        &self.liveness
    }

    pub(crate) fn matches(&self, jid: JidRef<'_>) -> bool {
        jid.bare().as_str() == self.account.as_str()
            && jid.resourcepart() == Some(self.resource.as_ref())
    }

    pub(super) fn enqueue_probe(
        &self,
        deliveries: Vec<PresenceDelivery<A>>,
    ) -> Option<RoutedStanza<A>> {
        let sender = self.mailbox.upgrade()?;
        let mut unavailable = None;
        for delivery in deliveries {
            if !self.liveness.is_alive() {
                return None;
            }
            if !delivery.is_current() {
                continue;
            }
            let stanza = delivery.stanza;
            if unavailable.is_none()
                && stanza.resolve().is_ok_and(|view| {
                    view.stanza_type() == StanzaType::Presence(PresenceType::Unavailable)
                })
            {
                unavailable = Some(stanza.clone());
            }
            // A probe snapshot is rebuilt at the next login, so it may be dropped when the mailbox is full.
            match sender.try_send(MailboxEntry::new(stanza)) {
                Ok(()) | Err(TrySendError::Full(_)) => {}
                Err(TrySendError::Closed(_)) => return None,
            }
        }
        unavailable
    }

    pub(crate) async fn end_presence(&self) -> Result<Withdrawal<A>, RouterError> {
        match self
            .router
            .with_shard(self.shard, |shard| {
                shard.end_presence(&self.account, &self.resource, self.token)
            })
            .await?
        {
            Err(RouterError::NotFound) => {
                let retired = self
                    .retired
                    .clone()
                    .await
                    .map_err(|_| RouterError::Stopped)?;
                Ok(Withdrawal {
                    unavailable: retired.unavailable,
                    directed: retired.directed.take().unwrap_or(DirectedWithdrawal {
                        source_token: self.token,
                        recipients: Vec::new(),
                    }),
                })
            }
            result => result,
        }
    }

    pub(crate) async fn finish_presence(&self, token: u64) -> Result<(), RouterError> {
        if token != self.token {
            return Err(RouterError::NotFound);
        }
        self.router
            .with_shard(self.shard, |shard| {
                shard.finish_presence(&self.account, token)
            })
            .await
    }

    pub(crate) async fn replacement_is_available(&self) -> Result<bool, RouterError> {
        self.router
            .with_shard(self.shard, |shard| {
                shard.replacement_is_available(&self.account, &self.resource, self.token)
            })
            .await
    }

    pub(crate) async fn record_directed_presence(
        &self,
        recipient: DirectedRecipient,
        available: bool,
    ) -> Result<(), RouterError> {
        self.router
            .with_shard(self.shard, |shard| {
                shard.record_directed_presence(
                    &self.account,
                    &self.resource,
                    self.token,
                    recipient,
                    available,
                )
            })
            .await?
    }

    pub(crate) async fn record_service_presence(
        &self,
        to: JidRef<'_>,
        available: bool,
    ) -> Result<(), RouterError> {
        self.record_directed_presence(DirectedRecipient::new(to), available)
            .await
    }

    pub(crate) async fn blocked_withdrawals(&self) -> Result<Vec<DirectedRecipient>, RouterError>
    where
        A: Clone,
    {
        self.router
            .with_shard(self.shard, |shard| {
                shard.blocked_withdrawals(&self.account, &self.resource, self.token)
            })
            .await?
    }

    pub(crate) async fn acknowledge_blocked_withdrawal(
        &self,
        recipient: &DirectedRecipient,
    ) -> Result<(), RouterError>
    where
        A: Clone,
    {
        self.router
            .with_shard(self.shard, |shard| {
                shard.acknowledge_blocked_withdrawal(
                    &self.account,
                    &self.resource,
                    self.token,
                    recipient,
                );
            })
            .await
    }

    pub(crate) async fn tag(&self, tag: SessionTag) -> Result<(), RouterError> {
        self.router
            .with_shard(self.shard, |shard| {
                shard.tag(&self.account, &self.resource, self.token, tag)
            })
            .await?
    }

    pub(crate) async fn change_tag(
        &self,
        change: TagChange,
    ) -> Result<Vec<MailboxEntry<A>>, RouterError> {
        self.router
            .with_shard(self.shard, |shard| {
                shard.change_tag(&self.account, &self.resource, self.token, change)
            })
            .await?
    }

    pub(crate) async fn set_presence(
        &self,
        priority: Option<i8>,
        stanza: RoutedStanza<A>,
        unavailable: Option<RoutedStanza<A>>,
    ) -> Result<PresenceChange<A>, RouterError> {
        let stanza = compact(stanza);
        let unavailable = unavailable.map(compact);
        self.router
            .with_shard(self.shard, |shard| {
                shard.presence(
                    &self.account,
                    &self.resource,
                    self.token,
                    priority,
                    stanza,
                    unavailable,
                )
            })
            .await?
    }
}

impl<A: ChunkAllocator + Clone> SessionHandle<A> {
    #[cfg(test)]
    /// The caller holds the source and recipient account ticket through delivery.
    pub(crate) async fn directed_presence(
        &self,
        stanza: RoutedStanza<A>,
        available: bool,
    ) -> Result<(), RouterError> {
        self.directed_presence_filtered(stanza, available, None)
            .await
    }

    pub(crate) async fn directed_presence_filtered(
        &self,
        stanza: RoutedStanza<A>,
        available: bool,
        allowed: Option<&[SessionId]>,
    ) -> Result<(), RouterError> {
        let (recipient, full, delivery) = {
            let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
            let sender = view
                .from()
                .map_err(|_| RouterError::InvalidTarget)?
                .ok_or(RouterError::InvalidTarget)?;
            if sender.bare().as_str() != self.account.as_str()
                || sender.resourcepart() != Some(self.resource.as_ref())
            {
                return Err(RouterError::InvalidTarget);
            }
            let to = view
                .to()
                .map_err(|_| RouterError::InvalidTarget)?
                .ok_or(RouterError::InvalidTarget)?;
            let delivery = if to.bare().as_str() == self.account.as_str() {
                Delivery::Required
            } else {
                Delivery::BestEffort
            };
            (
                DirectedRecipient::new(to),
                to.resourcepart().is_some(),
                delivery,
            )
        };
        self.record_directed_presence(recipient, available).await?;
        let delivered = match (full, available) {
            (true, true) => {
                self.router
                    .deliver_full_guarded(stanza, self.liveness.clone())
                    .await
            }
            (true, false) => self.router.deliver_full(stanza).await,
            (false, _) => {
                self.router
                    .deliver_filtered_presence(
                        stanza,
                        None,
                        allowed,
                        delivery,
                        available.then_some(&self.liveness),
                    )
                    .await
            }
        };
        match delivered {
            Ok(()) | Err(RouterError::NotFound | RouterError::Busy) => Ok(()),
            Err(error) => Err(error),
        }
    }
}

struct RegistrationCleanup<A: ChunkAllocator> {
    links: Links<A>,
    account: AccountKey,
    resource: Box<str>,
    token: u64,
}

impl<A: ChunkAllocator> Drop for RegistrationCleanup<A> {
    fn drop(&mut self) {
        if self
            .links
            .router
            .try_with_shard(self.links.shard, |shard| {
                shard.cleanup(&self.account, &self.resource, self.token)
            })
            .is_none()
        {
            self.links.router.defer_cleanup(
                self.links.shard,
                PendingCleanup {
                    account: self.account.clone(),
                    resource: mem::take(&mut self.resource),
                    token: self.token,
                },
            );
        }
    }
}

impl<A: ChunkAllocator> Drop for Registration<A> {
    fn drop(&mut self) {
        self.alive.store(false, Ordering::Release);
        // SAFETY: Take `links` only once and do not use it again.
        let links = unsafe { mem::ManuallyDrop::take(&mut self.links) };
        let cleanup = RegistrationCleanup {
            links,
            account: self.account.clone(),
            resource: mem::take(&mut self.resource),
            token: self.token,
        };
        if std::thread::panicking() {
            // Waking another task while this thread unwinds aborts the process.
            DEFERRED.with(|deferred| deferred.borrow_mut().push(Box::new(cleanup)));
        } else {
            drop(cleanup);
            release_deferred();
        }
    }
}

thread_local! {
    static DEFERRED: RefCell<Vec<Box<dyn Any>>> = const { RefCell::new(Vec::new()) };
}

/// Deferred registration cleanup must run outside panic unwinding.
pub(crate) fn release_deferred() {
    if std::thread::panicking() {
        return;
    }
    let deferred = DEFERRED.with(|deferred| mem::take(&mut *deferred.borrow_mut()));
    drop(deferred);
}

pub(super) fn validate_resource<A: ChunkAllocator>(
    account: &AccountKey,
    input: &str,
    allocator: A,
) -> Result<Box<str>, RouterError> {
    let mut arena =
        Arena::try_new_in(Default::default(), allocator).map_err(|_| RouterError::Unavailable)?;
    let jid = lonewolf_xmpp::jid::Jid::from_parts_in(
        Some(account.username()),
        account.domain(),
        Some(input),
        &mut arena,
    )
    .map_err(|error| match error {
        JidError::AllocationFailed(_) | JidError::AccessFailed(_) => RouterError::Unavailable,
        _ => RouterError::InvalidResource,
    })?;
    jid.resolve(&arena)
        .map_err(|_| RouterError::Unavailable)?
        .resourcepart()
        .ok_or(RouterError::InvalidResource)
        .map(Into::into)
}

#[cfg(test)]
mod tests;
