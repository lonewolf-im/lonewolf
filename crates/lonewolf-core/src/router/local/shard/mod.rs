// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::mem;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

use async_channel::{Receiver, Sender, TrySendError};
use futures_channel::oneshot;
use futures_util::FutureExt;
use lonewolf_extension::delivery::{BoundResource, SessionId, SessionTag, SessionTags, TagChange};
use lonewolf_extension::muc::{is_about_another, is_not_joined, renamed_to};
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{ArenaRead, ChunkAllocator};
use lonewolf_xmpp::jid::{JidRef, normalize_resourcepart};
use lonewolf_xmpp::stanza::{IqType, MessageType, PresenceType, StanzaRef, StanzaType};
use parking_lot::Mutex as PlMutex;

use super::AvailabilityChange;
#[cfg(test)]
use super::registration::SessionHandle;
use super::registration::{
    DirectedWithdrawal, Links, MailboxEntry, MailboxSender, PresenceChange, Registration,
    ResourceMatch, RetireCause, Retired, SessionLiveness, SharedDirectedWithdrawal, StoredRelease,
    Withdrawal, take_queued,
};
use super::shards::LocalRouterHandle;
#[cfg(test)]
use crate::config::limits::default_max_directed_presence_recipients_per_resource;
use crate::router::blocking_presence::BlockingPresenceSource;
use crate::router::{
    Admitted, MessageTarget, PresenceDelivery, PresenceTarget, RoutedStanza, RouterError,
    RouterState, validate_target,
};

const LAST_UNAVAILABLE_PER_SHARD: usize = 64;

type RetirementTarget = (Box<str>, u64, RetireCause);

/// Whether a presence comes from the account it is addressed to. Only such presence may retire a resource.
fn is_own(view: &StanzaRef<'_, impl ArenaRead>) -> bool {
    matches!(
        (view.from(), view.to()),
        (Ok(Some(from)), Ok(Some(to))) if from.bare() == to.bare()
    )
}

fn mailbox_retire_cause<T>(error: TrySendError<T>) -> RetireCause {
    match error {
        TrySendError::Full(_) => RetireCause::MailboxOverflow,
        TrySendError::Closed(_) => RetireCause::Evicted,
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct DirectedRecipient(Box<str>);

impl From<String> for DirectedRecipient {
    fn from(address: String) -> Self {
        Self(address.into())
    }
}

impl DirectedRecipient {
    pub(crate) fn new(jid: JidRef<'_>) -> Self {
        Self(jid.as_str().into())
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    fn bare(&self) -> &str {
        self.0.split_once('/').map_or(&self.0, |(bare, _)| bare)
    }

    fn matches_prepared(&self, observer: &Self) -> bool {
        self == observer || (!self.0.contains('/') && self.bare() == observer.bare())
    }
}

#[derive(Clone)]
struct DirectedGrant {
    recipient: DirectedRecipient,
    /// The available presences sent to the recipient since the grant was made, less those it refused.
    sent: u32,
}

impl DirectedGrant {
    fn as_str(&self) -> &str {
        self.recipient.as_str()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct PresenceAccess {
    pub(crate) subscribed: bool,
    pub(crate) directed: bool,
}

pub(crate) struct PresenceSource<'a, A: ChunkAllocator> {
    pub(crate) resource: &'a str,
    pub(crate) presence: Option<&'a RoutedStanza<A>>,
    pub(crate) access: PresenceAccess,
}

/// A room's unavailable presence with status 303 renames the occupant and keeps its visit, so the grant moves to the
/// new nickname. Removing it would break a client that changes back to a nickname before the room processes the
/// change away from it: the renewed grant was still present, this unavailable removes it, and the session's end no
/// longer reaches the room.
fn move_grant(grants: &mut Vec<DirectedGrant>, from: &str, room: &str, nick: &str) {
    let Some(index) = grants.iter().position(|grant| grant.as_str() == from) else {
        return;
    };
    let names_nick = |grant: &DirectedGrant| {
        grant
            .as_str()
            .strip_prefix(room)
            .and_then(|rest| rest.strip_prefix('/'))
            == Some(nick)
    };
    if names_nick(&grants[index]) {
        return;
    }
    if grants.iter().any(names_nick) {
        grants.swap_remove(index);
    } else {
        grants[index].recipient = DirectedRecipient(format!("{room}/{nick}").into());
    }
}

fn take_directed<A: ChunkAllocator>(session: &mut Session<A>, token: u64) -> DirectedWithdrawal {
    let mut recipients: Vec<_> = mem::take(&mut session.directed)
        .into_iter()
        .map(|grant| grant.recipient)
        .collect();
    recipients.append(&mut session.blocked.grants);
    DirectedWithdrawal {
        source_token: token,
        recipients,
    }
}

/// Grants a block removed from a session before the session withdrew them from their services.
#[derive(Default)]
pub(super) struct BlockWithdrawals {
    grants: Vec<DirectedRecipient>,
    pub(super) wake: Option<Sender<()>>,
}

struct RetiredPresence<A: ChunkAllocator> {
    resource: Box<str>,
    current: Option<RoutedStanza<A>>,
    directed: Vec<DirectedRecipient>,
}

impl<A: ChunkAllocator> RetiredPresence<A> {
    fn pending(
        resource: &str,
        current: Option<RoutedStanza<A>>,
        directed: &DirectedWithdrawal,
    ) -> Option<Self> {
        (current.is_some() || !directed.recipients.is_empty()).then(|| Self {
            resource: resource.into(),
            current,
            directed: directed.recipients.clone(),
        })
    }
}

pub(super) struct Session<A: ChunkAllocator> {
    token: u64,
    alive: Arc<AtomicBool>,
    outbound: MailboxSender<A>,
    inbound: Receiver<MailboxEntry<A>>,
    pub(super) priority: Option<i8>,
    tags: SessionTags,
    presence: Option<RoutedStanza<A>>,
    unavailable: Option<RoutedStanza<A>>,
    directed: Vec<DirectedGrant>,
    /// What the client's own unavailable presences withdrew, oldest first, until each recipient answers with one of its
    /// own. That answer, such as a room's echo of a leave, must not remove a grant the client renewed before it arrived.
    withdrawn: Vec<DirectedGrant>,
    blocked: BlockWithdrawals,
    retired: oneshot::Sender<Retired<A>>,
}

impl<A: ChunkAllocator> Session<A> {
    /// Bounded like the grants: past the limit, the oldest mark goes and its answer prunes as before.
    fn mark_withdrawn(&mut self, grant: DirectedGrant, limit: NonZeroUsize) {
        if self.withdrawn.len() >= limit.get() {
            self.withdrawn.remove(0);
        }
        self.withdrawn.push(grant);
    }

    /// Takes back the oldest available presence that `sender` can still refuse, because it answers in order. A grant
    /// that a later presence made or renewed stays. A mark goes with its last presence, because a sender that refused
    /// them all does not answer their withdrawal.
    fn take_back_refused(&mut self, sender: &str) {
        while let Some(index) = self
            .withdrawn
            .iter()
            .position(|mark| mark.as_str() == sender)
        {
            let mark = &mut self.withdrawn[index];
            if mark.sent > 1 {
                mark.sent -= 1;
                return;
            }
            if self.withdrawn.remove(index).sent == 1 {
                return;
            }
        }
        if let Some(index) = self
            .directed
            .iter()
            .position(|grant| grant.as_str() == sender)
        {
            let grant = &mut self.directed[index];
            if grant.sent > 1 {
                grant.sent -= 1;
            } else {
                self.directed.swap_remove(index);
            }
        }
    }

    fn accepts_bare_message(&self) -> bool {
        self.alive.load(Ordering::Acquire)
            && !self.outbound.is_closed()
            && self.priority.is_some_and(|priority| priority >= 0)
    }
}

struct LastUnavailable {
    at: SystemTime,
}

pub(super) struct Shard<A: ChunkAllocator> {
    max_directed_presence_recipients_per_resource: NonZeroUsize,
    last_unavailable: VecDeque<(Box<str>, LastUnavailable)>,
    accounts: HashMap<Box<str>, HashMap<Box<str>, Session<A>>>,
    retiring: HashMap<Box<str>, HashMap<u64, RetiredPresence<A>>>,
    session_count: usize,
    next_token: u64,
    pub(super) terminated: bool,
}

impl<A: ChunkAllocator> Shard<A> {
    pub(super) fn session_count(&self) -> usize {
        self.session_count
    }

    #[cfg(test)]
    pub(super) fn counted_sessions(&self) -> usize {
        self.accounts.values().map(HashMap::len).sum()
    }

    pub(super) fn cleanup(&mut self, account: &AccountKey, resource: &str, token: u64) {
        self.remove(account.as_str(), resource, token, RetireCause::Evicted);
        self.finish_presence(account, token);
    }

    fn remove(&mut self, account: &str, resource: &str, token: u64, cause: RetireCause) {
        self.remove_with_targets(account, resource, token, cause, &[]);
    }

    fn remove_batch(&mut self, account: &str, targets: &[RetirementTarget]) {
        for (resource, token, cause) in targets {
            self.remove_with_targets(account, resource, *token, *cause, targets);
        }
    }

    fn remove_with_targets(
        &mut self,
        account: &str,
        resource: &str,
        token: u64,
        cause: RetireCause,
        targets: &[RetirementTarget],
    ) {
        let had_available = self.has_available(account);
        let mut retiring = Vec::new();
        if let Some(sessions) = self.accounts.get_mut(account) {
            let before = sessions.len();
            let mut pending = Vec::new();
            Self::remove_session(
                sessions,
                resource,
                token,
                cause,
                targets,
                &mut pending,
                &mut retiring,
            );
            while let Some((resource, token, cause)) = pending.pop() {
                Self::remove_session(
                    sessions,
                    &resource,
                    token,
                    cause,
                    targets,
                    &mut pending,
                    &mut retiring,
                );
            }
            self.session_count = self.session_count.saturating_sub(before - sessions.len());
            if sessions.is_empty() {
                self.accounts.remove(account);
            }
        }
        if matches!(cause, RetireCause::Evicted | RetireCause::MailboxOverflow)
            && had_available
            && !self.has_available(account)
        {
            self.record_last_unavailable(account);
        }
        for (token, presence) in retiring {
            self.retiring
                .entry(account.into())
                .or_default()
                .insert(token, presence);
        }
    }

    fn remove_session(
        sessions: &mut HashMap<Box<str>, Session<A>>,
        resource: &str,
        token: u64,
        cause: RetireCause,
        targets: &[RetirementTarget],
        pending: &mut Vec<RetirementTarget>,
        retiring: &mut Vec<(u64, RetiredPresence<A>)>,
    ) {
        if sessions
            .get(resource)
            .is_none_or(|session| session.token != token)
        {
            return;
        }
        if let Some(mut session) = sessions.remove(resource) {
            session.alive.store(false, Ordering::Release);
            if let Some(unavailable) = session.unavailable.as_ref() {
                for (recipient_resource, recipient) in sessions.iter() {
                    if recipient.alive.load(Ordering::Acquire)
                        && recipient.priority.is_some()
                        && let Err(error) = recipient
                            .outbound
                            .try_send_own_presence(MailboxEntry::new(unavailable.clone()))
                    {
                        let cause = targets
                            .iter()
                            .find(|(resource, token, _)| {
                                resource == recipient_resource && *token == recipient.token
                            })
                            .map_or_else(|| mailbox_retire_cause(error), |(_, _, cause)| *cause);
                        pending.push((recipient_resource.clone(), recipient.token, cause));
                    }
                }
            }
            let directed = take_directed(&mut session, token);
            let current = session.unavailable.as_ref().and(session.presence);
            if let Some(pending) = RetiredPresence::pending(resource, current, &directed) {
                retiring.push((token, pending));
            }
            // Report retirement before closing the mailbox so the stream can observe its cause.
            let _ = session.retired.send(Retired {
                cause,
                unavailable: session.unavailable,
                directed: SharedDirectedWithdrawal(Arc::new(PlMutex::new(Some(directed)))),
            });
            session.outbound.close();
        }
    }

    pub(super) fn finish_presence(&mut self, account: &AccountKey, token: u64) {
        if let Some(retiring) = self.retiring.get_mut(account.as_str()) {
            retiring.remove(&token);
            if retiring.is_empty() {
                self.retiring.remove(account.as_str());
            }
        }
    }

    fn has_available(&self, account: &str) -> bool {
        self.accounts
            .get(account)
            .is_some_and(|sessions| sessions.values().any(|session| session.priority.is_some()))
    }

    fn record_last_unavailable(&mut self, account: &str) {
        if self
            .last_unavailable
            .iter()
            .any(|(known, _)| known.as_ref() == account)
        {
            return;
        }
        if self.last_unavailable.len() == LAST_UNAVAILABLE_PER_SHARD {
            self.last_unavailable.pop_front();
        }
        self.last_unavailable.push_back((
            account.into(),
            LastUnavailable {
                at: SystemTime::now(),
            },
        ));
    }

    pub(super) fn tag(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
        tag: SessionTag,
    ) -> Result<(), RouterError> {
        let session = self
            .accounts
            .get_mut(account.as_str())
            .and_then(|sessions| sessions.get_mut(resource))
            .ok_or(RouterError::NotFound)?;
        if session.token != token || !session.alive.load(Ordering::Acquire) {
            return Err(RouterError::NotFound);
        }
        session.tags.insert(tag);
        Ok(())
    }

    pub(super) fn change_tag(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
        change: TagChange,
    ) -> Result<Vec<MailboxEntry<A>>, RouterError> {
        let session = self
            .accounts
            .get_mut(account.as_str())
            .and_then(|sessions| sessions.get_mut(resource))
            .ok_or(RouterError::NotFound)?;
        if session.token != token || !session.alive.load(Ordering::Acquire) {
            return Err(RouterError::NotFound);
        }
        match change {
            TagChange::Insert(tag) => session.tags.insert(tag),
            TagChange::Remove(tag) => session.tags.remove(tag),
        }
        Ok(take_queued(&session.inbound))
    }

    pub(super) fn presence(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
        priority: Option<i8>,
        stanza: RoutedStanza<A>,
        unavailable: Option<RoutedStanza<A>>,
    ) -> Result<PresenceChange<A>, RouterError> {
        let had_available = self.has_available(account.as_str());
        let (availability, preceding, siblings) = {
            let sessions = self
                .accounts
                .get(account.as_str())
                .ok_or(RouterError::NotFound)?;
            let source = sessions.get(resource).ok_or(RouterError::NotFound)?;
            if source.token != token || !source.alive.load(Ordering::Acquire) {
                return Err(RouterError::NotFound);
            }
            let availability = AvailabilityChange::between(source.priority, priority);
            let preceding = take_queued(&source.inbound);
            let siblings = if availability.became_available() {
                sessions
                    .values()
                    .filter(|session| session.token != token)
                    .filter_map(|session| session.presence.as_ref())
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            (availability, preceding, siblings)
        };

        let mut failed = Vec::new();
        let limit = self.max_directed_presence_recipients_per_resource;
        let directed;
        {
            let sessions = self
                .accounts
                .get_mut(account.as_str())
                .ok_or(RouterError::NotFound)?;
            let source = sessions.get_mut(resource).ok_or(RouterError::NotFound)?;
            let mut recipients = Vec::new();
            if priority.is_none() {
                recipients.reserve(source.directed.len() + source.blocked.grants.len());
                for grant in mem::take(&mut source.directed) {
                    recipients.push(grant.recipient.clone());
                    source.mark_withdrawn(grant, limit);
                }
                for recipient in mem::take(&mut source.blocked.grants) {
                    recipients.push(recipient.clone());
                    source.mark_withdrawn(DirectedGrant { recipient, sent: 0 }, limit);
                }
            }
            directed = DirectedWithdrawal {
                source_token: token,
                recipients,
            };
            source.priority = priority;
            source.unavailable = unavailable;
            for (recipient_resource, session) in sessions.iter() {
                if session.token != token
                    && session.alive.load(Ordering::Acquire)
                    && session.priority.is_some()
                    && let Err(error) = session
                        .outbound
                        .try_send_own_presence(MailboxEntry::new(stanza.clone()))
                {
                    failed.push((
                        recipient_resource.clone(),
                        session.token,
                        mailbox_retire_cause(error),
                    ));
                }
            }
            if let Some(source) = sessions.get_mut(resource) {
                source.presence = priority.map(|_| stanza);
            }
        }
        self.remove_batch(account.as_str(), &failed);
        if priority.is_some() {
            self.last_unavailable
                .retain(|(known, _)| known.as_ref() != account.as_str());
        } else if had_available && !self.has_available(account.as_str()) {
            self.record_last_unavailable(account.as_str());
        }
        Ok(PresenceChange {
            availability,
            preceding,
            siblings,
            directed,
        })
    }

    pub(super) fn end_presence(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
    ) -> Result<Withdrawal<A>, RouterError> {
        let had_available = self.has_available(account.as_str());
        let sessions = self
            .accounts
            .get_mut(account.as_str())
            .ok_or(RouterError::NotFound)?;
        let source = sessions.get_mut(resource).ok_or(RouterError::NotFound)?;
        if source.token != token || !source.alive.load(Ordering::Acquire) {
            return Err(RouterError::NotFound);
        }
        source.alive.store(false, Ordering::Release);
        source.outbound.close();
        source.priority = None;
        let presence = source.presence.take();
        let unavailable = source.unavailable.take();
        let directed = take_directed(source, token);
        if let Some(stanza) = unavailable.as_ref() {
            let mut failed = Vec::new();
            for (recipient_resource, recipient) in sessions.iter() {
                if recipient.token != token
                    && recipient.alive.load(Ordering::Acquire)
                    && recipient.priority.is_some()
                    && let Err(error) = recipient
                        .outbound
                        .try_send_own_presence(MailboxEntry::new(stanza.clone()))
                {
                    failed.push((
                        recipient_resource.clone(),
                        recipient.token,
                        mailbox_retire_cause(error),
                    ));
                }
            }
            self.remove_batch(account.as_str(), &failed);
        }
        let current = unavailable.as_ref().and(presence);
        if let Some(pending) = RetiredPresence::pending(resource, current, &directed) {
            self.retiring
                .entry(account.as_str().into())
                .or_default()
                .insert(token, pending);
        }
        if had_available && !self.has_available(account.as_str()) {
            self.record_last_unavailable(account.as_str());
        }
        Ok(Withdrawal {
            unavailable,
            directed,
        })
    }

    pub(super) fn replacement_is_available(
        &self,
        account: &AccountKey,
        resource: &str,
        token: u64,
    ) -> bool {
        self.accounts
            .get(account.as_str())
            .and_then(|sessions| sessions.get(resource))
            .is_some_and(|session| {
                session.token != token
                    && session.alive.load(Ordering::Acquire)
                    && session.priority.is_some()
            })
    }

    pub(super) fn record_directed_presence(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
        recipient: DirectedRecipient,
        available: bool,
    ) -> Result<(), RouterError> {
        let source = self
            .accounts
            .get_mut(account.as_str())
            .and_then(|sessions| sessions.get_mut(resource))
            .ok_or(RouterError::NotFound)?;
        if source.token != token
            || !source.alive.load(Ordering::Acquire)
            || source.outbound.is_closed()
        {
            return Err(RouterError::NotFound);
        }
        if recipient.bare() == account.as_str() {
            return Ok(());
        }
        let known = source
            .directed
            .iter()
            .position(|grant| grant.recipient == recipient);
        match (available, known) {
            (true, None) => {
                if source.directed.len() >= self.max_directed_presence_recipients_per_resource.get()
                {
                    return Err(RouterError::DirectedPresenceLimit);
                }
                source.blocked.grants.retain(|grant| *grant != recipient);
                source.directed.push(DirectedGrant { recipient, sent: 1 });
            }
            (true, Some(index)) => {
                source.blocked.grants.retain(|grant| *grant != recipient);
                let grant = &mut source.directed[index];
                grant.sent = grant.sent.saturating_add(1);
            }
            (false, Some(index)) => {
                let grant = source.directed.swap_remove(index);
                source.mark_withdrawn(grant, self.max_directed_presence_recipients_per_resource);
            }
            (false, None) => {
                source.mark_withdrawn(
                    DirectedGrant { recipient, sent: 0 },
                    self.max_directed_presence_recipients_per_resource,
                );
            }
        }
        Ok(())
    }

    pub(super) fn terminate(&mut self) {
        self.terminated = true;
        for sessions in self.accounts.values() {
            for session in sessions.values() {
                session.alive.store(false, Ordering::Release);
            }
        }
        let directed = SharedDirectedWithdrawal(Arc::new(PlMutex::new(None)));
        for (_, sessions) in self.accounts.drain() {
            for (_, session) in sessions {
                let _ = session.retired.send(Retired {
                    cause: RetireCause::RouterStopped,
                    unavailable: None,
                    directed: directed.clone(),
                });
                session.outbound.close();
                while session.inbound.try_recv().is_ok() {}
            }
        }
        self.session_count = 0;
        self.retiring.clear();
        self.last_unavailable.clear();
    }
}

impl<A: ChunkAllocator + Clone> Shard<A> {
    #[cfg(test)]
    fn new() -> Self {
        Self::with_directed_presence_limit(default_max_directed_presence_recipients_per_resource())
    }

    pub(super) fn with_directed_presence_limit(
        max_directed_presence_recipients_per_resource: NonZeroUsize,
    ) -> Self {
        Self {
            max_directed_presence_recipients_per_resource,
            last_unavailable: VecDeque::new(),
            accounts: HashMap::new(),
            retiring: HashMap::new(),
            session_count: 0,
            next_token: 0,
            terminated: false,
        }
    }

    pub(super) fn account_resources(&self, account: &AccountKey) -> Vec<BoundResource> {
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return Vec::new();
        };
        let mut resources = Vec::with_capacity(sessions.len());
        for (resource, session) in sessions {
            if session.alive.load(Ordering::Acquire) && !session.outbound.is_closed() {
                resources.push(BoundResource {
                    resource: resource.clone(),
                    available: session.priority.is_some(),
                });
            }
        }
        resources.sort_unstable_by(|left, right| left.resource.cmp(&right.resource));
        resources
    }

    pub(super) fn resource_match(
        &self,
        account: &AccountKey,
        resource: &str,
    ) -> Option<ResourceMatch> {
        self.accounts
            .get(account.as_str())
            .and_then(|sessions| sessions.get(resource))
            .filter(|session| {
                session.alive.load(Ordering::Acquire) && !session.outbound.is_closed()
            })
            .map(|session| ResourceMatch {
                token: session.token,
            })
    }

    #[cfg(test)]
    pub(super) fn has_directed_grant(
        &self,
        account: &AccountKey,
        resource: &str,
        observer: &DirectedRecipient,
    ) -> bool {
        self.accounts
            .get(account.as_str())
            .and_then(|sessions| sessions.get(resource))
            .is_some_and(|session| {
                session.alive.load(Ordering::Acquire)
                    && !session.outbound.is_closed()
                    && session
                        .directed
                        .iter()
                        .any(|grant| grant.recipient.matches_prepared(observer))
            })
    }

    pub(super) fn register(
        &mut self,
        account: AccountKey,
        requested: Option<Box<str>>,
        limit: NonZeroUsize,
        outbound: Sender<MailboxEntry<A>>,
        inbound: Receiver<MailboxEntry<A>>,
        router: LocalRouterHandle<A>,
    ) -> Result<Registration<A>, RouterError> {
        if router.state() != RouterState::Running {
            return Err(RouterError::Stopped);
        }
        let shard = router.shard_index(account.as_str());
        if let Some(sessions) = self.accounts.get(account.as_str()) {
            let stale: Vec<_> = sessions
                .iter()
                .filter(|(_, session)| {
                    !session.alive.load(Ordering::Acquire) || session.outbound.is_closed()
                })
                .map(|(resource, session)| (resource.clone(), session.token))
                .collect();
            for (resource, token) in stale {
                self.remove(account.as_str(), &resource, token, RetireCause::Evicted);
            }
        }
        let sessions = self.accounts.entry(account.as_str().into()).or_default();
        if sessions.len() >= limit.get() {
            return Err(RouterError::ResourceLimit);
        }
        let token = self
            .next_token
            .checked_add(1)
            .ok_or(RouterError::Unavailable)?;
        self.next_token = token;
        let resource = match requested {
            Some(resource) if !sessions.contains_key(resource.as_ref()) => resource,
            _ => loop {
                let mut random = [0; 16];
                aws_lc_rs::rand::fill(&mut random).map_err(|_| RouterError::Unavailable)?;
                let candidate = format!("lw-{:032x}", u128::from_be_bytes(random)).into_boxed_str();
                if !sessions.contains_key(candidate.as_ref()) {
                    break candidate;
                }
            },
        };
        let (retired, retired_reply) = oneshot::channel();
        let (wake, blocked) = async_channel::bounded(1);
        let alive = Arc::new(AtomicBool::new(true));
        let outbound = MailboxSender::new(
            outbound,
            router.mailbox_budget(),
            Arc::clone(router.metrics()),
        );
        let mailbox = outbound.downgrade();
        sessions.insert(
            resource.clone(),
            Session {
                token,
                alive: Arc::clone(&alive),
                outbound,
                inbound: inbound.clone(),
                priority: None,
                tags: SessionTags::default(),
                presence: None,
                unavailable: None,
                directed: Vec::new(),
                withdrawn: Vec::new(),
                blocked: BlockWithdrawals {
                    wake: Some(wake),
                    ..BlockWithdrawals::default()
                },
                retired,
            },
        );
        self.session_count += 1;
        Ok(Registration {
            account,
            resource,
            token,
            alive,
            links: mem::ManuallyDrop::new(Links {
                retired: retired_reply.shared(),
                inbound,
                blocked,
                mailbox,
                shard,
                router,
            }),
        })
    }

    fn presence_access(
        &self,
        account: &AccountKey,
        resource: Option<&str>,
        observer: &DirectedRecipient,
        subscribed: bool,
        build: &mut impl for<'a> FnMut(
            PresenceSource<'a, A>,
        ) -> Result<Option<RoutedStanza<A>>, RouterError>,
    ) -> Result<Vec<PresenceDelivery<A>>, RouterError> {
        let mut deliveries = Vec::new();
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return Ok(deliveries);
        };
        for (name, session) in sessions {
            if resource.is_some_and(|resource| resource != name.as_ref())
                || !session.alive.load(Ordering::Acquire)
                || session.outbound.is_closed()
            {
                continue;
            }
            let access = PresenceAccess {
                subscribed,
                directed: session
                    .directed
                    .iter()
                    .any(|grant| grant.recipient.matches_prepared(observer)),
            };
            let ordinary_access = subscribed || account.as_str() == observer.bare();
            if !ordinary_access && !access.directed {
                continue;
            }
            let Some(stanza) = build(PresenceSource {
                resource: name,
                presence: session.presence.as_ref(),
                access,
            })?
            else {
                continue;
            };
            let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
            let to = view
                .to()
                .map_err(|_| RouterError::InvalidTarget)?
                .ok_or(RouterError::InvalidTarget)?;
            if to.as_str() != observer.as_str() {
                return Err(RouterError::InvalidTarget);
            }
            deliveries.push(PresenceDelivery {
                stanza,
                source: Some(SessionLiveness(Arc::clone(&session.alive))),
            });
        }
        Ok(deliveries)
    }

    #[cfg(test)]
    pub(super) fn probe(
        &self,
        requester: &SessionHandle<A>,
        request: &RoutedStanza<A>,
        subscribed: bool,
    ) -> Result<Option<RoutedStanza<A>>, RouterError> {
        let observer = request
            .resolve()
            .map_err(|_| RouterError::InvalidTarget)?
            .from()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if !requester.matches(observer) {
            return Err(RouterError::InvalidTarget);
        }
        Ok(requester.enqueue_probe(self.probe_candidates(
            observer,
            request,
            subscribed,
            &requester.router.allocator(),
        )?))
    }

    #[cfg(test)]
    pub(super) fn probe_for(
        &self,
        observer: JidRef<'_>,
        request: &RoutedStanza<A>,
        subscribed: bool,
        allocator: &A,
    ) -> Result<Vec<RoutedStanza<A>>, RouterError> {
        Ok(self
            .probe_candidates(observer, request, subscribed, allocator)?
            .into_iter()
            .map(|delivery| delivery.stanza)
            .collect())
    }

    pub(super) fn probe_candidates(
        &self,
        observer: JidRef<'_>,
        request: &RoutedStanza<A>,
        subscribed: bool,
        allocator: &A,
    ) -> Result<Vec<PresenceDelivery<A>>, RouterError> {
        let view = request.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if view.stanza_type() != StanzaType::Presence(PresenceType::Probe) {
            return Err(RouterError::InvalidTarget);
        }
        let target = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let owner = AccountKey::try_from(target.bare()).map_err(|_| RouterError::InvalidTarget)?;
        let ordinary = subscribed || owner.as_str() == observer.bare().as_str();
        let full = target.resourcepart().is_some();
        let mut build = |source: PresenceSource<'_, A>| {
            if !full && ordinary {
                return source
                    .presence
                    .map(|presence| {
                        crate::router::probe_current(request, presence, allocator.clone())
                    })
                    .transpose();
            }
            if source.presence.is_none() && !source.access.directed && !(full && ordinary) {
                return Ok(None);
            }
            let id = if full && ordinary {
                match source.presence {
                    Some(presence) => presence
                        .resolve()
                        .and_then(|presence| presence.id())
                        .map_err(|_| RouterError::Unavailable)?,
                    None => view.id().map_err(|_| RouterError::InvalidTarget)?,
                }
            } else {
                view.id().map_err(|_| RouterError::InvalidTarget)?
            };
            let from = format!("{}/{}", owner.as_str(), source.resource);
            crate::router::probe_reply(
                request,
                &from,
                PresenceType::Available,
                id,
                None,
                allocator.clone(),
            )
            .map(Some)
        };
        let mut deliveries = self.presence_access(
            &owner,
            target.resourcepart(),
            &DirectedRecipient::new(observer),
            subscribed,
            &mut build,
        )?;
        if deliveries.is_empty() {
            let (from, kind, at) = if ordinary {
                (
                    target.as_str(),
                    PresenceType::Unavailable,
                    if full {
                        None
                    } else {
                        self.last_unavailable
                            .iter()
                            .find(|(account, _)| account.as_ref() == target.bare().as_str())
                            .map(|(_, value)| value.at)
                    },
                )
            } else {
                (target.bare().as_str(), PresenceType::Unsubscribed, None)
            };
            let stanza = crate::router::probe_reply(
                request,
                from,
                kind,
                view.id().map_err(|_| RouterError::InvalidTarget)?,
                at,
                allocator.clone(),
            )?;
            deliveries.push(PresenceDelivery {
                stanza,
                source: None,
            });
        }
        Ok(deliveries)
    }

    pub(super) fn prune_directed(
        &mut self,
        stanza: &RoutedStanza<A>,
        token: Option<u64>,
    ) -> Result<(), RouterError> {
        self.prune_directed_where(stanza, |session| {
            token.is_none_or(|token| session.token == token)
        })
    }

    fn prune_directed_where(
        &mut self,
        stanza: &RoutedStanza<A>,
        select: impl Fn(&Session<A>) -> bool,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if view.stanza_type() != StanzaType::Presence(PresenceType::Unavailable) {
            return Ok(());
        }
        let Some(sender) = view.from().map_err(|_| RouterError::InvalidTarget)? else {
            return Ok(());
        };
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let Some(sessions) = self.accounts.get_mut(to.bare().as_str()) else {
            return Ok(());
        };
        let (renamed, refused) = match sender.resourcepart() {
            Some(_) => {
                // This must use up no mark, because the room's answer to the recipient's own leave can still follow.
                if is_about_another(&view).map_err(|_| RouterError::InvalidTarget)? {
                    return Ok(());
                }
                (
                    renamed_to(&view)
                        .map_err(|_| RouterError::InvalidTarget)?
                        .and_then(|nick| normalize_resourcepart(nick).ok()),
                    is_not_joined(&view).map_err(|_| RouterError::InvalidTarget)?,
                )
            }
            None => (None, false),
        };
        for (resource, session) in sessions {
            if to
                .resourcepart()
                .is_some_and(|target| target != resource.as_ref())
                || !select(session)
                || !session.alive.load(Ordering::Acquire)
            {
                continue;
            }
            match &renamed {
                Some(nick) => move_grant(
                    &mut session.directed,
                    sender.as_str(),
                    sender.bare().as_str(),
                    nick,
                ),
                None if refused => session.take_back_refused(sender.as_str()),
                None => {
                    let answered = match session
                        .withdrawn
                        .iter()
                        .position(|mark| mark.as_str() == sender.as_str())
                    {
                        Some(index) => {
                            session.withdrawn.remove(index);
                            true
                        }
                        None => false,
                    };
                    session.directed.retain(|grant| {
                        if answered && grant.as_str() == sender.as_str() {
                            true
                        } else if sender.resourcepart().is_some() {
                            grant.as_str() != sender.as_str()
                        } else {
                            grant.recipient.bare() != sender.as_str()
                        }
                    });
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn deliver(
        &mut self,
        stanza: RoutedStanza<A>,
        fallback_chat: bool,
        release: Option<StoredRelease<A>>,
    ) -> Result<Admitted, RouterError> {
        self.deliver_with_guard(stanza, fallback_chat, || true, release)
            .map(|result| result.unwrap_or(Admitted::None))
    }

    pub(super) fn deliver_with_guard(
        &mut self,
        stanza: RoutedStanza<A>,
        fallback_chat: bool,
        valid: impl Fn() -> bool,
        release: Option<StoredRelease<A>>,
    ) -> Result<Option<Admitted>, RouterError> {
        self.deliver_full_with_filter(stanza, fallback_chat, valid, release, None)
    }

    pub(super) fn deliver_full_with_filter(
        &mut self,
        stanza: RoutedStanza<A>,
        fallback_chat: bool,
        valid: impl Fn() -> bool,
        release: Option<StoredRelease<A>>,
        allowed: Option<&[SessionId]>,
    ) -> Result<Option<Admitted>, RouterError> {
        if !valid() {
            return Ok(None);
        }
        let mut release = release;
        self.prune_directed(&stanza, None)?;
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let account = to.bare();
        let resource = to.resourcepart().ok_or(RouterError::InvalidTarget)?;
        let account = account.as_str();
        let recipient = self
            .accounts
            .get(account)
            .and_then(|sessions| sessions.get(resource))
            .filter(|session| {
                allowed.is_none_or(|ids| ids.contains(&SessionId::new(session.token)))
            });
        let result = recipient.map(|session| {
            let delivery = if !valid() {
                Ok(None)
            } else if session.alive.load(Ordering::Acquire) {
                session
                    .outbound
                    .try_send(MailboxEntry::with_release(stanza.clone(), release.take()))
                    .map(|()| Some(Admitted::One(SessionId::new(session.token))))
                    .map_err(|error| {
                        let closed = error.is_closed();
                        release = error.into_inner().release;
                        if closed {
                            RouterError::NotFound
                        } else {
                            RouterError::Busy
                        }
                    })
            } else {
                Err(RouterError::NotFound)
            };
            (session.token, delivery)
        });
        if let Some((token, Err(RouterError::NotFound))) = result {
            self.remove(account, resource, token, RetireCause::Evicted);
        }
        match result.map_or(Err(RouterError::NotFound), |(_, result)| result) {
            Err(RouterError::NotFound)
                if fallback_chat
                    && view.stanza_type() == StanzaType::Message(MessageType::Chat) =>
            {
                if valid() {
                    self.deliver_bare_with_filter(stanza, true, release, allowed)
                        .map(Some)
                } else {
                    Ok(None)
                }
            }
            result => result,
        }
    }

    pub(super) fn deliver_iq_request(
        &mut self,
        stanza: RoutedStanza<A>,
        subscribed: bool,
        source: Option<SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        if !matches!(
            view.stanza_type(),
            StanzaType::Iq(IqType::Get | IqType::Set)
        ) {
            return Err(RouterError::InvalidTarget);
        }
        let observer = view
            .from()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let resource = to.resourcepart().ok_or(RouterError::InvalidTarget)?;
        let session = self
            .accounts
            .get(to.bare().as_str())
            .and_then(|sessions| sessions.get(resource))
            .ok_or(RouterError::NotFound)?;
        if !session.alive.load(Ordering::Acquire) || session.outbound.is_closed() {
            let token = session.token;
            self.remove(to.bare().as_str(), resource, token, RetireCause::Evicted);
            return Err(RouterError::NotFound);
        }
        // A grant to one resource admits requests from every resource of its bare JID. Presence sent to a MUC
        // occupant JID reaches every occupant of that room, and their requests come from their own occupant JIDs.
        if !subscribed
            && to.bare() != observer.bare()
            && !session
                .directed
                .iter()
                .any(|grant| grant.recipient.bare() == observer.bare().as_str())
        {
            return Err(RouterError::NotFound);
        }
        self.deliver_with_guard(
            stanza,
            false,
            || source.as_ref().is_none_or(SessionLiveness::is_alive),
            None,
        )
        .map(|_| ())
    }

    #[cfg(test)]
    pub(super) fn deliver_bare(
        &mut self,
        stanza: RoutedStanza<A>,
        allow_full: bool,
        release: Option<StoredRelease<A>>,
    ) -> Result<Admitted, RouterError> {
        self.deliver_bare_with_filter(stanza, allow_full, release, None)
    }

    pub(super) fn deliver_bare_with_filter(
        &mut self,
        stanza: RoutedStanza<A>,
        allow_full: bool,
        release: Option<StoredRelease<A>>,
        allowed: Option<&[SessionId]>,
    ) -> Result<Admitted, RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let sessions = self
            .accounts
            .get(to.bare().as_str())
            .ok_or(match view.stanza_type() {
                StanzaType::Message(
                    MessageType::Normal | MessageType::Chat | MessageType::Headline,
                ) => RouterError::Offline,
                _ => RouterError::NotFound,
            })?;
        if !allow_full && to.resourcepart().is_some() {
            return Err(RouterError::InvalidTarget);
        }
        let filter = |session: &&Session<A>| {
            session.accepts_bare_message()
                && allowed.is_none_or(|ids| ids.contains(&SessionId::new(session.token)))
        };
        let addressed = to
            .resourcepart()
            .and_then(|resource| sessions.get(resource))
            .map(|session| session.token);
        let offline_or_filtered = || {
            if allowed.is_some()
                && sessions.values().any(|session| {
                    Some(session.token) != addressed && session.accepts_bare_message()
                })
            {
                RouterError::NotFound
            } else {
                RouterError::Offline
            }
        };
        match view.stanza_type() {
            StanzaType::Message(MessageType::Normal | MessageType::Chat) => {
                let recipient = sessions
                    .values()
                    .filter(filter)
                    .max_by_key(|session| (session.priority, std::cmp::Reverse(session.token)))
                    .ok_or_else(offline_or_filtered)?;
                enqueue_bare_message(sessions, recipient, stanza, release).map_err(|error| {
                    if allowed.is_some() && error == RouterError::NotFound {
                        offline_or_filtered()
                    } else {
                        error
                    }
                })
            }
            StanzaType::Message(MessageType::Headline) => {
                debug_assert!(release.is_none());
                let mut admitted = Admitted::None;
                let mut busy = false;
                for session in sessions.values().filter(filter) {
                    match session.outbound.try_send(MailboxEntry::new(stanza.clone())) {
                        Ok(()) => {
                            let id = SessionId::new(session.token);
                            match &mut admitted {
                                Admitted::None => admitted = Admitted::One(id),
                                Admitted::One(first) => {
                                    admitted = Admitted::Many(vec![*first, id]);
                                }
                                Admitted::Many(sessions) => sessions.push(id),
                            }
                        }
                        Err(TrySendError::Full(_)) => busy = true,
                        Err(TrySendError::Closed(_)) => {}
                    }
                }
                match admitted {
                    Admitted::None if busy => Err(RouterError::Busy),
                    Admitted::None => Err(offline_or_filtered()),
                    admitted => Ok(admitted),
                }
            }
            _ => Err(RouterError::InvalidTarget),
        }
    }

    pub(super) fn message_targets(
        &self,
        owner: &AccountKey,
        addressed: Option<&str>,
        kind: MessageType,
    ) -> Vec<MessageTarget> {
        let can_route_bare = match addressed {
            None => matches!(
                kind,
                MessageType::Normal | MessageType::Chat | MessageType::Headline
            ),
            Some(_) => kind == MessageType::Chat,
        };
        self.accounts
            .get(owner.as_str())
            .into_iter()
            .flat_map(HashMap::iter)
            .filter_map(|(resource, session)| {
                if !session.alive.load(Ordering::Acquire) || session.outbound.is_closed() {
                    return None;
                }
                let direct = addressed == Some(resource.as_ref());
                let bare = can_route_bare && session.accepts_bare_message();
                (direct || bare || session.tags.contains(SessionTag::Carbons)).then(|| {
                    MessageTarget {
                        resource: resource.clone(),
                        session: SessionId::new(session.token),
                        direct,
                        bare,
                    }
                })
            })
            .collect()
    }

    pub(super) fn presence_targets(&self, account: &AccountKey) -> Vec<PresenceTarget> {
        self.accounts
            .get(account.as_str())
            .into_iter()
            .flat_map(HashMap::iter)
            .filter(|(_, session)| {
                session.alive.load(Ordering::Acquire) && !session.outbound.is_closed()
            })
            .map(|(resource, session)| PresenceTarget {
                resource: resource.clone(),
                session: SessionId::new(session.token),
                available: session.priority.is_some(),
            })
            .collect()
    }

    pub(super) fn blocking_presence_sources(
        &self,
        account: &AccountKey,
        include_retiring: bool,
    ) -> Vec<BlockingPresenceSource<A>> {
        let mut sources: BTreeMap<_, _> = self
            .accounts
            .get(account.as_str())
            .into_iter()
            .flat_map(HashMap::iter)
            .filter(|(_, session)| {
                session.alive.load(Ordering::Acquire)
                    && !session.outbound.is_closed()
                    && (session.presence.is_some() || !session.directed.is_empty())
            })
            .map(|(resource, session)| {
                (
                    resource.as_ref(),
                    BlockingPresenceSource {
                        resource: resource.clone(),
                        current: session.presence.clone(),
                        published: session.presence.is_some(),
                        directed: session
                            .directed
                            .iter()
                            .map(|grant| grant.recipient.clone())
                            .collect(),
                        liveness: Some(SessionLiveness(Arc::clone(&session.alive))),
                    },
                )
            })
            .collect();
        // A later terminal effect can be suppressed by the block that owns this turn.
        if include_retiring && let Some(retiring) = self.retiring.get(account.as_str()) {
            for pending in retiring.values() {
                let source = sources.entry(pending.resource.as_ref()).or_insert_with(|| {
                    BlockingPresenceSource {
                        resource: pending.resource.clone(),
                        current: None,
                        published: false,
                        directed: Vec::new(),
                        liveness: None,
                    }
                });
                source.published |= pending.current.is_some();
                source.directed.extend(pending.directed.iter().cloned());
            }
        }
        sources.into_values().collect()
    }

    pub(super) fn blocking_directed_recipients(
        &self,
        owner: &AccountKey,
        matches: impl Fn(&str) -> bool,
    ) -> Vec<DirectedRecipient> {
        let live = self
            .accounts
            .get(owner.as_str())
            .into_iter()
            .flat_map(HashMap::values)
            .flat_map(|session| &session.directed)
            .map(|grant| &grant.recipient);
        let retiring = self
            .retiring
            .get(owner.as_str())
            .into_iter()
            .flat_map(|retiring| retiring.values())
            .flat_map(|session| &session.directed);
        live.chain(retiring)
            .filter(|recipient| matches(recipient.as_str()))
            .cloned()
            .collect()
    }

    pub(super) fn withdraw_directed_by_block(
        &mut self,
        owner: &AccountKey,
        matches: impl Fn(&str) -> bool,
    ) {
        for session in self
            .accounts
            .get_mut(owner.as_str())
            .into_iter()
            .flat_map(HashMap::values_mut)
            .filter(|session| session.alive.load(Ordering::Acquire))
        {
            let before = session.blocked.grants.len();
            session.blocked.grants.extend(
                session
                    .directed
                    .extract_if(.., |grant| matches(grant.as_str()))
                    .map(|grant| grant.recipient),
            );
            if session.blocked.grants.len() > before
                && let Some(wake) = &session.blocked.wake
            {
                let _ = wake.try_send(());
            }
        }
    }

    pub(super) fn blocked_withdrawals(
        &self,
        account: &AccountKey,
        resource: &str,
        token: u64,
    ) -> Result<Vec<DirectedRecipient>, RouterError> {
        let session = self.live_session(account, resource, token)?;
        Ok(session.blocked.grants.clone())
    }

    pub(super) fn acknowledge_blocked_withdrawal(
        &mut self,
        account: &AccountKey,
        resource: &str,
        token: u64,
        recipient: &DirectedRecipient,
    ) {
        if let Some(session) = self
            .accounts
            .get_mut(account.as_str())
            .and_then(|sessions| sessions.get_mut(resource))
            .filter(|session| session.token == token)
        {
            session.blocked.grants.retain(|grant| grant != recipient);
        }
    }

    fn live_session(
        &self,
        account: &AccountKey,
        resource: &str,
        token: u64,
    ) -> Result<&Session<A>, RouterError> {
        self.accounts
            .get(account.as_str())
            .and_then(|sessions| sessions.get(resource))
            .filter(|session| session.token == token && session.alive.load(Ordering::Acquire))
            .ok_or(RouterError::NotFound)
    }

    pub(super) fn deliver_blocking_presence(
        &mut self,
        stanza: RoutedStanza<A>,
        target: SessionId,
        require_available: bool,
        source: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        let own = is_own(&view);
        let account = to.bare();
        let resource = to.resourcepart().ok_or(RouterError::InvalidTarget)?;
        let session = self
            .accounts
            .get(account.as_str())
            .and_then(|sessions| sessions.get(resource))
            .filter(|session| {
                session.token == target.get() && (!require_available || session.priority.is_some())
            })
            .ok_or(RouterError::NotFound)?;
        if source.is_some_and(|session| !session.is_alive()) {
            return Err(RouterError::NotFound);
        }
        let cause = if session.alive.load(Ordering::Acquire) {
            let entry = MailboxEntry::new(stanza.clone());
            let sent = if own {
                session.outbound.try_send_own_presence(entry)
            } else {
                session.outbound.try_send_droppable(entry)
            };
            match sent {
                Ok(()) => return Ok(()),
                Err(error) => mailbox_retire_cause(error),
            }
        } else {
            RetireCause::Evicted
        };
        self.remove(account.as_str(), resource, target.get(), cause);
        match cause {
            RetireCause::MailboxOverflow => Err(RouterError::Busy),
            _ => Err(RouterError::NotFound),
        }
    }

    pub(super) fn deliver_filtered_presence(
        &mut self,
        stanza: RoutedStanza<A>,
        tag: Option<SessionTag>,
        allowed: Option<&[SessionId]>,
        valid: impl Fn() -> bool,
    ) -> Result<(), RouterError> {
        self.deliver_presence_where_with_guard(
            stanza,
            |session| {
                tag.map_or_else(
                    || session.priority.is_some(),
                    |tag| session.tags.contains(tag),
                )
            },
            valid,
            allowed,
        )
    }

    pub(super) fn deliver_presence(
        &mut self,
        stanza: RoutedStanza<A>,
        source: Option<&SessionLiveness>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if to.resourcepart().is_some()
            || !matches!(
                view.stanza_type(),
                StanzaType::Presence(
                    PresenceType::Available
                        | PresenceType::Unavailable
                        | PresenceType::Subscribe
                        | PresenceType::Subscribed
                        | PresenceType::Unsubscribe
                        | PresenceType::Unsubscribed
                )
            )
        {
            return Err(RouterError::InvalidTarget);
        }
        self.deliver_presence_where_with_guard(
            stanza,
            |session| session.priority.is_some(),
            || source.is_none_or(SessionLiveness::is_alive),
            None,
        )
    }

    pub(super) fn deliver_subscription_presence(
        &mut self,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if to.localpart().is_none()
            || !matches!(
                view.stanza_type(),
                StanzaType::Presence(
                    PresenceType::Subscribe
                        | PresenceType::Subscribed
                        | PresenceType::Unsubscribe
                        | PresenceType::Unsubscribed
                )
            )
        {
            return Err(RouterError::InvalidTarget);
        }
        self.deliver_presence_where(stanza, |session| session.priority.is_some())
    }

    pub(super) fn deliver_presence_to_tagged(
        &mut self,
        tag: SessionTag,
        stanza: RoutedStanza<A>,
    ) -> Result<(), RouterError> {
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let to = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?;
        if to.resourcepart().is_some() || !matches!(view.stanza_type(), StanzaType::Presence(_)) {
            return Err(RouterError::InvalidTarget);
        }
        match self.deliver_presence_where(stanza, |session| session.tags.contains(tag)) {
            Ok(()) | Err(RouterError::NotFound | RouterError::Busy) => Ok(()),
            Err(error) => Err(error),
        }
    }

    pub(super) fn deliver_presence_where(
        &mut self,
        stanza: RoutedStanza<A>,
        select: impl Fn(&Session<A>) -> bool,
    ) -> Result<(), RouterError> {
        self.deliver_presence_where_with_guard(stanza, select, || true, None)
    }

    fn deliver_presence_where_with_guard(
        &mut self,
        stanza: RoutedStanza<A>,
        select: impl Fn(&Session<A>) -> bool,
        valid: impl Fn() -> bool,
        allowed: Option<&[SessionId]>,
    ) -> Result<(), RouterError> {
        if !valid() {
            return Err(RouterError::NotFound);
        }
        self.prune_directed_where(&stanza, |session| {
            allowed.is_none_or(|tokens| tokens.contains(&SessionId::new(session.token)))
        })?;
        let view = stanza.resolve().map_err(|_| RouterError::InvalidTarget)?;
        let account = view
            .to()
            .map_err(|_| RouterError::InvalidTarget)?
            .ok_or(RouterError::InvalidTarget)?
            .bare()
            .as_str();
        let own = is_own(&view);
        let sessions = self.accounts.get(account).ok_or(RouterError::NotFound)?;
        let mut delivered = false;
        let mut busy = false;
        let mut failed = Vec::new();
        for (resource, session) in sessions {
            if !select(session)
                || allowed.is_some_and(|tokens| !tokens.contains(&SessionId::new(session.token)))
            {
                continue;
            }
            if !session.alive.load(Ordering::Acquire) || session.outbound.is_closed() {
                failed.push((resource.clone(), session.token, RetireCause::Evicted));
                continue;
            }
            if !valid() {
                continue;
            }
            let entry = MailboxEntry::new(stanza.clone());
            let sent = if own {
                session.outbound.try_send_own_presence(entry)
            } else {
                session.outbound.try_send_droppable(entry)
            };
            match sent {
                Ok(()) => delivered = true,
                Err(TrySendError::Full(_)) => {
                    busy = true;
                    failed.push((
                        resource.clone(),
                        session.token,
                        RetireCause::MailboxOverflow,
                    ));
                }
                Err(TrySendError::Closed(_)) => {
                    failed.push((resource.clone(), session.token, RetireCause::Evicted));
                }
            }
        }
        self.remove_batch(account, &failed);
        if delivered {
            Ok(())
        } else if busy {
            Err(RouterError::Busy)
        } else {
            Err(RouterError::NotFound)
        }
    }

    fn present_sessions(&self, account: &AccountKey) -> impl Iterator<Item = &Session<A>> {
        self.accounts
            .get(account.as_str())
            .into_iter()
            .flat_map(|sessions| sessions.values())
            .filter(|session| session.alive.load(Ordering::Acquire))
    }

    pub(super) fn presence_snapshot(&self, account: &AccountKey) -> Vec<PresenceDelivery<A>> {
        self.present_sessions(account)
            .filter(|session| !session.outbound.is_closed())
            .filter_map(|session| {
                Some(PresenceDelivery {
                    stanza: session.presence.clone()?,
                    source: Some(SessionLiveness(Arc::clone(&session.alive))),
                })
            })
            .collect()
    }

    pub(super) fn withdrawal_snapshot(&self, account: &AccountKey) -> Vec<RoutedStanza<A>> {
        let mut snapshot = self
            .present_sessions(account)
            .filter_map(|session| session.presence.clone())
            .collect::<Vec<_>>();
        if let Some(retiring) = self.retiring.get(account.as_str()) {
            for (token, presence) in retiring {
                let replaced = self
                    .accounts
                    .get(account.as_str())
                    .and_then(|sessions| sessions.get(presence.resource.as_ref()))
                    .is_some_and(|session| {
                        session.token != *token
                            && session.alive.load(Ordering::Acquire)
                            && session.presence.is_some()
                    });
                if !replaced && let Some(stanza) = &presence.current {
                    snapshot.push(stanza.clone());
                }
            }
        }
        snapshot
    }

    pub(super) fn retire_tagged(&mut self, account: &AccountKey, tag: SessionTag) {
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return;
        };
        let failed = sessions
            .iter()
            .filter(|(_, session)| session.tags.contains(tag))
            .map(|(resource, session)| (resource.clone(), session.token, RetireCause::Evicted))
            .collect::<Vec<_>>();
        self.remove_batch(account.as_str(), &failed);
    }

    pub(super) fn tagged_sessions(
        &self,
        account: &AccountKey,
        tag: SessionTag,
        holders: &[SessionId],
    ) -> Vec<(Box<str>, u64)> {
        let mut targets: Vec<_> = self
            .accounts
            .get(account.as_str())
            .into_iter()
            .flat_map(|sessions| sessions.iter())
            .filter(|(_, session)| {
                session.tags.contains(tag)
                    && !holders.contains(&SessionId::new(session.token))
                    && session.alive.load(Ordering::Acquire)
                    && !session.outbound.is_closed()
            })
            .map(|(resource, session)| (resource.clone(), session.token))
            .collect();
        targets.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        targets
    }

    pub(super) fn deliver_copies(
        &mut self,
        account: &AccountKey,
        tag: SessionTag,
        copies: Vec<(Box<str>, u64, RoutedStanza<A>)>,
    ) {
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return;
        };
        let mut failed = Vec::new();
        for (resource, token, stanza) in copies {
            let Some(session) = sessions.get(resource.as_ref()) else {
                continue;
            };
            if session.token != token || !session.tags.contains(tag) {
                continue;
            }
            if !session.alive.load(Ordering::Acquire) || session.outbound.is_closed() {
                failed.push((resource, token, RetireCause::Evicted));
            } else if let Err(error) = session
                .outbound
                .try_send_droppable(MailboxEntry::new(stanza))
            {
                failed.push((resource, token, mailbox_retire_cause(error)));
            }
        }
        self.remove_batch(account.as_str(), &failed);
    }

    pub(super) fn deliver_to_tagged(
        &mut self,
        account: &AccountKey,
        tag: SessionTag,
        build: &mut impl FnMut(&str) -> Result<RoutedStanza<A>, RouterError>,
    ) -> Result<(), RouterError> {
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return Ok(());
        };
        if sessions.values().all(|session| !session.tags.contains(tag)) {
            return Ok(());
        }
        let max_resource_len = sessions
            .keys()
            .map(|resource| resource.len())
            .max()
            .unwrap_or(0);
        let mut full_jid = String::with_capacity(account.as_str().len() + 1 + max_resource_len);
        let mut deliveries = Vec::with_capacity(sessions.len());
        let mut failed = Vec::new();
        let mut build_error = None;
        for (resource, session) in sessions {
            if !session.tags.contains(tag) {
                continue;
            }
            if !session.alive.load(Ordering::Acquire) || session.outbound.is_closed() {
                failed.push((resource.clone(), session.token, RetireCause::Evicted));
                continue;
            }
            full_jid.clear();
            full_jid.push_str(account.as_str());
            full_jid.push('/');
            full_jid.push_str(resource);
            let stanza = match build(&full_jid).and_then(|stanza| {
                validate_target(&stanza, &full_jid)?;
                Ok(stanza)
            }) {
                Ok(stanza) => stanza,
                Err(error) => {
                    build_error = Some(error);
                    break;
                }
            };
            deliveries.push((resource.clone(), session.token, stanza));
        }
        if let Some(error) = build_error {
            self.retire_tagged(account, tag);
            return Err(error);
        }
        if let Some(sessions) = self.accounts.get(account.as_str()) {
            for (resource, token, stanza) in deliveries {
                let Some(session) = sessions.get(resource.as_ref()) else {
                    continue;
                };
                if session.token != token {
                    continue;
                }
                if !session.alive.load(Ordering::Acquire) {
                    failed.push((resource, token, RetireCause::Evicted));
                } else if let Err(error) = session
                    .outbound
                    .try_send_stateful(MailboxEntry::new(stanza))
                {
                    failed.push((resource, token, mailbox_retire_cause(error)));
                }
            }
        }
        self.remove_batch(account.as_str(), &failed);
        Ok(())
    }

    pub(super) fn retire_account(&mut self, account: &AccountKey) {
        self.last_unavailable
            .retain(|(known, _)| known.as_ref() != account.as_str());
        let Some(sessions) = self.accounts.get(account.as_str()) else {
            return;
        };
        let bound: Vec<_> = sessions
            .iter()
            .map(|(resource, session)| {
                (resource.clone(), session.token, RetireCause::AccountDeleted)
            })
            .collect();
        self.remove_batch(account.as_str(), &bound);
    }
}

fn mailbox_error<T>(error: TrySendError<T>) -> RouterError {
    match error {
        TrySendError::Full(_) => RouterError::Busy,
        TrySendError::Closed(_) => RouterError::NotFound,
    }
}

fn enqueue_bare_message<A: ChunkAllocator>(
    sessions: &HashMap<Box<str>, Session<A>>,
    recipient: &Session<A>,
    stanza: RoutedStanza<A>,
    release: Option<StoredRelease<A>>,
) -> Result<Admitted, RouterError> {
    match recipient
        .outbound
        .try_send(MailboxEntry::with_release(stanza, release))
    {
        Err(TrySendError::Closed(_)) if !sessions.values().any(Session::accepts_bare_message) => {
            Err(RouterError::Offline)
        }
        result => result
            .map(|()| Admitted::One(SessionId::new(recipient.token)))
            .map_err(mailbox_error),
    }
}

#[cfg(test)]
mod tests;
