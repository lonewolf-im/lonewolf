// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::{Instant, SystemTime};

use async_channel::Receiver;
use futures_util::future::Either;
use lonewolf_storage::muc::MucRoomError;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_util::race::race;

use super::facts::Facts;
use super::forgotten::{Condemnations, Condemned, Verdict};
use super::registry::{Retirement, creator_key_of, creator_quota};
use super::senders::InvitationSenders;
use super::store::StoreError;
use super::{
    Command, CommandKind, NO_VISIT, Outcome, Output, Render, Reply, Room, RoomStore, RoomWrite,
    Source,
};
use crate::ExtensionFuture;
use crate::muc::Limits;
use crate::muc::metrics::{MucMetrics, RefusalReason};
use crate::service::{Sent, ServiceSender};

pub(super) const YIELD_EVERY: usize = 32;

pub(super) struct Actor<A: ChunkAllocator> {
    pub(super) domain: Arc<str>,
    pub(super) room_jid: Arc<str>,
    pub(super) mailbox: Receiver<Command<A>>,
    pub(super) room: Room,
    pub(super) sender: Arc<dyn ServiceSender<A>>,
    pub(super) store: Arc<dyn RoomStore>,
    pub(super) limits: Limits,
    pub(super) invitation_senders: Arc<InvitationSenders>,
    pub(super) render: Arc<dyn Render<A>>,
    pub(super) metrics: Arc<MucMetrics>,
    pub(super) retirement: Retirement<A>,
    /// What this actor handles before its next command.
    pub(super) condemned: Arc<Condemned>,
    pub(super) facts: Arc<Facts>,
    pub(super) buffer: Vec<Box<dyn Source<A>>>,
    /// Recipients that a send found gone, with the visit number the stanza was built for.
    pub(super) lost: Vec<(Arc<str>, u64)>,
    /// Visits that a send found gone during this step, which get no further stanza.
    pub(super) gone: HashSet<u64>,
    pub(super) unyielded: usize,
}

impl<A: ChunkAllocator> Drop for Actor<A> {
    /// Releases what is still queued, because a closed mailbox keeps its commands until every sender is gone.
    /// Unlists the room first, so that a room created after the close is never unlisted by this one.
    fn drop(&mut self) {
        self.room.unlist();
        self.mailbox.close();
        self.condemned.close();
        while self.mailbox.try_recv().is_ok() {}
    }
}

/// Sends every stanza of one command before it takes the next, so the room queue is the only backpressure.
/// While forwarded requests wait for answers, it also wakes at the earliest deadline to fail the expired ones.
pub(super) async fn run<A: ChunkAllocator>(mut actor: Actor<A>) {
    let sender = Arc::clone(&actor.sender);
    // Kept while the earliest deadline stays the same, so a command does not rearm the timer.
    let mut timer: Option<(Instant, ExtensionFuture<'_, ()>)> = None;
    loop {
        let woken = match actor.room.next_deadline() {
            None => {
                timer = None;
                Either::Left(actor.mailbox.recv().await)
            }
            // The race below prefers a waiting command, so a steady backlog would otherwise hold off every expiry.
            Some(deadline) if deadline <= sender.now() => {
                timer = None;
                Either::Right(())
            }
            Some(deadline) => {
                let mut sleep = match timer.take() {
                    Some((armed, sleep)) if armed == deadline => sleep,
                    _ => sender.sleep_until(deadline),
                };
                let woken = race(actor.mailbox.recv(), sleep.as_mut()).await;
                if matches!(woken, Either::Left(_)) {
                    timer = Some((deadline, sleep));
                }
                woken
            }
        };
        let closed = match woken {
            Either::Left(Ok(command)) => actor.step(command).await,
            Either::Left(Err(_)) => return,
            Either::Right(()) => actor.expire().await,
        };
        if closed {
            return;
        }
        if actor.room.is_vacant()
            && actor
                .retirement
                .retire(&actor.mailbox, &mut actor.room, sender.now())
        {
            return;
        }
    }
}

async fn yield_to_runtime() {
    let mut yielded = false;
    poll_fn(|context| {
        if std::mem::replace(&mut yielded, true) {
            Poll::Ready(())
        } else {
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

impl<A: ChunkAllocator> Actor<A> {
    /// Stores the change a command makes before it applies, so that the room confirms only what a restart restores.
    /// A failed write leaves the room unchanged, except that it starts the interval of a write that the room limits per
    /// user. The write and the command read the same clocks, so that they agree on what the command changes. Returns
    /// whether the room closed, which drops the command.
    async fn step(&mut self, command: Command<A>) -> bool {
        if self.end_if_condemned().await {
            return true;
        }
        let (wall, now) = (self.sender.wall_now(), self.sender.now());
        let granted =
            self.room
                .take_invitations(&command, &self.limits, &self.invitation_senders, now);
        if let Some(write) = self
            .room
            .pending_write(&command, &self.limits, granted, wall, now)
            && let Err(error) = self.write(write).await
        {
            tracing::error!(
                service_domain = &*self.domain,
                room_jid = &*self.room_jid,
                error_kind = store_error_kind(&error),
                "room storage write failed"
            );
            self.room.note_failed_write(&command, now);
            let output = self.room.refuse(command, Reply::StorageFailed);
            self.deliver(output).await;
        } else {
            self.apply(command, granted, wall, now).await;
        }
        self.settle().await;
        false
    }

    async fn write(&self, write: RoomWrite) -> Result<(), StoreError> {
        let room = self.room.id();
        match write {
            RoomWrite::Put { record, lists } => self.store.put(room, &record, lists.as_ref()).await,
            RoomWrite::Affiliations { put, delete } => {
                self.store.put_affiliations(room, &put, &delete).await
            }
            RoomWrite::Delete => Ok(self.store.delete(room).await.map(|_| ())?),
        }
    }

    /// Handles what the room was told from outside its queue, and then closes the room when the server stops. Returns
    /// whether the room closed.
    async fn end_if_condemned(&mut self) -> bool {
        let Condemnations {
            accounts,
            operators,
            closing,
        } = self.condemned.take();
        if !accounts.is_empty() || !operators.is_empty() {
            self.end_or_forget(&accounts, operators).await;
        }
        if closing.is_empty() {
            return false;
        }
        self.close().await;
        true
    }

    /// Ends the room when the operator condemned it or deleted accounts are all its owners, with the first reason an
    /// operator gave and no reply, and otherwise removes the affiliations and remembered roles of deleted accounts and
    /// moves the room off a deleted holder. A failed delete or store does not keep the room, an owner or an
    /// affiliation, because the deletion that asked for it already committed. Operators are answered only after the
    /// notices are handed over.
    async fn end_or_forget(&mut self, accounts: &[Box<str>], mut operators: Vec<Verdict>) {
        let by_operator = !operators.is_empty() && !self.room.is_absent();
        let by_owner = self.room.is_owned_only_by_any(accounts);
        if by_operator || by_owner {
            // Repeats an earlier delete on purpose: a store that committed after its fence dropped wrote the record
            // back.
            if self.room.is_persistent()
                && let Err(error) = self.store.delete(self.room.id()).await
            {
                tracing::error!(
                    service_domain = &*self.domain,
                    room = self.room.id(),
                    outcome = "delete_failed",
                    error_kind = room_error_kind(&error),
                    "room record not unstored"
                );
            }
            let reason = operators
                .iter_mut()
                .find_map(|verdict| verdict.reason.take());
            let output = self.room.end_unanswered(reason);
            self.facts.publish(&self.room);
            if by_operator {
                tracing::info!(
                    service_domain = &*self.domain,
                    room = self.room.id(),
                    outcome = "destroyed",
                    "room destroyed by the operator"
                );
            } else {
                tracing::info!(
                    service_domain = &*self.domain,
                    room = self.room.id(),
                    outcome = "destroyed",
                    "room of a deleted account ended"
                );
            }
            self.deliver(output).await;
        } else if !accounts.is_empty() {
            self.forget_accounts(accounts).await;
        }
        for verdict in operators {
            verdict.done.try_send(by_operator).ok();
        }
    }

    /// Removes deleted accounts that do not own the room alone, and moves the room off a deleted holder.
    async fn forget_accounts(&mut self, accounts: &[Box<str>]) {
        let named = self.room.names_any(accounts);
        for account in accounts {
            // Repeats the deletion's own removal on purpose: a store that committed after its fence dropped wrote
            // the entry back.
            if self.room.is_persistent()
                && self.room.lists(account)
                && let Err(error) = self.store.delete_affiliation(self.room.id(), account).await
            {
                tracing::error!(
                    service_domain = &*self.domain,
                    room = self.room.id(),
                    outcome = "delete_failed",
                    error_kind = room_error_kind(&error),
                    "room affiliation not unstored"
                );
            }
        }
        let output = self.room.forget_accounts(accounts);
        if named {
            self.retirement.move_to(self.room.holder());
        }
        // Stores the record again on purpose: a store that committed after its fence dropped wrote the old owners
        // back.
        if named
            && let Some(write) = self.room.record_write()
            && let Err(error) = self.write(write).await
        {
            tracing::error!(
                service_domain = &*self.domain,
                room = self.room.id(),
                outcome = "store_failed",
                error_kind = store_error_kind(&error),
                "room record not stored"
            );
        }
        self.facts.publish(&self.room);
        self.deliver(output).await;
    }

    async fn expire(&mut self) -> bool {
        if self.end_if_condemned().await {
            return true;
        }
        let output = self.room.expire(self.sender.now());
        if let Some(lapsed) = &output.lapsed {
            tracing::debug!(
                service_domain = &*self.domain,
                room_jid = &*self.room_jid,
                expired = lapsed.entries.len(),
                "forwarded requests expired"
            );
        }
        self.deliver(output).await;
        self.settle().await;
        false
    }

    /// Tells every visit that the server stops and leaves the room as a restart finds it, without storing anything.
    /// Drops the commands still queued, so that no join fills the room again.
    async fn close(&mut self) {
        let visits = self.room.occupants();
        let output = self.room.close();
        self.facts.publish(&self.room);
        tracing::debug!(
            service_domain = &*self.domain,
            room_jid = &*self.room_jid,
            visits,
            outcome = "closed",
            "room closed for a server stop"
        );
        self.deliver(output).await;
        while !self
            .retirement
            .retire(&self.mailbox, &mut self.room, self.sender.now())
        {
            while self.mailbox.try_recv().is_ok() {}
        }
    }

    /// Each lost recipient either removes its visit or is ignored as stale, so the removals end.
    async fn settle(&mut self) {
        while let Some((real, visit)) = self.lost.pop() {
            let removal = Command {
                request: None,
                real,
                kind: CommandKind::Undeliverable { visit },
                charge: None,
            };
            self.apply(removal, 0, self.sender.wall_now(), self.sender.now())
                .await;
        }
        self.gone.clear();
    }

    async fn apply(&mut self, command: Command<A>, granted: usize, wall: SystemTime, now: Instant) {
        // A join that recreates a room in a running actor takes the room's place from the previous creator, under its
        // own quota, as a creating join through the registry does. Otherwise the previous creator would pay for a room
        // it no longer owns.
        if self.room.is_absent()
            && let CommandKind::Join { remote, .. } = &command.kind
            && !self.retirement.rekey(
                creator_key_of(&command.real, *remote),
                creator_quota(&self.limits),
            )
        {
            tracing::debug!(
                service_domain = &*self.domain,
                room_jid = &*self.room_jid,
                outcome = "quota_exhausted",
                "room command refused"
            );
            self.metrics.command_refused(RefusalReason::RoomLimit);
            let output = self.room.refuse(command, Reply::ResourceConstraint);
            self.deliver(output).await;
            return;
        }
        let Outcome {
            change,
            occupants,
            output,
        } = self.room.apply(command, &self.limits, granted, wall, now);
        self.facts.publish(&self.room);
        tracing::debug!(
            service_domain = &*self.domain,
            room_jid = &*self.room_jid,
            outcome = ?change,
            occupants,
            "room command applied"
        );
        self.deliver(output).await;
    }

    async fn deliver(&mut self, output: Output<A>) {
        if output.is_empty() {
            return;
        }
        let mut buffer = std::mem::take(&mut self.buffer);
        self.render
            .sources(&self.room_jid, &self.sender, output, &mut buffer);
        for mut source in buffer.drain(..) {
            while let Some(next) = source.next(&self.gone) {
                let Ok(outgoing) = next else {
                    tracing::debug!(
                        service_domain = &*self.domain,
                        room_jid = &*self.room_jid,
                        outcome = "build_failed",
                        "room stanza dropped"
                    );
                    continue;
                };
                if self.gone.contains(&outgoing.visit) {
                    continue;
                }
                let sent = self.sender.send(outgoing.stanza).await;
                // Counts stanzas, not commands, so a broadcast to a large room lets the sessions on this worker drain.
                self.unyielded += 1;
                if self.unyielded >= YIELD_EVERY {
                    self.unyielded = 0;
                    yield_to_runtime().await;
                }
                if matches!(sent, Sent::Gone | Sent::Unroutable) {
                    if outgoing.visit != NO_VISIT {
                        self.gone.insert(outgoing.visit);
                        self.lost.push((outgoing.recipient, outgoing.visit));
                    }
                    if source.single_recipient() {
                        break;
                    }
                }
            }
        }
        self.buffer = buffer;
    }
}

fn store_error_kind(error: &StoreError) -> &'static str {
    match error {
        StoreError::AccountForgotten => "account_forgotten",
        StoreError::RoomDestroyed => "room_destroyed",
        StoreError::Room(error) => room_error_kind(error),
    }
}

fn room_error_kind(error: &MucRoomError) -> &'static str {
    match error {
        MucRoomError::TooLarge => "too_large",
        MucRoomError::Storage(error) => error.kind().as_str(),
    }
}
