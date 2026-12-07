// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use async_channel::Receiver;
use lonewolf_util::arena::ChunkAllocator;

use super::registry::Retirement;
use super::{Command, CommandKind, NO_VISIT, Outcome, Output, Render, Room, Source};
use crate::muc::Limits;
use crate::service::{Sent, ServiceSender};

pub(super) const YIELD_EVERY: usize = 32;

pub(super) struct Actor<A: ChunkAllocator> {
    pub(super) domain: Arc<str>,
    pub(super) room_jid: Arc<str>,
    pub(super) mailbox: Receiver<Command<A>>,
    pub(super) room: Room,
    pub(super) sender: Arc<dyn ServiceSender<A>>,
    pub(super) limits: Limits,
    pub(super) render: Arc<dyn Render<A>>,
    pub(super) retirement: Retirement<A>,
    pub(super) buffer: Vec<Box<dyn Source<A>>>,
    /// Recipients that a send found gone, with the visit number the stanza was built for.
    pub(super) lost: Vec<(Arc<str>, u64)>,
    /// Visits that a send found gone during this step, which get no further stanza.
    pub(super) gone: HashSet<u64>,
    pub(super) unyielded: usize,
}

impl<A: ChunkAllocator> Drop for Actor<A> {
    /// Releases what is still queued, because a closed mailbox keeps its commands until every sender is gone.
    fn drop(&mut self) {
        self.mailbox.close();
        while self.mailbox.try_recv().is_ok() {}
    }
}

/// Sends every stanza of one command before it takes the next, so the room queue is the only backpressure.
pub(super) async fn run<A: ChunkAllocator>(mut actor: Actor<A>) {
    while let Ok(command) = actor.mailbox.recv().await {
        actor.step(command).await;
        if actor.room.is_vacant() && actor.retirement.retire(&actor.mailbox) {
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
    /// Each lost recipient either removes its visit or is ignored as stale, so the removals end.
    async fn step(&mut self, command: Command<A>) {
        self.apply(command).await;
        while let Some((real, visit)) = self.lost.pop() {
            let removal = Command {
                request: None,
                kind: CommandKind::Undeliverable { real, visit },
                charge: None,
            };
            self.apply(removal).await;
        }
        self.gone.clear();
    }

    async fn apply(&mut self, command: Command<A>) {
        let wall = self.sender.wall_now();
        let Outcome {
            change,
            occupants,
            output,
        } = self.room.apply(command, &self.limits, wall);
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
        if output.reply.is_none() && output.event.is_none() {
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
