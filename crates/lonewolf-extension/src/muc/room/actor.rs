// SPDX-License-Identifier: Apache-2.0

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;

use async_channel::Receiver;
use lonewolf_util::arena::ChunkAllocator;

use super::registry::Retirement;
use super::{Command, Outcome, Render, Room, Sourced};
use crate::muc::Limits;
use crate::service::FanOut;

pub(super) const YIELD_EVERY: usize = 32;

pub(super) struct Actor<A: ChunkAllocator> {
    pub(super) domain: Arc<str>,
    pub(super) room_jid: Arc<str>,
    pub(super) mailbox: Receiver<Command<A>>,
    pub(super) room: Room,
    pub(super) fan_out: Arc<dyn FanOut<A>>,
    pub(super) limits: Limits,
    pub(super) render: Arc<dyn Render<A>>,
    pub(super) retirement: Retirement<A>,
    pub(super) buffer: Vec<Sourced<A>>,
}

impl<A: ChunkAllocator> Drop for Actor<A> {
    /// Releases what is still queued, because a closed mailbox keeps its commands until every sender is gone.
    fn drop(&mut self) {
        self.mailbox.close();
        while self.mailbox.try_recv().is_ok() {}
    }
}

/// Awaits the mailbox and, after a batch of commands, the runtime. Each command is applied and its
/// sources are submitted without yielding in between.
pub(super) async fn run<A: ChunkAllocator>(mut actor: Actor<A>) {
    let mut batch = 0;
    while let Ok(command) = actor.mailbox.recv().await {
        actor.step(command);
        if actor.room.is_vacant() && actor.retirement.retire(&actor.mailbox) {
            return;
        }
        batch += 1;
        if batch >= YIELD_EVERY {
            batch = 0;
            yield_to_runtime().await;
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
    fn step(&mut self, command: Command<A>) {
        let Outcome {
            change,
            occupants,
            mut hold,
            output,
        } = self
            .room
            .apply(command, self.fan_out.as_ref(), &self.limits);
        tracing::debug!(
            service_domain = &*self.domain,
            room_jid = &*self.room_jid,
            outcome = ?change,
            occupants,
            "room command applied"
        );
        if output.reply.is_none() && output.event.is_none() {
            return;
        }
        self.render
            .sources(&self.room_jid, &self.fan_out, output, &mut self.buffer);
        for Sourced {
            lane,
            weight,
            source,
        } in self.buffer.drain(..)
        {
            let Some(weight) = weight else {
                self.fan_out.submit_unmetered(lane, source);
                continue;
            };
            match hold.as_mut().and_then(|hold| hold.split(lane, weight)) {
                Some(mut part) => self.fan_out.submit(&mut part, lane, weight, source),
                None => tracing::error!(
                    service_domain = &*self.domain,
                    room_jid = &*self.room_jid,
                    lane = lane.get(),
                    weight,
                    "room source exceeds its reservation and was dropped"
                ),
            }
        }
    }
}
