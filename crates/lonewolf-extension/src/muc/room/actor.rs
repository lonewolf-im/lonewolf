// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_channel::Receiver;
use lonewolf_util::arena::ChunkAllocator;

use super::registry::Retirement;
use super::{Command, Outcome, Render, Room, Sourced};
use crate::muc::Limits;
use crate::service::FanOut;

pub(super) struct Actor<A: ChunkAllocator> {
    pub(super) domain: Arc<str>,
    pub(super) mailbox: Receiver<Command<A>>,
    pub(super) room: Room,
    pub(super) fan_out: Arc<dyn FanOut<A>>,
    pub(super) limits: Limits,
    pub(super) render: Arc<dyn Render<A>>,
    pub(super) retirement: Retirement<A>,
}

/// Awaits only the mailbox: every command is applied and its sources are submitted without yielding.
pub(super) async fn run<A: ChunkAllocator>(mut actor: Actor<A>) {
    while let Ok(command) = actor.mailbox.recv().await {
        actor.step(command);
        if actor.room.is_vacant() && actor.retirement.retire(&actor.mailbox) {
            return;
        }
    }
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
            outcome = ?change,
            occupants,
            "room command applied"
        );
        if output.reply.is_none() && output.event.is_none() {
            return;
        }
        for Sourced {
            lane,
            weight,
            source,
        } in self.render.sources(output)
        {
            let Some(weight) = weight else {
                self.fan_out.submit_unmetered(lane, source);
                continue;
            };
            match hold.as_mut().and_then(|hold| hold.split(lane, weight)) {
                Some(mut part) => self.fan_out.submit(&mut part, lane, weight, source),
                None => tracing::error!(
                    service_domain = &*self.domain,
                    "room source exceeds its reservation and was dropped"
                ),
            }
        }
    }
}
