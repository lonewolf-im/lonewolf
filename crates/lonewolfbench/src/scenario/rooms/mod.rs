// SPDX-License-Identifier: Apache-2.0

pub(crate) mod fanout;
pub(crate) mod layout;
mod setup;

#[cfg(test)]
mod tests;

use self::{
    fanout::Fanout,
    layout::RoomLayout,
    setup::{Action, RoomSetup},
};
use super::messages::{PhaseSettings, Traffic, run_nonce, run_phase};
use crate::{
    client::{TrafficPhase, WriteCommand, room_configuration, room_join},
    config::ScenarioConfig,
    error::BenchResult,
    measurement::{LedgerTopology, MeasurementResult},
    report::PhaseName,
    run::{RunContext, failure, phase_status},
};
use std::{
    num::NonZeroU32,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    sync::mpsc::error::TrySendError,
    time::{Instant, sleep_until},
};

pub async fn run(context: &mut RunContext) -> BenchResult<MeasurementResult> {
    context.connected_barrier().await?;
    let ScenarioConfig::Rooms {
        rooms,
        occupants_per_room,
        rate_per_second,
        body_bytes,
        persistent,
    } = context.config.scenario
    else {
        return Err(failure("room_scenario"));
    };
    if context.connections.active() != context.config.account_count() as u64 {
        return Err(failure("all_connected_barrier"));
    }
    let rooms = NonZeroU32::new(rooms as u32).ok_or_else(|| failure("room_count"))?;
    let occupants =
        NonZeroU32::new(occupants_per_room as u32).ok_or_else(|| failure("room_occupants"))?;
    let layout = Arc::new(RoomLayout::new(
        rooms.get(),
        occupants.get(),
        context
            .report
            .run_id
            .as_deref()
            .ok_or_else(|| failure("message_nonce"))?,
        &context
            .target
            .as_ref()
            .ok_or_else(|| failure("target_unavailable"))?
            .xmpp_domain,
    ));
    let payload = context.connections.message_payload()?;
    if payload.len() != body_bytes {
        return Err(failure("message_payload_mismatch"));
    }
    let nonce = run_nonce(context)?;

    let phase = context.start_phase(PhaseName::RoomSetup, Some(context.setup_deadline));
    let outcome = fill(context, layout, persistent).await;
    context.finish_phase(phase, phase_status(&outcome));
    outcome?;
    context.settle_until(context.setup_deadline).await?;

    let topology = LedgerTopology::Rooms { rooms, occupants };
    let timeout = Duration::from_millis(context.config.measurement.operation_timeout_ms);
    let longest = timeout + Duration::from_millis(context.config.measurement.shutdown_timeout_ms);
    let settings = |phase, duration_ms| {
        Ok::<_, crate::error::BenchError>(PhaseSettings {
            traffic: Traffic::Rooms(Box::new(Fanout::new(occupants.get(), timeout, longest)?)),
            payload: payload.clone(),
            nonce,
            topology,
            phase,
            rate: rate_per_second,
            duration: Duration::from_millis(duration_ms),
        })
    };
    let warmup = settings(TrafficPhase::Warmup, context.config.measurement.warmup_ms)?;
    let measurement = settings(
        TrafficPhase::Measurement,
        context.config.measurement.duration_ms,
    )?;
    let warmup = run_phase(context, warmup).await?;
    if !warmup.status().measured() || context.invalid.load(Ordering::Acquire) {
        return Err(failure("message_warmup_failed"));
    }
    run_phase(context, measurement).await
}

/// Joins every account to its room. The events of this phase are not workload events.
async fn fill(
    context: &mut RunContext,
    layout: Arc<RoomLayout>,
    persistent: bool,
) -> BenchResult<()> {
    let mut setup = RoomSetup::new(layout.clone());
    let mut actions = Vec::new();
    setup.begin(&mut actions);
    loop {
        for (account, action) in actions.drain(..) {
            let room = layout.room_jid(layout.room_of(account));
            let stanza = match action {
                Action::Join => room_join(&room, &RoomLayout::nickname(account))?,
                Action::Configure => room_configuration(&room, persistent)?,
            };
            context
                .connections
                .try_send(account, WriteCommand::Setup(stanza.into()))
                .map_err(|error| {
                    failure(match error {
                        TrySendError::Full(_) => "room_setup_writer_busy",
                        TrySendError::Closed(_) => "room_setup_disconnected",
                    })
                })?;
        }
        if setup.is_done() {
            return Ok(());
        }
        if *context.interruption.borrow() {
            return Err(failure("interrupted"));
        }
        if context.invalid.load(Ordering::Acquire) {
            return Err(failure("event_queue_overflow"));
        }
        if Instant::now() >= context.setup_deadline {
            return Err(failure("room_setup_deadline"));
        }
        tokio::select! {
            biased;
            _ = context.interruption.changed() => return Err(failure("interrupted")),
            event = context.events.recv() => {
                let event = event.ok_or_else(|| failure("room_setup_disconnected"))?;
                setup.observe(&event, &mut actions)?;
            }
            _ = sleep_until(context.setup_deadline) => return Err(failure("room_setup_deadline")),
        }
    }
}
