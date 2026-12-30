// SPDX-License-Identifier: Apache-2.0

pub(crate) mod layout;
mod setup;

#[cfg(test)]
mod tests;

use self::{
    layout::RoomLayout,
    setup::{Action, RoomSetup},
};
use super::{
    fanout::Fanout,
    messages::{GroupTraffic, run_groups},
};
use crate::{
    client::{room_configuration, room_join},
    config::ScenarioConfig,
    error::BenchResult,
    measurement::MeasurementResult,
    report::PhaseName,
    run::{RunContext, failure, phase_status},
};
use std::{num::NonZeroU32, sync::Arc};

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

    let phase = context.start_phase(PhaseName::RoomSetup, Some(context.setup_deadline));
    let outcome = fill(context, layout, persistent).await;
    context.finish_phase(phase, phase_status(&outcome));
    outcome?;
    context.settle_until(context.setup_deadline).await?;

    run_groups(
        context,
        GroupTraffic {
            groups: rooms,
            members: occupants,
            fanout: Fanout::messages,
            payload,
            rate: rate_per_second,
        },
    )
    .await
}

async fn fill(
    context: &mut RunContext,
    layout: Arc<RoomLayout>,
    persistent: bool,
) -> BenchResult<()> {
    super::setup::drive(
        context,
        RoomSetup::new(layout.clone()),
        |account, action| {
            let room = layout.room_jid(layout.room_of(account));
            match action {
                Action::Join => room_join(&room, &RoomLayout::nickname(account)),
                Action::Configure => room_configuration(&room, persistent),
            }
        },
    )
    .await
}
