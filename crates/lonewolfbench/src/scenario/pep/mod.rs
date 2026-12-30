// SPDX-License-Identifier: Apache-2.0

mod setup;

#[cfg(test)]
mod tests;

use self::setup::{Action, PepSetup};
use super::{
    fanout::Fanout,
    messages::{GroupTraffic, run_groups},
};
use crate::{
    client::{available, capabilities, publish_first},
    config::ScenarioConfig,
    error::BenchResult,
    measurement::MeasurementResult,
    report::PhaseName,
    run::{RunContext, failure, phase_status},
};
use std::num::NonZeroU32;

pub async fn run(context: &mut RunContext) -> BenchResult<MeasurementResult> {
    context.connected_barrier().await?;
    let ScenarioConfig::Pep {
        groups,
        accounts_per_group,
        rate_per_second,
        item_bytes,
    } = context.config.scenario
    else {
        return Err(failure("pep_scenario"));
    };
    if context.connections.active() != context.config.account_count() as u64 {
        return Err(failure("all_connected_barrier"));
    }
    let groups = NonZeroU32::new(groups as u32).ok_or_else(|| failure("pep_groups"))?;
    let members = NonZeroU32::new(accounts_per_group as u32).ok_or_else(|| failure("pep_group"))?;
    let domain = context
        .target
        .as_ref()
        .ok_or_else(|| failure("target_unavailable"))?
        .xmpp_domain
        .clone();
    let payload = context.connections.message_payload()?;
    if payload.len() != item_bytes {
        return Err(failure("message_payload_mismatch"));
    }

    let phase = context.start_phase(PhaseName::PepSetup, Some(context.setup_deadline));
    let setup = PepSetup::new(groups.get(), members.get());
    let outcome = settle(context, setup, &domain, &payload).await;
    context.finish_phase(phase, phase_status(&outcome));
    outcome?;
    context.settle_until(context.setup_deadline).await?;

    run_groups(
        context,
        GroupTraffic {
            groups,
            members,
            fanout: Fanout::publishes,
            payload,
            rate: rate_per_second,
        },
    )
    .await
}

async fn settle(
    context: &mut RunContext,
    setup: PepSetup,
    domain: &str,
    payload: &str,
) -> BenchResult<()> {
    super::setup::drive(context, setup, |_, action| match action {
        Action::Publish => publish_first(payload),
        Action::Arrive => Ok(available()),
        Action::Describe(id) => capabilities(domain, &id),
    })
    .await
}
