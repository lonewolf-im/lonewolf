// SPDX-License-Identifier: Apache-2.0

use crate::{
    client::WriteCommand,
    error::BenchResult,
    run::{RunContext, events::RunEvent, failure},
};
use std::sync::atomic::Ordering;
use tokio::{
    sync::mpsc::error::TrySendError,
    time::{Instant, sleep_until},
};

/// The stanzas that a workload sends before its phases, each after the replies that it depends on.
pub(super) trait Setup {
    type Action;
    const WRITER_BUSY: &'static str;
    const DISCONNECTED: &'static str;
    const DEADLINE: &'static str;

    fn begin(&mut self, actions: &mut Vec<(u32, Self::Action)>);

    fn observe(
        &mut self,
        event: &RunEvent,
        actions: &mut Vec<(u32, Self::Action)>,
    ) -> BenchResult<()>;

    fn is_done(&self) -> bool;
}

/// The events of a setup are not workload events.
pub(super) async fn drive<S: Setup>(
    context: &mut RunContext,
    mut setup: S,
    stanza: impl Fn(u32, S::Action) -> BenchResult<String>,
) -> BenchResult<()> {
    let mut actions = Vec::new();
    setup.begin(&mut actions);
    loop {
        for (account, action) in actions.drain(..) {
            context
                .connections
                .try_send(
                    account,
                    WriteCommand::Setup(stanza(account, action)?.into()),
                )
                .map_err(|error| {
                    failure(match error {
                        TrySendError::Full(_) => S::WRITER_BUSY,
                        TrySendError::Closed(_) => S::DISCONNECTED,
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
            return Err(failure(S::DEADLINE));
        }
        tokio::select! {
            biased;
            _ = context.interruption.changed() => return Err(failure("interrupted")),
            event = context.events.recv() => {
                let event = event.ok_or_else(|| failure(S::DISCONNECTED))?;
                setup.observe(&event, &mut actions)?;
            }
            _ = sleep_until(context.setup_deadline) => return Err(failure(S::DEADLINE)),
        }
    }
}
