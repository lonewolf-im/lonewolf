// SPDX-License-Identifier: Apache-2.0

use crate::{
    client::ReceivedKind,
    error::{BenchError, BenchResult},
    run::{events::RunEvent, failure},
    scenario::{fanout::Places, setup::Setup},
};
use std::collections::HashMap;

/// Each arriving session gets an item from every member of its group, so this bounds the queued events.
const ACCOUNTS_IN_FLIGHT: u32 = 4;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Action {
    Publish,
    Arrive,
    /// Holds the ID of the capability request.
    Describe(Box<str>),
}

/// Fills every node while nobody is available, and then brings the sessions online.
pub(super) struct PepSetup {
    accounts: u32,
    members: u32,
    arriving: bool,
    /// Accounts below this one have started the current stage.
    next: u32,
    in_flight: HashMap<u32, NewestItems>,
}

/// The nodes of a group whose newest item a session has.
struct NewestItems {
    seen: Places,
    missing: u32,
}

impl PepSetup {
    pub(super) fn new(groups: u32, members: u32) -> Self {
        Self {
            accounts: groups * members,
            members,
            arriving: false,
            next: 0,
            in_flight: HashMap::new(),
        }
    }

    fn start(&mut self, actions: &mut Vec<(u32, Action)>) {
        while self.next < self.accounts && self.in_flight.len() < ACCOUNTS_IN_FLIGHT as usize {
            self.in_flight.insert(
                self.next,
                NewestItems {
                    seen: Places::new(self.members as usize),
                    missing: self.members,
                },
            );
            actions.push((
                self.next,
                if self.arriving {
                    Action::Arrive
                } else {
                    Action::Publish
                },
            ));
            self.next += 1;
        }
    }

    fn published(&mut self, account: u32, actions: &mut Vec<(u32, Action)>) -> BenchResult<()> {
        if self.arriving || self.in_flight.remove(&account).is_none() {
            return Err(unexpected());
        }
        if self.next == self.accounts && self.in_flight.is_empty() {
            self.arriving = true;
            self.next = 0;
        }
        self.start(actions);
        Ok(())
    }

    fn expects(&self, account: u32, owner: u32) -> bool {
        self.arriving && owner / self.members == account / self.members
    }

    fn newest_item(
        &mut self,
        account: u32,
        owner: u32,
        actions: &mut Vec<(u32, Action)>,
    ) -> BenchResult<()> {
        let items = self.in_flight.get_mut(&account).ok_or_else(unexpected)?;
        if !items.seen.take((owner % self.members) as usize) {
            return Err(unexpected());
        }
        items.missing -= 1;
        if items.missing == 0 {
            self.in_flight.remove(&account);
            self.start(actions);
        }
        Ok(())
    }
}

impl Setup for PepSetup {
    type Action = Action;
    const WRITER_BUSY: &'static str = "pep_setup_writer_busy";
    const DISCONNECTED: &'static str = "pep_setup_disconnected";
    const DEADLINE: &'static str = "pep_setup_deadline";

    fn begin(&mut self, actions: &mut Vec<(u32, Action)>) {
        self.start(actions);
    }

    fn observe(&mut self, event: &RunEvent, actions: &mut Vec<(u32, Action)>) -> BenchResult<()> {
        match event {
            RunEvent::Received { index, event } => match &event.kind {
                ReceivedKind::Published { .. } => self.published(*index, actions),
                ReceivedKind::CapabilitiesRequest { id } if self.arriving => {
                    actions.push((*index, Action::Describe(id.clone())));
                    Ok(())
                }
                &ReceivedKind::Notification {
                    owner: Some(owner),
                    newest,
                    valid: true,
                    ..
                } if self.expects(*index, owner) => {
                    if newest {
                        self.newest_item(*index, owner, actions)
                    } else {
                        // The server can still be announcing a first item when a session arrives.
                        Ok(())
                    }
                }
                ReceivedKind::StanzaError { .. } => Err(failure("pep_setup_refused")),
                ReceivedKind::StreamError => Err(failure(Self::DISCONNECTED)),
                _ => Err(unexpected()),
            },
            RunEvent::ConnectionClosed { .. } => Err(failure(Self::DISCONNECTED)),
            _ => Err(unexpected()),
        }
    }

    fn is_done(&self) -> bool {
        self.arriving && self.next == self.accounts && self.in_flight.is_empty()
    }
}

fn unexpected() -> BenchError {
    failure("pep_setup_unexpected")
}
