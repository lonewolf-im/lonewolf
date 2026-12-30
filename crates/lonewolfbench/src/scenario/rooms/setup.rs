// SPDX-License-Identifier: Apache-2.0

use super::layout::RoomLayout;
use crate::{
    client::ReceivedKind,
    error::BenchResult,
    run::{events::RunEvent, failure},
    scenario::setup::Setup,
};
use std::sync::Arc;

const JOINS_IN_FLIGHT: u32 = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Action {
    Join,
    Configure,
}

#[derive(Clone, Copy)]
enum Room {
    OwnerJoining,
    Configuring,
    /// Places below `next` were told to join, and `joined` of them have.
    Filling {
        next: u32,
        joined: u32,
    },
}

pub(super) struct RoomSetup {
    layout: Arc<RoomLayout>,
    rooms: Box<[Room]>,
    joined: Box<[bool]>,
    open_rooms: u32,
}

impl RoomSetup {
    pub(super) fn new(layout: Arc<RoomLayout>) -> Self {
        let rooms = vec![Room::OwnerJoining; layout.rooms() as usize].into_boxed_slice();
        let accounts = layout.rooms() as usize * layout.occupants() as usize;
        Self {
            open_rooms: layout.rooms(),
            joined: vec![false; accounts].into_boxed_slice(),
            rooms,
            layout,
        }
    }
}

impl Setup for RoomSetup {
    type Action = Action;
    const WRITER_BUSY: &'static str = "room_setup_writer_busy";
    const DISCONNECTED: &'static str = "room_setup_disconnected";
    const DEADLINE: &'static str = "room_setup_deadline";

    /// The owner of each room joins first.
    fn begin(&mut self, actions: &mut Vec<(u32, Action)>) {
        actions.extend(
            (0..self.layout.rooms()).map(|room| (self.layout.account(room, 0), Action::Join)),
        );
    }

    fn observe(&mut self, event: &RunEvent, actions: &mut Vec<(u32, Action)>) -> BenchResult<()> {
        match event {
            RunEvent::Received { index, event } => match event.kind {
                ReceivedKind::RoomJoined { created } => self.room_joined(*index, created, actions),
                ReceivedKind::RoomConfigured => self.room_configured(*index, actions),
                ReceivedKind::StanzaError { .. } => Err(failure("room_setup_refused")),
                ReceivedKind::StreamError => Err(failure("room_setup_disconnected")),
                _ => Err(failure("room_setup_unexpected")),
            },
            RunEvent::ConnectionClosed { .. } => Err(failure("room_setup_disconnected")),
            _ => Err(failure("room_setup_unexpected")),
        }
    }

    fn is_done(&self) -> bool {
        self.open_rooms == 0
    }
}

impl RoomSetup {
    fn room_joined(
        &mut self,
        account: u32,
        created: bool,
        actions: &mut Vec<(u32, Action)>,
    ) -> BenchResult<()> {
        let unexpected = || failure("room_setup_unexpected");
        let room = self.layout.room_of(account);
        let place = self.layout.place_of(account);
        let state = self.rooms.get_mut(room as usize).ok_or_else(unexpected)?;
        let seen = &mut self.joined[account as usize];
        match state {
            Room::OwnerJoining if place == 0 => {
                if !created {
                    return Err(failure("room_exists"));
                }
                *seen = true;
                *state = Room::Configuring;
                actions.push((account, Action::Configure));
            }
            Room::Filling { next, joined } if place < *next && !*seen => {
                if created {
                    return Err(failure("room_recreated"));
                }
                *seen = true;
                *joined += 1;
                if *next < self.layout.occupants() {
                    actions.push((self.layout.account(room, *next), Action::Join));
                    *next += 1;
                }
                if *joined == self.layout.occupants() {
                    self.open_rooms -= 1;
                }
            }
            _ => return Err(unexpected()),
        }
        Ok(())
    }

    fn room_configured(
        &mut self,
        account: u32,
        actions: &mut Vec<(u32, Action)>,
    ) -> BenchResult<()> {
        let room = self.layout.room_of(account);
        match self.rooms.get_mut(room as usize) {
            Some(state @ Room::Configuring) if self.layout.place_of(account) == 0 => {
                let next = self.layout.occupants().min(JOINS_IN_FLIGHT + 1);
                actions.extend(
                    (1..next).map(|place| (self.layout.account(room, place), Action::Join)),
                );
                *state = Room::Filling { next, joined: 1 };
                Ok(())
            }
            _ => Err(failure("room_setup_unexpected")),
        }
    }
}
