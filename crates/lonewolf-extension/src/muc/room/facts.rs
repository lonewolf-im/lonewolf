// SPDX-License-Identifier: Apache-2.0

use parking_lot::Mutex as PlMutex;

use super::Room;
use crate::service::RoomFacts;

/// What a running room last published for the operator's listing. None while the room is absent.
#[derive(Default)]
pub(in crate::muc) struct Facts(PlMutex<Option<RoomFacts>>);

impl Facts {
    /// Allocates only when the owners changed, because it runs after every room command.
    pub(in crate::muc) fn publish(&self, room: &Room) {
        let owners = room.owners();
        let mut published = self.0.lock();
        if room.is_absent() || owners.clone().next().is_none() {
            *published = None;
            return;
        }
        let owners = match published.take() {
            Some(facts) if facts.owners.iter().map(|owner| &**owner).eq(owners.clone()) => {
                facts.owners
            }
            _ => owners.map(Box::from).collect(),
        };
        *published = Some(RoomFacts {
            owners,
            persistent: room.is_persistent(),
            public: room.is_public(),
            occupants: room.occupants(),
        });
    }

    pub(in crate::muc) fn get(&self) -> Option<RoomFacts> {
        self.0.lock().clone()
    }
}
