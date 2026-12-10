// SPDX-License-Identifier: Apache-2.0

use parking_lot::Mutex as PlMutex;

use super::Room;
use crate::service::RoomFacts;

/// What a running room last published for the operator's listing. None while the room is absent.
#[derive(Default)]
pub(in crate::muc) struct Facts(PlMutex<Option<RoomFacts>>);

impl Facts {
    /// Allocates only when the owner changed, because it runs after every room command.
    pub(in crate::muc) fn publish(&self, room: &Room) {
        let owner = room.owner_jid().filter(|_| !room.is_absent());
        let mut published = self.0.lock();
        let previous = published.take();
        *published = owner.map(|owner| RoomFacts {
            owner: match previous {
                Some(facts) if *facts.owner == *owner => facts.owner,
                _ => owner.into(),
            },
            persistent: room.is_persistent(),
            public: room.is_public(),
            occupants: room.occupants(),
        });
    }

    pub(in crate::muc) fn get(&self) -> Option<RoomFacts> {
        self.0.lock().clone()
    }
}
