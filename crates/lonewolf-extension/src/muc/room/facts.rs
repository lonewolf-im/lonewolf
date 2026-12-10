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
        let Some(owner) = owner else {
            *published = None;
            return;
        };
        let (persistent, public, occupants) =
            (room.is_persistent(), room.is_public(), room.occupants());
        match &mut *published {
            Some(facts) => {
                if *facts.owner != *owner {
                    facts.owner = owner.into();
                }
                facts.persistent = persistent;
                facts.public = public;
                facts.occupants = occupants;
            }
            None => {
                *published = Some(RoomFacts {
                    owner: owner.into(),
                    persistent,
                    public,
                    occupants,
                });
            }
        }
    }

    pub(in crate::muc) fn get(&self) -> Option<RoomFacts> {
        self.0.lock().clone()
    }
}
