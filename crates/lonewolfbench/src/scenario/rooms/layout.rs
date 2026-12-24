// SPDX-License-Identifier: Apache-2.0

/// Accounts fill one room after another, and the account at place 0 of a room is its owner.
pub(crate) struct RoomLayout {
    rooms: u32,
    occupants: u32,
    run_id: Box<str>,
    xmpp_domain: Box<str>,
}

impl RoomLayout {
    pub(crate) fn new(rooms: u32, occupants: u32, run_id: &str, xmpp_domain: &str) -> Self {
        Self {
            rooms,
            occupants,
            run_id: run_id.into(),
            xmpp_domain: xmpp_domain.into(),
        }
    }

    pub(crate) fn rooms(&self) -> u32 {
        self.rooms
    }

    pub(crate) fn occupants(&self) -> u32 {
        self.occupants
    }

    pub(crate) fn room_of(&self, account: u32) -> u32 {
        account / self.occupants
    }

    pub(crate) fn place_of(&self, account: u32) -> u32 {
        account % self.occupants
    }

    pub(crate) fn account(&self, room: u32, place: u32) -> u32 {
        room * self.occupants + place
    }

    pub(crate) fn room_jid(&self, room: u32) -> String {
        format!(
            "bench-{}-{room}@conference.{}",
            self.run_id, self.xmpp_domain
        )
    }

    pub(crate) fn nickname(account: u32) -> String {
        format!("o{account}")
    }
}
