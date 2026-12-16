// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::jid::JidRef;

use super::nick::Nick;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum Address<'a> {
    Service,
    Room(&'a str),
    Occupant { room: &'a str, nick: Nick<'a> },
    Invalid,
}

pub(super) fn classify(to: JidRef<'_>) -> Address<'_> {
    match (to.localpart(), to.resourcepart()) {
        (None, None) => Address::Service,
        (Some(room), None) => Address::Room(room),
        (Some(room), Some(nick)) => Address::Occupant {
            room,
            nick: Nick::new(nick),
        },
        (None, Some(_)) => Address::Invalid,
    }
}

impl Address<'_> {
    pub(super) const fn is_room_scoped(&self) -> bool {
        matches!(self, Self::Room(_) | Self::Occupant { .. })
    }
}
