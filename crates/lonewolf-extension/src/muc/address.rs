// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::jid::JidRef;

/// A resourcepart may contain `@` and `/`, so only the first `@` and the first `/` split the JID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Address<'a> {
    Service,
    Room(&'a str),
    Occupant { room: &'a str, nick: &'a str },
    Invalid,
}

pub(super) fn classify(to: JidRef<'_>) -> Address<'_> {
    match (to.localpart(), to.resourcepart()) {
        (None, None) => Address::Service,
        (Some(room), None) => Address::Room(room),
        (Some(room), Some(nick)) => Address::Occupant { room, nick },
        (None, Some(_)) => Address::Invalid,
    }
}

impl Address<'_> {
    pub(super) const fn is_room_scoped(&self) -> bool {
        matches!(self, Self::Room(_) | Self::Occupant { .. })
    }
}
