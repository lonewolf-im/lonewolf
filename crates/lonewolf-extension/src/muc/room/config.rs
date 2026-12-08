// SPDX-License-Identifier: Apache-2.0

use super::Role;

/// `muc#roomconfig_allowpm`: the roles that may send private messages.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Only tests choose a value other than the default."
    )
)]
pub(super) enum AllowPm {
    #[default]
    Anyone,
    /// Every occupant with voice.
    Participants,
    Moderators,
    Nobody,
}

impl AllowPm {
    pub(super) fn permits(self, role: Role) -> bool {
        match self {
            Self::Anyone => true,
            // Every role has voice while rooms have no visitors.
            Self::Participants => true,
            Self::Moderators => role == Role::Moderator,
            Self::Nobody => false,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RoomConfig {
    /// `muc#roomconfig_changesubject`: participants may change the subject, not only moderators.
    pub(super) changesubject: bool,
    /// `muc#maxhistoryfetch`: the most history messages the room keeps and sends, or the service limit when None.
    pub(super) maxhistoryfetch: Option<usize>,
    pub(super) allowpm: AllowPm,
}

impl RoomConfig {
    /// The room limit, which never exceeds the service limit `service`.
    pub(super) fn max_history(&self, service: usize) -> usize {
        self.maxhistoryfetch
            .map_or(service, |room| room.min(service))
    }
}
