// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RoomConfig {
    /// `muc#roomconfig_changesubject`: participants may change the subject, not only moderators.
    pub(super) changesubject: bool,
    /// `muc#maxhistoryfetch`: the most history messages the room keeps and sends, or the service limit when None.
    pub(super) maxhistoryfetch: Option<usize>,
}

impl RoomConfig {
    /// The room limit, which never exceeds the service limit `service`.
    pub(super) fn max_history(&self, service: usize) -> usize {
        self.maxhistoryfetch
            .map_or(service, |room| room.min(service))
    }
}
