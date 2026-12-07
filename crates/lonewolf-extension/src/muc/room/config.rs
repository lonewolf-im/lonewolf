// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RoomConfig {
    /// `muc#roomconfig_changesubject`: participants may change the subject, not only moderators.
    pub(super) changesubject: bool,
}
