// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use super::Role;
use crate::muc::Limits;
use crate::muc::form::boolean;

/// The capacities an owner may choose from.
pub(in crate::muc) const MAXUSERS_SIZES: [usize; 8] = [10, 20, 30, 50, 100, 200, 500, 1_000];

/// `muc#roomconfig_allowpm`: the roles that may send private messages.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) enum AllowPm {
    #[default]
    Anyone,
    /// Every occupant with voice.
    Participants,
    Moderators,
    Nobody,
}

impl AllowPm {
    pub(in crate::muc) const ALL: [Self; 4] = [
        Self::Anyone,
        Self::Participants,
        Self::Moderators,
        Self::Nobody,
    ];

    pub(in crate::muc) fn permits(self, role: Role) -> bool {
        match self {
            Self::Anyone => true,
            // Every role has voice while rooms have no visitors.
            Self::Participants => true,
            Self::Moderators => role == Role::Moderator,
            Self::Nobody => false,
        }
    }

    pub(in crate::muc) fn value(self) -> &'static str {
        match self {
            Self::Anyone => "anyone",
            Self::Participants => "participants",
            Self::Moderators => "moderators",
            Self::Nobody => "none",
        }
    }

    pub(in crate::muc) fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|allowpm| allowpm.value() == value)
    }
}

/// A submitted `muc#roomconfig_maxusers` value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum MaxUsers {
    /// `none`: the service limit.
    Ceiling,
    Size(usize),
}

impl MaxUsers {
    pub(in crate::muc) const CEILING: &str = "none";

    pub(in crate::muc) fn parse(value: &str) -> Option<Self> {
        if value == Self::CEILING {
            return Some(Self::Ceiling);
        }
        // A list-single value must be an option's exact text, and integer parsing also accepts a sign and leading
        // zeros.
        if value.starts_with(['0', '+']) {
            return None;
        }
        value.parse().ok().map(Self::Size)
    }
}

/// The capacities offered under the service limit `ceiling`.
pub(in crate::muc) fn offered_sizes(ceiling: NonZeroUsize) -> impl Iterator<Item = usize> {
    MAXUSERS_SIZES
        .into_iter()
        .take_while(move |size| *size <= ceiling.get())
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct RoomConfig {
    /// `muc#roomconfig_changesubject`: participants may change the subject, not only moderators.
    pub(in crate::muc) changesubject: bool,
    /// `muc#maxhistoryfetch`: the most history messages the room keeps and sends, or the service limit when None.
    pub(in crate::muc) maxhistoryfetch: Option<usize>,
    pub(in crate::muc) allowpm: AllowPm,
    /// `muc#roomconfig_maxusers`: the most occupants before the owners' extra places, or the service limit when None.
    pub(in crate::muc) maxusers: Option<NonZeroUsize>,
}

/// What an accepted submission changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct Changes {
    /// A setting changed, which occupants learn from status 104.
    pub(in crate::muc) other: bool,
}

/// A submission that asks for a value the room refuses.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct Invalid;

impl RoomConfig {
    /// The room limit, which never exceeds the service limit `service`.
    pub(in crate::muc) fn max_history(&self, service: usize) -> usize {
        self.maxhistoryfetch
            .map_or(service, |room| room.min(service))
    }

    /// The room capacity before the owners' extra places, which never exceeds the service limit `service`.
    pub(in crate::muc) fn capacity(&self, service: NonZeroUsize) -> usize {
        self.maxusers
            .map_or(service, |room| room.min(service))
            .get()
    }

    /// The configuration that `submission` asks for and what it changes.
    pub(in crate::muc) fn apply(
        &self,
        submission: &Submission,
        limits: &Limits,
    ) -> Result<(Self, Changes), Invalid> {
        if submission.refused {
            return Err(Invalid);
        }
        let mut next = *self;
        if let Some(changesubject) = submission.changesubject {
            next.changesubject = changesubject;
        }
        if let Some(allowpm) = submission.allowpm {
            next.allowpm = allowpm;
        }
        match submission.maxusers {
            None => {}
            Some(MaxUsers::Ceiling) => next.maxusers = None,
            Some(MaxUsers::Size(size)) => {
                if !offered_sizes(limits.max_occupants_per_room).any(|offered| offered == size) {
                    return Err(Invalid);
                }
                next.maxusers = NonZeroUsize::new(size);
            }
        }
        if let Some(fetch) = submission.maxhistoryfetch {
            let service = limits.max_history_messages;
            if fetch > service {
                return Err(Invalid);
            }
            next.maxhistoryfetch = (fetch < service).then_some(fetch);
        }
        Ok((
            next,
            Changes {
                other: next != *self,
            },
        ))
    }
}

/// The settings that a configuration form submits, each already read and shape-checked. None keeps the current
/// value.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct Submission {
    pub(in crate::muc) changesubject: Option<bool>,
    pub(in crate::muc) allowpm: Option<AllowPm>,
    pub(in crate::muc) maxusers: Option<MaxUsers>,
    pub(in crate::muc) maxhistoryfetch: Option<usize>,
    /// The form cannot be read, or a field asks for a setting that no room provides.
    pub(in crate::muc) refused: bool,
}

impl Submission {
    pub(in crate::muc) const REFUSED: Self = Self {
        changesubject: None,
        allowpm: None,
        maxusers: None,
        maxhistoryfetch: None,
        refused: true,
    };
}

/// The one value that every room has for a field it does not let owners change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Pinned {
    False,
    Empty,
    /// Presence goes to every role.
    AllRoles,
    /// Only moderators see real JIDs.
    Moderators,
}

const ROLES: [&str; 3] = ["moderator", "participant", "visitor"];

/// The fields that a submission may carry only with the value every room has. Ignoring them instead would confirm
/// a room that is private, protected, listed or kept when it is not.
const PINNED: [(&str, Pinned); 11] = [
    ("muc#roomconfig_membersonly", Pinned::False),
    ("muc#roomconfig_moderatedroom", Pinned::False),
    ("muc#roomconfig_presencebroadcast", Pinned::AllRoles),
    ("muc#roomconfig_roomname", Pinned::Empty),
    ("muc#roomconfig_roomdesc", Pinned::Empty),
    ("muc#roomconfig_lang", Pinned::Empty),
    ("muc#roomconfig_publicroom", Pinned::False),
    ("muc#roomconfig_persistentroom", Pinned::False),
    ("muc#roomconfig_passwordprotectedroom", Pinned::False),
    ("muc#roomconfig_roomsecret", Pinned::Empty),
    ("muc#roomconfig_whois", Pinned::Moderators),
];

impl Pinned {
    pub(in crate::muc) fn of(var: &str) -> Option<Self> {
        PINNED
            .iter()
            .find(|(pinned, _)| *pinned == var)
            .map(|(_, value)| *value)
    }

    /// Whether `values` keep the field at its one value. Two values never keep a single-valued field.
    pub(in crate::muc) fn keeps(self, values: &[&str]) -> bool {
        match self {
            Self::AllRoles => {
                values.iter().all(|value| ROLES.contains(value))
                    && ROLES.iter().all(|role| values.contains(role))
            }
            Self::False => matches!(values, [value] if boolean(value) == Some(false)),
            Self::Empty => matches!(values, [] | [""]),
            Self::Moderators => values == ["moderators"],
        }
    }
}
