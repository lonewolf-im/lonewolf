// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::num::NonZeroUsize;

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use super::Role;
use crate::muc::Limits;
use crate::muc::form::boolean;

/// The capacities an owner may choose from.
pub(in crate::muc) const MAXUSERS_SIZES: [usize; 8] = [10, 20, 30, 50, 100, 200, 500, 1_000];
pub(in crate::muc) const MAX_ROOM_SECRET_BYTES: usize = 256;

/// A room password of at most `MAX_ROOM_SECRET_BYTES` bytes. Its `Debug` output never shows it.
#[derive(Clone, Default)]
pub(in crate::muc) struct RoomSecret(Zeroizing<Box<str>>);

impl RoomSecret {
    /// None when `value` is longer than a room password may be.
    pub(in crate::muc) fn new(value: &str) -> Option<Self> {
        (value.len() <= MAX_ROOM_SECRET_BYTES).then(|| Self(Zeroizing::new(value.into())))
    }

    pub(in crate::muc) fn as_str(&self) -> &str {
        &self.0
    }

    pub(in crate::muc) fn len(&self) -> usize {
        self.0.len()
    }

    pub(in crate::muc) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Compares in constant time for passwords of equal length.
    pub(in crate::muc) fn matches(&self, offered: &Self) -> bool {
        self.0.len() == offered.0.len() && bool::from(self.0.as_bytes().ct_eq(offered.0.as_bytes()))
    }
}

impl PartialEq for RoomSecret {
    fn eq(&self, other: &Self) -> bool {
        self.matches(other)
    }
}

impl Eq for RoomSecret {}

impl fmt::Debug for RoomSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("RoomSecret(..)")
    }
}

/// `muc#roomconfig_whois`: the roles that see the real JIDs of occupants.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) enum Whois {
    /// A semi-anonymous room.
    #[default]
    Moderators,
    /// A non-anonymous room.
    Anyone,
}

impl Whois {
    pub(in crate::muc) const ALL: [Self; 2] = [Self::Moderators, Self::Anyone];

    pub(in crate::muc) fn reveals_to(self, role: Role) -> bool {
        match self {
            Self::Moderators => role == Role::Moderator,
            Self::Anyone => true,
        }
    }

    pub(in crate::muc) fn value(self) -> &'static str {
        match self {
            Self::Moderators => "moderators",
            Self::Anyone => "anyone",
        }
    }

    pub(in crate::muc) fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|whois| whois.value() == value)
    }
}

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

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct RoomConfig {
    /// `muc#roomconfig_changesubject`: participants may change the subject, not only moderators.
    pub(in crate::muc) changesubject: bool,
    /// `muc#maxhistoryfetch`: the most history messages the room keeps and sends, or the service limit when None.
    pub(in crate::muc) maxhistoryfetch: Option<usize>,
    pub(in crate::muc) allowpm: AllowPm,
    /// `muc#roomconfig_maxusers`: the most occupants before the owners' extra places, or the service limit when None.
    pub(in crate::muc) maxusers: Option<NonZeroUsize>,
    /// `muc#roomconfig_passwordprotectedroom`: every joiner must give `secret`.
    pub(in crate::muc) password_protected: bool,
    /// `muc#roomconfig_roomsecret`, which is never empty while the room is protected.
    pub(in crate::muc) secret: RoomSecret,
    pub(in crate::muc) whois: Whois,
}

/// What an accepted submission changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct Changes {
    /// A setting other than `whois` changed, which occupants learn from status 104.
    pub(in crate::muc) other: bool,
    /// `whois` changed to this value, which occupants learn from status 172 or 173.
    pub(in crate::muc) whois: Option<Whois>,
}

impl Changes {
    pub(in crate::muc) fn any(self) -> bool {
        self.other || self.whois.is_some()
    }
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
        let mut next = self.clone();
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
        if let Some(protected) = submission.password_protected {
            next.password_protected = protected;
        }
        if let Some(secret) = &submission.secret {
            next.secret = secret.clone();
        }
        if next.password_protected && next.secret.is_empty() {
            return Err(Invalid);
        }
        let other = next != *self;
        let whois = submission.whois.filter(|whois| *whois != self.whois);
        if let Some(whois) = whois {
            next.whois = whois;
        }
        Ok((next, Changes { other, whois }))
    }
}

/// The settings that a configuration form submits, each already read and shape-checked. None keeps the current
/// value.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct Submission {
    pub(in crate::muc) changesubject: Option<bool>,
    pub(in crate::muc) allowpm: Option<AllowPm>,
    pub(in crate::muc) maxusers: Option<MaxUsers>,
    pub(in crate::muc) maxhistoryfetch: Option<usize>,
    pub(in crate::muc) password_protected: Option<bool>,
    pub(in crate::muc) secret: Option<RoomSecret>,
    pub(in crate::muc) whois: Option<Whois>,
    /// The form cannot be read, or a field asks for a setting that no room provides.
    pub(in crate::muc) refused: bool,
}

impl Submission {
    pub(in crate::muc) const REFUSED: Self = Self {
        changesubject: None,
        allowpm: None,
        maxusers: None,
        maxhistoryfetch: None,
        password_protected: None,
        secret: None,
        whois: None,
        refused: true,
    };

    /// The bytes of the password it carries.
    pub(in crate::muc) fn secret_bytes(&self) -> usize {
        self.secret.as_ref().map_or(0, RoomSecret::len)
    }
}

/// The one value that every room has for a field it does not let owners change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Pinned {
    False,
    Empty,
    /// Presence goes to every role.
    AllRoles,
}

const ROLES: [&str; 3] = ["moderator", "participant", "visitor"];

/// The fields that a submission may carry only with the value every room has. Ignoring them instead would confirm
/// a room that is private, listed or kept when it is not.
const PINNED: [(&str, Pinned); 8] = [
    ("muc#roomconfig_membersonly", Pinned::False),
    ("muc#roomconfig_moderatedroom", Pinned::False),
    ("muc#roomconfig_presencebroadcast", Pinned::AllRoles),
    ("muc#roomconfig_roomname", Pinned::Empty),
    ("muc#roomconfig_roomdesc", Pinned::Empty),
    ("muc#roomconfig_lang", Pinned::Empty),
    ("muc#roomconfig_publicroom", Pinned::False),
    ("muc#roomconfig_persistentroom", Pinned::False),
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
        }
    }
}
