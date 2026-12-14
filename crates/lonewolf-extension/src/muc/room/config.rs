// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::Arc;

use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

use super::Role;
use crate::muc::{Limits, MAX_LANG_BYTES};

/// The capacities an owner may choose from.
pub(in crate::muc) const MAXUSERS_SIZES: [usize; 8] = [10, 20, 30, 50, 100, 200, 500, 1_000];
pub(in crate::muc) const MAX_ROOM_SECRET_BYTES: usize = 256;
pub(in crate::muc) const MAX_ROOM_NAME_BYTES: usize = 256;
pub(in crate::muc) const MAX_ROOM_DESCRIPTION_BYTES: usize = 1_024;

/// A text setting of at most `max` bytes, where empty means unset.
pub(in crate::muc) fn bounded_text(value: &str, max: usize) -> Option<Arc<str>> {
    (value.len() <= max).then(|| value.into())
}

/// A room language of at most `MAX_LANG_BYTES` ASCII letters, digits and hyphens, where empty means unset.
pub(in crate::muc) fn room_lang(value: &str) -> Option<Arc<str>> {
    value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        .then(|| bounded_text(value, MAX_LANG_BYTES))
        .flatten()
}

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

    pub(in crate::muc) fn permits(self, role: Role, voice: bool) -> bool {
        match self {
            Self::Anyone => true,
            Self::Participants => voice,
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
    /// `muc#roomconfig_roomname`, which is unset when empty.
    pub(in crate::muc) name: Arc<str>,
    /// `muc#roomconfig_roomdesc`, which is unset when empty.
    pub(in crate::muc) description: Arc<str>,
    /// `muc#roomconfig_lang`, which is unset when empty.
    pub(in crate::muc) lang: Arc<str>,
    /// `muc#roomconfig_publicroom`: the service lists the open room.
    pub(in crate::muc) public: bool,
    /// `muc#roomconfig_persistentroom`: the room outlives its last visit and a restart.
    pub(in crate::muc) persistent: bool,
    /// `muc#roomconfig_changesubject`: occupants with voice may change the subject, not only moderators.
    pub(in crate::muc) changesubject: bool,
    /// `muc#roomconfig_allowinvites`: every occupant may invite, not only owners and admins.
    pub(in crate::muc) allowinvites: bool,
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
    /// `muc#roomconfig_moderatedroom`: visitors have no voice.
    pub(in crate::muc) moderated: bool,
    /// `muc#roomconfig_membersonly`: only owners, admins and members enter.
    pub(in crate::muc) membersonly: bool,
}

/// What discovery shows of a room, which never includes its password or subject.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) struct RoomInfo {
    pub(in crate::muc) name: Arc<str>,
    pub(in crate::muc) description: Arc<str>,
    pub(in crate::muc) lang: Arc<str>,
    pub(in crate::muc) public: bool,
    pub(in crate::muc) persistent: bool,
    pub(in crate::muc) password_protected: bool,
    pub(in crate::muc) whois: Whois,
    pub(in crate::muc) changesubject: bool,
    pub(in crate::muc) moderated: bool,
    pub(in crate::muc) membersonly: bool,
    /// None for a hidden room, which keeps its occupant count private.
    pub(in crate::muc) occupants: Option<usize>,
}

/// What an accepted submission changed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) struct Changes {
    /// A setting other than `whois` changed, which occupants learn from status 104.
    pub(in crate::muc) other: bool,
    /// `whois` changed to this value, which occupants learn from status 172 or 173.
    pub(in crate::muc) whois: Option<Whois>,
    /// The room became members-only, which removes every occupant without an affiliation.
    pub(in crate::muc) closed: bool,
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
    pub(in crate::muc) fn info(&self, occupants: usize) -> RoomInfo {
        RoomInfo {
            name: Arc::clone(&self.name),
            description: Arc::clone(&self.description),
            lang: Arc::clone(&self.lang),
            public: self.public,
            persistent: self.persistent,
            password_protected: self.password_protected,
            whois: self.whois,
            changesubject: self.changesubject,
            moderated: self.moderated,
            membersonly: self.membersonly,
            occupants: self.public.then_some(occupants),
        }
    }

    /// Whether an occupant with `role` may send to all occupants.
    pub(in crate::muc) fn gives_voice(&self, role: Role) -> bool {
        !self.moderated || role != Role::Visitor
    }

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

    /// This configuration within the service limits, which a room restored after the limits were lowered can exceed.
    pub(in crate::muc) fn effective(&self, limits: &Limits) -> Self {
        let ceiling = limits.max_occupants_per_room;
        let service = limits.max_history_messages;
        Self {
            maxusers: self.maxusers.map(|room| room.min(ceiling)),
            maxhistoryfetch: self.maxhistoryfetch.filter(|room| *room < service),
            ..self.clone()
        }
    }

    /// The configuration that `submission` asks for and what it changes, both within the service limits.
    /// The room becomes or stays persistent only when `may_persist`.
    pub(in crate::muc) fn apply(
        &self,
        submission: &Submission,
        limits: &Limits,
        may_persist: bool,
    ) -> Result<(Self, Changes), Invalid> {
        if submission.refused || (submission.persistent == Some(true) && !may_persist) {
            return Err(Invalid);
        }
        let current = self.effective(limits);
        let mut next = current.clone();
        if let Some(name) = &submission.name {
            next.name = Arc::clone(name);
        }
        if let Some(description) = &submission.description {
            next.description = Arc::clone(description);
        }
        if let Some(lang) = &submission.lang {
            next.lang = Arc::clone(lang);
        }
        if let Some(public) = submission.public {
            next.public = public;
        }
        if let Some(persistent) = submission.persistent {
            next.persistent = persistent;
        }
        if let Some(changesubject) = submission.changesubject {
            next.changesubject = changesubject;
        }
        if let Some(allowinvites) = submission.allowinvites {
            next.allowinvites = allowinvites;
        }
        if let Some(moderated) = submission.moderated {
            next.moderated = moderated;
        }
        if let Some(membersonly) = submission.membersonly {
            next.membersonly = membersonly;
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
        let other = next != current;
        let closed = next.membersonly && !current.membersonly;
        let whois = submission.whois.filter(|whois| *whois != current.whois);
        if let Some(whois) = whois {
            next.whois = whois;
        }
        Ok((
            next,
            Changes {
                other,
                whois,
                closed,
            },
        ))
    }
}

/// The settings that a configuration form submits, each already read and shape-checked. None keeps the current
/// value.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(in crate::muc) struct Submission {
    pub(in crate::muc) name: Option<Arc<str>>,
    pub(in crate::muc) description: Option<Arc<str>>,
    pub(in crate::muc) lang: Option<Arc<str>>,
    pub(in crate::muc) public: Option<bool>,
    pub(in crate::muc) persistent: Option<bool>,
    pub(in crate::muc) changesubject: Option<bool>,
    pub(in crate::muc) allowinvites: Option<bool>,
    pub(in crate::muc) allowpm: Option<AllowPm>,
    pub(in crate::muc) maxusers: Option<MaxUsers>,
    pub(in crate::muc) maxhistoryfetch: Option<usize>,
    pub(in crate::muc) password_protected: Option<bool>,
    pub(in crate::muc) secret: Option<RoomSecret>,
    pub(in crate::muc) whois: Option<Whois>,
    pub(in crate::muc) moderated: Option<bool>,
    pub(in crate::muc) membersonly: Option<bool>,
    /// The form cannot be read, or a field asks for a setting that no room provides.
    pub(in crate::muc) refused: bool,
}

impl Submission {
    pub(in crate::muc) const REFUSED: Self = Self {
        name: None,
        description: None,
        lang: None,
        public: None,
        persistent: None,
        changesubject: None,
        allowinvites: None,
        allowpm: None,
        maxusers: None,
        maxhistoryfetch: None,
        password_protected: None,
        secret: None,
        whois: None,
        moderated: None,
        membersonly: None,
        refused: true,
    };

    /// The bytes of the texts it carries.
    pub(in crate::muc) fn text_bytes(&self) -> usize {
        let text = |text: &Option<Arc<str>>| text.as_deref().map_or(0, str::len);
        text(&self.name)
            + text(&self.description)
            + text(&self.lang)
            + self.secret.as_ref().map_or(0, RoomSecret::len)
    }
}

/// The one value that every room has for a field it does not let owners change.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Pinned {
    /// Presence goes to every role.
    AllRoles,
}

const ROLES: [&str; 3] = ["moderator", "participant", "visitor"];

/// The fields that a submission may carry only with the value every room has. Ignoring them instead would confirm
/// a room that hides presence from some roles when it does not.
const PINNED: [(&str, Pinned); 1] = [("muc#roomconfig_presencebroadcast", Pinned::AllRoles)];

impl Pinned {
    pub(in crate::muc) fn of(var: &str) -> Option<Self> {
        PINNED
            .iter()
            .find(|(pinned, _)| *pinned == var)
            .map(|(_, value)| *value)
    }

    /// Whether `values` keep the field at its one value.
    pub(in crate::muc) fn keeps(self, values: &[&str]) -> bool {
        match self {
            Self::AllRoles => {
                values.iter().all(|value| ROLES.contains(value))
                    && ROLES.iter().all(|role| values.contains(role))
            }
        }
    }
}
