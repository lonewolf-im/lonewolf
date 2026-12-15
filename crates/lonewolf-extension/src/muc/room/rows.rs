// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::MAX_MUC_AFFILIATION_BYTES;

use super::{Affiliation, MAX_RESERVED_NICK_BYTES};
use crate::muc::admin::{MAX_ADMIN_REASON_BYTES, MAX_BARE_JID_BYTES};

const ADMIN: u8 = 1;
const MEMBER: u8 = 2;
const OUTCAST: u8 = 3;

const _: () = assert!(MAX_ADMIN_REASON_BYTES < MAX_MUC_AFFILIATION_BYTES);
const _: () = assert!(MAX_RESERVED_NICK_BYTES < MAX_MUC_AFFILIATION_BYTES);

/// An affiliation that a stored row holds. A room keeps its owner in its record instead.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::muc) enum Listed {
    Admin,
    Member,
    Outcast,
}

impl Listed {
    pub(super) fn of(affiliation: Affiliation) -> Option<Self> {
        match affiliation {
            Affiliation::Owner => None,
            Affiliation::Admin => Some(Self::Admin),
            Affiliation::Member => Some(Self::Member),
            Affiliation::Outcast => Some(Self::Outcast),
        }
    }
}

impl From<Listed> for Affiliation {
    fn from(listed: Listed) -> Self {
        match listed {
            Listed::Admin => Self::Admin,
            Listed::Member => Self::Member,
            Listed::Outcast => Self::Outcast,
        }
    }
}

/// An admin, member or ban of a persistent room as storage keeps it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) struct StoredAffiliation {
    /// A normalized bare JID, or a bare domain.
    pub(in crate::muc) jid: Arc<str>,
    pub(in crate::muc) affiliation: Listed,
    /// Kept only for an outcast.
    pub(in crate::muc) reason: Option<Arc<str>>,
    /// The reserved nickname, which an outcast never holds.
    pub(in crate::muc) nick: Option<Arc<str>>,
}

impl StoredAffiliation {
    /// Replaces the contents of `out` with the stored value: the affiliation byte, then the reason of an
    /// outcast or the reserved nickname of an admin or member.
    pub(in crate::muc) fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
        out.push(match self.affiliation {
            Listed::Admin => ADMIN,
            Listed::Member => MEMBER,
            Listed::Outcast => OUTCAST,
        });
        let text = match self.affiliation {
            Listed::Admin | Listed::Member => &self.nick,
            Listed::Outcast => &self.reason,
        };
        if let Some(text) = text {
            out.extend_from_slice(text.as_bytes());
        }
    }

    /// The address, nickname and reason bytes that the entry counts against the room's limit.
    pub(in crate::muc) fn bytes(&self) -> usize {
        self.jid.len()
            + self.nick.as_deref().map_or(0, str::len)
            + self.reason.as_deref().map_or(0, str::len)
    }

    /// None for a value that this codec did not write, or for an address that no affiliation can name.
    pub(in crate::muc) fn decode(jid: &str, value: &[u8]) -> Option<Self> {
        if jid.is_empty() || jid.len() > MAX_BARE_JID_BYTES {
            return None;
        }
        let (&code, text) = value.split_first()?;
        let affiliation = match code {
            ADMIN => Listed::Admin,
            MEMBER => Listed::Member,
            OUTCAST => Listed::Outcast,
            _ => return None,
        };
        let max = match affiliation {
            Listed::Admin | Listed::Member => MAX_RESERVED_NICK_BYTES,
            Listed::Outcast => MAX_ADMIN_REASON_BYTES,
        };
        if text.len() > max {
            return None;
        }
        let text = Some(std::str::from_utf8(text).ok()?)
            .filter(|text| !text.is_empty())
            .map(Arc::from);
        let (reason, nick) = match affiliation {
            Listed::Admin | Listed::Member => (None, text),
            Listed::Outcast => (text, None),
        };
        Some(Self {
            jid: jid.into(),
            affiliation,
            reason,
            nick,
        })
    }
}
