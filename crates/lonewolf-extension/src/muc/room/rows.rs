// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::MAX_MUC_AFFILIATION_BYTES;

use super::Affiliation;
use crate::muc::admin::{MAX_ADMIN_REASON_BYTES, MAX_BARE_JID_BYTES};

const ADMIN: u8 = 1;
const MEMBER: u8 = 2;
const OUTCAST: u8 = 3;

const _: () = assert!(MAX_ADMIN_REASON_BYTES < MAX_MUC_AFFILIATION_BYTES);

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
}

impl StoredAffiliation {
    /// Replaces the contents of `out` with the stored value: the affiliation byte, then the reason.
    pub(in crate::muc) fn encode(&self, out: &mut Vec<u8>) {
        out.clear();
        out.push(match self.affiliation {
            Listed::Admin => ADMIN,
            Listed::Member => MEMBER,
            Listed::Outcast => OUTCAST,
        });
        if let Some(reason) = &self.reason {
            out.extend_from_slice(reason.as_bytes());
        }
    }

    /// The address and reason bytes that the entry counts against the room's limit.
    pub(in crate::muc) fn bytes(&self) -> usize {
        self.jid.len() + self.reason.as_deref().map_or(0, str::len)
    }

    /// None for a value that this codec did not write, or for an address that no affiliation can name.
    pub(in crate::muc) fn decode(jid: &str, value: &[u8]) -> Option<Self> {
        if jid.is_empty() || jid.len() > MAX_BARE_JID_BYTES {
            return None;
        }
        let (&code, reason) = value.split_first()?;
        let affiliation = match code {
            ADMIN => Listed::Admin,
            MEMBER => Listed::Member,
            OUTCAST => Listed::Outcast,
            _ => return None,
        };
        let reason = match affiliation {
            Listed::Outcast if reason.len() <= MAX_ADMIN_REASON_BYTES => {
                Some(std::str::from_utf8(reason).ok()?).filter(|reason| !reason.is_empty())
            }
            Listed::Admin | Listed::Member if reason.is_empty() => None,
            Listed::Admin | Listed::Member | Listed::Outcast => return None,
        };
        Some(Self {
            jid: jid.into(),
            affiliation,
            reason: reason.map(Arc::from),
        })
    }
}
