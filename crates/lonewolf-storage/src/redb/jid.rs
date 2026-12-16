// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::{Jid, JidError, JidRef, MAX_JID_LEN};

use crate::roster::RosterJid;
use crate::{StorageError, StorageErrorKind};

/// Returns `None` for an address that is not canonical, so that one row cannot make the rest of a list unreadable.
pub(crate) fn decode_contact(owner: &str, text: &str) -> Result<Option<RosterJid>, StorageError> {
    match with_canonical_jid(text, MAX_JID_LEN, |jid| Ok(RosterJid::from(jid))) {
        Ok(jid) => Ok(Some(jid)),
        Err(error) if error.kind() == StorageErrorKind::CorruptData => {
            tracing::warn!(
                owner_jid = ?owner,
                outcome = "undecodable",
                "stored contact skipped"
            );
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

pub(crate) fn with_canonical_jid<T>(
    text: &str,
    max_len: usize,
    convert: impl for<'a> FnOnce(JidRef<'a>) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    if text.len() > max_len {
        return Err(StorageError::new(StorageErrorKind::CorruptData));
    }
    let mut arena = Arena::try_new(ArenaConfig::default())
        .map_err(|error| StorageError::with_source(StorageErrorKind::Other, error))?;
    let jid = Jid::parse_in(text, &mut arena).map_err(|error| {
        let kind = match error {
            JidError::AllocationFailed(_) | JidError::AccessFailed(_) => StorageErrorKind::Other,
            _ => StorageErrorKind::CorruptData,
        };
        StorageError::with_source(kind, error)
    })?;
    let jid = jid
        .resolve(&arena)
        .map_err(|error| StorageError::with_source(StorageErrorKind::Other, error))?;
    // Normalizing stored keys would break cursor ordering and hide corruption.
    if jid.as_str() != text {
        return Err(StorageError::new(StorageErrorKind::CorruptData));
    }
    convert(jid)
}
