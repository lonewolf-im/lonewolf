// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::{Jid, JidError, JidRef, MAX_JID_LEN};

use crate::roster::RosterJid;
use crate::{StorageError, StorageErrorKind};

/// Returns `None` for an address that is not canonical, so that one row cannot make the rest of a list unreadable.
pub(crate) fn decode_contact(text: &str) -> Result<Option<RosterJid>, StorageError> {
    match with_stored_jid(text, MAX_JID_LEN, Jid::parse_in, |jid| {
        Ok(RosterJid::from(jid))
    }) {
        Ok(jid) => Ok(Some(jid)),
        Err(error) if error.kind() == StorageErrorKind::CorruptData => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn report_skipped(owner: &str, list: &'static str, skipped: usize) {
    if skipped > 0 {
        tracing::warn!(
            owner_jid = ?owner,
            list,
            skipped,
            outcome = "undecodable",
            "stored contacts skipped"
        );
    }
}

pub(crate) fn with_stored_jid<T>(
    text: &str,
    max_len: usize,
    parse: impl FnOnce(&str, &mut Arena) -> Result<Jid, JidError>,
    convert: impl for<'a> FnOnce(JidRef<'a>) -> Result<T, StorageError>,
) -> Result<T, StorageError> {
    if text.len() > max_len {
        return Err(StorageError::new(StorageErrorKind::CorruptData));
    }
    let mut arena = Arena::try_new(ArenaConfig::default())
        .map_err(|error| StorageError::with_source(StorageErrorKind::Other, error))?;
    let jid = parse(text, &mut arena).map_err(|error| {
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
