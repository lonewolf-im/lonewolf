// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::{MAX_MUC_AFFILIATION_BYTES, MucRoomError, MucRoomWrites};
use lonewolf_storage::{Storage, StorageError, WriteTransaction};

use super::forgotten::Forgotten;
use super::rows::StoredAffiliation;
use super::{RoomRecord, RoomWrite};
use crate::ExtensionFuture;

#[derive(Debug)]
pub(in crate::muc) enum StoreError {
    /// The record or a stored entry names an account whose deletion is in progress, so nothing was written.
    AccountForgotten,
    /// The operator is destroying the room, so nothing was written.
    RoomDestroyed,
    Room(MucRoomError),
}

impl From<MucRoomError> for StoreError {
    fn from(error: MucRoomError) -> Self {
        Self::Room(error)
    }
}

impl From<StorageError> for StoreError {
    fn from(error: StorageError) -> Self {
        Self::Room(error.into())
    }
}

/// The stored entries that a record write changes in the same transaction.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::muc) enum StoredLists {
    /// Replaces every stored entry of the room.
    Replace(Vec<StoredAffiliation>),
    /// Stores the entries `put` and removes the entries of the addresses `delete`.
    Change {
        put: Vec<StoredAffiliation>,
        delete: Vec<Arc<str>>,
    },
}

/// Writes the room records and stored lists of one conference domain, each change in its own write transaction.
pub(in crate::muc) trait RoomStore: Send + Sync + 'static {
    fn write<'a>(
        &'a self,
        room: &'a str,
        change: RoomWrite,
    ) -> ExtensionFuture<'a, Result<(), StoreError>>;

    /// Reports whether `jid` had a stored entry.
    fn delete_affiliation<'a>(
        &'a self,
        room: &'a str,
        jid: &'a str,
    ) -> ExtensionFuture<'a, Result<bool, MucRoomError>>;

    /// Removes the record and every stored entry, and reports whether a record existed.
    fn delete<'a>(&'a self, room: &'a str) -> ExtensionFuture<'a, Result<bool, MucRoomError>>;
}

pub(in crate::muc) struct StoredRooms<S: Storage> {
    storage: S,
    domain: Arc<str>,
    forgotten: Arc<Forgotten>,
}

impl<S: Storage> StoredRooms<S> {
    pub(in crate::muc) fn new(storage: S, domain: Arc<str>, forgotten: Arc<Forgotten>) -> Self {
        Self {
            storage,
            domain,
            forgotten,
        }
    }

    /// Checked only once `write` holds the writer, so a write that waited behind an account deletion or an operator
    /// destroy sees the account or the room that it listed.
    fn admit<'a>(
        &self,
        room: &str,
        accounts: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), StoreError> {
        if self.forgotten.contains_any(accounts) {
            return Err(StoreError::AccountForgotten);
        }
        if self.forgotten.is_fenced(&self.domain, room) {
            return Err(StoreError::RoomDestroyed);
        }
        Ok(())
    }
}

impl<S: Storage> RoomStore for StoredRooms<S> {
    fn write<'a>(
        &'a self,
        room: &'a str,
        change: RoomWrite,
    ) -> ExtensionFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let (record, replaces, put, delete) = match &change {
                RoomWrite::Put { record, lists } => {
                    let (replaces, put, delete) = match lists {
                        Some(StoredLists::Replace(rows)) => (true, &rows[..], &[][..]),
                        Some(StoredLists::Change { put, delete }) => (false, &put[..], &delete[..]),
                        None => (false, &[][..], &[][..]),
                    };
                    (Some(&record[..]), replaces, put, delete)
                }
                RoomWrite::Affiliations { put, delete } => (None, false, &put[..], &delete[..]),
                RoomWrite::Delete => {
                    self.delete(room).await?;
                    return Ok(());
                }
            };
            let mut write = self.storage.begin_write().await?;
            let named = record.into_iter().flat_map(RoomRecord::names);
            self.admit(room, named.chain(put.iter().map(|row| &*row.jid)))?;
            if replaces {
                write.delete_muc_room(&self.domain, room).await?;
            }
            let mut value = Vec::with_capacity(MAX_MUC_AFFILIATION_BYTES);
            for row in put {
                row.encode(&mut value);
                write
                    .put_muc_affiliation(&self.domain, room, &row.jid, &value)
                    .await?;
            }
            for jid in delete {
                write
                    .delete_muc_affiliation(&self.domain, room, jid)
                    .await?;
            }
            if let Some(record) = record {
                write.put_muc_room(&self.domain, room, record).await?;
            }
            Ok(write.commit().await?)
        })
    }

    fn delete_affiliation<'a>(
        &'a self,
        room: &'a str,
        jid: &'a str,
    ) -> ExtensionFuture<'a, Result<bool, MucRoomError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            let existed = write
                .delete_muc_affiliation(&self.domain, room, jid)
                .await?;
            write.commit().await?;
            Ok(existed)
        })
    }

    fn delete<'a>(&'a self, room: &'a str) -> ExtensionFuture<'a, Result<bool, MucRoomError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            let existed = write.delete_muc_room(&self.domain, room).await?;
            write.commit().await?;
            Ok(existed)
        })
    }
}
