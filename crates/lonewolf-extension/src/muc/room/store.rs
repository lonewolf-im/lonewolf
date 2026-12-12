// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::{MAX_MUC_AFFILIATION_BYTES, MucRoomError, MucRoomWrites};
use lonewolf_storage::{Storage, StorageError, WriteTransaction};

use super::RoomRecord;
use super::forgotten::Forgotten;
use super::rows::StoredAffiliation;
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
    /// Stores `record` and the entries that `lists` changes.
    fn put<'a>(
        &'a self,
        room: &'a str,
        record: &'a [u8],
        lists: Option<&'a StoredLists>,
    ) -> ExtensionFuture<'a, Result<(), StoreError>>;

    /// Stores the entries `put` and removes the entries of the addresses `delete`.
    fn put_affiliations<'a>(
        &'a self,
        room: &'a str,
        put: &'a [StoredAffiliation],
        delete: &'a [Arc<str>],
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

    async fn put_rows(
        &self,
        write: &mut S::Write,
        room: &str,
        rows: &[StoredAffiliation],
    ) -> Result<(), MucRoomError> {
        let mut value = Vec::with_capacity(MAX_MUC_AFFILIATION_BYTES);
        for row in rows {
            row.encode(&mut value);
            write
                .put_muc_affiliation(&self.domain, room, &row.jid, &value)
                .await?;
        }
        Ok(())
    }
}

impl<S: Storage> RoomStore for StoredRooms<S> {
    fn put<'a>(
        &'a self,
        room: &'a str,
        record: &'a [u8],
        lists: Option<&'a StoredLists>,
    ) -> ExtensionFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            let rows = match lists {
                Some(StoredLists::Replace(rows) | StoredLists::Change { put: rows, .. }) => {
                    &rows[..]
                }
                None => &[],
            };
            let listed = rows.iter().map(|row| &*row.jid);
            self.admit(room, RoomRecord::names(record).chain(listed))?;
            match lists {
                Some(StoredLists::Replace(rows)) => {
                    write.delete_muc_room(&self.domain, room).await?;
                    self.put_rows(&mut write, room, rows).await?;
                }
                Some(StoredLists::Change { put, delete }) => {
                    self.put_rows(&mut write, room, put).await?;
                    for jid in delete {
                        write
                            .delete_muc_affiliation(&self.domain, room, jid)
                            .await?;
                    }
                }
                None => {}
            }
            write.put_muc_room(&self.domain, room, record).await?;
            Ok(write.commit().await?)
        })
    }

    fn put_affiliations<'a>(
        &'a self,
        room: &'a str,
        put: &'a [StoredAffiliation],
        delete: &'a [Arc<str>],
    ) -> ExtensionFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            self.admit(room, put.iter().map(|row| &*row.jid))?;
            self.put_rows(&mut write, room, put).await?;
            for jid in delete {
                write
                    .delete_muc_affiliation(&self.domain, room, jid)
                    .await?;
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
