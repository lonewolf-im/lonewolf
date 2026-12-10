// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::{MucRoomError, MucRoomWrites};
use lonewolf_storage::{Storage, StorageError, WriteTransaction};

use super::forgotten::Forgotten;
use crate::ExtensionFuture;

#[derive(Debug)]
pub(in crate::muc) enum StoreError {
    /// The owner's account is being deleted, so nothing was written.
    OwnerForgotten,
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

/// Writes the room records of one conference domain, each change in its own write transaction.
pub(in crate::muc) trait RoomStore: Send + Sync + 'static {
    /// Stores the record of a room that `owner`, a bare JID, owns.
    fn put<'a>(
        &'a self,
        room: &'a str,
        owner: &'a str,
        record: &'a [u8],
    ) -> ExtensionFuture<'a, Result<(), StoreError>>;

    /// Reports whether a record existed.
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
}

impl<S: Storage> RoomStore for StoredRooms<S> {
    fn put<'a>(
        &'a self,
        room: &'a str,
        owner: &'a str,
        record: &'a [u8],
    ) -> ExtensionFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            // Checked only once this write holds the writer, so a write that waited behind an account deletion or an
            // operator destroy sees the owner or the room that it listed.
            if self.forgotten.contains(owner) {
                return Err(StoreError::OwnerForgotten);
            }
            if self.forgotten.is_fenced(&self.domain, room) {
                return Err(StoreError::RoomDestroyed);
            }
            write.put_muc_room(&self.domain, room, record).await?;
            Ok(write.commit().await?)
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
