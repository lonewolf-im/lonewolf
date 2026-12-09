// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use lonewolf_storage::muc::{MucRoomError, MucRoomWrites};
use lonewolf_storage::{Storage, WriteTransaction};

use crate::ExtensionFuture;

/// Writes the room records of one conference domain, each change in its own write transaction.
pub(in crate::muc) trait RoomStore: Send + Sync + 'static {
    fn put<'a>(
        &'a self,
        room: &'a str,
        record: &'a [u8],
    ) -> ExtensionFuture<'a, Result<(), MucRoomError>>;

    fn delete<'a>(&'a self, room: &'a str) -> ExtensionFuture<'a, Result<(), MucRoomError>>;
}

pub(in crate::muc) struct StoredRooms<S: Storage> {
    storage: S,
    domain: Arc<str>,
}

impl<S: Storage> StoredRooms<S> {
    pub(in crate::muc) fn new(storage: S, domain: Arc<str>) -> Self {
        Self { storage, domain }
    }
}

impl<S: Storage> RoomStore for StoredRooms<S> {
    fn put<'a>(
        &'a self,
        room: &'a str,
        record: &'a [u8],
    ) -> ExtensionFuture<'a, Result<(), MucRoomError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            write.put_muc_room(&self.domain, room, record).await?;
            Ok(write.commit().await?)
        })
    }

    fn delete<'a>(&'a self, room: &'a str) -> ExtensionFuture<'a, Result<(), MucRoomError>> {
        Box::pin(async move {
            let mut write = self.storage.begin_write().await?;
            write.delete_muc_room(&self.domain, room).await?;
            Ok(write.commit().await?)
        })
    }
}
