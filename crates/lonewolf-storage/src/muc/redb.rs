// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::ops::Bound;

use ::redb::{ReadableTable, TableDefinition, WriteTransaction};

use super::{MAX_MUC_ROOM_BYTES, MucRoomError, MucRoomReads, MucRoomWrites, StoredMucRoom};
use crate::StorageError;
use crate::redb::{RedbBackendRead, RedbBackendWrite, storage_error};

pub(crate) const MUC_ROOMS: TableDefinition<(&str, &str), &[u8]> =
    TableDefinition::new("lonewolf_muc_rooms");

pub(crate) fn initialize(transaction: &WriteTransaction) -> Result<(), StorageError> {
    transaction.open_table(MUC_ROOMS).map_err(storage_error)?;
    Ok(())
}

macro_rules! muc_room_reads {
    ($handle:ty) => {
        impl MucRoomReads for $handle {
            async fn muc_rooms_after(
                &self,
                service: &str,
                after: Option<&str>,
                limit: NonZeroUsize,
            ) -> Result<Vec<StoredMucRoom>, MucRoomError> {
                let service = Box::<str>::from(service);
                let after = after.map(Box::<str>::from);
                self.run(move |transaction| {
                    let table = transaction.open_table(MUC_ROOMS).map_err(storage_error)?;
                    rooms_after(&table, &service, after.as_deref(), limit)
                })
                .await
            }
        }
    };
}

muc_room_reads!(RedbBackendRead);
muc_room_reads!(RedbBackendWrite);

impl MucRoomWrites for RedbBackendWrite {
    async fn put_muc_room(
        &mut self,
        service: &str,
        room: &str,
        record: &[u8],
    ) -> Result<(), MucRoomError> {
        if record.len() > MAX_MUC_ROOM_BYTES {
            return Err(MucRoomError::TooLarge);
        }
        let service = Box::<str>::from(service);
        let room = Box::<str>::from(room);
        let record = Box::<[u8]>::from(record);
        self.run(move |transaction| {
            transaction
                .open_table(MUC_ROOMS)
                .map_err(storage_error)?
                .insert((service.as_ref(), room.as_ref()), record.as_ref())
                .map_err(storage_error)?;
            Ok(())
        })
        .await
    }

    async fn delete_muc_room(&mut self, service: &str, room: &str) -> Result<bool, MucRoomError> {
        let service = Box::<str>::from(service);
        let room = Box::<str>::from(room);
        self.run(move |transaction| {
            let mut table = transaction.open_table(MUC_ROOMS).map_err(storage_error)?;
            let removed = table
                .remove((service.as_ref(), room.as_ref()))
                .map_err(storage_error)?;
            Ok(removed.is_some())
        })
        .await
    }
}

fn rooms_after(
    table: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    service: &str,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<StoredMucRoom>, MucRoomError> {
    let end = service_end(service);
    let start = after.map_or(Bound::Included((service, "")), |room| {
        Bound::Excluded((service, room))
    });
    table
        .range((start, Bound::Excluded((end.as_str(), ""))))
        .map_err(storage_error)?
        .take(limit.get())
        .map(|entry| {
            let (key, record) = entry.map_err(storage_error)?;
            Ok(StoredMucRoom {
                room: Box::from(key.value().1),
                record: Box::from(record.value()),
            })
        })
        .collect()
}

/// Appending NUL gives the least string after `service`, so no other service sorts
/// between the two.
fn service_end(service: &str) -> String {
    let mut end = String::with_capacity(service.len() + 1);
    end.push_str(service);
    end.push('\0');
    end
}
