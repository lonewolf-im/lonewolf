// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::num::NonZeroUsize;

use lonewolf_storage::muc::{MucRoomError, MucRoomReads, StoredMucRoom};
use lonewolf_storage::{Storage, StorageError, StorageErrorKind};
use lonewolf_util::arena::ChunkAllocator;
use zeroize::Zeroize;

use super::room::{Registry, RoomRecord};
use crate::service::{RoomFacts, ServiceRoom, ServiceRoomState};

pub(in crate::muc) fn storage_error(error: MucRoomError) -> StorageError {
    match error {
        MucRoomError::Storage(error) => error,
        MucRoomError::TooLarge => StorageError::new(StorageErrorKind::Other),
    }
}

/// One page of the stored rooms of `domain`, read without a running service, as for a conference domain that is no
/// longer configured. Leaves every record as stored.
///
/// # Errors
///
/// Returns the storage error when the page cannot be read.
pub async fn stored_rooms<S: Storage>(
    storage: &S,
    domain: &str,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<ServiceRoom>, StorageError> {
    let mut records = read_page(storage, domain, after, limit).await?;
    Ok(records.0.iter_mut().map(stored_row).collect())
}

/// One page of the rooms of `domain`: its stored records merged with what `registry` holds, which wins on an equal ID.
pub(in crate::muc) async fn operator_rooms<A: ChunkAllocator, S: Storage>(
    registry: &Registry<A>,
    domain: &str,
    storage: &S,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<ServiceRoom>, StorageError> {
    let mut records = read_page(storage, domain, after, limit).await?;
    let live = registry.census(after, limit);
    let mut rows = Vec::with_capacity(limit.get().min(records.0.len() + live.len()));
    let mut stored = records.0.iter_mut().peekable();
    let mut live = live.into_iter().peekable();
    while rows.len() < limit.get() {
        let order = match (stored.peek(), live.peek()) {
            (None, None) => break,
            (Some(record), Some((room, _))) => record.room.cmp(room),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
        };
        if order == Ordering::Equal {
            stored.next();
        }
        let row = if order == Ordering::Less {
            stored.next().map(stored_row)
        } else {
            live.next().map(|(room, facts)| ServiceRoom {
                room,
                state: ServiceRoomState::Live(facts),
            })
        };
        rows.extend(row);
    }
    Ok(rows)
}

/// Stored records, whose bytes hold room passwords, wiped when dropped.
struct Records(Vec<StoredMucRoom>);

impl Drop for Records {
    fn drop(&mut self) {
        for stored in &mut self.0 {
            stored.record.zeroize();
        }
    }
}

async fn read_page<S: Storage>(
    storage: &S,
    domain: &str,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Records, StorageError> {
    let read = storage.begin_read().await?;
    let page = read
        .muc_rooms_after(domain, after, limit)
        .await
        .map_err(storage_error)?;
    Ok(Records(page))
}

/// Takes the room ID out of `stored`, which stays only to be wiped.
fn stored_row(stored: &mut StoredMucRoom) -> ServiceRoom {
    let state = match RoomRecord::decode(&stored.record) {
        Ok(record) => ServiceRoomState::Stored(RoomFacts {
            owner: record.owner,
            persistent: true,
            public: record.config.public,
            occupants: 0,
        }),
        Err(_) => ServiceRoomState::Undecodable,
    };
    ServiceRoom {
        room: std::mem::take(&mut stored.room),
        state,
    }
}
