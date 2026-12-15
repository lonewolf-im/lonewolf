// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_storage::muc::{MucRoomError, MucRoomReads, MucRoomWrites, StoredMucRoom};
use lonewolf_storage::{Storage, StorageError, StorageErrorKind, WriteTransaction};
use lonewolf_util::arena::ChunkAllocator;
use zeroize::Zeroize;

use super::room::operator::destroy;
use super::room::{Forgotten, Registry, RoomRecord, StoredRooms};
use crate::service::{RoomDestruction, RoomFacts, ServiceRoom, ServiceRoomState};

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
    Ok(merge(&mut records, registry.census(after, limit), limit))
}

/// Deletes the stored record `room` of `domain` without a running service, as for a conference domain that is no
/// longer configured. Returns whether a record existed.
///
/// # Errors
///
/// Returns the storage error when the record cannot be deleted.
pub async fn delete_stored_room<S: Storage>(
    storage: &S,
    domain: &str,
    room: &str,
) -> Result<bool, StorageError> {
    let mut write = storage.begin_write().await?;
    let existed = write
        .delete_muc_room(domain, room)
        .await
        .map_err(storage_error)?;
    write.commit().await?;
    Ok(existed)
}

/// Destroys `room` of the conference domain that `registry` serves, for the operator.
pub(in crate::muc) async fn operator_destroy<A: ChunkAllocator, S: Storage>(
    registry: &Registry<A>,
    storage: &S,
    forgotten: &Arc<Forgotten>,
    room: &str,
    reason: Option<&str>,
) -> Result<RoomDestruction, StorageError> {
    let domain = registry.domain();
    let store = StoredRooms::new(storage.clone(), Arc::clone(domain), Arc::clone(forgotten));
    let destruction = destroy(registry, &store, forgotten, domain, room, reason)
        .await
        .map_err(storage_error)?;
    let outcome = match &destruction {
        RoomDestruction::Absent => "absent",
        RoomDestruction::Destroyed => "destroyed",
        RoomDestruction::Ending(_) => "ending",
    };
    tracing::info!(
        service_domain = &**domain,
        room,
        outcome,
        "operator destroy"
    );
    Ok(destruction)
}

/// Leaves every record in `records`, so that all of them are wiped, including those skipped or past `limit`.
fn merge(
    records: &mut Records,
    live: Vec<(Box<str>, RoomFacts)>,
    limit: NonZeroUsize,
) -> Vec<ServiceRoom> {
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
    rows
}

/// Stored records, whose bytes hold room passwords, wiped when dropped.
struct Records(Vec<StoredMucRoom>);

impl Records {
    fn wipe(&mut self) {
        for stored in &mut self.0 {
            stored.record.zeroize();
        }
    }
}

impl Drop for Records {
    fn drop(&mut self) {
        self.wipe();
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
            owners: record.owners.into_iter().map(|owner| owner.jid).collect(),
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

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use lonewolf_storage::muc::StoredMucRoom;

    use super::{Records, merge};
    use crate::muc::tests::support::record;
    use crate::service::RoomFacts;

    #[test]
    fn merge_keeps_every_record_it_reads_for_the_wipe() {
        let stored = |room: &str| StoredMucRoom {
            room: room.into(),
            record: record("alice@localhost").into(),
        };
        let mut records = Records(vec![stored("a"), stored("b"), stored("c")]);
        let facts = RoomFacts {
            owners: Box::new(["bob@localhost".into()]),
            persistent: false,
            public: false,
            occupants: 1,
        };

        let rows = merge(
            &mut records,
            vec![("b".into(), facts)],
            NonZeroUsize::new(2).unwrap(),
        );
        let ids: Vec<&str> = rows.iter().map(|row| &*row.room).collect();
        assert_eq!(ids, ["a", "b"]);
        records.wipe();
        assert_eq!(records.0.len(), 3);
        assert!(
            records
                .0
                .iter()
                .all(|stored| !stored.record.is_empty()
                    && stored.record.iter().all(|&byte| byte == 0)),
            "the used, the skipped and the unused record are all wiped"
        );
    }
}
