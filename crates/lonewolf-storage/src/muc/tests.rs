// SPDX-License-Identifier: Apache-2.0

use ::redb::{ReadableDatabase, ReadableTable, ReadableTableMetadata};
use futures_executor::block_on;

use super::redb::{MUC_AFFILIATIONS, MUC_ROOMS};
use super::{MucRoomWrites, StoredMucRoom};
use crate::RedbStorage;
use crate::tests::{TestResult, write};

#[test]
fn stored_muc_room_debug_omits_the_record() {
    let room = StoredMucRoom {
        room: Box::from("coven"),
        record: Box::from(&b"private subject"[..]),
    };
    assert_eq!(
        format!("{room:?}"),
        r#"StoredMucRoom { room: "coven", .. }"#
    );
}

#[test]
fn initialize_keeps_existing_muc_rooms() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let storage = RedbStorage::open(&path)?;
    block_on(write(&storage, async |writer| {
        writer
            .put_muc_room("conference.example.com", "coven", b"\0owner\xff")
            .await?;
        writer
            .put_muc_room("conference.example.com", "witches", b"")
            .await?;
        writer
            .put_muc_room("conference.example.org", "coven", b"other")
            .await
    }))?;
    let records = |storage: &RedbStorage| -> TestResult<Vec<(String, String, Vec<u8>)>> {
        let reader = storage.as_ref().begin_read()?;
        let table = reader.open_table(MUC_ROOMS)?;
        let mut records = Vec::new();
        for entry in table.iter()? {
            let (key, record) = entry?;
            let (service, room) = key.value();
            records.push((service.to_owned(), room.to_owned(), record.value().to_vec()));
        }
        Ok(records)
    };
    let before = records(&storage)?;
    assert_eq!(before.len(), 3);
    drop(storage);

    let reopened = RedbStorage::open(&path)?;
    assert_eq!(records(&reopened)?, before);
    Ok(())
}

#[test]
fn opening_a_database_without_the_affiliation_table_adds_it_and_keeps_room_records() -> TestResult {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("storage.redb");
    let storage = RedbStorage::open(&path)?;
    block_on(write(&storage, async |writer| {
        writer
            .put_muc_room("conference.example.com", "coven", b"\0owner\xff")
            .await?;
        writer
            .put_muc_room("conference.example.org", "coven", b"other")
            .await
    }))?;
    let transaction = storage.as_ref().begin_write()?;
    assert!(transaction.delete_table(MUC_AFFILIATIONS)?);
    transaction.commit()?;
    let records = |storage: &RedbStorage| -> TestResult<Vec<(String, String, Vec<u8>)>> {
        let reader = storage.as_ref().begin_read()?;
        let mut records = Vec::new();
        for entry in reader.open_table(MUC_ROOMS)?.iter()? {
            let (key, record) = entry?;
            let (service, room) = key.value();
            records.push((service.to_owned(), room.to_owned(), record.value().to_vec()));
        }
        Ok(records)
    };
    let before = records(&storage)?;
    drop(storage);

    let reopened = RedbStorage::open(&path)?;
    assert_eq!(records(&reopened)?, before);
    let reader = reopened.as_ref().begin_read()?;
    assert!(reader.open_table(MUC_AFFILIATIONS)?.is_empty()?);
    Ok(())
}
