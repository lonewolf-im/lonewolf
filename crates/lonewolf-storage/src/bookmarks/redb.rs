// SPDX-License-Identifier: Apache-2.0

use ::redb::{ReadableTable, TableDefinition, WriteTransaction};

use super::{BookmarkError, BookmarkReads, BookmarkSource, BookmarkWrites};
use crate::StorageError;
use crate::account::AccountKey;
use crate::redb::{RedbBackendRead, RedbBackendWrite, storage_error};

pub(crate) const MARKS: TableDefinition<(&str, u8), ()> =
    TableDefinition::new("lonewolf_bookmark_marks");

pub(crate) fn initialize(transaction: &WriteTransaction) -> Result<(), StorageError> {
    transaction.open_table(MARKS).map_err(storage_error)?;
    Ok(())
}

/// Stored in mark keys, so a value must never change.
fn source_code(source: BookmarkSource) -> u8 {
    match source {
        BookmarkSource::PrivateXml => 0,
        BookmarkSource::LegacyNode => 1,
    }
}

macro_rules! bookmark_reads {
    ($handle:ty) => {
        impl BookmarkReads for $handle {
            async fn bookmarks_imported(
                &self,
                owner: &AccountKey,
                source: BookmarkSource,
            ) -> Result<bool, BookmarkError> {
                let owner = Box::<str>::from(owner.as_str());
                self.read(move |transaction| {
                    let table = transaction.open_table(MARKS).map_err(storage_error)?;
                    let mark = table
                        .get((owner.as_ref(), source_code(source)))
                        .map_err(storage_error)?;
                    Ok(mark.is_some())
                })
                .await
            }
        }
    };
}

bookmark_reads!(RedbBackendRead);
bookmark_reads!(RedbBackendWrite);

impl BookmarkWrites for RedbBackendWrite {
    async fn mark_bookmarks_imported(
        &mut self,
        owner: &AccountKey,
        source: BookmarkSource,
    ) -> Result<(), BookmarkError> {
        let owner = Box::<str>::from(owner.as_str());
        self.run(move |transaction| {
            transaction
                .open_table(MARKS)
                .map_err(storage_error)?
                .insert((owner.as_ref(), source_code(source)), ())
                .map_err(storage_error)?;
            Ok(())
        })
        .await
    }

    async fn clear_bookmark_marks(&mut self, owner: &AccountKey) -> Result<(), BookmarkError> {
        let owner = Box::<str>::from(owner.as_str());
        self.run(move |transaction| {
            transaction
                .open_table(MARKS)
                .map_err(storage_error)?
                .retain_in(
                    (owner.as_ref(), u8::MIN)..=(owner.as_ref(), u8::MAX),
                    |_, ()| false,
                )
                .map_err(storage_error)?;
            Ok(())
        })
        .await
    }
}
