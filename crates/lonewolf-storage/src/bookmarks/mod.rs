// SPDX-License-Identifier: Apache-2.0

//! Marks that record which legacy bookmarks of an account need no further import.

pub mod redb;

use std::error::Error;
use std::fmt;
use std::future::Future;

use crate::StorageError;
use crate::account::AccountKey;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BookmarkSource {
    PrivateXml,
    LegacyNode,
}

#[derive(Debug)]
pub enum BookmarkError {
    Storage(StorageError),
}

impl fmt::Display for BookmarkError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage(error) => write!(formatter, "bookmark mark storage failed: {error}"),
        }
    }
}

impl Error for BookmarkError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Storage(error) => Some(error),
        }
    }
}

impl From<StorageError> for BookmarkError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

pub trait BookmarkReads {
    /// True when the stored legacy data of this method needs no import.
    fn bookmarks_imported(
        &self,
        owner: &AccountKey,
        source: BookmarkSource,
    ) -> impl Future<Output = Result<bool, BookmarkError>> + Send;
}

/// Drop the transaction after a [`BookmarkError::Storage`] error to abort every change.
pub trait BookmarkWrites {
    /// Idempotent. Never checks the account, so the caller must check in the same transaction that it
    /// exists.
    fn mark_bookmarks_imported(
        &mut self,
        owner: &AccountKey,
        source: BookmarkSource,
    ) -> impl Future<Output = Result<(), BookmarkError>> + Send;

    /// Removes every mark of the account and succeeds when there is none.
    fn clear_bookmark_marks(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), BookmarkError>> + Send;
}

#[cfg(test)]
mod tests;
