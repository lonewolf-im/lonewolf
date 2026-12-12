// SPDX-License-Identifier: Apache-2.0

pub(crate) mod redb;

use std::error::Error;
use std::fmt;
use std::future::Future;
use std::num::NonZeroUsize;

use crate::StorageError;

pub const MAX_MUC_ROOM_BYTES: usize = 16_384;
/// One affiliation byte and a reason of at most 256 bytes.
pub const MAX_MUC_AFFILIATION_BYTES: usize = 257;

#[derive(Eq, PartialEq)]
pub struct StoredMucRoom {
    pub room: Box<str>,
    pub record: Box<[u8]>,
}

impl fmt::Debug for StoredMucRoom {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredMucRoom")
            .field("room", &self.room)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct StoredMucAffiliation {
    pub jid: Box<str>,
    pub value: Box<[u8]>,
}

#[derive(Debug)]
pub enum MucRoomError {
    TooLarge,
    Storage(StorageError),
}

/// Keys are the conference domain and room localpart, and for an affiliation also its address, compared byte for byte
/// as given.
pub trait MucRoomReads {
    /// Returns up to `limit` rooms of `service` in room order, starting after `after`.
    ///
    /// A missing `after` room is a valid cursor. Records are returned as stored,
    /// without checking the write limit.
    fn muc_rooms_after(
        &self,
        service: &str,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<StoredMucRoom>, MucRoomError>> + Send;

    /// Returns up to `limit` affiliations of `room` in address order, starting after `after`.
    ///
    /// A missing `after` address is a valid cursor. Values are returned as stored, without checking the write limit.
    fn muc_affiliations_after(
        &self,
        service: &str,
        room: &str,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<StoredMucAffiliation>, MucRoomError>> + Send;
}

pub trait MucRoomWrites {
    /// Inserts or replaces the record, refusing one longer than [`MAX_MUC_ROOM_BYTES`].
    fn put_muc_room(
        &mut self,
        service: &str,
        room: &str,
        record: &[u8],
    ) -> impl Future<Output = Result<(), MucRoomError>> + Send;

    /// Deletes the record and every affiliation of the room, and reports whether a record existed.
    fn delete_muc_room(
        &mut self,
        service: &str,
        room: &str,
    ) -> impl Future<Output = Result<bool, MucRoomError>> + Send;

    /// Inserts or replaces the affiliation, refusing a value longer than [`MAX_MUC_AFFILIATION_BYTES`].
    fn put_muc_affiliation(
        &mut self,
        service: &str,
        room: &str,
        jid: &str,
        value: &[u8],
    ) -> impl Future<Output = Result<(), MucRoomError>> + Send;

    /// Reports whether the affiliation existed.
    fn delete_muc_affiliation(
        &mut self,
        service: &str,
        room: &str,
        jid: &str,
    ) -> impl Future<Output = Result<bool, MucRoomError>> + Send;
}

impl fmt::Display for MucRoomError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge => formatter.write_str("MUC room data exceeds its byte limit"),
            Self::Storage(error) => write!(formatter, "MUC room storage failed: {error}"),
        }
    }
}

impl Error for MucRoomError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::TooLarge => None,
            Self::Storage(error) => Some(error),
        }
    }
}

impl From<StorageError> for MucRoomError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

#[cfg(test)]
mod tests;
