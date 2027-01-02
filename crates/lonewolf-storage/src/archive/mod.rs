// SPDX-License-Identifier: Apache-2.0

pub(crate) mod redb;

use std::fmt;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::str::FromStr;
use std::time::Instant;

use crate::StorageError;
use crate::account::AccountKey;
use crate::error::domain_error;
use crate::page::StoredPage;

pub const MAX_ARCHIVE_NAME_BYTES: usize = 2_047;
pub const MAX_ARCHIVE_PEER_BYTES: usize = 2_047;
pub const MAX_ARCHIVE_META_BYTES: usize = 8_192;
/// What each entry counts besides twice its peer, its metadata and its payload.
pub const ARCHIVE_ENTRY_OVERHEAD_BYTES: u64 = 64;

const SUB_MS_BITS: u32 = 12;
const MAX_SUB_MS: u64 = (1 << SUB_MS_BITS) - 1;
const MAX_UNIX_MS: u64 = (1 << 48) - 1;
const MAX_POSITION: u64 = (1 << 60) - 1;
const MAX_NONCE: u64 = (1 << 62) - 1;
const ID_TEXT_BYTES: usize = 36;

/// A UUID of version 7. Orders by position. The text form is the 36-character lowercase form of RFC 9562.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ArchiveId {
    position: u64,
    nonce: u64,
}

impl ArchiveId {
    /// `position` holds 60 bits and `nonce` 62 bits. Higher bits are dropped.
    pub const fn new(position: u64, nonce: u64) -> Self {
        Self {
            position: position & MAX_POSITION,
            nonce: nonce & MAX_NONCE,
        }
    }

    /// The first position of the millisecond `unix_ms`. A time that does not fit an ID counts as the last one that does.
    pub const fn first_position(unix_ms: u64) -> u64 {
        if unix_ms > MAX_UNIX_MS {
            MAX_UNIX_MS << SUB_MS_BITS
        } else {
            unix_ms << SUB_MS_BITS
        }
    }

    /// The last position of the millisecond `unix_ms`, with the same limit as [`Self::first_position`].
    pub const fn last_position(unix_ms: u64) -> u64 {
        Self::first_position(unix_ms) | MAX_SUB_MS
    }

    /// The entry's timestamp: milliseconds since the Unix epoch.
    pub const fn unix_ms(self) -> u64 {
        self.position >> SUB_MS_BITS
    }

    pub const fn position(self) -> u64 {
        self.position
    }

    pub const fn nonce(self) -> u64 {
        self.nonce
    }
}

impl fmt::Display for ArchiveId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { position, nonce } = *self;
        write!(
            formatter,
            "{:08x}-{:04x}-7{:03x}-{:04x}-{:012x}",
            position >> 28,
            (position >> 12) & 0xffff,
            position & MAX_SUB_MS,
            0x8000 | (nonce >> 48),
            nonce & 0xffff_ffff_ffff,
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveIdError;

impl fmt::Display for ArchiveIdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("text is not a lowercase UUID of version 7")
    }
}

impl std::error::Error for ArchiveIdError {}

impl FromStr for ArchiveId {
    type Err = ArchiveIdError;

    /// Accepts only the form that `Display` writes, so an ID has one text form.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        if text.len() != ID_TEXT_BYTES {
            return Err(ArchiveIdError);
        }
        let mut bits = 0u128;
        for (index, byte) in text.bytes().enumerate() {
            let digit = match (index, byte) {
                (8 | 13 | 18 | 23, b'-') => continue,
                (8 | 13 | 18 | 23, _) => return Err(ArchiveIdError),
                (_, b'0'..=b'9') => byte - b'0',
                (_, b'a'..=b'f') => byte - b'a' + 10,
                _ => return Err(ArchiveIdError),
            };
            bits = (bits << 4) | u128::from(digit);
        }
        let high = (bits >> 64) as u64;
        let low = bits as u64;
        if (high >> 12) & 0xf != 7 || low >> 62 != 0b10 {
            return Err(ArchiveIdError);
        }
        let position = ((high >> 16) << SUB_MS_BITS) | (high & MAX_SUB_MS);
        Ok(Self::new(position, low))
    }
}

/// The stored record an archive belongs to.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ArchiveGuard {
    Account(AccountKey),
    MucRoom { service: Box<str>, room: Box<str> },
}

pub struct NewArchiveEntry {
    pub archive: Box<str>,
    pub guard: ArchiveGuard,
    /// Microseconds since the Unix epoch.
    pub received_at: u64,
    pub peer: Box<str>,
    pub meta: Box<[u8]>,
    pub payload: Box<[u8]>,
    /// Limits the whole archive, this entry included.
    pub max_bytes: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveAppend {
    Stored {
        id: ArchiveId,
        evicted: u32,
    },
    /// The guard's record does not exist, so nothing was written.
    GuardMissing,
    /// The metadata is over its constant, or the entry alone exceeds `max_bytes`. Nothing was written.
    TooLarge,
}

/// The page record is the metadata followed by the payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveEntryHeader {
    pub id: ArchiveId,
    pub meta_len: u16,
}

pub type ArchivePage = StoredPage<ArchiveEntryHeader>;

#[derive(Clone, Eq, PartialEq)]
pub struct StoredArchiveEntry {
    pub id: ArchiveId,
    pub peer: Box<str>,
    pub meta: Box<[u8]>,
    pub payload: Box<[u8]>,
}

impl fmt::Debug for StoredArchiveEntry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StoredArchiveEntry")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveOrder {
    OldestFirst,
    NewestFirst,
}

/// Both bounds are inclusive positions.
#[derive(Clone, Copy, Debug)]
pub struct ArchiveRange<'a> {
    pub from: u64,
    pub through: u64,
    pub peer: Option<&'a str>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArchiveUsage {
    /// The guard of the newest append.
    pub guard: ArchiveGuard,
    pub entries: u64,
    pub bytes: u64,
    /// Survives the removal of the entries.
    pub last_position: u64,
}

/// Ends a call of [`ArchiveWrites::trim_archive`] at the first limit that it reaches, but never before one entry.
#[derive(Clone, Copy, Debug)]
pub struct TrimLimits {
    pub entries: NonZeroUsize,
    /// Counts an entry as the limit of an archive does. The last entry can go over it.
    pub bytes: NonZeroU64,
    /// The call reads no other entry after this time.
    pub deadline: Instant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArchiveTrim {
    pub removed: u32,
    /// False when a limit ended the call, so that entries below the position can be left.
    pub complete: bool,
}

#[derive(Debug)]
pub enum ArchiveError {
    /// An archive name or a peer is empty or over its constant.
    InvalidName,
    Storage(StorageError),
}

/// Archive names and peers are compared byte for byte as given, and have no meaning here.
///
/// A missing archive reads as empty.
pub trait ArchiveReads {
    /// Finds nothing when only the position of `id` matches.
    fn archive_entry(
        &self,
        archive: &str,
        id: ArchiveId,
    ) -> impl Future<Output = Result<Option<StoredArchiveEntry>, ArchiveError>> + Send;

    /// Refills `page` with entries of `range` in `order`, at most `limit`.
    ///
    /// Stops before an entry that would take the payload bytes over `max_bytes`, but holds one entry when any matches.
    /// Metadata does not count. The page is complete when the read reached the end of the range.
    fn archive_page(
        &self,
        archive: &str,
        range: ArchiveRange<'_>,
        order: ArchiveOrder,
        limit: NonZeroUsize,
        max_bytes: NonZeroUsize,
        page: ArchivePage,
    ) -> impl Future<Output = Result<ArchivePage, ArchiveError>> + Send;

    /// The first and the last entry at or after the position `from`.
    fn archive_bounds(
        &self,
        archive: &str,
        from: u64,
    ) -> impl Future<Output = Result<Option<(ArchiveId, ArchiveId)>, ArchiveError>> + Send;

    fn archive_usage(
        &self,
        archive: &str,
    ) -> impl Future<Output = Result<Option<ArchiveUsage>, ArchiveError>> + Send;

    /// Archive names in byte order, starting after `after`. A missing `after` is a valid cursor.
    ///
    /// Includes archives that hold no entry but keep their last position.
    fn archives_after(
        &self,
        after: Option<&str>,
        limit: NonZeroUsize,
    ) -> impl Future<Output = Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError>> + Send;

    /// Whether the record that the archive's guard names exists. False for an archive with no usage row.
    fn archive_guard_exists(
        &self,
        archive: &str,
    ) -> impl Future<Output = Result<bool, ArchiveError>> + Send;
}

/// Drop the transaction after an [`ArchiveError::Storage`] error to abort every change.
/// Every other error and outcome leaves the transaction committable.
pub trait ArchiveWrites {
    /// Assigns the next position, and removes the oldest entries when the new one does not fit `max_bytes`.
    ///
    /// An archive far over `max_bytes` stays over it for some appends, and each one shrinks it by about 1 MiB.
    fn append_archive_entry(
        &mut self,
        entry: &NewArchiveEntry,
    ) -> impl Future<Output = Result<ArchiveAppend, ArchiveError>> + Send;

    /// Removes entries whose position is below `before`, from the oldest one on, until `limits` ends the call.
    fn trim_archive(
        &mut self,
        archive: &str,
        before: u64,
        limits: TrimLimits,
    ) -> impl Future<Output = Result<ArchiveTrim, ArchiveError>> + Send;

    /// Removes the archive and returns how many entries it held.
    ///
    /// An archive created later with any name gets positions above those of this one.
    fn clear_archive(
        &mut self,
        archive: &str,
    ) -> impl Future<Output = Result<u64, ArchiveError>> + Send;
}

domain_error!(ArchiveError, "archive storage failed", {
    InvalidName => "archive name or peer is empty or too long",
});

#[cfg(test)]
mod tests;
