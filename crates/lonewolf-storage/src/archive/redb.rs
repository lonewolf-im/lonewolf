// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::ops::Bound;
use std::time::Instant;

use ::redb::{ReadableTable, Table, TableDefinition, WriteTransaction};

use super::{
    ARCHIVE_ENTRY_OVERHEAD_BYTES, ArchiveAppend, ArchiveEntryHeader, ArchiveError, ArchiveGuard,
    ArchiveId, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads, ArchiveTrim, ArchiveUsage,
    ArchiveWrites, MAX_ARCHIVE_META_BYTES, MAX_ARCHIVE_NAME_BYTES, MAX_ARCHIVE_PEER_BYTES,
    MAX_NONCE, MAX_POSITION, NewArchiveEntry, SUB_MS_BITS, StoredArchiveEntry, TrimLimits,
};
use crate::account::redb::{ACCOUNTS, decode_account_key};
use crate::muc::redb::{MUC_ROOMS, room_exists};
use crate::redb::{RedbBackendRead, RedbBackendWrite, storage_error, successor};
use crate::{StorageError, StorageErrorKind};

pub(crate) const ENTRIES: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("lonewolf_archive_entries");
/// Finds the entries of a peer. Has one row for each entry.
pub(crate) const PEERS: TableDefinition<(&str, &str, u64), ()> =
    TableDefinition::new("lonewolf_archive_peers");
pub(crate) const USAGE: TableDefinition<&str, UsageRow<'static>> =
    TableDefinition::new("lonewolf_archive_usage");
pub(crate) const DELETED_FLOOR: TableDefinition<(), u64> =
    TableDefinition::new("lonewolf_archive_deleted_floor");

/// The guard, the entry count, the bytes and the last position.
type UsageRow<'a> = (GuardRow<'a>, u64, u64, u64);

/// The service and the localpart of a room, or no service and the address of an account.
type GuardRow<'a> = (Option<&'a str>, &'a str);

pub(crate) fn initialize(transaction: &WriteTransaction) -> Result<(), StorageError> {
    transaction.open_table(ENTRIES).map_err(storage_error)?;
    transaction.open_table(PEERS).map_err(storage_error)?;
    transaction.open_table(USAGE).map_err(storage_error)?;
    transaction
        .open_table(DELETED_FLOOR)
        .map_err(storage_error)?;
    Ok(())
}

macro_rules! archive_reads {
    ($handle:ty) => {
        impl ArchiveReads for $handle {
            async fn archive_entry(
                &self,
                archive: &str,
                id: ArchiveId,
            ) -> Result<Option<StoredArchiveEntry>, ArchiveError> {
                check_archive(archive)?;
                let archive = Box::<str>::from(archive);
                self.read(move |transaction| {
                    let entries = transaction.open_table(ENTRIES).map_err(storage_error)?;
                    find_entry(&entries, &archive, id)
                })
                .await
            }

            async fn archive_page(
                &self,
                archive: &str,
                range: ArchiveRange<'_>,
                order: ArchiveOrder,
                limit: NonZeroUsize,
                max_bytes: NonZeroUsize,
                page: ArchivePage,
            ) -> Result<ArchivePage, ArchiveError> {
                check_archive(archive)?;
                range.peer.map_or(Ok(()), check_peer)?;
                let archive = Box::<str>::from(archive);
                let peer = range.peer.map(Box::<str>::from);
                let positions = (range.from, range.through);
                self.read(move |transaction| {
                    let entries = transaction.open_table(ENTRIES).map_err(storage_error)?;
                    let read = PageRead::start(page, limit, max_bytes);
                    match peer {
                        None => read.fill(&entries, &archive, positions, order),
                        Some(peer) => {
                            let peers = transaction.open_table(PEERS).map_err(storage_error)?;
                            read.fill_from_peer(
                                &entries,
                                &peers,
                                (&archive, &peer),
                                positions,
                                order,
                            )
                        }
                    }
                })
                .await
            }

            async fn archive_bounds(
                &self,
                archive: &str,
                from: u64,
            ) -> Result<Option<(ArchiveId, ArchiveId)>, ArchiveError> {
                check_archive(archive)?;
                let archive = Box::<str>::from(archive);
                self.read(move |transaction| {
                    let entries = transaction.open_table(ENTRIES).map_err(storage_error)?;
                    bounds(&entries, &archive, from)
                })
                .await
            }

            async fn archive_usage(
                &self,
                archive: &str,
            ) -> Result<Option<ArchiveUsage>, ArchiveError> {
                check_archive(archive)?;
                let archive = Box::<str>::from(archive);
                self.read(move |transaction| {
                    let usage = transaction
                        .open_table(USAGE)
                        .map_err(storage_error)?
                        .get(&*archive)
                        .map_err(storage_error)?
                        .map(|row| stored_usage(row.value()))
                        .transpose()?;
                    Ok(usage)
                })
                .await
            }

            async fn archives_after(
                &self,
                after: Option<&str>,
                limit: NonZeroUsize,
            ) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError> {
                let after = after.map(Box::<str>::from);
                self.read(move |transaction| {
                    let usage = transaction.open_table(USAGE).map_err(storage_error)?;
                    archives_after(&usage, after.as_deref(), limit)
                })
                .await
            }

            async fn archive_guard_exists(&self, archive: &str) -> Result<bool, ArchiveError> {
                check_archive(archive)?;
                let archive = Box::<str>::from(archive);
                self.read(move |transaction| {
                    let usage = transaction.open_table(USAGE).map_err(storage_error)?;
                    let Some(row) = usage.get(&*archive).map_err(storage_error)? else {
                        return Ok(false);
                    };
                    let (guard, ..) = row.value();
                    let accounts = transaction.open_table(ACCOUNTS).map_err(storage_error)?;
                    let rooms = transaction.open_table(MUC_ROOMS).map_err(storage_error)?;
                    Ok(guard_exists(&accounts, &rooms, guard)?)
                })
                .await
            }
        }
    };
}

archive_reads!(RedbBackendRead);
archive_reads!(RedbBackendWrite);

impl ArchiveWrites for RedbBackendWrite {
    async fn append_archive_entry(
        &mut self,
        entry: &NewArchiveEntry,
    ) -> Result<ArchiveAppend, ArchiveError> {
        let (nonce, row) = encode(entry)?;
        let prepared = PreparedAppend {
            archive: entry.archive.clone(),
            guard: entry.guard.clone(),
            received: position_of(entry.received_at),
            max_bytes: entry.max_bytes.get(),
            nonce,
            row,
        };
        self.run(move |transaction| prepared.store(transaction, &mut Removal::default()))
            .await
    }

    async fn trim_archive(
        &mut self,
        archive: &str,
        before: u64,
        limits: TrimLimits,
    ) -> Result<ArchiveTrim, ArchiveError> {
        check_archive(archive)?;
        let archive = Box::<str>::from(archive);
        self.run(move |transaction| {
            let mut usage = transaction.open_table(USAGE).map_err(storage_error)?;
            let stored = usage.get(&*archive).map_err(storage_error)?.map(|row| {
                let ((service, name), ..) = row.value();
                let guard = (service.map(Box::<str>::from), Box::<str>::from(name));
                (guard, Totals::from(row.value()))
            });
            let Some(((service, name), totals)) = stored else {
                return Ok(ArchiveTrim {
                    removed: 0,
                    complete: true,
                });
            };
            let held = totals.bytes;
            let mut rows = ArchiveRows::open(transaction, &archive, totals)?;
            let trim = rows.remove_oldest(before, |removed, bytes| {
                removed == 0
                    || ((removed as usize) < limits.entries.get()
                        && held - bytes < limits.bytes.get()
                        && Instant::now() < limits.deadline)
            })?;
            usage
                .insert(&*archive, rows.totals.row((service.as_deref(), &name)))
                .map_err(storage_error)?;
            Ok(trim)
        })
        .await
    }

    async fn clear_archive(&mut self, archive: &str) -> Result<u64, ArchiveError> {
        check_archive(archive)?;
        let archive = Box::<str>::from(archive);
        self.run(move |transaction| {
            transaction
                .open_table(ENTRIES)
                .map_err(storage_error)?
                .retain_in((&*archive, 0)..=(&*archive, u64::MAX), |_, _| false)
                .map_err(storage_error)?;
            let end = successor(&archive);
            transaction
                .open_table(PEERS)
                .map_err(storage_error)?
                .retain_in((&*archive, "", 0)..(end.as_str(), "", 0), |_, _| false)
                .map_err(storage_error)?;
            let removed = transaction
                .open_table(USAGE)
                .map_err(storage_error)?
                .remove(&*archive)
                .map_err(storage_error)?
                .map(|row| {
                    let (_, entries, _, last_position) = row.value();
                    (entries, last_position)
                });
            let Some((entries, last_position)) = removed else {
                return Ok(0);
            };
            if last_position > deleted_floor(transaction)? {
                transaction
                    .open_table(DELETED_FLOOR)
                    .map_err(storage_error)?
                    .insert((), last_position)
                    .map_err(storage_error)?;
            }
            Ok(entries)
        })
        .await
    }
}

/// Checks the names, and returns a new nonce with the row, or without one for an entry that is too large.
fn encode(entry: &NewArchiveEntry) -> Result<(u64, Option<Vec<u8>>), ArchiveError> {
    check_archive(&entry.archive)?;
    check_peer(&entry.peer)?;
    let nonce = getrandom::u64()
        .map_err(|error| StorageError::with_source(StorageErrorKind::Other, error))?
        & MAX_NONCE;
    Ok((nonce, EntryRow::encode(entry, nonce)))
}

/// An entry that only needs a transaction to be stored.
pub(crate) struct PreparedAppend {
    archive: Box<str>,
    guard: ArchiveGuard,
    received: u64,
    max_bytes: u64,
    nonce: u64,
    /// `None` for an entry that is too large to store.
    row: Option<Vec<u8>>,
}

impl PreparedAppend {
    pub(crate) fn from_entry(entry: NewArchiveEntry) -> Result<Self, ArchiveError> {
        let (nonce, row) = encode(&entry)?;
        Ok(Self {
            archive: entry.archive,
            guard: entry.guard,
            received: position_of(entry.received_at),
            max_bytes: entry.max_bytes.get(),
            nonce,
            row,
        })
    }

    pub(crate) fn row_bytes(&self) -> usize {
        self.row.as_ref().map_or(0, Vec::len)
    }

    pub(crate) fn store(
        &self,
        transaction: &WriteTransaction,
        removal: &mut Removal,
    ) -> Result<ArchiveAppend, ArchiveError> {
        let guard = guard_row(&self.guard);
        {
            let accounts = transaction.open_table(ACCOUNTS).map_err(storage_error)?;
            let rooms = transaction.open_table(MUC_ROOMS).map_err(storage_error)?;
            if !guard_exists(&accounts, &rooms, guard)? {
                return Ok(ArchiveAppend::GuardMissing);
            }
        }
        let Some(row) = &self.row else {
            return Ok(ArchiveAppend::TooLarge);
        };
        let entry = EntryRow::decode(row)?;
        let free = self
            .max_bytes
            .checked_sub(entry.bytes())
            .ok_or_else(corrupt)?;
        let mut usage = transaction.open_table(USAGE).map_err(storage_error)?;
        let stored = usage
            .get(&*self.archive)
            .map_err(storage_error)?
            .map(|row| Totals::from(row.value()));
        let totals = match stored {
            Some(totals) => totals,
            None => Totals {
                last_position: deleted_floor(transaction)?,
                ..Totals::default()
            },
        };
        let mut rows = ArchiveRows::open(transaction, &self.archive, totals)?;
        let before = rows.totals.bytes;
        let removable = entry.bytes().saturating_add(removal.excess);
        let evicted = rows
            .remove_oldest(u64::MAX, |_, bytes| {
                bytes > free && before - bytes < removable
            })?
            .removed;
        removal.record(before - rows.totals.bytes, entry.bytes());
        let position = rows.append(self.received, &entry, row)?;
        usage
            .insert(&*self.archive, rows.totals.row(guard))
            .map_err(storage_error)?;
        Ok(ArchiveAppend::Stored {
            id: ArchiveId::new(position, self.nonce),
            evicted,
        })
    }
}

/// What a transaction removed to make room for its new entries.
pub(crate) struct Removal {
    bytes: u64,
    /// What it may still remove besides the room that an entry needs.
    excess: u64,
}

impl Default for Removal {
    fn default() -> Self {
        Self {
            bytes: 0,
            excess: EXCESS_BYTES_PER_COMMIT,
        }
    }
}

impl Removal {
    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    fn record(&mut self, removed: u64, needed: u64) {
        self.bytes = self.bytes.saturating_add(removed);
        self.excess = self.excess.saturating_sub(removed.saturating_sub(needed));
    }
}

#[derive(Default)]
struct Totals {
    entries: u64,
    bytes: u64,
    last_position: u64,
}

impl Totals {
    fn row<'a>(&self, guard: GuardRow<'a>) -> UsageRow<'a> {
        (guard, self.entries, self.bytes, self.last_position)
    }
}

impl From<UsageRow<'_>> for Totals {
    fn from((_, entries, bytes, last_position): UsageRow<'_>) -> Self {
        Self {
            entries,
            bytes,
            last_position,
        }
    }
}

/// The rows of one archive and the totals that count them. The caller stores the totals.
struct ArchiveRows<'a> {
    entries: Table<'a, (&'static str, u64), &'static [u8]>,
    peers: Table<'a, (&'static str, &'static str, u64), ()>,
    archive: &'a str,
    totals: Totals,
}

impl<'a> ArchiveRows<'a> {
    fn open(
        transaction: &'a WriteTransaction,
        archive: &'a str,
        totals: Totals,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            entries: transaction.open_table(ENTRIES).map_err(storage_error)?,
            peers: transaction.open_table(PEERS).map_err(storage_error)?,
            archive,
            totals,
        })
    }

    /// Returns the position, which is above every position the archive ever used.
    fn append(
        &mut self,
        received: u64,
        entry: &EntryRow<'_>,
        row: &[u8],
    ) -> Result<u64, StorageError> {
        let next = self.totals.last_position.checked_add(1);
        let position = next
            .map(|next| next.max(received))
            .filter(|position| *position <= MAX_POSITION)
            .ok_or_else(corrupt)?;
        self.entries
            .insert((self.archive, position), row)
            .map_err(storage_error)?;
        self.peers
            .insert((self.archive, entry.peer, position), ())
            .map_err(storage_error)?;
        self.totals.entries += 1;
        self.totals.bytes += entry.bytes();
        self.totals.last_position = position;
        Ok(position)
    }

    /// Removes the oldest entries below `before` while `goes_on` holds for the entries removed and the bytes left.
    fn remove_oldest(
        &mut self,
        before: u64,
        goes_on: impl Fn(u32, u64) -> bool,
    ) -> Result<ArchiveTrim, StorageError> {
        let mut removed = 0;
        let mut last = None;
        let mut complete = false;
        let mut oldest = self
            .entries
            .range((self.archive, 0)..(self.archive, before))
            .map_err(storage_error)?;
        while goes_on(removed, self.totals.bytes) {
            let Some(stored) = oldest.next() else {
                complete = true;
                break;
            };
            let (key, row) = stored.map_err(storage_error)?;
            let (_, position) = key.value();
            let entry = EntryRow::decode(row.value())?;
            self.peers
                .remove((self.archive, entry.peer, position))
                .map_err(storage_error)?;
            self.totals.entries = self.totals.entries.checked_sub(1).ok_or_else(corrupt)?;
            self.totals.bytes = self
                .totals
                .bytes
                .checked_sub(entry.bytes())
                .ok_or_else(corrupt)?;
            last = Some(position);
            removed += 1;
        }
        drop(oldest);
        if let Some(last) = last {
            self.entries
                .retain_in((self.archive, 0)..=(self.archive, last), |_, _| false)
                .map_err(storage_error)?;
        }
        Ok(ArchiveTrim { removed, complete })
    }
}

const ROW_HEADER_BYTES: usize = 12;

/// Bounds a transaction that appends to archives that are over a limit lowered since.
const EXCESS_BYTES_PER_COMMIT: u64 = 1_048_576;

/// Holds the metadata and the payload together, so that a page copies them at once.
struct EntryRow<'a> {
    nonce: u64,
    meta_len: u16,
    peer: &'a str,
    record: &'a [u8],
}

impl<'a> EntryRow<'a> {
    /// Returns `None` for an entry that is too large to store.
    fn encode(entry: &NewArchiveEntry, nonce: u64) -> Option<Vec<u8>> {
        let record_len = entry.meta.len() + entry.payload.len();
        if entry.meta.len() > MAX_ARCHIVE_META_BYTES
            || entry_bytes(entry.peer.len(), record_len) > entry.max_bytes.get()
        {
            return None;
        }
        let peer_len = u16::try_from(entry.peer.len()).ok()?;
        let meta_len = u16::try_from(entry.meta.len()).ok()?;
        let mut row = Vec::with_capacity(ROW_HEADER_BYTES + entry.peer.len() + record_len);
        row.extend_from_slice(&nonce.to_be_bytes());
        row.extend_from_slice(&peer_len.to_be_bytes());
        row.extend_from_slice(&meta_len.to_be_bytes());
        row.extend_from_slice(entry.peer.as_bytes());
        row.extend_from_slice(&entry.meta);
        row.extend_from_slice(&entry.payload);
        Some(row)
    }

    fn decode(row: &'a [u8]) -> Result<Self, StorageError> {
        Self::split(row).ok_or_else(corrupt)
    }

    fn split(row: &'a [u8]) -> Option<Self> {
        let (nonce, rest) = row.split_first_chunk()?;
        let (peer_len, rest) = rest.split_first_chunk()?;
        let (meta_len, rest) = rest.split_first_chunk()?;
        let (peer, record) = rest.split_at_checked(u16::from_be_bytes(*peer_len).into())?;
        let meta_len = u16::from_be_bytes(*meta_len);
        (record.len() >= usize::from(meta_len)).then_some(())?;
        Some(Self {
            nonce: u64::from_be_bytes(*nonce),
            meta_len,
            peer: str::from_utf8(peer).ok()?,
            record,
        })
    }

    fn id(&self, position: u64) -> ArchiveId {
        ArchiveId::new(position, self.nonce)
    }

    fn bytes(&self) -> u64 {
        entry_bytes(self.peer.len(), self.record.len())
    }

    fn parts(&self) -> (&'a [u8], &'a [u8]) {
        self.record.split_at(self.meta_len.into())
    }
}

/// The peer counts twice because the index holds it again.
fn entry_bytes(peer: usize, record: usize) -> u64 {
    ARCHIVE_ENTRY_OVERHEAD_BYTES + 2 * peer as u64 + record as u64
}

fn position_of(unix_us: u64) -> u64 {
    let sub_ms = ((unix_us % 1_000) << SUB_MS_BITS) / 1_000;
    ArchiveId::first_position(unix_us / 1_000) | sub_ms
}

struct PageRead {
    page: ArchivePage,
    limit: usize,
    max_bytes: usize,
    payload_bytes: usize,
}

impl PageRead {
    fn start(mut page: ArchivePage, limit: NonZeroUsize, max_bytes: NonZeroUsize) -> Self {
        page.start_read();
        Self {
            page,
            limit: limit.get(),
            max_bytes: max_bytes.get(),
            payload_bytes: 0,
        }
    }

    fn fill(
        mut self,
        entries: &impl ReadableTable<(&'static str, u64), &'static [u8]>,
        archive: &str,
        (from, through): (u64, u64),
        order: ArchiveOrder,
    ) -> Result<ArchivePage, ArchiveError> {
        let mut rows = entries
            .range((archive, from)..=(archive, through))
            .map_err(storage_error)?;
        while let Some(entry) = next_in(&mut rows, order) {
            let (key, row) = entry.map_err(storage_error)?;
            if !self.admit(key.value().1, row.value())? {
                return Ok(self.finish(false));
            }
        }
        Ok(self.finish(true))
    }

    fn fill_from_peer(
        mut self,
        entries: &impl ReadableTable<(&'static str, u64), &'static [u8]>,
        peers: &impl ReadableTable<(&'static str, &'static str, u64), ()>,
        (archive, peer): (&str, &str),
        (from, through): (u64, u64),
        order: ArchiveOrder,
    ) -> Result<ArchivePage, ArchiveError> {
        let mut rows = peers
            .range((archive, peer, from)..=(archive, peer, through))
            .map_err(storage_error)?;
        while let Some(entry) = next_in(&mut rows, order) {
            let (key, _) = entry.map_err(storage_error)?;
            let position = key.value().2;
            let row = entries
                .get((archive, position))
                .map_err(storage_error)?
                .ok_or_else(corrupt)?;
            if !self.admit(position, row.value())? {
                return Ok(self.finish(false));
            }
        }
        Ok(self.finish(true))
    }

    /// Returns false when the page is full, without adding the entry.
    fn admit(&mut self, position: u64, row: &[u8]) -> Result<bool, StorageError> {
        if self.page.len() == self.limit {
            return Ok(false);
        }
        let entry = EntryRow::decode(row)?;
        let (_, payload) = entry.parts();
        let payload_bytes = self.payload_bytes.saturating_add(payload.len());
        if payload_bytes > self.max_bytes && !self.page.is_empty() {
            return Ok(false);
        }
        self.payload_bytes = payload_bytes;
        self.page.push(
            ArchiveEntryHeader {
                id: entry.id(position),
                meta_len: entry.meta_len,
            },
            entry.record,
        );
        Ok(true)
    }

    fn finish(mut self, complete: bool) -> ArchivePage {
        self.page.finish_read(complete);
        self.page
    }
}

fn next_in<I: DoubleEndedIterator>(rows: &mut I, order: ArchiveOrder) -> Option<I::Item> {
    match order {
        ArchiveOrder::OldestFirst => rows.next(),
        ArchiveOrder::NewestFirst => rows.next_back(),
    }
}

fn find_entry(
    entries: &impl ReadableTable<(&'static str, u64), &'static [u8]>,
    archive: &str,
    id: ArchiveId,
) -> Result<Option<StoredArchiveEntry>, ArchiveError> {
    let Some(row) = entries
        .get((archive, id.position()))
        .map_err(storage_error)?
    else {
        return Ok(None);
    };
    let entry = EntryRow::decode(row.value())?;
    if entry.nonce != id.nonce() {
        return Ok(None);
    }
    let (meta, payload) = entry.parts();
    Ok(Some(StoredArchiveEntry {
        id,
        peer: Box::from(entry.peer),
        meta: Box::from(meta),
        payload: Box::from(payload),
    }))
}

fn bounds(
    entries: &impl ReadableTable<(&'static str, u64), &'static [u8]>,
    archive: &str,
    from: u64,
) -> Result<Option<(ArchiveId, ArchiveId)>, ArchiveError> {
    let mut rows = entries
        .range((archive, from)..=(archive, u64::MAX))
        .map_err(storage_error)?;
    let mut next = |order| {
        next_in(&mut rows, order)
            .map(|entry| {
                let (key, row) = entry.map_err(storage_error)?;
                Ok::<_, StorageError>(EntryRow::decode(row.value())?.id(key.value().1))
            })
            .transpose()
    };
    let Some(first) = next(ArchiveOrder::OldestFirst)? else {
        return Ok(None);
    };
    let last = next(ArchiveOrder::NewestFirst)?.unwrap_or(first);
    Ok(Some((first, last)))
}

fn archives_after(
    usage: &impl ReadableTable<&'static str, UsageRow<'static>>,
    after: Option<&str>,
    limit: NonZeroUsize,
) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError> {
    let start = after.map_or(Bound::Unbounded, Bound::Excluded);
    usage
        .range((start, Bound::Unbounded))
        .map_err(storage_error)?
        .take(limit.get())
        .map(|entry| {
            let (archive, row) = entry.map_err(storage_error)?;
            Ok((Box::from(archive.value()), stored_usage(row.value())?))
        })
        .collect()
}

fn stored_usage(row: UsageRow<'_>) -> Result<ArchiveUsage, StorageError> {
    let ((service, name), entries, bytes, last_position) = row;
    let guard = match service {
        None => ArchiveGuard::Account(decode_account_key(name)?),
        Some(service) => ArchiveGuard::MucRoom {
            service: Box::from(service),
            room: Box::from(name),
        },
    };
    Ok(ArchiveUsage {
        guard,
        entries,
        bytes,
        last_position,
    })
}

fn guard_row(guard: &ArchiveGuard) -> GuardRow<'_> {
    match guard {
        ArchiveGuard::Account(account) => (None, account.as_str()),
        ArchiveGuard::MucRoom { service, room } => (Some(service), room),
    }
}

fn guard_exists(
    accounts: &impl ReadableTable<&'static str, &'static [u8]>,
    rooms: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    (service, name): GuardRow<'_>,
) -> Result<bool, StorageError> {
    match service {
        None => Ok(accounts.get(name).map_err(storage_error)?.is_some()),
        Some(service) => room_exists(rooms, service, name),
    }
}

fn deleted_floor(transaction: &WriteTransaction) -> Result<u64, StorageError> {
    Ok(transaction
        .open_table(DELETED_FLOOR)
        .map_err(storage_error)?
        .get(())
        .map_err(storage_error)?
        .map_or(0, |floor| floor.value()))
}

fn check_archive(name: &str) -> Result<(), ArchiveError> {
    check_name(name, MAX_ARCHIVE_NAME_BYTES)
}

fn check_peer(peer: &str) -> Result<(), ArchiveError> {
    check_name(peer, MAX_ARCHIVE_PEER_BYTES)
}

fn check_name(name: &str, max_bytes: usize) -> Result<(), ArchiveError> {
    if name.is_empty() || name.len() > max_bytes {
        return Err(ArchiveError::InvalidName);
    }
    Ok(())
}

fn corrupt() -> StorageError {
    StorageError::new(StorageErrorKind::CorruptData)
}
