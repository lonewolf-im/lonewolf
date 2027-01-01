// SPDX-License-Identifier: Apache-2.0

use std::future::Future;

use lonewolf_auth::server::ScramDecoy;

use crate::StorageError;
use crate::account::{AccountReads, AccountWrites};
use crate::archive::{ArchiveAppend, ArchiveError, ArchiveReads, ArchiveWrites, NewArchiveEntry};
use crate::blocking::{BlockingReads, BlockingWrites};
use crate::muc::{MucRoomReads, MucRoomWrites};
use crate::offline::{OfflineReads, OfflineWrites};
use crate::private::{PrivateXmlReads, PrivateXmlWrites};
use crate::pubsub::{PubsubReads, PubsubWrites};
use crate::roster::{RosterReads, RosterWrites};
use crate::vcard::{VCardReads, VCardWrites};

/// Await only storage work while a transaction is open to avoid stalling other writes.
pub trait Storage: Clone + Send + Sync + 'static {
    type Read: ReadTransaction + 'static;
    type Write: WriteTransaction + RosterWrites<Snapshot = Self::Read>;

    /// Fix the consistent read snapshot before the future returns.
    fn begin_read(&self) -> impl Future<Output = Result<Self::Read, StorageError>> + Send;

    fn begin_write(&self) -> impl Future<Output = Result<Self::Write, StorageError>> + Send;

    /// The per-store secret that keeps authentication timing equal for absent accounts.
    fn scram_decoy(&self) -> &ScramDecoy;

    /// Stores the entries in one transaction and returns after its commit, with one outcome per entry.
    ///
    /// On an error, no entry of the call is stored, but [`crate::StorageErrorKind::CommitUnknown`] means that all of
    /// them may have landed. The commit can be shared with other callers, so poll the future until it ends or drop it.
    fn append_archive(
        &self,
        entries: Vec<NewArchiveEntry>,
    ) -> impl Future<Output = Result<Vec<ArchiveAppend>, ArchiveError>> + Send {
        async move {
            let mut transaction = self.begin_write().await?;
            let mut outcomes = Vec::with_capacity(entries.len());
            for entry in &entries {
                outcomes.push(transaction.append_archive_entry(entry).await?);
            }
            if outcomes
                .iter()
                .any(|outcome| matches!(outcome, ArchiveAppend::Stored { .. }))
            {
                transaction.commit().await?;
            }
            Ok(outcomes)
        }
    }
}

pub trait CommitObserver: Send + 'static {
    fn before_commit(&mut self);

    /// Reports false when the commit failed or its outcome is unknown.
    fn after_commit(&mut self, committed: bool);
}

pub(crate) struct NoObserver;

impl CommitObserver for NoObserver {
    fn before_commit(&mut self) {}

    fn after_commit(&mut self, _: bool) {}
}

pub trait ReadTransaction:
    AccountReads
    + ArchiveReads
    + BlockingReads
    + MucRoomReads
    + OfflineReads
    + PrivateXmlReads
    + PubsubReads
    + RosterReads
    + VCardReads
    + Send
    + Sync
{
}

/// Writes commit atomically and reads stay stable until commit or abort.
/// Dropping an uncommitted transaction discards all its writes.
pub trait WriteTransaction:
    ReadTransaction
    + AccountWrites
    + ArchiveWrites
    + BlockingWrites
    + MucRoomWrites
    + OfflineWrites
    + PrivateXmlWrites
    + PubsubWrites
    + RosterWrites
    + VCardWrites
{
    /// False only when a commit would store nothing, so that the caller can drop the transaction instead.
    fn has_changes(&self) -> bool {
        true
    }

    /// # Errors
    ///
    /// [`crate::StorageErrorKind::CommitUnknown`] means the writes may have landed.
    fn commit(self) -> impl Future<Output = Result<(), StorageError>> + Send
    where
        Self: Sized,
    {
        self.commit_observed(NoObserver)
    }

    /// Call both observer methods on the committing thread even if the caller drops
    /// the future. Call neither if the attempt never starts. Between the calls,
    /// only run the commit and its bookkeeping. Unwinding can skip the second call.
    fn commit_observed(
        self,
        observer: impl CommitObserver,
    ) -> impl Future<Output = Result<(), StorageError>> + Send;
}
