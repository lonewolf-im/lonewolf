// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_channel::oneshot;
use lonewolf_auth::scram::{ScramCredentials, ScramHash, ScramVerifier};
use lonewolf_storage::account::*;
use lonewolf_storage::archive::{
    ArchiveAppend, ArchiveError, ArchiveId, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads,
    ArchiveTrim, ArchiveUsage, ArchiveWrites, NewArchiveEntry, StoredArchiveEntry, TrimLimits,
};
use lonewolf_storage::blocking::{
    BlockChange, BlockDelta, BlockError, BlockingReads, BlockingWrites,
};
use lonewolf_storage::muc::{
    MucRoomError, MucRoomReads, MucRoomWrites, StoredMucAffiliation, StoredMucRoom,
};
use lonewolf_storage::offline::*;
use lonewolf_storage::private::{
    PrivateXmlChange, PrivateXmlEntry, PrivateXmlError, PrivateXmlQuota, PrivateXmlReads,
    PrivateXmlWrites, StoredPrivateXml,
};
use lonewolf_storage::pubsub::{
    NewPubsubItem, PubsubError, PubsubItemIdPage, PubsubItemPage, PubsubPageLimits, PubsubPut,
    PubsubQuota, PubsubReads, PubsubUsage, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use lonewolf_storage::roster::*;
use lonewolf_storage::vcard::{StoredVCard, VCardError, VCardQuota, VCardReads, VCardWrites};
use lonewolf_storage::{
    ReadTransaction, Storage, StorageError, StorageErrorKind, WriteTransaction,
};
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::jid::JidRef;

use super::tests::{NoDelivery, TestResult, account, creating};
use super::*;

pub(crate) const SENSITIVE_SOURCE: &str = "seeded-password-XML-IP-stream-id-client-stanza-id";

pub(crate) const KINDS: [StorageErrorKind; 5] = [
    StorageErrorKind::Unavailable,
    StorageErrorKind::CorruptData,
    StorageErrorKind::UnsupportedVersion,
    StorageErrorKind::CommitUnknown,
    StorageErrorKind::Other,
];

pub(crate) fn seeded_error(kind: StorageErrorKind) -> StorageError {
    StorageError::with_source(kind, std::io::Error::other(SENSITIVE_SOURCE))
}

struct HeldCommit {
    error: Option<StorageErrorKind>,
    release: oneshot::Receiver<()>,
    transaction: Option<lonewolf_storage::RedbWrite>,
}

fn held_commit(
    transaction: lonewolf_storage::RedbWrite,
    error: Option<StorageErrorKind>,
) -> (impl WriteTransaction, oneshot::Sender<()>) {
    let (release, blocked) = oneshot::channel();
    (
        HeldCommit {
            error,
            release: blocked,
            transaction: Some(transaction),
        },
        release,
    )
}

/// The commit fails when the returned sender is used or dropped.
pub(crate) fn fail_commit(
    transaction: lonewolf_storage::RedbWrite,
) -> (impl WriteTransaction, oneshot::Sender<()>) {
    held_commit(transaction, Some(StorageErrorKind::Unavailable))
}

/// New views show the commit, but its future ends only when the returned sender is used or dropped.
pub(crate) fn hold_commit(
    transaction: lonewolf_storage::RedbWrite,
) -> (impl WriteTransaction, oneshot::Sender<()>) {
    held_commit(transaction, None)
}

impl ReadTransaction for HeldCommit {}
impl WriteTransaction for HeldCommit {
    async fn commit_observed(
        self,
        mut observer: impl lonewolf_storage::CommitObserver,
    ) -> Result<(), StorageError> {
        let Some(error) = self.error else {
            if let Some(transaction) = self.transaction {
                transaction.commit_observed(observer).await?;
            }
            let _ = self.release.await;
            return Ok(());
        };
        let _ = self.release.await;
        observer.before_commit();
        drop(self.transaction);
        observer.after_commit(false);
        Err(seeded_error(error))
    }
}

impl AccountReads for HeldCommit {
    async fn account(&self, _key: &AccountKey) -> Result<Option<Account>, AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn scram(
        &self,
        _key: &AccountKey,
        _hash: ScramHash,
    ) -> Result<Option<ScramVerifier>, AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn accounts_after(
        &self,
        _after: Option<&AccountKey>,
        _limit: NonZeroUsize,
    ) -> Result<Vec<Account>, AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl AccountWrites for HeldCommit {
    async fn create_account(&mut self, _account: NewAccount) -> Result<(), AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn delete_account(&mut self, _key: &AccountKey) -> Result<(), AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn replace_credentials(
        &mut self,
        _key: &AccountKey,
        _credentials: ScramCredentials,
    ) -> Result<(), AccountError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl VCardReads for HeldCommit {
    async fn vcard(&self, _: &AccountKey) -> Result<Option<StoredVCard>, VCardError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl VCardWrites for HeldCommit {
    async fn replace_vcard(
        &mut self,
        _: &AccountKey,
        _: &str,
        _: VCardQuota,
    ) -> Result<(), VCardError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn delete_vcard(&mut self, _: &AccountKey) -> Result<(), VCardError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl MucRoomReads for HeldCommit {
    async fn muc_rooms_after(
        &self,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<StoredMucRoom>, MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn muc_affiliations_after(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<StoredMucAffiliation>, MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl MucRoomWrites for HeldCommit {
    async fn put_muc_room(&mut self, _: &str, _: &str, _: &[u8]) -> Result<(), MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn delete_muc_room(&mut self, _: &str, _: &str) -> Result<bool, MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn put_muc_affiliation(
        &mut self,
        _: &str,
        _: &str,
        _: &str,
        _: &[u8],
    ) -> Result<(), MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn delete_muc_affiliation(
        &mut self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, MucRoomError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl PrivateXmlReads for HeldCommit {
    async fn private_xml(
        &self,
        _: &AccountKey,
        _: &str,
        _: &str,
    ) -> Result<Option<StoredPrivateXml>, PrivateXmlError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn private_xml_entries(
        &self,
        _: &AccountKey,
    ) -> Result<Vec<PrivateXmlEntry>, PrivateXmlError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl PrivateXmlWrites for HeldCommit {
    async fn update_private_xml(
        &mut self,
        _: &AccountKey,
        _: &[PrivateXmlChange<'_>],
        _: PrivateXmlQuota,
    ) -> Result<(), PrivateXmlError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn clear_private_xml(&mut self, _: &AccountKey) -> Result<(), PrivateXmlError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl ArchiveReads for HeldCommit {
    async fn archive_entry(
        &self,
        _: &str,
        _: ArchiveId,
    ) -> Result<Option<StoredArchiveEntry>, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn archive_page(
        &self,
        _: &str,
        _: ArchiveRange<'_>,
        _: ArchiveOrder,
        _: NonZeroUsize,
        _: NonZeroUsize,
        _: ArchivePage,
    ) -> Result<ArchivePage, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn archive_bounds(
        &self,
        _: &str,
        _: u64,
    ) -> Result<Option<(ArchiveId, ArchiveId)>, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn archive_usage(&self, _: &str) -> Result<Option<ArchiveUsage>, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn archives_after(
        &self,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn archive_guard_exists(&self, _: &str) -> Result<bool, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl ArchiveWrites for HeldCommit {
    async fn append_archive_entry(
        &mut self,
        _: &NewArchiveEntry,
    ) -> Result<ArchiveAppend, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn trim_archive(
        &mut self,
        _: &str,
        _: u64,
        _: TrimLimits,
    ) -> Result<ArchiveTrim, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn clear_archive(&mut self, _: &str) -> Result<u64, ArchiveError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl PubsubReads for HeldCommit {
    async fn pubsub_node(&self, _: &str, _: &str) -> Result<Option<StoredPubsubNode>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_nodes_after(
        &self,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<StoredPubsubNode>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_item(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Option<StoredPubsubItem>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_last_item(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<StoredPubsubItem>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_items_before(
        &self,
        _: &str,
        _: &str,
        _: Option<u64>,
        _: PubsubPageLimits,
    ) -> Result<PubsubItemPage, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_item_ids_before(
        &self,
        _: &str,
        _: &str,
        _: Option<u64>,
        _: NonZeroUsize,
        _: NonZeroUsize,
    ) -> Result<PubsubItemIdPage, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_subscription(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Option<Vec<u8>>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_subscriptions_after(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<(String, Vec<u8>)>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pubsub_usage(&self, _: &str) -> Result<PubsubUsage, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl PubsubWrites for HeldCommit {
    async fn create_pubsub_node(
        &mut self,
        _: &str,
        _: &str,
        _: &[u8],
        _: PubsubQuota,
    ) -> Result<(), PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn update_pubsub_node(
        &mut self,
        _: &str,
        _: &str,
        _: &[u8],
        _: NonZeroUsize,
        _: PubsubQuota,
    ) -> Result<Vec<String>, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn put_pubsub_item(
        &mut self,
        _: &str,
        _: &str,
        _: NewPubsubItem<'_>,
        _: NonZeroUsize,
        _: PubsubQuota,
    ) -> Result<PubsubPut, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn remove_pubsub_item(&mut self, _: &str, _: &str, _: &str) -> Result<bool, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn purge_pubsub_node(&mut self, _: &str, _: &str) -> Result<u32, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn delete_pubsub_node(&mut self, _: &str, _: &str) -> Result<bool, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn put_pubsub_subscription(
        &mut self,
        _: &str,
        _: &str,
        _: &str,
        _: &[u8],
        _: PubsubQuota,
    ) -> Result<bool, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn remove_pubsub_subscription(
        &mut self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<bool, PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn clear_pubsub_subscriber(&mut self, _: &str) -> Result<(), PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn clear_pubsub_service(&mut self, _: &str) -> Result<(), PubsubError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl BlockingReads for HeldCommit {
    async fn blocklist(&self, _: &AccountKey) -> Result<Vec<RosterJid>, BlockError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn is_blocked(&self, _: &AccountKey, _: JidRef<'_>) -> Result<bool, BlockError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl BlockingWrites for HeldCommit {
    async fn change_blocklist(
        &mut self,
        _: &AccountKey,
        _: BlockChange<'_>,
    ) -> Result<BlockDelta, BlockError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn delete_blocklist(&mut self, _: &AccountKey) -> Result<(), StorageError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl OfflineReads for HeldCommit {
    async fn offline_messages(
        &self,
        _owner: &AccountKey,
    ) -> Result<Vec<StoredMessage>, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn last_offline_sequence(
        &self,
        _: &AccountKey,
    ) -> Result<Option<OfflineSequence>, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn offline_page(
        &self,
        _: &AccountKey,
        _: Option<OfflineSequence>,
        _: OfflineSequence,
        _: NonZeroUsize,
        _: OfflinePage,
    ) -> Result<OfflinePage, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn offline_count(&self, _owner: &AccountKey) -> Result<usize, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl OfflineWrites for HeldCommit {
    async fn push_offline_message(
        &mut self,
        _owner: &AccountKey,
        _stored_at: u64,
        _stanza: &[u8],
    ) -> Result<OfflineSequence, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn remove_offline_messages_through(
        &mut self,
        _owner: &AccountKey,
        _through: OfflineSequence,
    ) -> Result<usize, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn remove_offline_message(
        &mut self,
        _owner: &AccountKey,
        _sequence: OfflineSequence,
    ) -> Result<bool, OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn clear_offline_messages(&mut self, _owner: &AccountKey) -> Result<(), OfflineError> {
        unreachable!("commit test cannot use storage operations")
    }
}

impl RosterReads for HeldCommit {
    async fn roster(
        &self,
        _owner: &AccountKey,
        _quota: lonewolf_storage::roster::RosterQuota,
    ) -> Result<RosterSnapshot, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn roster_item(
        &self,
        _owner: &AccountKey,
        _jid: &RosterJid,
        _quota: lonewolf_storage::roster::RosterQuota,
    ) -> Result<Option<RosterItem>, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn pending_requests(
        &self,
        _owner: &AccountKey,
    ) -> Result<Vec<PendingSubscription>, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn pending_page(
        &self,
        _: &AccountKey,
        _: Option<&RosterJid>,
        _: NonZeroUsize,
        _: PendingPage,
    ) -> Result<PendingPage, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }

    async fn pending_request(
        &self,
        _owner: &AccountKey,
        _sender: &RosterJid,
    ) -> Result<Option<PendingSubscription>, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn approved_contact(
        &self,
        _: &AccountKey,
        _: &RosterJid,
        _: RosterQuota,
    ) -> Result<Option<ApprovedContact>, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn roster_version(
        &self,
        _: &AccountKey,
    ) -> Result<lonewolf_storage::roster::RosterVersion, lonewolf_storage::roster::RosterError>
    {
        unreachable!()
    }
    async fn roster_subscription(
        &self,
        _: &AccountKey,
        _: &lonewolf_storage::roster::RosterJid,
    ) -> Result<
        Option<lonewolf_storage::roster::RosterSubscription>,
        lonewolf_storage::roster::RosterError,
    > {
        unreachable!()
    }
    async fn next_roster_subscription(
        &self,
        _: &AccountKey,
        _: Option<&lonewolf_storage::roster::RosterJid>,
    ) -> Result<
        Option<(
            lonewolf_storage::roster::RosterJid,
            lonewolf_storage::roster::RosterSubscription,
        )>,
        lonewolf_storage::roster::RosterError,
    > {
        unreachable!()
    }
    async fn next_pending_sender(
        &self,
        _: &AccountKey,
        _: Option<&lonewolf_storage::roster::RosterJid>,
    ) -> Result<Option<lonewolf_storage::roster::RosterJid>, lonewolf_storage::roster::RosterError>
    {
        unreachable!()
    }
    async fn pending_request_exists(
        &self,
        _: &AccountKey,
        _: &lonewolf_storage::roster::RosterJid,
    ) -> Result<bool, lonewolf_storage::roster::RosterError> {
        unreachable!()
    }
}

impl RosterWrites for HeldCommit {
    type Snapshot = Self;
    async fn put_roster_item(
        &mut self,
        _owner: &AccountKey,
        _item: &RosterItem,
        _quota: lonewolf_storage::roster::RosterQuota,
    ) -> Result<RosterVersion, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn remove_roster_item(
        &mut self,
        _owner: &AccountKey,
        _jid: &RosterJid,
    ) -> Result<Option<RosterMutation<RosterItem>>, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn put_pending_request(
        &mut self,
        _owner: &AccountKey,
        _request: PendingSubscription,
        _max_pending_subscription_requests: NonZeroUsize,
    ) -> Result<(), RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn remove_pending_request(
        &mut self,
        _owner: &AccountKey,
        _sender: &RosterJid,
    ) -> Result<bool, RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn clear_roster(&mut self, _owner: &AccountKey) -> Result<(), RosterError> {
        unreachable!("commit test cannot use storage operations")
    }
    async fn set_roster_subscription(
        &mut self,
        _: &Self::Snapshot,
        _: &AccountKey,
        _: &lonewolf_storage::roster::RosterJid,
        _: lonewolf_storage::roster::RosterSubscription,
    ) -> Result<
        Option<lonewolf_storage::roster::RosterVersion>,
        lonewolf_storage::roster::RosterError,
    > {
        unreachable!()
    }
    async fn transition_roster_subscription(
        &mut self,
        _: &AccountKey,
        _: &lonewolf_storage::roster::RosterJid,
        _: lonewolf_storage::roster::RosterSubscription,
        _: lonewolf_storage::roster::RosterSubscription,
    ) -> Result<
        Option<lonewolf_storage::roster::RosterVersion>,
        lonewolf_storage::roster::RosterError,
    > {
        unreachable!()
    }
    async fn remove_roster_subscription(
        &mut self,
        _: &AccountKey,
        _: &lonewolf_storage::roster::RosterJid,
    ) -> Result<
        Option<
            lonewolf_storage::roster::RosterMutation<lonewolf_storage::roster::RosterSubscription>,
        >,
        lonewolf_storage::roster::RosterError,
    > {
        unreachable!()
    }
}

#[test]
fn detached_commit_failures_keep_categories_and_finish_after_requester_cancellation() -> TestResult
{
    for kind in KINDS {
        for cancel in [true, false] {
            Runtime::new()?.block_on(async {
                let owner = account("alice@example.com")?;
                let (release, blocked) = oneshot::channel();
                let mut group = WorkGroup::new();
                let effects: Effects<GlobalChunkAllocator> =
                    Effects::new(vec![owner.clone()], |_| {
                        panic!("failed commit must not run effects")
                    });
                let pending = commit_and_deliver(
                    group.start(),
                    Order::new(),
                    HeldCommit {
                        error: Some(kind),
                        release: blocked,
                        transaction: None,
                    },
                    effects,
                    NoDelivery,
                    None,
                    EffectsDiagnostics {
                        identity: crate::delivery::EffectsIdentity::Account(owner),
                        commit_operation: "iq_set_commit",
                        delivery_operation: "iq_set_effects",
                    },
                );
                let pending = (!cancel).then_some(pending);
                release.send(()).map_err(|_| "commit owner was cancelled")?;
                compio::time::timeout(Duration::from_secs(1), group.drain()).await?;
                if let Some(pending) = pending {
                    let Some(Err(EffectsError::Commit(failure))) = pending.finished().await else {
                        return Err("failed commit must report a commit error".into());
                    };
                    assert_eq!(
                        failure,
                        Failure {
                            kind: FailureKind::Storage(kind),
                            operation: "iq_set_commit",
                        }
                    );
                }
                Ok::<_, Box<dyn std::error::Error>>(())
            })?;
        }
    }
    Ok(())
}

#[test]
fn detached_effect_failure_keeps_category_and_finishes_after_requester_cancellation() -> TestResult
{
    for cancel in [true, false] {
        Runtime::new()?.block_on(async {
            let directory = tempfile::tempdir()?;
            let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
            let owner = account("alice@example.com")?;
            let (release, blocked) = oneshot::channel();
            let effects = Effects::new(vec![owner.clone()], move |_| {
                Box::pin(async move {
                    let _ = blocked.await;
                    Err(DeliveryError)
                })
            });
            let mut group = WorkGroup::new();
            let pending = commit_and_deliver(
                group.start(),
                Order::new(),
                creating(&storage, &owner).await?,
                effects,
                NoDelivery,
                None,
                EffectsDiagnostics {
                    identity: crate::delivery::EffectsIdentity::Account(owner.clone()),
                    commit_operation: "presence_subscription_commit",
                    delivery_operation: "presence_subscription_effects",
                },
            );
            let pending = (!cancel).then_some(pending);
            release.send(()).map_err(|_| "effect owner was cancelled")?;
            compio::time::timeout(Duration::from_secs(5), group.drain()).await?;
            let stored = storage.begin_read().await?;
            assert!(stored.account(&owner).await?.is_some());
            if let Some(pending) = pending {
                let Some(Err(EffectsError::Delivery(failure))) = pending.finished().await else {
                    return Err("failed effects must report a delivery error".into());
                };
                assert_eq!(
                    failure,
                    Failure {
                        kind: FailureKind::Delivery,
                        operation: "presence_subscription_effects",
                    }
                );
            }
            Ok::<_, Box<dyn std::error::Error>>(())
        })?;
    }
    Ok(())
}

#[test]
fn storage_failures_keep_only_the_error_kind_and_operation() {
    for kind in KINDS {
        let failure = storage_failure(seeded_error(kind), "offline_acknowledge");
        assert_eq!(
            failure,
            Failure {
                kind: FailureKind::Storage(kind),
                operation: "offline_acknowledge",
            }
        );
        assert!(!format!("{failure:?} {}", failure.kind.as_str()).contains(SENSITIVE_SOURCE));
    }
}
