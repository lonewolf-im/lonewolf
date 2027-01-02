// SPDX-License-Identifier: Apache-2.0

use std::future::Future;
use std::num::NonZeroUsize;

use lonewolf_auth::scram::{ScramCredentials, ScramHash, ScramVerifier};

use super::{CachedRead, CachedWrite};
use crate::account::{Account, AccountError, AccountKey, AccountReads, AccountWrites, NewAccount};
use crate::archive::{
    ArchiveAppend, ArchiveError, ArchiveId, ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads,
    ArchiveTrim, ArchiveUsage, ArchiveWrites, NewArchiveEntry, StoredArchiveEntry, TrimLimits,
};
use crate::muc::{MucRoomError, MucRoomReads, MucRoomWrites, StoredMucAffiliation, StoredMucRoom};
use crate::offline::{
    OfflineError, OfflinePage, OfflineReads, OfflineSequence, OfflineWrites, StoredMessage,
};
use crate::private::{
    PrivateXmlChange, PrivateXmlEntry, PrivateXmlError, PrivateXmlQuota, PrivateXmlReads,
    PrivateXmlWrites, StoredPrivateXml,
};
use crate::pubsub::{
    NewPubsubItem, PubsubError, PubsubItemIdPage, PubsubItemPage, PubsubPageLimits, PubsubPut,
    PubsubQuota, PubsubReads, PubsubUsage, PubsubWrites, StoredPubsubItem, StoredPubsubNode,
};
use crate::roster::{
    ApprovedContact, PendingPage, PendingSubscription, RosterError, RosterItem, RosterJid,
    RosterMutation, RosterQuota, RosterReads, RosterSnapshot, RosterSubscription, RosterVersion,
    RosterWrites,
};
use crate::vcard::{StoredVCard, VCardError, VCardQuota, VCardReads, VCardWrites};

macro_rules! forward_reads {
    ($trait:ident { $(
        fn $method:ident(&$self:ident $(, $arg:ident: $type:ty)* $(,)?)
            -> $result:ty;
    )* }) => {
        impl<T: $trait> $trait for CachedRead<T> {
            $(fn $method(&$self $(, $arg: $type)*) -> impl Future<Output = $result> + Send {
                $self.inner.$method($($arg),*)
            })*
        }

        impl<T: $trait> $trait for CachedWrite<T> {
            $(fn $method(&$self $(, $arg: $type)*) -> impl Future<Output = $result> + Send {
                $self.inner.$method($($arg),*)
            })*
        }
    };
}

macro_rules! forward_writes {
    ($trait:ident { $(
        fn $method:ident(&mut $self:ident $(, $arg:ident: $type:ty)* $(,)?)
            -> $result:ty;
    )* }) => {
        impl<T: $trait> $trait for CachedWrite<T> {
            $(fn $method(&mut $self $(, $arg: $type)*) -> impl Future<Output = $result> + Send {
                $self.inner.$method($($arg),*)
            })*
        }
    };
}

forward_reads! {
    AccountReads {
        fn account(&self, key: &AccountKey) -> Result<Option<Account>, AccountError>;
        fn scram(&self, key: &AccountKey, hash: ScramHash) -> Result<Option<ScramVerifier>, AccountError>;
        fn accounts_after(&self, after: Option<&AccountKey>, limit: NonZeroUsize) -> Result<Vec<Account>, AccountError>;
    }
}

forward_writes! {
    AccountWrites {
        fn create_account(&mut self, account: NewAccount) -> Result<(), AccountError>;
        fn delete_account(&mut self, key: &AccountKey) -> Result<(), AccountError>;
        fn replace_credentials(&mut self, key: &AccountKey, credentials: ScramCredentials) -> Result<(), AccountError>;
    }
}

forward_reads! {
    ArchiveReads {
        fn archive_entry(&self, archive: &str, id: ArchiveId) -> Result<Option<StoredArchiveEntry>, ArchiveError>;
        fn archive_page(&self, archive: &str, range: ArchiveRange<'_>, order: ArchiveOrder, limit: NonZeroUsize, max_bytes: NonZeroUsize, page: ArchivePage) -> Result<ArchivePage, ArchiveError>;
        fn archive_bounds(&self, archive: &str, from: u64) -> Result<Option<(ArchiveId, ArchiveId)>, ArchiveError>;
        fn archive_usage(&self, archive: &str) -> Result<Option<ArchiveUsage>, ArchiveError>;
        fn archives_after(&self, after: Option<&str>, limit: NonZeroUsize) -> Result<Vec<(Box<str>, ArchiveUsage)>, ArchiveError>;
        fn archive_guard_exists(&self, archive: &str) -> Result<bool, ArchiveError>;
    }
}

forward_writes! {
    ArchiveWrites {
        fn append_archive_entry(&mut self, entry: &NewArchiveEntry) -> Result<ArchiveAppend, ArchiveError>;
        fn trim_archive(&mut self, archive: &str, before: u64, limits: TrimLimits) -> Result<ArchiveTrim, ArchiveError>;
        fn clear_archive(&mut self, archive: &str) -> Result<u64, ArchiveError>;
    }
}

forward_reads! {
    MucRoomReads {
        fn muc_rooms_after(&self, service: &str, after: Option<&str>, limit: NonZeroUsize) -> Result<Vec<StoredMucRoom>, MucRoomError>;
        fn muc_affiliations_after(&self, service: &str, room: &str, after: Option<&str>, limit: NonZeroUsize) -> Result<Vec<StoredMucAffiliation>, MucRoomError>;
    }
}

forward_writes! {
    MucRoomWrites {
        fn put_muc_room(&mut self, service: &str, room: &str, record: &[u8]) -> Result<(), MucRoomError>;
        fn delete_muc_room(&mut self, service: &str, room: &str) -> Result<bool, MucRoomError>;
        fn put_muc_affiliation(&mut self, service: &str, room: &str, jid: &str, value: &[u8]) -> Result<(), MucRoomError>;
        fn delete_muc_affiliation(&mut self, service: &str, room: &str, jid: &str) -> Result<bool, MucRoomError>;
    }
}

forward_reads! {
    OfflineReads {
        fn offline_messages(&self, owner: &AccountKey) -> Result<Vec<StoredMessage>, OfflineError>;
        fn last_offline_sequence(&self, owner: &AccountKey) -> Result<Option<OfflineSequence>, OfflineError>;
        fn offline_page(&self, owner: &AccountKey, after: Option<OfflineSequence>, through: OfflineSequence, max_bytes: NonZeroUsize, page: OfflinePage) -> Result<OfflinePage, OfflineError>;
        fn contains_offline_message(&self, owner: &AccountKey, sequence: OfflineSequence) -> Result<bool, OfflineError>;
        fn offline_count(&self, owner: &AccountKey) -> Result<usize, OfflineError>;
    }
}

forward_writes! {
    OfflineWrites {
        fn push_offline_message(&mut self, owner: &AccountKey, stored_at: u64, stanza: &[u8]) -> Result<OfflineSequence, OfflineError>;
        fn remove_offline_messages_through(&mut self, owner: &AccountKey, through: OfflineSequence) -> Result<usize, OfflineError>;
        fn remove_offline_message(&mut self, owner: &AccountKey, sequence: OfflineSequence) -> Result<bool, OfflineError>;
        fn clear_offline_messages(&mut self, owner: &AccountKey) -> Result<(), OfflineError>;
    }
}

forward_reads! {
    PrivateXmlReads {
        fn private_xml(&self, owner: &AccountKey, namespace: &str, name: &str) -> Result<Option<StoredPrivateXml>, PrivateXmlError>;
        fn private_xml_entries(&self, owner: &AccountKey) -> Result<Vec<PrivateXmlEntry>, PrivateXmlError>;
    }
}

forward_writes! {
    PrivateXmlWrites {
        fn update_private_xml(&mut self, owner: &AccountKey, changes: &[PrivateXmlChange<'_>], quota: PrivateXmlQuota) -> Result<(), PrivateXmlError>;
        fn clear_private_xml(&mut self, owner: &AccountKey) -> Result<(), PrivateXmlError>;
    }
}

forward_reads! {
    PubsubReads {
        fn pubsub_node(&self, service: &str, node: &str) -> Result<Option<StoredPubsubNode>, PubsubError>;
        fn pubsub_nodes_after(&self, service: &str, after: Option<&str>, limit: NonZeroUsize) -> Result<Vec<StoredPubsubNode>, PubsubError>;
        fn pubsub_item(&self, service: &str, node: &str, item: &str) -> Result<Option<StoredPubsubItem>, PubsubError>;
        fn pubsub_last_item(&self, service: &str, node: &str) -> Result<Option<StoredPubsubItem>, PubsubError>;
        fn pubsub_items_before(&self, service: &str, node: &str, before: Option<u64>, limits: PubsubPageLimits) -> Result<PubsubItemPage, PubsubError>;
        fn pubsub_item_ids_before(&self, service: &str, node: &str, before: Option<u64>, limit: NonZeroUsize, max_bytes: NonZeroUsize) -> Result<PubsubItemIdPage, PubsubError>;
        fn pubsub_subscription(&self, service: &str, node: &str, jid: &str) -> Result<Option<Vec<u8>>, PubsubError>;
        fn pubsub_subscriptions_after(&self, service: &str, node: &str, after: Option<&str>, limit: NonZeroUsize) -> Result<Vec<(String, Vec<u8>)>, PubsubError>;
        fn pubsub_usage(&self, service: &str) -> Result<PubsubUsage, PubsubError>;
    }
}

forward_writes! {
    PubsubWrites {
        fn create_pubsub_node(&mut self, service: &str, node: &str, record: &[u8], quota: PubsubQuota) -> Result<(), PubsubError>;
        fn update_pubsub_node(&mut self, service: &str, node: &str, record: &[u8], max_items: NonZeroUsize, quota: PubsubQuota) -> Result<Vec<String>, PubsubError>;
        fn put_pubsub_item(&mut self, service: &str, node: &str, item: NewPubsubItem<'_>, max_items: NonZeroUsize, quota: PubsubQuota) -> Result<PubsubPut, PubsubError>;
        fn remove_pubsub_item(&mut self, service: &str, node: &str, item: &str) -> Result<bool, PubsubError>;
        fn purge_pubsub_node(&mut self, service: &str, node: &str) -> Result<u32, PubsubError>;
        fn delete_pubsub_node(&mut self, service: &str, node: &str) -> Result<bool, PubsubError>;
        fn put_pubsub_subscription(&mut self, service: &str, node: &str, jid: &str, value: &[u8], quota: PubsubQuota) -> Result<bool, PubsubError>;
        fn remove_pubsub_subscription(&mut self, service: &str, node: &str, jid: &str) -> Result<bool, PubsubError>;
        fn clear_pubsub_subscriber(&mut self, subscriber: &str) -> Result<(), PubsubError>;
        fn clear_pubsub_service(&mut self, service: &str) -> Result<(), PubsubError>;
    }
}

forward_reads! {
    RosterReads {
        fn roster(&self, owner: &AccountKey, quota: RosterQuota) -> Result<RosterSnapshot, RosterError>;
        fn roster_item(&self, owner: &AccountKey, jid: &RosterJid, quota: RosterQuota) -> Result<Option<RosterItem>, RosterError>;
        fn approved_contact(&self, owner: &AccountKey, jid: &RosterJid, quota: RosterQuota) -> Result<Option<ApprovedContact>, RosterError>;
        fn roster_version(&self, owner: &AccountKey) -> Result<RosterVersion, RosterError>;
        fn roster_subscription(&self, owner: &AccountKey, jid: &RosterJid) -> Result<Option<RosterSubscription>, RosterError>;
        fn next_roster_subscription(&self, owner: &AccountKey, after: Option<&RosterJid>) -> Result<Option<(RosterJid, RosterSubscription)>, RosterError>;
        fn next_pending_sender(&self, owner: &AccountKey, after: Option<&RosterJid>) -> Result<Option<RosterJid>, RosterError>;
        fn pending_request_exists(&self, owner: &AccountKey, sender: &RosterJid) -> Result<bool, RosterError>;
        fn pending_page(&self, owner: &AccountKey, after: Option<&RosterJid>, max_bytes: NonZeroUsize, page: PendingPage) -> Result<PendingPage, RosterError>;
        fn pending_requests(&self, owner: &AccountKey) -> Result<Vec<PendingSubscription>, RosterError>;
        fn pending_request(&self, owner: &AccountKey, sender: &RosterJid) -> Result<Option<PendingSubscription>, RosterError>;
    }
}

impl<T: RosterWrites> RosterWrites for CachedWrite<T> {
    type Snapshot = CachedRead<T::Snapshot>;

    fn put_roster_item(
        &mut self,
        owner: &AccountKey,
        item: &RosterItem,
        quota: RosterQuota,
    ) -> impl Future<Output = Result<RosterVersion, RosterError>> + Send {
        self.inner.put_roster_item(owner, item, quota)
    }

    fn set_roster_subscription(
        &mut self,
        before: &Self::Snapshot,
        owner: &AccountKey,
        jid: &RosterJid,
        subscription: RosterSubscription,
    ) -> impl Future<Output = Result<Option<RosterVersion>, RosterError>> + Send {
        self.inner
            .set_roster_subscription(before.inner(), owner, jid, subscription)
    }

    fn transition_roster_subscription(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
        expected: RosterSubscription,
        subscription: RosterSubscription,
    ) -> impl Future<Output = Result<Option<RosterVersion>, RosterError>> + Send {
        self.inner
            .transition_roster_subscription(owner, jid, expected, subscription)
    }

    fn remove_roster_subscription(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
    ) -> impl Future<Output = Result<Option<RosterMutation<RosterSubscription>>, RosterError>> + Send
    {
        self.inner.remove_roster_subscription(owner, jid)
    }

    fn remove_roster_item(
        &mut self,
        owner: &AccountKey,
        jid: &RosterJid,
    ) -> impl Future<Output = Result<Option<RosterMutation<RosterItem>>, RosterError>> + Send {
        self.inner.remove_roster_item(owner, jid)
    }

    fn put_pending_request(
        &mut self,
        owner: &AccountKey,
        request: PendingSubscription,
        max_pending_subscription_requests: NonZeroUsize,
    ) -> impl Future<Output = Result<(), RosterError>> + Send {
        self.inner
            .put_pending_request(owner, request, max_pending_subscription_requests)
    }

    fn remove_pending_request(
        &mut self,
        owner: &AccountKey,
        sender: &RosterJid,
    ) -> impl Future<Output = Result<bool, RosterError>> + Send {
        self.inner.remove_pending_request(owner, sender)
    }

    fn clear_roster(
        &mut self,
        owner: &AccountKey,
    ) -> impl Future<Output = Result<(), RosterError>> + Send {
        self.inner.clear_roster(owner)
    }
}

forward_reads! {
    VCardReads {
        fn vcard(&self, owner: &AccountKey) -> Result<Option<StoredVCard>, VCardError>;
    }
}

forward_writes! {
    VCardWrites {
        fn replace_vcard(&mut self, owner: &AccountKey, xml: &str, quota: VCardQuota) -> Result<(), VCardError>;
        fn delete_vcard(&mut self, owner: &AccountKey) -> Result<(), VCardError>;
    }
}
