// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::sync::{Arc, OnceLock};

use lonewolf_storage::Storage;
use lonewolf_storage::account::AccountKey;
use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::stanza::{Element, ElementRef};

use crate::delivery::{HandlerError, HostLookup};
use crate::gates::Gates;
use crate::iq::IqRequest;
use crate::pep::ListPlan;
use crate::{Effects, ExtensionFuture, HostOptions};

/// Keeps the bookmark list in the private XML of an account the same as its other bookmarks.
pub(crate) trait PrivateBookmarks<A: ChunkAllocator, S: Storage>: Send + Sync {
    /// Builds the whole list, and fails when any part of it cannot be read. A client that got a shorter list would save
    /// it and so remove the rest.
    fn read<'a>(
        &'a self,
        owner: &'a AccountKey,
        transaction: &'a S::Read,
        response: &'a mut Arena<A>,
    ) -> ExtensionFuture<'a, Result<Element, HandlerError>>;

    /// Finds out what `list` changes about the bookmarks that `snapshot` shows. Returns `None` when they are the same.
    fn plan<'a>(
        &'a self,
        owner: &'a AccountKey,
        list: &'a ElementRef<'a, Arena<A>>,
        snapshot: &'a S::Read,
    ) -> ExtensionFuture<'a, Result<Option<ListPlan>, HandlerError>>;

    /// Makes the bookmarks those of `list`, which `request` saves as private XML in the same transaction. Drop the
    /// transaction when this fails.
    fn replace<'a>(
        &'a self,
        owner: &'a AccountKey,
        request: &'a IqRequest<'a, A>,
        list: &'a ElementRef<'a, Arena<A>>,
        plan: ListPlan,
        transaction: &'a mut S::Write,
        hosts: &'a dyn HostLookup,
    ) -> ExtensionFuture<'a, Result<Effects<A>, HandlerError>>;
}

type Hosts = BTreeSet<Box<str>>;

/// Joins the two extensions that store bookmarks on the hosts that enable both. Filled while the extensions are built
/// and only read once they are registered.
pub(crate) struct Link<A, S> {
    private: OnceLock<Hosts>,
    bookmarks: OnceLock<(Hosts, Arc<dyn PrivateBookmarks<A, S>>)>,
    saves: Arc<Gates>,
}

impl<A, S> Default for Link<A, S> {
    fn default() -> Self {
        Self {
            private: OnceLock::new(),
            bookmarks: OnceLock::new(),
            saves: Arc::default(),
        }
    }
}

impl<A, S> Link<A, S> {
    /// Lets one save of an account at a time wait for the write transaction, whichever extension it is for. So the
    /// writes of others never wait for all of its sessions, and only one save keeps what it planned in memory.
    pub(crate) fn saves(&self) -> Arc<Gates> {
        Arc::clone(&self.saves)
    }
}

impl<A: ChunkAllocator, S: Storage> Link<A, S> {
    /// Names the hosts that store private XML.
    pub(crate) fn store_private(&self, hosts: &[HostOptions<'_>]) {
        self.private.get_or_init(|| domains(hosts));
    }

    /// Names the hosts whose bookmarks `bookmarks` keeps.
    pub(crate) fn keep_bookmarks(
        &self,
        hosts: &[HostOptions<'_>],
        bookmarks: Arc<dyn PrivateBookmarks<A, S>>,
    ) {
        self.bookmarks.get_or_init(|| (domains(hosts), bookmarks));
    }

    pub(crate) fn stores_private(&self, host: &str) -> bool {
        self.private.get().is_some_and(|hosts| hosts.contains(host))
    }

    pub(crate) fn bookmarks(&self, host: &str) -> Option<&dyn PrivateBookmarks<A, S>> {
        let (hosts, bookmarks) = self.bookmarks.get()?;
        hosts.contains(host).then_some(&**bookmarks)
    }
}

fn domains(hosts: &[HostOptions<'_>]) -> Hosts {
    hosts.iter().map(|host| host.domain.into()).collect()
}
