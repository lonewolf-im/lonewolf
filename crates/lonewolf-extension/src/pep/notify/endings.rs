// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use lonewolf_storage::account::AccountKey;
use parking_lot::Mutex;

/// The deletions of nodes that are not announced to everyone yet, in the order of the changes of each account.
#[derive(Default)]
pub(super) struct Endings {
    waiting: Mutex<HashMap<AccountKey, Vec<Arc<Readers>>>>,
}

/// Who could read a node until it was deleted.
pub(super) struct Readers {
    node: Box<str>,
    hasher: RandomState,
    /// Hashes in ascending order, because the addresses of a full roster take megabytes.
    marks: Box<[u64]>,
    is_committed: AtomicBool,
}

/// Keeps the readers of a deleted node known until it is dropped.
pub(super) struct Ending {
    endings: Arc<Endings>,
    account: AccountKey,
    readers: Arc<Readers>,
}

impl Endings {
    /// Call it before the deletion is committed, so that no one can see that the node is gone and not find its readers.
    pub(super) fn add<'a>(
        self: &Arc<Self>,
        account: &AccountKey,
        node: &str,
        readers: impl Iterator<Item = &'a str>,
    ) -> Ending {
        let hasher = RandomState::new();
        let mut marks: Box<[_]> = readers.map(|jid| hasher.hash_one(jid)).collect();
        marks.sort_unstable();
        let readers = Arc::new(Readers {
            node: node.into(),
            hasher,
            marks,
            is_committed: AtomicBool::new(false),
        });
        let mut waiting = self.waiting.lock();
        let endings = waiting.entry(account.clone()).or_default();
        endings.push(Arc::clone(&readers));
        Ending {
            endings: Arc::clone(self),
            account: account.clone(),
            readers,
        }
    }

    /// Call it in the transaction of each later change of the account. Writes come one after another, so the deletions
    /// that wait are committed then.
    pub(super) fn confirm(&self, account: &AccountKey) {
        for readers in self.waiting.lock().get(account).into_iter().flatten() {
            readers.is_committed.store(true, Ordering::Relaxed);
        }
    }

    /// The readers of the node that was deleted first, which is the one that every earlier change is about.
    pub(super) fn readers(&self, account: &AccountKey, node: &str) -> Option<Arc<Readers>> {
        let waiting = self.waiting.lock();
        let mut endings = waiting.get(account)?.iter();
        endings.find(|readers| *readers.node == *node).cloned()
    }
}

impl Readers {
    pub(super) fn contains(&self, jid: &str) -> bool {
        let mark = self.hasher.hash_one(jid);
        self.marks.binary_search(&mark).is_ok()
    }

    /// Whether the node is known to be gone. A new one can have its name only then.
    pub(super) fn is_committed(&self) -> bool {
        self.is_committed.load(Ordering::Relaxed)
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        let mut waiting = self.endings.waiting.lock();
        if let Some(endings) = waiting.get_mut(&self.account) {
            endings.retain(|readers| !Arc::ptr_eq(readers, &self.readers));
            if endings.is_empty() {
                waiting.remove(&self.account);
            }
        }
    }
}
