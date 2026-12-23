// SPDX-License-Identifier: Apache-2.0

use std::array;
use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use async_lock::MutexGuard;
use lonewolf_storage::account::AccountKey;

const GATES: usize = 64;

/// Lets one task at a time read what an account shows and send it, so that nobody gets an older state after a newer
/// one. Accounts share the locks.
pub(super) struct Gates {
    locks: [async_lock::Mutex<()>; GATES],
    hasher: RandomState,
    /// The accounts that are being deleted, with the number of deletions that are not over.
    closed: parking_lot::Mutex<HashMap<AccountKey, usize>>,
}

/// Keeps an account closed until it is dropped.
pub(super) struct Closed {
    gates: Arc<Gates>,
    account: AccountKey,
}

impl Default for Gates {
    fn default() -> Self {
        Self {
            locks: array::from_fn(|_| async_lock::Mutex::default()),
            hasher: RandomState::new(),
            closed: parking_lot::Mutex::default(),
        }
    }
}

impl Gates {
    /// Waits until no one else sends for the account. Returns `None` while the account is being deleted.
    pub(super) async fn enter(&self, account: &AccountKey) -> Option<MutexGuard<'_, ()>> {
        let turn = self.lock(account).lock().await;
        (!self.is_closed(account.as_str())).then_some(turn)
    }

    pub(super) fn is_closed(&self, account: &str) -> bool {
        let closed = self.closed.lock();
        closed.keys().any(|deleted| deleted.as_str() == account)
    }

    /// Lets no one in for the account anymore and waits for who is already in.
    pub(super) async fn close(self: &Arc<Self>, account: &AccountKey) -> Closed {
        *self.closed.lock().entry(account.clone()).or_default() += 1;
        let closed = Closed {
            gates: Arc::clone(self),
            account: account.clone(),
        };
        drop(self.lock(account).lock().await);
        closed
    }

    fn lock(&self, account: &AccountKey) -> &async_lock::Mutex<()> {
        let hash = self.hasher.hash_one(account.as_str());
        &self.locks[(hash % GATES as u64) as usize]
    }
}

impl Drop for Closed {
    fn drop(&mut self) {
        let mut closed = self.gates.closed.lock();
        if let Some(deletions) = closed.get_mut(&self.account) {
            *deletions -= 1;
            if *deletions == 0 {
                closed.remove(&self.account);
            }
        }
    }
}
