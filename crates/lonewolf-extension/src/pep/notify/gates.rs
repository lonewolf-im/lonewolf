// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use async_lock::MutexGuardArc;
use lonewolf_storage::account::AccountKey;

/// Lets one task at a time read what an account shows and send it, so that nobody gets an older state after a newer
/// one. Accounts never wait for each other, because a deletion waits here while it holds up every write of the server.
#[derive(Default)]
pub(super) struct Gates {
    /// The lock of each account that a task sends or waits for, with the number of these tasks.
    locks: parking_lot::Mutex<HashMap<AccountKey, (Lock, usize)>>,
    /// The accounts that are being deleted, with the number of deletions that are not over.
    closed: parking_lot::Mutex<HashMap<AccountKey, usize>>,
}

/// Keeps an account closed until it is dropped.
pub(super) struct Closed {
    gates: Arc<Gates>,
    account: AccountKey,
}

type Lock = Arc<async_lock::Mutex<()>>;

/// The fields drop in this order, so that the lock is free before it can leave the map.
pub(super) struct Turn<'a> {
    _guard: MutexGuardArc<()>,
    _place: Place<'a>,
}

/// Keeps the lock of an account in the map.
struct Place<'a> {
    gates: &'a Gates,
    account: &'a AccountKey,
}

impl Gates {
    /// Waits until no one else sends for the account. Returns `None` while the account is being deleted.
    pub(super) async fn enter<'a>(&'a self, account: &'a AccountKey) -> Option<Turn<'a>> {
        let turn = self.wait(account).await;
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
        drop(self.wait(account).await);
        closed
    }

    async fn wait<'a>(&'a self, account: &'a AccountKey) -> Turn<'a> {
        let lock = {
            let mut locks = self.locks.lock();
            let (lock, tasks) = locks.entry(account.clone()).or_default();
            *tasks += 1;
            Arc::clone(lock)
        };
        let place = Place {
            gates: self,
            account,
        };
        Turn {
            _guard: lock.lock_arc().await,
            _place: place,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.locks.lock().len()
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut locks = self.gates.locks.lock();
        if let Some((_, tasks)) = locks.get_mut(self.account) {
            *tasks -= 1;
            if *tasks == 0 {
                locks.remove(self.account);
            }
        }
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
