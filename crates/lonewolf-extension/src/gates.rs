// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use async_lock::MutexGuardArc;
use lonewolf_storage::account::AccountKey;

/// Lets one task at a time do a kind of work for an account. Accounts never wait for each other, because a deletion can
/// wait here while it holds up every write of the server.
#[derive(Default)]
pub(crate) struct Gates {
    /// The lock of each account that a task works or waits for, with the number of these tasks.
    locks: parking_lot::Mutex<HashMap<AccountKey, (Lock, usize)>>,
    /// The accounts that are being deleted, with the number of deletions that are not over.
    closed: parking_lot::Mutex<HashMap<AccountKey, usize>>,
}

/// Keeps an account closed until it is dropped.
pub(crate) struct Closed {
    gates: Arc<Gates>,
    account: AccountKey,
}

type Lock = Arc<async_lock::Mutex<()>>;

/// The fields drop in this order, so that the lock is free before it can leave the map.
pub(crate) struct Turn {
    _guard: MutexGuardArc<()>,
    _place: Place,
}

/// Keeps the lock of an account in the map.
struct Place {
    gates: Arc<Gates>,
    account: AccountKey,
}

impl Gates {
    /// Waits like [`Self::wait`]. Returns `None` while the account is being deleted.
    pub(crate) async fn enter(self: &Arc<Self>, account: &AccountKey) -> Option<Turn> {
        let turn = self.wait(account).await;
        (!self.is_closed(account.as_str())).then_some(turn)
    }

    pub(crate) fn is_closed(&self, account: &str) -> bool {
        let closed = self.closed.lock();
        closed.keys().any(|deleted| deleted.as_str() == account)
    }

    /// Lets no one in for the account anymore and waits for who is already in.
    pub(crate) async fn close(self: &Arc<Self>, account: &AccountKey) -> Closed {
        *self.closed.lock().entry(account.clone()).or_default() += 1;
        let closed = Closed {
            gates: Arc::clone(self),
            account: account.clone(),
        };
        drop(self.wait(account).await);
        closed
    }

    /// Waits until no one else works for the account.
    pub(crate) async fn wait(self: &Arc<Self>, account: &AccountKey) -> Turn {
        let lock = {
            let mut locks = self.locks.lock();
            let (lock, tasks) = locks.entry(account.clone()).or_default();
            *tasks += 1;
            Arc::clone(lock)
        };
        let place = Place {
            gates: Arc::clone(self),
            account: account.clone(),
        };
        #[cfg(test)]
        crate::steps::stop_while_locked(&lock).await;
        Turn {
            _guard: lock.lock_arc().await,
            _place: place,
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.locks.lock().len()
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut locks = self.gates.locks.lock();
        if let Some((_, tasks)) = locks.get_mut(&self.account) {
            *tasks -= 1;
            if *tasks == 0 {
                locks.remove(&self.account);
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
