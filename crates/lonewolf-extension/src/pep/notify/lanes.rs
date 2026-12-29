// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::mem::{replace, take};
use std::sync::Arc;
use std::task::{Poll, Waker};

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::RosterJid;
use parking_lot::{Mutex, MutexGuard};

use super::{Job, LastItem, Occasion};
#[cfg(test)]
use crate::steps::{Point, note};

/// The waiting changes from which on an account gets no new ones.
const MAX_WAITING_CHANGES: usize = 32;

/// How many last items wait for changes of one account.
pub(super) const MAX_WAITING_LAST_ITEMS: usize = 2_048;

/// The notifications of each account that are not sent yet, in the order of the changes.
#[derive(Default)]
pub(super) struct Lanes {
    accounts: Mutex<Accounts>,
}

/// Holds an account for as long as one of its changes is not over or someone works off its jobs.
type Accounts = HashMap<AccountKey, Waiting>;

#[derive(Default)]
struct Waiting {
    nodes: HashMap<Arc<str>, Node>,
    jobs: VecDeque<Job>,
    has_lane: bool,
    /// Set while the lane waits for a change to be queued or dropped.
    idle: Option<Waker>,
}

/// A node that has a [`Pending`] change.
#[derive(Default)]
struct Node {
    changes: usize,
    /// One for each client and reason, in their order. They become jobs when the last of the changes is over.
    last_items: Vec<LastItem>,
}

/// Keeps a change known until it is dropped, so that the last items of its node wait for it.
pub(super) struct Pending {
    lanes: Arc<Lanes>,
    account: AccountKey,
    pub(super) node: Arc<str>,
}

/// The right to work off the jobs of one account. Dropping it early drops the jobs and the last items that wait.
pub(super) struct Lane {
    lanes: Arc<Lanes>,
    pub(super) account: AccountKey,
    over: bool,
}

impl Waiting {
    fn last_items(&self) -> usize {
        let held = self.nodes.values().map(|node| node.last_items.len());
        let due = self.jobs.iter();
        let due = due.filter(|job| matches!(job, Job::LastItem(..))).count();
        held.sum::<usize>() + due
    }

    fn holds_last_items(&self) -> bool {
        self.nodes.values().any(|node| !node.last_items.is_empty())
    }

    fn is_over(&self) -> bool {
        self.nodes.is_empty() && self.jobs.is_empty() && !self.has_lane
    }
}

impl Lanes {
    pub(super) fn is_full(&self, account: &AccountKey) -> bool {
        self.accounts.lock().get(account).is_some_and(|waiting| {
            let changes: usize = waiting.jobs.iter().map(Job::weight).sum();
            changes >= MAX_WAITING_CHANGES
        })
    }

    /// Call it before the change is committed, so that no one can see the change and not find it here.
    pub(super) fn register(self: &Arc<Self>, account: &AccountKey, node: &str) -> Pending {
        let node: Arc<str> = node.into();
        let mut accounts = self.accounts.lock();
        let waiting = accounts.entry(account.clone()).or_default();
        waiting.nodes.entry(Arc::clone(&node)).or_default().changes += 1;
        Pending {
            lanes: Arc::clone(self),
            account: account.clone(),
            node,
        }
    }

    /// Call [`Self::lane`] afterwards, because someone has to work off the job.
    pub(super) fn push(&self, account: &AccountKey, job: Job) {
        let mut accounts = self.accounts.lock();
        let waiting = accounts.entry(account.clone()).or_default();
        if matches!(job, Job::List { .. }) {
            // One list is enough, because it shows the state at the time when it is sent.
            waiting.jobs.retain(|job| !matches!(job, Job::List { .. }));
        }
        waiting.jobs.push_back(job);
        let idle = waiting.idle.take();
        unlock(accounts, idle);
    }

    /// Keeps a last item back while a change of its node is not over. Returns whether it did. Then call
    /// [`Self::lane`], because someone has to work it off.
    ///
    /// Call it after storage was read for the last item, and only while no one else sends for the account. Otherwise a
    /// change that storage showed can be sent after the last item.
    pub(super) fn defer(
        &self,
        account: &AccountKey,
        node: &str,
        contact: Option<&RosterJid>,
        (resource, occasion): (&str, Occasion),
    ) -> bool {
        let mut accounts = self.accounts.lock();
        let Some(waiting) = accounts.get_mut(account) else {
            return false;
        };
        let has_room = waiting.last_items() < MAX_WAITING_LAST_ITEMS;
        let Some(Node { last_items, .. }) = waiting.nodes.get_mut(node) else {
            return false;
        };
        let key = (resource, occasion == Occasion::Subscription);
        let known = last_items.binary_search_by(|known| {
            let is_subscription = known.occasion == Occasion::Subscription;
            (&*known.resource, is_subscription).cmp(&key)
        });
        match known {
            Ok(known) => {
                let known = &mut last_items[known].occasion;
                *known = occasion.max(*known);
            }
            Err(place) if has_room => {
                let last_item = LastItem {
                    resource: resource.into(),
                    contact: contact.cloned(),
                    occasion,
                };
                last_items.insert(place, last_item);
            }
            Err(_) => return false,
        }
        true
    }

    /// Returns `None` when someone works off the jobs of the account already.
    pub(super) fn lane(self: &Arc<Self>, account: &AccountKey) -> Option<Lane> {
        let mut accounts = self.accounts.lock();
        let waiting = accounts.entry(account.clone()).or_default();
        let is_free = !replace(&mut waiting.has_lane, true);
        is_free.then(|| Lane {
            lanes: Arc::clone(self),
            account: account.clone(),
            over: false,
        })
    }

    pub(super) fn clear(&self, account: &AccountKey) {
        clear(self.accounts.lock(), account);
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.accounts.lock().is_empty()
    }
}

fn clear(mut accounts: MutexGuard<'_, Accounts>, account: &AccountKey) {
    let Some(waiting) = accounts.get_mut(account) else {
        return;
    };
    for node in waiting.nodes.values_mut() {
        node.last_items.clear();
    }
    let jobs = take(&mut waiting.jobs);
    let idle = waiting.idle.take();
    if waiting.is_over() {
        accounts.remove(account);
    }
    unlock(accounts, idle);
    // Only now, because each change takes the lock to end.
    drop(jobs);
}

/// Wakes a lane when it can take the lock.
fn unlock(accounts: MutexGuard<'_, Accounts>, idle: Option<Waker>) {
    drop(accounts);
    if let Some(idle) = idle {
        idle.wake();
    }
}

impl Lane {
    /// Waits while a last item waits for a change that is not queued. Returns `None` when nothing waits anymore.
    pub(super) async fn next(&mut self) -> Option<Job> {
        poll_fn(|context| {
            let mut accounts = self.lanes.accounts.lock();
            let Some(waiting) = accounts.get_mut(&self.account) else {
                self.over = true;
                return Poll::Ready(None);
            };
            if let Some(job) = waiting.jobs.pop_front() {
                return Poll::Ready(Some(job));
            }
            if waiting.holds_last_items() {
                waiting.idle = Some(context.waker().clone());
                #[cfg(test)]
                note(Point::Idle);
                return Poll::Pending;
            }
            waiting.has_lane = false;
            self.over = true;
            if waiting.is_over() {
                accounts.remove(&self.account);
            }
            Poll::Ready(None)
        })
        .await
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        if self.over {
            return;
        }
        let mut accounts = self.lanes.accounts.lock();
        if let Some(waiting) = accounts.get_mut(&self.account) {
            waiting.has_lane = false;
        }
        clear(accounts, &self.account);
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        let mut accounts = self.lanes.accounts.lock();
        let Some(waiting) = accounts.get_mut(&self.account) else {
            return;
        };
        let Some(node) = waiting.nodes.get_mut(&self.node) else {
            return;
        };
        node.changes -= 1;
        if node.changes > 0 {
            return;
        }
        for last_item in take(&mut node.last_items) {
            let job = Job::LastItem(Arc::clone(&self.node), last_item);
            waiting.jobs.push_front(job);
        }
        waiting.nodes.remove(&self.node);
        let idle = waiting.idle.take();
        if waiting.is_over() {
            accounts.remove(&self.account);
        }
        unlock(accounts, idle);
    }
}
