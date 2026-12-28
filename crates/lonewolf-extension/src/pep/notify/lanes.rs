// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use parking_lot::Mutex;

use super::Job;

/// The waiting changes from which on an account gets no new ones.
const MAX_WAITING_CHANGES: usize = 32;

/// The notifications of each account that are not sent yet, in the order of the changes.
#[derive(Default)]
pub(super) struct Lanes {
    /// Holds an account for as long as someone works off its jobs.
    waiting: Mutex<HashMap<AccountKey, VecDeque<Job>>>,
}

/// The right to work off the jobs of one account. Dropping it early drops the jobs.
pub(super) struct Lane {
    lanes: Arc<Lanes>,
    pub(super) account: AccountKey,
    over: bool,
}

impl Lanes {
    /// Whether something of the account waits or is being sent.
    pub(super) fn is_busy(&self, account: &AccountKey) -> bool {
        self.waiting.lock().contains_key(account)
    }

    pub(super) fn is_full(&self, account: &AccountKey) -> bool {
        self.waiting.lock().get(account).is_some_and(|jobs| {
            let changes: usize = jobs.iter().map(Job::weight).sum();
            changes >= MAX_WAITING_CHANGES
        })
    }

    /// Returns the lane when nobody works off the jobs of the account yet.
    pub(super) fn push(self: &Arc<Self>, account: &AccountKey, job: Job) -> Option<Lane> {
        let mut waiting = self.waiting.lock();
        if let Some(jobs) = waiting.get_mut(account) {
            if matches!(job, Job::List { .. }) {
                // One list is enough, because it shows the state at the time when it is sent.
                jobs.retain(|job| !matches!(job, Job::List { .. }));
            }
            jobs.push_back(job);
            return None;
        }
        waiting.insert(account.clone(), VecDeque::from([job]));
        Some(Lane {
            lanes: Arc::clone(self),
            account: account.clone(),
            over: false,
        })
    }

    pub(super) fn clear(&self, account: &AccountKey) {
        if let Some(jobs) = self.waiting.lock().get_mut(account) {
            jobs.clear();
        }
    }
}

impl Lane {
    pub(super) fn next(&mut self) -> Option<Job> {
        let mut waiting = self.lanes.waiting.lock();
        let job = waiting.get_mut(&self.account)?.pop_front();
        if job.is_none() {
            waiting.remove(&self.account);
            self.over = true;
        }
        job
    }
}

impl Drop for Lane {
    fn drop(&mut self) {
        if !self.over {
            self.lanes.waiting.lock().remove(&self.account);
        }
    }
}
