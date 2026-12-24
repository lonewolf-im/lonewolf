// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::RosterJid;
use parking_lot::Mutex;

use crate::pep::interest::Directory;

/// Half of what storage reads at once, so that catching up leaves room for everything else.
const MAX_WALKERS: usize = 16;

/// More than the directory tracks under one account.
const MAX_WAITING_RESOURCES: usize = 2_048;

/// How many subscribed resources of one contact on another server wait under one account, the last ones. The contact
/// makes up its resources, so without this limit it could take the places of everyone else.
const MAX_WAITING_SUBSCRIPTIONS: usize = 16;

/// The resources that still have to get the last items of the nodes they want.
///
/// Accounts take turns, and one walker at a time serves the resources of an account.
#[derive(Default)]
pub(super) struct CatchUps {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// Keeps an account while it is served, also when nothing else waits.
    waiting: HashMap<AccountKey, VecDeque<CatchUp>>,
    /// The accounts that nobody serves.
    turns: VecDeque<AccountKey>,
    walkers: usize,
}

pub(super) struct CatchUp {
    /// The bare JID of a resource on another server. `None` for a session of the account itself.
    pub(super) contact: Option<RosterJid>,
    pub(super) resource: Box<str>,
    /// The owner of the nodes when the resource subscribed to them. Otherwise it wants them from everyone.
    pub(super) subscribed_to: Option<AccountKey>,
    pub(super) nodes: Vec<Box<str>>,
    /// The last contact of the account that an earlier turn got to.
    pub(super) after: Option<RosterJid>,
}

pub(super) struct Walker {
    catch_ups: Arc<CatchUps>,
    serving: Option<AccountKey>,
    over: bool,
}

impl CatchUps {
    /// Returns a walker when the account needs one more and there is room for it.
    pub(super) fn add(
        self: &Arc<Self>,
        account: &AccountKey,
        new: CatchUp,
        directory: &Directory,
    ) -> Option<Walker> {
        let mut state = self.state.lock();
        let joined = state.add(account, new, directory);
        // Without any walker, an earlier one found no room to run.
        let needed = joined || state.walkers == 0;
        if !needed || state.turns.is_empty() || state.walkers >= MAX_WALKERS {
            return None;
        }
        state.walkers += 1;
        Some(Walker {
            catch_ups: Arc::clone(self),
            serving: None,
            over: false,
        })
    }
}

impl State {
    /// Returns whether the account got in line for a walker.
    fn add(&mut self, account: &AccountKey, new: CatchUp, directory: &Directory) -> bool {
        let Some(waiting) = self.waiting.get_mut(account) else {
            self.waiting.insert(account.clone(), VecDeque::from([new]));
            self.turns.push_back(account.clone());
            return true;
        };
        if let Some(earlier) = waiting.iter_mut().find(|earlier| {
            earlier.after.is_none()
                && earlier.resource == new.resource
                && earlier.subscribed_to == new.subscribed_to
        }) {
            earlier.nodes.extend(new.nodes);
            earlier.nodes.sort_unstable();
            earlier.nodes.dedup();
            if earlier.subscribed_to.is_none() {
                directory.retain_wanted(account.as_str(), &earlier.resource, &mut earlier.nodes);
            }
            return false;
        }
        if new.subscribed_to.is_some() && new.contact.is_some() {
            let is_same = |earlier: &CatchUp| {
                earlier.subscribed_to.is_some() && earlier.contact == new.contact
            };
            if waiting.iter().filter(|earlier| is_same(earlier)).count()
                >= MAX_WAITING_SUBSCRIPTIONS
                && let Some(oldest) = waiting.iter().position(is_same)
            {
                waiting.remove(oldest);
            }
        }
        if waiting.len() >= MAX_WAITING_RESOURCES {
            waiting.retain(|waiting| {
                waiting.subscribed_to.is_some()
                    || directory.is_available(account.as_str(), &waiting.resource)
            });
        }
        if waiting.len() < MAX_WAITING_RESOURCES {
            waiting.push_back(new);
        }
        false
    }

    fn release(&mut self, account: AccountKey) {
        if self.waiting.get(&account).is_some_and(VecDeque::is_empty) {
            self.waiting.remove(&account);
        } else {
            self.turns.push_back(account);
        }
    }
}

impl Walker {
    /// Leaves the rest of a resource to the next turn of its account.
    pub(super) fn pause(&mut self, rest: CatchUp) {
        let mut state = self.catch_ups.state.lock();
        if let Some(account) = &self.serving
            && let Some(waiting) = state.waiting.get_mut(account)
        {
            // In front, so that an account has one paused resource at most.
            waiting.push_front(rest);
        }
    }

    /// Ends the turn of the account served last and starts the next one.
    pub(super) fn next(&mut self) -> Option<(AccountKey, CatchUp)> {
        let mut state = self.catch_ups.state.lock();
        if let Some(served) = self.serving.take() {
            state.release(served);
        }
        while let Some(account) = state.turns.pop_front() {
            let Some(next) = state
                .waiting
                .get_mut(&account)
                .and_then(VecDeque::pop_front)
            else {
                state.waiting.remove(&account);
                continue;
            };
            self.serving = Some(account.clone());
            return Some((account, next));
        }
        state.walkers -= 1;
        self.over = true;
        None
    }
}

impl Drop for Walker {
    fn drop(&mut self) {
        if self.over {
            return;
        }
        let mut state = self.catch_ups.state.lock();
        if let Some(served) = self.serving.take() {
            state.release(served);
        }
        state.walkers -= 1;
    }
}
