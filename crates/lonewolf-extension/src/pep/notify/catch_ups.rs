// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use lonewolf_storage::account::AccountKey;
use lonewolf_storage::roster::RosterJid;
use parking_lot::Mutex;

use super::Occasion;
use crate::caps::{MAX_WANTED_NODE_BYTES, MAX_WANTED_NODES};
use crate::pep::interest::Directory;

/// Half of what storage reads at once, so that catching up leaves room for everything else.
const MAX_WALKERS: usize = 16;

/// Leaves a quarter for the resources of the account itself. Contacts on other servers have up to a half for those that
/// are tracked, and a quarter for those that subscribed.
const MAX_WAITING_RESOURCES: usize = 2_048;

/// How many subscribed resources of contacts on other servers wait under one account, the last ones. Contacts make up
/// their resources, so without this limit they could take the places of the account itself.
const MAX_WAITING_SUBSCRIPTIONS: usize = 512;

/// The same limit for one contact, so that it leaves places to the others.
const MAX_CONTACT_SUBSCRIPTIONS: usize = 16;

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
    /// Set when the resource gets the nodes of one owner only, and why. Otherwise it wants them from everyone.
    pub(super) from_owner: Option<(AccountKey, Occasion)>,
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

impl CatchUp {
    fn is_remote_subscription(&self) -> bool {
        self.from_owner.is_some() && self.contact.is_some()
    }
}

/// Removes the oldest of `kind` when there are `max` of them.
fn make_room(waiting: &mut VecDeque<CatchUp>, max: usize, kind: impl Fn(&CatchUp) -> bool) {
    let mut places = (0..waiting.len()).filter(|place| kind(&waiting[*place]));
    let oldest = places.next();
    if let Some(oldest) = oldest
        && places.count() + 1 >= max
    {
        waiting.remove(oldest);
    }
}

/// Drops the first nodes until the others fit the limits of what one client can want.
fn keep_last(nodes: &mut Vec<Box<str>>) {
    let mut bytes = 0;
    let kept = nodes
        .iter()
        .rev()
        .take(MAX_WANTED_NODES)
        .take_while(|node| {
            bytes += node.len();
            bytes <= MAX_WANTED_NODE_BYTES
        })
        .count();
    nodes.drain(..nodes.len() - kept);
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
                && earlier.from_owner == new.from_owner
        }) {
            earlier.nodes.retain(|node| !new.nodes.contains(node));
            earlier.nodes.extend(new.nodes);
            if earlier.from_owner.is_none() {
                directory.retain_wanted(account.as_str(), &earlier.resource, &mut earlier.nodes);
            } else {
                keep_last(&mut earlier.nodes);
            }
            return false;
        }
        if new.is_remote_subscription() {
            make_room(waiting, MAX_CONTACT_SUBSCRIPTIONS, |earlier| {
                earlier.is_remote_subscription() && earlier.contact == new.contact
            });
            make_room(
                waiting,
                MAX_WAITING_SUBSCRIPTIONS,
                CatchUp::is_remote_subscription,
            );
        }
        if waiting.len() >= MAX_WAITING_RESOURCES {
            waiting.retain(|waiting| {
                waiting.from_owner.is_some()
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
