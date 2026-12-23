// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

/// Resources that wait for the same answer. Their accounts take turns, however many resources each one has.
///
/// Places come from a number that only grows, so nobody can enter ahead of those who already wait.
#[derive(Default)]
pub(super) struct Line {
    turns: BTreeMap<u64, Arc<str>>,
    accounts: HashMap<Arc<str>, Waiting>,
}

struct Waiting {
    turn: u64,
    /// By place.
    resources: BTreeMap<u64, u64>,
}

impl Line {
    pub(super) fn join(&mut self, account: &Arc<str>, place: u64, id: u64) {
        self.accounts
            .entry(Arc::clone(account))
            .or_insert_with(|| {
                self.turns.insert(place, Arc::clone(account));
                Waiting {
                    turn: place,
                    resources: BTreeMap::new(),
                }
            })
            .resources
            .insert(place, id);
    }

    pub(super) fn leave(&mut self, account: &str, place: u64) {
        let Some(waiting) = self.accounts.get_mut(account) else {
            return;
        };
        waiting.resources.remove(&place);
        if waiting.resources.is_empty() {
            self.turns.remove(&waiting.turn);
            self.accounts.remove(account);
        }
    }

    /// Puts the account behind the others.
    pub(super) fn pass(&mut self, account: &str, turn: u64) {
        if let Some(waiting) = self.accounts.get_mut(account)
            && let Some(account) = self.turns.remove(&waiting.turn)
        {
            waiting.turn = turn;
            self.turns.insert(turn, account);
        }
    }

    pub(super) fn first(&self) -> Option<u64> {
        let (_, account) = self.turns.first_key_value()?;
        let (_, id) = self.accounts.get(account)?.resources.first_key_value()?;
        Some(*id)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.accounts.is_empty()
    }

    pub(super) fn into_ids(self) -> impl Iterator<Item = u64> {
        self.accounts
            .into_values()
            .flat_map(|waiting| waiting.resources.into_values())
    }
}
