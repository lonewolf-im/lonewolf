// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::Instant;

use parking_lot::Mutex as PlMutex;

use super::invitations::InvitationBudget;
use super::registry::creator_key_of;
use crate::muc::admin::MAX_BARE_JID_BYTES;

/// The most senders of one kind that the table holds at once.
pub(super) const MAX_INVITATION_SENDERS: usize = 2_048;
/// The address bytes of the senders of one kind together.
pub(super) const MAX_INVITATION_SENDER_BYTES: usize = MAX_INVITATION_SENDERS * 128;

const _: () = assert!(MAX_BARE_JID_BYTES <= MAX_INVITATION_SENDER_BYTES);

/// The invitation budgets that all rooms of one conference domain share: one for each local account, and one for each
/// remote domain, so that throwaway accounts there do not multiply it. Each kind has its own bounds, so that remote
/// domains cannot crowd out local accounts.
#[derive(Debug, Default)]
pub(in crate::muc) struct InvitationSenders {
    accounts: PlMutex<Senders>,
    domains: PlMutex<Senders>,
}

impl InvitationSenders {
    /// Takes as many invitations as the budget of `real` holds at `now`, at most `most`, or none when that is fewer
    /// than `least`. Returns how many it took.
    pub(super) fn take(
        &self,
        real: &str,
        remote: bool,
        least: usize,
        most: usize,
        now: Instant,
    ) -> usize {
        if most == 0 {
            return 0;
        }
        let senders = if remote {
            &self.domains
        } else {
            &self.accounts
        };
        senders
            .lock()
            .take(creator_key_of(real, remote), least, most, now)
    }

    /// Forgets the budget of `account`, the bare JID of a deleted local account.
    pub(super) fn forget(&self, account: &str) {
        self.accounts.lock().forget(account);
    }

    /// The local accounts and the remote domains that have a budget here, sorted.
    #[cfg(test)]
    pub(super) fn held(&self) -> (Vec<Box<str>>, Vec<Box<str>>) {
        (self.accounts.lock().held(), self.domains.lock().held())
    }
}

/// The budgets of the senders of one kind. A budget that is full again stays until a new sender arrives.
#[derive(Debug, Default)]
struct Senders {
    budgets: HashMap<Box<str>, InvitationBudget>,
    /// The address bytes of `budgets`.
    bytes: usize,
}

impl Senders {
    /// A full table gives a new sender nothing and drops nobody, because a dropped sender would start again with a
    /// full budget.
    fn take(&mut self, sender: &str, least: usize, most: usize, now: Instant) -> usize {
        if let Some(budget) = self.budgets.get_mut(sender) {
            return budget.take(least, most, now);
        }
        self.drop_full(now);
        if self.budgets.len() == MAX_INVITATION_SENDERS
            || self.bytes + sender.len() > MAX_INVITATION_SENDER_BYTES
        {
            return 0;
        }
        self.bytes += sender.len();
        self.budgets
            .entry(sender.into())
            .or_default()
            .take(least, most, now)
    }

    /// Drops the senders whose budget is full again at `now`.
    fn drop_full(&mut self, now: Instant) {
        let bytes = &mut self.bytes;
        self.budgets.retain(|sender, budget| {
            let kept = !budget.is_full(now);
            if !kept {
                *bytes -= sender.len();
            }
            kept
        });
    }

    fn forget(&mut self, sender: &str) {
        if self.budgets.remove(sender).is_some() {
            self.bytes -= sender.len();
        }
    }

    #[cfg(test)]
    fn held(&self) -> Vec<Box<str>> {
        let mut senders: Vec<_> = self.budgets.keys().cloned().collect();
        senders.sort();
        senders
    }
}
