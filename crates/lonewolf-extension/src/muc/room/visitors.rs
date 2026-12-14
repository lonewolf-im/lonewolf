// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex as PlMutex;

use super::{bare_jid, domain_of};
use crate::muc::metrics::MucMetrics;

pub(in crate::muc) const MAX_VISITS_PER_ACCOUNT: usize = 1_024;
pub(in crate::muc) const VISITS_PER_DOMAIN_DIVISOR: usize = 16;

/// Room visits held on one conference domain, per bare JID and per remote domain.
pub(in crate::muc) struct Visitors {
    per_account: usize,
    per_domain: usize,
    counts: PlMutex<Counts>,
    metrics: Arc<MucMetrics>,
}

/// Separate maps keep a bare JID without a local part from colliding with a domain.
#[derive(Default)]
struct Counts {
    accounts: HashMap<Box<str>, usize>,
    domains: HashMap<Box<str>, usize>,
}

impl Visitors {
    pub(in crate::muc) fn new(
        per_account: usize,
        per_domain: usize,
        metrics: Arc<MucMetrics>,
    ) -> Self {
        Self {
            per_account,
            per_domain,
            counts: PlMutex::default(),
            metrics,
        }
    }

    /// Takes one visit from the account and, for a remote sender, from its domain, or from neither.
    pub(super) fn acquire(self: &Arc<Self>, real: &Arc<str>, remote: bool) -> Option<VisitorHold> {
        let account = bare_jid(real);
        let domain = domain_of(real);
        let mut counts = self.counts.lock();
        let held = counts.accounts.get(account).copied().unwrap_or(0);
        let domain_held = counts.domains.get(domain).copied().unwrap_or(0);
        if held >= self.per_account || (remote && domain_held >= self.per_domain) {
            return None;
        }
        increment(&mut counts.accounts, account);
        if remote {
            increment(&mut counts.domains, domain);
        }
        self.metrics.occupant_admitted();
        Some(VisitorHold {
            visitors: Arc::clone(self),
            real: Arc::clone(real),
            remote,
        })
    }

    #[cfg(test)]
    pub(super) fn held(&self, account: &str, domain: &str) -> (usize, usize) {
        let counts = self.counts.lock();
        (
            counts.accounts.get(account).copied().unwrap_or(0),
            counts.domains.get(domain).copied().unwrap_or(0),
        )
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        let counts = self.counts.lock();
        counts.accounts.is_empty() && counts.domains.is_empty()
    }
}

/// One visit counted against its account and, for a remote sender, its domain.
/// It shares the sender's full JID and derives both keys when it is released.
pub(super) struct VisitorHold {
    visitors: Arc<Visitors>,
    real: Arc<str>,
    remote: bool,
}

impl Drop for VisitorHold {
    fn drop(&mut self) {
        let mut counts = self.visitors.counts.lock();
        decrement(&mut counts.accounts, bare_jid(&self.real));
        if self.remote {
            decrement(&mut counts.domains, domain_of(&self.real));
        }
        self.visitors.metrics.occupant_gone();
    }
}

fn increment(counts: &mut HashMap<Box<str>, usize>, key: &str) {
    match counts.get_mut(key) {
        Some(held) => *held += 1,
        None => {
            counts.insert(key.into(), 1);
        }
    }
}

fn decrement(counts: &mut HashMap<Box<str>, usize>, key: &str) {
    if let Some(held) = counts.get_mut(key) {
        *held -= 1;
        if *held == 0 {
            counts.remove(key);
        }
    }
}
