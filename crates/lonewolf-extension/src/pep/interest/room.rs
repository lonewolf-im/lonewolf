// SPDX-License-Identifier: Apache-2.0

use std::collections::{BTreeMap, HashMap};

/// How many requests may be in flight.
#[derive(Clone, Copy)]
pub(super) struct Shares {
    pub(super) total: usize,
    pub(super) account: usize,
    pub(super) contact: usize,
    pub(super) domain: usize,
}

/// Keyed hashes of the addresses that the shares are for, so that waiting copies no address.
#[derive(Clone, Copy)]
pub(super) struct Marks {
    pub(super) account: u64,
    pub(super) contact: u64,
    pub(super) domain: u64,
}

/// The requests in flight, and the resources that wait for room to send one.
///
/// Accounts take turns, then the domains of an account, then the contacts of a domain. Turns come from a number that
/// only grows, so nobody can enter ahead of those who already wait.
pub(super) struct Room {
    shares: Shares,
    /// By request.
    taken: Vec<(u64, Marks)>,
    accounts: HashMap<u64, Waiting>,
    /// The accounts by turn. Those that wait for a single domain are kept apart by domain, so that a full domain is passed
    /// over in one step, however many accounts wait for it. Two full domains leave no room for any other request.
    orders: HashMap<Option<u64>, BTreeMap<u64, u64>>,
    /// The first turn of each order.
    heads: BTreeMap<u64, Option<u64>>,
}

struct Waiting {
    turn: u64,
    /// The next one in front.
    resources: Vec<Entry>,
}

struct Entry {
    turn: u64,
    contact: u64,
    domain: u64,
    id: u64,
}

impl Waiting {
    /// The domain of all its resources, if it is the same.
    fn only_domain(&self) -> Option<u64> {
        let domain = self.resources.first()?.domain;
        self.resources
            .iter()
            .all(|entry| entry.domain == domain)
            .then_some(domain)
    }
}

impl Room {
    pub(super) fn new(shares: Shares) -> Self {
        Self {
            shares,
            taken: Vec::new(),
            accounts: HashMap::new(),
            orders: HashMap::new(),
            heads: BTreeMap::new(),
        }
    }

    /// Whether one more request fits when `except` is over.
    pub(super) fn fits(&self, marks: Marks, except: Option<u64>) -> bool {
        let Shares {
            total,
            account,
            contact,
            domain,
        } = self.shares;
        self.count(except, |_| true) < total
            && self.count(except, |taken| taken.account == marks.account) < account
            && self.count(except, |taken| taken.contact == marks.contact) < contact
            && self.count(except, |taken| taken.domain == marks.domain) < domain
    }

    pub(super) fn take(&mut self, request: u64, marks: Marks) {
        self.taken.push((request, marks));
    }

    pub(super) fn free(&mut self, request: u64) {
        self.taken.retain(|(taken, _)| *taken != request);
    }

    /// The account goes behind the others that wait, and so do the domain and the contact within the account.
    pub(super) fn serve(&mut self, marks: Marks, turn: u64) {
        if !self.accounts.contains_key(&marks.account) {
            return;
        }
        self.change(marks.account, |waiting| {
            waiting.turn = turn;
            for entry in &mut waiting.resources {
                if entry.domain == marks.domain {
                    entry.turn = turn;
                }
            }
            waiting
                .resources
                .sort_by_key(|entry| (entry.turn, entry.contact == marks.contact));
        });
    }

    pub(super) fn wait(&mut self, marks: Marks, id: u64, turn: u64) {
        self.change(marks.account, |waiting| {
            waiting.turn = waiting.turn.min(turn);
            let place = waiting
                .resources
                .partition_point(|other| other.turn <= turn);
            waiting.resources.insert(
                place,
                Entry {
                    turn,
                    contact: marks.contact,
                    domain: marks.domain,
                    id,
                },
            );
        });
    }

    /// Returns the turn that the resource gives up.
    pub(super) fn leave(&mut self, account: u64, id: u64) -> Option<u64> {
        let waiting = self.accounts.get(&account)?;
        let place = waiting.resources.iter().position(|entry| entry.id == id)?;
        let turn = waiting.resources.get(place)?.turn;
        self.change(account, |waiting| {
            waiting.resources.remove(place);
        });
        Some(turn)
    }

    /// The next resource whose request fits when `except` is over.
    ///
    /// The accounts that it passes over one by one have several requests in flight each, so there are few of them.
    pub(super) fn next(&self, except: Option<u64>) -> Option<u64> {
        if self.heads.is_empty() || self.count(except, |_| true) >= self.shares.total {
            return None;
        }
        let accounts = self.full(except, |marks| marks.account, self.shares.account);
        let contacts = self.full(except, |marks| marks.contact, self.shares.contact);
        let domains = self.full(except, |marks| marks.domain, self.shares.domain);
        let mut next: Option<(u64, u64)> = None;
        for (head, domain) in &self.heads {
            if next.is_some_and(|(turn, _)| turn < *head) {
                break;
            }
            if domain.is_some_and(|domain| domains.contains(&domain)) {
                continue;
            }
            for (turn, account) in self.orders.get(domain).into_iter().flatten() {
                if next.is_some_and(|(earlier, _)| earlier < *turn) {
                    break;
                }
                if accounts.contains(account) {
                    continue;
                }
                let resources = self.accounts.get(account).map(|waiting| &waiting.resources);
                let found = resources.into_iter().flatten().find(|entry| {
                    !domains.contains(&entry.domain) && !contacts.contains(&entry.contact)
                });
                if let Some(entry) = found {
                    next = Some((*turn, entry.id));
                    break;
                }
            }
        }
        next.map(|(_, id)| id)
    }

    /// The marks that have used up their share.
    fn full(&self, except: Option<u64>, mark: impl Fn(&Marks) -> u64, share: usize) -> Vec<u64> {
        let mut full = Vec::new();
        for (_, taken) in &self.taken {
            let mark_of_taken = mark(taken);
            if !full.contains(&mark_of_taken)
                && self.count(except, |other| mark(other) == mark_of_taken) >= share
            {
                full.push(mark_of_taken);
            }
        }
        full
    }

    fn count(&self, except: Option<u64>, counts: impl Fn(&Marks) -> bool) -> usize {
        self.taken
            .iter()
            .filter(|(request, marks)| Some(*request) != except && counts(marks))
            .count()
    }

    fn change(&mut self, account: u64, change: impl FnOnce(&mut Waiting)) {
        let mut waiting = match self.accounts.remove(&account) {
            Some(waiting) => {
                self.reorder(waiting.only_domain(), |order| {
                    order.remove(&waiting.turn);
                });
                waiting
            }
            None => Waiting {
                turn: u64::MAX,
                resources: Vec::new(),
            },
        };
        change(&mut waiting);
        if waiting.resources.is_empty() {
            return;
        }
        self.reorder(waiting.only_domain(), |order| {
            order.insert(waiting.turn, account);
        });
        self.accounts.insert(account, waiting);
    }

    fn reorder(&mut self, domain: Option<u64>, change: impl FnOnce(&mut BTreeMap<u64, u64>)) {
        let order = self.orders.entry(domain).or_default();
        let earlier = order.first_key_value().map(|(turn, _)| *turn);
        change(order);
        let head = order.first_key_value().map(|(turn, _)| *turn);
        if head.is_none() {
            self.orders.remove(&domain);
        }
        if head != earlier {
            if let Some(earlier) = earlier {
                self.heads.remove(&earlier);
            }
            if let Some(head) = head {
                self.heads.insert(head, domain);
            }
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.taken.is_empty()
            && self.accounts.is_empty()
            && self.orders.is_empty()
            && self.heads.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marks(account: u64, domain: u64) -> Marks {
        Marks {
            account,
            contact: account,
            domain,
        }
    }

    #[test]
    fn the_first_turn_goes_first_whatever_domain_each_account_waits_for() {
        let [full, also_full, one, other] = [1, 2, 3, 4];
        for (turns, first) in [([3, 4], one), ([4, 3], other)] {
            let mut room = Room::new(Shares {
                total: 9,
                account: 1,
                contact: 1,
                domain: 9,
            });
            room.take(0, marks(full, 0));
            room.take(1, marks(also_full, 0));
            room.wait(marks(full, 10), full, 1);
            room.wait(marks(also_full, 20), also_full, 2);
            room.wait(marks(one, 10), one, turns[0]);
            room.wait(marks(other, 20), other, turns[1]);
            assert_eq!(room.next(None), Some(first));
        }
    }
}
