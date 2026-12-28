// SPDX-License-Identifier: Apache-2.0

//! Tells the faults that the service is known to have from others, by its rules for changes that wait.

use super::{Change, Debt, Due, Origin, View, World};

/// What the model checked about a fault, so that a known one can be told from others of its kind.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in super::super) enum Circumstance {
    /// While the change waited, the client got a last item that was read after the change. The client came after the
    /// change, was subscribed at that time, or had been promised an item as the last one.
    Overtaken,
    /// The client heard of the node when the change was made, but not in a way in which the service still sends it.
    HeardOtherwise,
    /// The change removed an item before the client began to hear of the node, but the service still sent the item.
    RemovedBefore,
    /// The newest item came as the last one, and after it the service still sent this older change. The client asked when
    /// it looked who gets one of them, or got both for the same subscription.
    AfterLastItem,
    /// The change also announced an item, and that notification did not come either. The node was deleted, and the client
    /// heard of that.
    WithItemOfDeletedNode,
}

/// What the service knew of the client when the effects of a change ran, which is some time after the change.
#[derive(Clone, Copy, Default)]
pub(super) struct Effects {
    is_known_to_ask: bool,
    is_being_asked: bool,
    has_promise: bool,
    visit: usize,
}

impl World {
    pub(in super::super) fn run_effects(&mut self, change: Change) {
        let past = &mut self.past[change - 1];
        let is_subscribed = past.interests.subscription.is_some();
        self.has_promise |= past.announces_item && is_subscribed && self.is_being_asked;
        past.effects = Effects {
            is_known_to_ask: self.is_known_to_ask,
            is_being_asked: self.is_being_asked,
            has_promise: self.has_promise,
            visit: self.visits,
        };
    }

    /// Whether the client was known to ask when the effects of the change ran. If so, the service sends it the change,
    /// also if it stopped asking since then.
    pub(super) fn was_asking(&self, change: Change) -> bool {
        self.past[change - 1].effects.is_known_to_ask
    }

    /// Whether this subscription is the one that the client had at the change. Without one, any that ended with the node
    /// counts.
    pub(super) fn is_still_subscribed(&self, change: Change, subscription: Option<usize>) -> bool {
        let past = &self.past[change - 1];
        let is_same = match subscription {
            Some(_) => subscription == past.interests.subscription,
            None => {
                let deletion = self.deletion_of(past.node);
                deletion.is_some_and(|deletion| deletion.interests.subscription.is_some())
            }
        };
        past.interests.subscription.is_some() && is_same
    }

    /// Whether the service sends the change to the client, which has this subscription.
    fn is_sent_to(&self, change: Change, subscription: Option<usize>) -> bool {
        self.was_asking(change) || self.is_still_subscribed(change, subscription)
    }

    /// The same for a change that waited. A client that came later does not get it after a last item.
    pub(super) fn is_still_sent(&self, change: Change, view: View) -> bool {
        let is_left_out = self.came_after(change) && self.has_last_item;
        self.is_sent_to(change, view.subscription) && !is_left_out
    }

    /// Whether the client came after the effects of the change ran.
    fn came_after(&self, change: Change) -> bool {
        self.past[change - 1].effects.visit < self.visits
    }

    /// Whether the change published the newest item while the service asked the subscribed client whether it asks for the
    /// node. If it does, it gets the item as the last one.
    fn is_promised(&self, change: Change) -> bool {
        let past = &self.past[change - 1];
        let newest = self.node.as_ref().and_then(|node| node.items.last());
        past.effects.is_being_asked
            && past.interests.subscription.is_some()
            && self.asks()
            && newest.is_some_and(|(_, item)| *item == change)
    }

    pub(super) fn circumstances(&self, debt: &Debt) -> Vec<Circumstance> {
        let change = debt.change;
        let past = &self.past[change - 1];
        if matches!(debt.due, Due::LastItem(_)) {
            return Vec::new();
        }
        if let Origin::LateItem { is_known } = debt.origin {
            let circumstance = is_known.then_some(Circumstance::RemovedBefore);
            return circumstance.into_iter().collect();
        }
        let was_subscribed = past.interests.subscription.is_some();
        let was_promised = debt.due == Due::Item && past.effects.has_promise;
        let is_sent = self.is_sent_to(change, self.interests.subscription)
            || (debt.due == Due::Item && self.is_promised(change));
        let mut heard = self.heard.iter();
        let item_came = heard.any(|it| it.change == change && it.is_item && !it.is_last);
        let is_of_deleted_node =
            self.is_gone(past.node) && self.known_deletions.contains(&past.node);
        let is_with_item = debt.due == Due::Removal && past.announces_item && !item_came;
        [
            (
                Circumstance::Overtaken,
                debt.is_overtaken && (self.came_after(change) || was_subscribed || was_promised),
            ),
            (Circumstance::HeardOtherwise, self.hears() && !is_sent),
            (
                Circumstance::WithItemOfDeletedNode,
                is_with_item && is_of_deleted_node,
            ),
        ]
        .into_iter()
        .filter_map(|(circumstance, is_met)| is_met.then_some(circumstance))
        .collect()
    }
}
