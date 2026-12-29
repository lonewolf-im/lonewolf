// SPDX-License-Identifier: Apache-2.0

//! What the owner did with the node, and what the client is due and holds.

use std::mem;

use super::events::{Access, LastItem, Setting};

/// The number of a change that the owner made. An item has the number of the change that published it.
pub(super) type Change = usize;

/// A message to the client about a change.
#[derive(Debug)]
pub(super) struct News {
    pub(super) change: Change,
    pub(super) kind: Kind,
}

#[derive(Debug)]
pub(super) enum Kind {
    Item {
        id: String,
        /// Whether it comes as the last item of the node, and not because it was published now.
        is_last: bool,
    },
    Retraction(Vec<String>),
    Purge,
    Deletion,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Due {
    /// The item that the change published, in its notification or as the last one.
    Item,
    /// The same item as the last one, or a newer one instead.
    LastItem(Interest),
    /// That items are gone.
    Removal,
}

/// Why a client hears of the node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Interest {
    Asking,
    Subscription,
}

#[derive(Debug)]
pub(super) struct Fault {
    pub(super) kind: FaultKind,
    /// The change that the client did not hear of, or that it heard of too late or without a right to.
    pub(super) change: Change,
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum FaultKind {
    /// What the client was due did not come.
    Missed(Due),
    /// The last thing that the client heard is older than an announced item which it got too and which is still there.
    EndsOlder,
    /// The message came again, or after one about a later change. Last items do not count.
    OutOfOrder,
    /// The client may not have the item, or may not hear that it is gone, by the last check before the message.
    NotAdmitted,
    /// The change is from before the approval of the contact. Last items do not count.
    BeforeApproval,
    /// The client neither asked for the node nor was subscribed to it, by the last look before the message.
    Unasked,
}

/// What a piece of work could see when it looked at storage.
#[derive(Clone, Copy, Debug)]
pub(super) struct View {
    /// The node, if the client could read it.
    node: Option<usize>,
    span: Option<Span>,
    is_subscribed: bool,
    approval: Option<usize>,
    membership: Option<usize>,
    /// Whether the client was known to ask when the work began to look, or when it looked again.
    is_known_to_ask: bool,
}

/// A time in which the client hears of the node without a break.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Span {
    number: usize,
    /// The last change before it.
    after: Change,
}

struct Settings {
    access: Access,
    notifies: bool,
    retracts: bool,
    max_items: usize,
    last_item: LastItem,
}

struct Node {
    /// Tells it from an earlier node with its name.
    number: usize,
    settings: Settings,
    /// The oldest one first.
    items: Vec<(String, Change)>,
}

/// What is known of a change after it.
struct Past {
    node: usize,
    /// Which contacts could read the node. For a deletion, until then.
    access: Access,
    /// Those of the contact at the change.
    approval: Option<usize>,
    membership: Option<usize>,
    /// Whether it announced an item that the client may have.
    announces_item: bool,
    /// The change that removed the item, if the client could hear of it.
    removed_by: Option<Change>,
    /// Whether the client was subscribed at the change.
    is_subscribed: bool,
}

struct Debt {
    change: Change,
    due: Due,
}

pub(super) struct World {
    is_contact: bool,
    node: Option<Node>,
    nodes: usize,
    /// By number, from 1.
    past: Vec<Past>,
    /// The owner shares presence with a contact only while it is approved. Each approval has its own number.
    approval: Option<usize>,
    /// Set while the contact is in the group. Each time has its own number.
    membership: Option<usize>,
    /// Whether the client asks and the server knows it.
    asks: bool,
    is_subscribed: bool,
    /// The last thing that the server learned about whether the client asks.
    is_known_to_ask: bool,
    is_online: bool,
    /// Counts the approvals, the memberships and the spans.
    beginnings: usize,
    /// Set while the client asks or is subscribed, and may hear of the node.
    span: Option<Span>,
    due: Vec<Debt>,
    /// Every item that the client got.
    got: Vec<Change>,
    /// The newest item that the client got since it came. Nothing counts while it is away.
    newest_since_it_came: Change,
    /// The items that the client holds, in the order in which they came.
    held: Vec<(String, Change)>,
    /// The change of the last message that is no last item, and whether it was about removed items.
    last_notified: (Change, bool),
    faults: Vec<Fault>,
}

impl World {
    pub(super) fn new(is_contact: bool) -> Self {
        Self {
            is_contact,
            node: None,
            nodes: 0,
            past: Vec::new(),
            approval: Some(0),
            membership: None,
            asks: false,
            is_subscribed: false,
            is_known_to_ask: false,
            is_online: false,
            beginnings: 0,
            span: None,
            due: Vec::new(),
            got: Vec::new(),
            newest_since_it_came: 0,
            held: Vec::new(),
            last_notified: (0, false),
            faults: Vec::new(),
        }
    }

    pub(super) fn into_faults(self) -> Vec<Fault> {
        self.faults
    }

    pub(super) fn has_node(&self) -> bool {
        self.node.is_some()
    }

    pub(super) fn is_subscribed(&self) -> bool {
        self.is_subscribed
    }

    pub(super) fn shares_presence(&self) -> bool {
        self.approval.is_some()
    }

    pub(super) fn is_in_group(&self) -> bool {
        self.membership.is_some()
    }

    pub(super) fn next_change(&self) -> Change {
        self.past.len() + 1
    }

    pub(super) fn item(&self, place: usize) -> Option<&str> {
        let items = &self.node.as_ref()?.items;
        let (id, _) = items.get(place.checked_rem(items.len())?)?;
        Some(id)
    }

    pub(super) fn may_read(&self) -> bool {
        self.view().node.is_some()
    }

    pub(super) fn hears(&self) -> bool {
        self.span.is_some()
    }

    pub(super) fn view(&self) -> View {
        let node = self.node.as_ref().filter(|_| self.may_hear());
        View {
            node: node.map(|node| node.number),
            span: self.span,
            is_subscribed: self.is_subscribed,
            approval: self.approval,
            membership: self.membership,
            is_known_to_ask: self.is_known_to_ask,
        }
    }

    /// The view of work that looked, after it began to do so with an earlier view.
    pub(super) fn view_since(&self, earlier: View) -> View {
        View {
            is_known_to_ask: earlier.is_known_to_ask,
            ..self.view()
        }
    }

    /// The work looks who asks after it read storage, too.
    pub(super) fn look_again(&self, view: &mut View) {
        view.is_known_to_ask |= self.is_known_to_ask;
    }

    /// Whether the client may hear of the node, or of the next one with its name.
    fn may_hear(&self) -> bool {
        let mut node = self.node.iter();
        let is_open = node.all(|node| node.settings.access.admits(self.membership));
        !self.is_contact || (self.approval.is_some() && is_open)
    }

    fn next_beginning(&mut self) -> usize {
        self.beginnings += 1;
        self.beginnings
    }

    fn settle(&mut self) {
        if !(self.asks || self.is_subscribed) || !self.may_hear() {
            self.span = None;
        } else if self.span.is_none() {
            self.span = Some(Span {
                number: self.next_beginning(),
                after: self.past.len(),
            });
        }
    }
}

impl World {
    pub(super) fn create(&mut self) {
        self.nodes += 1;
        self.node = Some(Node {
            number: self.nodes,
            settings: Settings::default(),
            items: Vec::new(),
        });
        self.commit();
    }

    /// A publish without a node creates one.
    pub(super) fn publish(&mut self, id: &str) {
        let change = self.next_change();
        if self.node.is_none() {
            self.create();
        } else {
            self.commit();
        }
        let Some(node) = &mut self.node else { return };
        node.items.retain(|(old, _)| old != id);
        node.items.push((id.to_owned(), change));
        if node.settings.notifies {
            self.past[change - 1].announces_item = self.may_hear();
            self.owe(change, Due::Item);
        }
        self.displace(change);
    }

    pub(super) fn retract(&mut self, id: &str, notifies: bool) {
        let change = self.commit();
        let Some(node) = &mut self.node else { return };
        let retracted = node.items.extract_if(.., |(item, _)| item == id).collect();
        let is_announced = notifies || node.settings.retracts;
        self.remove(change, retracted, is_announced);
    }

    pub(super) fn purge(&mut self) {
        let change = self.commit();
        let Some(node) = &mut self.node else { return };
        let purged = mem::take(&mut node.items);
        let is_announced = node.settings.notifies;
        self.remove(change, purged, is_announced);
    }

    pub(super) fn delete(&mut self) {
        let change = self.commit();
        let Some(node) = &mut self.node else { return };
        let deleted = mem::take(&mut node.items);
        self.remove(change, deleted, true);
        self.node = None;
        self.is_subscribed = false;
        // Nobody is due an item of a node that is gone, but everybody still hears what was removed before.
        self.due.retain(|debt| debt.due == Due::Removal);
        self.settle();
    }

    pub(super) fn configure(&mut self, setting: Setting) {
        let change = self.commit();
        let Some(node) = &mut self.node else { return };
        match setting {
            Setting::Access(access) => node.settings.access = access,
            Setting::Notifies(notifies) => node.settings.notifies = notifies,
            Setting::Retracts(retracts) => node.settings.retracts = retracts,
            Setting::MaxItems(max_items) => node.settings.max_items = max_items,
            Setting::LastItem(last_item) => node.settings.last_item = last_item,
        }
        let number = node.number;
        self.forgive_last_items(None);
        self.end_unreadable_subscription();
        if !self.may_hear() {
            // The client still hears of the end of an earlier node with this name.
            self.forgive_changes_of(|node| node == number);
        }
        self.displace(change);
    }

    pub(super) fn share_presence(&mut self, is_shared: bool) {
        self.approval = is_shared.then(|| self.next_beginning());
        self.forgive_last_items(None);
        self.stop_if_unheard();
    }

    pub(super) fn move_contact(&mut self, is_in_group: bool) {
        self.membership = is_in_group.then(|| self.next_beginning());
        let view = self.view();
        let mut due = mem::take(&mut self.due);
        due.retain(|debt| {
            let past = &self.past[debt.change - 1];
            let deletion = self.deletion_of(past.node);
            past.could_be_read(view) && deletion.is_none_or(|past| past.could_be_read(view))
        });
        self.due = due;
        self.forgive_last_items(None);
        self.stop_if_unheard();
    }

    fn commit(&mut self) -> Change {
        self.end_unreadable_subscription();
        self.past.push(Past {
            node: self.nodes,
            access: self
                .node
                .as_ref()
                .map_or(Access::Nobody, |node| node.settings.access),
            approval: self.approval,
            membership: self.membership,
            announces_item: false,
            removed_by: None,
            is_subscribed: self.is_subscribed,
        });
        self.past.len()
    }

    /// Every change of the node does this for a contact that may not read it anymore.
    fn end_unreadable_subscription(&mut self) {
        self.is_subscribed &= self.may_hear();
        self.settle();
    }

    fn displace(&mut self, change: Change) {
        let Some(node) = &mut self.node else { return };
        let count = node.items.len().saturating_sub(node.settings.max_items);
        let displaced: Vec<_> = node.items.drain(..count).collect();
        let is_announced = node.settings.retracts && !displaced.is_empty();
        self.remove(change, displaced, is_announced);
    }

    fn remove(&mut self, change: Change, items: Vec<(String, Change)>, is_announced: bool) {
        if is_announced && self.may_hear() {
            for (_, item) in items {
                self.past[item - 1].removed_by = Some(change);
            }
            self.owe(change, Due::Removal);
        }
    }
}

impl World {
    /// The client told that it does not ask for the node, or told again that it does. The server did not ask it yet.
    pub(super) fn announce(&mut self) {
        self.asks = false;
        self.forgive_last_items(Some(Interest::Asking));
        self.stop_if_unheard();
        // A subscription is to this node and not to earlier ones with its name.
        let number = self.nodes;
        self.forgive_changes_of(|node| node != number);
        let earlier = self.past.iter().rposition(|past| past.node != number);
        let after = earlier.map_or(0, |place| place + 1);
        if self.span.is_some_and(|span| span.after < after) {
            self.span = Some(Span {
                number: self.next_beginning(),
                after,
            });
        }
    }

    pub(super) fn leave(&mut self) {
        self.is_known_to_ask = false;
        self.announce();
        self.is_online = false;
        self.newest_since_it_came = 0;
    }

    pub(super) fn come(&mut self) {
        self.is_online = true;
        self.announce();
    }

    /// The server learned from the client whether it asks for the node now.
    pub(super) fn learn(&mut self, asks: bool) {
        let is_news = asks && !self.is_known_to_ask;
        self.is_known_to_ask = asks;
        self.asks = asks;
        if asks {
            self.take_interest();
        }
        if is_news {
            self.owe_last_item(Interest::Asking);
        }
    }

    pub(super) fn subscribe(&mut self) {
        self.is_subscribed = true;
        self.take_interest();
        self.owe_last_item(Interest::Subscription);
    }

    pub(super) fn unsubscribe(&mut self) {
        self.is_subscribed = false;
        self.forgive_last_items(Some(Interest::Subscription));
        self.stop_if_unheard();
    }

    fn take_interest(&mut self) {
        // A client that begins to hear of the node is due nothing from before.
        if !self.hears() {
            self.due.clear();
        }
        self.settle();
    }

    fn stop_if_unheard(&mut self) {
        self.settle();
        if !self.hears() {
            self.due.clear();
        }
    }
}

impl World {
    fn owe(&mut self, change: Change, due: Due) {
        if self.hears() {
            self.due.push(Debt { change, due });
        }
    }

    /// The node gives its newest item to a client that begins to ask or subscribes, if it does so at all and the client
    /// does not have the item.
    fn owe_last_item(&mut self, interest: Interest) {
        let Some(node) = self.node.as_ref().filter(|_| self.may_hear()) else {
            return;
        };
        let is_given = match node.settings.last_item {
            LastItem::Never => false,
            LastItem::OnSubscription => interest == Interest::Subscription,
            LastItem::OnSubscriptionAndPresence => true,
        };
        if let Some((_, item)) = node.items.last()
            && node.settings.notifies
            && is_given
            && *item > self.newest_since_it_came
        {
            self.owe(*item, Due::LastItem(interest));
        }
    }

    /// A last item that did not come yet is not due anymore after a change of what decides about it.
    fn forgive_last_items(&mut self, of: Option<Interest>) {
        self.due.retain(|debt| match debt.due {
            Due::LastItem(interest) => of.is_some_and(|of| of != interest),
            _ => true,
        });
    }

    fn forgive_changes_of(&mut self, is_forgiven: impl Fn(usize) -> bool) {
        self.due
            .retain(|debt| !is_forgiven(self.past[debt.change - 1].node));
    }

    /// The client gets a message from a piece of work that had this view last.
    pub(super) fn receive(&mut self, News { change, kind }: News, view: View) {
        let is_removal = !matches!(kind, Kind::Item { .. });
        let is_admitted = match kind {
            Kind::Item { is_last, .. } => self.admits_item(change, is_last, view),
            _ => self.admits_removal(change, view),
        };
        if self.is_contact && !is_admitted {
            self.blame(FaultKind::NotAdmitted, change);
        }
        let is_last = matches!(kind, Kind::Item { is_last: true, .. });
        if self.is_contact && !is_last && !self.was_approved(change, view) {
            self.blame(FaultKind::BeforeApproval, change);
        }
        if !(view.is_known_to_ask || self.was_subscribed(change, view)) {
            self.blame(FaultKind::Unasked, change);
        }
        if !is_last {
            if (change, is_removal) <= self.last_notified {
                self.blame(FaultKind::OutOfOrder, change);
            }
            self.last_notified = (change, is_removal);
        }
        match kind {
            Kind::Item { id, .. } => self.receive_item(change, id, view),
            Kind::Retraction(ids) => self.held.retain(|(id, _)| !ids.contains(id)),
            Kind::Purge | Kind::Deletion => self.held.clear(),
        }
        self.due.retain(|debt| match debt.due {
            Due::Item => is_removal || debt.change != change,
            Due::LastItem(_) => is_removal || debt.change > change,
            Due::Removal => !is_removal || debt.change != change,
        });
    }

    /// A contact gets an item if both the settings of the change and those of now let it read the node. Only the latter
    /// count for the last item.
    fn admits_item(&self, item: Change, is_last: bool, view: View) -> bool {
        let past = &self.past[item - 1];
        (is_last || past.could_be_read(view)) && view.node == Some(past.node)
    }

    /// A contact hears that items are gone if the settings of the change let it read the node, and also those of now, or
    /// those right before the deletion of this node.
    fn admits_removal(&self, change: Change, view: View) -> bool {
        let past = &self.past[change - 1];
        // The node can go after the view, and then those before its deletion count.
        let deletion = self.deletion_of(past.node);
        let is_open = deletion.is_some_and(|deletion| deletion.could_be_read(view))
            || view.node == Some(past.node);
        past.could_be_read(view) && is_open && view.approval.is_some()
    }

    /// Whether the client had a subscription to the node of the change, or had one until the node was deleted.
    fn was_subscribed(&self, change: Change, view: View) -> bool {
        let node = self.past[change - 1].node;
        let deletion = self.deletion_of(node).filter(|_| view.node != Some(node));
        deletion.map_or(view.is_subscribed, |deletion| deletion.is_subscribed)
    }

    /// A contact gets nothing from before its approval, also when it was approved before that too.
    fn was_approved(&self, change: Change, view: View) -> bool {
        view.approval.is_some() && self.past[change - 1].approval == view.approval
    }

    fn is_gone(&self, node: usize) -> bool {
        self.node.as_ref().is_none_or(|it| it.number != node)
    }

    fn deletion_of(&self, node: usize) -> Option<&Past> {
        let mut changes = self.past.iter().rev();
        changes.find(|past| past.node == node && self.is_gone(node))
    }

    fn receive_item(&mut self, item: Change, id: String, view: View) {
        self.got.push(item);
        let past = &self.past[item - 1];
        let is_due = |removal| {
            let mut due = self.due.iter();
            due.any(|debt| debt.due == Due::Removal && debt.change == removal)
        };
        if let Some(removal) = past.removed_by
            // What was read before the client began to hear of the node belongs to what it heard before.
            && self.hears()
            && self.span == view.span
            && (self.asks || past.node == self.nodes)
            && !is_due(removal)
            && (!self.is_contact || self.admits_removal(removal, self.view()))
        {
            self.due.push(Debt {
                change: removal,
                due: Due::Removal,
            });
        }
        if self.is_online {
            self.newest_since_it_came = self.newest_since_it_came.max(item);
        }
        self.held.retain(|(other, _)| *other != id);
        self.held.push((id, item));
    }
}

impl World {
    fn blame(&mut self, kind: FaultKind, change: Change) {
        self.faults.push(Fault { kind, change });
    }

    /// Whether the client may still hear of an item that was announced to it.
    fn is_announced(&self, item: Change) -> bool {
        let past = &self.past[item - 1];
        past.announces_item && (!self.is_contact || past.could_be_read(self.view()))
    }

    /// Nothing waits anymore, so what the client is due must have come.
    pub(super) fn rest(&mut self) {
        let items = self.node.as_ref().map_or(&[][..], |node| &node.items);
        let is_there = |change: Change| items.iter().any(|(_, item)| *item == change);
        self.due
            .retain(|debt| !matches!(debt.due, Due::LastItem(_)) || is_there(debt.change));
        let got = self.got.iter().copied();
        let newest = got
            .filter(|item| is_there(*item) && self.is_announced(*item))
            .max();
        for debt in mem::take(&mut self.due) {
            self.blame(FaultKind::Missed(debt.due), debt.change);
        }
        let last = self.held.last().map(|(_, item)| *item);
        if let Some(newest) = newest
            && self.hears()
            && last < Some(newest)
        {
            self.blame(FaultKind::EndsOlder, last.unwrap_or(newest));
            self.got.clear();
        }
    }
}

impl Access {
    fn admits(self, membership: Option<usize>) -> bool {
        match self {
            Self::Nobody => false,
            Self::Everyone => true,
            Self::OneGroup => membership.is_some(),
        }
    }
}

impl Past {
    /// Whether the contact could read the node. The group counts only while the contact has not left it since.
    fn could_be_read(&self, view: View) -> bool {
        let is_still_member = self.membership == view.membership;
        self.access
            .admits(self.membership.filter(|_| is_still_member))
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            access: Access::Everyone,
            notifies: true,
            retracts: false,
            max_items: 1,
            last_item: LastItem::OnSubscriptionAndPresence,
        }
    }
}
