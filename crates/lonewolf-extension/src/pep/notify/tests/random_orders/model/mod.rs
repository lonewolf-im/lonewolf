// SPDX-License-Identifier: Apache-2.0

//! What the owner did with the node, and what the client is due and holds. Only `known` knows how the service works.

use std::mem;

use super::events::{LastItem, Setting};
use known::Effects;

mod known;

pub(super) use known::Circumstance;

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
    pub(super) circumstances: Vec<Circumstance>,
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
    /// The client neither asked for the node nor still had the subscription that it had at the change.
    Unasked,
}

/// What a piece of work could see when it looked at storage.
#[derive(Clone, Copy, Debug)]
pub(super) struct View {
    /// The node, if the client could read it.
    node: Option<usize>,
    span: Option<Span>,
    subscription: Option<usize>,
    shares_presence: bool,
    /// The last change that it could see.
    change: Change,
    /// The visit of the client in which the work began to look, and whether it was known to ask then.
    visit: usize,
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
    is_open: bool,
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
    /// Whether contacts could read the node. For a deletion, until then.
    is_open: bool,
    /// Whether the contact was approved. The owner shares presence with it only then.
    is_approved: bool,
    /// Whether it announced an item that the client may have.
    announces_item: bool,
    /// The change that removed the item, if the client could hear of it.
    removed_by: Option<Change>,
    /// Those of the client at the change.
    interests: Interests,
    effects: Effects,
}

/// Each time that the client begins to ask or subscribes has its own number.
#[derive(Clone, Copy, Default)]
struct Interests {
    asking: Option<usize>,
    subscription: Option<usize>,
}

/// A message that the client got.
struct Heard {
    change: Change,
    is_item: bool,
    is_last: bool,
    /// Whether the client was known to ask when the service looked who does.
    was_asking: bool,
    /// The one that the client had when the service looked last.
    subscription: Option<usize>,
    /// Whether the rules of the service explain it even if it came after a newer item.
    is_known: bool,
}

struct Debt {
    change: Change,
    due: Due,
    origin: Origin,
    is_overtaken: bool,
}

#[derive(Clone, Copy)]
enum Origin {
    /// The client heard of the node at the change.
    Change,
    /// It did not, but got an item that the change removed. `is_known` if the rules of the service explain it.
    LateItem { is_known: bool },
}

pub(super) struct World {
    is_contact: bool,
    node: Option<Node>,
    nodes: usize,
    /// By number, from 1.
    past: Vec<Past>,
    shares_presence: bool,
    /// The client only counts as asking when the server knows it.
    interests: Interests,
    /// The last thing that the server learned about whether the client asks.
    is_known_to_ask: bool,
    /// Whether the client announced something that the server did not learn yet.
    is_being_asked: bool,
    /// Whether an item was published while the client was subscribed and being asked. The last item that it gets for
    /// asking stands for it and for those that followed it.
    has_promise: bool,
    is_online: bool,
    visits: usize,
    /// Counts the interests and the spans.
    beginnings: usize,
    /// Set while the client asks or is subscribed, and may hear of the node.
    span: Option<Span>,
    due: Vec<Debt>,
    heard: Vec<Heard>,
    /// The newest item that the client got since it came. Nothing counts while it is away.
    newest_since_it_came: Change,
    /// Whether the client got a last item that the service began to read since the client came.
    has_last_item: bool,
    /// The items that the client holds, in the order in which they came.
    held: Vec<(String, Change)>,
    /// The change of the last message that is no last item, and whether it was about removed items.
    last_notified: (Change, bool),
    /// The nodes of whose deletion the client heard.
    known_deletions: Vec<usize>,
    faults: Vec<Fault>,
}

impl World {
    pub(super) fn new(is_contact: bool) -> Self {
        Self {
            is_contact,
            node: None,
            nodes: 0,
            past: Vec::new(),
            shares_presence: true,
            interests: Interests::default(),
            is_known_to_ask: false,
            is_being_asked: false,
            has_promise: false,
            is_online: false,
            visits: 0,
            beginnings: 0,
            span: None,
            due: Vec::new(),
            heard: Vec::new(),
            newest_since_it_came: 0,
            has_last_item: false,
            held: Vec::new(),
            last_notified: (0, false),
            known_deletions: Vec::new(),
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
        self.interests.subscription.is_some()
    }

    pub(super) fn shares_presence(&self) -> bool {
        self.shares_presence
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
            subscription: self.interests.subscription,
            shares_presence: self.shares_presence,
            change: self.past.len(),
            visit: self.visits,
            is_known_to_ask: self.is_known_to_ask,
        }
    }

    /// The view of work that looked, after it began to do so with an earlier view.
    pub(super) fn view_since(&self, earlier: View) -> View {
        View {
            visit: earlier.visit,
            is_known_to_ask: earlier.is_known_to_ask,
            ..self.view()
        }
    }

    /// Whether the client may hear of the node, or of the next one with its name.
    fn may_hear(&self) -> bool {
        let is_open = self.node.as_ref().is_none_or(|node| node.settings.is_open);
        !self.is_contact || (self.shares_presence && is_open)
    }

    fn asks(&self) -> bool {
        self.interests.asking.is_some()
    }

    fn next_beginning(&mut self) -> usize {
        self.beginnings += 1;
        self.beginnings
    }

    fn settle(&mut self) {
        if !(self.asks() || self.is_subscribed()) || !self.may_hear() {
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
        self.interests.subscription = None;
        // Nobody is due an item of a node that is gone, but everybody still hears what was removed before.
        self.due.retain(|debt| debt.due == Due::Removal);
        self.settle();
    }

    pub(super) fn configure(&mut self, setting: Setting) {
        let change = self.commit();
        let Some(node) = &mut self.node else { return };
        match setting {
            Setting::Open(is_open) => node.settings.is_open = is_open,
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
        self.shares_presence = is_shared;
        self.forgive_last_items(None);
        self.stop_if_unheard();
    }

    fn commit(&mut self) -> Change {
        self.end_unreadable_subscription();
        self.past.push(Past {
            node: self.nodes,
            is_open: self.node.as_ref().is_some_and(|node| node.settings.is_open),
            is_approved: self.shares_presence,
            announces_item: false,
            removed_by: None,
            interests: self.interests,
            effects: Effects::default(),
        });
        self.past.len()
    }

    /// Every change of the node does this for a contact that may not read it anymore.
    fn end_unreadable_subscription(&mut self) {
        if !self.may_hear() {
            self.interests.subscription = None;
        }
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
        self.interests.asking = None;
        self.is_being_asked = true;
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
        self.is_being_asked = false;
        self.has_promise = false;
        self.is_online = false;
        self.newest_since_it_came = 0;
        self.has_last_item = false;
    }

    pub(super) fn come(&mut self) {
        self.is_online = true;
        self.visits += 1;
        self.announce();
    }

    /// The server learned from the client whether it asks for the node now.
    pub(super) fn learn(&mut self, asks: bool) {
        let is_news = asks && !self.is_known_to_ask;
        self.is_known_to_ask = asks;
        self.is_being_asked = false;
        if asks {
            self.interests.asking = Some(self.next_beginning());
            self.take_interest();
        }
        if is_news {
            self.owe_last_item(Interest::Asking);
        }
    }

    pub(super) fn subscribe(&mut self) {
        self.interests.subscription = Some(self.next_beginning());
        self.take_interest();
        self.owe_last_item(Interest::Subscription);
    }

    pub(super) fn unsubscribe(&mut self) {
        self.interests.subscription = None;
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
            self.due.push(Debt {
                change,
                due,
                origin: Origin::Change,
                is_overtaken: false,
            });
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
        let (was_asking, is_subscribed) = if is_last {
            (view.is_known_to_ask, view.subscription.is_some())
        } else {
            let is_subscribed = self.is_still_subscribed(change, view.subscription);
            (self.was_asking(change), is_subscribed)
        };
        if !(was_asking || is_subscribed) {
            self.blame(FaultKind::Unasked, change);
        }
        self.heard.push(Heard {
            change,
            is_item: !is_removal,
            is_last,
            was_asking,
            subscription: view.subscription,
            is_known: !is_last && self.is_still_sent(change, view),
        });
        if is_last {
            self.has_promise &= self.interests.asking <= self.interests.subscription;
            self.has_last_item |= self.is_online && view.visit == self.visits;
            for debt in &mut self.due {
                debt.is_overtaken |= debt.change <= view.change;
            }
        } else {
            if (change, is_removal) <= self.last_notified {
                self.blame(FaultKind::OutOfOrder, change);
            }
            self.last_notified = (change, is_removal);
        }
        match kind {
            Kind::Item { id, is_last } => self.receive_item(change, id, is_last, view),
            Kind::Retraction(ids) => self.held.retain(|(id, _)| !ids.contains(id)),
            Kind::Purge => self.held.clear(),
            Kind::Deletion => {
                self.held.clear();
                self.known_deletions.push(self.past[change - 1].node);
            }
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
        (is_last || past.is_open) && view.node == Some(past.node)
    }

    /// A contact hears that items are gone if the settings of the change let it read the node, and also those of now, or
    /// those right before the deletion of this node.
    fn admits_removal(&self, change: Change, view: View) -> bool {
        let past = &self.past[change - 1];
        // The node can go after the view, and then those before its deletion count.
        let deletion = self.deletion_of(past.node);
        let was_open = deletion.is_some_and(|deletion| deletion.is_open);
        let is_open = was_open || view.node == Some(past.node);
        past.is_open && is_open && view.shares_presence
    }

    /// A contact gets nothing from before its approval, also when the node was deleted before it.
    fn was_approved(&self, change: Change, view: View) -> bool {
        let past = &self.past[change - 1];
        let is_there = view.node == Some(past.node);
        let deletion = self.deletion_of(past.node).filter(|_| !is_there);
        past.is_approved && deletion.is_none_or(|deletion| deletion.is_approved)
    }

    fn is_gone(&self, node: usize) -> bool {
        self.node.as_ref().is_none_or(|it| it.number != node)
    }

    fn deletion_of(&self, node: usize) -> Option<&Past> {
        let mut changes = self.past.iter().rev();
        changes.find(|past| past.node == node && self.is_gone(node))
    }

    fn receive_item(&mut self, item: Change, id: String, is_last: bool, view: View) {
        let past = &self.past[item - 1];
        let is_due = |removal| {
            let mut due = self.due.iter();
            due.any(|debt| debt.due == Due::Removal && debt.change == removal)
        };
        if let Some(removal) = past.removed_by
            // What was read before the client began to hear of the node belongs to what it heard before.
            && let Some(span) = self.span.filter(|_| self.span == view.span)
            && (self.asks() || past.node == self.nodes)
            && !is_due(removal)
        {
            self.due.push(Debt {
                change: removal,
                due: Due::Removal,
                origin: Origin::LateItem {
                    is_known: !is_last && removal <= span.after && self.is_still_sent(item, view),
                },
                is_overtaken: false,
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
        self.faults.push(Fault {
            kind,
            change,
            circumstances: Vec::new(),
        });
    }

    /// Nothing waits anymore, so what the client is due must have come.
    pub(super) fn rest(&mut self) {
        let items = self.node.as_ref().map_or(&[][..], |node| &node.items);
        let is_there = |change: Change| items.iter().any(|(_, item)| *item == change);
        self.due
            .retain(|debt| !matches!(debt.due, Due::LastItem(_)) || is_there(debt.change));
        let items = self.heard.iter().enumerate().filter(|(_, it)| {
            it.is_item && is_there(it.change) && self.past[it.change - 1].announces_item
        });
        let newest = items.max_by_key(|(place, it)| (it.change, *place));
        for debt in mem::take(&mut self.due) {
            self.faults.push(Fault {
                kind: FaultKind::Missed(debt.due),
                change: debt.change,
                circumstances: self.circumstances(&debt),
            });
        }
        let last = self.held.last().map(|(_, item)| *item);
        if let Some((place, newest)) = newest
            && self.hears()
            && last < Some(newest.change)
        {
            let later = self.heard[place..].iter();
            let late: Vec<_> = later.filter(|it| it.change < newest.change).collect();
            let is_explained = |it: &&Heard| {
                let is_asking = it.was_asking || newest.was_asking;
                it.is_known && (is_asking || it.subscription == newest.subscription)
            };
            let is_known = newest.is_last && !late.is_empty() && late.iter().all(is_explained);
            let change = late.last().map_or(self.last_notified.0, |it| it.change);
            self.faults.push(Fault {
                kind: FaultKind::EndsOlder,
                change,
                circumstances: is_known
                    .then_some(Circumstance::AfterLastItem)
                    .into_iter()
                    .collect(),
            });
            self.heard.clear();
        }
    }
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            is_open: true,
            notifies: true,
            retracts: false,
            max_items: 1,
            last_item: LastItem::OnSubscriptionAndPresence,
        }
    }
}
