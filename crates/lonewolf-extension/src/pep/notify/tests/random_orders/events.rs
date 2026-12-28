// SPDX-License-Identifier: Apache-2.0

//! What can happen in a round, and how often.

use proptest::prelude::RngExt as _;
use proptest::test_runner::TestRng;

/// How the client learns of the node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Follower {
    /// Asks for the node all the time and never leaves.
    Stays,
    /// Never asks for the node, but subscribes and unsubscribes.
    Subscribes,
    /// Does both, and leaves and comes back.
    Changes,
}

/// When a node gives its last item to a client that did not ask for it with a request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LastItem {
    Never,
    OnSubscription,
    OnSubscriptionAndPresence,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Setting {
    /// Whether contacts may read the node.
    Open(bool),
    Notifies(bool),
    /// Whether the node announces the items that a newer one displaces.
    Retracts(bool),
    MaxItems(usize),
    LastItem(LastItem),
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Event {
    /// With one of a few ids that come again, or with a new one.
    Publish {
        id: Option<char>,
    },
    /// `place` chooses one of the items.
    Retract {
        place: usize,
        notifies: bool,
    },
    Purge,
    Delete,
    DeleteAndCreate,
    Configure(Setting),
    /// The owner starts or stops to share presence with the contact.
    SharePresence,
    /// The client starts or stops to ask for the node.
    Ask,
    Subscribe,
    /// The client leaves or comes back.
    Leave,
    /// Runs the effects of the change that was committed first.
    RunEffects,
    /// Runs some of the work that waits.
    Work,
}

/// How often each event happens. The parameters are drawn too.
const WEIGHTS: [(Event, usize); 12] = [
    (Event::Publish { id: None }, 6),
    (Event::Work, 6),
    (Event::RunEffects, 3),
    (Event::Ask, 5),
    (Event::Subscribe, 5),
    (Event::Leave, 4),
    (Event::Configure(Setting::Open(true)), 3),
    (Event::Purge, 2),
    (Event::DeleteAndCreate, 2),
    (Event::Delete, 1),
    (Event::SharePresence, 1),
    (
        Event::Retract {
            place: 0,
            notifies: true,
        },
        2,
    ),
];

/// Draws the events of one round. Each round does without some kinds, so that the others meet more often.
pub(super) struct Events(Vec<(Event, usize)>);

impl Events {
    pub(super) fn new(follower: Follower, random: &mut TestRng) -> Self {
        let mut events = WEIGHTS.to_vec();
        let most_work_waits: bool = random.random();
        for (event, weight) in &mut events {
            if matches!(event, Event::Work) && most_work_waits {
                *weight = 1;
            }
        }
        events.retain(|(event, _)| match event {
            Event::Publish { .. } | Event::Work | Event::RunEffects => true,
            Event::Ask => follower == Follower::Changes,
            Event::Subscribe | Event::Leave => follower != Follower::Stays,
            _ => random.random_bool(0.6),
        });
        Self(events)
    }

    pub(super) fn draw(&self, random: &mut TestRng) -> Event {
        let sum = self.0.iter().map(|(_, weight)| weight).sum();
        let mut rest = random.random_range(0..sum);
        let mut events = self.0.iter();
        let event = loop {
            match events.next() {
                Some((_, weight)) if rest >= *weight => rest -= weight,
                Some((event, _)) => break *event,
                None => unreachable!("the weights add up to more"),
            }
        };
        match event {
            Event::Publish { .. } => Event::Publish {
                id: [None, Some('a'), Some('b')][random.random_range(0..3)],
            },
            Event::Retract { .. } => Event::Retract {
                place: random.random_range(0..6),
                notifies: random.random_bool(0.8),
            },
            Event::Configure(_) => Event::Configure(Setting::draw(random)),
            event => event,
        }
    }
}

impl Setting {
    pub(super) fn draw(random: &mut TestRng) -> Self {
        let is_on = random.random();
        match random.random_range(0..6) {
            0 => Self::Open(is_on),
            1 => Self::Notifies(is_on),
            2 => Self::Retracts(is_on),
            3 => Self::MaxItems(if is_on { 1 } else { 3 }),
            _ => Self::LastItem(
                [
                    LastItem::Never,
                    LastItem::OnSubscription,
                    LastItem::OnSubscriptionAndPresence,
                ][random.random_range(0..3)],
            ),
        }
    }

    /// The name and the value of the setting in a configuration form.
    pub(super) fn field(self) -> (&'static str, &'static str) {
        let boolean = |is_on| if is_on { "true" } else { "false" };
        match self {
            Self::Open(true) => ("access_model", "presence"),
            Self::Open(false) => ("access_model", "whitelist"),
            Self::Notifies(is_on) => ("deliver_notifications", boolean(is_on)),
            Self::Retracts(is_on) => ("notify_retract", boolean(is_on)),
            Self::MaxItems(1) => ("max_items", "1"),
            Self::MaxItems(_) => ("max_items", "3"),
            Self::LastItem(LastItem::Never) => ("send_last_published_item", "never"),
            Self::LastItem(LastItem::OnSubscription) => ("send_last_published_item", "on_sub"),
            Self::LastItem(LastItem::OnSubscriptionAndPresence) => {
                ("send_last_published_item", "on_sub_and_presence")
            }
        }
    }
}
