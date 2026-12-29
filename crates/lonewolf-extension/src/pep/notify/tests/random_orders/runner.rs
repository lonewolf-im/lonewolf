// SPDX-License-Identifier: Apache-2.0

//! Plays a round against the real service, and tells the model the same.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Poll;

use futures_executor::block_on;
use proptest::prelude::RngExt as _;
use proptest::test_runner::{RngAlgorithm, TestRng};

use super::super::lanes::MAX_LAST_ITEMS_OF_ONE_CONTACT;
use super::super::*;
use super::events::{Event, Events, Follower, Setting};
use super::model::{Change, Fault, Kind, News, View, World};
use crate::delivery::DeliveryFuture;

/// The one that can read the node when not every contact can.
const GROUP: &str = "Close";
const CROWD: &str = "dave@remote.example";

/// How the work that waits runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Pace {
    /// Each piece to its end before anything else happens.
    Whole,
    /// Up to its next look at storage or message, or until it waits for the account. Then others can go on.
    Steps,
}

/// One order of events. The same values give the same order.
#[derive(Clone, Copy, Debug)]
pub(super) struct Round {
    pub(super) follower: Follower,
    pub(super) client: &'static str,
    pub(super) pace: Pace,
    /// Whether another contact comes with more resources than it has places for waiting last items.
    pub(super) has_crowd: bool,
    pub(super) seed: u64,
}

pub(super) struct Played {
    pub(super) faults: Vec<Fault>,
    /// What happened, with what the client got in brackets.
    pub(super) log: Vec<String>,
}

struct Task<'a> {
    work: DeliveryFuture<'a>,
    view: View,
    /// Whether it waits since the last step of another task, or since effects ran.
    is_blocked: bool,
    /// Whether it looks who asks when it goes on, because it stopped right after it read storage.
    looks_again: bool,
}

struct Runner<'a> {
    test: &'a Harness,
    round: Round,
    random: TestRng,
    world: World,
    tasks: Vec<Task<'a>>,
    /// Of the changes and subscriptions that are committed, in their order.
    effects: VecDeque<(Option<Change>, Deliver<G>)>,
    is_online: bool,
    wants: bool,
    has_other_group: bool,
    /// Tells the announcements of the client apart, so that a late answer does not count for a newer one.
    announcements: usize,
    /// How many resources of the crowd came.
    crowd: usize,
    log: Vec<String>,
}

impl Round {
    /// Names the round if it cannot be played to its end.
    pub(super) fn play(self) -> Played {
        match catch_unwind(AssertUnwindSafe(|| self.try_play())) {
            Ok(Ok(played)) => played,
            Ok(Err(error)) => panic!("{self:?} ended with an error: {error:?}"),
            Err(_) => panic!("{self:?} ended with a failed assertion"),
        }
    }

    fn try_play(self) -> TestResult<Played> {
        let test = Harness::new()?;
        *test.wire.asked.borrow_mut() = Some(Vec::new());
        test.wire.bound.borrow_mut().push(self.client);
        if self.has_crowd {
            test.subscribe(ALICE, CROWD, SubscriptionState::From, &[GROUP])?;
        }
        let mut seed = [0; 32];
        seed[..8].copy_from_slice(&self.seed.to_le_bytes());
        let mut random = TestRng::from_seed(RngAlgorithm::ChaCha, &seed);
        let events = Events::new(self.follower, &mut random);
        let mut runner = Runner {
            test: &test,
            round: self,
            random,
            world: World::new(self.client != PHONE),
            tasks: Vec::new(),
            effects: VecDeque::new(),
            is_online: false,
            wants: self.follower != Follower::Subscribes,
            has_other_group: false,
            announcements: 0,
            crowd: 0,
            log: Vec::new(),
        };
        runner.play(&events)?;
        Ok(Played {
            faults: runner.world.into_faults(),
            log: runner.log,
        })
    }
}

impl Runner<'_> {
    fn play(&mut self, events: &Events) -> TestResult {
        self.apply(Event::DeleteAndCreate)?;
        for _ in 0..self.random.random_range(0..4) {
            let setting = Setting::draw(self.round.follower, &mut self.random);
            self.apply(Event::Configure(setting))?;
        }
        self.apply(Event::Leave)?;
        self.finish()?;
        let effects_run_at_once = self.random.random();
        for _ in 0..self.random.random_range(4..20) {
            let event = events.draw(&mut self.random);
            self.apply(event)?;
            if self.round.has_crowd && self.random.random_bool(0.3) {
                self.bring_crowd()?;
            }
            while effects_run_at_once && self.run_effects()? {}
        }
        if !self.world.hears() {
            match self.round.follower {
                Follower::Stays => {}
                Follower::Subscribes => self.apply(Event::Subscribe)?,
                Follower::Changes | Follower::Moves if !self.is_online => {
                    self.wants = true;
                    self.apply(Event::Leave)?;
                }
                Follower::Changes | Follower::Moves => {
                    self.wants = false;
                    self.apply(Event::Ask)?;
                }
            }
        }
        self.finish()
    }

    fn apply(&mut self, event: Event) -> TestResult {
        match event {
            Event::Publish { id } => {
                let id = id.map_or_else(|| self.world.next_change().to_string(), String::from);
                let actions = format!(
                    "<publish node='n'><item id='{id}'><a xmlns='urn:a'/></item></publish>"
                );
                self.change(&format!("publish {id}"), NAMESPACE, &actions)?;
                self.world.publish(&id);
            }
            Event::Retract { place, notifies } => {
                if let Some(id) = self.world.item(place).map(str::to_owned) {
                    let actions = format!(
                        "<retract node='n' notify='{notifies}'><item id='{id}'/></retract>"
                    );
                    self.change(
                        &format!("retract {id}, notify: {notifies}"),
                        NAMESPACE,
                        &actions,
                    )?;
                    self.world.retract(&id, notifies);
                }
            }
            Event::Purge if self.world.has_node() => {
                self.change("purge", OWNER_NAMESPACE, "<purge node='n'/>")?;
                self.world.purge();
            }
            Event::Delete if self.world.has_node() => {
                self.change("delete", OWNER_NAMESPACE, "<delete node='n'/>")?;
                self.world.delete();
            }
            Event::DeleteAndCreate => {
                self.apply(Event::Delete)?;
                self.change("create", NAMESPACE, "<create node='n'/>")?;
                self.world.create();
            }
            Event::Configure(setting) if self.world.has_node() => {
                let (name, value) = setting.field();
                self.change(&format!("{setting:?}"), OWNER_NAMESPACE, &format!("<configure node='n'><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var='pubsub#{name}'><value>{value}</value></field><field var='pubsub#roster_groups_allowed'><value>{GROUP}</value></field></x></configure>"))?;
                self.world.configure(setting);
            }
            Event::SharePresence if self.round.client != PHONE => {
                let is_shared = !self.world.shares_presence();
                self.log.push(format!("share presence: {is_shared}"));
                self.world.share_presence(is_shared);
                self.write_contact()?;
            }
            Event::MoveContact => {
                let is_in_group = !self.world.is_in_group();
                self.log.push(format!("is in the group: {is_in_group}"));
                self.world.move_contact(is_in_group);
                self.write_contact()?;
            }
            Event::ChangeOtherGroup => {
                self.has_other_group = !self.has_other_group;
                self.log
                    .push(format!("is in another group: {}", self.has_other_group));
                self.write_contact()?;
            }
            Event::Ask if self.is_online => {
                self.wants = !self.wants;
                self.announce(PresenceTransition::Update)?;
                self.world.announce();
            }
            Event::Leave if self.is_online => {
                self.is_online = false;
                self.log.push("leave".into());
                let transition = PresenceTransition::Unavailable;
                appear(self.test, self.round.client, transition, &[])?;
                self.world.leave();
            }
            Event::Leave => {
                self.is_online = true;
                self.log.push("come".into());
                self.announce(PresenceTransition::Initial)?;
                self.world.announce();
            }
            Event::Subscribe => self.subscribe()?,
            Event::RunEffects => {
                self.run_effects()?;
            }
            Event::Work => {
                let steps = match self.round.pace {
                    Pace::Whole => 1,
                    Pace::Steps => self.random.random_range(1..12),
                };
                for _ in 0..steps {
                    self.work()?;
                }
            }
            Event::Purge
            | Event::Delete
            | Event::Configure(_)
            | Event::Ask
            | Event::SharePresence => {}
        }
        Ok(())
    }

    fn change(&mut self, name: &str, namespace: &str, actions: &str) -> TestResult {
        let change = self.world.next_change();
        self.log.push(format!("change {change}: {name}"));
        // The messages about a change name the client that made it, which tells them apart here.
        let client = format!("{ALICE}/{change}");
        let effects = self.test.commit_at(ALICE, namespace, &client, actions)??;
        self.effects.push_back((Some(change), effects.deliver));
        Ok(())
    }

    fn subscribe(&mut self) -> TestResult {
        let client = self.round.client;
        let is_subscribed = self.world.is_subscribed();
        let (action, is_allowed) = if is_subscribed {
            ("unsubscribe", self.world.shares_presence())
        } else {
            ("subscribe", self.world.may_read())
        };
        let request = format!("<{action} node='n' jid='{client}'/>");
        let effects = self.test.commit_at(ALICE, NAMESPACE, client, &request)?;
        assert_eq!(
            effects.is_ok(),
            is_allowed,
            "{action} after {:#?}",
            self.log
        );
        if let Ok(effects) = effects {
            self.log.push(action.into());
            self.effects.push_back((None, effects.deliver));
            if is_subscribed {
                self.world.unsubscribe();
            } else {
                self.world.subscribe();
            }
        }
        Ok(())
    }

    fn write_contact(&self) -> TestResult {
        let state = if self.world.shares_presence() {
            SubscriptionState::Both
        } else {
            SubscriptionState::To
        };
        let groups = [
            ("Other", self.has_other_group),
            (GROUP, self.world.is_in_group()),
        ];
        let groups = groups.iter().filter(|(_, is_in)| *is_in);
        let groups: Vec<_> = groups.map(|(group, _)| *group).collect();
        let contact = bare(self.round.client);
        self.test.subscribe(ALICE, contact, state, &groups)
    }

    fn announce(&mut self, transition: PresenceTransition) -> TestResult {
        self.announcements += 1;
        let number = self.announcements.to_string();
        let wants: &[&str] = if self.wants {
            &["n", &number]
        } else {
            &[&number]
        };
        self.log.push(format!("announce {wants:?}"));
        appear(self.test, self.round.client, transition, wants)
    }

    fn bring_crowd(&mut self) -> TestResult {
        self.log.push("crowd".into());
        for _ in 0..=MAX_LAST_ITEMS_OF_ONE_CONTACT {
            self.crowd += 1;
            let resource = format!("{CROWD}/{}", self.crowd);
            let kind = ContactPresenceKind::Available;
            self.test
                .contact_presence(ALICE, &resource, kind, &["n", "crowd"])?;
        }
        Ok(())
    }

    fn run_effects(&mut self) -> TestResult<bool> {
        let Some((change, effects)) = self.effects.pop_front() else {
            return Ok(false);
        };
        if let Some(change) = change {
            self.log.push(format!("effects of change {change}"));
        } else {
            self.log.push("effects of a subscription".into());
        }
        block_on(effects(&*self.test.wire))?;
        self.unblock();
        self.rest();
        Ok(true)
    }

    fn unblock(&mut self) {
        for task in &mut self.tasks {
            task.is_blocked = false;
        }
    }

    fn rest(&mut self) {
        let is_over = self.effects.is_empty() && self.tasks.is_empty();
        if is_over && self.test.wire.detached.borrow().is_empty() {
            self.world.rest();
        }
    }

    fn finish(&mut self) -> TestResult {
        loop {
            let has_effects = !self.effects.is_empty();
            let runs_effects = has_effects && self.random.random();
            let has_work = !runs_effects && self.work()?;
            if !has_work && !self.run_effects()? {
                assert!(self.tasks.is_empty(), "the work waits for itself");
                return Ok(());
            }
        }
    }

    /// Runs one of the tasks that can go on. Returns whether there was one.
    fn work(&mut self) -> TestResult<bool> {
        let test = self.test;
        while let Some(work) = test.next_work() {
            self.tasks.push(Task {
                work: work(&*test.wire),
                view: self.world.view(),
                is_blocked: false,
                looks_again: false,
            });
        }
        let ready: Vec<_> = (0..self.tasks.len())
            .filter(|place| !self.tasks[*place].is_blocked)
            .collect();
        if ready.is_empty() {
            return Ok(false);
        }
        let place = ready[self.random.random_range(0..ready.len())];
        let task = &mut self.tasks[place];
        if task.looks_again {
            self.world.look_again(&mut task.view);
        }
        let is_whole = self.round.pace == Pace::Whole;
        if is_whole {
            task.view = self.world.view();
        }
        let work = &mut task.work;
        let stopped = block_on(poll_fn(|context| {
            loop {
                match crate::steps::step(|| work.as_mut().poll(context)) {
                    (Poll::Ready(result), _) => return Poll::Ready(result.map(|()| None)),
                    (Poll::Pending, None) => return Poll::Pending,
                    (Poll::Pending, Some(point)) if is_whole && point != Point::Idle => {}
                    (Poll::Pending, point) => return Poll::Ready(Ok(point)),
                }
            }
        }))?;
        self.log.push(match stopped {
            None => "work ends".to_owned(),
            Some(point) => format!("work {point:?}"),
        });
        let view = task.view;
        task.looks_again = stopped == Some(Point::AfterSnapshot);
        match stopped {
            Some(Point::BeforeSnapshot) => task.view = self.world.view(),
            Some(Point::AfterSnapshot) => task.view = self.world.view_since(task.view),
            None | Some(Point::Sent | Point::Locked | Point::Idle) => {}
        }
        if stopped != Some(Point::Locked) {
            self.unblock();
        }
        match stopped {
            None => drop(self.tasks.remove(place)),
            Some(Point::Locked | Point::Idle) => self.tasks[place].is_blocked = true,
            Some(_) => {}
        }
        self.receive(view)?;
        self.rest();
        Ok(true)
    }

    /// Tells the model what the client got, and what the server learned from it.
    fn receive(&mut self, view: View) -> TestResult {
        let asked: Vec<_> = self
            .test
            .wire
            .asked
            .borrow_mut()
            .iter_mut()
            .flat_map(std::mem::take)
            .collect();
        for wants in asked {
            self.log.push(format!("asked for {wants}"));
            let number = wants.rsplit('+').next().unwrap_or_default();
            if number == self.announcements.to_string() && self.is_online {
                self.world.learn(self.wants);
            }
        }
        let causes = self.test.wire.causes.take();
        for (message, cause) in self.test.sent().iter().zip(causes) {
            let (to, event) = message.split_once(": ").ok_or("malformed message")?;
            if to.starts_with(CROWD) {
                continue;
            }
            assert_eq!(to.trim_end_matches(" late"), self.round.client);
            let (_, change) = cause.split_once('/').ok_or("missing resource")?;
            let news = News {
                change: change.parse()?,
                kind: parse(event, to.ends_with(" late")),
            };
            self.log.push(format!("[{news:?}]"));
            self.world.receive(news, view);
        }
        Ok(())
    }
}

fn parse(event: &str, is_last: bool) -> Kind {
    let ids = |start: &str| -> Vec<String> {
        let rest = event.split(start).skip(1);
        rest.filter_map(|rest| Some(rest.split_once('"')?.0.to_owned()))
            .collect()
    };
    if event.starts_with("<purge") {
        Kind::Purge
    } else if event.starts_with("<delete") {
        Kind::Deletion
    } else if let Some(id) = ids("<item id=\"").pop() {
        Kind::Item { id, is_last }
    } else {
        Kind::Retraction(ids("<retract id=\""))
    }
}
