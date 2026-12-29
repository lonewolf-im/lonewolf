// SPDX-License-Identifier: Apache-2.0

//! A last item goes out after the changes of its node that are not over yet.

use super::lanes::{MAX_LAST_ITEMS_OF_CONTACTS, MAX_LAST_ITEMS_OF_ONE_CONTACT, MAX_OWN_LAST_ITEMS};
use super::turns::{PUBLISH, ask_for, run_with_a_stop};
use super::*;
use crate::steps::step;

const CLIENTS: [&str; 3] = [PHONE, CAROL_DESK, BOB_DESK];
const CONTACTS: [&str; 2] = [CAROL_DESK, BOB_DESK];
const SUBSCRIBED: (&str, Occasion) = (PHONE, Occasion::Subscription);

type Work<'a> = Pin<Box<dyn Future<Output = Result<(), DeliveryError>> + 'a>>;

impl Harness {
    /// The client goes and comes back, and is told what does not wait.
    fn come_back(&self, client: &str) -> TestResult<Vec<String>> {
        appear(self, client, PresenceTransition::Unavailable, &[])?;
        ask_for(self, client, PresenceTransition::Initial, "n")?;
        self.catch_up()
    }

    /// Runs only the newest piece of work.
    fn catch_up(&self) -> TestResult<Vec<String>> {
        let walk = self.wire.detached.borrow_mut().pop_back();
        block_on(walk.ok_or("missing catch-up")?(&*self.wire))?;
        Ok(self.sent())
    }

    /// Starts the work that sends for the account, which finds nothing to do yet.
    fn idle(&self) -> TestResult<Work<'_>> {
        let mut work = self.next_work().ok_or("nothing waits")?(&*self.wire);
        while step(|| work.poll_unpin(&mut Context::from_waker(Waker::noop()))).1
            != Some(Point::Idle)
        {
            thread::yield_now();
        }
        Ok(work)
    }

    fn commit(&self, (namespace, actions): (&str, &str)) -> TestResult<Effects<G>> {
        Ok(self.commit_at(ALICE, namespace, DESK, actions)??)
    }

    fn share(&self, client: &str, state: SubscriptionState, groups: &[&str]) -> TestResult {
        self.subscribe(ALICE, bare(client), state, groups)
    }
}

#[test]
fn a_last_item_waits_for_a_change_that_is_committed_and_not_queued() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        let effects = test.commit(PUBLISH)?;
        assert_eq!(test.come_back(client)?, [""; 0]);
        let work = test.idle()?;
        block_on((effects.deliver)(&*test.wire))?;
        block_on(work)?;
        let expected = [item(client, "n", "2"), last_item(client, "n", "2")];
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[test]
fn a_last_item_goes_out_when_the_effects_of_the_change_are_dropped() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        let effects = test.commit(PUBLISH)?;
        assert_eq!(test.come_back(client)?, [""; 0]);
        let work = test.idle()?;
        drop(effects);
        block_on(work)?;
        assert_eq!(test.run()?, [last_item(client, "n", "2")]);
        assert_eq!(test.come_back(client)?, [last_item(client, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_last_item_waits_until_a_change_is_committed_or_fails() -> TestResult {
    for client in CLIENTS {
        for is_committed in [false, true] {
            let test = followed_node(&[client], false)?;
            let nodes = test.registry.account_nodes().ok_or("missing provider")?;
            let (alice, wire) = (key(ALICE)?, &*test.wire);
            let mut transaction = block_on(test.storage.begin_write())?;
            let change = nodes.delete_node(&alice, "n", &mut transaction, wire, wire);
            let effects = block_on(change).map_err(|error| format!("{error:?}"))?;
            let effects = effects.ok_or("missing node")?;
            assert_eq!(test.come_back(client)?, [""; 0]);
            let work = test.idle()?;
            let expected = if is_committed {
                block_on(transaction.commit())?;
                block_on((effects.deliver)(wire))?;
                deletion(client)
            } else {
                drop((effects, transaction));
                last_item(client, "n", "1")
            };
            block_on(work)?;
            assert_eq!(test.run()?, [expected]);
        }
    }
    Ok(())
}

#[test]
fn a_last_item_waits_for_a_change_that_is_being_sent() -> TestResult {
    for client in CLIENTS {
        let mut stops = 0;
        loop {
            let test = followed_node(&[client], false)?;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notification")?;
            let mut walk = None;
            let has_stopped = run_with_a_stop(&test, notify, stops, || {
                appear(&test, client, PresenceTransition::Unavailable, &[])?;
                ask_for(&test, client, PresenceTransition::Initial, "n")?;
                let work = test.next_work().ok_or("missing catch-up")?;
                let mut work = work(&*test.wire);
                let mut context = Context::from_waker(Waker::noop());
                loop {
                    match step(|| work.as_mut().poll(&mut context)) {
                        (Poll::Ready(result), _) => return Ok(result?),
                        (Poll::Pending, Some(Point::Locked)) => break,
                        (Poll::Pending, _) => {}
                    }
                }
                walk = Some(work);
                Ok(())
            })?;
            if let Some(walk) = walk {
                block_on(walk)?;
            }
            let mut expected = vec![item(client, "n", "2")];
            expected.extend(has_stopped.then(|| last_item(client, "n", "2")));
            assert_eq!(test.run()?, expected, "{client} {stops}");
            if !has_stopped {
                break;
            }
            stops += 1;
        }
        assert!(stops > 4, "{client} {stops}");
    }
    Ok(())
}

#[test]
fn a_client_that_comes_back_ends_with_an_item_that_was_never_announced_to_it() -> TestResult {
    type Publish = fn(&Harness, &str) -> TestResult;
    let switched_off: Publish = |test, _| {
        test.configure("n", &[("deliver_notifications", "0")])?;
        test.publish("n", "3")??;
        test.configure("n", &[("deliver_notifications", "1")])
    };
    let closed: Publish = |test, _| {
        test.configure("n", &[("access_model", "whitelist")])?;
        test.publish("n", "3")??;
        test.configure("n", &[("access_model", "presence")])
    };
    let for_a_former_group: Publish = |test, client| {
        let family = ("roster_groups_allowed", "Family");
        test.configure("n", &[("access_model", "roster"), family])?;
        test.share(client, SubscriptionState::Both, &["Family"])?;
        test.publish("n", "3")??;
        test.share(client, SubscriptionState::Both, &["Work"])?;
        test.configure("n", &[("access_model", "presence")])
    };
    for (publish, clients) in [
        (switched_off, &CLIENTS[..]),
        (closed, &CONTACTS),
        (for_a_former_group, &CONTACTS),
    ] {
        for client in clients {
            let test = followed_node(&[client], false)?;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notification")?;
            publish(&test, client)?;
            assert_eq!(test.come_back(client)?, [""; 0]);
            block_on(notify(&*test.wire))?;
            let expected = [item(client, "n", "2"), last_item(client, "n", "3")];
            assert_eq!(test.run()?, expected);
        }
    }
    Ok(())
}

#[test]
fn a_client_that_comes_back_does_not_end_with_an_item_that_was_removed_silently() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.configure("n", &[("max_items", "3")])?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notification")?;
        test.set_in(
            NAMESPACE,
            DESK,
            "<retract node='n'><item id='2'/></retract>",
        )??;
        assert_eq!(test.come_back(client)?, [""; 0]);
        block_on(notify(&*test.wire))?;
        let expected = [item(client, "n", "2"), last_item(client, "n", "1")];
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[test]
fn a_contact_that_lost_its_access_only_for_a_moment_gets_the_waiting_last_item() -> TestResult {
    type Change = fn(&Harness, &str) -> TestResult;
    let end: Change = |test, client| test.share(client, SubscriptionState::To, &[]);
    let renew: Change = |test, client| test.share(client, SubscriptionState::Both, &[]);
    let close: Change = |test, _| test.configure("n", &[("access_model", "whitelist")]);
    let open: Change = |test, _| test.configure("n", &[("access_model", "presence")]);
    for client in CONTACTS {
        for ((lose, regain), has_access, hears_of_it) in [
            ((end, renew), true, false),
            ((close, open), true, true),
            ((end, renew), false, false),
            ((close, open), false, false),
        ] {
            let test = followed_node(&[client], false)?;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notification")?;
            assert_eq!(test.come_back(client)?, [""; 0]);
            lose(&test, client)?;
            if has_access {
                regain(&test, client)?;
            }
            block_on(notify(&*test.wire))?;
            let mut expected = Vec::from_iter(hears_of_it.then(|| item(client, "n", "2")));
            expected.extend(has_access.then(|| last_item(client, "n", "2")));
            assert_eq!(test.run()?, expected, "{client} {has_access}");
        }
    }
    Ok(())
}

#[test]
fn a_client_that_comes_when_it_gets_no_last_item_gets_none_later() -> TestResult {
    let closed = [("access_model", "whitelist"), ("access_model", "presence")];
    let withheld = ["never", "on_sub_and_presence"];
    let withheld = withheld.map(|setting| ("send_last_published_item", setting));
    for ([before, after], clients) in [(closed, &CONTACTS[..]), (withheld, &CLIENTS)] {
        for client in clients {
            let test = followed_node(&[client], false)?;
            test.publish("n", "2")??;
            let notify = test.next_work().ok_or("missing notification")?;
            test.configure("n", &[before])?;
            assert_eq!(test.come_back(client)?, [""; 0]);
            test.configure("n", &[after])?;
            block_on(notify(&*test.wire))?;
            assert_eq!(test.run()?, [item(client, "n", "2")], "{client}");
        }
    }
    Ok(())
}

#[test]
fn a_client_that_comes_when_the_node_is_empty_gets_only_the_changes() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.set_in(PURGE.0, DESK, PURGE.1)??;
        let notify = test.next_work().ok_or("missing notification")?;
        assert_eq!(test.come_back(client)?, [""; 0]);
        test.publish("n", "2")??;
        block_on(notify(&*test.wire))?;
        assert_eq!(test.run()?, [purge(client), item(client, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_client_that_lost_its_interest_gets_no_waiting_last_item() -> TestResult {
    for client in CLIENTS {
        for is_subscribed in [false, true] {
            let test = followed_node(&[client], is_subscribed)?;
            let effects = test.commit(PUBLISH)?;
            if is_subscribed {
                unfollow(&test, "n", client)?;
                test.follow("n", client)?;
                assert_eq!(test.catch_up()?, [""; 0]);
            } else {
                assert_eq!(test.come_back(client)?, [""; 0]);
            }
            let mut work = test.idle()?;
            if is_subscribed {
                unfollow(&test, "n", client)?;
            } else {
                appear(&test, client, PresenceTransition::Unavailable, &[])?;
            }
            drop(effects);
            let mut context = Context::from_waker(Waker::noop());
            let mut reads = 0;
            loop {
                let (polled, stopped) = step(|| work.as_mut().poll(&mut context));
                reads += usize::from(stopped == Some(Point::BeforeSnapshot));
                if polled.is_ready() {
                    break;
                }
            }
            assert_eq!(reads, usize::from(is_subscribed), "{client}");
            assert_eq!(test.run()?, [""; 0], "{client} {is_subscribed}");
        }
    }
    Ok(())
}

#[test]
fn a_last_item_waits_once_for_each_reason() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notification")?;
        for is_again in [false, true] {
            assert_eq!(test.come_back(client)?, [""; 0]);
            if is_again {
                unfollow(&test, "n", client)?;
            }
            test.follow("n", client)?;
            assert_eq!(test.catch_up()?, [""; 0]);
        }
        block_on(notify(&*test.wire))?;
        let last = last_item(client, "n", "2");
        assert_eq!(test.run()?, [item(client, "n", "2"), last.clone(), last]);
    }
    Ok(())
}

#[test]
fn a_client_that_waits_again_still_gets_the_last_item_that_it_is_owed_once() -> TestResult {
    let alice = key(ALICE)?;
    for owed in [[true, false], [false, true]] {
        let lanes = Arc::<Lanes>::default();
        let change = lanes.register(&alice, "n");
        for is_owed in owed {
            let recipient = (PHONE, Occasion::Presence { is_owed });
            assert!(lanes.defer(&alice, "n", None, recipient));
        }
        drop(change);
        let mut lane = lanes.lane(&alice).ok_or("taken")?;
        let Some(Job::LastItem(_, last_item)) = block_on(lane.next()) else {
            return Err("nothing waits".into());
        };
        assert!(last_item.occasion == Occasion::Presence { is_owed: true });
        assert!(block_on(lane.next()).is_none());
    }
    Ok(())
}

#[test]
fn a_change_holds_back_only_the_last_item_of_its_node() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.publish("m", "1")??;
        test.run()?;
        let change = test.commit(PUBLISH)?;
        appear(&test, client, PresenceTransition::Unavailable, &[])?;
        appear(&test, client, PresenceTransition::Initial, &["m", "n"])?;
        block_on(test.next_work().ok_or("missing request")?(&*test.wire))?;
        assert_eq!(test.catch_up()?, [last_item(client, "m", "1")]);

        let mut work = test.idle()?;
        test.publish("m", "2")??;
        let mut context = Context::from_waker(Waker::noop());
        while step(|| work.as_mut().poll(&mut context)).1 != Some(Point::Idle) {}
        assert_eq!(test.sent(), [item(client, "m", "2")]);
        drop(change);
        block_on(work)?;
        assert_eq!(test.run()?, [last_item(client, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_last_item_does_not_wait_for_the_changes_of_another_node_behind_its_own() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.publish("m", "1")??;
        test.run()?;
        appear(&test, client, PresenceTransition::Update, &["m", "n"])?;
        test.run()?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notification")?;
        test.follow("n", client)?;
        assert_eq!(test.catch_up()?, [""; 0]);
        test.publish("m", "2")??;
        block_on(notify(&*test.wire))?;
        let expected = [
            item(client, "n", "2"),
            last_item(client, "n", "2"),
            item(client, "m", "2"),
        ];
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[test]
fn the_deletion_of_an_account_ends_the_wait_of_its_last_items() -> TestResult {
    for client in CLIENTS {
        for is_deleted in [false, true] {
            let test = followed_node(&[client], false)?;
            let change = test.commit(PUBLISH)?;
            assert_eq!(test.come_back(client)?, [""; 0]);
            let mut work = test.idle()?;
            let deletion = test.forget(ALICE)?;
            if is_deleted {
                for effects in deletion {
                    block_on(effects(&*test.wire))?;
                }
                block_on(work)?;
                drop(change);
            } else {
                drop(deletion);
                assert!(waits(work.as_mut()));
                drop(change);
                block_on(work)?;
            }
            let expected = (!is_deleted).then(|| last_item(client, "n", "2"));
            assert_eq!(test.run()?, Vec::from_iter(expected), "{client}");
        }
    }
    Ok(())
}

#[test]
fn a_last_item_goes_out_at_once_when_the_server_has_no_room_for_the_work_that_waits() -> TestResult
{
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        let effects = test.commit(PUBLISH)?;
        appear(&test, client, PresenceTransition::Unavailable, &[])?;
        ask_for(&test, client, PresenceTransition::Initial, "n")?;
        test.wire.full.set(true);
        assert_eq!(test.catch_up()?, [last_item(client, "n", "2")]);
        test.wire.full.set(false);
        block_on((effects.deliver)(&*test.wire))?;
        assert_eq!(test.run()?, [item(client, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_last_item_goes_out_at_once_only_when_too_many_of_the_same_clients_wait() -> TestResult {
    let own = |place| format!("{ALICE}/{place}");
    let of_bob = |place| format!("{BOB}/{place}");
    let of_many = |place| format!("{place}@remote.example/desk");
    let crowds: [(Vec<_>, _, &[_]); 3] = [
        ((0..MAX_OWN_LAST_ITEMS).map(own).collect(), PHONE, &CONTACTS),
        (
            (0..MAX_LAST_ITEMS_OF_ONE_CONTACT).map(of_bob).collect(),
            BOB_DESK,
            &[PHONE, CAROL_DESK],
        ),
        (
            (0..MAX_LAST_ITEMS_OF_CONTACTS).map(of_many).collect(),
            BOB_DESK,
            &[PHONE],
        ),
    ];
    for (mut clients, late, others) in crowds {
        let test = followed_node(&[], false)?;
        let jids: Vec<_> = clients.iter().map(|client| bare(client)).collect();
        if late != PHONE {
            test.subscribe_all(ALICE, &jids, SubscriptionState::From, &[])?;
        }
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notification")?;
        for client in &clients {
            let news = if late == PHONE {
                test.online(client, &["n"])?
            } else {
                test.contact_online(client, &["n"])?
            };
            assert_eq!(news, [""; 0]);
        }
        assert_eq!(test.come_back(late)?, [last_item(late, "n", "2")]);
        for client in others {
            assert_eq!(test.come_back(client)?, [""; 0]);
        }
        block_on(notify(&*test.wire))?;
        let sent = test.run()?;
        clients.extend(others.iter().map(ToString::to_string));
        for client in &clients {
            assert!(sent.contains(&last_item(client, "n", "2")), "{client}");
        }
        assert!(!sent.contains(&last_item(late, "n", "2")));
    }
    Ok(())
}

#[test]
fn the_places_of_last_items_come_back_when_they_go_out_or_are_dropped() -> TestResult {
    let lanes = Arc::<Lanes>::default();
    let alice = key(ALICE)?;
    let _other = lanes.register(&alice, "m");
    let (bob, carol, dave) = (contact(BOB)?, contact(CAROL)?, contact("dave@example.com")?);
    for is_dropped in [true, false, false] {
        let change = lanes.register(&alice, "n");
        let taken = |contact: Option<&RosterJid>| {
            let bare = contact.map_or(ALICE, RosterJid::as_str);
            let mut resources = (0..100).map(|place| format!("{bare}/{place}"));
            let takes_place = |resource: String| {
                lanes.defer(&alice, "n", contact, (&resource, Occasion::Subscription))
            };
            resources.position(|resource| !takes_place(resource))
        };
        assert_eq!(taken(Some(&bob)), Some(MAX_LAST_ITEMS_OF_ONE_CONTACT));
        assert_eq!(taken(Some(&carol)), Some(MAX_LAST_ITEMS_OF_ONE_CONTACT));
        assert_eq!(taken(Some(&dave)), Some(0));
        assert_eq!(taken(None), Some(MAX_OWN_LAST_ITEMS));
        if is_dropped {
            lanes.clear(&alice);
        }
        drop(change);
        let mut lane = lanes.lane(&alice).ok_or("taken")?;
        while block_on(lane.next()).is_some() {}
    }
    Ok(())
}

#[test]
fn a_last_item_waits_for_changes_of_an_earlier_node_with_its_name() -> TestResult {
    for client in CLIENTS {
        let test = followed_node(&[client], false)?;
        test.set_in(OWNER_NAMESPACE, DESK, "<delete node='n'/>")??;
        let notify = test.next_work().ok_or("missing notification")?;
        test.set_in(NAMESPACE, DESK, "<create node='n'/>")??;
        test.configure("n", &[("deliver_notifications", "0")])?;
        test.publish("n", "2")??;
        test.configure("n", &[("deliver_notifications", "1")])?;
        assert_eq!(test.come_back(client)?, [""; 0]);
        block_on(notify(&*test.wire))?;
        let expected = [deletion(client), last_item(client, "n", "2")];
        assert_eq!(test.run()?, expected);
    }
    Ok(())
}

#[test]
fn whatever_ends_the_wait_of_a_last_item_wakes_the_work() -> TestResult {
    type End = fn(&Lanes, &AccountKey, Pending) -> Option<Pending>;
    let queued: End = |lanes, account, change| {
        let requester = DESK.into();
        lanes.push(account, Job::List { requester });
        Some(change)
    };
    let dropped: End = |_, _, change| {
        drop(change);
        None
    };
    let deleted: End = |lanes, account, change| {
        lanes.clear(account);
        Some(change)
    };
    for end in [queued, dropped, deleted] {
        let lanes = Arc::<Lanes>::default();
        let alice = key(ALICE)?;
        let change = lanes.register(&alice, "n");
        let mut lane = lanes.lane(&alice).ok_or("taken")?;
        assert!(lanes.defer(&alice, "n", None, SUBSCRIBED));
        let turns = Arc::new(Turns {
            worker: thread::current().id(),
            taken: AtomicUsize::default(),
        });
        let waker = Waker::from(Arc::clone(&turns));
        let mut next = pin!(lane.next());
        let mut poll = || next.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(poll().is_pending());
        let _change = end(&lanes, &alice, change);
        assert_eq!(turns.taken.load(Ordering::Relaxed), 1);
        assert!(poll().is_ready());
    }
    Ok(())
}

#[test]
fn nothing_of_an_account_stays_after_its_changes() -> TestResult {
    let lanes = Arc::<Lanes>::default();
    let alice = key(ALICE)?;
    assert!(!lanes.defer(&alice, "n", None, SUBSCRIBED));
    drop(lanes.register(&alice, "n"));
    assert!(lanes.is_empty());

    let changes = ["n", "n", "m"].map(|node| lanes.register(&alice, node));
    let mut lane = lanes.lane(&alice).ok_or("taken")?;
    for node in ["n", "m"] {
        assert!(lanes.defer(&alice, node, None, SUBSCRIBED));
    }
    let [first, second, other] = changes;
    drop(first);
    assert!(waits(pin!(lane.next())));
    drop(second);
    assert!(matches!(block_on(lane.next()), Some(Job::LastItem(node, _)) if *node == *"n"));
    lanes.clear(&alice);
    assert!(block_on(lane.next()).is_none());
    assert!(!lanes.is_empty());
    drop(other);
    assert!(lanes.is_empty());

    let change = lanes.register(&alice, "n");
    let lane = lanes.lane(&alice).ok_or("taken")?;
    assert!(lanes.defer(&alice, "n", None, SUBSCRIBED));
    drop(lane);
    drop(change);
    assert!(lanes.is_empty());
    Ok(())
}
