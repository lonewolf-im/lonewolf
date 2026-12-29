// SPDX-License-Identifier: Apache-2.0

//! Who hears of a change is chosen when its turn comes, and not when it is made.

use std::task::Poll;

use redb::TableDefinition;

use super::*;
use crate::steps::step;

const DELETE: (&str, &str) = (OWNER_NAMESPACE, "<delete node='n'/>");
const PUBLISH: (&str, &str) = (
    NAMESPACE,
    "<publish node='n'><item id='2'><a xmlns='urn:a'/></item></publish>",
);

/// Tells the server which node an available client wants now, and leaves the last items for later.
fn ask_for(test: &Harness, client: &str, transition: PresenceTransition, node: &str) -> TestResult {
    appear(test, client, transition, &[node])?;
    let query = test.wire.detached.borrow_mut().pop_back();
    block_on(query.ok_or("missing request")?(&*test.wire))?;
    Ok(())
}

/// Runs `work`, with `meanwhile` when it stops after `earlier` other stops. Returns whether it stops so often.
fn run_with_a_stop(
    test: &Harness,
    work: Deliver<G>,
    earlier: usize,
    meanwhile: impl FnOnce() -> TestResult,
) -> TestResult<bool> {
    let mut work = work(&*test.wire);
    let mut context = Context::from_waker(Waker::noop());
    let mut meanwhile = Some(meanwhile);
    let mut stops = 0;
    loop {
        match step(|| work.as_mut().poll(&mut context)) {
            (Poll::Ready(result), _) => {
                result?;
                return Ok(meanwhile.is_none());
            }
            (Poll::Pending, None) => {}
            (Poll::Pending, Some(_)) => {
                if stops == earlier
                    && let Some(meanwhile) = meanwhile.take()
                {
                    meanwhile()?;
                }
                stops += 1;
            }
        }
    }
}

#[test]
fn a_change_goes_to_the_clients_that_are_there_at_its_turn() -> TestResult {
    let clients = [
        (PHONE, TABLET),
        (CAROL_DESK, "carol@example.com/phone"),
        (BOB_DESK, "bob@remote.example/phone"),
    ];
    for (earlier, later) in clients {
        let test = followed_node(&[earlier], false)?;
        test.publish("n", "2")??;
        let notify = test.next_work().ok_or("missing notification")?;
        appear(&test, earlier, PresenceTransition::Unavailable, &[])?;
        ask_for(&test, later, PresenceTransition::Initial, "n")?;
        block_on(notify(&*test.wire))?;
        assert_eq!(test.sent(), [item(later, "n", "2")]);
    }
    Ok(())
}

#[test]
fn a_contact_that_was_approved_while_online_is_asked_only_while_it_is_approved() -> TestResult {
    let test = followed_node(&[CAROL_DESK], false)?;
    test.subscribe(ALICE, BOB, SubscriptionState::To, &[])?;
    test.contact_presence(ALICE, BOB_DESK, ContactPresenceKind::Available, &["n"])?;
    test.subscribe(ALICE, BOB, SubscriptionState::Both, &[])?;
    *test.wire.asked.borrow_mut() = Some(Vec::new());
    test.publish("n", "2")??;
    let notify = test.next_work().ok_or("missing notification")?;
    test.while_sending(notify, || {
        let ask = test.next_work().ok_or("not asked at its turn")?;
        block_on(ask(&*test.wire))?;
        let asked = test.wire.asked.replace(Some(Vec::new()));
        assert_eq!(asked, Some(vec!["n".to_owned()]));
        test.subscribe(ALICE, BOB, SubscriptionState::To, &[])
    })?;
    assert_eq!(test.run()?, [item(CAROL_DESK, "n", "2")]);
    assert_eq!(test.wire.asked.take(), Some(Vec::new()));
    Ok(())
}

#[test]
fn a_client_that_goes_from_a_subscription_to_asking_or_back_misses_no_item() -> TestResult {
    for client in [PHONE, CAROL_DESK, BOB_DESK] {
        for is_subscribed in [false, true] {
            let mut stops = 0;
            loop {
                let test = followed_node(&[client], is_subscribed)?;
                test.publish("n", "2")??;
                let notify = test.next_work().ok_or("missing notification")?;
                let has_stopped = run_with_a_stop(&test, notify, stops, || {
                    let ask = |node| ask_for(&test, client, PresenceTransition::Update, node);
                    if is_subscribed {
                        ask("n")?;
                        unfollow(&test, "n", client)
                    } else {
                        test.follow("n", client)?;
                        ask("other")
                    }
                })?;
                let case = format!("{client} {is_subscribed} {stops}");
                assert_eq!(test.sent(), [item(client, "n", "2")], "{case}");
                if !has_stopped {
                    break;
                }
                stops += 1;
            }
            assert!(stops > 4, "{client} {is_subscribed} {stops}");
        }
    }
    Ok(())
}

#[test]
fn a_contact_never_hears_what_the_settings_of_the_change_kept_from_it() -> TestResult {
    let closed = [("access_model", "whitelist")];
    let for_a_group = [
        ("access_model", "roster"),
        ("roster_groups_allowed", "Family"),
    ];
    for client in [CAROL_DESK, BOB_DESK] {
        for settings in [&closed[..], &for_a_group] {
            for (namespace, change) in [PUBLISH, PURGE, RETRACT] {
                let test = followed_node(&[client], false)?;
                test.configure("n", settings)?;
                test.set_in(namespace, DESK, change)??;
                test.configure("n", &[("access_model", "presence")])?;
                test.publish("n", "3")??;
                assert_eq!(test.run()?, [item(client, "n", "3")], "{change}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_contact_that_was_removed_and_approved_again_hears_nothing_from_before() -> TestResult {
    for client in [CAROL_DESK, BOB_DESK] {
        for (namespace, change) in [PUBLISH, PURGE, RETRACT, DELETE] {
            let test = followed_node(&[client], false)?;
            test.set_in(namespace, DESK, change)??;
            for state in [SubscriptionState::To, SubscriptionState::Both] {
                test.subscribe(ALICE, bare(client), state, &[])?;
            }
            assert_eq!(test.run()?, [""; 0], "{change}");
            test.publish("n", "3")??;
            assert_eq!(test.run()?, [item(client, "n", "3")], "{change}");
        }
    }
    Ok(())
}

#[test]
fn a_contact_that_moves_into_a_group_does_not_hear_of_a_node_that_was_deleted_before() -> TestResult
{
    for client in [CAROL_DESK, BOB_DESK] {
        for (access, before, after) in [
            ("roster", "Work", "Family"),
            ("roster", "Family", "Family"),
            ("roster", "Family", "Work"),
            ("presence", "Work", "Family"),
        ] {
            for is_deleted in [false, true] {
                let test = followed_node(&[client], false)?;
                let settings = [
                    ("access_model", access),
                    ("roster_groups_allowed", "Family"),
                ];
                test.configure("n", &settings)?;
                let contact = bare(client);
                test.subscribe(ALICE, contact, SubscriptionState::Both, &[before])?;
                test.set_in(PURGE.0, DESK, PURGE.1)??;
                let mut expected = vec![purge(client)];
                if is_deleted {
                    test.set_in(DELETE.0, DESK, DELETE.1)??;
                    expected.push(deletion(client));
                }
                test.subscribe(ALICE, contact, SubscriptionState::Both, &[after])?;

                let could_read_until_the_end = !is_deleted || before == after;
                let hears = after == "Family" && could_read_until_the_end;
                if access == "roster" && !hears {
                    expected.clear();
                }
                let case = format!("{client} {access} {before} {after} {is_deleted}");
                assert_eq!(test.run()?, expected, "{case}");
            }
        }
    }
    Ok(())
}

#[test]
fn a_change_neither_reads_the_whole_roster_nor_sends_before_its_turn() -> TestResult {
    let Harness { _files: files, .. } = followed_node(&[BOB_DESK], true)?;
    let database = redb::Database::open(files.path().join(DATABASE))?;
    let transaction = database.begin_write()?;
    let entries = TableDefinition::<&str, &[u8]>::new("lonewolf_roster_items");
    transaction
        .open_table(entries)?
        .insert("alice@example.com\0dave@remote.example", &b"unreadable"[..])?;
    transaction.commit()?;
    drop(database);

    let test = Harness::open(files, &["roster", "disco", "pep"], None)?;
    test.online(PHONE, &["n"])?;
    for (namespace, change) in [PUBLISH, PURGE, DELETE] {
        test.set_in(namespace, DESK, change)??;
        assert_eq!(test.sent(), [""; 0], "{change}");
    }
    assert_eq!(
        test.run()?,
        [item(PHONE, "n", "2"), purge(PHONE), deletion(PHONE)]
    );
    Ok(())
}
