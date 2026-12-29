// SPDX-License-Identifier: Apache-2.0

use super::node::{CURRENT, list_news};
use super::*;

const LISTS: &[&str] = &[LEGACY_NAMESPACE];
const OWNER: &str = OWNER_NAMESPACE;

/// An account with a resource that keeps the bookmarks as a list.
fn with_reader(options: Option<&str>) -> TestResult<Account> {
    let account = Account::new(options)?;
    account.0.online(DESK, LISTS)?;
    Ok(account)
}

fn late(list: &str) -> String {
    list.replacen(": ", " late: ", 1)
}

fn deleted(node: &str) -> String {
    format!("{DESK}: <delete node=\"{node}\"/>")
}

fn notified(outcome: &str) -> String {
    format!(
        r#"legacy_requests_total{{method="legacy_node",operation="notify",outcome="{outcome}"}} "#
    )
}

impl Account {
    /// How many lists were built or failed for a notification.
    fn lists_built(&self) -> TestResult<Vec<String>> {
        let mut samples = self.samples()?;
        samples.retain(|sample| sample.contains(r#"operation="notify""#));
        Ok(samples)
    }

    fn change_native(&self, namespace: &str, start: &str, content: &str) -> TestResult {
        let name = start.split(' ').next().unwrap_or(start);
        let (start, node) = (start.strip_prefix(name).unwrap_or_default(), NATIVE_NODE);
        self.change_node(
            namespace,
            &format!("<{name} node='{node}'{start}>{content}</{name}>"),
        )
    }
}

#[test]
fn every_change_of_the_rooms_brings_the_whole_list_once() -> TestResult {
    let account = with_reader(None)?;
    account.publish_list(&(room("a@r", "A") + URL))??;
    account.0.run()?;
    let expect = |rooms: &str| -> TestResult {
        let list = list_news(DESK, &(rooms.to_owned() + LISTED_URL));
        assert_eq!(account.0.run()?, [list]);
        Ok(())
    };
    let [a, b, c] = ["a@r", "b@r", "c@r"].map(|jid| listed(jid, "A"));

    account.publish("b@r", &native("A"))?;
    expect(&(a.clone() + &b))?;
    account.retract("b@r")?;
    expect(&a)?;
    account.save(&(room("b@r", "A") + &room("c@r", "A")))??;
    expect(&(b + &c))?;
    account.change_native(OWNER, "purge", "")?;
    expect("")?;
    account.publish("a@r", &native("A"))?;
    expect(&a)?;
    account.change_native(OWNER, "delete", "")?;
    expect("")?;
    account.publish("a@r", &native("A"))?;
    expect(&a)?;
    assert!(account.0.take_down(NATIVE_NODE)?.is_some());
    expect("")?;
    account.publish("a@r", &native("A"))?;
    expect(&a)?;
    account.0.configure(NATIVE_NODE, &[("max_items", "1")])?;
    assert!(account.0.run()?.is_empty());
    account.publish("c@r", &native("A"))?;
    expect(&c)?;

    assert_eq!(account.lists_built()?, [notified("ok") + "10"]);
    Ok(())
}

#[test]
fn a_change_that_no_native_client_hears_of_still_brings_the_list() -> TestResult {
    let account = with_reader(None)?;
    account.publish("a@r", &native("A"))?;
    account.0.run()?;
    let quiet = [("deliver_notifications", "0"), ("notify_retract", "0")];
    account.0.configure(NATIVE_NODE, &quiet)?;
    account.publish("b@r", &native("B"))?;
    let rooms = listed("a@r", "A") + &listed("b@r", "B");
    assert_eq!(account.0.run()?, [list_news(DESK, &rooms)]);
    account.retract("a@r")?;
    assert_eq!(account.0.run()?, [list_news(DESK, &listed("b@r", "B"))]);

    account
        .0
        .presence(DESK, PresenceTransition::Unavailable, &[])?;
    account.0.online(PHONE, WANTED)?;
    account.publish("b@r", &native("Quiet"))?;
    assert_eq!(account.0.run()?, [""; 0]);
    assert_eq!(account.lists_built()?, [notified("ok") + "3"]);
    Ok(())
}

#[test]
fn the_import_of_a_session_brings_the_list_to_the_others() -> TestResult {
    let account = Account::new(None)?;
    account.store_rooms(&room("a@r", "Private"))?;
    let stored = stored_xml(&(room("b@r", "Node") + URL));
    account.open(LEGACY_NAMESPACE, AccessModel::Whitelist, ("x", &stored))?;
    account
        .0
        .presence(DESK, PresenceTransition::Initial, LISTS)?;
    account.0.run()?;
    block_on(account.bind(PHONE))?;
    let rooms = listed("a@r", "Private") + &listed("b@r", "Node") + LISTED_URL;
    let list = list_news(DESK, &rooms).replace(CURRENT, "x");
    assert_eq!(account.0.run()?, [list]);
    Ok(())
}

#[test]
fn a_change_without_a_resource_that_keeps_a_list_builds_none() -> TestResult {
    for access in [AccessModel::Open, AccessModel::Presence] {
        let account = Account::new(None)?;
        account.0.wire.bound.borrow_mut().push(CAROL_DESK);
        account.open(
            LEGACY_NAMESPACE,
            access,
            (CURRENT, &stored_xml(&room("old@r", "Old"))),
        )?;
        account.open_node(access)?;
        for contact in [BOB_DESK, CAROL_DESK] {
            let nodes = &[NATIVE_NODE, LEGACY_NAMESPACE];
            assert!(account.0.contact_online(contact, nodes)?.is_empty());
        }
        account.publish("a@r", &native("A"))?;
        account.save(&room("b@r", "B"))??;
        account.publish_list(&room("c@r", "C"))??;
        account.retract("c@r")?;
        assert!(account.0.run()?.is_empty(), "{access:?}");
        assert!(account.lists_built()?.is_empty());

        account.0.online(PHONE, WANTED)?;
        account.publish("a@r", &native("A"))?;
        assert_eq!(account.0.run()?, [news(PHONE, "a@r", "A")]);
        account.0.online(DESK, LISTS)?;
        account.publish("a@r", &native("B"))?;
        let expected = [
            news(PHONE, "a@r", "B"),
            list_news(DESK, &listed("a@r", "B")),
        ];
        assert_eq!(account.0.run()?, expected);
    }
    Ok(())
}

#[test]
fn a_list_is_not_built_when_its_reader_left_before() -> TestResult {
    let account = with_reader(None)?;
    account.publish("a@r", &native("A"))?;
    account
        .0
        .presence(DESK, PresenceTransition::Unavailable, &[])?;
    assert!(account.0.run()?.is_empty());
    assert!(account.lists_built()?.is_empty());
    Ok(())
}

#[test]
fn changes_that_wait_together_bring_only_the_newest_list_after_them() -> TestResult {
    let account = with_reader(None)?;
    account.0.online(PHONE, WANTED)?;
    let mut rooms = String::new();
    let mut expected = Vec::new();
    for jid in ["a@r", "b@r", "c@r"] {
        account.publish(jid, &native("A"))?;
        rooms += &listed(jid, "A");
        expected.push(news(PHONE, jid, "A"));
    }
    account.publish_list(&(rooms.clone() + URL))??;
    expected.push(list_news(DESK, &(rooms.clone() + LISTED_URL)).replace(LISTED_URL, URL));
    account.publish("d@r", &native("A"))?;
    rooms += &listed("d@r", "A");
    expected.push(news(PHONE, "d@r", "A"));
    expected.push(list_news(DESK, &(rooms + LISTED_URL)));
    let expected: Vec<_> = expected
        .iter()
        .map(|news| news.replace('\'', "\""))
        .collect();
    assert_eq!(account.0.run()?, expected);
    assert_eq!(account.lists_built()?, [notified("ok") + "1"]);
    Ok(())
}

#[test]
fn a_list_that_waits_before_a_published_one_already_shows_it() -> TestResult {
    let account = with_reader(None)?;
    account.publish("a@r", &native("A"))?;
    let rooms = listed("b@r", "B");
    account.publish_list(&rooms)??;
    let list = list_news(DESK, &rooms);
    assert_eq!(account.0.run()?, [list.clone(), list]);
    Ok(())
}

#[test]
fn many_changes_make_only_one_list_wait() -> TestResult {
    let account = with_reader(None)?;
    for index in 0..30 {
        account.publish("a@r", &native(&index.to_string()))?;
    }
    let work = account.0.next_work().ok_or("missing notifications")?;
    assert!(account.0.next_work().is_none());
    block_on(work(&*account.0.wire))?;
    let list = list_news(DESK, &listed("a@r", "29"));
    assert_eq!(account.0.sent(), [list]);
    assert_eq!(account.lists_built()?, [notified("ok") + "1"]);
    Ok(())
}

#[test]
fn a_list_goes_out_only_if_a_client_could_publish_it() -> TestResult {
    let rooms = |name: &str| listed("a@r", name) + &listed("b@r", "B");
    let limit = stored_xml(&rooms("&lt;A&gt;")).len();
    let account = with_reader(Some(&format!("max_item_bytes = {limit}")))?;
    let listed = |name| list_news(DESK, &rooms(name));
    account.publish("b@r", &native("B"))?;
    account.publish("a@r", &native("A"))?;
    account.publish("b@r", &native("B"))?;
    assert_eq!(account.0.run()?, [listed("A")]);
    account.publish("a@r", &native("&lt;A&gt;"))?;
    account.publish("b@r", &native("B"))?;
    assert_eq!(account.0.run()?, [listed("&lt;A&gt;")]);

    for longer in ["&lt;A&gt;-", &"A".repeat(limit)] {
        account.write(async |transaction| {
            put(transaction, "a@r", &native(longer)).await?;
            Ok(())
        })?;
        account.publish("b@r", &native("B"))?;
        assert!(account.0.run()?.is_empty());
        let read = account.read_node()??;
        assert!(read.contains(longer) && read.contains("b@r"), "{read}");
        assert!(account.0.online(PHONE, LISTS)?.is_empty());
        account
            .0
            .presence(PHONE, PresenceTransition::Unavailable, &[])?;
    }
    let expected = [notified("ok") + "2", notified("limit") + "4"];
    assert_eq!(account.lists_built()?, expected);

    account.publish("a@r", &native("A"))?;
    account.publish("b@r", &native("B"))?;
    assert_eq!(account.0.run()?, [listed("A")]);
    Ok(())
}

#[test]
fn a_list_of_as_many_rooms_as_the_node_holds_goes_out_whole() -> TestResult {
    let account = with_reader(None)?;
    let rooms = |write: fn(&str, &str) -> String| -> String {
        (0..1_024)
            .map(|index| write(&format!("r{index}@r"), "A"))
            .collect()
    };
    account.save(&rooms(room))??;
    assert_eq!(account.0.run()?, [list_news(DESK, &rooms(listed))]);
    Ok(())
}

#[test]
fn the_settings_of_the_legacy_node_count_for_its_list() -> TestResult {
    let account = with_reader(None)?;
    account.publish_list(&room("a@r", "A"))??;
    account.0.run()?;
    account
        .0
        .configure(LEGACY_NAMESPACE, &[("deliver_payloads", "0")])?;
    account.publish("b@r", &native("B"))?;
    let bare =
        format!(r#"{DESK}: <items node="{LEGACY_NAMESPACE}"><item id="{CURRENT}"/></items>"#);
    assert_eq!(account.0.run()?, [bare]);
    account
        .0
        .configure(LEGACY_NAMESPACE, &[("deliver_notifications", "0")])?;
    account.publish("c@r", &native("C"))?;
    assert!(account.0.run()?.is_empty());
    assert!(account.0.online(PHONE, LISTS)?.is_empty());
    assert!(account.lists_built()?.is_empty());
    Ok(())
}

#[test]
fn a_bookmark_that_cannot_be_read_keeps_the_list_back() -> TestResult {
    let account = with_reader(None)?;
    account.write(async |transaction| {
        let mut config = crate::pep::PepOptions::default().profile().defaults;
        config.max_items = crate::pubsub::MaxItems::Max;
        transaction
            .create_pubsub_node(ALICE, NATIVE_NODE, &config.encode(), UNLIMITED)
            .await?;
        put(transaction, "b@r", "<conference").await
    })?;
    account.publish("a@r", &native("A"))?;
    assert!(account.0.run()?.is_empty());
    assert!(account.0.online(PHONE, LISTS)?.is_empty());
    assert_eq!(account.lists_built()?, [notified("failed") + "2"]);
    Ok(())
}

#[test]
fn the_list_of_now_follows_the_end_of_the_published_one() -> TestResult {
    let node = LEGACY_NAMESPACE;
    for (namespace, action, end) in [
        (
            OWNER,
            format!("<purge node='{node}'/>"),
            format!("{DESK}: <purge node=\"{node}\"/>"),
        ),
        (OWNER, format!("<delete node='{node}'/>"), deleted(node)),
        (
            NAMESPACE,
            format!("<retract node='{node}' notify='true'><item id='{CURRENT}'/></retract>"),
            format!("{DESK}: <items node=\"{node}\"><retract id=\"{CURRENT}\"/></items>"),
        ),
    ] {
        for is_sent in [true, false] {
            let account = with_reader(None)?;
            let list = room("a@r", "A") + URL;
            account.publish_list(&list)??;
            let mut expected = vec![list_news(DESK, &list).replace('\'', "\"")];
            if is_sent {
                assert_eq!(account.0.run()?, expected);
                expected.clear();
            }
            account.change_node(namespace, &action)?;
            expected.extend([end.clone(), list_news(DESK, &listed("a@r", "A"))]);
            assert_eq!(account.0.run()?, expected);
            assert_eq!(account.lists_built()?, [notified("ok") + "1"]);
        }
    }
    Ok(())
}

#[test]
fn a_resource_that_comes_online_gets_the_list_of_now_as_the_last_item() -> TestResult {
    let account = Account::new(None)?;
    assert!(account.0.online(DESK, LISTS)?.is_empty());
    account
        .0
        .presence(DESK, PresenceTransition::Unavailable, &[])?;
    let expect = |rooms: &str| -> TestResult {
        assert_eq!(
            account.0.online(DESK, LISTS)?,
            [late(&list_news(DESK, rooms))]
        );
        account
            .0
            .presence(DESK, PresenceTransition::Unavailable, &[])?;
        Ok(())
    };
    account.publish("a@r", &native("A"))?;
    expect(&listed("a@r", "A"))?;
    account.publish_list(&(room("b@r", "B") + URL))??;
    account.publish("c@r", &native("C"))?;
    let rooms = listed("b@r", "B") + &listed("c@r", "C");
    expect(&(rooms.clone() + LISTED_URL))?;
    account.change_node(OWNER, &format!("<delete node='{LEGACY_NAMESPACE}'/>"))?;
    expect(&rooms)?;
    account.change_native(OWNER, "purge", "")?;
    assert!(account.0.online(DESK, LISTS)?.is_empty());
    account
        .0
        .presence(DESK, PresenceTransition::Unavailable, &[])?;

    account.publish_list(&room("a@r", "A"))??;
    account
        .0
        .configure(LEGACY_NAMESPACE, &[("send_last_published_item", "never")])?;
    assert!(account.0.online(DESK, LISTS)?.is_empty());
    assert_eq!(account.lists_built()?, [notified("ok") + "3"]);
    Ok(())
}

#[test]
fn a_subscribed_resource_gets_the_list_of_now_and_then_the_published_ones() -> TestResult {
    let account = Account::new(None)?;
    account.publish_list(&room("a@r", "A"))??;
    account.publish("b@r", &native("B"))?;
    account.0.run()?;
    account.0.follow(LEGACY_NAMESPACE, DESK)?;
    let rooms = listed("a@r", "A") + &listed("b@r", "B");
    assert_eq!(account.0.run()?, [late(&list_news(DESK, &rooms))]);
    account.publish("c@r", &native("C"))?;
    assert!(account.0.run()?.is_empty());
    account.publish_list(&rooms)??;
    assert_eq!(account.0.run()?, [list_news(DESK, &rooms)]);
    Ok(())
}

#[test]
fn a_subscription_does_not_bring_the_list_against_the_settings_of_the_node() -> TestResult {
    let list = late(&list_news(DESK, &listed("a@r", "A")));
    for (setting, on_subscribing) in [("never", vec![]), ("on_sub", vec![list])] {
        let account = Account::new(None)?;
        account.publish_list(&room("a@r", "A"))??;
        let last = [("send_last_published_item", setting)];
        account.0.configure(LEGACY_NAMESPACE, &last)?;
        account.0.run()?;
        account.0.follow(LEGACY_NAMESPACE, DESK)?;
        assert_eq!(account.0.run()?, on_subscribing, "{setting}");
        for wants in [&["other"][..], LISTS, LISTS] {
            let news = account.0.online(DESK, wants)?;
            assert_eq!(news, [""; 0], "{setting} {wants:?}");
            account
                .0
                .presence(DESK, PresenceTransition::Unavailable, &[])?;
        }

        account.0.online(DESK, &["other"])?;
        account.publish_list(&listed("b@r", "B"))??;
        assert_eq!(account.0.run()?, [list_news(DESK, &listed("b@r", "B"))]);
        account
            .0
            .presence(DESK, PresenceTransition::Update, LISTS)?;
        assert_eq!(account.0.run()?, [""; 0], "{setting}");
    }
    Ok(())
}

#[test]
fn the_list_carries_the_time_of_the_last_change_of_either_node() -> TestResult {
    let account = Account::new(None)?;
    let find = || {
        block_on(async {
            let transaction = account.0.storage.begin_read().await?;
            let found = ListItem::find(&key(ALICE)?, &transaction)
                .await
                .map_err(|refusal| format!("{refusal:?}"))?;
            TestResult::Ok(found.map(|found| {
                let item = found.item;
                (item.id, item.publisher, item.published_at)
            }))
        })
    };
    assert_eq!(find()?, None);
    account.publish("a@r", &native("A"))?;
    account.publish_list(&room("a@r", "A"))??;
    for (native_time, list_time, expected) in [
        (20, 10, (CURRENT.into(), PHONE.into(), 20)),
        (20, 30, (CURRENT.into(), DESK.into(), 30)),
    ] {
        account.write(async |transaction| {
            for (node, id, publisher, published_at) in [
                (NATIVE_NODE, "a@r", PHONE, native_time),
                (LEGACY_NAMESPACE, CURRENT, DESK, list_time),
            ] {
                let item = NewPubsubItem {
                    id,
                    publisher,
                    published_at,
                    payload: "<a/>",
                };
                transaction
                    .put_pubsub_item(ALICE, node, item, NonZeroUsize::MAX, UNLIMITED)
                    .await?;
            }
            Ok(())
        })?;
        assert_eq!(find()?, Some(expected));
    }
    Ok(())
}

#[test]
fn a_deleted_account_builds_no_more_of_a_list() -> TestResult {
    let account = with_reader(None)?;
    for index in 0..4 {
        account.publish(&format!("r{index}@rooms.example"), &heavy("A"))?;
    }
    let announce = account.0.next_work().ok_or("missing notifications")?;
    let mut announce = pin!(announce(&*account.0.wire));
    let mut context = std::task::Context::from_waker(Waker::noop());
    PARSED_BYTES.set(0);
    while PARSED_BYTES.get() == 0 {
        assert!(announce.as_mut().poll(&mut context).is_pending());
        std::thread::yield_now();
    }
    let room = PARSED_BYTES.get();

    block_on(async {
        let alice = key(ALICE)?;
        let before = std::sync::Arc::new(account.0.storage.begin_read().await?);
        let mut transaction = account.0.storage.begin_write().await?;
        let handlers = account.0.registry.account_handlers().iter();
        let mut waited = 0;
        for (_, handler) in handlers.filter(|(name, _)| *name == crate::pep::NAME) {
            let before = std::sync::Arc::clone(&before);
            let mut deletion =
                handler.forget_account(&mut transaction, &alice, before, &*account.0.wire);
            if deletion.as_mut().poll(&mut context).is_ready() {
                continue;
            }
            waited += 1;
            PARSED_BYTES.set(0);
            while announce.as_mut().poll(&mut context).is_pending() {
                std::thread::yield_now();
            }
            assert!(deletion.as_mut().poll(&mut context).is_ready());
        }
        assert_eq!(waited, 1);
        assert!(PARSED_BYTES.get() <= room, "more than one other room");
        assert!(account.0.sent().is_empty());
        assert!(account.lists_built()?.is_empty());
        Ok(())
    })
}

#[test]
fn a_long_list_lets_the_other_work_of_the_server_go_on() -> TestResult {
    let account = with_reader(None)?;
    for index in 0..4 {
        account.publish(&format!("r{index}@rooms.example"), &heavy("A"))?;
    }
    let announce = account.0.next_work().ok_or("missing notifications")?;
    let (announced, parsed) = parsed_by_poll(announce(&*account.0.wire));
    announced?;
    let list = list_news(DESK, &numbered(0..4, listed));
    assert_eq!(account.0.sent(), [list]);
    assert!(parsed.len() >= 4, "{parsed:?}");
    assert!(parsed.iter().sum::<usize>() < 4_000, "{parsed:?}");
    Ok(())
}

#[test]
fn a_list_that_cannot_go_out_is_given_up_early() -> TestResult {
    let account = with_reader(None)?;
    let nick = "n".repeat(40_000);
    let payload = format!("<conference xmlns='{NATIVE_NODE}'><nick>{nick}</nick></conference>");
    for index in 0..10 {
        account.publish(&format!("r{index}@rooms.example"), &payload)?;
    }
    let announce = account.0.next_work().ok_or("missing notifications")?;
    let (announced, parsed) = parsed_by_poll(announce(&*account.0.wire));
    announced?;
    assert_eq!(parsed.len(), 2, "two rooms exceed the limit");
    assert_eq!(account.lists_built()?, [notified("limit") + "1"]);
    Ok(())
}

#[test]
fn a_subscribed_resource_that_comes_online_gets_the_changes_after_a_published_list() -> TestResult {
    for setting in ["never", "on_sub", "on_sub_and_presence"] {
        for wanted_first in [LISTS, &["other"]] {
            let account = Account::new(None)?;
            account.publish_list(&room("a@r", "A"))??;
            let last = [("send_last_published_item", setting)];
            account.0.configure(LEGACY_NAMESPACE, &last)?;
            account.0.follow(LEGACY_NAMESPACE, DESK)?;
            account.0.run()?;
            let presence = |transition, wants| account.0.presence(DESK, transition, wants);
            presence(PresenceTransition::Initial, wanted_first)?;
            let request = account.0.next_work().ok_or("missing request")?;
            account.publish_list(&listed("b@r", "B"))??;
            assert_eq!(account.0.run()?, [list_news(DESK, &listed("b@r", "B"))]);

            account.publish("c@r", &native("C"))?;
            block_on(request(&*account.0.wire))?;
            if wanted_first != LISTS {
                assert!(account.0.run()?.is_empty());
                account.publish("c@r", &native("D"))?;
                presence(PresenceTransition::Update, LISTS)?;
            }
            let name = if wanted_first == LISTS { "C" } else { "D" };
            let rooms = listed("b@r", "B") + &listed("c@r", name);
            let list = list_news(DESK, &rooms);
            let mut expected = vec![late(&list)];
            if wanted_first == LISTS {
                expected.insert(0, list);
            }
            assert_eq!(account.0.run()?, expected, "{setting} {wanted_first:?}");
        }
    }
    Ok(())
}

#[test]
fn a_list_that_is_published_while_the_last_items_go_out_is_not_lost() -> TestResult {
    let account = Account::new(None)?;
    account.0.publish("a", "1")??;
    account.publish_list(&room("a@r", "A"))??;
    account.0.follow(LEGACY_NAMESPACE, DESK)?;
    account.0.run()?;
    let wants = &["a", LEGACY_NAMESPACE];
    account
        .0
        .presence(DESK, PresenceTransition::Initial, wants)?;
    let request = account.0.next_work().ok_or("missing request")?;
    account.publish_list(&room("b@r", "B"))??;
    account.0.run()?;
    block_on(request(&*account.0.wire))?;
    let walk = account.0.next_work().ok_or("missing catch-up")?;
    account.0.while_sending(walk, || {
        account.publish_list(&listed("c@r", "C"))??;
        Ok(())
    })?;
    let newest = list_news(DESK, &listed("c@r", "C"));
    assert!(account.0.run()?.ends_with(&[newest.clone(), late(&newest)]));
    Ok(())
}

#[test]
fn the_newest_list_follows_a_waiting_one_to_a_session_that_came_back() -> TestResult {
    let changes: [fn(&Account) -> TestResult; 2] = [
        |account| account.publish("c@r", &native("C")),
        |account| {
            account.publish_list(&listed("c@r", "C"))??;
            Ok(())
        },
    ];
    let both = listed("b@r", "B") + &listed("c@r", "C");
    let newest = [both, listed("c@r", "C")].map(|rooms| list_news(DESK, &rooms));
    let [with_both, with_one] = newest.each_ref();
    // Only the change of the list itself holds back the last one.
    let expected = [
        [late(with_both), with_both.clone()],
        [with_one.clone(), late(with_one)],
    ];
    for (change, expected) in changes.into_iter().zip(expected) {
        let account = with_reader(None)?;
        account.publish_list(&listed("b@r", "B"))??;
        let notify = account.0.next_work().ok_or("missing notification")?;
        let presence = |transition, wants| account.0.presence(DESK, transition, wants);
        presence(PresenceTransition::Unavailable, &[])?;
        presence(PresenceTransition::Initial, LISTS)?;
        change(&account)?;
        assert_eq!(account.0.run()?, [""; 0]);
        block_on(notify(&*account.0.wire))?;
        let sent = account.0.sent();
        assert_eq!(sent[0], list_news(DESK, &listed("b@r", "B")));
        assert_eq!(sent[1..], expected);
    }
    Ok(())
}
