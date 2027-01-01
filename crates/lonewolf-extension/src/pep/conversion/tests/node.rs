// SPDX-License-Identifier: Apache-2.0

use futures_util::FutureExt;

use super::*;
use crate::discovery::Discovery;
use crate::iq::{IqRequest, PreparedSet};
use crate::pep::tests::{NoRouting, parse};
use crate::pubsub::ERRORS_NAMESPACE;

/// The item where clients keep their list.
pub(super) const CURRENT: &str = "current";

fn publish_of(id: &str, payload: &str) -> String {
    format!("<publish node='{LEGACY_NAMESPACE}'><item id='{id}'>{payload}</item></publish>")
}

/// The notification of a list.
pub(super) fn list_news(to: &str, rooms: &str) -> String {
    let list = stored_xml(rooms);
    format!(r#"{to}: <items node="{LEGACY_NAMESPACE}"><item id="{CURRENT}">{list}</item></items>"#)
}

impl Account {
    pub(super) fn publish_list(&self, rooms: &str) -> TestResult<Result<String, Refused>> {
        self.publish_list_while(rooms, async || Ok(()))
    }

    /// Publishes a list, with `meanwhile` right before the write transaction opens.
    pub(super) fn publish_list_while(
        &self,
        rooms: &str,
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<String, Refused>> {
        block_on(self.send_while(DESK, &publish_of(CURRENT, &list(rooms)), meanwhile))
    }

    async fn send_while(
        &self,
        sender: &str,
        actions: &str,
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<String, Refused>> {
        let (registry, kind) = (&self.0.registry, IqRequestType::Set);
        let query = ["pubsub", NAMESPACE];
        self.request_while(registry, kind, [sender, ALICE], query, actions, meanwhile)
            .await
    }

    /// Asks for items of the legacy node and returns what the reply holds.
    fn items_as(&self, sender: &str, items: &str) -> TestResult<Result<String, Refused>> {
        let (registry, kind) = (&self.0.registry, IqRequestType::Get);
        let query = ["pubsub", NAMESPACE];
        let request = self.request(registry, kind, [sender, ALICE], query, items);
        let (start, end) = (format!(r#"<pubsub xmlns="{NAMESPACE}">"#), "</pubsub>");
        Ok(block_on(request)?.map(|reply| {
            let content = reply.strip_prefix(&start);
            let content = content.and_then(|reply| reply.strip_suffix(end));
            content.unwrap_or(&reply).to_owned()
        }))
    }

    pub(super) fn read_node(&self) -> TestResult<Result<String, Refused>> {
        self.items_as(DESK, &format!("<items node='{LEGACY_NAMESPACE}'/>"))
    }

    pub(super) fn change_node(&self, namespace: &str, action: &str) -> TestResult {
        self.0.set_in(namespace, PHONE, action)??;
        Ok(())
    }

    fn legacy(&self) -> TestResult<Vec<(String, String)>> {
        self.items(LEGACY_NAMESPACE)
    }
}

#[test]
fn a_published_list_changes_only_the_rooms_that_differ() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.0.online(DESK, &[LEGACY_NAMESPACE])?;
    let rooms = [listed("a@r", "A"), listed("b@r", "B"), LISTED_URL.into()].concat();
    assert_eq!(
        account.publish_list(&rooms)??,
        format!(
            r#"<pubsub xmlns="{NAMESPACE}"><publish node="{LEGACY_NAMESPACE}"><item id="{CURRENT}"/></publish></pubsub>"#
        )
    );
    assert_eq!(
        account.0.run()?,
        [
            list_news(DESK, &rooms),
            news(PHONE, "a@r", "A"),
            news(PHONE, "b@r", "B"),
        ]
    );
    let native_rooms = [("a@r".into(), native("A")), ("b@r".into(), native("B"))];
    assert_eq!(account.native()?, native_rooms);
    assert_eq!(account.legacy()?, [(CURRENT.into(), stored_xml(&rooms))]);
    assert_eq!(account.stored()?, None);

    account.publish_list(&rooms)??;
    assert_eq!(account.0.run()?, [list_news(DESK, &rooms)]);
    assert_eq!(account.native()?, native_rooms);

    account
        .0
        .set_in(NAMESPACE, PHONE, &extended("b@r", "B"))??;
    account.0.run()?;
    let changed = listed("b@r", "Renamed") + &listed("c@r", "C");
    account.publish_list(&changed)??;
    let renamed = format!(
        r#"<conference xmlns="{NATIVE_NODE}" name="Renamed" xml:lang="" xml:space="default"><extensions><note xmlns="urn:n"/></extensions></conference>"#
    );
    assert_eq!(
        account.0.run()?,
        [
            list_news(DESK, &changed),
            format!(r#"{PHONE}: <items node="{NATIVE_NODE}"><retract id="a@r"/></items>"#),
            format!(
                r#"{PHONE}: <items node="{NATIVE_NODE}"><item id="b@r">{renamed}</item></items>"#
            ),
            news(PHONE, "c@r", "C"),
        ]
    );
    assert_eq!(
        account.samples()?,
        [
            r#"legacy_requests_total{method="legacy_node",operation="write",outcome="ok"} 3"#,
            r#"legacy_requests_total{method="legacy_node",operation="notify",outcome="ok"} 1"#,
            r#"changes_total{source="legacy_node",change="added"} 3"#,
            r#"changes_total{source="legacy_node",change="replaced"} 1"#,
            r#"changes_total{source="legacy_node",change="removed"} 1"#,
            r#"changes_total{source="legacy_node",change="unchanged"} 2"#,
        ]
    );
    Ok(())
}

#[test]
fn an_empty_published_list_removes_every_bookmark() -> TestResult {
    let account = Account::new(None)?;
    account.publish("a@r", &native("A"))?;
    account.publish_list("")??;
    assert!(account.native()?.is_empty());
    assert_eq!(account.legacy()?.len(), 1);
    Ok(())
}

#[test]
fn a_published_list_that_is_refused_changes_nothing() -> TestResult {
    let long = format!("{}@rooms.example", "r".repeat(MAX_PUBSUB_ITEM_ID_BYTES));
    let rooms = |rooms: &str| publish_of(CURRENT, &list(&(room("a@r", "Renamed") + rooms)));
    let with_options = |field: &str, value: &str| {
        let form = format!(
            "<publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{NAMESPACE}#publish-options</value></field><field var='pubsub#{field}'><value>{value}</value></field></x></publish-options>"
        );
        rooms("") + &form
    };
    let (invalid, limit) = (Some("invalid"), Some("limit"));
    let cases = [
        (
            "",
            publish_of(CURRENT, "<tune xmlns='urn:t'/>"),
            "bad-request",
            invalid,
        ),
        (
            "",
            publish_of(CURRENT, "<storage xmlns='urn:t'/>"),
            "bad-request",
            invalid,
        ),
        (
            "",
            rooms("<conference name='no address'/>"),
            "bad-request",
            invalid,
        ),
        (
            "max_items = 3",
            rooms(&numbered(0..4, room)),
            "resource-constraint",
            limit,
        ),
        (
            "max_item_bytes = 400",
            publish_of(CURRENT, &list(&room("a@r", &"n".repeat(150)))),
            "resource-constraint",
            limit,
        ),
        (
            "max_item_bytes = 400",
            rooms(&room("b@r", &"n".repeat(300))),
            "not-acceptable",
            limit,
        ),
        (
            "max_bytes = 1400",
            rooms(&numbered(0..4, room)),
            "resource-constraint",
            limit,
        ),
        ("", rooms(&room(&long, "A")), "resource-constraint", limit),
        (
            "",
            with_options("max_items", "7"),
            "conflict",
            Some("failed"),
        ),
        (
            "",
            with_options("access_model", "open"),
            "not-acceptable",
            None,
        ),
    ];
    for (options, publish, condition, outcome) in cases {
        for was_open in [true, false] {
            let account = Account::new(Some(options))?;
            account.0.online(PHONE, &[NATIVE_NODE, LEGACY_NAMESPACE])?;
            // Alone, the new name of this room fits an item.
            let extensions = format!(
                "<extensions><n xmlns='urn:n'>{}</n></extensions>",
                "t".repeat(150)
            );
            let extended =
                format!("<conference xmlns='{NATIVE_NODE}' name='A'>{extensions}</conference>");
            account.publish("a@r", &extended)?;
            if was_open {
                let stored = stored_xml(&room("old@r", "Old"));
                account.open(LEGACY_NAMESPACE, AccessModel::Presence, (CURRENT, &stored))?;
            } else {
                account.publish_list(&room("a@r", "A"))??;
            }
            account.0.run()?;
            let before = account.kept()?;

            let refused = block_on(account.send_while(DESK, &publish, async || Ok(())))?;
            assert_eq!(refused, Err(Refused(condition)), "{options} {publish}");
            assert!(account.0.run()?.is_empty());
            assert_eq!(account.kept()?, before);
            assert_eq!(
                account.config_of(LEGACY_NAMESPACE)?.access == AccessModel::Whitelist,
                !was_open
            );
            let counted = account.samples()?.into_iter().find(|sample| {
                sample.contains(r#"operation="write""#) && !sample.contains(r#"outcome="ok""#)
            });
            let expected = outcome.map(|outcome| {
                format!(
                    r#"legacy_requests_total{{method="legacy_node",operation="write",outcome="{outcome}"}} 1"#
                )
            });
            assert_eq!(counted, expected);
        }
    }
    Ok(())
}

#[test]
fn another_payload_is_refused_as_an_invalid_one() -> TestResult {
    let error = HandlerError::from(ListFault::NotAList).stanza_error();
    let condition = error.application.ok_or("missing condition")?;
    assert_eq!(
        (condition.name, condition.namespace),
        ("invalid-payload", ERRORS_NAMESPACE)
    );
    Ok(())
}

#[test]
fn another_payload_is_refused_while_a_list_is_being_saved() -> TestResult {
    let account = Account::new(None)?;
    let publish = publish_of(CURRENT, &native("A"));
    account.save_while(&room("a@r", "A"), async || {
        let mut refused = pin!(account.send_while(PHONE, &publish, no_write));
        for _ in 0..1_000 {
            if let Some(refused) = refused.as_mut().now_or_never() {
                assert_eq!(refused?, Err(Refused("bad-request")));
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        Err("the payload waits for its turn".into())
    })??;
    assert_eq!(account.native_ids()?, ["a@r"]);
    Ok(())
}

#[test]
fn a_published_list_is_refused_before_a_stored_room_is_read() -> TestResult {
    let options = "max_items = 4\nmax_item_bytes = 1000";
    let long = format!("{}@r", "r".repeat(MAX_PUBSUB_ITEM_ID_BYTES));
    for payload in [
        "<tune xmlns='urn:t'/>",
        &list("<conference name='no address'/>"),
        &list(&room(&long, "A")),
        &list(&numbered(0..5, room)),
        &list(&room("b@r", &"n".repeat(1_000))),
        &list(&room("b@r", &"\"".repeat(200))),
    ] {
        let account = Account::new(Some(options))?;
        account.publish("a@r", &native("A"))?;
        PARSED_BYTES.set(0);
        let publish = publish_of(CURRENT, payload);
        assert!(block_on(account.send_while(DESK, &publish, no_write))?.is_err());
        assert_eq!(PARSED_BYTES.get(), 0);
    }
    Ok(())
}

#[test]
fn a_list_that_waited_ends_like_one_that_came_later_whatever_happened_to_its_node() -> TestResult {
    const OWNER: &str = OWNER_NAMESPACE;
    let node = format!("node='{LEGACY_NAMESPACE}'");
    let form = |form_type: &str, field: &str, value: &str| {
        format!(
            "<x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{NAMESPACE}#{form_type}</value></field><field var='pubsub#{field}'><value>{value}</value></field></x>"
        )
    };
    let configured = |value| {
        let form = form("node_config", "send_last_published_item", value);
        format!("<configure {node}>{form}</configure>")
    };
    let meanwhile = [
        (OWNER, format!("<delete {node}/>")),
        (OWNER, format!("<purge {node}/>")),
        (
            NAMESPACE,
            format!("<retract {node}><item id='{CURRENT}'/></retract>"),
        ),
        (OWNER, configured("on_sub")),
        (OWNER, configured("never")),
    ];
    let options = form("publish-options", "send_last_published_item", "never");
    let publish = publish_of(CURRENT, &list(&room("b@r", "B")))
        + &format!("<publish-options>{options}</publish-options>");
    let mut refused = 0;
    for (namespace, action) in &meanwhile {
        let make = || -> TestResult<Account> {
            let account = Account::new(None)?;
            account.publish_list(&room("a@r", "A"))??;
            account
                .0
                .configure(LEGACY_NAMESPACE, &[("send_last_published_item", "never")])?;
            Ok(account)
        };
        let change = async |account: &Account| -> TestResult {
            let (registry, query) = (&account.0.registry, ["pubsub", *namespace]);
            account
                .request(registry, IqRequestType::Set, [PHONE, ALICE], query, action)
                .await??;
            Ok(())
        };
        let (waited, later) = (make()?, make()?);
        let during = async || change(&waited).await;
        let published = block_on(waited.send_while(DESK, &publish, during))?;
        block_on(change(&later))?;
        let expected = block_on(later.send_while(DESK, &publish, async || Ok(())))?;
        assert_eq!(published, expected, "{action}");
        assert_eq!(waited.kept()?, later.kept()?, "{action}");
        refused += usize::from(published.is_err());
    }
    assert_eq!(refused, 1);
    Ok(())
}

#[test]
fn a_list_of_a_deleted_account_is_not_stored() -> TestResult {
    let account = Account::new(None)?;
    let published = account.publish_list_while(&room("a@r", "A"), async || {
        let mut transaction = account.0.storage.begin_write().await?;
        transaction.delete_account(&key(ALICE)?).await?;
        transaction.commit().await?;
        Ok(())
    })?;
    assert_eq!(published, Err(Refused("service-unavailable")));
    assert_eq!(account.native()?, []);
    assert_eq!(account.legacy()?, []);

    let published = account.publish_list_while(&room("a@r", "A"), no_write)?;
    assert_eq!(published, Err(Refused("service-unavailable")));
    Ok(())
}

#[test]
fn a_contact_never_hears_of_a_published_list_and_cannot_publish_one() -> TestResult {
    for access in [AccessModel::Presence, AccessModel::Open] {
        let account = Account::new(None)?;
        account.0.wire.bound.borrow_mut().push(CAROL_DESK);
        let old = stored_xml(&room("old@r", "Old"));
        account.open(LEGACY_NAMESPACE, access, (CURRENT, &old))?;
        account.open_node(access)?;
        for contact in [BOB_DESK, CAROL_DESK] {
            let seen = account
                .0
                .contact_online(contact, &[NATIVE_NODE, LEGACY_NAMESPACE])?;
            assert_eq!(seen, [""; 0]);
        }
        let publish = publish_of(CURRENT, &list(&room("a@r", "A")));
        for contact in [BOB_DESK, CAROL_DESK] {
            let refused = block_on(account.send_while(contact, &publish, async || Ok(())))?;
            assert_eq!(refused, Err(Refused("forbidden")));
        }
        assert_eq!(account.legacy()?, [(CURRENT.into(), old)]);

        account.publish_list(&room("a@r", "A"))??;
        assert_eq!(account.0.run()?, [""; 0], "{access:?}");
        for node in [NATIVE_NODE, LEGACY_NAMESPACE] {
            assert_eq!(account.config_of(node)?.access, AccessModel::Whitelist);
            assert_eq!(account.config_of(node)?.title, "Rooms");
            assert_eq!(account.0.followers(node)?, [""; 0]);
        }
    }
    Ok(())
}

#[test]
fn the_lists_of_an_account_are_saved_in_turns_whatever_their_method() -> TestResult {
    use Method::{LegacyNode, PrivateXml};
    let list = |name| numbered(0..3, room).replace("'A'", name);
    for [first, second] in [[PrivateXml, LegacyNode], [LegacyNode, PrivateXml]] {
        let account = Account::new(None)?;
        let (registry, kind) = (&account.0.registry, IqRequestType::Set);
        let later = super::list(&list("'C'"));
        let publish = publish_of(CURRENT, &later);
        let mut later = pin!(async {
            match second {
                PrivateXml => {
                    let query = ["query", PRIVATE];
                    account
                        .request(registry, kind, [PHONE, ALICE], query, &later)
                        .await
                }
                LegacyNode => account.send_while(PHONE, &publish, async || Ok(())).await,
            }
        });
        account.save_by(first, &list("'B'"), async || {
            // Without turns, the later one ends within these polls.
            for _ in 0..100 {
                std::thread::sleep(Duration::from_millis(1));
                assert!(later.as_mut().now_or_never().is_none());
            }
            Ok(())
        })??;
        assert_eq!(account.native()?[0].1, native("B"));
        block_on(later)??;
        let rooms = account.native()?;
        assert_eq!(rooms.len(), 3);
        assert!(rooms.iter().all(|(_, room)| *room == native("C")));
    }
    Ok(())
}

#[test]
fn a_published_list_keeps_its_turn_until_the_commit() -> TestResult {
    let account = Account::new(None)?;
    let handler = (account.0.registry.iq())
        .find(IqScope::Account, IqRequestType::Set, NAMESPACE, "pubsub")
        .ok_or("missing route")?;
    let storage = &account.0.storage;
    let mut identities = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
    let sender = Jid::parse_in(DESK, &mut identities)?;
    let discovery = Discovery::default();
    let mut response = Arena::try_new(Default::default())?;
    let first = publish_of(CURRENT, &list(&room("a@r", "A")));
    let next = publish_of(CURRENT, &list(&room("b@r", "B")));
    block_on(async {
        let payload = parse(&format!("<pubsub xmlns='{NAMESPACE}'>{first}</pubsub>")).await?;
        let sender = sender.resolve(&identities)?;
        let request = IqRequest {
            sender,
            target: sender.bare(),
            discovery: &discovery,
            sessions: &*account.0.wire,
            requester: None,
            lang: None,
            space: None,
            received_at: std::time::SystemTime::UNIX_EPOCH,
            payload: payload.value().resolve(payload.arena())?,
        };
        let prepared = handler.prepare_set(request, storage, &NoRouting, &mut response);
        let Ok(PreparedSet::Planned(first)) = prepared.await else {
            return Err("nothing to save".into());
        };
        let mut transaction = storage.begin_write().await?;
        let reply = first.apply(&mut transaction, &NoRouting, &mut response);
        let reply = reply.await.map_err(|error| format!("{error:?}"))?;

        let is_prepared = std::cell::Cell::new(false);
        let mut next = pin!(account.send_while(PHONE, &next, async || {
            is_prepared.set(true);
            Ok(())
        }));
        // Without the turn, the next publish is prepared within these polls.
        for _ in 0..100 {
            std::thread::sleep(Duration::from_millis(1));
            assert!(next.as_mut().now_or_never().is_none());
            assert!(!is_prepared.get());
        }
        transaction.commit().await?;
        drop(reply);
        next.await??;
        assert!(is_prepared.get());
        TestResult::Ok(())
    })?;
    assert_eq!(account.native_ids()?, ["b@r"]);
    Ok(())
}

/// The answer to a request for items, with one item for each list.
fn shown(items: &[(&str, &str)]) -> String {
    let items: String = items
        .iter()
        .map(|(id, list)| format!(r#"<item id="{id}">{list}</item>"#))
        .collect();
    format!(r#"<items node="{LEGACY_NAMESPACE}">{items}</items>"#)
}

fn no_items() -> String {
    format!(r#"<items node="{LEGACY_NAMESPACE}"/>"#)
}

/// A list as a client reads it.
pub(super) fn bare_list(rooms: &str) -> String {
    format!(r#"<storage xmlns="{LEGACY_NAMESPACE}">{rooms}</storage>"#)
}

#[test]
fn an_account_that_published_no_list_reads_its_native_rooms_as_one() -> TestResult {
    let account = Account::new(None)?;
    let missing = Err(Refused("item-not-found"));
    assert_eq!(account.read_node()?, missing);
    account.publish("a@r", &native("A"))?;
    account.publish("b@r", &native("B"))?;

    let list = bare_list(&(listed("a@r", "A") + &listed("b@r", "B")));
    let only = shown(&[(CURRENT, &list)]);
    assert_eq!(account.read_node()??, only);
    let ask = |attributes: &str, ids: &str, after: &str| {
        let items = format!("<items node='{LEGACY_NAMESPACE}'{attributes}>{ids}</items>{after}");
        account.items_as(DESK, &items)
    };
    let current = format!("<item id='{CURRENT}'/>");
    assert_eq!(ask(" max_items='1'", "", "")??, only);
    assert_eq!(ask("", &current, "")??, only);
    assert_eq!(ask("", &format!("<item id='x'/>{current}"), "")??, only);
    assert_eq!(ask("", "<item id='x'/>", "")?, missing);
    let paged = |set: &str| {
        let set = format!("<set xmlns='http://jabber.org/protocol/rsm'>{set}</set>");
        ask("", "", &set)
    };
    let all = paged("<max>5</max>")??;
    assert!(all.starts_with(&only), "{all}");
    assert!(
        all.ends_with(r#"<first index="0">0</first><last>0</last><count>1</count></set>"#),
        "{all}"
    );
    let none = paged("<max>5</max><before>0</before>")??;
    assert!(none.starts_with(&no_items()), "{none}");
    let counted = paged("<max>0</max>")??;
    assert!(
        counted.contains("<count>1</count>") && !counted.contains("storage xmlns"),
        "{counted}"
    );

    assert_eq!(account.legacy()?, []);
    let samples = account.samples()?;
    assert_eq!(
        samples,
        [r#"legacy_requests_total{method="legacy_node",operation="read",outcome="ok"} 5"#]
    );
    Ok(())
}

#[test]
fn a_read_of_the_node_shows_the_native_rooms_and_the_other_entries_that_it_stored() -> TestResult {
    const OWNER: &str = OWNER_NAMESPACE;
    let account = Account::new(None)?;
    account.publish_list(&(URL.to_owned() + &room("a@r", "A") + "<note xmlns='urn:n'/>"))??;
    let stored = account.legacy()?;
    account.publish("b@r", &native("B"))?;
    account.publish("a@r", &native("Renamed"))?;
    let others = LISTED_URL.to_owned() + r#"<note xmlns="urn:n"/>"#;
    let rooms = listed("b@r", "B") + &listed("a@r", "Renamed");
    let list = bare_list(&(rooms.clone() + &others));
    assert_eq!(account.read_node()??, shown(&[(CURRENT, &list)]));
    assert_eq!(account.legacy()?, stored);
    assert_eq!(account.read()??, view(&rooms));

    account.save(&(room("c@r", "C") + "<url name='Other' url='https://other.example/'/>"))??;
    let list = bare_list(&(listed("c@r", "C") + &others));
    assert_eq!(account.read_node()??, shown(&[(CURRENT, &list)]));

    let node = format!("node='{LEGACY_NAMESPACE}'");
    let native_rooms = shown(&[(CURRENT, &bare_list(&listed("c@r", "C")))]);
    for (namespace, removal) in [
        (
            NAMESPACE,
            format!("<retract {node}><item id='{CURRENT}'/></retract>"),
        ),
        (OWNER, format!("<purge {node}/>")),
        (OWNER, format!("<delete {node}/>")),
    ] {
        account.publish_list(&(room("c@r", "C") + URL))??;
        account.change_node(namespace, &removal)?;
        assert_eq!(account.native()?, [("c@r".into(), native("C"))]);
        assert_eq!(account.read_node()??, native_rooms, "{removal}");
    }
    account.publish_list(&(room("c@r", "C") + URL))??;
    account.0.take_down(LEGACY_NAMESPACE)?;
    assert_eq!(account.read_node()??, native_rooms);
    account.0.take_down(NATIVE_NODE)?;
    assert_eq!(account.read_node()?, Err(Refused("item-not-found")));
    account.change_node(NAMESPACE, &format!("<create {node}/>"))?;
    assert_eq!(account.read_node()??, no_items());
    Ok(())
}

#[test]
fn only_the_newest_item_of_the_node_shows_the_native_rooms() -> TestResult {
    let account = Account::new(None)?;
    account.publish("a@r", &native("A"))?;
    let old = stored_xml(&room("old@r", "Old"));
    let current = stored_xml(LISTED_URL);
    account.open(LEGACY_NAMESPACE, AccessModel::Whitelist, ("x", &old))?;
    account.write(async |transaction| {
        put_in(transaction, LEGACY_NAMESPACE, CURRENT, &current).await
    })?;

    let old = old.replace('\'', "\"");
    let list = bare_list(&(listed("a@r", "A") + LISTED_URL));
    assert_eq!(
        account.read_node()??,
        shown(&[("x", &old), (CURRENT, &list)])
    );
    let ask = |ids: &[&str]| {
        let ids: String = ids.iter().map(|id| format!("<item id='{id}'/>")).collect();
        account.items_as(
            DESK,
            &format!("<items node='{LEGACY_NAMESPACE}'>{ids}</items>"),
        )
    };
    assert_eq!(ask(&[CURRENT])??, shown(&[(CURRENT, &list)]));
    let samples = account.samples()?;
    assert_eq!(ask(&["x"])??, shown(&[("x", &old)]));
    assert_eq!(account.samples()?, samples);
    Ok(())
}

#[test]
fn a_read_of_the_node_shows_no_room_that_only_the_stored_list_has() -> TestResult {
    let account = Account::new(None)?;
    let stored = stored_xml(
        &(room("a@r", "Stored") + URL + "<conference name='no address'/>" + &room("b@r", "B")),
    );
    account.open(LEGACY_NAMESPACE, AccessModel::Whitelist, ("x", &stored))?;
    let shows = |rooms: &str| -> TestResult {
        let list = bare_list(&(rooms.to_owned() + LISTED_URL));
        assert_eq!(account.read_node()??, shown(&[("x", &list)]));
        Ok(())
    };
    shows("")?;
    account.publish("a@r", &native("Native"))?;
    shows(&listed("a@r", "Native"))?;
    assert_eq!(account.native_ids()?, ["a@r"]);
    assert_eq!(account.legacy()?, [("x".into(), stored)]);
    Ok(())
}

#[test]
fn a_read_of_the_node_is_never_a_part_of_the_bookmarks_when_one_cannot_be_read() -> TestResult {
    let failure = Err(Refused("internal-server-error"));
    let account = Account::new(None)?;
    account.publish("a@r", &native("A"))?;
    account.write(async |transaction| put(transaction, "b@r", "<conference").await)?;
    assert_eq!(account.read_node()?, failure);
    let before = account.kept()?;
    assert_eq!(account.publish_list(&room("a@r", "Renamed"))?, failure);
    assert_eq!(account.kept()?, before);
    Ok(())
}

#[test]
fn a_contact_reads_no_list_and_learns_nothing_of_it() -> TestResult {
    let account = Account::new(None)?;
    account.publish("a@r", &native("A"))?;
    let items = |node: &str| format!("<items node='{node}'/>");
    for contact in [BOB_DESK, CAROL_DESK] {
        let missing = account.items_as(contact, &items("missing"))?;
        assert_eq!(missing, Err(Refused("item-not-found")));
        assert_eq!(
            account.items_as(contact, &items(LEGACY_NAMESPACE))?,
            missing
        );
    }
    for access in [
        AccessModel::Open,
        AccessModel::Presence,
        AccessModel::Whitelist,
    ] {
        let account = Account::new(None)?;
        account.publish("a@r", &native("A"))?;
        let stored = stored_xml(&room("old@r", "Old"));
        account.open(LEGACY_NAMESPACE, access, (CURRENT, &stored))?;
        for contact in [BOB_DESK, CAROL_DESK] {
            let closed = Err(Refused("not-allowed"));
            assert_eq!(account.items_as(contact, &items(LEGACY_NAMESPACE))?, closed);
        }
        assert!(account.samples()?.is_empty());
        let list = bare_list(&listed("a@r", "A"));
        assert_eq!(account.read_node()??, shown(&[(CURRENT, &list)]));
    }
    Ok(())
}

#[test]
fn an_item_that_is_no_list_hides_no_bookmark_and_can_be_replaced() -> TestResult {
    for other in [
        "<storage",
        &native("Other"),
        &stored_xml("").replace("bookmarks", "notes"),
    ] {
        let account = Account::new(None)?;
        account.publish("a@r", &native("A"))?;
        account.open(LEGACY_NAMESPACE, AccessModel::Presence, (CURRENT, other))?;
        let list = bare_list(&listed("a@r", "A"));
        assert_eq!(account.read_node()??, shown(&[(CURRENT, &list)]));
        assert_eq!(account.legacy()?, [(CURRENT.into(), other.into())]);

        let rooms = listed("b@r", "B");
        account.publish_list(&rooms)??;
        assert_eq!(account.native_ids()?, ["b@r"]);
        assert_eq!(account.legacy()?, [(CURRENT.into(), stored_xml(&rooms))]);
    }
    Ok(())
}
