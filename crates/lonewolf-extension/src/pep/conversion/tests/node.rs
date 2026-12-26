// SPDX-License-Identifier: Apache-2.0

use futures_util::FutureExt;

use super::*;
use crate::pubsub::ERRORS_NAMESPACE;

/// The item where clients keep their list.
const CURRENT: &str = "current";

fn publish_of(id: &str, payload: &str) -> String {
    format!("<publish node='{LEGACY_NAMESPACE}'><item id='{id}'>{payload}</item></publish>")
}

/// The notification of a list that a client published.
fn list_news(to: &str, rooms: &str) -> String {
    let list = stored_xml(rooms);
    format!(r#"{to}: <items node="{LEGACY_NAMESPACE}"><item id="{CURRENT}">{list}</item></items>"#)
}

impl Account {
    fn publish_list(&self, rooms: &str) -> TestResult<Result<String, Refused>> {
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
    assert_eq!(account.marks()?, [false, true]);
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
        for is_marked in [false, true] {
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
            if is_marked {
                account.publish_list(&room("a@r", "A"))??;
            } else {
                let stored = stored_xml(&room("old@r", "Old"));
                account.open(LEGACY_NAMESPACE, AccessModel::Presence, (CURRENT, &stored))?;
            }
            account.0.run()?;
            let before = account.kept()?;

            let refused = block_on(account.send_while(DESK, &publish, async || Ok(())))?;
            assert_eq!(refused, Err(Refused(condition)), "{options} {publish}");
            assert!(account.0.run()?.is_empty());
            assert_eq!(account.kept()?, before);
            assert_eq!(
                account.config_of(LEGACY_NAMESPACE)?.access == AccessModel::Whitelist,
                is_marked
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
    let list = |name| numbered(0..3, room).replace("'A'", name);
    for [first, second] in [SOURCES, [SOURCES[1], SOURCES[0]]] {
        let account = Account::new(None)?;
        let (registry, kind) = (&account.0.registry, IqRequestType::Set);
        let later = super::list(&list("'C'"));
        let publish = publish_of(CURRENT, &later);
        let mut later = pin!(async {
            match second {
                BookmarkSource::PrivateXml => {
                    let query = ["query", PRIVATE];
                    account
                        .request(registry, kind, [PHONE, ALICE], query, &later)
                        .await
                }
                BookmarkSource::LegacyNode => {
                    account.send_while(PHONE, &publish, async || Ok(())).await
                }
            }
        });
        account.save_by(first, &list("'B'"), async || {
            for _ in 0..20 {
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
