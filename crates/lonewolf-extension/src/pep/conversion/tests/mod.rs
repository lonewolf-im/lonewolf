// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::task::{Poll, Waker};
use std::time::Duration;

use futures_executor::block_on;
use futures_util::future::join_all;
use lonewolf_storage::account::AccountWrites;
use lonewolf_storage::private::{PrivateXmlChange, PrivateXmlQuota, PrivateXmlWrites};
use lonewolf_storage::pubsub::{NewPubsubItem, PubsubQuota, PubsubReads, PubsubWrites};
use lonewolf_storage::{RedbStorage, WriteTransaction};
use lonewolf_xmpp::jid::Jid;
use proptest::prelude::*;

use super::*;
use crate::bookmarks::{COMPAT_FEATURE, COMPAT_PEP_FEATURE};
use crate::discovery::DiscoScope;
use crate::iq::{IqRequestType, IqScope};
use crate::observer::{SessionChange, SessionEvent};
use crate::pep::notify::tests::{Harness, Refused};
use crate::pep::stored_nodes;
use crate::pep::tests::{TestRegistry, exchange_while, key};
use crate::presence::PresenceTransition;
use crate::private::NAMESPACE as PRIVATE;
use crate::pubsub::{AccessModel, NAMESPACE, NodeConfig, OWNER_NAMESPACE, PARSED_BYTES};
use crate::{Extensions, HostSelection};

mod node;
mod notify;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const ALICE: &str = "alice@example.com";
const DESK: &str = "alice@example.com/desk";
const PHONE: &str = "alice@example.com/phone";
const BOB_DESK: &str = "bob@remote.example/desk";
const CAROL_DESK: &str = "carol@example.com/desk";
const WANTED: &[&str] = &[NATIVE_NODE];
const URL: &str = "<url name='Folger' url='https://folger.edu/'/>";
const LISTED_URL: &str = r#"<url name="Folger" url="https://folger.edu/"/>"#;

const SOURCES: [BookmarkSource; 2] = [BookmarkSource::PrivateXml, BookmarkSource::LegacyNode];

struct Account(Harness);

/// For a request that must not open a write transaction.
async fn no_write() -> TestResult {
    Err("opened a write transaction".into())
}

fn room(jid: &str, name: &str) -> String {
    format!("<conference jid='{jid}' name='{name}'/>")
}

/// The same room in the list that a client reads.
fn listed(jid: &str, name: &str) -> String {
    format!(r#"<conference name="{name}" jid="{jid}"/>"#)
}

/// The same room as the payload of its native item.
fn native(name: &str) -> String {
    format!(r#"<conference xmlns="{NATIVE_NODE}" name="{name}" xml:lang="" xml:space="default"/>"#)
}

fn list(rooms: &str) -> String {
    format!("<storage xmlns='{LEGACY_NAMESPACE}'>{rooms}</storage>")
}

fn view(rooms: &str) -> String {
    let list = match rooms {
        "" => format!(r#"<storage xmlns="{LEGACY_NAMESPACE}"/>"#),
        rooms => format!(r#"<storage xmlns="{LEGACY_NAMESPACE}">{rooms}</storage>"#),
    };
    format!(r#"<query xmlns="{PRIVATE}">{list}</query>"#)
}

fn numbered(rooms: std::ops::Range<usize>, write: fn(&str, &str) -> String) -> String {
    rooms
        .map(|index| write(&format!("r{index}@rooms.example"), "A"))
        .collect()
}

/// The notification of an item that a list published.
fn news(to: &str, jid: &str, name: &str) -> String {
    format!(
        r#"{to}: <items node="{NATIVE_NODE}"><item id="{jid}">{}</item></items>"#,
        native(name)
    )
}

impl Account {
    fn new(options: Option<&str>) -> TestResult<Self> {
        let account = Self(Harness::with(
            &["roster", "disco", "private", "pep"],
            options,
        )?);
        account.0.wire.bound.borrow_mut().extend([DESK, PHONE]);
        Ok(account)
    }

    fn ask(&self, kind: IqRequestType, query: &str) -> TestResult<Result<String, Refused>> {
        self.ask_in(&self.0.registry, DESK, kind, query)
    }

    fn ask_in(
        &self,
        registry: &TestRegistry,
        sender: &str,
        kind: IqRequestType,
        query: &str,
    ) -> TestResult<Result<String, Refused>> {
        let owner = sender.split('/').next().unwrap_or_default();
        block_on(self.request(registry, kind, [sender, owner], ["query", PRIVATE], query))
    }

    async fn request(
        &self,
        registry: &TestRegistry,
        kind: IqRequestType,
        addresses: [&str; 2],
        [name, namespace]: [&str; 2],
        content: &str,
    ) -> TestResult<Result<String, Refused>> {
        let nothing = async || Ok(());
        self.request_while(
            registry,
            kind,
            addresses,
            [name, namespace],
            content,
            nothing,
        )
        .await
    }

    async fn request_while(
        &self,
        registry: &TestRegistry,
        kind: IqRequestType,
        addresses: [&str; 2],
        [name, namespace]: [&str; 2],
        content: &str,
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<String, Refused>> {
        let handler = registry
            .iq()
            .find(IqScope::Account, kind, namespace, name)
            .ok_or("missing route")?;
        let reply = exchange_while(
            handler.as_ref(),
            kind,
            addresses,
            &format!("<{name} xmlns='{namespace}'>{content}</{name}>"),
            &self.0.storage,
            (&*self.0.wire, &*self.0.wire),
            meanwhile,
        )
        .await?;
        Ok(reply
            .map(|(xml, _)| xml)
            .map_err(|error| Refused(error.condition().as_str())))
    }

    fn save(&self, rooms: &str) -> TestResult<Result<String, Refused>> {
        self.ask(IqRequestType::Set, &list(rooms))
    }

    /// Saves a list, with `meanwhile` right before the write transaction opens.
    fn save_while(
        &self,
        rooms: &str,
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<String, Refused>> {
        block_on(self.request_while(
            &self.0.registry,
            IqRequestType::Set,
            [DESK, ALICE],
            ["query", PRIVATE],
            &list(rooms),
            meanwhile,
        ))
    }

    fn save_by(
        &self,
        source: BookmarkSource,
        rooms: &str,
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<String, Refused>> {
        match source {
            BookmarkSource::PrivateXml => self.save_while(rooms, meanwhile),
            BookmarkSource::LegacyNode => self.publish_list_while(rooms, meanwhile),
        }
    }

    fn read(&self) -> TestResult<Result<String, Refused>> {
        self.ask(IqRequestType::Get, &list(""))
    }

    /// Stores the list as a server without the conversion does.
    fn store(&self, xml: &str) -> TestResult {
        self.write(async |transaction| {
            let change = PrivateXmlChange {
                namespace: LEGACY_NAMESPACE,
                name: LEGACY_ELEMENT,
                xml: Some(xml),
            };
            transaction
                .update_private_xml(&key(ALICE)?, &[change], PrivateXmlQuota::default())
                .await?;
            Ok(())
        })
    }

    fn store_rooms(&self, rooms: &str) -> TestResult {
        self.store(&stored_xml(rooms))
    }

    fn write(
        &self,
        change: impl AsyncFnOnce(&mut <RedbStorage as Storage>::Write) -> TestResult,
    ) -> TestResult {
        block_on(async {
            let mut transaction = self.0.storage.begin_write().await?;
            change(&mut transaction).await?;
            transaction.commit().await?;
            Ok(())
        })
    }

    async fn bind(&self, session: &str) -> TestResult {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let session = Jid::parse_in(session, &mut arena)?;
        let change = SessionChange {
            session: session.resolve(&arena)?,
            event: SessionEvent::Bound,
        };
        for (_, observer) in self.0.registry.session_observers() {
            observer
                .session_changed(change, &self.0.storage, &*self.0.wire)
                .await?;
        }
        Ok(())
    }

    fn native(&self) -> TestResult<Vec<(String, String)>> {
        self.items(NATIVE_NODE)
    }

    /// The id and the payload of every item of a node, oldest first.
    fn items(&self, node: &str) -> TestResult<Vec<(String, String)>> {
        let items = block_on(async {
            let transaction = self.0.storage.begin_read().await?;
            let profile = crate::pep::PepOptions::default().profile();
            let context = Context {
                service: ALICE,
                profile: &profile,
                standing: &Standing::Owner,
            };
            every_item(&context, node, &transaction)
                .await
                .map_err(|refusal| Box::<dyn Error>::from(format!("{refusal:?}")))
        })?;
        Ok(items
            .into_iter()
            .map(|item| (item.id, item.payload))
            .collect())
    }

    fn native_ids(&self) -> TestResult<Vec<String>> {
        Ok(self.native()?.into_iter().map(|(id, _)| id).collect())
    }

    fn config(&self) -> TestResult<NodeConfig> {
        self.config_of(NATIVE_NODE)
    }

    /// The configuration as it is stored, whatever the rules for a bookmark node say.
    fn config_of(&self, node: &str) -> TestResult<NodeConfig> {
        let node = block_on(async {
            let transaction = self.0.storage.begin_read().await?;
            TestResult::Ok(transaction.pubsub_node(ALICE, node).await?)
        })?;
        let mut profile = crate::pep::PepOptions::default().profile();
        profile.reserved = Default::default();
        profile
            .stored_config(&node.ok_or("missing node")?)
            .ok_or_else(|| "broken record".into())
    }

    fn is_marked(&self) -> TestResult<bool> {
        Ok(self.marks()?[0])
    }

    /// Whether private XML and the legacy node are marked.
    fn marks(&self) -> TestResult<[bool; 2]> {
        block_on(async {
            let transaction = self.0.storage.begin_read().await?;
            let mut marks = [false; 2];
            for (mark, source) in marks.iter_mut().zip(SOURCES) {
                *mark = transaction.bookmarks_imported(&key(ALICE)?, source).await?;
            }
            Ok(marks)
        })
    }

    fn stored(&self) -> TestResult<Option<Box<str>>> {
        block_on(async {
            let transaction = self.0.storage.begin_read().await?;
            let stored = transaction
                .private_xml(&key(ALICE)?, LEGACY_NAMESPACE, LEGACY_ELEMENT)
                .await
                .map_err(|error| format!("{error:?}"))?;
            Ok(stored.map(|stored| stored.xml))
        })
    }

    fn samples(&self) -> TestResult<Vec<String>> {
        let mut registry = prometheus_client::registry::Registry::default();
        for source in self.0.registry.collectors() {
            registry.register_collector(source.collector());
        }
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry)?;
        Ok(output
            .lines()
            .filter_map(|line| line.strip_prefix("pep_bookmark_"))
            .map(String::from)
            .collect())
    }
}

/// The state that a refusal or a failure must not change.
#[derive(Debug, Eq, PartialEq)]
struct Kept {
    stored: Option<Box<str>>,
    native: Vec<(String, String)>,
    legacy: Vec<(String, String)>,
    marks: [bool; 2],
}

impl Account {
    fn kept(&self) -> TestResult<Kept> {
        Ok(Kept {
            stored: self.stored()?,
            native: self.native()?,
            legacy: self.items(LEGACY_NAMESPACE)?,
            marks: self.marks()?,
        })
    }

    /// Creates the native node as a server without its own rules for bookmarks could have, with one room in it and
    /// contacts that subscribed.
    fn open_node(&self, access: AccessModel) -> TestResult {
        self.open(NATIVE_NODE, access, ("old@r", &native("Old")))
    }

    fn open(&self, node: &str, access: AccessModel, (id, payload): (&str, &str)) -> TestResult {
        let mut config = crate::pep::PepOptions::default().profile().defaults;
        config.access = access;
        config.title = "Rooms".into();
        config.max_items = crate::pubsub::MaxItems::Max;
        self.write(async |transaction| {
            transaction
                .create_pubsub_node(ALICE, node, &config.encode(), UNLIMITED)
                .await?;
            for contact in [BOB_DESK, CAROL_DESK] {
                transaction
                    .put_pubsub_subscription(ALICE, node, contact, b"", UNLIMITED)
                    .await?;
            }
            put_in(transaction, node, id, payload).await
        })
    }

    fn publish(&self, jid: &str, payload: &str) -> TestResult {
        let publish =
            format!("<publish node='{NATIVE_NODE}'><item id='{jid}'>{payload}</item></publish>");
        self.0.set_in(NAMESPACE, PHONE, &publish)??;
        Ok(())
    }

    fn retract(&self, jid: &str) -> TestResult {
        let retract = format!("<retract node='{NATIVE_NODE}'><item id='{jid}'/></retract>");
        self.0.set_in(NAMESPACE, PHONE, &retract)??;
        Ok(())
    }
}

const UNLIMITED: PubsubQuota = PubsubQuota {
    max_nodes: NonZeroUsize::MAX,
    max_bytes: NonZeroUsize::MAX,
    max_subscriptions: NonZeroUsize::MAX,
};

async fn put(
    transaction: &mut <RedbStorage as Storage>::Write,
    id: &str,
    payload: &str,
) -> TestResult {
    put_in(transaction, NATIVE_NODE, id, payload).await
}

async fn put_in(
    transaction: &mut <RedbStorage as Storage>::Write,
    node: &str,
    id: &str,
    payload: &str,
) -> TestResult {
    let item = NewPubsubItem {
        id,
        publisher: DESK,
        published_at: 0,
        payload,
    };
    transaction
        .put_pubsub_item(ALICE, node, item, NonZeroUsize::MAX, UNLIMITED)
        .await?;
    Ok(())
}

/// A list as private XML stores it.
fn stored_xml(rooms: &str) -> String {
    format!(
        r#"<storage xmlns="{LEGACY_NAMESPACE}" xml:lang="" xml:space="default">{rooms}</storage>"#
    )
}

#[test]
fn a_saved_list_changes_only_the_rooms_that_differ() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    let all = room("a@r", "A") + &room("b@r", "B") + &room("c@r", "C") + URL;
    account.save(&all)??;
    assert_eq!(
        account.0.run()?,
        [
            news(PHONE, "a@r", "A"),
            news(PHONE, "b@r", "B"),
            news(PHONE, "c@r", "C"),
        ]
    );
    let extended = format!(
        "<publish node='{NATIVE_NODE}'><item id='b@r'><conference xmlns='{NATIVE_NODE}' name='B' xml:lang='es' xml:space='preserve'><extensions><note xmlns='urn:n'> x </note></extensions></conference></item></publish>"
    );
    account.0.set_in(NAMESPACE, PHONE, &extended)??;
    account.0.run()?;

    let changed = room("d@r", "D") + &room("b@r", "Renamed") + URL;
    account.save(&changed)??;
    let renamed = format!(
        r#"<conference xmlns="{NATIVE_NODE}" name="Renamed" xml:lang="es" xml:space="preserve"><extensions><note xmlns="urn:n"> x </note></extensions></conference>"#
    );
    assert_eq!(
        account.0.run()?,
        [
            format!(
                r#"{PHONE}: <items node="{NATIVE_NODE}"><retract id="a@r"/><retract id="c@r"/></items>"#
            ),
            news(PHONE, "d@r", "D"),
            format!(
                r#"{PHONE}: <items node="{NATIVE_NODE}"><item id="b@r">{renamed}</item></items>"#
            ),
        ]
    );
    assert_eq!(
        account.native()?,
        [("d@r".into(), native("D")), ("b@r".into(), renamed)]
    );
    let expected = view(&(listed("d@r", "D") + &listed("b@r", "Renamed") + LISTED_URL));
    assert_eq!(account.read()??, expected);

    account.save(&changed)??;
    assert!(account.0.run()?.is_empty());
    assert_eq!(
        account.samples()?,
        [
            r#"legacy_requests_total{method="private_xml",operation="read",outcome="ok"} 1"#,
            r#"legacy_requests_total{method="private_xml",operation="write",outcome="ok"} 3"#,
            r#"changes_total{source="private_xml",change="added"} 4"#,
            r#"changes_total{source="private_xml",change="replaced"} 1"#,
            r#"changes_total{source="private_xml",change="removed"} 2"#,
            r#"changes_total{source="private_xml",change="unchanged"} 2"#,
        ]
    );
    Ok(())
}

#[test]
fn the_last_of_two_lists_in_one_request_counts() -> TestResult {
    let account = Account::new(None)?;
    let both = list(&room("a@r", "A")) + "<n xmlns='urn:n'/>" + &list(&room("b@r", "B"));
    account.ask(IqRequestType::Set, &both)??;
    assert_eq!(account.native_ids()?, ["b@r"]);
    assert_eq!(account.read()??, view(&listed("b@r", "B")));
    assert_eq!(
        account.stored()?.as_deref(),
        Some(&*stored_xml(r#"<conference jid="b@r" name="B"/>"#))
    );
    Ok(())
}

#[test]
fn an_empty_list_removes_every_bookmark() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.save(&(room("a@r", "A") + &room("b@r", "B") + URL))??;
    account.publish("c@r", &native("C"))?;
    account.0.run()?;

    account.save("")??;
    assert_eq!(
        account.0.run()?,
        [format!(
            r#"{PHONE}: <items node="{NATIVE_NODE}"><retract id="a@r"/><retract id="b@r"/><retract id="c@r"/></items>"#
        )]
    );
    assert!(account.native()?.is_empty());
    assert_eq!(account.stored()?, None);
    assert_eq!(account.read()??, view(""));

    account.save("")??;
    assert!(account.0.run()?.is_empty());

    account.publish("d@r", &native("D"))?;
    account.0.run()?;
    account.save("")??;
    assert_eq!(
        account.0.run()?,
        [format!(
            r#"{PHONE}: <items node="{NATIVE_NODE}"><retract id="d@r"/></items>"#
        )]
    );
    assert!(account.native()?.is_empty());
    Ok(())
}

#[test]
fn no_contact_hears_of_or_reads_what_a_list_or_an_import_adds() -> TestResult {
    let save = |account: &Account| {
        account.save(&(room("old@r", "Old") + &room("a@r", "A")))??;
        Ok(())
    };
    let save_unchanged = |account: &Account| {
        account.save(&room("old@r", "Old"))??;
        Ok(())
    };
    let import = |account: &Account| {
        account.store_rooms(&room("a@r", "A"))?;
        block_on(account.bind(DESK))
    };
    type Change = fn(&Account) -> TestResult;
    let changes: [(Change, &[&str]); 3] =
        [(save, &["a@r"]), (save_unchanged, &[]), (import, &["a@r"])];
    for access in [AccessModel::Presence, AccessModel::Open] {
        for (change, added) in changes {
            let account = Account::new(None)?;
            account.open_node(access)?;
            account.0.wire.bound.borrow_mut().push(CAROL_DESK);
            for contact in [BOB_DESK, CAROL_DESK] {
                account.0.contact_online(contact, WANTED)?;
            }
            account.0.online(PHONE, WANTED)?;

            change(&account)?;
            let expected: Vec<_> = added.iter().map(|jid| news(PHONE, jid, "A")).collect();
            assert_eq!(account.0.run()?, expected, "{access:?}");
            let config = account.config()?;
            assert_eq!(config.access, AccessModel::Whitelist);
            assert_eq!(config.title, "Rooms");
            assert_eq!(account.0.followers(NATIVE_NODE)?, [""; 0]);
            assert_eq!(account.native()?[0], ("old@r".into(), native("Old")));
        }
    }
    Ok(())
}

#[test]
fn a_node_that_was_open_before_shows_nothing_to_a_contact() -> TestResult {
    use IqRequestType::{Get, Set};
    const WHITELIST: &str = r#"var="pubsub#access_model"><value>whitelist</value><option label="whitelist"><value>whitelist</value></option></field>"#;
    let items = format!("<items node='{NATIVE_NODE}'/>");
    let form = format!("<configure node='{NATIVE_NODE}'/>");
    let publish = format!(
        "<publish node='{NATIVE_NODE}'><item id='a@r'>{}</item></publish><publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var='pubsub#access_model'><value>whitelist</value></field></x></publish-options>",
        native("A")
    );
    let closed = Err(Refused("not-allowed"));
    for (extensions, access) in [
        (&["roster", "disco", "pep"][..], AccessModel::Presence),
        (&["roster", "disco", "private", "pep"], AccessModel::Open),
        (&["roster", "disco", "pep"], AccessModel::Roster),
    ] {
        let account = Account(Harness::with(extensions, None)?);
        *account.0.wire.bound.borrow_mut() = vec![PHONE, CAROL_DESK];
        account.open_node(access)?;
        let ask = |kind, sender, namespace, action: &str| {
            let registry = &account.0.registry;
            let request = ["pubsub", namespace];
            block_on(account.request(registry, kind, [sender, ALICE], request, action))
        };
        for contact in [BOB_DESK, CAROL_DESK] {
            assert_eq!(account.0.contact_online(contact, WANTED)?, [""; 0]);
            assert_eq!(ask(Get, contact, NAMESPACE, &items)?, closed);
            let subscribe = format!("<subscribe node='{NATIVE_NODE}' jid='{contact}'/>");
            assert_eq!(ask(Set, contact, NAMESPACE, &subscribe)?, closed);
        }
        let form = ask(Get, PHONE, OWNER_NAMESPACE, &form)??;
        assert!(form.contains(WHITELIST), "{form}");
        let listed = block_on(async {
            let transaction = account.0.storage.begin_read().await?;
            let limit = NonZeroUsize::MIN;
            stored_nodes(&transaction, &key(ALICE)?, None, limit)
                .await
                .map_err(Box::<dyn Error>::from)
        })?;
        assert_eq!(listed[0].access, Some(AccessModel::Whitelist));

        account.0.online(PHONE, WANTED)?;
        ask(Set, PHONE, NAMESPACE, &publish)??;
        assert_eq!(account.0.run()?, [news(PHONE, "a@r", "A")]);
        assert_eq!(account.0.followers(NATIVE_NODE)?, [""; 0]);
        assert_eq!(account.config()?.access, access);
    }
    Ok(())
}

#[test]
fn a_full_account_can_still_close_its_node() -> TestResult {
    let account = Account::new(Some("max_bytes = 1"))?;
    account.open_node(AccessModel::Open)?;
    account.save(&room("old@r", "Old"))??;
    assert_eq!(account.config()?.access, AccessModel::Whitelist);
    Ok(())
}

#[test]
fn a_list_before_the_import_shows_the_rooms_that_are_still_to_come() -> TestResult {
    let account = Account::new(None)?;
    let stored =
        room("a@r", "Stored") + URL + "<conference name='no address'/>" + &room("b@r", "B");
    account.store_rooms(&stored)?;
    account.publish("c@r", &native("C"))?;
    account.publish("a@r", &native("Native"))?;
    let expected =
        view(&(listed("c@r", "C") + &listed("a@r", "Native") + &listed("b@r", "B") + LISTED_URL));
    assert_eq!(account.read()??, expected);
    assert!(!account.is_marked()?);
    assert_eq!(account.native_ids()?, ["c@r", "a@r"]);

    block_on(account.bind(DESK))?;
    assert_eq!(account.read()??, expected);
    assert_eq!(account.native_ids()?, ["c@r", "a@r", "b@r"]);
    Ok(())
}

#[test]
fn a_list_is_never_a_part_of_the_bookmarks_when_one_cannot_be_read() -> TestResult {
    let failure = Err(Refused("internal-server-error"));

    let account = Account::new(None)?;
    account.save(&room("a@r", "A"))??;
    account.write(async |transaction| put(transaction, "b@r", "<conference").await)?;
    assert_eq!(account.read()?, failure);
    let before = account.stored()?;
    assert_eq!(account.save(&room("a@r", "Renamed"))?, failure);
    assert_eq!(account.stored()?, before);

    let account = Account::new(None)?;
    account.store_rooms(&room("a@r", "A"))?;
    account.0.create_unreadable(NATIVE_NODE)?;
    assert_eq!(account.read()??, view(&listed("a@r", "A")));
    assert_eq!(account.save(&room("a@r", "A"))?, failure);

    assert_eq!(
        account.samples()?,
        [
            r#"legacy_requests_total{method="private_xml",operation="read",outcome="ok"} 1"#,
            r#"legacy_requests_total{method="private_xml",operation="write",outcome="failed"} 1"#,
        ]
    );
    Ok(())
}

#[test]
fn a_list_that_is_refused_changes_nothing() -> TestResult {
    let long = format!("{}@rooms.example", "r".repeat(MAX_PUBSUB_ITEM_ID_BYTES));
    let big = room("b@r", &"n".repeat(300));
    let cases = [
        (
            "",
            "<conference name='no address'/>".to_owned(),
            "bad-request",
            "invalid",
        ),
        (
            "max_items = 3",
            numbered(0..4, room),
            "resource-constraint",
            "limit",
        ),
        ("max_item_bytes = 200", big, "resource-constraint", "limit"),
        (
            "max_bytes = 700",
            numbered(0..9, room),
            "resource-constraint",
            "limit",
        ),
        ("", room(&long, "A"), "resource-constraint", "limit"),
    ];
    for (options, rooms, condition, outcome) in cases {
        for is_marked in [false, true] {
            let account = Account::new(Some(options))?;
            account.0.online(PHONE, WANTED)?;
            account.publish("a@r", &native("A"))?;
            if is_marked {
                account.save(&(room("a@r", "A") + URL))??;
            }
            account.0.run()?;
            let before = account.kept()?;
            let shown = account.read()??;

            assert_eq!(
                account.save(&(room("a@r", "Renamed") + &rooms))?,
                Err(Refused(condition)),
                "{options}"
            );
            assert!(account.0.run()?.is_empty());
            assert_eq!(account.kept()?, before);
            assert_eq!(account.read()??, shown);
            let refused = format!(
                r#"legacy_requests_total{{method="private_xml",operation="write",outcome="{outcome}"}} 1"#
            );
            assert!(account.samples()?.contains(&refused));
        }
    }
    Ok(())
}

#[test]
fn a_list_is_refused_for_what_it_says_before_a_stored_room_is_read() -> TestResult {
    let options = "max_items = 4\nmax_item_bytes = 1000";
    let long = format!("{}@r", "r".repeat(MAX_PUBSUB_ITEM_ID_BYTES));
    for rooms in [
        "<conference name='no address'/>",
        &room(&long, "A"),
        &numbered(0..5, room),
        &room("b@r", &"\"".repeat(200)),
    ] {
        let account = Account::new(Some(options))?;
        account.publish("a@r", &native("A"))?;
        PARSED_BYTES.set(0);
        assert!(account.save_while(rooms, no_write)?.is_err());
        assert_eq!(PARSED_BYTES.get(), 0);
    }
    Ok(())
}

#[test]
fn a_list_that_changes_nothing_opens_no_write_transaction() -> TestResult {
    let account = Account::new(None)?;
    let rooms = room("a@r", "A") + URL;
    account.publish("a@r", &native("A"))?;
    account.store_rooms(&rooms)?;
    assert!(account.save_while(&rooms, no_write).is_err());
    assert!(!account.is_marked()?);
    account.save(&rooms)??;
    assert!(account.is_marked()?);
    for _ in 0..2 {
        account.save_while(&rooms, no_write)??;
    }

    account.save(&room("a@r", "A"))??;
    assert!(!account.stored()?.ok_or("missing list")?.contains("url"));
    account.save("")??;
    account.save_while("", no_write)??;
    assert!(account.native()?.is_empty());
    let samples = account.samples()?;
    let saves = r#"legacy_requests_total{method="private_xml",operation="write",outcome="ok"} 6"#;
    assert!(samples.contains(&saves.into()), "{samples:?}");
    let unchanged = r#"changes_total{source="private_xml",change="unchanged"} 4"#;
    assert!(samples.contains(&unchanged.into()), "{samples:?}");
    Ok(())
}

/// A room with an element that no list shows.
fn extended(jid: &str, name: &str) -> String {
    format!(
        "<publish node='{NATIVE_NODE}'><item id='{jid}'><conference xmlns='{NATIVE_NODE}' name='{name}'><extensions><note xmlns='urn:n'/></extensions></conference></item></publish>"
    )
}

#[test]
fn a_list_that_waited_ends_like_one_that_came_later() -> TestResult {
    const OWNER: &str = OWNER_NAMESPACE;
    let node = format!("node='{NATIVE_NODE}'");
    let two_items = format!(
        "<configure {node}><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var='pubsub#max_items'><value>2</value></field></x></configure>"
    );
    let text = "t".repeat(65_536 - 150);
    let almost_too_big = extended("b@r", "B").replace("/></ext", &format!(">{text}</note></ext"));
    let meanwhile = [
        vec![(NAMESPACE, extended("b@r", "B"))],
        vec![(NAMESPACE, extended("a@r", "A"))],
        vec![(NAMESPACE, extended("c@r", "C"))],
        vec![(NAMESPACE, extended("d@r", "D"))],
        vec![(NAMESPACE, extended("d@r", "Other"))],
        vec![(
            NAMESPACE,
            format!("<retract {node}><item id='b@r'/></retract>"),
        )],
        vec![
            (OWNER, format!("<delete {node}/>")),
            (NAMESPACE, extended("a@r", "A")),
            (NAMESPACE, extended("b@r", "B")),
        ],
        vec![(OWNER, format!("<purge {node}/>"))],
        vec![(OWNER, two_items)],
        vec![(NAMESPACE, almost_too_big)],
        Vec::new(),
    ];
    let list = room("a@r", "A") + &room("b@r", "Renamed") + &room("d@r", "D");
    let mut refused = 0;
    let cases = meanwhile
        .iter()
        .flat_map(|requests| SOURCES.map(|source| (source, requests)));
    for (source, requests) in cases {
        let make = || -> TestResult<Account> {
            let account = Account::new(None)?;
            account.publish("a@r", &native("A"))?;
            account.publish("b@r", &native("B"))?;
            account.store_rooms(&room("c@r", "C"))?;
            Ok(account)
        };
        let change = async |account: &Account| -> TestResult {
            for (namespace, action) in requests {
                let (registry, query) = (&account.0.registry, ["pubsub", *namespace]);
                account
                    .request(registry, IqRequestType::Set, [PHONE, ALICE], query, action)
                    .await??;
            }
            if requests.is_empty() {
                account.bind(PHONE).await?;
            }
            Ok(())
        };
        let (waited, later) = (make()?, make()?);
        let saved = waited.save_by(source, &list, async || change(&waited).await)?;
        block_on(change(&later))?;
        let expected = later.save_by(source, &list, async || Ok(()))?;
        assert_eq!(saved, expected, "{source:?} {requests:?}");
        assert_eq!(waited.kept()?, later.kept()?, "{source:?} {requests:?}");
        refused += usize::from(saved.is_err());
    }
    assert_eq!(refused, 4);
    Ok(())
}

#[test]
fn a_list_that_private_storage_refuses_changes_no_bookmark() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.publish("a@r", &native("A"))?;
    account.write(async |transaction| {
        let names: Vec<_> = (0..PrivateXmlQuota::default().max_items.get())
            .map(|index| format!("e{index}"))
            .collect();
        let changes: Vec<_> = names
            .iter()
            .map(|name| PrivateXmlChange {
                namespace: "urn:e",
                name,
                xml: Some("<e/>"),
            })
            .collect();
        transaction
            .update_private_xml(&key(ALICE)?, &changes, PrivateXmlQuota::default())
            .await?;
        Ok(())
    })?;
    account.0.run()?;
    let before = account.kept()?;

    PARSED_BYTES.set(0);
    assert_eq!(
        account.save_while(&room("b@r", "B"), no_write)?,
        Err(Refused("resource-constraint"))
    );
    assert_eq!(PARSED_BYTES.get(), 0);
    assert!(account.0.run()?.is_empty());
    assert_eq!(account.kept()?, before);
    assert!(account.samples()?.is_empty());
    Ok(())
}

#[test]
fn a_long_list_makes_the_account_wait_until_it_is_announced() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    let rooms = numbered(0..32, room);
    account.save(&rooms)??;
    let before = account.kept()?;
    for list in [&rooms, &(rooms.clone() + &room("b@r", "B"))] {
        PARSED_BYTES.set(0);
        let saved = account.save_while(list, no_write)?;
        assert_eq!(saved, Err(Refused("resource-constraint")));
        assert_eq!(PARSED_BYTES.get(), 0);
    }
    assert_eq!(account.kept()?, before);

    let expected: Vec<_> = (0..32)
        .map(|index| news(PHONE, &format!("r{index}@rooms.example"), "A"))
        .collect();
    assert_eq!(account.0.run()?, expected);
    account.save(&(rooms + &room("b@r", "B")))??;
    assert_eq!(account.0.run()?, [news(PHONE, "b@r", "B")]);

    let account = Account::new(None)?;
    account.0.online(PHONE, &["urn:x"])?;
    let publish = "<publish node='urn:x'><item id='1'><x xmlns='urn:x'/></item></publish>";
    let saved = account.save_while(&room("a@r", "A"), async || {
        for _ in 0..32 {
            let query = ["pubsub", NAMESPACE];
            let addresses = [DESK, ALICE];
            let (registry, kind) = (&account.0.registry, IqRequestType::Set);
            account
                .request(registry, kind, addresses, query, publish)
                .await??;
        }
        Ok(())
    })?;
    assert_eq!(saved, Err(Refused("resource-constraint")));
    assert_eq!(account.native()?, []);
    Ok(())
}

#[test]
fn a_stored_list_that_cannot_be_read_hides_no_bookmark() -> TestResult {
    let other = stored_xml("")
        .replace("storage xmlns", "other xmlns")
        .replace("</storage", "</other");
    for unreadable in ["<storage", &other] {
        let account = Account::new(None)?;
        account.publish("a@r", &native("A"))?;
        account.store(unreadable)?;
        assert_eq!(account.read()?, Err(Refused("internal-server-error")));

        block_on(account.bind(DESK))?;
        assert!(account.is_marked()?);
        assert_eq!(account.stored()?.as_deref(), Some(unreadable));
        assert_eq!(account.read()??, view(&listed("a@r", "A")));
        assert_eq!(
            account.samples()?,
            [
                r#"legacy_requests_total{method="private_xml",operation="read",outcome="ok"} 1"#,
                r#"legacy_requests_total{method="private_xml",operation="read",outcome="failed"} 1"#,
                r#"imports_total{source="private_xml",outcome="nothing"} 1"#,
            ]
        );
    }
    Ok(())
}

#[test]
fn the_import_adds_the_missing_rooms_once_and_keeps_the_stored_list() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.publish("b@r", &native("Native"))?;
    account.0.run()?;
    let stored = room("a@r", "Overwritten")
        + &room("a@r", "A")
        + &room("b@r", "Stored")
        + "<conference name='no address'/>"
        + URL
        + &room("c@r", "C");
    account.store_rooms(&stored)?;

    block_on(account.bind(DESK))?;
    let expected = [
        ("b@r".into(), native("Native")),
        ("a@r".into(), native("A")),
        ("c@r".into(), native("C")),
    ];
    assert_eq!(account.native()?, expected);
    assert_eq!(
        account.0.run()?,
        [news(PHONE, "a@r", "A"), news(PHONE, "c@r", "C")]
    );
    assert_eq!(account.stored()?, Some(stored_xml(&stored).into()));
    assert_eq!(account.config()?.access, AccessModel::Whitelist);

    account.retract("c@r")?;
    account.0.run()?;
    block_on(account.bind(DESK))?;
    assert_eq!(account.native()?, expected[..2]);
    assert!(account.0.run()?.is_empty());
    assert_eq!(
        account.samples()?,
        [
            r#"changes_total{source="import",change="added"} 2"#,
            r#"changes_total{source="import",change="unchanged"} 1"#,
            r#"changes_total{source="import",change="skipped"} 1"#,
            r#"imports_total{source="private_xml",outcome="imported"} 1"#,
        ]
    );
    Ok(())
}

#[test]
fn the_import_leaves_out_what_exceeds_a_limit_and_ends() -> TestResult {
    let long = format!("{}@rooms.example", "r".repeat(MAX_PUBSUB_ITEM_ID_BYTES));
    let big = room("a@r", "A") + &room("big@r", &"n".repeat(300)) + &room("b@r", "B");
    let cases = [
        (
            "max_items = 3",
            numbered(0..5, room),
            vec!["n@r", "r0@rooms.example", "r1@rooms.example"],
            3,
        ),
        ("max_items = 1", room("a@r", "A"), vec!["n@r"], 1),
        ("max_item_bytes = 200", big, vec!["n@r", "a@r", "b@r"], 1),
        (
            "",
            room(&long, "A") + &room("b@r", "B"),
            vec!["n@r", "b@r"],
            1,
        ),
    ];
    for (options, stored, expected, skipped) in cases {
        let account = Account::new(Some(options))?;
        account.publish("n@r", &native("N"))?;
        account.store_rooms(&stored)?;
        block_on(account.bind(DESK))?;
        assert_eq!(account.native_ids()?, expected, "{options}");
        assert!(account.is_marked()?);
        assert_eq!(account.stored()?, Some(stored_xml(&stored).into()));
        let samples = account.samples()?;
        for sample in [
            format!(r#"changes_total{{source="import",change="skipped"}} {skipped}"#),
            LIMIT.into(),
        ] {
            assert!(samples.contains(&sample), "{samples:?}");
        }
    }

    let account = Account::new(Some("max_bytes = 1000"))?;
    account.store_rooms(&numbered(0..9, room))?;
    block_on(account.bind(DESK))?;
    let added = account.native_ids()?.len();
    assert!((1..9).contains(&added), "{added}");
    assert!(account.is_marked()?);
    let samples = account.samples()?;
    for sample in [
        format!(r#"changes_total{{source="import",change="added"}} {added}"#),
        format!(
            r#"changes_total{{source="import",change="skipped"}} {}"#,
            9 - added
        ),
        LIMIT.into(),
    ] {
        assert!(samples.contains(&sample), "{samples:?}");
    }

    let account = Account::new(Some("max_nodes = 1"))?;
    account.0.publish("other", "1")??;
    account.store_rooms(&room("a@r", "A"))?;
    block_on(account.bind(DESK))?;
    assert!(account.native()?.is_empty());
    assert!(account.is_marked()?);
    assert!(account.samples()?.contains(&LIMIT.into()));
    Ok(())
}

const LIMIT: &str = r#"imports_total{source="private_xml",outcome="limit"} 1"#;

#[test]
fn an_import_that_fails_is_tried_again_at_the_next_session() -> TestResult {
    let account = Account::new(None)?;
    account.store_rooms(&room("a@r", "A"))?;
    account.0.create_unreadable(NATIVE_NODE)?;
    let before = account.kept()?;
    block_on(account.bind(DESK))?;
    assert_eq!(account.kept()?, before);

    account.0.take_down(NATIVE_NODE)?;
    block_on(account.bind(DESK))?;
    assert_eq!(account.native_ids()?, ["a@r"]);
    assert_eq!(
        account.samples()?,
        [
            r#"changes_total{source="import",change="added"} 1"#,
            r#"imports_total{source="private_xml",outcome="imported"} 1"#,
            r#"imports_total{source="private_xml",outcome="failed"} 1"#,
        ]
    );
    Ok(())
}

#[test]
fn an_account_without_a_list_needs_no_import_and_no_node() -> TestResult {
    let account = Account::new(None)?;
    block_on(account.bind(DESK))?;
    assert!(!account.is_marked()?);
    assert!(account.samples()?.is_empty());
    account.save("")??;
    assert!(account.config().is_err());
    Ok(())
}

#[test]
fn a_node_that_the_operator_deletes_does_not_come_back() -> TestResult {
    let account = Account::new(None)?;
    account.save(&(room("a@r", "A") + URL))??;
    account.0.take_down(NATIVE_NODE)?;
    let without_rooms = view(LISTED_URL);
    assert_eq!(account.read()??, without_rooms);
    block_on(account.bind(DESK))?;
    assert_eq!(account.read()??, without_rooms);
    assert!(account.native()?.is_empty());
    account.save(&room("b@r", "B"))??;
    assert_eq!(account.native_ids()?, ["b@r"]);
    assert_eq!(account.config()?.access, AccessModel::Whitelist);

    let account = Account::new(None)?;
    account.store_rooms(&(room("a@r", "A") + URL))?;
    account.publish("n@r", &native("N"))?;
    account.0.take_down(NATIVE_NODE)?;
    let still_to_come = listed("a@r", "A") + LISTED_URL;
    assert_eq!(account.read()??, view(&still_to_come));
    Ok(())
}

#[test]
fn sessions_that_start_together_import_once() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.store_rooms(&numbered(0..20, room))?;
    for started in block_on(join_all((0..8).map(|_| account.bind(DESK)))) {
        started?;
    }
    assert_eq!(account.0.run()?.len(), 20);
    assert_eq!(account.native_ids()?.len(), 20);
    assert_eq!(
        account.samples()?,
        [
            r#"changes_total{source="import",change="added"} 20"#,
            r#"imports_total{source="private_xml",outcome="imported"} 1"#,
        ]
    );
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Meanwhile {
    Replaced,
    Imported,
    Deleted,
}

#[test]
fn an_import_that_waited_does_not_bring_back_what_a_client_removed() -> TestResult {
    for meanwhile in [Meanwhile::Replaced, Meanwhile::Imported, Meanwhile::Deleted] {
        let account = Account::new(None)?;
        account.store_rooms(&room("a@r", "A"))?;
        block_on(async {
            let mut transaction = account.0.storage.begin_write().await?;
            let mut import = pin!(account.bind(DESK));
            for _ in 0..20 {
                std::thread::sleep(Duration::from_millis(1));
                let mut context = std::task::Context::from_waker(Waker::noop());
                assert!(import.as_mut().poll(&mut context).is_pending());
            }
            let alice = key(ALICE)?;
            match meanwhile {
                Meanwhile::Replaced => {
                    let xml = stored_xml("<conference jid='b@r'/>");
                    let change = PrivateXmlChange {
                        namespace: LEGACY_NAMESPACE,
                        name: LEGACY_ELEMENT,
                        xml: Some(&xml),
                    };
                    transaction
                        .update_private_xml(&alice, &[change], PrivateXmlQuota::default())
                        .await?;
                }
                Meanwhile::Imported => {
                    transaction
                        .mark_bookmarks_imported(&alice, BookmarkSource::PrivateXml)
                        .await?;
                }
                Meanwhile::Deleted => {
                    transaction.clear_private_xml(&alice).await?;
                    transaction.delete_account(&alice).await?;
                }
            }
            transaction.commit().await?;
            import.await
        })?;
        assert!(account.native()?.is_empty(), "{meanwhile:?}");
        assert!(account.samples()?.is_empty(), "{meanwhile:?}");
    }
    Ok(())
}

#[test]
fn a_subscribed_resource_that_comes_online_gets_every_room_of_a_list() -> TestResult {
    for last_item_comes_first in [false, true] {
        let account = Account::new(None)?;
        account.save(&room("a@r", "A"))??;
        let settings = [("send_last_published_item", "on_sub_and_presence")];
        account.0.configure(NATIVE_NODE, &settings)?;
        account.0.follow(NATIVE_NODE, PHONE)?;
        account.0.run()?;

        account
            .0
            .presence(PHONE, PresenceTransition::Initial, WANTED)?;
        let request = account.0.next_work().ok_or("missing request")?;
        let rooms = ["a@r", "b@r", "c@r"].map(|jid| room(jid, "New"));
        account.save(&rooms.concat())??;
        let notify = account.0.next_work().ok_or("missing notifications")?;
        block_on(request(&*account.0.wire))?;
        let announced = ["a@r", "b@r", "c@r"].map(|jid| news(PHONE, jid, "New"));
        let last = [news(&format!("{PHONE} late"), "c@r", "New")];
        if last_item_comes_first {
            assert_eq!(account.0.run()?, last);
        }
        block_on(notify(&*account.0.wire))?;
        assert_eq!(account.0.sent(), announced);
        if !last_item_comes_first {
            assert_eq!(account.0.run()?, last);
        }
    }
    Ok(())
}

#[test]
fn only_a_host_with_both_extensions_converts() -> TestResult {
    let mut catalog = Extensions::default();
    for factory in crate::builtin("0.0.0") {
        catalog.register_factory(factory)?;
    }
    let names = |names: &[&str]| -> Vec<String> { names.iter().copied().map(Into::into).collect() };
    let hosts = [
        (
            "both.example",
            names(&["pep", "private", "roster", "disco"]),
        ),
        ("private.example", names(&["private", "disco"])),
        ("pep.example", names(&["roster", "disco", "pep"])),
    ];
    let options = Default::default();
    let selections = hosts.each_ref().map(|(domain, extensions)| HostSelection {
        domain,
        extensions,
        options: &options,
    });
    let registries = catalog.enable(&selections)?;
    let announcing = |feature| -> Vec<_> {
        let hosts = hosts.iter().map(|(domain, _)| *domain);
        hosts
            .filter(|domain| {
                let discovery = registries[*domain].discovery();
                discovery.features(DiscoScope::Account).contains(&feature)
            })
            .collect()
    };
    assert_eq!(announcing(COMPAT_FEATURE), ["both.example"]);
    let with_node = ["both.example", "pep.example"];
    assert_eq!(announcing(COMPAT_PEP_FEATURE), with_node);

    let account = Account::new(None)?;
    let rooms = r#"<conference jid="a@r"/><conference name="No address"/>"#;
    for (domain, expected) in [
        ("both.example", Err(Refused("bad-request"))),
        ("private.example", Ok(stored_xml(rooms))),
    ] {
        let (registry, bare) = (&registries[domain], format!("alice@{domain}"));
        account.0.create_account(&bare)?;
        let ask =
            |kind, rooms| account.ask_in(registry, &format!("{bare}/desk"), kind, &list(rooms));
        let shown = match ask(IqRequestType::Set, rooms)? {
            Ok(_) => ask(IqRequestType::Get, "")?,
            refused => refused,
        };
        let expected = expected.map(|list| format!(r#"<query xmlns="{PRIVATE}">{list}</query>"#));
        assert_eq!(shown, expected, "{domain}");
    }
    Ok(())
}

#[test]
fn a_long_announcement_lets_the_other_work_of_the_server_go_on() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.save(&numbered(0..100, room))??;
    let notify = account.0.next_work().ok_or("missing notifications")?;
    let mut notify = pin!(notify(&*account.0.wire));
    let mut context = std::task::Context::from_waker(Waker::noop());
    let mut sent = Vec::new();
    while notify.as_mut().poll(&mut context).is_pending() {
        sent.extend(Some(account.0.sent().len()).filter(|messages| *messages > 0));
    }
    assert_eq!(sent, [32, 32, 32, 4]);
    Ok(())
}

#[test]
fn a_list_too_large_for_one_reply_is_an_error() -> TestResult {
    let account = Account::new(None)?;
    account.save(&room("a@r", "A"))??;
    account.write(async |transaction| {
        for index in 0..10 {
            put(
                transaction,
                &format!("r{index}@r"),
                &native(&"n".repeat(1_000_000)),
            )
            .await?;
        }
        Ok(())
    })?;
    assert_eq!(account.read()?, Err(Refused("resource-constraint")));
    let limit = r#"legacy_requests_total{method="private_xml",operation="read",outcome="limit"} 1"#;
    assert!(account.samples()?.contains(&limit.into()));
    Ok(())
}

/// A payload of almost 64 KiB, nearly all of it in `<extensions/>`.
fn heavy(name: &str) -> String {
    let extensions = "<a/>".repeat(16_000);
    format!(
        r#"<conference xmlns="{NATIVE_NODE}" name="{name}" xml:lang="" xml:space="default"><extensions>{extensions}</extensions></conference>"#
    )
}

/// Returns how many bytes each poll parsed, without the polls that parsed nothing.
fn parsed_by_poll<T>(future: impl Future<Output = T>) -> (T, Vec<usize>) {
    let mut future = pin!(future);
    let mut context = std::task::Context::from_waker(Waker::noop());
    let mut parsed = Vec::new();
    PARSED_BYTES.set(0);
    loop {
        let result = future.as_mut().poll(&mut context);
        parsed.extend(Some(PARSED_BYTES.replace(0)).filter(|bytes| *bytes > 0));
        if let Poll::Ready(value) = result {
            return (value, parsed);
        }
        std::thread::yield_now();
    }
}

#[test]
fn heavy_rooms_are_parsed_only_to_announce_them_and_one_at_a_time() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    account.0.online(DESK, WANTED)?;
    for index in 0..4 {
        account.publish(&format!("r{index}@rooms.example"), &heavy("A"))?;
    }
    account.0.run()?;
    let list = list(&numbered(0..4, room).replace("'A'", "'B'"));
    let ask = |kind| {
        let (registry, query) = (&account.0.registry, ["query", PRIVATE]);
        account.request(registry, kind, [DESK, ALICE], query, &list)
    };
    let (saved, parsed) = parsed_by_poll(ask(IqRequestType::Set));
    saved??;
    assert_eq!(parsed.len(), 4, "one for each room");
    assert!(parsed.iter().sum::<usize>() < 2_000, "{parsed:?}");
    let stored = account.native()?;
    assert!(stored.iter().all(|(_, payload)| *payload == heavy("B")));

    let (read, parsed) = parsed_by_poll(ask(IqRequestType::Get));
    read??;
    assert_eq!(
        parsed.len(),
        4 + 1,
        "one for each room and one for the stored list"
    );
    assert!(parsed.iter().sum::<usize>() < 2_000, "{parsed:?}");

    let announce = account.0.next_work().ok_or("missing notifications")?;
    let (announced, parsed) = parsed_by_poll(announce(&*account.0.wire));
    announced?;
    assert_eq!(account.0.sent().len(), 8);
    assert_eq!(parsed, [heavy("B").len(); 4]);
    Ok(())
}

#[test]
fn a_payload_that_needs_no_check_is_always_readable() {
    let many: String = (0..200).map(|index| format!(" a{index}=''")).collect();
    for dense in [
        "<a/>",
        "<a/>x",
        "<a>x</a>x",
        "<a b=''/>",
        "<a xmlns='b'/>",
        "<a xmlns:b='c'/>",
        &format!("<a{many}/>"),
    ] {
        let (start, end) = (r#"<a xml:lang="" xml:space="default">"#, "</a>");
        let count = (READABLE_BYTES - start.len() - end.len()) / dense.len();
        let payload = format!("{start}{}{end}", dense.repeat(count));
        assert!(block_on(parse_payload(&payload)).is_ok(), "{dense}");
    }
}

#[test]
fn a_deleted_account_announces_no_more_of_a_list() -> TestResult {
    let account = Account::new(None)?;
    account.0.online(PHONE, WANTED)?;
    for index in 0..4 {
        account.publish(&format!("r{index}@rooms.example"), &heavy("A"))?;
    }
    account.0.run()?;
    account.save(&numbered(0..4, room).replace("'A'", "'B'"))??;
    let announce = account.0.next_work().ok_or("missing notifications")?;
    let mut announce = pin!(announce(&*account.0.wire));
    let mut context = std::task::Context::from_waker(Waker::noop());
    let mut sent = Vec::new();
    while sent.is_empty() {
        assert!(announce.as_mut().poll(&mut context).is_pending());
        sent = account.0.sent();
    }
    assert_eq!(sent.len(), 1);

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
            while announce.as_mut().poll(&mut context).is_pending() {}
            assert!(deletion.as_mut().poll(&mut context).is_ready());
        }
        assert_eq!(waited, 1);
        assert_eq!(PARSED_BYTES.get(), 0);
        assert!(account.0.sent().is_empty());
        Ok(())
    })
}

#[test]
fn a_large_room_changes_only_if_a_parser_can_read_the_result() -> TestResult {
    for (elements, is_readable) in [(28_000, true), (60_000, false)] {
        let account = Account::new(Some("max_item_bytes = 1000000"))?;
        let extensions = "<a/>".repeat(elements);
        let content = format!("><extensions>{extensions}</extensions></conference>");
        let large = |name| native(name).replace("/>", &content);
        account.save(&room("a@r", "A"))??;
        account.write(async |transaction| put(transaction, "a@r", &large("A")).await)?;
        assert_eq!(block_on(parse_payload(&large("A"))).is_ok(), is_readable);

        let saved = account.save(&room("a@r", "B"))?;
        let (expected, name) = if is_readable {
            (Ok(()), "B")
        } else {
            (Err(Refused("resource-constraint")), "A")
        };
        assert_eq!(saved.map(|_| ()), expected);
        assert_eq!(account.native()?[0].1, large(name));
    }
    Ok(())
}

#[test]
fn the_work_on_large_rooms_yields_only_outside_the_write_transaction() -> TestResult {
    let account = Account::new(Some("max_item_bytes = 1000000"))?;
    account.save(&numbered(0..3, room))??;
    let content = format!(
        "><extensions>{}</extensions></conference>",
        "<a/>".repeat(20_000)
    );
    let store = async |transaction: &mut _, rooms: std::ops::Range<usize>| -> TestResult {
        for index in rooms {
            let payload = native("A").replace("/>", &content);
            put(transaction, &format!("r{index}@rooms.example"), &payload).await?;
        }
        Ok(())
    };
    account.write(async |transaction| store(transaction, 0..3).await)?;
    let named = |name| list(&numbered(0..3, room).replace("'A'", name));
    // Returns the large rooms that each poll parsed.
    let rooms_by_poll = |list: &str, changed: std::ops::Range<usize>| -> TestResult<Vec<usize>> {
        let (saved, parsed) = parsed_by_poll(account.request_while(
            &account.0.registry,
            IqRequestType::Set,
            [DESK, ALICE],
            ["query", PRIVATE],
            list,
            async || {
                let mut transaction = account.0.storage.begin_write().await?;
                store(&mut transaction, changed).await?;
                transaction.commit().await?;
                Ok(())
            },
        ));
        saved??;
        let rooms = parsed.iter().map(|bytes| bytes / content.len());
        Ok(rooms.filter(|rooms| *rooms > 0).collect())
    };
    assert_eq!(rooms_by_poll(&named("'B'"), 0..0)?, [1, 1, 1]);
    // The write transaction repeats only the work on the rooms that changed, and must not stay open for longer.
    assert_eq!(rooms_by_poll(&named("'C'"), 0..1)?, [1, 1, 1, 1]);
    assert_eq!(rooms_by_poll(&named("'D'"), 0..3)?, [1, 1, 1, 3]);
    let name = "n".repeat(content.len());
    let with_another = list(&(numbered(0..3, room).replace("'A'", "'E'") + &room("a@r", &name)));
    assert_eq!(rooms_by_poll(&with_another, 0..1)?, [1, 1, 1, 1, 1]);

    let account = Account::new(Some("max_item_bytes = 1000000"))?;
    let name = "n".repeat(READABLE_BYTES);
    account.store_rooms(&numbered(0..3, room).replace("'A'", &format!("'{name}'")))?;
    let (imported, parsed) = parsed_by_poll(account.bind(DESK));
    imported?;
    let large = parsed.iter().filter(|bytes| **bytes > READABLE_BYTES);
    assert_eq!(large.count(), 3, "{parsed:?}");
    Ok(())
}

/// Publishes a room if the server takes it, saves a list that changes it, and checks that every read still works.
fn check_that_a_changed_room_is_readable(account: &Account, payload: &str) -> TestResult<bool> {
    let publish =
        format!("<publish node='{NATIVE_NODE}'><item id='a@r'>{payload}</item></publish>");
    let is_accepted = matches!(account.0.set_in(NAMESPACE, PHONE, &publish), Ok(Ok(_)));
    for name in ["B", "&lt;&quot;"] {
        let fields = format!("autojoin='true' name='{name}'><nick>n</nick><password>p</password>");
        account.save(&format!("<conference jid='a@r' {fields}</conference>"))??;
        let list = account.read()??;
        assert!(list.contains("<password>p</password>"));
        let items = format!("<items node='{NATIVE_NODE}'/>");
        let query = ["pubsub", NAMESPACE];
        let kind = IqRequestType::Get;
        block_on(account.request(&account.0.registry, kind, [PHONE, ALICE], query, &items))??;
        let payload = &account.native()?[0].1;
        block_on(parse_payload(payload)).map_err(|error| format!("{error:?}"))?;
    }
    Ok(is_accepted)
}

/// A payload near several limits of a parser at once.
fn crowded([declarations, directives, attributes, depth]: [usize; 4], prefix: &str) -> String {
    let declared: String = (0..declarations)
        .map(|index| format!(" xmlns:p{index}='urn:p{index}'"))
        .collect();
    let directives: String = (0..directives)
        .map(|index| format!(" xml:a{index}=''"))
        .collect();
    let attributes: String = (0..attributes)
        .map(|index| format!(" a{index}=''"))
        .collect();
    let (open, close) = ("<a>".repeat(depth), "</a>".repeat(depth));
    let (tag, own) = match prefix {
        "" => ("conference".into(), format!("xmlns='{NATIVE_NODE}'")),
        prefix => (
            format!("{prefix}:conference"),
            format!("xmlns='urn:own' xmlns:{prefix}='{NATIVE_NODE}'"),
        ),
    };
    let colon = if prefix.is_empty() { "" } else { ":" };
    format!(
        "<{tag} {own}{declared}{directives}><{prefix}{colon}extensions><b{attributes}/>{open}{close}</{prefix}{colon}extensions></{tag}>"
    )
}

#[test]
fn a_room_at_the_limits_of_a_parser_can_be_read_after_a_list_changed_it() -> TestResult {
    let account = Account::new(None)?;
    for counts in [
        [0, 252, 0, 0],
        [60, 192, 0, 0],
        [60, 0, 255, 0],
        [0, 0, 0, 123],
    ] {
        for prefix in ["", "b"] {
            let payload = crowded(counts, prefix);
            assert!(
                check_that_a_changed_room_is_readable(&account, &payload)?,
                "{counts:?}"
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "runs in the XMPP property workflow"]
fn property_a_room_that_a_list_changed_can_be_read() -> TestResult {
    let account = Account::new(None)?;
    let counts = [0..=66_usize, 0..=256, 0..=256, 0..=123];
    proptest!(|(counts in counts, prefix in prop::sample::select(&["", "b"]))| {
        let payload = crowded(counts, prefix);
        check_that_a_changed_room_is_readable(&account, &payload).expect("a readable room");
    });
    Ok(())
}
