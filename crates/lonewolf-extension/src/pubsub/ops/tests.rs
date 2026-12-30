// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::error::Error;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures_executor::block_on;
use lonewolf_storage::pubsub::{MAX_PUBSUB_NODE_RECORD_BYTES, PubsubItemPage, PubsubUsage};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::jid::Jid;

use super::*;
use crate::pubsub::config::tests::{parse, presence_config, profile};
use crate::pubsub::{
    AccessModel, Configure, Envelope, MaxItems, NAMESPACE, NODE_CONFIG_FORM_TYPE, OWNER_NAMESPACE,
    Request, SendLastItem,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const SERVICE: &str = "service.example";
const PUBLISHER: &str = "hamlet@denmark.example/elsinore";
const COMPANY: Standing<'_> = Standing::Contact {
    groups: &["Friends"],
};

struct Service {
    storage: RedbStorage,
    profile: Profile,
    /// What the last retrieval or discovery query read.
    read_bytes: AtomicUsize,
    _directory: tempfile::TempDir,
}

impl Service {
    fn new() -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        Ok(Self {
            storage: RedbStorage::open(directory.path().join("pubsub.redb"))?,
            profile: profile(),
            read_bytes: AtomicUsize::new(0),
            _directory: directory,
        })
    }

    /// Keeps every item of a node that sets no limit.
    fn unlimited() -> TestResult<Self> {
        let mut service = Self::new()?;
        service.profile.defaults.max_items = MaxItems::Max;
        Ok(service)
    }

    fn context<'a>(&'a self, standing: &'a Standing<'a>) -> Context<'a> {
        Context {
            service: SERVICE,
            profile: &self.profile,
            standing,
        }
    }

    fn metered<'a>(&'a self, transaction: &'a <RedbStorage as Storage>::Read) -> Metered<'a> {
        self.read_bytes.store(0, Ordering::Relaxed);
        Metered {
            transaction,
            bytes: &self.read_bytes,
        }
    }

    fn write(
        &self,
        standing: &Standing<'_>,
        actions: &str,
    ) -> TestResult<Result<(String, Vec<Event>), Refusal>> {
        self.write_in(NAMESPACE, standing, actions)
    }

    /// Runs a write of the owner namespace, which has no payload in its reply.
    fn manage(
        &self,
        standing: &Standing<'_>,
        actions: &str,
    ) -> TestResult<Result<Vec<Event>, Refusal>> {
        Ok(self
            .write_in(OWNER_NAMESPACE, standing, actions)?
            .map(|(xml, events)| {
                assert_eq!(xml, "");
                events
            }))
    }

    /// Runs a write, which commits only when it succeeds.
    fn write_in(
        &self,
        namespace: &str,
        standing: &Standing<'_>,
        actions: &str,
    ) -> TestResult<Result<(String, Vec<Event>), Refusal>> {
        let parsed = parse(&format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>"))?;
        let context = self.context(standing);
        let mut response = Arena::try_new(Default::default())?;
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            let request = Envelope::read(parsed.value().resolve(parsed.arena())?)
                .and_then(|envelope| envelope.request(&self.profile));
            let applied = match request {
                Ok(Request::Publish(request)) => {
                    let publication = Publication {
                        publisher: PUBLISHER,
                        published_at: 7,
                        lang: None,
                        space: None,
                    };
                    publish(
                        &context,
                        &request,
                        publication,
                        &mut transaction,
                        &mut response,
                    )
                    .await
                }
                Ok(Request::Retract(request)) => {
                    retract(&context, &request, &mut transaction).await
                }
                Ok(Request::Create(request)) => create(&context, &request, &mut transaction).await,
                Ok(Request::Configure(Configure {
                    node,
                    form: Some(form),
                })) => configure(&context, node, &form, &mut transaction).await,
                Ok(Request::Delete { node }) => delete(&context, node, &mut transaction).await,
                Ok(Request::Purge { node }) => purge(&context, node, &mut transaction).await,
                Ok(
                    Request::Subscribe(_)
                    | Request::Unsubscribe(_)
                    | Request::Items(_)
                    | Request::Configure(Configure { form: None, .. })
                    | Request::DefaultConfiguration,
                ) => return Err("not a write".into()),
                Err(refusal) => Err(refusal),
            };
            Ok(match applied {
                Ok(applied) => {
                    transaction.commit().await?;
                    let mut xml = String::new();
                    if let Some(payload) = applied.payload {
                        payload.resolve(&response)?.write_xml(&mut xml)?;
                    }
                    Ok((xml, applied.events))
                }
                Err(refusal) => Err(refusal),
            })
        })
    }

    fn publish(&self, node: &str, id: &str, payload: &str) -> TestResult<Vec<Event>> {
        let actions = format!("<publish node='{node}'><item id='{id}'>{payload}</item></publish>");
        let (_, events) = self
            .write(&Standing::Owner, &actions)?
            .map_err(|refusal| format!("{refusal:?}"))?;
        Ok(events)
    }

    fn fill(&self, node: &str, ids: impl IntoIterator<Item = usize>) -> TestResult {
        for id in ids {
            self.publish(node, &id.to_string(), "<a xmlns='urn:a'/>")?;
        }
        Ok(())
    }

    fn read(&self, standing: &Standing<'_>, actions: &str) -> TestResult<Result<Listing, Refusal>> {
        let parsed = parse(&format!("<pubsub xmlns='{NAMESPACE}'>{actions}</pubsub>"))?;
        let Ok(Request::Items(request)) = Envelope::read(parsed.value().resolve(parsed.arena())?)
            .and_then(|envelope| envelope.request(&self.profile))
        else {
            return Err("not a retrieval".into());
        };
        let mut response = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let retrieved = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(
                retrieve(
                    &self.context(standing),
                    &request,
                    &self.metered(&transaction),
                    &mut response,
                )
                .await,
            )
        })?;
        retrieved
            .map(|element| Listing::of(&element.resolve(&response)?))
            .map_or_else(|refusal| Ok(Err(refusal)), |listing| listing.map(Ok))
    }

    /// Returns the configuration form of a node, or the default one.
    fn form(
        &self,
        standing: &Standing<'_>,
        node: Option<&str>,
    ) -> TestResult<Result<String, Refusal>> {
        let context = self.context(standing);
        let mut response = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let form = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(match node {
                Some(node) => configuration(&context, node, &transaction, &mut response).await,
                None => default_configuration(&context, &mut response),
            })
        })?;
        Ok(match form {
            Ok(form) => {
                let mut xml = String::new();
                form.resolve(&response)?.write_xml(&mut xml)?;
                Ok(xml)
            }
            Err(refusal) => Err(refusal),
        })
    }

    fn create(&self, node: &str, fields: &str) -> TestResult {
        let actions = format!(
            "<create node='{node}'/><configure>{}</configure>",
            submit(fields)
        );
        let (xml, events) = self
            .write(&Standing::Owner, &actions)?
            .map_err(|refusal| format!("{refusal:?}"))?;
        assert_eq!((xml.as_str(), events.as_slice()), ("", [].as_slice()));
        Ok(())
    }

    fn configure(&self, node: &str, fields: &str) -> TestResult<Result<Vec<Event>, Refusal>> {
        self.manage(
            &Standing::Owner,
            &format!("<configure node='{node}'>{}</configure>", submit(fields)),
        )
    }

    fn config(&self, node: &str) -> TestResult<Option<NodeConfig>> {
        let stored = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(transaction.pubsub_node(SERVICE, node).await?)
        })?;
        stored
            .map(|stored| NodeConfig::decode(&stored.record).ok_or_else(|| "broken record".into()))
            .transpose()
    }

    /// Runs a change of a subscription, which commits only when it succeeds, and returns the full JID that is new.
    fn change_subscription(
        &self,
        standing: &Standing<'_>,
        requester: &str,
        actions: &str,
    ) -> TestResult<Result<Option<String>, Refusal>> {
        let parsed = parse(&format!("<pubsub xmlns='{NAMESPACE}'>{actions}</pubsub>"))?;
        let context = self.context(standing);
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let requester = Jid::parse_in(requester, &mut arena)?;
        let requester = requester.resolve(&arena)?;
        let mut response = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            let changed = match Envelope::read(parsed.value().resolve(parsed.arena())?)
                .and_then(|envelope| envelope.request(&self.profile))
            {
                Ok(Request::Subscribe(request)) => subscribe(
                    &context,
                    &request,
                    requester,
                    &mut transaction,
                    &mut response,
                )
                .await
                .map(|subscribed| subscribed.newcomer),
                Ok(Request::Unsubscribe(request)) => unsubscribe(
                    &context,
                    &request,
                    requester,
                    &mut transaction,
                    &mut response,
                )
                .await
                .map(|()| None),
                Ok(_) => return Err("not a subscription".into()),
                Err(refusal) => Err(refusal),
            };
            if changed.is_ok() {
                transaction.commit().await?;
            }
            Ok(changed)
        })
    }

    fn usage(&self) -> TestResult<PubsubUsage> {
        block_on(async {
            let transaction = self.storage.begin_read().await?;
            Ok(transaction.pubsub_usage(SERVICE).await?)
        })
    }

    fn subscribe(&self, node: &str, jid: &str) -> TestResult {
        block_on(async {
            let mut transaction = self.storage.begin_write().await?;
            transaction
                .put_pubsub_subscription(SERVICE, node, jid, b"", self.profile.quota)
                .await?;
            transaction.commit().await?;
            Ok(())
        })
    }

    fn subscribers(&self, node: &str) -> TestResult<Vec<String>> {
        let subscriptions = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(
                transaction
                    .pubsub_subscriptions_after(SERVICE, node, None, NonZeroUsize::MAX)
                    .await?,
            )
        })?;
        Ok(subscriptions.into_iter().map(|(jid, _)| jid).collect())
    }

    fn list(&self, actions: &str) -> TestResult<Listing> {
        self.read(&Standing::Owner, actions)?
            .map_err(|refusal| format!("{refusal:?}").into())
    }
}

/// The ids of a retrieval in reply order and the text of its paging element.
#[derive(Debug, Eq, PartialEq)]
struct Listing {
    ids: Vec<String>,
    xml: String,
    page: Option<Paging>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct Paging {
    first: Option<String>,
    index: Option<String>,
    count: Option<String>,
}

impl Listing {
    fn of(pubsub: &lonewolf_xmpp::stanza::ElementRef<'_, Arena>) -> TestResult<Self> {
        let mut xml = String::new();
        pubsub.write_xml(&mut xml)?;
        let items = pubsub.child("items", NAMESPACE)?.ok_or("missing items")?;
        let mut ids = Vec::new();
        for item in items.children()? {
            let lonewolf_xmpp::stanza::NodeRef::Element(item) = item? else {
                return Err("text among items".into());
            };
            ids.push(item.attribute("id", "")?.ok_or("missing id")?.to_owned());
        }
        let page = match pubsub.child("set", rsm::NAMESPACE)? {
            Some(set) => {
                let first = set.child("first", rsm::NAMESPACE)?;
                Some(Paging {
                    index: match &first {
                        Some(first) => first.attribute("index", "")?.map(String::from),
                        None => None,
                    },
                    first: match &first {
                        Some(first) => first.text()?.map(String::from),
                        None => None,
                    },
                    count: match set.child("count", rsm::NAMESPACE)? {
                        Some(count) => count.text()?.map(String::from),
                        None => None,
                    },
                })
            }
            None => None,
        };
        Ok(Self { ids, xml, page })
    }

    fn paging(&self) -> TestResult<&Paging> {
        self.page.as_ref().ok_or_else(|| "missing paging".into())
    }
}

fn submit(fields: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{NODE_CONFIG_FORM_TYPE}</value></field>{fields}</x>"
    )
}

fn field(var: &str, value: &str) -> String {
    format!("<field var='pubsub#{var}'><value>{value}</value></field>")
}

fn evictions<const N: usize>(node: &str, ids: [&str; N]) -> Vec<Event> {
    vec![Event::Evicted {
        node: node.into(),
        items: ids.map(String::from).into(),
    }]
}

fn set(content: &str) -> String {
    format!("<set xmlns='{}'>{content}</set>", rsm::NAMESPACE)
}

fn numbers(ids: std::ops::Range<usize>) -> Vec<String> {
    ids.map(|id| id.to_string()).collect()
}

/// Pages backwards through `items` and returns the pages, newest first.
fn pages(service: &Service, items: &str) -> TestResult<Vec<Listing>> {
    let mut pages = vec![service.list(items)?];
    while let Some(last) = pages.last()
        && last.paging()?.index.as_deref() != Some("0")
    {
        let first = last.paging()?.first.clone().ok_or("missing first")?;
        let next = service.list(&format!(
            "{items}{}",
            set(&format!("<before>{first}</before>"))
        ))?;
        assert!(!next.ids.is_empty());
        assert_ne!(next.ids, last.ids, "a page is repeated");
        pages.push(next);
    }
    Ok(pages)
}

#[test]
fn a_publish_creates_the_node_and_reports_the_item() -> TestResult {
    let service = Service::new()?;
    let (xml, events) = service
        .write(
            &Standing::Owner,
            "<publish node='n'><item id='current'><a xmlns='urn:a'/></item></publish>",
        )?
        .map_err(|_| "refused")?;
    assert_eq!(
        xml,
        format!(
            r#"<pubsub xmlns="{NAMESPACE}"><publish node="n"><item id="current"/></publish></pubsub>"#
        )
    );
    assert_eq!(
        events,
        [Event::Published {
            node: "n".into(),
            item: "current".into(),
            publisher: PUBLISHER.into(),
            published_at: 7,
        }]
    );
    let stored = block_on(async {
        let transaction = service.storage.begin_read().await?;
        let node = transaction.pubsub_node(SERVICE, "n").await?;
        let item = transaction.pubsub_item(SERVICE, "n", "current").await?;
        TestResult::Ok((node, item))
    })?;
    assert_eq!(
        stored
            .0
            .and_then(|node| NodeConfig::decode(&node.record))
            .as_ref(),
        Some(&service.profile.defaults)
    );
    let item = stored.1.ok_or("missing item")?;
    assert_eq!((item.publisher.as_str(), item.published_at), (PUBLISHER, 7));
    Ok(())
}

#[test]
fn a_created_node_has_the_default_settings_under_those_of_its_form() -> TestResult {
    let service = Service::new()?;
    assert_eq!(
        service.write(&Standing::Owner, "<create node='plain'/>")?,
        Ok((String::new(), Vec::new()))
    );
    assert_eq!(
        service.config("plain")?.as_ref(),
        Some(&service.profile.defaults)
    );
    service.create(
        "open",
        &format!(
            "{}{}",
            field("access_model", "open"),
            field("max_items", "2")
        ),
    )?;
    assert_eq!(
        service.config("open")?,
        Some(NodeConfig {
            access: AccessModel::Open,
            max_items: MaxItems::Count(NonZeroU32::new(2).ok_or("zero")?),
            ..service.profile.defaults.clone()
        })
    );
    assert_eq!(service.list("<items node='open'/>")?.ids, [""; 0]);
    service.fill("open", 0..3)?;
    assert_eq!(service.list("<items node='open'/>")?.ids, ["1", "2"]);
    Ok(())
}

#[test]
fn a_refused_creation_changes_nothing() -> TestResult {
    let mut service = Service::new()?;
    service.create("a", &field("title", "First"))?;
    service.fill("a", 0..1)?;
    service.create("b", "")?;
    let refused = |service: &Service, node: &str, fields: &str| -> TestResult<_> {
        let before = (service.usage()?, service.config("a")?);
        let actions = format!(
            "<create node='{node}'/><configure>{}</configure>",
            submit(fields)
        );
        let refusal = service.write(&Standing::Owner, &actions)?.err();
        assert_eq!((service.usage()?, service.config("a")?), before);
        Ok(refusal)
    };
    assert_eq!(
        refused(&service, &"n".repeat(256), "")?,
        Some(Refusal::TooLong)
    );
    let groups: String = (0..20)
        .map(|index| format!("<value>{index:0>1000}</value>"))
        .collect();
    let groups = format!("<field var='pubsub#roster_groups_allowed'>{groups}</field>");
    assert_eq!(refused(&service, "c", &groups)?, Some(Refusal::TooLong));

    let quota = service.profile.quota;
    let limit = usize::try_from(service.usage()?.bytes)?;
    service.profile.quota.max_bytes = NonZeroUsize::new(limit).ok_or("zero")?;
    assert_eq!(
        refused(&service, "c", "")?,
        Some(Refusal::ByteLimit { limit })
    );
    service.profile.quota = quota;

    service.create("c", "")?;
    assert_eq!(
        refused(&service, "d", "")?,
        Some(Refusal::NodeLimit { limit: 3 })
    );
    assert_eq!(
        refused(&service, "a", &field("title", "Second"))?,
        Some(Refusal::NodeExists)
    );
    assert_eq!(service.list("<items node='a'/>")?.ids, ["0"]);
    Ok(())
}

#[test]
fn a_configuration_form_shows_the_node_or_the_defaults() -> TestResult {
    let service = Service::new()?;
    service.create("n", &field("title", "Musings"))?;
    let form = |config: &NodeConfig| -> TestResult<String> {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let form = config.form_in(service.profile.access_models, &mut arena)?;
        let mut xml = String::new();
        form.resolve(&arena)?.write_xml(&mut xml)?;
        Ok(xml)
    };
    let titled = NodeConfig {
        title: "Musings".into(),
        ..service.profile.defaults.clone()
    };
    assert_eq!(
        service.form(&Standing::Owner, Some("n"))?,
        Ok(format!(
            r#"<pubsub xmlns="{OWNER_NAMESPACE}"><configure node="n">{}</configure></pubsub>"#,
            form(&titled)?
        ))
    );
    assert_eq!(
        service.form(&Standing::Owner, None)?,
        Ok(format!(
            r#"<pubsub xmlns="{OWNER_NAMESPACE}"><default>{}</default></pubsub>"#,
            form(&service.profile.defaults)?
        ))
    );
    assert_eq!(
        service.form(&Standing::Owner, Some("missing"))?,
        Err(Refusal::NodeMissing)
    );
    Ok(())
}

#[test]
fn a_reserved_node_starts_with_its_configuration_and_takes_only_its_access_model() -> TestResult {
    let mut service = Service::new()?;
    let reserved = NodeConfig {
        access: AccessModel::Whitelist,
        max_items: MaxItems::Max,
        ..presence_config()
    };
    service.profile.reserved = vec![("private", reserved.clone())];
    let access = |model| field("access_model", model);
    let publish_with = |node: &str, model| {
        let form = submit(&access(model)).replace("node_config", "publish-options");
        service.write(
            &Standing::Owner,
            &format!("<publish node='{node}'><item id='1'><a xmlns='urn:a'/></item></publish><publish-options>{form}</publish-options>"),
        )
    };
    let create_with = |model| {
        let form = submit(&access(model));
        service.write(
            &Standing::Owner,
            &format!("<create node='private'/><configure>{form}</configure>"),
        )
    };
    let unsupported = Some(Refusal::UnsupportedAccessModel);

    for model in ["open", "presence", "roster"] {
        assert_eq!(
            publish_with("private", model)?.err(),
            unsupported,
            "{model}"
        );
        assert_eq!(create_with(model)?.err(), unsupported, "{model}");
    }
    assert_eq!(service.config("private")?, None);
    service.publish("private", "1", "<a xmlns='urn:a'/>")?;
    assert_eq!(service.config("private")?, Some(reserved.clone()));
    assert!(publish_with("private", "whitelist")?.is_ok());

    for model in ["open", "presence", "roster"] {
        let configured = service.configure("private", &access(model))?;
        assert_eq!(configured.err(), unsupported, "{model}");
    }
    let changed = format!("{}{}", access("whitelist"), field("title", "Rooms"));
    assert_eq!(service.configure("private", &changed)?, Ok(Vec::new()));
    let titled = NodeConfig {
        title: "Rooms".into(),
        ..reserved
    };
    assert_eq!(service.config("private")?, Some(titled));
    let form = service
        .form(&Standing::Owner, Some("private"))?
        .map_err(|refusal| format!("{refusal:?}"))?;
    let offered = r#"<value>whitelist</value><option label="whitelist"><value>whitelist</value></option></field>"#;
    assert!(form.contains(offered), "{form}");

    assert!(publish_with("other", "open")?.is_ok());
    let other = service.config("other")?.ok_or("missing node")?;
    assert_eq!(other.access, AccessModel::Open);
    Ok(())
}

#[test]
fn the_largest_configuration_fits_one_form() -> TestResult {
    let service = Service::new()?;
    let groups: Vec<_> = (0..)
        .map(|index| format!("{index:x}"))
        .scan(0, |bytes, group| {
            *bytes += group.len() + 3;
            (*bytes < MAX_PUBSUB_NODE_RECORD_BYTES - 200).then_some(group)
        })
        .collect();
    let values: String = groups
        .iter()
        .map(|group| format!("<value>{group}</value>"))
        .collect();
    service.create(
        "n",
        &format!("<field var='pubsub#roster_groups_allowed'>{values}</field>"),
    )?;
    let form = service
        .form(&Standing::Owner, Some("n"))?
        .map_err(|refusal| format!("{refusal:?}"))?;
    assert!(groups.len() > 2_000);
    assert!(
        groups
            .iter()
            .all(|group| form.contains(&format!("<value>{group}</value>")))
    );
    Ok(())
}

#[test]
fn a_submitted_form_changes_only_the_settings_it_names() -> TestResult {
    let service = Service::new()?;
    service.create(
        "n",
        &format!(
            "{}{}{}",
            field("access_model", "open"),
            field("title", "Musings"),
            field("send_last_published_item", "never")
        ),
    )?;
    let created = service.config("n")?.ok_or("missing node")?;
    assert_eq!(
        service.configure("n", &field("access_model", "whitelist"))?,
        Ok(Vec::new())
    );
    let expected = NodeConfig {
        access: AccessModel::Whitelist,
        title: "Musings".into(),
        send_last_item: SendLastItem::Never,
        ..service.profile.defaults.clone()
    };
    assert_ne!(created, expected);
    assert_eq!(service.config("n")?.as_ref(), Some(&expected));

    assert_eq!(service.configure("n", "")?, Ok(Vec::new()));
    for (fields, refusal) in [
        (
            format!("{}{}", field("title", "Other"), field("max_items", "0")),
            Refusal::UnacceptableConfig,
        ),
        (
            format!(
                "{}{}",
                field("title", "Other"),
                field("access_model", "authorize")
            ),
            Refusal::UnsupportedAccessModel,
        ),
    ] {
        assert_eq!(service.configure("n", &fields)?, Err(refusal));
    }
    let cancel = |node: &str| {
        service.manage(
            &Standing::Owner,
            &format!(
                "<configure node='{node}'><x xmlns='jabber:x:data' type='cancel'>{}</x></configure>",
                field("title", "Other")
            ),
        )
    };
    assert_eq!(cancel("n")?, Ok(Vec::new()));
    assert_eq!(service.config("n")?.as_ref(), Some(&expected));

    assert_eq!(cancel("missing")?, Err(Refusal::NodeMissing));
    assert_eq!(service.configure("missing", "")?, Err(Refusal::NodeMissing));
    assert_eq!(service.config("missing")?, None);
    Ok(())
}

#[test]
fn a_lowered_item_limit_removes_and_reports_the_oldest_items() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..5)?;
    let ids = || TestResult::Ok(service.list("<items node='n'/>")?.ids);
    assert_eq!(
        service.configure("n", &field("max_items", "5"))?,
        Ok(Vec::new())
    );
    assert_eq!(
        service.configure("n", &field("max_items", "3"))?,
        Ok(evictions("n", ["0", "1"]))
    );
    assert_eq!(ids()?, ["2", "3", "4"]);
    assert_eq!(
        service.configure("n", &field("persist_items", "0"))?,
        Ok(evictions("n", ["2", "3"]))
    );
    assert_eq!(ids()?, ["4"]);
    assert_eq!(
        service.configure(
            "n",
            &format!(
                "{}{}",
                field("persist_items", "1"),
                field("max_items", "max")
            )
        )?,
        Ok(Vec::new())
    );
    service.fill("n", 5..9)?;
    assert_eq!(ids()?, ["4", "5", "6", "7", "8"]);
    Ok(())
}

/// Submits `fields` to a node with `created` settings and five items, after the operator lowers the limit to `ceiling`.
/// Returns the events and the items that are left.
fn configure_over_a_lowered_ceiling(
    created: &str,
    ceiling: u32,
    fields: &str,
) -> TestResult<(Vec<Event>, Vec<String>)> {
    let mut service = Service::new()?;
    service.create("n", created)?;
    service.fill("n", 0..5)?;
    service.profile.max_items = NonZeroU32::new(ceiling).ok_or("zero")?;
    let events = service
        .configure("n", fields)?
        .map_err(|refusal| format!("{refusal:?}"))?;
    Ok((events, service.list("<items node='n'/>")?.ids))
}

#[test]
fn a_form_that_lowers_the_limit_of_the_node_applies_a_limit_that_the_operator_lowered() -> TestResult
{
    let limit = |value| field("max_items", value);
    for (created, ceiling, fields, kept) in [
        (limit("5"), 2, limit("2"), 2),
        (limit("5"), 2, limit("3"), 2),
        (limit("5"), 2, limit("1"), 1),
        (limit("max"), 2, limit("2"), 2),
        (limit("max"), 2, limit("9"), 2),
        (limit("5"), 1, field("persist_items", "0"), 1),
        (limit("max"), 1, field("persist_items", "false"), 1),
        (
            limit("5"),
            2,
            format!("{}{}", limit("max"), field("persist_items", "0")),
            1,
        ),
    ] {
        assert_eq!(
            configure_over_a_lowered_ceiling(&created, ceiling, &fields)?,
            (
                vec![Event::Evicted {
                    node: "n".into(),
                    items: numbers(0..5 - kept),
                }],
                numbers(5 - kept..5)
            ),
            "{fields} over {created} with {ceiling}"
        );
    }
    Ok(())
}

#[test]
fn a_form_that_does_not_lower_the_limit_of_the_node_keeps_the_items_above_that_of_the_operator()
-> TestResult {
    let limit = |value| field("max_items", value);
    let title = field("title", "Musings");
    for (created, fields) in [
        (limit("5"), String::new()),
        (limit("5"), title.clone()),
        (limit("max"), title.clone()),
        (
            limit("5"),
            format!("{title}{}{}", limit("5"), field("persist_items", "1")),
        ),
        (limit("max"), format!("{title}{}", limit("max"))),
        (limit("5"), limit("6")),
        (limit("5"), limit("max")),
    ] {
        assert_eq!(
            configure_over_a_lowered_ceiling(&created, 2, &fields)?,
            (Vec::new(), numbers(0..5)),
            "{fields} over {created}"
        );
    }
    Ok(())
}

#[test]
fn a_configuration_over_the_byte_limit_is_refused() -> TestResult {
    let mut service = Service::new()?;
    service.create("n", "")?;
    let before = service.config("n")?;
    let limit = usize::try_from(service.usage()?.bytes)?;
    service.profile.quota.max_bytes = NonZeroUsize::new(limit).ok_or("zero")?;
    assert_eq!(
        service.configure("n", &field("title", "Musings"))?,
        Err(Refusal::ByteLimit { limit })
    );
    assert_eq!(service.config("n")?, before);
    assert_eq!(
        service.configure("n", &field("access_model", "open"))?,
        Ok(Vec::new())
    );
    Ok(())
}

#[test]
fn a_purge_empties_the_node_and_keeps_the_rest() -> TestResult {
    let service = Service::unlimited()?;
    service.create("n", &field("title", "Musings"))?;
    service.subscribe("n", "friend@denmark.example/desk")?;
    let before = service.config("n")?;
    service.fill("n", 0..3)?;
    service.fill("other", 0..1)?;
    for case in ["full", "already empty"] {
        assert_eq!(
            service.manage(&Standing::Owner, "<purge node='n'/>")?,
            Ok(vec![Event::Purged { node: "n".into() }]),
            "{case}"
        );
        assert_eq!(service.list("<items node='n'/>")?.ids, [""; 0], "{case}");
    }
    assert_eq!(service.config("n")?, before);
    assert_eq!(service.subscribers("n")?, ["friend@denmark.example/desk"]);
    assert_eq!(service.list("<items node='other'/>")?.ids, ["0"]);
    assert_eq!(
        service.manage(&Standing::Owner, "<purge node='missing'/>")?,
        Err(Refusal::NodeMissing)
    );
    Ok(())
}

#[test]
fn a_deleted_node_leaves_nothing_to_a_new_one_of_the_same_name() -> TestResult {
    let service = Service::unlimited()?;
    service.create("n", &field("title", "Musings"))?;
    service.fill("n", 0..3)?;
    service.subscribe("n", "friend@denmark.example/desk")?;
    service.fill("other", 0..1)?;
    assert_eq!(
        service.manage(&Standing::Owner, "<delete node='n'/>")?,
        Ok(vec![Event::Deleted { node: "n".into() }])
    );
    assert_eq!(
        service.read(&Standing::Owner, "<items node='n'/>")?,
        Err(Refusal::NodeMissing)
    );
    assert_eq!(
        service.manage(&Standing::Owner, "<delete node='n'/>")?,
        Err(Refusal::NodeMissing)
    );

    service.create("n", "")?;
    assert_eq!(service.list("<items node='n'/>")?.ids, [""; 0]);
    assert_eq!(service.subscribers("n")?, [""; 0]);
    assert_eq!(
        service.config("n")?.as_ref(),
        Some(&service.profile.defaults)
    );
    assert_eq!(service.list("<items node='other'/>")?.ids, ["0"]);
    Ok(())
}

#[test]
fn only_the_owner_manages_nodes() -> TestResult {
    let service = Service::new()?;
    service.create("open", &field("access_model", "open"))?;
    service.fill("open", 0..1)?;
    let before = (service.usage()?, service.config("open")?);
    for standing in [&COMPANY, &Standing::Other] {
        for node in ["open", "missing"] {
            assert_eq!(
                service.write(standing, &format!("<create node='{node}'/>"))?,
                Err(Refusal::Forbidden)
            );
            assert_eq!(service.form(standing, Some(node))?, Err(Refusal::Forbidden));
            for actions in [
                format!(
                    "<configure node='{node}'>{}</configure>",
                    submit(&field("max_items", "2"))
                ),
                format!(
                    "<configure node='{node}'><x xmlns='jabber:x:data' type='cancel'/></configure>"
                ),
                format!("<purge node='{node}'/>"),
                format!("<delete node='{node}'/>"),
            ] {
                assert_eq!(
                    service.manage(standing, &actions)?,
                    Err(Refusal::Forbidden),
                    "{actions}"
                );
            }
        }
        assert_eq!(service.form(standing, None)?, Err(Refusal::Forbidden));
    }
    assert_eq!((service.usage()?, service.config("open")?), before);
    Ok(())
}

#[test]
fn a_full_node_reports_the_items_it_dropped() -> TestResult {
    let service = Service::new()?;
    service.publish("n", "1", "<a xmlns='urn:a'/>")?;
    assert_eq!(
        service.publish("n", "1", "<b xmlns='urn:a'/>")?.len(),
        1,
        "a replaced item is not dropped"
    );
    assert_eq!(
        service.publish("n", "2", "<a xmlns='urn:a'/>")?[1..],
        evictions("n", ["1"])
    );
    assert_eq!(service.list("<items node='n'/>")?.ids, ["2"]);
    Ok(())
}

#[test]
fn generated_ids_are_long_and_never_repeat() -> TestResult {
    let service = Service::unlimited()?;
    let mut ids = BTreeSet::new();
    for _ in 0..8 {
        let (_, events) = service
            .write(
                &Standing::Owner,
                "<publish node='n'><item><a xmlns='urn:a'/></item></publish>",
            )?
            .map_err(|_| "refused")?;
        let Some(Event::Published { item, .. }) = events.first() else {
            return Err("missing event".into());
        };
        assert_eq!(item.len(), 32);
        assert!(item.bytes().all(|byte| byte.is_ascii_hexdigit()));
        ids.insert(item.clone());
    }
    assert_eq!(ids.len(), 8);
    assert_eq!(service.list("<items node='n'/>")?.ids.len(), 8);
    Ok(())
}

#[test]
fn a_generated_id_that_the_node_holds_is_not_used() -> TestResult {
    let service = Service::new()?;
    service.publish("n", "taken", "<a xmlns='urn:a'/>")?;
    let mut candidates = ["taken", "free"].into_iter();
    let id = block_on(async {
        let transaction = service.storage.begin_read().await?;
        TestResult::Ok(
            unused_id(
                &service.context(&Standing::Owner),
                "n",
                || candidates.next().map(String::from).ok_or(Refusal::Internal),
                &transaction,
            )
            .await,
        )
    })?;
    assert_eq!(id, Ok("free".into()));
    Ok(())
}

#[test]
fn publish_options_guard_only_an_existing_node() -> TestResult {
    let service = Service::new()?;
    let publish = |id: &str, model: &str| {
        service.write(
            &Standing::Owner,
            &format!(
                "<publish node='n'><item id='{id}'><a xmlns='urn:a'/></item></publish><publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE'><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var='pubsub#access_model'><value>{model}</value></field></x></publish-options>"
            ),
        )
    };
    assert!(publish("1", "whitelist")?.is_ok());
    assert_eq!(publish("2", "open")?, Err(Refusal::PreconditionNotMet));
    assert_eq!(service.list("<items node='n'/>")?.ids, ["1"]);
    assert!(publish("3", "whitelist")?.is_ok());
    Ok(())
}

#[test]
fn a_publish_cannot_turn_off_the_notice_of_a_deletion() -> TestResult {
    let service = Service::new()?;
    let publish = |node: &str, value: &str| {
        service.write(
            &Standing::Owner,
            &format!(
                "<publish node='{node}'><item id='{value}'><a xmlns='urn:a'/></item></publish><publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE'><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var='pubsub#notify_delete'><value>{value}</value></field></x></publish-options>"
            ),
        )
    };
    assert_eq!(publish("n", "false")?, Err(Refusal::UnacceptableConfig));
    assert_eq!(
        service.read(&Standing::Owner, "<items node='n'/>")?,
        Err(Refusal::NodeMissing)
    );
    for value in ["true", "1"] {
        assert!(publish("n", value)?.is_ok(), "{value}");
        assert_eq!(publish("n", "0")?, Err(Refusal::UnacceptableConfig));
        assert_eq!(service.list("<items node='n'/>")?.ids, [value]);
    }
    Ok(())
}

#[test]
fn a_payload_keeps_its_namespaces_language_and_space() -> TestResult {
    let service = Service::new()?;
    service
        .write(
            &Standing::Owner,
            "<publish node='n'><item id='1' xml:lang='en' xml:space='preserve'><x:tune xmlns:x='urn:x' x:rate='1'><x:artist> G &amp; F </x:artist></x:tune></item></publish>",
        )?
        .map_err(|_| "refused")?;
    assert_eq!(
        service.list("<items node='n'/>")?.xml,
        format!(
            r#"<pubsub xmlns="{NAMESPACE}"><items node="n"><item id="1"><x:tune xmlns:x="urn:x" xmlns="" x:rate="1" xml:lang="en" xml:space="preserve"><x:artist> G &amp; F </x:artist></x:tune></item></items></pubsub>"#
        )
    );
    assert_eq!(
        service.write(
            &Standing::Owner,
            "<publish node='n'><item id='1' xml:space='other'><a xmlns='urn:a'/></item></publish>",
        )?,
        Err(Refusal::InvalidSpace)
    );
    Ok(())
}

#[test]
fn limits_refuse_a_publish_and_leave_the_service_as_it_was() -> TestResult {
    let mut service = Service::new()?;
    service.profile.max_item_bytes = NonZeroUsize::new(100).ok_or("zero")?;
    let item = |node: &str, id: &str, text: &str| {
        format!(
            "<publish node='{node}'><item id='{id}'><a xmlns='urn:a'>{text}</a></item></publish>"
        )
    };
    let overhead = r#"<a xmlns="urn:a" xml:lang="" xml:space="default"></a>"#.len();
    let largest = "x".repeat(100 - overhead);
    service
        .write(&Standing::Owner, &item("a", "1", &largest))?
        .map_err(|_| "refused the largest payload")?;
    let before = service.usage()?;

    let too_big = item("b", "1", &format!("{largest}x"));
    assert_eq!(
        service.write(&Standing::Owner, &too_big)?,
        Err(Refusal::PayloadTooBig { limit: 100 })
    );
    let long_node = item(&"n".repeat(256), "1", "");
    assert_eq!(
        service.write(&Standing::Owner, &long_node)?,
        Err(Refusal::TooLong)
    );
    let long_item = item("b", &"i".repeat(2_048), "");
    assert_eq!(
        service.write(&Standing::Owner, &long_item)?,
        Err(Refusal::TooLong)
    );
    let groups: String = (0..20)
        .map(|index| format!("<value>{index:0>1000}</value>"))
        .collect();
    let long_config = format!(
        "{}<publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE'><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var='pubsub#roster_groups_allowed'>{groups}</field></x></publish-options>",
        item("b", "1", "")
    );
    assert!(groups.len() > MAX_PUBSUB_NODE_RECORD_BYTES);
    assert_eq!(
        service.write(&Standing::Owner, &long_config)?,
        Err(Refusal::TooLong)
    );
    assert_eq!(service.usage()?, before);

    for node in ["b", "c"] {
        service.publish(node, "1", "<a xmlns='urn:a'/>")?;
    }
    let before = service.usage()?;
    assert_eq!(
        service.write(&Standing::Owner, &item("d", "1", ""))?,
        Err(Refusal::NodeLimit { limit: 3 })
    );
    let limit = usize::try_from(before.bytes)?;
    service.profile.quota.max_bytes = NonZeroUsize::new(limit).ok_or("zero")?;
    assert_eq!(
        service.write(&Standing::Owner, &item("b", "1", "x"))?,
        Err(Refusal::ByteLimit { limit })
    );
    assert_eq!(service.usage()?, before);
    Ok(())
}

#[test]
fn a_refused_first_item_leaves_no_node() -> TestResult {
    let mut service = Service::new()?;
    service.profile.quota.max_bytes = NonZeroUsize::new(400).ok_or("zero")?;
    let actions = format!(
        "<publish node='n'><item id='1'><a xmlns='urn:a'>{}</a></item></publish>",
        "x".repeat(300)
    );
    assert_eq!(
        service.write(&Standing::Owner, &actions)?,
        Err(Refusal::ByteLimit { limit: 400 })
    );
    assert_eq!(
        service.read(&Standing::Owner, "<items node='n'/>")?,
        Err(Refusal::NodeMissing)
    );
    Ok(())
}

#[test]
fn a_retract_removes_the_item_and_reports_the_wish_to_notify() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..3)?;
    for (id, attribute, notify) in [(1, "notify='true'", true), (2, "", false)] {
        assert_eq!(
            service.write(
                &Standing::Owner,
                &format!("<retract node='n' {attribute}><item id='{id}'/></retract>")
            )?,
            Ok((
                String::new(),
                vec![Event::Retracted {
                    node: "n".into(),
                    items: vec![id.to_string()],
                    notify,
                }]
            ))
        );
    }
    assert_eq!(service.list("<items node='n'/>")?.ids, ["0"]);
    for actions in [
        "<retract node='n'><item id='1'/></retract>",
        "<retract node='missing'><item id='1'/></retract>",
    ] {
        assert_eq!(
            service.write(&Standing::Owner, actions)?,
            Err(Refusal::ItemMissing)
        );
    }
    Ok(())
}

#[test]
fn only_the_owner_writes_and_the_access_model_decides_who_reads() -> TestResult {
    let mut service = Service::new()?;
    for (node, access) in ["open", "presence", "whitelist"].into_iter().zip([
        AccessModel::Open,
        AccessModel::Presence,
        AccessModel::Whitelist,
    ]) {
        service.profile.defaults.access = access;
        service.publish(node, "1", "<a xmlns='urn:a'/>")?;
    }
    for standing in [&COMPANY, &Standing::Other] {
        for actions in [
            "<publish node='open'><item id='2'><a xmlns='urn:a'/></item></publish>",
            "<publish node='new'><item id='2'><a xmlns='urn:a'/></item></publish>",
            "<retract node='open'><item id='1'/></retract>",
            "<retract node='open'><item id='2'/></retract>",
        ] {
            assert_eq!(service.write(standing, actions)?, Err(Refusal::Forbidden));
        }
    }
    let read = |standing: &Standing<'_>, node: &str| -> TestResult<Result<usize, Refusal>> {
        Ok(service
            .read(standing, &format!("<items node='{node}'/>"))?
            .map(|listing| listing.ids.len()))
    };
    for node in ["open", "presence", "whitelist"] {
        assert_eq!(read(&Standing::Owner, node)?, Ok(1), "{node}");
    }
    assert_eq!(read(&COMPANY, "open")?, Ok(1));
    assert_eq!(read(&Standing::Other, "open")?, Ok(1));
    assert_eq!(read(&COMPANY, "presence")?, Ok(1));
    assert_eq!(
        read(&Standing::Other, "presence")?,
        Err(Refusal::PresenceRequired)
    );
    assert_eq!(read(&COMPANY, "whitelist")?, Err(Refusal::ClosedNode));
    Ok(())
}

#[test]
fn a_retrieval_without_items_or_node_is_told_apart() -> TestResult {
    let service = Service::new()?;
    service.fill("n", 0..1)?;
    let named = service.list("<items node='n'><item id='missing'/></items>")?;
    assert_eq!((named.ids.len(), named.page), (0, None));
    service
        .write(
            &Standing::Owner,
            "<retract node='n'><item id='0'/></retract>",
        )?
        .map_err(|_| "refused")?;
    let empty = service.list("<items node='n'/>")?;
    assert_eq!(
        empty.xml,
        format!(r#"<pubsub xmlns="{NAMESPACE}"><items node="n"/></pubsub>"#)
    );
    assert_eq!(
        service.read(&Standing::Owner, "<items node='missing'/>")?,
        Err(Refusal::NodeMissing)
    );
    Ok(())
}

#[test]
fn a_limited_retrieval_returns_the_newest_items_oldest_first() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..5)?;
    let all = service.list("<items node='n'/>")?;
    assert_eq!((all.ids, all.page), (numbers(0..5), None));
    let two = service.list("<items node='n' max_items='2'/>")?;
    assert_eq!((two.ids, two.page), (numbers(3..5), None));
    let many = service.list("<items node='n' max_items='9'/>")?;
    assert_eq!((many.ids, many.page), (numbers(0..5), None));

    service.fill("n", 1..2)?;
    assert_eq!(
        service.list("<items node='n'/>")?.ids,
        ["0", "2", "3", "4", "1"],
        "a republished item is the newest one"
    );
    let named = service
        .list("<items node='n'><item id='1'/><item id='9'/><item id='3'/><item id='0'/></items>")?;
    assert_eq!(
        (named.ids, named.page),
        (vec!["0".into(), "3".into(), "1".into()], None)
    );
    Ok(())
}

#[test]
fn a_requested_page_size_is_followed_backwards() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..7)?;
    for items in [
        "<items node='n'/>".to_owned(),
        format!(
            "<items node='n'>{}</items>",
            (0..7)
                .map(|id| format!("<item id='{id}'/>"))
                .collect::<String>()
        ),
    ] {
        let page = |position: &str| {
            service.list(&format!(
                "{items}{}",
                set(&format!("<max>3</max>{position}"))
            ))
        };
        let newest = page("")?;
        assert_eq!(newest.ids, numbers(4..7));
        assert_eq!(newest, page("<before/>")?);
        let paging = newest.paging()?;
        assert_eq!(paging.index.as_deref(), Some("4"));
        assert_eq!(paging.count.as_deref(), Some("7"));

        let first = paging.first.as_deref().ok_or("missing first")?;
        let middle = page(&format!("<before>{first}</before>"))?;
        assert_eq!(middle.ids, numbers(1..4));
        assert_eq!(middle.paging()?.index, None);

        let first = middle.paging()?.first.as_deref().ok_or("missing first")?;
        let oldest = page(&format!("<before>{first}</before>"))?;
        assert_eq!(oldest.ids, numbers(0..1));
        assert_eq!(oldest.paging()?.index.as_deref(), Some("0"));

        let first = oldest.paging()?.first.as_deref().ok_or("missing first")?;
        let nothing = page(&format!("<before>{first}</before>"))?;
        assert!(nothing.ids.is_empty());
        assert_eq!(
            nothing.paging()?,
            &Paging {
                count: Some("7".into()),
                ..Paging::default()
            }
        );
        let counted = service.list(&format!("{items}{}", set("<max>0</max>")))?;
        assert!(counted.ids.is_empty());
        assert_eq!(counted.paging()?.count.as_deref(), Some("7"));
    }
    Ok(())
}

#[test]
fn a_position_survives_changes_to_the_items_around_it() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..6)?;
    let newest = service.list(&format!("<items node='n'/>{}", set("<max>2</max>")))?;
    assert_eq!(newest.ids, ["4", "5"]);
    let first = newest.paging()?.first.clone().ok_or("missing first")?;
    service
        .write(
            &Standing::Owner,
            "<retract node='n'><item id='4'/></retract>",
        )?
        .map_err(|_| "refused")?;
    service.fill("n", 6..8)?;
    let rest = service.list(&format!(
        "<items node='n'/>{}",
        set(&format!("<before>{first}</before>"))
    ))?;
    assert_eq!(rest.ids, numbers(0..4));
    Ok(())
}

#[test]
fn paging_other_than_backwards_is_refused() -> TestResult {
    let service = Service::unlimited()?;
    service.fill("n", 0..2)?;
    for (position, expected) in [
        ("<after>1</after>", Refusal::UnsupportedPaging),
        ("<after/>", Refusal::UnsupportedPaging),
        ("<index>0</index>", Refusal::UnsupportedPaging),
        ("<before>first</before>", Refusal::ItemMissing),
    ] {
        assert_eq!(
            service.read(
                &Standing::Owner,
                &format!("<items node='n'/>{}", set(position))
            )?,
            Err(expected),
            "{position}"
        );
    }
    Ok(())
}

#[test]
fn a_reply_holds_a_fixed_number_of_items() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_items = NonZeroU32::new(1_100).ok_or("zero")?;
    service.fill("n", 0..MAX_REPLY_ITEMS + 10)?;
    let pages = pages(&service, "<items node='n'/>")?;
    let ids: Vec<_> = pages.iter().map(|page| page.ids.clone()).collect();
    assert_eq!(ids, [numbers(10..MAX_REPLY_ITEMS + 10), numbers(0..10)],);
    let asked = service.list("<items node='n' max_items='1030'/>")?;
    assert_eq!(asked.ids.len(), MAX_REPLY_ITEMS);
    assert!(asked.page.is_some());
    Ok(())
}

#[test]
fn a_reply_holds_a_fixed_number_of_bytes_without_a_gap() -> TestResult {
    let service = Service::unlimited()?;
    let sizes = [60_000, 100, 60_000, 30_000, 60_000, 200, 60_000];
    for (id, size) in sizes.iter().enumerate() {
        let payload = format!("<a xmlns='urn:a'>{}</a>", "x".repeat(*size));
        service.publish("n", &id.to_string(), &payload)?;
    }
    let named = format!(
        "<items node='n'>{}</items>",
        ["2", "6", "0", "4", "1", "3", "5"]
            .map(|id| format!("<item id='{id}'/>"))
            .concat()
    );
    for items in ["<items node='n'/>", &named] {
        let pages = pages(&service, items)?;
        let ids: Vec<_> = pages.iter().map(|page| page.ids.clone()).collect();
        assert_eq!(ids, [numbers(4..7), numbers(1..4), numbers(0..1)]);
        assert_eq!(pages[0].paging()?.index.as_deref(), Some("4"));
        assert_eq!(pages[0].paging()?.count.as_deref(), Some("7"));
    }
    Ok(())
}

#[test]
fn a_small_item_older_than_one_left_out_waits_for_its_page() -> TestResult {
    let service = Service::unlimited()?;
    for (id, size) in [("d", 100), ("a", 60_000), ("b", 60_000), ("c", 60_000)] {
        let payload = format!("<a xmlns='urn:a'>{}</a>", "x".repeat(size));
        service.publish("n", id, &payload)?;
    }
    let named = "<items node='n'><item id='a'/><item id='b'/><item id='c'/><item id='d'/></items>";
    for items in ["<items node='n'/>", named] {
        let ids: Vec<_> = pages(&service, items)?
            .into_iter()
            .map(|page| page.ids)
            .collect();
        assert_eq!(ids, [["b", "c"], ["d", "a"]]);
    }
    Ok(())
}

#[test]
fn an_item_larger_than_a_reply_gets_a_page_of_its_own() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_item_bytes = NonZeroUsize::new(200_000).ok_or("zero")?;
    for (id, size) in [("a", 100), ("b", 180_000), ("c", 100)] {
        let payload = format!("<a xmlns='urn:a'>{}</a>", "x".repeat(size));
        service.publish("n", id, &payload)?;
    }
    let ids: Vec<_> = pages(&service, "<items node='n'/>")?
        .into_iter()
        .map(|page| page.ids)
        .collect();
    assert_eq!(ids, [["c"], ["b"], ["a"]]);
    Ok(())
}

#[test]
fn only_text_makes_an_item_larger_than_its_limit_for_markup() -> TestResult {
    const LIMIT: usize = 240_000;
    let mut service = Service::unlimited()?;
    service.profile.max_item_bytes = NonZeroUsize::new(LIMIT).ok_or("zero")?;
    service.profile.reserved = vec![("small", service.profile.defaults.clone())];
    let publish = |node: &str, payload: &str| {
        let actions = format!("<publish node='{node}'><item id='1'>{payload}</item></publish>");
        service.write(&Standing::Owner, &actions)
    };
    // As it is stored, with `markup` bytes besides the text.
    let payload = |markup: usize, text: &str| {
        let (start, end) = (
            r#"<a xmlns="urn:a" xml:lang="" xml:space="default"><b c=""#,
            r#""/></a>"#,
        );
        let value = "v".repeat(markup - start.len() - end.len());
        format!("{start}{value}{}{text}</a>", &end[..3])
    };
    for (node, limit) in [("n", LIMIT), ("small", MAX_MARKUP_BYTES)] {
        for text in ["t".repeat(limit - 100), "é".repeat(limit / 2 - 50)] {
            let largest = payload(100, &text);
            assert_eq!(largest.len(), limit);
            assert!(publish(node, &largest)?.is_ok());
            let items = format!("<items node='{node}'/>");
            assert!(service.list(&items)?.xml.contains(&text));
            assert_eq!(
                publish(node, &payload(101, &text))?.err(),
                Some(Refusal::PayloadTooBig { limit })
            );
        }
    }
    for text in ["", &"t".repeat(100_000)] {
        // An escape counts as markup for all but the character that it stands for.
        for (escape, most) in [("", MAX_MARKUP_BYTES), ("&lt;", MAX_MARKUP_BYTES - 3)] {
            let text = format!("{escape}{text}");
            assert!(publish("n", &payload(most, &text))?.is_ok());
            assert_eq!(
                publish("n", &payload(most + 1, &text))?.err(),
                Some(Refusal::PayloadTooComplex)
            );
        }
    }
    Ok(())
}

#[test]
fn long_item_ids_count_toward_the_bytes_of_a_reply() -> TestResult {
    let service = Service::unlimited()?;
    for id in 0..70 {
        service.publish("n", &format!("{id:0>2000}"), "<a xmlns='urn:a'/>")?;
    }
    let pages = pages(&service, "<items node='n'/>")?;
    assert_eq!(pages.len(), 2);
    assert_eq!(pages.iter().map(|page| page.ids.len()).sum::<usize>(), 70);
    assert!(pages.iter().all(|page| page.xml.len() < 160_000));
    Ok(())
}

#[test]
fn dense_items_are_paged_before_they_fill_the_reply_arena() -> TestResult {
    let service = Service::unlimited()?;
    for payload in ["<a/>".repeat(16_000), "<a b=''/>".repeat(7_200)] {
        for id in 0..2 {
            let payload = format!("<r xmlns='urn:r'>{payload}</r>");
            service.publish("n", &id.to_string(), &payload)?;
        }
        let ids: Vec<_> = pages(&service, "<items node='n'/>")?
            .into_iter()
            .map(|page| page.ids)
            .collect();
        assert_eq!(ids, [["1"], ["0"]]);
    }
    Ok(())
}

#[test]
fn an_item_over_a_lowered_limit_is_still_readable_and_retractable() -> TestResult {
    let mut service = Service::unlimited()?;
    let payload = format!("<a xmlns='urn:a'>{}</a>", "x".repeat(1_000));
    service.publish("n", "large", &payload)?;
    service.fill("n", 0..3)?;
    service.profile.max_item_bytes = NonZeroUsize::new(100).ok_or("zero")?;
    service.profile.max_items = NonZeroU32::MIN;
    service.profile.quota.max_bytes = NonZeroUsize::MIN;

    let listing = service.list("<items node='n'/>")?;
    assert_eq!(listing.ids, ["large", "0", "1", "2"]);
    assert!(listing.xml.contains(&"x".repeat(1_000)));
    assert!(
        service
            .write(
                &Standing::Owner,
                "<retract node='n'><item id='large'/></retract>"
            )?
            .is_ok()
    );
    Ok(())
}

#[test]
fn a_record_or_item_that_does_not_decode_is_a_storage_failure() -> TestResult {
    let service = Service::new()?;
    service.fill("item", 0..1)?;
    block_on(async {
        let quota = service.profile.quota;
        let mut transaction = service.storage.begin_write().await?;
        transaction
            .create_pubsub_node(SERVICE, "record", b"broken", quota)
            .await?;
        let item = NewPubsubItem {
            id: "0",
            publisher: PUBLISHER,
            published_at: 0,
            payload: "<broken",
        };
        transaction
            .put_pubsub_item(SERVICE, "item", item, NonZeroUsize::MIN, quota)
            .await?;
        transaction.commit().await?;
        TestResult::Ok(())
    })?;
    for (node, operation) in [
        ("record", "pubsub_node_decode"),
        ("item", "pubsub_item_decode"),
    ] {
        assert_eq!(
            service.read(&Standing::Owner, &format!("<items node='{node}'/>"))?,
            Err(Refusal::corrupt(operation))
        );
    }
    assert_eq!(
        service.write(
            &Standing::Owner,
            "<publish node='record'><item id='1'><a xmlns='urn:a'/></item></publish>"
        )?,
        Err(Refusal::corrupt("pubsub_node_decode"))
    );
    assert_eq!(
        service.form(&Standing::Owner, Some("record"))?,
        Err(Refusal::corrupt("pubsub_node_decode"))
    );
    assert_eq!(
        service.configure("record", &field("title", "Musings"))?,
        Err(Refusal::corrupt("pubsub_node_decode"))
    );
    for (actions, event) in [
        (
            "<purge node='record'/>",
            Event::Purged {
                node: "record".into(),
            },
        ),
        (
            "<delete node='record'/>",
            Event::Deleted {
                node: "record".into(),
            },
        ),
    ] {
        assert_eq!(
            service.manage(&Standing::Owner, actions)?,
            Ok(vec![event]),
            "a node that does not decode can still be removed"
        );
    }
    Ok(())
}

const FRIEND: &str = "friend@denmark.example";

fn done<T>(answer: Result<T, Refusal>) -> TestResult<T> {
    answer.map_err(|refusal| format!("{refusal:?}").into())
}

fn wish(action: &str, node: &str, jid: &str) -> String {
    format!("<{action} node='{node}' jid='{jid}'/>")
}

/// A service whose nodes take up to `subscriptions`, with the open node `n`.
fn shared(subscriptions: usize) -> TestResult<Service> {
    let mut service = Service::new()?;
    service.profile.quota.max_subscriptions =
        NonZeroUsize::new(subscriptions).ok_or("no subscriptions")?;
    service.create("n", &field("access_model", "open"))?;
    Ok(service)
}

#[test]
fn a_subscription_is_stored_once_and_only_a_new_full_jid_is_owed_an_item() -> TestResult {
    let service = shared(8)?;
    let desk = "friend@denmark.example/desk";
    let ask = |jid| service.change_subscription(&COMPANY, desk, &wish("subscribe", "n", jid));
    assert_eq!(
        ask("Friend@DENMARK.example/desk")?,
        Ok(Some(desk.to_owned()))
    );
    let before = service.usage()?;
    assert_eq!(ask(desk)?, Ok(None));
    assert_eq!(service.usage()?, before);
    assert_eq!(ask(FRIEND)?, Ok(None));
    assert_eq!(service.subscribers("n")?, [FRIEND, desk]);

    let remove = |jid| service.change_subscription(&COMPANY, desk, &wish("unsubscribe", "n", jid));
    assert_eq!(
        remove("friend@denmark.example/phone")?,
        Err(Refusal::NotSubscribed)
    );
    assert_eq!(remove(desk)?, Ok(None));
    assert_eq!(remove(desk)?, Err(Refusal::NotSubscribed));
    assert_eq!(service.subscribers("n")?, [FRIEND]);
    Ok(())
}

#[test]
fn a_requester_changes_only_its_own_subscriptions() -> TestResult {
    let service = shared(8)?;
    service.subscribe("n", "other@denmark.example/desk")?;
    let before = service.usage()?;
    let ask = |action, node, jid| {
        service.change_subscription(
            &COMPANY,
            "friend@denmark.example/desk",
            &wish(action, node, jid),
        )
    };
    for jid in [
        "other@denmark.example/desk",
        "other@denmark.example",
        "friend@denmark.example.evil/desk",
        "denmark.example",
        "friend@denmark.example/",
        "@denmark.example",
        "",
    ] {
        assert_eq!(
            ask("subscribe", "n", jid)?,
            Err(Refusal::InvalidJid),
            "{jid}"
        );
        assert_eq!(
            ask("unsubscribe", "n", jid)?,
            Err(Refusal::Forbidden),
            "{jid}"
        );
        for action in ["subscribe", "unsubscribe"] {
            assert_eq!(ask(action, "missing", jid)?, Err(Refusal::NodeMissing));
        }
    }
    assert_eq!(service.usage()?, before);
    Ok(())
}

#[test]
fn who_may_not_read_a_node_may_not_subscribe_to_it() -> TestResult {
    let service = shared(8)?;
    let groups = "<field var='pubsub#roster_groups_allowed'><value>Friends</value></field>";
    let stranger = &Standing::Other;
    let outsider = &Standing::Contact { groups: &["Work"] };
    for (model, standing, expected) in [
        ("open", stranger, Some(Refusal::PresenceRequired)),
        ("presence", stranger, Some(Refusal::PresenceRequired)),
        ("whitelist", stranger, Some(Refusal::PresenceRequired)),
        ("open", outsider, None),
        ("presence", outsider, None),
        ("roster", outsider, Some(Refusal::NotInRosterGroup)),
        ("roster", &COMPANY, None),
        ("whitelist", &COMPANY, Some(Refusal::ClosedNode)),
        ("whitelist", &Standing::Owner, None),
    ] {
        done(service.configure("n", &format!("{}{groups}", field("access_model", model)))?)?;
        let jid = "friend@denmark.example/desk";
        let answer = service.change_subscription(standing, jid, &wish("subscribe", "n", jid))?;
        assert_eq!(answer.err(), expected, "{model}");
        let expected: &[&str] = if expected.is_none() { &[jid] } else { &[] };
        assert_eq!(service.subscribers("n")?, expected, "{model}");
        if !expected.is_empty() {
            done(service.change_subscription(&COMPANY, jid, &wish("unsubscribe", "n", jid))?)?;
        }
    }
    Ok(())
}

#[test]
fn a_fifth_address_replaces_the_oldest_of_its_requester() -> TestResult {
    let service = shared(8)?;
    service.subscribe("n", "friend@denmark.example.org/desk")?;
    service.subscribe("n", "friend@denmark.exampl/desk")?;
    service.subscribe("n", "friend@denmark.example0/desk")?;
    let ask =
        |jid: &str| service.change_subscription(&COMPANY, FRIEND, &wish("subscribe", "n", jid));
    let own = || {
        let mut own = service.subscribers("n")?;
        own.retain(|jid| jid.split('/').next() == Some(FRIEND));
        TestResult::Ok(own)
    };
    let resource = |name| format!("{FRIEND}/{name}");
    for jid in [&resource("d"), FRIEND, &resource("a"), &resource("c")] {
        done(ask(jid)?)?;
    }
    done(ask(&resource("d"))?)?;
    done(ask(&resource("b"))?)?;
    assert_eq!(
        own()?,
        [FRIEND, &resource("a"), &resource("b"), &resource("c")]
    );
    done(ask(&resource("e"))?)?;
    done(ask(&resource("f"))?)?;
    assert_eq!(
        own()?,
        [resource("b"), resource("c"), resource("e"), resource("f")]
    );
    assert_eq!(service.subscribers("n")?.len(), 7);
    Ok(())
}

#[test]
fn a_full_node_refuses_new_subscribers_but_still_replaces_the_addresses_of_the_others() -> TestResult
{
    let service = shared(5)?;
    let ask = |jid: &str| service.change_subscription(&COMPANY, jid, &wish("subscribe", "n", jid));
    for resource in ["a", "b", "c", "d"] {
        done(ask(&format!("{FRIEND}/{resource}"))?)?;
    }
    done(ask("second@denmark.example/desk")?)?;
    let before = service.usage()?;
    assert_eq!(
        ask("third@denmark.example/desk")?,
        Err(Refusal::TooManySubscriptions)
    );
    assert_eq!(
        ask("second@denmark.example/phone")?,
        Err(Refusal::TooManySubscriptions)
    );
    assert_eq!(service.usage()?, before);
    done(ask(&format!("{FRIEND}/e"))?)?;
    assert_eq!(service.subscribers("n")?.len(), 5);
    Ok(())
}

#[test]
fn subscriptions_of_contacts_leave_half_of_the_bytes_to_the_owner() -> TestResult {
    let mut service = shared(64)?;
    let used = service.usage()?.bytes;
    let ask = |service: &Service, standing: &Standing<'_>, user: usize| {
        let jid = format!("{user}@denmark.example/{}", "r".repeat(1_000));
        service.change_subscription(standing, &jid, &wish("subscribe", "n", &jid))
    };
    done(ask(&service, &COMPANY, 1)?)?;
    let row = service.usage()?.bytes - used;
    let limit = usize::try_from(2 * (used + 2 * row))?;
    service.profile.quota.max_bytes = NonZeroUsize::new(limit).ok_or("no bytes")?;
    done(ask(&service, &COMPANY, 2)?)?;
    assert_eq!(
        ask(&service, &COMPANY, 3)?,
        Err(Refusal::TooManySubscriptions)
    );
    done(ask(&service, &Standing::Owner, 3)?)?;
    Ok(())
}

#[test]
fn a_deletion_names_the_node_and_the_subscribers_that_storage_forgets() -> TestResult {
    let service = shared(8)?;
    service.subscribe("n", "friend@denmark.example/desk")?;
    let (number, former) = block_on(async {
        let mut transaction = service.storage.begin_write().await?;
        let stored = transaction.pubsub_node(SERVICE, "n").await?;
        let applied = delete(&service.context(&Standing::Owner), "n", &mut transaction)
            .await
            .map_err(|refusal| format!("{refusal:?}"))?;
        TestResult::Ok((stored.map(|stored| stored.number), applied.former))
    })?;
    let former = former.ok_or("not deleted")?;
    assert_eq!(Some(former.number), number);
    assert_eq!(former.subscribers, ["friend@denmark.example/desk"]);
    Ok(())
}

impl Service {
    fn discover(
        &self,
        standing: &Standing<'_>,
        node: &str,
        before: Option<&str>,
    ) -> TestResult<Result<String, Refusal>> {
        let paging = before.map(|before| rsm::Request {
            max: None,
            position: rsm::Position::Before(before),
        });
        self.describe(async |transaction, response| {
            discover_items(&self.context(standing), node, paging, transaction, response).await
        })
    }

    fn describe(
        &self,
        answer: impl AsyncFnOnce(
            &Metered<'_>,
            &mut Arena<GlobalChunkAllocator>,
        ) -> Result<Element, Refusal>,
    ) -> TestResult<Result<String, Refusal>> {
        let mut response = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let answer = block_on(async {
            let transaction = self.storage.begin_read().await?;
            TestResult::Ok(answer(&self.metered(&transaction), &mut response).await)
        })?;
        Ok(match answer {
            Ok(element) => {
                let mut xml = String::new();
                element.resolve(&response)?.write_xml(&mut xml)?;
                Ok(xml)
            }
            Err(refusal) => Err(refusal),
        })
    }
}

#[test]
fn a_node_is_described_to_those_who_may_read_it() -> TestResult {
    let service = shared(8)?;
    service.publish("n", "a&quot;b", "<a xmlns='urn:a'/>")?;
    let info = |standing: &Standing<'_>, node: &str| {
        service.describe(async |transaction, response| {
            discover_node(&service.context(standing), node, transaction, response).await
        })
    };
    let leaf = r#"<query xmlns="http://jabber.org/protocol/disco#info" node="n"><identity category="pubsub" type="leaf"/><feature var="http://jabber.org/protocol/pubsub"/></query>"#;
    let items = r#"<query xmlns="http://jabber.org/protocol/disco#items" node="n"><item jid="service.example" name="a&quot;b"/></query>"#;
    for standing in [&Standing::Owner, &COMPANY, &Standing::Other] {
        assert_eq!(info(standing, "n")?.as_deref(), Ok(leaf));
        assert_eq!(service.discover(standing, "n", None)?.as_deref(), Ok(items));
        assert_eq!(info(standing, "missing")?, Err(Refusal::NodeMissing));
        assert_eq!(
            service.discover(standing, "missing", None)?,
            Err(Refusal::NodeMissing)
        );
    }
    done(service.configure("n", &field("access_model", "whitelist"))?)?;
    assert_eq!(info(&COMPANY, "n")?, Err(Refusal::ClosedNode));
    assert_eq!(
        service.discover(&COMPANY, "n", None)?,
        Err(Refusal::ClosedNode)
    );
    Ok(())
}

/// Counts the bytes of the rows that a request reads.
struct Metered<'a> {
    transaction: &'a <RedbStorage as Storage>::Read,
    bytes: &'a AtomicUsize,
}

impl Metered<'_> {
    fn count(&self, row: &[&str], value: usize) {
        let bytes = row.iter().map(|part| part.len()).sum::<usize>() + value;
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    fn count_item(&self, service: &str, node: &str, item: &StoredPubsubItem) {
        let StoredPubsubItem { id, publisher, .. } = item;
        self.count(&[service, node, id, publisher], item.payload.len());
    }
}

impl PubsubReads for Metered<'_> {
    async fn pubsub_node(
        &self,
        service: &str,
        node: &str,
    ) -> Result<Option<StoredPubsubNode>, PubsubError> {
        let found = self.transaction.pubsub_node(service, node).await?;
        if let Some(stored) = &found {
            self.count(&[service, node], stored.record.len());
        }
        Ok(found)
    }

    async fn pubsub_nodes_after(
        &self,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<StoredPubsubNode>, PubsubError> {
        unreachable!("no read of a node lists all of them")
    }

    async fn pubsub_item(
        &self,
        service: &str,
        node: &str,
        item: &str,
    ) -> Result<Option<StoredPubsubItem>, PubsubError> {
        let found = self.transaction.pubsub_item(service, node, item).await?;
        if let Some(item) = &found {
            self.count_item(service, node, item);
        }
        Ok(found)
    }

    async fn pubsub_last_item(
        &self,
        _: &str,
        _: &str,
    ) -> Result<Option<StoredPubsubItem>, PubsubError> {
        unreachable!("no request asks only for the last item")
    }

    async fn pubsub_items_before(
        &self,
        service: &str,
        node: &str,
        before: Option<u64>,
        limits: PubsubPageLimits,
    ) -> Result<PubsubItemPage, PubsubError> {
        let page = self
            .transaction
            .pubsub_items_before(service, node, before, limits)
            .await?;
        for item in &page.items {
            self.count_item(service, node, item);
        }
        Ok(page)
    }

    async fn pubsub_item_ids_before(
        &self,
        service: &str,
        node: &str,
        before: Option<u64>,
        limit: NonZeroUsize,
        max_bytes: NonZeroUsize,
    ) -> Result<PubsubItemIdPage, PubsubError> {
        let page = self
            .transaction
            .pubsub_item_ids_before(service, node, before, limit, max_bytes)
            .await?;
        for (sequence, id) in &page.items {
            self.count(&[service, node, id], size_of_val(sequence));
        }
        Ok(page)
    }

    async fn pubsub_subscription(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Option<Vec<u8>>, PubsubError> {
        unreachable!("no read of a node looks at its subscriptions")
    }

    async fn pubsub_subscriptions_after(
        &self,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: NonZeroUsize,
    ) -> Result<Vec<(String, Vec<u8>)>, PubsubError> {
        unreachable!("no read of a node looks at its subscriptions")
    }

    async fn pubsub_usage(&self, _: &str) -> Result<PubsubUsage, PubsubError> {
        unreachable!("no read of a node looks at the quota")
    }
}

fn naming(ids: impl IntoIterator<Item = String>) -> String {
    let items: String = ids
        .into_iter()
        .map(|id| format!("<item id='{id}'/>"))
        .collect();
    format!("<items node='n'>{items}</items>")
}

fn text(bytes: usize) -> String {
    format!("<a xmlns='urn:a'>{}</a>", "x".repeat(bytes))
}

#[test]
fn many_large_items_are_named_in_one_request_that_reads_few_of_them() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_items = NonZeroU32::new(64).ok_or("zero")?;
    let id = |item: usize| format!("{:02}", (item * 7) % 60);
    for item in 0..60 {
        service.publish("n", &id(item), &text(60_000))?;
    }
    let every = naming((0..60).map(id));

    let newest = service.list(&every)?;
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 600_000, "{read}");
    assert_eq!(newest.ids, [id(58), id(59)]);
    let paging = newest.paging()?;
    assert_eq!(paging.index.as_deref(), Some("58"));
    assert_eq!(paging.count.as_deref(), Some("60"));

    let pages = pages(&service, &every)?;
    let ids: Vec<_> = pages
        .iter()
        .rev()
        .flat_map(|page| page.ids.clone())
        .collect();
    assert_eq!(ids, (0..60).map(id).collect::<Vec<_>>());
    for page in &pages {
        assert_eq!(page.paging()?.count.as_deref(), Some("60"));
    }
    Ok(())
}

#[test]
fn small_items_are_all_returned_from_a_node_with_many_large_ones() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_items = NonZeroU32::new(128).ok_or("zero")?;
    for item in 0..40 {
        service.publish("n", &format!("small-{item:02}"), &text(100))?;
        service.publish("n", &format!("large-{item:02}"), &text(60_000))?;
    }
    let small = || (0..40).map(|item| format!("small-{item:02}"));
    let listing = service.list(&naming(small()))?;
    assert_eq!((listing.ids, listing.page), (small().collect(), None));
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 20_000, "{read}");
    Ok(())
}

#[test]
fn named_items_far_back_in_a_long_node_are_never_reported_as_missing() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_items = NonZeroU32::new(256).ok_or("zero")?;
    let old = |item: usize| format!("old-{item}");
    for item in 0..6 {
        service.publish("n", &old(item), &text(60_000))?;
    }
    let long = |item: usize| format!("{item:0>2000}");
    for item in 0..150 {
        service.publish("n", &long(item), &text(1))?;
    }

    assert_eq!(
        service.read(&Standing::Owner, &naming((0..6).map(old)))?,
        Err(Refusal::NamedTooLarge)
    );
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 700_000, "{read}");
    let mixed = naming((0..6).map(old).chain([long(149)]));
    let newest = service.list(&mixed)?;
    assert_eq!(newest.ids, [long(149)]);
    let paging = newest.paging()?;
    assert_eq!((&paging.index, &paging.count), (&None, &None));
    let first = paging.first.as_deref().ok_or("missing first")?;
    let before = set(&format!("<before>{first}</before>"));
    assert_eq!(
        service.read(&Standing::Owner, &format!("{mixed}{before}"))?,
        Err(Refusal::NamedTooLarge)
    );
    let few = service.list(&naming((0..2).map(old)))?;
    assert_eq!((few.ids, few.page), (vec![old(0), old(1)], None));

    let pages = pages(&service, &naming((0..150).map(long)))?;
    let first = pages[0].paging()?;
    assert_eq!((&first.index, &first.count), (&None, &None));
    let ids: Vec<_> = pages
        .iter()
        .rev()
        .flat_map(|page| page.ids.clone())
        .collect();
    assert_eq!(ids, (0..150).map(long).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn short_items_of_a_node_with_a_long_name_are_read_in_bounded_parts() -> TestResult {
    let mut service = Service::unlimited()?;
    let node = "n".repeat(255);
    service.fill(&node, 0..MAX_REPLY_ITEMS)?;
    service.profile.max_items = NonZeroU32::MIN;
    let items = format!("<items node='{node}'/>");
    let newest = service.list(&items)?;
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 270_000, "{read}");
    assert_eq!(newest.paging()?.count.as_deref(), Some("1024"));
    let ids: Vec<_> = pages(&service, &items)?
        .into_iter()
        .rev()
        .flat_map(|page| page.ids)
        .collect();
    assert_eq!(ids, numbers(0..MAX_REPLY_ITEMS));

    let listed = service
        .discover(&Standing::Owner, &node, None)?
        .map_err(|_| "refused")?;
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 270_000, "{read}");
    assert!(listed.contains("<count>1024</count>"));
    Ok(())
}

#[test]
fn many_named_items_with_long_rows_are_read_in_bounded_parts() -> TestResult {
    let service = Service::unlimited()?;
    let node = "n".repeat(200);
    let id = |item: usize| format!("{item:04}");
    for item in 0..MAX_REPLY_ITEMS {
        service.publish(&node, &id(item), &text(40))?;
    }
    let every = naming((0..MAX_REPLY_ITEMS).map(id)).replace("node='n'", &format!("node='{node}'"));
    let newest = service.list(&every)?;
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 770_000, "{read}");
    assert_eq!(newest.paging()?.count.as_deref(), Some("1024"));
    let ids: Vec<_> = pages(&service, &every)?
        .into_iter()
        .rev()
        .flat_map(|page| page.ids)
        .collect();
    assert_eq!(ids, (0..MAX_REPLY_ITEMS).map(id).collect::<Vec<_>>());
    Ok(())
}

#[test]
fn a_list_of_large_items_reads_only_their_ids() -> TestResult {
    let mut service = Service::unlimited()?;
    service.profile.max_items = NonZeroU32::new(64).ok_or("zero")?;
    for item in 0..12 {
        service.publish("n", &format!("{item:02}"), &text(60_000))?;
    }
    let list = service
        .discover(&Standing::Owner, "n", None)?
        .map_err(|_| "refused")?;
    assert_eq!(list.matches("<item ").count(), 12);
    assert!(!list.contains("<set"), "{list}");
    let read = service.read_bytes.load(Ordering::Relaxed);
    assert!(read < 1_000, "{read}");
    Ok(())
}

#[test]
fn the_items_of_a_node_are_listed_in_pages_of_a_bounded_size() -> TestResult {
    let mut service = Service::unlimited()?;
    let max_items = NonZeroU32::new(4_096).ok_or("no items")?;
    service.profile.max_items = max_items;
    let id = |item: usize| format!("{item:04}{}", "&amp;".repeat(120));
    for item in 0..350 {
        service.publish("n", &id(item), "<a xmlns='urn:a'/>")?;
    }
    let page = service
        .discover(&Standing::Owner, "n", None)?
        .map_err(|_| "refused")?;
    assert!(page.len() > MAX_REPLY_BYTES - 1_000, "{}", page.len());
    assert!(page.len() < MAX_REPLY_BYTES + 1_000, "{}", page.len());
    assert!(page.contains("<count>350</count>"));
    let listed = page.matches("<item ").count();
    let first = page
        .split_once("</first>")
        .and_then(|(head, _)| head.rsplit_once('>'))
        .map(|(_, first)| first.to_owned())
        .ok_or("missing position")?;
    let rest = service
        .discover(&Standing::Owner, "n", Some(&first))?
        .map_err(|_| "refused")?;
    assert_eq!(listed + rest.matches("<item ").count(), 350);
    assert!(rest.contains(r#"name="0000&amp;"#));
    assert!(page.contains(r#"name="0349&amp;"#));
    Ok(())
}
