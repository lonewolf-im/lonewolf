// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;

use futures_executor::block_on;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountWrites, NewAccount};
use lonewolf_storage::pubsub::{PubsubReads, PubsubUsage, PubsubWrites};
use lonewolf_storage::roster::{
    RosterItem, RosterJid, RosterQuota, RosterSubscription, RosterWrites, SubscriptionState,
};
use lonewolf_storage::{RedbStorage, WriteTransaction};
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{Parsed, ParserConfig, parse_element};
use lonewolf_xmpp::stanza::RoutedStanza;
use prometheus_client::registry::Registry;

use super::*;
use crate::delivery::{
    BoundResource, DeliveryError, DeliveryFuture, DeliveryHandle, SessionLookup, SessionTag,
    StanzaFactory,
};
use crate::discovery::Discovery;
use crate::iq::IqErrorPayload;
use crate::iq::tests::run_set;
use crate::{EnableError, ExtensionFuture, ExtensionRegistry, Extensions, HostSelection};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
pub(super) type TestRegistry = ExtensionRegistry<GlobalChunkAllocator, RedbStorage>;

const ALICE: &str = "alice@example.com";
const DESK: &str = "alice@example.com/desk";
const PUBLISH: &str =
    "<publish node='n'><item id='1'><tune xmlns='urn:test:tune'>Aria</tune></item></publish>";
const RETRACT: &str = "<retract node='n'><item id='1'/></retract>";
const ITEMS: &str = "<items node='n'/>";
const CREATE: &str = "<create node='n'/>";
const CONFIGURE: &str = "<configure node='n'><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var='pubsub#max_items'><value>2</value></field></x></configure>";
const FORM: &str = "<configure node='n'/>";
const DEFAULT: &str = "<default/>";
const DELETE: &str = "<delete node='n'/>";
const PURGE: &str = "<purge node='n'/>";

pub(super) struct NoRouting;

impl HostLookup for NoRouting {
    fn is_local_host(&self, domain: &str) -> bool {
        domain == "example.com"
    }
}

impl SessionLookup for NoRouting {
    fn resources<'a>(
        &'a self,
        _account: &'a AccountKey,
    ) -> ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>> {
        panic!("a personal service must not inspect sessions")
    }
}

impl DeliveryHandle<GlobalChunkAllocator> for NoRouting {
    fn arena(&self) -> Result<Arena<GlobalChunkAllocator>, DeliveryError> {
        panic!("a reply must not send stanzas")
    }

    fn tag_session<'a>(&'a self, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("a reply must not tag sessions")
    }

    fn to_available<'a>(&'a self, _: RoutedStanza<GlobalChunkAllocator>) -> DeliveryFuture<'a> {
        panic!("a reply must not send stanzas")
    }

    fn to_tagged<'a>(
        &'a self,
        _: SessionTag,
        _: RoutedStanza<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        panic!("a reply must not send stanzas")
    }

    fn push_to_tagged<'a>(
        &'a self,
        _: &'a AccountKey,
        _: SessionTag,
        _: StanzaFactory<GlobalChunkAllocator>,
    ) -> DeliveryFuture<'a> {
        panic!("a reply must not send stanzas")
    }

    fn retire_tagged<'a>(&'a self, _: &'a AccountKey, _: SessionTag) -> DeliveryFuture<'a> {
        panic!("a reply must not retire sessions")
    }

    fn current_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("a reply must not send presence")
    }

    fn unavailable_presence<'a>(&'a self, _: &'a AccountKey, _: &'a str) -> DeliveryFuture<'a> {
        panic!("a reply must not send presence")
    }
}

pub(super) fn key(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

pub(super) fn contact(value: &str) -> TestResult<RosterJid> {
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(RosterJid::from(jid.resolve(&arena)?))
}

pub(super) async fn parse(xml: &str) -> TestResult<Parsed<Element, GlobalChunkAllocator>> {
    Ok(parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4_194_304).ok_or("zero maximum")?,
            arena: Default::default(),
        },
        GlobalChunkAllocator,
    )
    .await?)
}

pub(super) fn enable(
    names: &[&str],
    settings: &[(&str, Option<&str>)],
) -> Result<BTreeMap<String, TestRegistry>, EnableError> {
    let mut catalog = Extensions::default();
    for factory in crate::builtin("0.0.0") {
        catalog
            .register_factory(factory)
            .expect("distinct extensions");
    }
    let names: Vec<_> = names.iter().map(|name| (*name).to_owned()).collect();
    let options: Vec<_> = settings
        .iter()
        .map(|(_, setting)| {
            setting
                .map(|setting| {
                    (
                        NAME.to_owned(),
                        toml::from_str::<toml::Table>(setting).expect("valid TOML fixture"),
                    )
                })
                .into_iter()
                .collect::<BTreeMap<_, _>>()
        })
        .collect();
    let selections: Vec<_> = settings
        .iter()
        .zip(&options)
        .map(|((domain, _), options)| HostSelection {
            domain,
            extensions: &names,
            options,
        })
        .collect();
    catalog.enable(&selections)
}

const ALL: [&str; 3] = ["roster", "disco", "pep"];

/// Returns the reply payload and the accounts whose turn the effects took, after the commit and the effects of a success.
pub(super) async fn exchange(
    handler: &dyn IqHandler<GlobalChunkAllocator, RedbStorage>,
    kind: IqRequestType,
    addresses: [&str; 2],
    payload: &str,
    storage: &RedbStorage,
    sessions: &dyn SessionLookup,
    delivery: &dyn DeliveryHandle<GlobalChunkAllocator>,
) -> TestResult<Result<(String, Vec<AccountKey>), IqError>> {
    let routing = (sessions, delivery);
    let nothing = async || Ok(());
    exchange_while(handler, kind, addresses, payload, storage, routing, nothing).await
}

/// Does an exchange, with `meanwhile` between the look at the snapshot and the write transaction of a `set`.
pub(super) async fn exchange_while(
    handler: &dyn IqHandler<GlobalChunkAllocator, RedbStorage>,
    kind: IqRequestType,
    addresses: [&str; 2],
    payload: &str,
    storage: &RedbStorage,
    (sessions, delivery): (
        &dyn SessionLookup,
        &dyn DeliveryHandle<GlobalChunkAllocator>,
    ),
    meanwhile: impl AsyncFnOnce() -> TestResult,
) -> TestResult<Result<(String, Vec<AccountKey>), IqError>> {
    let reply = commit_while(
        handler, kind, addresses, payload, storage, sessions, meanwhile,
    );
    let (xml, effects) = match reply.await? {
        Ok(reply) => reply,
        Err(error) => return Ok(Err(error)),
    };
    (effects.deliver)(delivery)
        .await
        .map_err(|_| "failed effects")?;
    Ok(Ok((xml, effects.accounts)))
}

/// Does an exchange until its commit is over, and returns the effects that are still to run.
pub(super) async fn commit_while(
    handler: &dyn IqHandler<GlobalChunkAllocator, RedbStorage>,
    kind: IqRequestType,
    [sender, target]: [&str; 2],
    payload: &str,
    storage: &RedbStorage,
    sessions: &dyn SessionLookup,
    meanwhile: impl AsyncFnOnce() -> TestResult,
) -> TestResult<Result<(String, Effects<GlobalChunkAllocator>), IqError>> {
    let mut identities = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
    let sender = Jid::parse_in(sender, &mut identities)?;
    let target = Jid::parse_in(target, &mut identities)?;
    let payload = parse(payload).await?;
    let discovery = Discovery::default();
    let request = || -> TestResult<_> {
        Ok(IqRequest {
            sender: sender.resolve(&identities)?,
            target: target.resolve(&identities)?,
            discovery: &discovery,
            sessions,
            requester: None,
            lang: None,
            space: None,
            received_at: std::time::SystemTime::UNIX_EPOCH,
            payload: payload.value().resolve(payload.arena())?,
        })
    };
    let mut response = Arena::try_new(Default::default())?;
    let reply = match kind {
        IqRequestType::Get => {
            let transaction = storage.begin_read().await?;
            handler.get(request()?, &transaction, &mut response).await
        }
        IqRequestType::Set => {
            run_set(
                handler,
                request,
                storage,
                &NoRouting,
                &mut response,
                meanwhile,
            )
            .await?
        }
    };
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => return Ok(Err(error)),
    };
    assert!(reply.results.is_empty());
    let mut xml = String::new();
    if let Some(payload) = reply.payload {
        payload.resolve(&response)?.write_xml(&mut xml)?;
    }
    Ok(Ok((xml, reply.effects)))
}

struct Harness {
    storage: RedbStorage,
    registry: TestRegistry,
    _directory: tempfile::TempDir,
}

impl Harness {
    async fn new(options: Option<&str>) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("pep.redb"))?;
        let mut transaction = storage.begin_write().await?;
        for account in [ALICE, "from@example.com", "stranger@example.com"] {
            transaction
                .create_account(NewAccount {
                    key: key(account)?,
                    credentials: ScramCredentials::new(ScramVerifier::Sha1(
                        ScramSha1Verifier::new(
                            [11; 16],
                            SCRAM_POLICY_ITERATIONS,
                            [12; 20],
                            [13; 20],
                        ),
                    )),
                })
                .await?;
        }
        for (jid, state) in [
            ("from@example.com", SubscriptionState::From),
            ("both@remote.example", SubscriptionState::Both),
            ("to@example.com", SubscriptionState::To),
            ("none@example.com", SubscriptionState::None),
        ] {
            let item = RosterItem {
                jid: contact(jid)?,
                name: None,
                groups: Vec::new(),
                subscription: RosterSubscription {
                    state,
                    ..RosterSubscription::default()
                },
            };
            transaction
                .put_roster_item(&key(ALICE)?, &item, RosterQuota::default())
                .await?;
        }
        transaction.commit().await?;
        let registry = enable(&ALL, &[("example.com", options)])?
            .remove("example.com")
            .ok_or("missing host")?;
        Ok(Self {
            storage,
            registry,
            _directory: directory,
        })
    }

    fn handler(
        &self,
        kind: IqRequestType,
        namespace: &str,
    ) -> TestResult<&dyn IqHandler<GlobalChunkAllocator, RedbStorage>> {
        Ok(self
            .registry
            .iq()
            .find(IqScope::Account, kind, namespace, "pubsub")
            .ok_or("missing route")?
            .as_ref())
    }

    async fn ask(
        &self,
        kind: IqRequestType,
        sender: &str,
        actions: &str,
    ) -> TestResult<Result<String, IqError>> {
        self.ask_in(NAMESPACE, kind, sender, actions).await
    }

    async fn ask_in(
        &self,
        namespace: &str,
        kind: IqRequestType,
        sender: &str,
        actions: &str,
    ) -> TestResult<Result<String, IqError>> {
        let handler = self.handler(kind, namespace)?;
        let payload = format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>");
        let reply = exchange(
            handler,
            kind,
            [sender, ALICE],
            &payload,
            &self.storage,
            &NoRouting,
            &NoRouting,
        )
        .await?;
        Ok(reply.map(|(xml, _)| xml))
    }

    /// Asks for a `set` without a write transaction.
    async fn refuse_early(
        &self,
        namespace: &str,
        [sender, target]: [&str; 2],
        actions: &str,
    ) -> TestResult<Result<(), IqError>> {
        let mut identities = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let sender = Jid::parse_in(sender, &mut identities)?;
        let target = Jid::parse_in(target, &mut identities)?;
        let payload = parse(&format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>")).await?;
        let request = IqRequest {
            sender: sender.resolve(&identities)?,
            target: target.resolve(&identities)?,
            discovery: &Discovery::default(),
            sessions: &NoRouting,
            requester: None,
            lang: None,
            space: None,
            received_at: std::time::SystemTime::UNIX_EPOCH,
            payload: payload.value().resolve(payload.arena())?,
        };
        Ok(self
            .handler(IqRequestType::Set, namespace)?
            .refuse_set(request, &self.storage, &NoRouting)
            .await)
    }

    async fn usage(&self) -> TestResult<PubsubUsage> {
        let transaction = self.storage.begin_read().await?;
        Ok(transaction.pubsub_usage(ALICE).await?)
    }

    fn requests(&self) -> TestResult<Vec<String>> {
        let mut metrics = Registry::default();
        for source in self.registry.collectors() {
            metrics.register_collector(source.collector());
        }
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &metrics)?;
        Ok(output
            .lines()
            .filter_map(|line| line.strip_prefix("pep_requests_total"))
            .map(String::from)
            .collect())
    }
}

fn hidden() -> IqError {
    StanzaErrorCondition::ServiceUnavailable.into()
}

#[test]
fn accounts_are_routed_without_a_destination_rule_and_advertise_their_service() -> TestResult {
    let registries = enable(&ALL, &[("example.com", None), ("other.example", None)])?;
    let registry = &registries["example.com"];
    for namespace in [NAMESPACE, OWNER_NAMESPACE] {
        for kind in [IqRequestType::Get, IqRequestType::Set] {
            let find = |scope| registry.iq().find(scope, kind, namespace, "pubsub");
            assert!(find(IqScope::Account).is_some());
            assert!(find(IqScope::Server).is_none());
            assert_eq!(
                registry.iq().destination_rule(kind, namespace, "pubsub"),
                None
            );
        }
    }
    let discovery = registry.discovery();
    let pubsub_features = |scope| {
        discovery
            .features(scope)
            .iter()
            .filter_map(|feature| feature.strip_prefix("http://jabber.org/protocol/pubsub"))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        pubsub_features(DiscoScope::Account),
        [
            "",
            "#access-open",
            "#access-presence",
            "#access-roster",
            "#access-whitelist",
            "#auto-create",
            "#auto-subscribe",
            "#config-node",
            "#config-node-max",
            "#create-and-configure",
            "#create-nodes",
            "#delete-items",
            "#delete-nodes",
            "#filtered-notifications",
            "#item-ids",
            "#last-published",
            "#multi-items",
            "#persistent-items",
            "#presence-notifications",
            "#presence-subscribe",
            "#publish",
            "#publish-options",
            "#pubsub-on-a-jid",
            "#purge-nodes",
            "#retract-items",
            "#retrieve-default",
            "#retrieve-items",
            "#rsm",
            "#subscribe",
        ]
    );
    assert_eq!(pubsub_features(DiscoScope::Server), ["#publish-options"]);
    for scope in [DiscoScope::Account, DiscoScope::Server] {
        assert!(discovery.identities(scope).contains(&IDENTITY));
    }
    let [first] = registry.collectors() else {
        return Err("expected one metrics source".into());
    };
    assert!(Arc::ptr_eq(
        first,
        &registries["other.example"].collectors()[0]
    ));
    Ok(())
}

#[test]
fn the_roster_and_service_discovery_are_required() {
    for (names, dependency) in [
        (["disco", "pep"], roster::NAME),
        (["roster", "pep"], disco::NAME),
    ] {
        assert_eq!(
            enable(&names, &[("example.com", None)])
                .err()
                .map(|error| error.source),
            Some(RegistrationError::MissingDependency {
                extension: NAME,
                dependency,
            })
        );
    }
}

#[test]
fn a_node_starts_with_the_defaults_of_personal_eventing() {
    let profile = PepOptions::default().profile();
    assert_eq!(
        profile.defaults,
        NodeConfig {
            access: AccessModel::Presence,
            roster_groups: Vec::new(),
            persist_items: true,
            max_items: MaxItems::Count(NonZeroU32::MIN),
            send_last_item: SendLastItem::OnSubAndPresence,
            deliver_notifications: true,
            deliver_payloads: true,
            notify_retract: false,
            title: String::new(),
            payload_type: String::new(),
        }
    );
    assert_eq!(profile.access_models, AccessModel::ALL);
    assert_eq!(profile.max_items.get(), 1_024);
    assert_eq!(profile.max_item_bytes.get(), 240_000);
    assert_eq!(profile.quota.max_nodes.get(), 128);
    assert_eq!(profile.quota.max_bytes.get(), 4_194_304);
}

#[test]
fn options_reject_unknown_and_zero_values() {
    for options in [
        "max_node = 1",
        "max_nodes = 0",
        "max_items = 0",
        "max_item_bytes = 0",
        "max_bytes = 0",
        "max_items = 4294967296",
    ] {
        let error = enable(&ALL, &[("example.com", Some(options))]).err();
        assert!(
            matches!(
                error.map(|error| error.source),
                Some(RegistrationError::InvalidOptions {
                    extension: NAME,
                    ..
                })
            ),
            "{options}"
        );
    }
}

#[test]
fn the_owner_publishes_reads_and_retracts() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        assert_eq!(
            test.ask(IqRequestType::Set, DESK, PUBLISH).await?,
            Ok(format!(
                r#"<pubsub xmlns="{NAMESPACE}"><publish node="n"><item id="1"/></publish></pubsub>"#
            ))
        );
        let transaction = test.storage.begin_read().await?;
        let item = transaction
            .pubsub_item(ALICE, "n", "1")
            .await?
            .ok_or("missing item")?;
        assert_eq!(item.publisher, DESK);
        assert!(item.published_at > 1_700_000_000);
        assert_eq!(
            test.ask(IqRequestType::Get, "alice@example.com/phone", ITEMS)
                .await?,
            Ok(format!(
                r#"<pubsub xmlns="{NAMESPACE}"><items node="n"><item id="1"><tune xmlns="urn:test:tune" xml:lang="" xml:space="default">Aria</tune></item></items></pubsub>"#
            ))
        );
        assert_eq!(
            test.ask(IqRequestType::Set, DESK, RETRACT).await?,
            Ok(String::new())
        );
        assert_eq!(
            test.requests()?,
            [
                r#"{operation="publish",outcome="ok"} 1"#,
                r#"{operation="retract",outcome="ok"} 1"#,
                r#"{operation="items",outcome="ok"} 1"#,
            ]
        );
        Ok(())
    })
}

#[test]
fn the_owner_manages_nodes() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        let done = Ok(String::new());
        assert_eq!(test.ask(IqRequestType::Set, DESK, CREATE).await?, done);
        let manage = async |kind, actions| test.ask_in(OWNER_NAMESPACE, kind, DESK, actions).await;
        let max_items = |count| format!(r#"var="pubsub#max_items"><value>{count}</value></field>"#);
        for (configure, count) in [(None, 1), (Some(CONFIGURE), 2)] {
            if let Some(configure) = configure {
                assert_eq!(manage(IqRequestType::Set, configure).await?, done);
            }
            let form = manage(IqRequestType::Get, FORM)
                .await?
                .map_err(|_| "refused form")?;
            assert!(
                form.starts_with(&format!(
                    r#"<pubsub xmlns="{OWNER_NAMESPACE}"><configure node="n"><x "#
                )),
                "{form}"
            );
            assert!(form.contains(&max_items(count)), "{form}");
        }
        let defaults = manage(IqRequestType::Get, DEFAULT)
            .await?
            .map_err(|_| "refused form")?;
        assert!(
            defaults.starts_with(&format!(
                r#"<pubsub xmlns="{OWNER_NAMESPACE}"><default><x "#
            )),
            "{defaults}"
        );
        assert!(defaults.contains(&max_items(1)), "{defaults}");
        assert_eq!(manage(IqRequestType::Set, PURGE).await?, done);
        assert_eq!(manage(IqRequestType::Set, DELETE).await?, done);
        assert_eq!(test.usage().await?, PubsubUsage::default());
        assert_eq!(
            test.requests()?,
            [
                r#"{operation="create",outcome="ok"} 1"#,
                r#"{operation="configure",outcome="ok"} 3"#,
                r#"{operation="default",outcome="ok"} 1"#,
                r#"{operation="delete",outcome="ok"} 1"#,
                r#"{operation="purge",outcome="ok"} 1"#,
            ]
        );
        Ok(())
    })
}

#[test]
fn an_action_of_the_other_stanza_type_is_malformed() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.ask(IqRequestType::Set, DESK, CREATE)
            .await?
            .map_err(|_| "refused")?;
        let before = test.usage().await?;
        for (namespace, kind, actions) in [
            (NAMESPACE, IqRequestType::Get, PUBLISH),
            (NAMESPACE, IqRequestType::Get, RETRACT),
            (NAMESPACE, IqRequestType::Get, "<create node='new'/>"),
            (NAMESPACE, IqRequestType::Set, ITEMS),
            (OWNER_NAMESPACE, IqRequestType::Get, CONFIGURE),
            (OWNER_NAMESPACE, IqRequestType::Get, DELETE),
            (OWNER_NAMESPACE, IqRequestType::Get, PURGE),
            (OWNER_NAMESPACE, IqRequestType::Set, FORM),
            (OWNER_NAMESPACE, IqRequestType::Set, DEFAULT),
        ] {
            let error = test
                .ask_in(namespace, kind, DESK, actions)
                .await?
                .expect_err("wrong type accepted");
            assert_eq!(error.condition(), StanzaErrorCondition::BadRequest);
            assert_eq!(error.payload(), IqErrorPayload::Omit);
        }
        assert_eq!(test.usage().await?, before);
        Ok(())
    })
}

const CONTACT: &str = "from@example.com/desk";
const STRANGER: &str = "stranger@example.com/desk";

impl Harness {
    /// Publishes an item in one node for each access model, which has the name of the model.
    async fn publish_everywhere(&self) -> TestResult {
        for model in ["open", "presence", "roster", "whitelist"] {
            let actions = format!(
                "<publish node='{model}'><item id='1'><a xmlns='urn:a'/></item></publish><publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var='pubsub#access_model'><value>{model}</value></field><field var='pubsub#roster_groups_allowed'><value>Friends</value></field></x></publish-options>"
            );
            self.ask(IqRequestType::Set, DESK, &actions)
                .await?
                .map_err(|_| "refused")?;
        }
        Ok(())
    }
}

fn lists_item(reply: String) -> bool {
    reply.contains("<item id=\"1\">")
}

fn refused<T>(refusal: Refusal) -> Result<T, IqError> {
    Err(IqError::without_payload(refusal.into()))
}

#[test]
fn contacts_change_nothing_but_their_subscriptions() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.ask(IqRequestType::Set, DESK, PUBLISH)
            .await?
            .map_err(|_| "refused")?;
        let before = test.usage().await?;
        for sender in [CONTACT, "both@remote.example/desk", "both@remote.example"] {
            for (namespace, kind, actions) in [
                (NAMESPACE, IqRequestType::Set, PUBLISH),
                (NAMESPACE, IqRequestType::Set, "<publish node='n'/>"),
                (NAMESPACE, IqRequestType::Set, "<publish node='new'/>"),
                (NAMESPACE, IqRequestType::Set, RETRACT),
                (
                    NAMESPACE,
                    IqRequestType::Set,
                    "<retract node='missing'><item id='1'/></retract>",
                ),
                (NAMESPACE, IqRequestType::Set, CREATE),
                (NAMESPACE, IqRequestType::Set, "<create node='new'/>"),
                (NAMESPACE, IqRequestType::Set, "<create/>"),
                (OWNER_NAMESPACE, IqRequestType::Get, FORM),
                (
                    OWNER_NAMESPACE,
                    IqRequestType::Get,
                    "<configure node='missing'/>",
                ),
                (OWNER_NAMESPACE, IqRequestType::Get, DEFAULT),
                (OWNER_NAMESPACE, IqRequestType::Set, CONFIGURE),
                (OWNER_NAMESPACE, IqRequestType::Set, DELETE),
                (
                    OWNER_NAMESPACE,
                    IqRequestType::Set,
                    "<delete node='missing'/>",
                ),
                (OWNER_NAMESPACE, IqRequestType::Set, "<delete/>"),
                (OWNER_NAMESPACE, IqRequestType::Set, PURGE),
                (OWNER_NAMESPACE, IqRequestType::Get, "<subscriptions/>"),
                (OWNER_NAMESPACE, IqRequestType::Set, "<affiliations/>"),
            ] {
                assert_eq!(
                    test.ask_in(namespace, kind, sender, actions).await?,
                    refused(Refusal::Forbidden),
                    "{sender}: {actions}"
                );
            }
        }
        assert_eq!(test.usage().await?, before);
        Ok(())
    })
}

#[test]
fn contacts_learn_why_they_cannot_read_a_node() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.publish_everywhere().await?;
        let before = test.usage().await?;
        for (node, expected) in [
            ("open", None),
            ("presence", None),
            ("roster", Some(Refusal::NotInRosterGroup)),
            ("whitelist", Some(Refusal::ClosedNode)),
            ("missing", Some(Refusal::NodeMissing)),
        ] {
            let items = format!("<items node='{node}'/>");
            let read = test.ask(IqRequestType::Get, CONTACT, &items).await?;
            match expected {
                None => assert!(read.is_ok_and(lists_item), "{node}"),
                Some(refusal) => {
                    let error = read.expect_err("read accepted");
                    let repeated = error.payload() == IqErrorPayload::Include;
                    assert_eq!(repeated, node == "missing", "{node}");
                    assert_eq!(*error.handler_error(), refusal.into(), "{node}");
                    let subscribe = format!("<subscribe node='{node}' jid='{CONTACT}'/>");
                    let answer = test.ask(IqRequestType::Set, CONTACT, &subscribe).await?;
                    assert_eq!(answer, refused(refusal), "{node}");
                }
            }
        }
        assert_eq!(test.usage().await?, before);

        let mut transaction = test.storage.begin_write().await?;
        let friend = RosterItem {
            jid: contact("from@example.com")?,
            name: None,
            groups: vec!["Friends".into()],
            subscription: RosterSubscription {
                state: SubscriptionState::From,
                ..RosterSubscription::default()
            },
        };
        transaction
            .put_roster_item(&key(ALICE)?, &friend, RosterQuota::default())
            .await?;
        transaction.commit().await?;
        let read = test
            .ask(IqRequestType::Get, CONTACT, "<items node='roster'/>")
            .await?;
        assert!(read.is_ok_and(lists_item));
        Ok(())
    })
}

#[test]
fn everyone_else_sees_no_service_whatever_the_request() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.publish_everywhere().await?;
        let mut transaction = test.storage.begin_write().await?;
        transaction
            .create_pubsub_node(
                ALICE,
                "broken",
                b"broken",
                PepOptions::default().profile().quota,
            )
            .await?;
        transaction.commit().await?;
        let before = test.usage().await?;
        for sender in [
            "to@example.com/desk",
            "none@example.com/desk",
            STRANGER,
            "alice@example.com.evil.example/desk",
            "alice@remote.example/desk",
            "example.com",
        ] {
            let hides = async |namespace, kind, actions: &str| {
                assert_eq!(
                    test.ask_in(namespace, kind, sender, actions).await?,
                    Err(hidden()),
                    "{sender}: {actions}"
                );
                if kind == IqRequestType::Set {
                    for target in [ALICE, "nobody@example.com"] {
                        let early = test.refuse_early(namespace, [sender, target], actions);
                        assert_eq!(early.await?, Err(hidden()), "{sender}: {target}: {actions}");
                    }
                }
                TestResult::Ok(())
            };
            for node in ["presence", "roster", "whitelist", "broken", "missing"] {
                for actions in [
                    format!("<items node='{node}'/>"),
                    format!("<items node='{node}'><item id='1'/></items>"),
                    format!("<items node='{node}' max_items='0'/>"),
                    format!(
                        "<items node='{node}'/><set xmlns='http://jabber.org/protocol/rsm'><after>1</after></set>"
                    ),
                ] {
                    hides(NAMESPACE, IqRequestType::Get, &actions).await?;
                }
                for actions in [
                    format!("<subscribe node='{node}' jid='{sender}'/>"),
                    format!("<subscribe node='{node}' jid='{ALICE}'/>"),
                ] {
                    hides(NAMESPACE, IqRequestType::Set, &actions).await?;
                }
            }
            for node in ["open", "presence", "roster", "whitelist", "missing"] {
                for actions in [
                    format!(
                        "<publish node='{node}'><item id='1'><a xmlns='urn:a'/></item></publish>"
                    ),
                    format!("<publish node='{node}'/>"),
                    format!("<retract node='{node}'><item id='1'/></retract>"),
                    format!("<create node='{node}'/>"),
                    format!("<unsubscribe node='{node}' jid='{sender}'/>"),
                    format!("<subscribe node='{node}'/>"),
                    format!("<subscribe node='{node}' jid='{sender}'/><options/>"),
                    format!("<items node='{node}'/>"),
                ] {
                    hides(NAMESPACE, IqRequestType::Set, &actions).await?;
                }
                for actions in [
                    format!("<items node='{node}'/><items node='{node}'/>"),
                    format!("<subscriptions node='{node}'/>"),
                    format!("<options node='{node}' jid='{sender}'/>"),
                ] {
                    hides(NAMESPACE, IqRequestType::Get, &actions).await?;
                }
                for (kind, action) in [
                    (IqRequestType::Get, "configure"),
                    (IqRequestType::Get, "subscriptions"),
                    (IqRequestType::Set, "affiliations"),
                    (IqRequestType::Set, "delete"),
                    (IqRequestType::Set, "purge"),
                ] {
                    hides(OWNER_NAMESPACE, kind, &format!("<{action} node='{node}'/>")).await?;
                }
            }
            for (namespace, kind, actions) in [
                (NAMESPACE, IqRequestType::Get, "<items/>"),
                (NAMESPACE, IqRequestType::Get, "<subscriptions/>"),
                (NAMESPACE, IqRequestType::Get, "<affiliations/>"),
                (NAMESPACE, IqRequestType::Set, ""),
                (NAMESPACE, IqRequestType::Set, "<create/>"),
                (NAMESPACE, IqRequestType::Set, "<subscribe/>"),
                (OWNER_NAMESPACE, IqRequestType::Get, DEFAULT),
                (OWNER_NAMESPACE, IqRequestType::Set, "<delete/>"),
                (OWNER_NAMESPACE, IqRequestType::Set, ""),
            ] {
                hides(namespace, kind, actions).await?;
            }
        }
        assert_eq!(test.usage().await?, before);
        Ok(())
    })
}

#[test]
fn a_stranger_reads_an_open_node_and_needs_a_presence_subscription_for_more() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.publish_everywhere().await?;
        let before = test.usage().await?;
        let read = test
            .ask(IqRequestType::Get, STRANGER, "<items node='open'/>")
            .await?;
        assert!(read.is_ok_and(lists_item));
        for jid in [STRANGER, DESK, ""] {
            let subscribe = format!("<subscribe node='open' jid='{jid}'/>");
            assert_eq!(
                test.ask(IqRequestType::Set, STRANGER, &subscribe).await?,
                refused(Refusal::PresenceRequired)
            );
            for (target, expected) in [
                (ALICE, refused(Refusal::PresenceRequired)),
                ("nobody@example.com", Err(hidden())),
            ] {
                let early = test.refuse_early(NAMESPACE, [STRANGER, target], &subscribe);
                assert_eq!(early.await?, expected, "{target}");
            }
        }
        assert_eq!(test.usage().await?, before);
        Ok(())
    })
}

#[test]
fn only_strangers_are_refused_before_the_write_transaction() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.publish_everywhere().await?;
        for sender in [DESK, CONTACT, "both@remote.example/desk"] {
            for (namespace, actions) in [
                (NAMESPACE, PUBLISH.to_owned()),
                (NAMESPACE, "<publish/>".into()),
                (
                    NAMESPACE,
                    format!("<subscribe node='whitelist' jid='{sender}'/>"),
                ),
                (
                    NAMESPACE,
                    format!("<unsubscribe node='open' jid='{sender}'/>"),
                ),
                (OWNER_NAMESPACE, DELETE.into()),
            ] {
                let early = test.refuse_early(namespace, [sender, ALICE], &actions);
                assert_eq!(early.await?, Ok(()), "{sender}: {actions}");
            }
        }
        assert!(test.requests()?.iter().all(|line| line.contains("publish")));
        Ok(())
    })
}

#[test]
fn a_session_of_a_deleted_account_cannot_leave_a_subscription_behind() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        test.publish_everywhere().await?;
        let before = test.usage().await?;
        let mut transaction = test.storage.begin_write().await?;
        transaction
            .delete_account(&key("from@example.com")?)
            .await?;
        transaction.commit().await?;
        let subscribe = format!("<subscribe node='open' jid='{CONTACT}'/>");
        assert_eq!(
            test.ask(IqRequestType::Set, CONTACT, &subscribe).await?,
            Err(hidden())
        );
        assert_eq!(test.usage().await?, before);
        Ok(())
    })
}

#[test]
fn an_open_node_is_hidden_from_strangers_when_either_account_is_gone() -> TestResult {
    block_on(async {
        for account in [ALICE, "stranger@example.com"] {
            let test = Harness::new(None).await?;
            test.publish_everywhere().await?;
            let mut transaction = test.storage.begin_write().await?;
            transaction.delete_account(&key(account)?).await?;
            transaction.commit().await?;
            let subscribe = format!("<subscribe node='open' jid='{STRANGER}'/>");
            let early = test.refuse_early(NAMESPACE, [STRANGER, ALICE], &subscribe);
            assert_eq!(early.await?, Err(hidden()), "{account}");
            assert_eq!(
                test.ask(IqRequestType::Set, STRANGER, &subscribe).await?,
                Err(hidden()),
                "{account}"
            );
        }
        Ok(())
    })
}

#[test]
fn a_write_for_a_deleted_account_is_refused_and_stores_nothing() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        let mut transaction = test.storage.begin_write().await?;
        transaction.delete_account(&key(ALICE)?).await?;
        transaction.commit().await?;

        for (namespace, actions) in [
            (NAMESPACE, PUBLISH),
            (NAMESPACE, RETRACT),
            (NAMESPACE, CREATE),
            (OWNER_NAMESPACE, CONFIGURE),
            (OWNER_NAMESPACE, DELETE),
            (OWNER_NAMESPACE, PURGE),
        ] {
            assert_eq!(
                test.ask_in(namespace, IqRequestType::Set, DESK, actions)
                    .await?,
                Err(hidden())
            );
        }
        assert_eq!(test.usage().await?, PubsubUsage::default());
        let transaction = test.storage.begin_read().await?;
        assert_eq!(transaction.pubsub_node(ALICE, "n").await?, None);
        assert_eq!(
            test.requests()?,
            [
                r#"{operation="publish",outcome="hidden"} 1"#,
                r#"{operation="retract",outcome="hidden"} 1"#,
                r#"{operation="create",outcome="hidden"} 1"#,
                r#"{operation="configure",outcome="hidden"} 1"#,
                r#"{operation="delete",outcome="hidden"} 1"#,
                r#"{operation="purge",outcome="hidden"} 1"#,
            ]
        );
        Ok(())
    })
}

#[test]
fn a_missing_account_answers_like_one_that_hides_its_service() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        let mut identities = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let sender = Jid::parse_in("stranger@example.com/desk", &mut identities)?;
        let target = Jid::parse_in("nobody@example.com", &mut identities)?;
        for (namespace, actions) in [
            (NAMESPACE, ITEMS),
            (OWNER_NAMESPACE, FORM),
            (OWNER_NAMESPACE, DEFAULT),
        ] {
            let payload = parse(&format!("<pubsub xmlns='{namespace}'>{actions}</pubsub>")).await?;
            let request = IqRequest {
                sender: sender.resolve(&identities)?,
                target: target.resolve(&identities)?,
                discovery: &Discovery::default(),
                sessions: &NoRouting,
                requester: None,
                lang: None,
                space: None,
                received_at: std::time::SystemTime::UNIX_EPOCH,
                payload: payload.value().resolve(payload.arena())?,
            };
            let answer = test
                .handler(IqRequestType::Get, namespace)?
                .get_missing_account(request, &mut Arena::try_new(Default::default())?);
            assert_eq!(answer.err(), Some(hidden()));
        }
        assert_eq!(
            test.requests()?,
            [
                r#"{operation="items",outcome="hidden"} 1"#,
                r#"{operation="configure",outcome="hidden"} 1"#,
                r#"{operation="default",outcome="hidden"} 1"#,
            ]
        );
        Ok(())
    })
}

#[test]
fn requests_are_counted_by_what_kept_them_from_succeeding() -> TestResult {
    block_on(async {
        let test = Harness::new(Some("max_item_bytes = 64")).await?;
        let large = format!(
            "<publish node='n'><item><a xmlns='urn:a'>{}</a></item></publish>",
            "x".repeat(64)
        );
        let authorize = "<create node='n'/><configure><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var='pubsub#access_model'><value>authorize</value></field></x></configure>";
        for (kind, sender, actions) in [
            (IqRequestType::Set, DESK, large.as_str()),
            (IqRequestType::Set, DESK, "<publish node='n'/>"),
            (IqRequestType::Set, DESK, RETRACT),
            (IqRequestType::Set, DESK, "<create/>"),
            (IqRequestType::Set, DESK, authorize),
            (IqRequestType::Set, DESK, "<subscribe node='n'/>"),
            (IqRequestType::Set, DESK, "<unsubscribe node='n'/>"),
            (IqRequestType::Get, DESK, "<affiliations/>"),
            (IqRequestType::Get, DESK, "<items node='n'/><default/>"),
            (IqRequestType::Get, CONTACT, ITEMS),
            (IqRequestType::Get, CONTACT, "<affiliations/>"),
            (IqRequestType::Set, CONTACT, CREATE),
            (IqRequestType::Get, STRANGER, ITEMS),
            (IqRequestType::Set, STRANGER, "<subscribe node='n'/>"),
        ] {
            assert!(test.ask(kind, sender, actions).await?.is_err(), "{actions}");
        }
        for (kind, sender, actions) in [
            (IqRequestType::Get, DESK, FORM),
            (IqRequestType::Set, DESK, "<configure/>"),
            (IqRequestType::Get, CONTACT, DEFAULT),
            (IqRequestType::Set, DESK, DELETE),
            (IqRequestType::Set, STRANGER, PURGE),
            (IqRequestType::Get, DESK, "<subscriptions node='n'/>"),
            (IqRequestType::Get, DESK, "<affiliations node='n'/>"),
        ] {
            let answer = test.ask_in(OWNER_NAMESPACE, kind, sender, actions).await?;
            assert!(answer.is_err(), "{actions}");
        }
        let mut transaction = test.storage.begin_write().await?;
        transaction
            .create_pubsub_node(
                ALICE,
                "broken",
                b"broken",
                PepOptions::default().profile().quota,
            )
            .await?;
        transaction.commit().await?;
        let broken = test
            .ask(IqRequestType::Get, DESK, "<items node='broken'/>")
            .await?;
        assert!(broken.is_err_and(|error| error.failure().is_some()));
        let again = test
            .ask(IqRequestType::Set, DESK, "<create node='broken'/>")
            .await?;
        assert_eq!(
            again.err().map(|error| error.condition()),
            Some(StanzaErrorCondition::Conflict)
        );

        assert_eq!(
            test.requests()?,
            [
                r#"{operation="publish",outcome="limit"} 1"#,
                r#"{operation="publish",outcome="invalid"} 1"#,
                r#"{operation="retract",outcome="refused"} 1"#,
                r#"{operation="items",outcome="refused"} 1"#,
                r#"{operation="items",outcome="hidden"} 1"#,
                r#"{operation="items",outcome="failed"} 1"#,
                r#"{operation="create",outcome="refused"} 2"#,
                r#"{operation="create",outcome="invalid"} 2"#,
                r#"{operation="configure",outcome="refused"} 1"#,
                r#"{operation="configure",outcome="invalid"} 1"#,
                r#"{operation="default",outcome="refused"} 1"#,
                r#"{operation="delete",outcome="refused"} 1"#,
                r#"{operation="purge",outcome="hidden"} 1"#,
                r#"{operation="subscribe",outcome="hidden"} 1"#,
                r#"{operation="subscribe",outcome="invalid"} 1"#,
                r#"{operation="unsubscribe",outcome="invalid"} 1"#,
                r#"{operation="other",outcome="invalid"} 5"#,
            ]
        );
        Ok(())
    })
}

#[test]
fn a_list_of_nodes_with_long_settings_reads_a_bounded_part_of_them() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        let mut transaction = test.storage.begin_write().await?;
        for node in 0..64 {
            let quota = PepOptions::default().profile().quota;
            transaction
                .create_pubsub_node(ALICE, &format!("{node:02}"), &[0; 16_000], quota)
                .await?;
        }
        transaction.commit().await?;

        let provider = test
            .registry
            .account_nodes
            .get()
            .ok_or("missing provider")?;
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
        let sender = Jid::parse_in(DESK, &mut arena)?;
        let mut response = Arena::try_new(Default::default())?;
        let mut items = Vec::new();
        provider
            .list(
                &key(ALICE)?,
                sender.resolve(&arena)?,
                &test.storage.begin_read().await?,
                &mut response,
                &mut items,
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(items.len(), 32);
        Ok(())
    })
}

#[test]
fn a_list_of_nodes_with_long_names_stays_within_the_size_of_a_stanza() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        let record = PepOptions::default().profile().defaults.encode();
        let mut transaction = test.storage.begin_write().await?;
        for node in 0..128 {
            let name = format!("{node:03}{}", "&".repeat(252));
            let quota = PepOptions::default().profile().quota;
            transaction
                .create_pubsub_node(ALICE, &name, &record, quota)
                .await?;
        }
        transaction.commit().await?;

        let provider = test
            .registry
            .account_nodes
            .get()
            .ok_or("missing provider")?;
        for (sender, listed) in [(DESK, true), (CONTACT, true), (STRANGER, false)] {
            let mut arena = Arena::<GlobalChunkAllocator>::try_new(Default::default())?;
            let sender = Jid::parse_in(sender, &mut arena)?;
            let mut response = Arena::try_new(Default::default())?;
            let mut items = Vec::new();
            provider
                .list(
                    &key(ALICE)?,
                    sender.resolve(&arena)?,
                    &test.storage.begin_read().await?,
                    &mut response,
                    &mut items,
                )
                .await
                .map_err(|error| format!("{error:?}"))?;
            let mut xml = String::new();
            for item in &items {
                item.resolve(&response)?.write_xml(&mut xml)?;
            }
            let written = if listed { 129_000..140_000 } else { 0..1 };
            assert!(written.contains(&xml.len()), "{}", xml.len());
        }
        Ok(())
    })
}

#[test]
fn the_operator_lists_every_node_with_its_access_model_and_what_it_takes() -> TestResult {
    block_on(async {
        let test = Harness::new(None).await?;
        for model in AccessModel::ALL {
            let name = model.value();
            let create = format!(
                "<create node='{name}'/><configure><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#node_config</value></field><field var='pubsub#access_model'><value>{name}</value></field></x></configure>"
            );
            let set = IqRequestType::Set;
            test.ask(set, DESK, &create).await?.map_err(|_| "refused")?;
        }
        test.ask(IqRequestType::Set, DESK, PUBLISH)
            .await?
            .map_err(|_| "refused")?;
        let mut transaction = test.storage.begin_write().await?;
        let quota = PepOptions::default().profile().quota;
        transaction
            .create_pubsub_node(ALICE, "broken", b"unreadable", quota)
            .await?;
        transaction.commit().await?;

        let read = test.storage.begin_read().await?;
        let alice = key(ALICE)?;
        let limit = NonZeroUsize::MIN.saturating_add(9);
        let nodes = stored_nodes(&read, &alice, None, limit).await?;
        let listed: Vec<_> = nodes
            .iter()
            .map(|node| (&*node.node, node.access.map(AccessModel::value), node.items))
            .collect();
        assert_eq!(
            listed,
            [
                ("broken", None, 0),
                ("n", Some("presence"), 1),
                ("open", Some("open"), 0),
                ("presence", Some("presence"), 0),
                ("roster", Some("roster"), 0),
                ("whitelist", Some("whitelist"), 0),
            ]
        );
        assert_eq!(
            nodes.iter().map(|node| node.bytes).sum::<u64>(),
            test.usage().await?.bytes
        );
        assert_eq!(
            stored_nodes(&read, &alice, Some("open"), NonZeroUsize::MIN).await?,
            nodes[3..4]
        );
        Ok(())
    })
}
