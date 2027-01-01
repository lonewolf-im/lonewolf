// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::Duration;

use futures_executor::block_on;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::private::{
    PrivateXmlEntry, PrivateXmlError, PrivateXmlQuota, PrivateXmlReads,
};
use lonewolf_storage::{RedbStorage, Storage, StorageError, StorageErrorKind, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::{Parsed, ParserConfig, parse_element};
use lonewolf_xmpp::stanza::{Element, StanzaErrorCondition, StanzaErrorText};

use super::{NAME, NAMESPACE, NAMESPACES_READ, Private, PrivateFactory};
use crate::delivery::{
    BoundResource, DeliveryError, Failure, FailureKind, HostLookup, SessionLookup,
};
use crate::detached::{Inherited, WRITTEN_BYTES};
use crate::discovery::{DiscoScope, Discovery};
use crate::iq::tests::run_set;
use crate::iq::{
    IqDestinationRule, IqError, IqErrorPayload, IqHandler, IqRequest, IqRequestType, IqScope,
    PreparedSet, Requester, XmlSpace,
};
use crate::{EnableError, ExtensionFuture, ExtensionRegistry, Extensions, HostSelection};
use crate::{RegistrationError, presence::PresenceRequestType};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestHandler = dyn IqHandler<GlobalChunkAllocator, RedbStorage>;
type TestExtensions = Extensions<GlobalChunkAllocator, RedbStorage>;
type TestRegistry = ExtensionRegistry<GlobalChunkAllocator, RedbStorage>;

const ALICE: &str = "alice@example.com";
const DESK: &str = "alice@example.com/desk";
const EXODUS: &str = "<query xmlns='jabber:iq:private'><exodus xmlns='exodus:prefs'><defaultnick>Hamlet</defaultnick></exodus></query>";
const EXODUS_GET: &str = "<query xmlns='jabber:iq:private'><exodus xmlns='exodus:prefs'/></query>";

struct NoLookups;

impl HostLookup for NoLookups {
    fn is_local_host(&self, domain: &str) -> bool {
        matches!(domain, "example.com" | "other.example")
    }
}

impl SessionLookup for NoLookups {
    fn resources<'a>(
        &'a self,
        _account: &'a AccountKey,
    ) -> ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>> {
        panic!("private XML must not inspect sessions")
    }
}

fn arena() -> TestResult<Arena<GlobalChunkAllocator>> {
    Ok(Arena::try_new(ArenaConfig::default())?)
}

fn key(value: &str) -> TestResult<AccountKey> {
    let mut arena = arena()?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn parse(xml: &str) -> TestResult<Parsed<Element, GlobalChunkAllocator>> {
    Ok(parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4 * 1_048_576).ok_or("zero maximum")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    )
    .await?)
}

fn serialize(element: Element, arena: &Arena<GlobalChunkAllocator>) -> TestResult<String> {
    let mut output = String::new();
    element.resolve(arena)?.write_xml(&mut output)?;
    Ok(output)
}

fn catalog() -> TestResult<TestExtensions> {
    let mut catalog = TestExtensions::default();
    catalog.register_factory(Box::new(PrivateFactory::default()))?;
    Ok(catalog)
}

fn enable(
    settings: &[(&str, Option<&str>)],
) -> Result<BTreeMap<String, TestRegistry>, EnableError> {
    let names = [NAME.to_owned()];
    let options = settings
        .iter()
        .map(|(_, setting)| match setting {
            Some(setting) => BTreeMap::from([(
                NAME.to_owned(),
                toml::from_str::<toml::Table>(setting).expect("valid TOML fixture"),
            )]),
            None => BTreeMap::new(),
        })
        .collect::<Vec<_>>();
    let selections = settings
        .iter()
        .zip(&options)
        .map(|((domain, _), options)| HostSelection {
            domain,
            extensions: &names,
            options,
        })
        .collect::<Vec<_>>();
    catalog().expect("catalog").enable(&selections)
}

struct Harness {
    storage: RedbStorage,
    registries: BTreeMap<String, TestRegistry>,
    _directory: tempfile::TempDir,
}

impl Harness {
    async fn new(settings: &[(&str, Option<&str>)]) -> TestResult<Self> {
        let directory = tempfile::tempdir()?;
        let storage = RedbStorage::open(directory.path().join("private.redb"))?;
        let mut transaction = storage.begin_write().await?;
        for owner in [ALICE, "bob@example.com", "alice@other.example"] {
            transaction
                .create_account(NewAccount {
                    key: key(owner)?,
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
        transaction.commit().await?;
        Ok(Self {
            storage,
            registries: enable(settings)?,
            _directory: directory,
        })
    }

    fn handler(&self, target: &str) -> TestResult<Arc<TestHandler>> {
        let domain = target.rsplit('@').next().ok_or("missing domain")?;
        let domain = domain.split('/').next().ok_or("missing domain")?;
        Ok(Arc::clone(
            self.registries
                .get(domain)
                .ok_or("host not enabled")?
                .iq()
                .find(IqScope::Account, IqRequestType::Get, NAMESPACE, "query")
                .ok_or("missing route")?,
        ))
    }

    async fn set(
        &self,
        sender: &str,
        target: &str,
        query: &str,
        lang: Option<&str>,
        space: Option<XmlSpace>,
    ) -> TestResult<Result<(), IqError>> {
        let nothing = async || Ok(());
        self.set_while([sender, target], query, (lang, space), nothing)
            .await
    }

    /// Fails when the request opens a write transaction.
    async fn set_without_writing(&self, query: &str) -> TestResult<Result<(), IqError>> {
        let fail = async || Err("opened a write transaction".into());
        self.set_while([DESK, ALICE], query, (None, None), fail)
            .await
    }

    async fn set_while(
        &self,
        [sender, target]: [&str; 2],
        query: &str,
        (lang, space): (Option<&str>, Option<XmlSpace>),
        meanwhile: impl AsyncFnOnce() -> TestResult,
    ) -> TestResult<Result<(), IqError>> {
        let mut identities = arena()?;
        let sender_jid = Jid::parse_in(sender, &mut identities)?;
        let target_jid = Jid::parse_in(target, &mut identities)?;
        let payload = parse(query).await?;
        let discovery = Discovery::default();
        let handler = self.handler(target)?;
        let mut response = arena()?;
        let request = || -> TestResult<_> {
            Ok(IqRequest {
                sender: sender_jid.resolve(&identities)?,
                target: target_jid.resolve(&identities)?,
                discovery: &discovery,
                sessions: &NoLookups,
                requester: None,
                lang,
                space,
                received_at: std::time::SystemTime::UNIX_EPOCH,
                payload: payload.value().resolve(payload.arena())?,
            })
        };
        let result = run_set(
            &*handler,
            request,
            &self.storage,
            &NoLookups,
            &mut response,
            meanwhile,
        )
        .await?;
        Ok(result.map(|reply| {
            assert!(reply.payload.is_none());
            assert!(reply.effects.accounts.is_empty());
            assert!(reply.results.is_empty());
        }))
    }

    async fn get(
        &self,
        sender: &str,
        target: &str,
        query: &str,
    ) -> TestResult<Result<String, IqError>> {
        let mut identities = arena()?;
        let sender_jid = Jid::parse_in(sender, &mut identities)?;
        let target_jid = Jid::parse_in(target, &mut identities)?;
        let payload = parse(query).await?;
        let discovery = Discovery::default();
        let handler = self.handler(target)?;
        let transaction = self.storage.begin_read().await?;
        let mut response = arena()?;
        let result = handler
            .get(
                IqRequest {
                    sender: sender_jid.resolve(&identities)?,
                    target: target_jid.resolve(&identities)?,
                    discovery: &discovery,
                    sessions: &NoLookups,
                    requester: Some(Requester::Owner),
                    lang: Some("reader-language"),
                    space: Some(XmlSpace::Invalid),
                    received_at: std::time::SystemTime::UNIX_EPOCH,
                    payload: payload.value().resolve(payload.arena())?,
                },
                &transaction,
                &mut response,
            )
            .await;
        Ok(match result {
            Ok(reply) => {
                assert!(reply.effects.accounts.is_empty());
                assert!(reply.results.is_empty());
                Ok(serialize(
                    reply.payload.ok_or("missing payload")?,
                    &response,
                )?)
            }
            Err(error) => Err(error),
        })
    }
}

fn accepted<T>(result: Result<T, IqError>) -> TestResult<T> {
    result.map_err(|error| format!("unexpected error: {error:?}").into())
}

fn rejected<T>(result: Result<T, IqError>, condition: StanzaErrorCondition) -> TestResult<IqError> {
    let error = result.err().ok_or("unexpected success")?;
    assert_eq!(error.condition(), condition);
    assert_eq!(error.payload(), IqErrorPayload::Omit);
    Ok(error)
}

fn text(error: &IqError) -> StanzaErrorText {
    error.handler_error().text()
}

#[test]
fn private_registers_owner_routes_destination_rules_and_a_server_feature() -> TestResult {
    let registries = enable(&[("example.com", None)])?;
    let registry = &registries["example.com"];
    let iq = registry.iq();
    for kind in [IqRequestType::Get, IqRequestType::Set] {
        assert!(
            iq.find(IqScope::Account, kind, NAMESPACE, "query")
                .is_some()
        );
        assert!(iq.find(IqScope::Server, kind, NAMESPACE, "query").is_none());
        assert!(
            iq.find(IqScope::Account, kind, NAMESPACE, "storage")
                .is_none()
        );
        assert_eq!(
            iq.destination_rule(kind, NAMESPACE, "query"),
            Some(IqDestinationRule::SenderBare)
        );
        assert!(iq.find_session(NAMESPACE, "query").is_none());
    }
    assert_eq!(
        registry.discovery().features(DiscoScope::Server),
        [NAMESPACE]
    );
    assert!(
        registry
            .discovery()
            .features(DiscoScope::Account)
            .is_empty()
    );
    for scope in [DiscoScope::Server, DiscoScope::Account] {
        assert!(registry.discovery().identities(scope).is_empty());
    }
    assert_eq!(registry.enabled(), [NAME]);
    assert!(registry.services().is_empty());
    assert!(registry.account_handlers().is_empty());
    assert!(registry.message_observers().is_empty());
    assert!(registry.session_observers().is_empty());
    assert!(registry.presence_decorations().is_empty());
    assert!(registry.policies().is_empty());
    assert!(registry.stream_features().is_empty());
    for kind in PresenceRequestType::ALL {
        assert!(registry.presence().find(kind).is_none());
    }
    Ok(())
}

#[test]
fn stored_elements_round_trip_with_materialized_language_and_space() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        test.set(DESK, ALICE, EXODUS, None, None)
            .await
            .and_then(accepted)?;
        assert_eq!(
            test.get("alice@example.com/phone", ALICE, EXODUS_GET)
                .await
                .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><exodus xmlns=\"exodus:prefs\" xml:lang=\"\" xml:space=\"default\"><defaultnick>Hamlet</defaultnick></exodus></query>"
        );
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private' xml:lang='de'><a xmlns='urn:a'> x </a><b xmlns='urn:b' xml:lang='en' xml:space='default'>y</b></query>",
            Some("fr"),
            Some(XmlSpace::Preserve),
        )
        .await.and_then(accepted)?;
        assert_eq!(
            test.get(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/></query>"
            )
            .await
            .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><a xmlns=\"urn:a\" xml:lang=\"de\" xml:space=\"preserve\"> x </a></query>"
        );
        assert_eq!(
            test.get(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><b xmlns='urn:b'/></query>"
            )
            .await
            .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><b xmlns=\"urn:b\" xml:lang=\"en\" xml:space=\"default\">y</b></query>"
        );
        Ok(())
    })
}

#[test]
fn stored_elements_keep_only_the_namespace_declarations_inside_them() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private' xmlns:p='urn:p'><a xmlns='urn:a' xmlns:q='urn:q' p:x='q:y'><p:b/></a></query>",
            None,
            None,
        )
        .await
        .and_then(accepted)?;
        assert_eq!(
            test.get(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/></query>"
            )
            .await
            .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><a xmlns:ns0=\"urn:p\" xmlns:q=\"urn:q\" xmlns=\"urn:a\" ns0:x=\"q:y\" xml:lang=\"\" xml:space=\"default\"><ns0:b/></a></query>"
        );
        Ok(())
    })
}

#[test]
fn missing_elements_return_only_the_requested_name_and_namespace() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        for query in [
            "<query xmlns='jabber:iq:private'><storage xmlns='storage:bookmarks'/></query>",
            "<query xmlns='jabber:iq:private'> <p:storage xmlns:p='storage:bookmarks' extra='1'><x/>text</p:storage> </query>",
        ] {
            assert_eq!(
                test.get(DESK, ALICE, query).await.and_then(accepted)?,
                "<query xmlns=\"jabber:iq:private\"><storage xmlns=\"storage:bookmarks\"/></query>"
            );
        }
        Ok(())
    })
}

#[test]
fn empty_elements_remove_data_and_the_last_change_wins() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a><b xmlns='urn:b'>1</b></query>",
            None,
            None,
        )
        .await
        .and_then(accepted)?;
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a' xmlns:unused='urn:unused'/><b xmlns='urn:b'>2</b><b xmlns='urn:b'>3</b></query>",
            None,
            None,
        )
        .await.and_then(accepted)?;
        assert_eq!(
            test.get(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/></query>"
            )
            .await
            .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><a xmlns=\"urn:a\"/></query>"
        );
        assert_eq!(
            test.get(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><b xmlns='urn:b'/></query>"
            )
            .await
            .and_then(accepted)?,
            "<query xmlns=\"jabber:iq:private\"><b xmlns=\"urn:b\" xml:lang=\"\" xml:space=\"default\">3</b></query>"
        );
        assert!(
            test.storage
                .begin_read()
                .await?
                .private_xml(&key(ALICE)?, "urn:a", "a")
                .await?
                .is_none()
        );
        Ok(())
    })
}

#[test]
fn query_content_is_validated_before_storage() -> TestResult {
    use StanzaErrorCondition::{BadRequest, NotAcceptable};
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        let none = "Include one child element with its own namespace in the private XML query.";
        let reserved = "Private XML cannot use an empty or reserved namespace, such as one that starts with jabber: or http://jabber.org/.";
        let content = "A private XML query can contain only child elements.";
        let space = "Private XML must use an xml:space value of default or preserve.";
        let cases: [(&str, bool, StanzaErrorCondition, &str); 16] = [
            (
                "<query xmlns='jabber:iq:private'/>",
                true,
                NotAcceptable,
                none,
            ),
            (
                "<query xmlns='jabber:iq:private'/>",
                false,
                NotAcceptable,
                none,
            ),
            (
                "<query xmlns='jabber:iq:private'> \n\t </query>",
                false,
                NotAcceptable,
                none,
            ),
            (
                "<query xmlns='jabber:iq:private'>text</query>",
                true,
                BadRequest,
                content,
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a>text</query>",
                false,
                BadRequest,
                content,
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/><b xmlns='urn:b'/></query>",
                true,
                BadRequest,
                "Request one private XML element at a time.",
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/><a xmlns='urn:a'/></query>",
                true,
                BadRequest,
                "Request one private XML element at a time.",
            ),
            (
                "<query xmlns='jabber:iq:private'><a/></query>",
                false,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns=''>1</a></query>",
                false,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><x xmlns='jabber:x:oob'/></query>",
                true,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><query xmlns='http://jabber.org/protocol/muc'>1</query></query>",
                false,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><vCard xmlns='vcard-temp'><FN>x</FN></vCard></query>",
                false,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><features xmlns='http://etherx.jabber.org/streams'/></query>",
                true,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a><message xmlns='jabber:client'/></query>",
                false,
                NotAcceptable,
                reserved,
            ),
            (
                "<query xmlns='jabber:iq:private'><a xmlns='urn:a' xml:space='keep'>1</a></query>",
                false,
                BadRequest,
                space,
            ),
            (
                "<query xmlns='jabber:iq:private' xml:space='keep'><a xmlns='urn:a'>1</a></query>",
                false,
                BadRequest,
                space,
            ),
        ];
        for (query, get, condition, expected) in cases {
            let result = if get {
                test.get(DESK, ALICE, query).await?.map(|_| ())
            } else {
                test.set(DESK, ALICE, query, None, None).await?
            };
            let error = rejected(result, condition)?;
            assert_eq!(text(&error), StanzaErrorText::Static(expected), "{query}");
        }
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private' xml:space='keep'><a xmlns='urn:a' xml:space='preserve'>1</a></query>",
            None,
            None,
        )
        .await.and_then(accepted)?;
        let read = test.storage.begin_read().await?;
        assert!(
            read.private_xml(&key(ALICE)?, "urn:b", "b")
                .await?
                .is_none()
        );
        Ok(())
    })
}

#[test]
fn targets_other_than_the_senders_bare_jid_are_forbidden() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None), ("other.example", None)]).await?;
        for target in [
            "bob@example.com",
            "alice@other.example",
            "missing@example.com",
            "alice@example.com/desk",
        ] {
            let error = rejected(
                test.set(DESK, target, EXODUS, None, None).await?,
                StanzaErrorCondition::Forbidden,
            )?;
            assert_eq!(text(&error), StanzaErrorCondition::Forbidden.default_text());
            rejected(
                test.get(DESK, target, EXODUS_GET).await?,
                StanzaErrorCondition::Forbidden,
            )?;
        }
        for owner in [ALICE, "bob@example.com", "alice@other.example"] {
            assert!(
                test.storage
                    .begin_read()
                    .await?
                    .private_xml(&key(owner)?, "exodus:prefs", "exodus")
                    .await?
                    .is_none()
            );
        }
        Ok(())
    })
}

#[test]
fn limits_follow_the_owners_host_and_report_exact_texts() -> TestResult {
    block_on(async {
        let test = Harness::new(&[
            ("example.com", Some("max_items = 1\nmax_bytes = 120")),
            ("other.example", None),
        ])
        .await?;
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a></query>",
            None,
            None,
        )
        .await
        .and_then(accepted)?;
        let error = rejected(
            test.set(
                DESK,
                ALICE,
                "<query xmlns='jabber:iq:private'><b xmlns='urn:b'>1</b></query>",
                None,
                None,
            )
            .await?,
            StanzaErrorCondition::ResourceConstraint,
        )?;
        assert_eq!(
            text(&error),
            StanzaErrorText::TwoLimits {
                parts: &[
                    "Private XML storage for this account is limited to ",
                    " elements and ",
                    " bytes. Remove stored elements or store less XML.",
                ],
                values: [1, 120],
            }
        );
        let large = format!(
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>{}</a></query>",
            "x".repeat(120)
        );
        let error = rejected(
            test.set(DESK, ALICE, &large, None, None).await?,
            StanzaErrorCondition::ResourceConstraint,
        )?;
        assert_eq!(
            text(&error),
            StanzaErrorText::TwoLimits {
                parts: &[
                    "Private XML storage for this account is limited to ",
                    " elements and ",
                    " bytes. Remove stored elements or store less XML.",
                ],
                values: [1, 120],
            }
        );
        test.set(
            "alice@other.example/desk",
            "alice@other.example",
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a><b xmlns='urn:b'>1</b></query>",
            None,
            None,
        )
        .await
        .and_then(accepted)?;
        test.set(
            DESK,
            ALICE,
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/><b xmlns='urn:b'>2</b></query>",
            None,
            None,
        )
        .await
        .and_then(accepted)?;

        let mut large_test = Harness::new(&[("example.com", None)]).await?;
        let large = "x".repeat(1_048_577);
        let same = "y".repeat(large.len());
        let smaller = "z".repeat(large.len() - 1);
        let stored_query = |value: &str| {
            format!("<query xmlns='jabber:iq:private'><a xmlns='urn:a'>{value}</a></query>")
        };
        large_test
            .set(DESK, ALICE, &stored_query(&large), None, None)
            .await
            .and_then(accepted)?;
        large_test.registries =
            enable(&[("example.com", Some("max_items = 50\nmax_bytes = 128"))])?;
        for value in [&same, &smaller] {
            large_test
                .set(DESK, ALICE, &stored_query(value), None, None)
                .await
                .and_then(accepted)?;
            assert_eq!(
                large_test
                    .get(
                        DESK,
                        ALICE,
                        "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/></query>"
                    )
                    .await
                    .and_then(accepted)?,
                format!(
                    "<query xmlns=\"jabber:iq:private\"><a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\">{value}</a></query>"
                )
            );
        }
        let error = rejected(
            large_test
                .set(DESK, ALICE, &stored_query(&large), None, None)
                .await?,
            StanzaErrorCondition::ResourceConstraint,
        )?;
        assert_eq!(
            text(&error),
            StanzaErrorText::TwoLimits {
                parts: &[
                    "Private XML storage for this account is limited to ",
                    " elements and ",
                    " bytes. Remove stored elements or store less XML.",
                ],
                values: [50, 128],
            }
        );
        assert_eq!(
            large_test
                .get(
                    DESK,
                    ALICE,
                    "<query xmlns='jabber:iq:private'><a xmlns='urn:a'/></query>"
                )
                .await
                .and_then(accepted)?,
            format!(
                "<query xmlns=\"jabber:iq:private\"><a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\">{smaller}</a></query>"
            )
        );
        Ok(())
    })
}

impl Harness {
    async fn limited(max_items: usize, max_bytes: usize) -> TestResult<Self> {
        let mut test = Self::new(&[]).await?;
        test.limit(max_items, max_bytes)?;
        Ok(test)
    }

    fn limit(&mut self, max_items: usize, max_bytes: usize) -> TestResult {
        let options = format!("max_items = {max_items}\nmax_bytes = {max_bytes}");
        self.registries = enable(&[("example.com", Some(&options))])?;
        Ok(())
    }

    async fn save(&self, elements: &[(&str, &str)]) -> TestResult<Result<(), IqError>> {
        let elements = elements
            .iter()
            .map(|(name, text)| format!("<{name} xmlns='urn:test'>{text}</{name}>"))
            .collect::<String>();
        let query = format!("<query xmlns='jabber:iq:private'>{elements}</query>");
        self.set(DESK, ALICE, &query, None, None).await
    }

    async fn stored(&self) -> TestResult<Vec<String>> {
        let transaction = self.storage.begin_read().await?;
        let mut documents = Vec::new();
        for entry in transaction.private_xml_entries(&key(ALICE)?).await? {
            let stored = transaction
                .private_xml(&key(ALICE)?, &entry.namespace, &entry.name)
                .await?
                .ok_or("missing document")?;
            assert_eq!(stored.xml.len(), entry.bytes);
            documents.push(stored.xml.into());
        }
        Ok(documents)
    }
}

fn document(name: &str, text: &str) -> String {
    format!("<{name} xmlns=\"urn:test\" xml:lang=\"\" xml:space=\"default\">{text}</{name}>")
}

fn above_quota(result: Result<(), IqError>, max_items: usize, max_bytes: usize) -> TestResult {
    let error = rejected(result, StanzaErrorCondition::ResourceConstraint)?;
    assert_eq!(
        text(&error),
        StanzaErrorText::TwoLimits {
            parts: &[
                "Private XML storage for this account is limited to ",
                " elements and ",
                " bytes. Remove stored elements or store less XML.",
            ],
            values: [max_items, max_bytes],
        }
    );
    Ok(())
}

#[test]
fn a_set_above_the_byte_limit_stops_encoding_and_stores_nothing() -> TestResult {
    block_on(async {
        let limit = 2 * document("a", "1234567890").len();
        let test = Harness::limited(50, limit).await?;
        let large = "x".repeat(limit);
        let cases: [&[(&str, &str)]; 4] = [
            &[("a", &large)],
            &[("a", "1"), ("b", &large), ("c", "1")],
            &[("a", "1234567890"), ("b", "1234567890"), ("c", "1")],
            &[("a", &large), ("b", &large), ("c", &large), ("d", &large)],
        ];
        for elements in cases {
            let before = WRITTEN_BYTES.get();
            above_quota(test.save(elements).await?, 50, limit)?;
            assert!(WRITTEN_BYTES.get() - before <= limit);
            assert!(test.stored().await?.is_empty());
        }
        test.save(&[("a", "1234567890"), ("b", "1234567890")])
            .await
            .and_then(accepted)?;
        assert_eq!(
            test.stored().await?,
            [document("a", "1234567890"), document("b", "1234567890")]
        );
        Ok(())
    })
}

#[test]
fn a_set_above_the_element_limit_stops_encoding_and_stores_nothing() -> TestResult {
    block_on(async {
        let test = Harness::limited(2, 10_000).await?;
        let before = WRITTEN_BYTES.get();
        above_quota(
            test.save(&[("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")])
                .await?,
            2,
            10_000,
        )?;
        assert_eq!(WRITTEN_BYTES.get() - before, 2 * document("a", "1").len());
        assert!(test.stored().await?.is_empty());
        test.save(&[("a", "1"), ("b", "1")])
            .await
            .and_then(accepted)?;
        assert_eq!(test.stored().await?.len(), 2);
        Ok(())
    })
}

#[test]
fn only_the_last_of_repeated_elements_counts_toward_the_quota() -> TestResult {
    block_on(async {
        let limit = document("a", "1234567890").len();
        let test = Harness::limited(1, limit).await?;
        let large = "x".repeat(limit);
        for (elements, expected) in [
            (
                &[("a", "abcdefghij"), ("a", "1234567890")][..],
                vec![document("a", "1234567890")],
            ),
            (&[("a", &large), ("a", "2")], vec![document("a", "2")]),
            (&[("a", &large), ("a", "")], vec![]),
            (
                &[("a", ""), ("a", &large), ("a", "3")],
                vec![document("a", "3")],
            ),
        ] {
            test.save(elements).await.and_then(accepted)?;
            assert_eq!(test.stored().await?, expected);
        }
        above_quota(test.save(&[("a", "4"), ("a", &large)]).await?, 1, limit)?;
        assert_eq!(test.stored().await?, [document("a", "3")]);
        Ok(())
    })
}

#[test]
fn only_the_last_of_repeated_elements_needs_a_valid_space() -> TestResult {
    const WRONG: &str = "<a xmlns='urn:test' xml:space='keep'>1</a>";
    block_on(async {
        let test = Harness::limited(1, 1_000).await?;
        let set = async |elements: &str| {
            let query = format!("<query xmlns='jabber:iq:private'>{elements}</query>");
            test.set(DESK, ALICE, &query, None, None).await
        };
        let right = "<a xmlns='urn:test'>2</a>";
        set(&format!("{WRONG}{right}")).await.and_then(accepted)?;
        assert_eq!(test.stored().await?, [document("a", "2")]);
        rejected(
            set(&format!("{right}{WRONG}")).await?,
            StanzaErrorCondition::BadRequest,
        )?;
        assert_eq!(test.stored().await?, [document("a", "2")]);
        set(&format!("{WRONG}<a xmlns='urn:test'/>"))
            .await
            .and_then(accepted)?;
        assert!(test.stored().await?.is_empty());
        Ok(())
    })
}

#[test]
fn repeated_elements_match_by_name_and_namespace_whatever_their_prefix() -> TestResult {
    block_on(async {
        let test = Harness::limited(50, 10_000).await?;
        let query = "<query xmlns='jabber:iq:private' xmlns:p='urn:one' xmlns:q='urn:two' xmlns:r='urn:one'>\
             <p:a>1</p:a><q:a>2</q:a><p:b>3</p:b><r:a>4</r:a><q:a>5</q:a><p:a>6</p:a><p:a>7</p:a></query>";
        let before = NAMESPACES_READ.get();
        test.set(DESK, ALICE, query, None, None)
            .await
            .and_then(accepted)?;
        assert_eq!(NAMESPACES_READ.get() - before, 3);
        let stored = test.stored().await?;
        assert_eq!(stored.len(), 3);
        for (document, text) in stored.iter().zip([">7<", ">3<", ">5<"]) {
            assert!(document.contains(text), "{document}");
        }
        Ok(())
    })
}

#[test]
fn removed_and_replaced_elements_make_room_in_the_same_set() -> TestResult {
    block_on(async {
        let limit = document("a", "1234567890").len();
        let test = Harness::limited(1, limit).await?;
        for (elements, stored) in [
            (&[("a", "1234567890")][..], "a"),
            (&[("a", "1234567890")], "a"),
            (&[("a", ""), ("b", "1234567890")], "b"),
            (&[("a", "1234567890"), ("b", "")], "a"),
        ] {
            test.save(elements).await.and_then(accepted)?;
            assert_eq!(test.stored().await?, [document(stored, "1234567890")]);
        }
        above_quota(test.save(&[("b", "1")]).await?, 1, limit)?;
        assert_eq!(test.stored().await?, [document("a", "1234567890")]);
        Ok(())
    })
}

#[test]
fn accounts_above_a_lowered_quota_can_store_what_does_not_grow() -> TestResult {
    block_on(async {
        let mut test = Harness::limited(3, 10_000).await?;
        test.save(&[("a", "1234567890"), ("b", "1234567890"), ("c", "123456789")])
            .await
            .and_then(accepted)?;
        test.limit(1, 60)?;
        test.save(&[("a", "abcdefghij"), ("b", "abcdefghij"), ("c", "abcdefghi")])
            .await
            .and_then(accepted)?;
        for elements in [
            &[("d", "1")][..],
            &[("c", "1234567890")],
            &[("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")],
        ] {
            above_quota(test.save(elements).await?, 1, 60)?;
        }
        test.save(&[("a", ""), ("d", "1234567890"), ("c", "1")])
            .await
            .and_then(accepted)?;
        assert_eq!(
            test.stored().await?,
            [
                document("b", "abcdefghij"),
                document("c", "1"),
                document("d", "1234567890"),
            ]
        );
        Ok(())
    })
}

#[test]
fn the_byte_limit_counts_the_stored_form_of_an_element() -> TestResult {
    block_on(async {
        let prefix = "a-long-prefix".repeat(5);
        let query = format!(
            "<query xmlns='jabber:iq:private' xmlns:{prefix}='urn:b'><a xmlns='urn:a'><{prefix}:b>1</{prefix}:b></a></query>"
        );
        let expected = "<a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\"><ns0:b xmlns:ns0=\"urn:b\">1</ns0:b></a>";
        for (max_bytes, fits) in [(expected.len(), true), (expected.len() - 1, false)] {
            let test = Harness::limited(1, max_bytes).await?;
            let result = test.set(DESK, ALICE, &query, None, None).await?;
            if fits {
                accepted(result)?;
                assert_eq!(test.stored().await?, [expected]);
            } else {
                above_quota(result, 1, max_bytes)?;
                assert!(test.stored().await?.is_empty());
            }
        }
        Ok(())
    })
}

#[test]
fn only_changes_that_apply_are_kept() -> TestResult {
    block_on(async {
        let request = parse(
            "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a><a xmlns='urn:a'>2</a><b xmlns='urn:b'/><b xmlns='urn:b'/><c xmlns='urn:c'/><b xmlns='urn:c'/><d xmlns='urn:d'>1</d><d xmlns='urn:d'/></query>",
        )
        .await?;
        let request = request.value().resolve(request.arena())?;
        let stored = [("urn:b", "b"), ("urn:d", "c")].map(|(namespace, name)| PrivateXmlEntry {
            namespace: namespace.into(),
            name: name.into(),
            bytes: 1,
        });
        let documents = super::documents(
            super::elements(&request).map_err(|error| format!("{error:?}"))?,
            &stored,
            Inherited::default(),
            PrivateXmlQuota::default(),
            &mut arena()?,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        assert_eq!(
            documents
                .iter()
                .map(|(element, document)| (
                    element.namespace(),
                    element.name(),
                    document.as_deref()
                ))
                .collect::<Vec<_>>(),
            [
                ("urn:b", "b", None),
                (
                    "urn:a",
                    "a",
                    Some("<a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\">2</a>")
                ),
            ]
        );
        Ok(())
    })
}

#[test]
fn invalid_options_identify_the_host_and_extension() -> TestResult {
    for setting in [
        "max_items = 0",
        "max_bytes = 0",
        "max_items = -1",
        "max_bytes = 'large'",
        "max_items = 1.5",
        "unknown = 1",
    ] {
        let result = enable(&[("valid.example", None), ("invalid.example", Some(setting))]);
        assert!(
            matches!(
                &result,
                Err(EnableError {
                    host,
                    source: RegistrationError::InvalidOptions { extension: "private", .. },
                }) if host == "invalid.example"
            ),
            "{setting}"
        );
    }
    let defaults: super::PrivateOptions = toml::from_str("")?;
    assert_eq!(defaults.max_items.get(), 50);
    assert_eq!(defaults.max_bytes.get(), 2_097_152);
    Ok(())
}

#[test]
fn options_require_the_extension_to_be_enabled() -> TestResult {
    let options = BTreeMap::from([(
        NAME.to_owned(),
        toml::from_str::<toml::Table>("max_items = 5")?,
    )]);
    let result = catalog()?.enable(&[HostSelection {
        domain: "example.com",
        extensions: &[],
        options: &options,
    }]);
    assert!(matches!(
        result,
        Err(EnableError {
            source: RegistrationError::OptionsWithoutExtension(name),
            ..
        }) if name == NAME
    ));
    Ok(())
}

#[test]
fn corrupt_records_map_to_payload_free_internal_failures() -> TestResult {
    block_on(async {
        let requested = parse("<a xmlns='urn:a'/>").await?;
        let requested = requested.value().resolve(requested.arena())?;
        let mut response = arena()?;
        for xml in [
            "",
            "<a xmlns='urn:a' xml:space='default'>1</a>",
            "<a xmlns='urn:a' xml:lang=''>1</a>",
            "<a xmlns='urn:a' xml:lang='' xml:space='keep'>1</a>",
            "<b xmlns='urn:a' xml:lang='' xml:space='default'>1</b>",
            "<a xmlns='urn:b' xml:lang='' xml:space='default'>1</a>",
            "<a xmlns='urn:a' xml:lang='' xml:space='default'>",
            "<a xmlns='urn:a' xml:lang='' xml:space='default'/><a/>",
        ] {
            let error = super::decode(xml, &requested, &mut response)
                .await
                .err()
                .ok_or("corrupt record decoded")?;
            assert_eq!(error.condition(), StanzaErrorCondition::InternalServerError);
            assert_eq!(
                error.failure(),
                Some(Failure {
                    kind: FailureKind::Storage(StorageErrorKind::CorruptData),
                    operation: "private_xml_decode",
                }),
                "{xml}"
            );
        }
        let decoded = super::decode(
            "<a xmlns='urn:a' xml:lang='' xml:space='default'>ok</a>",
            &requested,
            &mut response,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        assert_eq!(
            serialize(decoded, &response)?,
            "<a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\">ok</a>"
        );
        let error = super::storage_error(
            PrivateXmlError::Storage(StorageError::new(StorageErrorKind::CorruptData)),
            "private_xml_read",
        );
        assert_eq!(
            error.failure(),
            Some(Failure {
                kind: FailureKind::Storage(StorageErrorKind::CorruptData),
                operation: "private_xml_read",
            })
        );
        Ok(())
    })
}

#[test]
fn stored_stream_prefix_is_left_out_of_the_decoded_element() -> TestResult {
    block_on(async {
        let requested = parse("<a xmlns='urn:a'/>").await?;
        let requested = requested.value().resolve(requested.arena())?;
        let mut response = arena()?;
        let decoded = super::decode(
            "<a xmlns='urn:a' xmlns:stream='http://etherx.jabber.org/streams' xml:lang='' xml:space='default'>ok</a>",
            &requested,
            &mut response,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
        assert_eq!(
            serialize(decoded, &response)?,
            "<a xmlns=\"urn:a\" xml:lang=\"\" xml:space=\"default\">ok</a>"
        );
        Ok(())
    })
}

#[test]
fn deleted_owner_accounts_answer_service_unavailable() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        let mut transaction = test.storage.begin_write().await?;
        transaction.delete_account(&key(ALICE)?).await?;
        transaction.commit().await?;
        rejected(
            test.set(DESK, ALICE, EXODUS, None, None).await?,
            StanzaErrorCondition::ServiceUnavailable,
        )?;
        let mut identities = arena()?;
        let sender = Jid::parse_in(DESK, &mut identities)?;
        let target = Jid::parse_in(ALICE, &mut identities)?;
        let payload = parse(EXODUS_GET).await?;
        let discovery = Discovery::default();
        let mut response = arena()?;
        rejected(
            test.handler(ALICE)?.get_missing_account(
                IqRequest {
                    sender: sender.resolve(&identities)?,
                    target: target.resolve(&identities)?,
                    discovery: &discovery,
                    sessions: &NoLookups,
                    requester: Some(Requester::Owner),
                    lang: None,
                    space: None,
                    received_at: std::time::SystemTime::UNIX_EPOCH,
                    payload: payload.value().resolve(payload.arena())?,
                },
                &mut response,
            ),
            StanzaErrorCondition::ServiceUnavailable,
        )?;
        Ok(())
    })
}

#[test]
fn a_set_that_storage_need_not_take_opens_no_write_transaction() -> TestResult {
    const TWO: &str =
        "<query xmlns='jabber:iq:private'><a xmlns='urn:a'>1</a><b xmlns='urn:b'/></query>";
    block_on(async {
        let test = Harness::new(&[("example.com", Some("max_items = 1"))]).await?;
        assert!(test.set_without_writing(TWO).await.is_err());
        test.set(DESK, ALICE, TWO, None, None)
            .await
            .and_then(accepted)?;
        test.set_without_writing(TWO).await.and_then(accepted)?;
        rejected(
            test.set_without_writing(EXODUS).await?,
            StanzaErrorCondition::ResourceConstraint,
        )?;
        let changed = TWO.replace('1', "2");
        assert!(test.set_without_writing(&changed).await.is_err());
        Ok(())
    })
}

#[test]
fn a_save_waits_until_the_one_before_it_of_the_same_account_is_stored() -> TestResult {
    block_on(async {
        let test = Harness::new(&[("example.com", None)]).await?;
        let private = Private::<GlobalChunkAllocator, RedbStorage> {
            quotas: BTreeMap::new(),
            link: Arc::default(),
            saves: Arc::default(),
        };
        let mut identities = arena()?;
        let alice = Jid::parse_in(DESK, &mut identities)?;
        let bob = Jid::parse_in("bob@example.com/desk", &mut identities)?;
        let payload = parse(EXODUS).await?;
        let discovery = Discovery::default();
        let request = |sender: Jid| -> TestResult<_> {
            let sender = sender.resolve(&identities)?;
            Ok(IqRequest {
                sender,
                target: sender.bare(),
                discovery: &discovery,
                sessions: &NoLookups,
                requester: None,
                lang: None,
                space: None,
                received_at: std::time::SystemTime::UNIX_EPOCH,
                payload: payload.value().resolve(payload.arena())?,
            })
        };
        let mut scratch = [arena()?, arena()?, arena()?, arena()?];
        let [first, second, third, other] = &mut scratch;
        let storage = &test.storage;
        let prepare = |sender, scratch| -> TestResult<_> {
            let prepared = private.prepare(request(sender)?, storage, scratch);
            Ok(Box::pin(prepared))
        };
        let waits = |save: Pin<&mut dyn Future<Output = _>>| {
            std::thread::sleep(Duration::from_millis(1));
            save.poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        };

        let first = prepare(alice, first)?.await;
        let Ok(PreparedSet::Planned(first)) = first else {
            return Err("nothing to save".into());
        };
        let mut second = prepare(alice, second)?;
        let mut third = prepare(alice, third)?;
        for _ in 0..10 {
            assert!(waits(second.as_mut()) && waits(third.as_mut()));
        }
        let other = prepare(bob, other)?.await;
        assert!(matches!(other, Ok(PreparedSet::Planned(_))));

        let mut transaction = storage.begin_write().await?;
        let mut response = arena()?;
        let reply = first
            .apply(&mut transaction, &NoLookups, &mut response)
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(waits(second.as_mut()));
        transaction.commit().await?;
        drop(reply);
        assert!(matches!(second.await, Ok(PreparedSet::Unchanged)));

        drop(other);
        assert_eq!(private.saves.len(), 1);
        drop(third);
        assert_eq!(private.saves.len(), 0);
        Ok(())
    })
}
