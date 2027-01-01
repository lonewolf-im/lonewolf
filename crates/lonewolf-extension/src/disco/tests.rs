// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use futures_executor::block_on;
use lonewolf_storage::RedbStorage;
use lonewolf_xmpp::jid::{Jid, JidRef};

use crate::ExtensionFuture;
use crate::delivery::{DeliveryError, HostLookup, SessionLookup};
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};

use super::*;
use crate::{ExtensionRegistry, Extensions};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

#[test]
fn server_info_lists_the_hosts_identities_and_features() -> TestResult {
    let mut discovery = Discovery::default();
    let store = Identity {
        category: "store",
        kind: "file",
        name: Some("Files"),
    };
    discovery.add_identity(DiscoScope::Server, store);
    discovery.add_identity(DiscoScope::Server, SERVER_IDENTITY);
    discovery.add_feature(DiscoScope::Server, ITEMS_NAMESPACE);
    discovery.add_feature(DiscoScope::Server, INFO_NAMESPACE);
    discovery.add_identity(DiscoScope::Account, store);
    discovery.add_feature(DiscoScope::Account, "urn:account-only");
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let element = answer_server(
        Query {
            kind: QueryKind::Info,
            node: None,
        },
        &discovery,
        &mut arena,
    )
    .map_err(|condition| format!("{condition:?}"))?;
    let mut xml = String::new();
    element.resolve(&arena)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        "<query xmlns=\"http://jabber.org/protocol/disco#info\"><identity category=\"server\" type=\"im\"/><identity category=\"store\" type=\"file\" name=\"Files\"/><feature var=\"http://jabber.org/protocol/disco#info\"/><feature var=\"http://jabber.org/protocol/disco#items\"/></query>"
    );
    Ok(())
}

#[test]
fn server_items_list_service_domains_in_order() -> TestResult {
    let mut discovery = Discovery::default();
    discovery.add_service("b.example");
    discovery.add_service("a.example");
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let element = answer_server(
        Query {
            kind: QueryKind::Items,
            node: None,
        },
        &discovery,
        &mut arena,
    )
    .map_err(|condition| format!("{condition:?}"))?;
    let mut xml = String::new();
    element.resolve(&arena)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        "<query xmlns=\"http://jabber.org/protocol/disco#items\"><item jid=\"a.example\"/><item jid=\"b.example\"/></query>"
    );
    Ok(())
}

#[test]
fn server_items_without_services_are_empty() -> TestResult {
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let element = answer_server(
        Query {
            kind: QueryKind::Items,
            node: None,
        },
        &Discovery::default(),
        &mut arena,
    )
    .map_err(|condition| format!("{condition:?}"))?;
    let mut xml = String::new();
    element.resolve(&arena)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        "<query xmlns=\"http://jabber.org/protocol/disco#items\"/>"
    );
    Ok(())
}

#[test]
fn server_queries_for_any_node_are_item_not_found() -> TestResult {
    let discovery = Discovery::default();
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    for kind in [QueryKind::Info, QueryKind::Items] {
        for node in ["x", ""] {
            assert!(matches!(
                answer_server(
                    Query {
                        kind,
                        node: Some(node)
                    },
                    &discovery,
                    &mut arena
                ),
                Err(StanzaErrorCondition::ItemNotFound)
            ));
        }
    }
    Ok(())
}

#[test]
fn disco_registers_routes_identities_and_features() -> TestResult {
    let mut extensions = Extensions::<GlobalChunkAllocator, RedbStorage>::default();
    for factory in crate::builtin(env!("CARGO_PKG_VERSION")) {
        extensions.register_factory(factory)?;
    }
    let registry = extensions.enable_host("example.com", ["disco"])?;
    for namespace in [INFO_NAMESPACE, ITEMS_NAMESPACE] {
        for scope in [IqScope::Server, IqScope::Account] {
            assert!(
                registry
                    .iq()
                    .find(scope, IqRequestType::Get, namespace, "query")
                    .is_some()
            );
            assert!(
                registry
                    .iq()
                    .find(scope, IqRequestType::Set, namespace, "query")
                    .is_none()
            );
        }
    }
    assert_eq!(
        registry.discovery().identities(DiscoScope::Server),
        [SERVER_IDENTITY]
    );
    assert_eq!(
        registry.discovery().features(DiscoScope::Server),
        [INFO_NAMESPACE, ITEMS_NAMESPACE]
    );
    assert_eq!(
        registry.discovery().identities(DiscoScope::Account),
        [ACCOUNT_IDENTITY]
    );
    assert_eq!(
        registry.discovery().features(DiscoScope::Account),
        [INFO_NAMESPACE, ITEMS_NAMESPACE]
    );
    Ok(())
}

#[test]
fn account_answers_follow_the_privacy_rules() {
    let cases = [
        (
            QueryKind::Info,
            Requester::Owner,
            [AccountAnswer::Info, AccountAnswer::ItemNotFound],
        ),
        (
            QueryKind::Info,
            Requester::PresenceAuthorized,
            [AccountAnswer::Info, AccountAnswer::ItemNotFound],
        ),
        (
            QueryKind::Info,
            Requester::Other,
            [
                AccountAnswer::ServiceUnavailable,
                AccountAnswer::ServiceUnavailable,
            ],
        ),
        (
            QueryKind::Items,
            Requester::Owner,
            [AccountAnswer::Resources, AccountAnswer::ItemNotFound],
        ),
        (
            QueryKind::Items,
            Requester::PresenceAuthorized,
            [AccountAnswer::Resources, AccountAnswer::ItemNotFound],
        ),
        (
            QueryKind::Items,
            Requester::Other,
            [AccountAnswer::EmptyItems, AccountAnswer::EmptyItems],
        ),
    ];
    for (kind, requester, expected) in cases {
        for (node, expected) in [None, Some("x")].into_iter().zip(expected) {
            assert_eq!(
                account_answer(kind, requester, node),
                expected,
                "{kind:?} {requester:?} {node:?}"
            );
        }
    }
}

#[test]
fn owners_see_every_live_resource_and_contacts_only_available_ones() -> TestResult {
    let resources = [
        BoundResource {
            resource: "desk".into(),
            available: true,
        },
        BoundResource {
            resource: "phone".into(),
            available: false,
        },
    ];
    for (requester, expected) in [
        (
            Requester::Owner,
            "<query xmlns=\"http://jabber.org/protocol/disco#items\"><item jid=\"alice@example.com/desk\"/><item jid=\"alice@example.com/phone\"/></query>",
        ),
        (
            Requester::PresenceAuthorized,
            "<query xmlns=\"http://jabber.org/protocol/disco#items\"><item jid=\"alice@example.com/desk\"/></query>",
        ),
    ] {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let items = resource_items("alice@example.com", requester, &resources, &mut arena)?;
        let element = items_in(None, &items, &mut arena)?;
        let mut xml = String::new();
        element.resolve(&arena)?.write_xml(&mut xml)?;
        assert_eq!(xml, expected);
    }
    Ok(())
}

struct UnexpectedSessions;

impl SessionLookup for UnexpectedSessions {
    fn resources<'a>(
        &'a self,
        _: &'a AccountKey,
    ) -> ExtensionFuture<'a, Result<Vec<BoundResource>, DeliveryError>> {
        panic!("hidden and missing account queries must not inspect sessions")
    }
}

#[test]
fn missing_accounts_answer_like_hidden_ones() -> TestResult {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
    let transaction = block_on(storage.begin_read())?;
    let discovery = Discovery::default();
    for namespace in [INFO_NAMESPACE, ITEMS_NAMESPACE] {
        for node in [None, Some("x")] {
            let mut request_arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
            let sender = Jid::parse_in("bob@example.com/desk", &mut request_arena)?;
            let target = Jid::parse_in("alice@example.com", &mut request_arena)?;
            let mut builder = Element::builder_in("query", namespace, &mut request_arena)?;
            if let Some(node) = node {
                builder = builder.attribute("node", "", node)?;
            }
            let query = builder.build()?;
            let request = || -> Result<IqRequest<'_, GlobalChunkAllocator>, Box<dyn Error>> {
                Ok(IqRequest {
                    sender: sender.resolve(&request_arena)?,
                    target: target.resolve(&request_arena)?,
                    discovery: &discovery,
                    sessions: &UnexpectedSessions,
                    requester: Some(Requester::Other),
                    lang: None,
                    space: None,
                    received_at: std::time::SystemTime::UNIX_EPOCH,
                    payload: query.resolve(&request_arena)?,
                })
            };
            let mut hidden_arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
            let mut missing_arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
            let hidden = block_on(
                <Disco as IqHandler<GlobalChunkAllocator, RedbStorage>>::get(
                    &Disco,
                    request()?,
                    &transaction,
                    &mut hidden_arena,
                ),
            )
            .map(|reply| reply.payload);
            let missing =
                <Disco as IqHandler<GlobalChunkAllocator, RedbStorage>>::get_missing_account(
                    &Disco,
                    request()?,
                    &mut missing_arena,
                );
            match (hidden, missing) {
                (Ok(Some(hidden)), Ok(Some(missing))) => {
                    let mut hidden_xml = String::new();
                    hidden.resolve(&hidden_arena)?.write_xml(&mut hidden_xml)?;
                    let mut missing_xml = String::new();
                    missing
                        .resolve(&missing_arena)?
                        .write_xml(&mut missing_xml)?;
                    assert_eq!(hidden_xml, missing_xml);
                }
                (Err(hidden), Err(missing)) => {
                    assert_eq!(
                        hidden,
                        HandlerError::Stanza(StanzaErrorCondition::ServiceUnavailable).into()
                    );
                    assert_eq!(hidden, missing);
                }
                _ => panic!("hidden and missing answers must have the same shape"),
            }
        }
    }
    Ok(())
}

/// Keeps the node `n` for every account.
struct Shelf(&'static str);

impl Extension<GlobalChunkAllocator, RedbStorage> for Shelf {
    fn name(&self) -> &'static str {
        self.0
    }

    fn register(
        self: Arc<Self>,
        _host: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.account_nodes(self)
    }
}

impl AccountNodes<GlobalChunkAllocator, RedbStorage> for Shelf {
    fn list<'a>(
        &'a self,
        account: &'a AccountKey,
        _: JidRef<'a>,
        _: &'a <RedbStorage as Storage>::Read,
        response: &'a mut Arena<GlobalChunkAllocator>,
        items: &'a mut Vec<Element>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async move {
            let item = item_in(account.as_str(), Some("n"), None, response);
            items.push(item.map_err(|_| StanzaErrorCondition::InternalServerError)?);
            Ok(())
        })
    }

    fn node<'a>(
        &'a self,
        _: &'a AccountKey,
        _: JidRef<'a>,
        query: Query<'a>,
        _: Result<Option<rsm::Request<'a>>, StanzaErrorCondition>,
        _: &'a <RedbStorage as Storage>::Read,
        response: &'a mut Arena<GlobalChunkAllocator>,
    ) -> ExtensionFuture<'a, Result<NodeAnswer, HandlerError>> {
        Box::pin(async move {
            if query.node != Some("n") {
                return Ok(NodeAnswer::Unknown);
            }
            info_in(query.node, &[], &[], response)
                .map(NodeAnswer::Found)
                .map_err(|_| StanzaErrorCondition::InternalServerError.into())
        })
    }

    fn delete_node<'a>(
        &'a self,
        _: &'a AccountKey,
        _: &'a str,
        _: &'a mut <RedbStorage as Storage>::Write,
        _: &'a dyn HostLookup,
        _: &'a dyn SessionLookup,
    ) -> ExtensionFuture<'a, Result<Option<Effects<GlobalChunkAllocator>>, HandlerError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Asks Alice's account in the name of a stranger, so that no session is looked up.
fn ask_as_stranger(
    registry: &ExtensionRegistry<GlobalChunkAllocator, RedbStorage>,
    namespace: &str,
    node: Option<&str>,
) -> TestResult<Result<String, IqError>> {
    let directory = tempfile::tempdir()?;
    let storage = RedbStorage::open(directory.path().join("lonewolf.dat"))?;
    let transaction = block_on(storage.begin_read())?;
    let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let sender = Jid::parse_in("bob@example.com/desk", &mut arena)?;
    let target = Jid::parse_in("alice@example.com", &mut arena)?;
    let mut query = Element::builder_in("query", namespace, &mut arena)?;
    if let Some(node) = node {
        query = query.attribute("node", "", node)?;
    }
    let query = query.build()?;
    let request = IqRequest {
        sender: sender.resolve(&arena)?,
        target: target.resolve(&arena)?,
        discovery: registry.discovery(),
        sessions: &UnexpectedSessions,
        requester: Some(Requester::Other),
        lang: None,
        space: None,
        received_at: std::time::SystemTime::UNIX_EPOCH,
        payload: query.resolve(&arena)?,
    };
    let handler = registry
        .iq()
        .find(IqScope::Account, IqRequestType::Get, namespace, "query")
        .ok_or("missing route")?;
    let mut response = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    Ok(
        match block_on(handler.get(request, &transaction, &mut response)) {
            Ok(reply) => {
                let mut xml = String::new();
                let payload = reply.payload.ok_or("missing payload")?;
                payload.resolve(&response)?.write_xml(&mut xml)?;
                Ok(xml)
            }
            Err(error) => Err(error),
        },
    )
}

#[test]
fn accounts_show_the_nodes_of_an_extension_in_whatever_order_both_are_enabled() -> TestResult {
    let mut extensions = Extensions::<GlobalChunkAllocator, RedbStorage>::default();
    extensions.register(Arc::new(Disco))?;
    for name in ["shelf", "second"] {
        extensions.register(Arc::new(Shelf(name)))?;
    }
    for names in [["disco", "shelf"], ["shelf", "disco"]] {
        let registry = extensions.enable_host("example.com", names)?;
        assert_eq!(
            ask_as_stranger(&registry, ITEMS_NAMESPACE, None)?.as_deref(),
            Ok(
                "<query xmlns=\"http://jabber.org/protocol/disco#items\"><item jid=\"alice@example.com\" node=\"n\"/></query>"
            )
        );
        assert_eq!(
            ask_as_stranger(&registry, INFO_NAMESPACE, Some("n"))?.as_deref(),
            Ok("<query xmlns=\"http://jabber.org/protocol/disco#info\" node=\"n\"/>")
        );
        assert_eq!(
            ask_as_stranger(&registry, INFO_NAMESPACE, Some("other"))?,
            Err(StanzaErrorCondition::ServiceUnavailable.into())
        );
    }
    let registry = extensions.enable_host("example.com", ["disco"])?;
    assert_eq!(
        ask_as_stranger(&registry, INFO_NAMESPACE, Some("n"))?,
        Err(StanzaErrorCondition::ServiceUnavailable.into())
    );
    assert!(matches!(
        extensions.enable_host("example.com", ["shelf", "disco", "second"]),
        Err(RegistrationError::DuplicateAccountNodes)
    ));
    Ok(())
}
