// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::error::Error;
use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;

use compio::runtime::Runtime;
use futures_util::future::join;
use futures_util::poll;
use lonewolf_admin::{EventingNode, EventingNodes, NodeDeleted, NodePage, NodesError};
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramSha1Verifier, ScramVerifier,
};
use lonewolf_extension::delivery::{
    DeliveryError, Failure, FailureKind, HandlerError, HostLookup, SessionLookup,
};
use lonewolf_extension::discovery::{AccountNodes, NodeAnswer, Query};
use lonewolf_extension::pubsub::{AccessModel, MaxItems, NodeConfig, SendLastItem};
use lonewolf_extension::{
    Effects, Extension, ExtensionFuture, Extensions, RegistrationError, Slots,
};
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::pubsub::{NewPubsubItem, PubsubQuota, PubsubReads, PubsubWrites};
use lonewolf_storage::{RedbStorage, Storage, StorageErrorKind, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::{Jid, JidRef};
use lonewolf_xmpp::stanza::{Element, StanzaErrorCondition, rsm};
use parking_lot::Mutex as PlMutex;
use redb::backends::InMemoryBackend;
use redb::{Database, TableDefinition};

use super::{NodeAdmin, channel, run};
use crate::config::Config;
use crate::hosts::Hosts;
use crate::router::Router;
use crate::router::local::LocalRouter;
use crate::test_time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const ALICE: &str = "alice@localhost";
const ACCOUNTS: TableDefinition<&str, &[u8]> = TableDefinition::new("lonewolf_accounts");
const QUOTA: PubsubQuota = PubsubQuota {
    max_nodes: NonZeroUsize::MAX,
    max_bytes: NonZeroUsize::MAX,
    max_subscriptions: NonZeroUsize::MAX,
};

/// Stands in for personal eventing. Its effects record whether they ran after the commit.
#[derive(Default)]
struct Shelf {
    storage: Option<RedbStorage>,
    failure: Option<HandlerError>,
    undeliverable: bool,
    log: Arc<PlMutex<Vec<String>>>,
}

impl Extension<GlobalChunkAllocator, RedbStorage> for Shelf {
    fn name(&self) -> &'static str {
        "shelf"
    }

    fn register(
        self: Arc<Self>,
        _: &str,
        slots: &mut Slots<'_, GlobalChunkAllocator, RedbStorage>,
    ) -> Result<(), RegistrationError> {
        slots.account_nodes(self)
    }
}

impl AccountNodes<GlobalChunkAllocator, RedbStorage> for Shelf {
    fn list<'a>(
        &'a self,
        _: &'a AccountKey,
        _: JidRef<'a>,
        _: &'a <RedbStorage as Storage>::Read,
        _: &'a mut Arena<GlobalChunkAllocator>,
        _: &'a mut Vec<Element>,
    ) -> ExtensionFuture<'a, Result<(), HandlerError>> {
        Box::pin(async { Ok(()) })
    }

    fn node<'a>(
        &'a self,
        _: &'a AccountKey,
        _: JidRef<'a>,
        _: Query<'a>,
        _: Result<Option<rsm::Request<'a>>, StanzaErrorCondition>,
        _: &'a <RedbStorage as Storage>::Read,
        _: &'a mut Arena<GlobalChunkAllocator>,
    ) -> ExtensionFuture<'a, Result<NodeAnswer, HandlerError>> {
        Box::pin(async { Ok(NodeAnswer::Unknown) })
    }

    fn delete_node<'a>(
        &'a self,
        account: &'a AccountKey,
        node: &'a str,
        transaction: &'a mut <RedbStorage as Storage>::Write,
        _: &'a dyn HostLookup,
        _: &'a dyn SessionLookup,
    ) -> ExtensionFuture<'a, Result<Option<Effects<GlobalChunkAllocator>>, HandlerError>> {
        Box::pin(async move {
            self.log
                .lock()
                .push(format!("deletes {node} of {}", account.as_str()));
            let existed = transaction
                .delete_pubsub_node(account.as_str(), node)
                .await
                .map_err(|_| StanzaErrorCondition::InternalServerError)?;
            if let Some(failure) = self.failure {
                return Err(failure);
            }
            if !existed {
                return Ok(None);
            }
            let log = Arc::clone(&self.log);
            let storage = self.storage.clone();
            let undeliverable = self.undeliverable;
            let (owner, node) = (account.clone(), node.to_owned());
            Ok(Some(Effects::new(vec![account.clone()], move |_| {
                Box::pin(async move {
                    let storage = storage.ok_or(DeliveryError)?;
                    let read = storage.begin_read().await.map_err(|_| DeliveryError)?;
                    let stored = read
                        .pubsub_node(owner.as_str(), &node)
                        .await
                        .map_err(|_| DeliveryError)?;
                    log.lock()
                        .push(format!("announces, still stored: {}", stored.is_some()));
                    if undeliverable {
                        Err(DeliveryError)
                    } else {
                        Ok(())
                    }
                })
            })))
        })
    }
}

fn run_test(test: impl Future<Output = TestResult>) -> TestResult {
    Runtime::new()?.block_on(timeout(Duration::from_secs(5), test))?
}

fn storage() -> TestResult<RedbStorage> {
    Ok(RedbStorage::new(
        Database::builder()
            .set_cache_size(1024 * 1024)
            .create_with_backend(InMemoryBackend::new())?,
    )?)
}

fn router(shelf: Option<Arc<Shelf>>) -> TestResult<Router<GlobalChunkAllocator>> {
    let mut config = Config::default();
    for host in config.hosts.values_mut() {
        host.extensions.clear();
    }
    let router = Router::new(
        Hosts::new(&config.hosts, config.xmpp.default_host.as_deref())?,
        LocalRouter::new(GlobalChunkAllocator),
    );
    let Some(shelf) = shelf else {
        return Ok(router);
    };
    let mut extensions = Extensions::default();
    extensions.register(shelf)?;
    Ok(router.with_extensions(BTreeMap::from([(
        "localhost".to_owned(),
        extensions.enable_host("localhost", ["shelf"])?,
    )])))
}

/// Drops the admin side after `requests`, so returning at all shows that the task ended.
async fn serve<T>(
    storage: &RedbStorage,
    router: &Router<GlobalChunkAllocator>,
    requests: impl AsyncFnOnce(&NodeAdmin) -> T,
) -> T {
    let (admin, receiver) = channel();
    let handle = router.handle();
    let ((), output) = join(
        run(receiver, storage, &handle, &GlobalChunkAllocator),
        async move {
            let output = requests(&admin).await;
            drop(admin);
            output
        },
    )
    .await;
    output
}

fn key(value: &str) -> TestResult<AccountKey> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in(value, &mut arena)?;
    Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
}

async fn create_account(storage: &RedbStorage, account: &AccountKey) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction
        .create_account(NewAccount {
            key: account.clone(),
            credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                [1; 16],
                SCRAM_POLICY_ITERATIONS,
                [2; 20],
                [3; 20],
            ))),
        })
        .await?;
    transaction.commit().await?;
    Ok(())
}

async fn create_node(
    storage: &RedbStorage,
    account: &AccountKey,
    node: &str,
    record: &[u8],
) -> TestResult {
    let mut transaction = storage.begin_write().await?;
    transaction
        .create_pubsub_node(account.as_str(), node, record, QUOTA)
        .await?;
    for id in ["1", "2"] {
        let item = NewPubsubItem {
            id,
            publisher: account.as_str(),
            published_at: 0,
            payload: "<tune xmlns='urn:test'/>",
        };
        transaction
            .put_pubsub_item(account.as_str(), node, item, NonZeroUsize::MAX, QUOTA)
            .await?;
    }
    transaction.commit().await?;
    Ok(())
}

async fn stored(storage: &RedbStorage, account: &AccountKey) -> TestResult<Vec<String>> {
    let read = storage.begin_read().await?;
    let nodes = read
        .pubsub_nodes_after(account.as_str(), None, NonZeroUsize::MAX)
        .await?;
    Ok(nodes.into_iter().map(|node| node.node).collect())
}

fn names(page: Option<NodePage>) -> TestResult<Vec<String>> {
    let page = page.ok_or("the account is missing")?;
    Ok(page.nodes.into_iter().map(|node| node.node).collect())
}

fn open_settings() -> Vec<u8> {
    NodeConfig {
        access: AccessModel::Open,
        roster_groups: Vec::new(),
        persist_items: true,
        max_items: MaxItems::Count(NonZeroU32::MIN),
        send_last_item: SendLastItem::Never,
        deliver_notifications: true,
        deliver_payloads: true,
        notify_retract: true,
        title: String::new(),
        payload_type: String::new(),
    }
    .encode()
}

fn storage_failure<T>(result: Result<T, NodesError>) -> Option<(StorageErrorKind, &'static str)> {
    match result {
        Err(NodesError::Storage { error, operation }) => Some((error.kind(), operation)),
        _ => None,
    }
}

#[test]
fn list_pages_the_stored_nodes_and_tells_whether_the_host_runs_personal_eventing() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let alice = key(ALICE)?;
        create_account(&storage, &alice).await?;
        create_node(&storage, &alice, "broken", &[0xff]).await?;
        create_node(&storage, &alice, "tune", &open_settings()).await?;
        create_node(&storage, &alice, "zeal", &open_settings()).await?;
        let read = storage.begin_read().await?;
        let mut bytes = Vec::new();
        for node in ["broken", "tune"] {
            let stored = read.pubsub_node(ALICE, node).await?;
            bytes.push(stored.ok_or("missing node")?.bytes);
        }

        for (shelf, configured) in [(None, false), (Some(Arc::default()), true)] {
            let router = router(shelf)?;
            let (first, second) = serve(&storage, &router, async |admin| {
                let two = NonZeroUsize::MIN.saturating_add(1);
                let first = admin.nodes(&alice, None, two).await?;
                let second = admin.nodes(&alice, Some("tune"), two).await?;
                Ok::<_, NodesError>((first, second))
            })
            .await?;
            let node = |node: &str, access_model, bytes| EventingNode {
                node: node.to_owned(),
                access_model,
                items: 2,
                bytes,
            };
            assert_eq!(
                first,
                Some(NodePage {
                    configured,
                    nodes: vec![
                        node("broken", None, bytes[0]),
                        node("tune", Some("open"), bytes[1]),
                    ],
                })
            );
            assert_eq!(names(second)?, ["zeal"]);
            router.shutdown().await?;
        }
        Ok(())
    })
}

#[test]
fn a_missing_account_has_no_list_and_no_node_to_delete() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let alice = key(ALICE)?;
        create_node(&storage, &alice, "left-behind", &open_settings()).await?;
        for shelf in [None, Some(Arc::<Shelf>::default())] {
            let router = router(shelf.clone())?;
            let (page, outcome) = serve(&storage, &router, async |admin| {
                let page = admin.nodes(&alice, None, NonZeroUsize::MIN).await?;
                let outcome = admin.delete(&alice, "left-behind").await?;
                Ok::<_, NodesError>((page, outcome))
            })
            .await?;
            assert_eq!(page, None);
            assert_eq!(outcome, NodeDeleted::AccountNotFound);
            assert!(shelf.is_none_or(|shelf| shelf.log.lock().is_empty()));
            router.shutdown().await?;
        }
        assert_eq!(stored(&storage, &alice).await?, ["left-behind"]);
        Ok(())
    })
}

#[test]
fn delete_without_personal_eventing_removes_only_the_named_node() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let router = router(None)?;
        let alice = key(ALICE)?;
        create_account(&storage, &alice).await?;
        create_node(&storage, &alice, "n", &[0xff]).await?;
        create_node(&storage, &alice, "n/1", &open_settings()).await?;

        let outcomes = serve(&storage, &router, async |admin| {
            Ok::<_, NodesError>([
                admin.delete(&alice, "n").await?,
                admin.delete(&alice, "n").await?,
                admin.delete(&alice, "N/1").await?,
            ])
        })
        .await?;

        assert_eq!(
            outcomes,
            [
                NodeDeleted::Done,
                NodeDeleted::NodeNotFound,
                NodeDeleted::NodeNotFound,
            ]
        );
        assert_eq!(stored(&storage, &alice).await?, ["n/1"]);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn delete_commits_at_once_and_announces_in_the_turn_of_the_account() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let shelf = Arc::new(Shelf {
            storage: Some(storage.clone()),
            ..Shelf::default()
        });
        let router = router(Some(Arc::clone(&shelf)))?;
        let alice = key(ALICE)?;
        create_account(&storage, &alice).await?;
        create_node(&storage, &alice, "n", &open_settings()).await?;
        let ((), earlier) = router
            .handle()
            .order()
            .fix(vec![alice.clone()], async { Ok::<_, NodesError>(()) })
            .await?;

        serve(&storage, &router, async |admin| -> TestResult {
            let mut deletion = pin!(admin.delete(&alice, "n"));
            while !stored(&storage, &alice).await?.is_empty() {
                assert!(poll!(&mut deletion).is_pending());
            }
            assert!(poll!(&mut deletion).is_pending());
            assert_eq!(*shelf.log.lock(), ["deletes n of alice@localhost"]);
            drop(earlier);
            assert_eq!(deletion.await?, NodeDeleted::Done);
            assert_eq!(admin.delete(&alice, "n").await?, NodeDeleted::NodeNotFound);
            Ok(())
        })
        .await?;

        assert_eq!(
            *shelf.log.lock(),
            [
                "deletes n of alice@localhost",
                "announces, still stored: false",
                "deletes n of alice@localhost",
            ]
        );
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_failed_deletion_keeps_the_node_and_a_failed_announcement_does_not_bring_it_back() -> TestResult
{
    run_test(async {
        let alice = key(ALICE)?;
        let internal = |kind| HandlerError::Internal {
            condition: StanzaErrorCondition::InternalServerError,
            failure: Failure {
                kind,
                operation: "test",
            },
        };
        for (failure, expected) in [
            (
                internal(FailureKind::Storage(StorageErrorKind::Unavailable)),
                Some((StorageErrorKind::Unavailable, "test")),
            ),
            (StanzaErrorCondition::InternalServerError.into(), None),
        ] {
            let storage = storage()?;
            create_account(&storage, &alice).await?;
            create_node(&storage, &alice, "n", &open_settings()).await?;
            let router = router(Some(Arc::new(Shelf {
                failure: Some(failure),
                ..Shelf::default()
            })))?;
            let result = serve(&storage, &router, async |admin| {
                admin.delete(&alice, "n").await
            })
            .await;
            assert!(result.is_err());
            assert_eq!(storage_failure(result), expected);
            assert_eq!(stored(&storage, &alice).await?, ["n"]);
            router.shutdown().await?;
        }

        let storage = storage()?;
        create_account(&storage, &alice).await?;
        create_node(&storage, &alice, "n", &open_settings()).await?;
        let router = router(Some(Arc::new(Shelf {
            storage: Some(storage.clone()),
            undeliverable: true,
            ..Shelf::default()
        })))?;
        let outcome = serve(&storage, &router, async |admin| {
            admin.delete(&alice, "n").await
        })
        .await?;
        assert_eq!(outcome, NodeDeleted::Done);
        assert!(stored(&storage, &alice).await?.is_empty());
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_storage_failure_names_the_operation_that_failed() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let router = router(None)?;
        let alice = key(ALICE)?;
        let raw = storage.as_ref().begin_write()?;
        raw.open_table(ACCOUNTS)?.insert(ALICE, &[0xff][..])?;
        raw.commit()?;

        let (page, outcome) = serve(&storage, &router, async |admin| {
            (
                admin.nodes(&alice, None, NonZeroUsize::MIN).await,
                admin.delete(&alice, "n").await,
            )
        })
        .await;

        let unreadable = Some((StorageErrorKind::CorruptData, "node_account_read"));
        assert_eq!(storage_failure(page), unreadable);
        assert_eq!(storage_failure(outcome), unreadable);
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn a_deletion_in_the_queue_runs_even_if_its_caller_goes_away() -> TestResult {
    run_test(async {
        let storage = storage()?;
        let router = router(None)?;
        let alice = key(ALICE)?;
        create_account(&storage, &alice).await?;
        create_node(&storage, &alice, "n", &open_settings()).await?;
        let (admin, receiver) = channel();
        {
            let mut deletion = pin!(admin.delete(&alice, "n"));
            assert!(poll!(&mut deletion).is_pending());
        }
        drop(admin);
        run(receiver, &storage, &router.handle(), &GlobalChunkAllocator).await;
        assert!(stored(&storage, &alice).await?.is_empty());
        router.shutdown().await?;
        Ok(())
    })
}

#[test]
fn requests_fail_once_the_task_has_ended() -> TestResult {
    run_test(async {
        let alice = key(ALICE)?;
        let (admin, receiver) = channel();
        drop(receiver);
        assert!(matches!(
            admin.nodes(&alice, None, NonZeroUsize::MIN).await,
            Err(NodesError::Other(_))
        ));
        assert!(matches!(
            admin.delete(&alice, "n").await,
            Err(NodesError::Other(_))
        ));
        Ok(())
    })
}
