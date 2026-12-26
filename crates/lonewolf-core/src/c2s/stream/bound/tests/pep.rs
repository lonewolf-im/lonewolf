// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::bookmarks::NATIVE_NODE;
use lonewolf_extension::disco::Disco;
use lonewolf_extension::iq::IqRequest;
use lonewolf_extension::pep::PepFactory;
use lonewolf_extension::roster::RosterFactory;
use lonewolf_extension::{CollectorSource, Effects, ExtensionRegistry, Extensions};
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::bookmarks::{BookmarkReads, BookmarkSource};
use lonewolf_storage::private::{PrivateXmlChange, PrivateXmlQuota, PrivateXmlWrites};
use lonewolf_storage::pubsub::PubsubReads;
use lonewolf_xmpp::parser::{ParserConfig, parse_element};
use prometheus_client::registry::Registry;

use super::vcard::{UncertainCommitBackend, memory_storage};
use super::*;
use crate::delivery::failure_tests::fail_commit;
use crate::delivery::{EffectsError, EffectsIdentity};

const PUBSUB: &str = "http://jabber.org/protocol/pubsub";

async fn finish_write(
    fixture: &Fixture,
    transaction: impl WriteTransaction + 'static,
    effects: Effects<GlobalChunkAllocator>,
) -> TestResult<Result<(), EffectsError>> {
    let handle = fixture.router.handle();
    let finished = commit_and_deliver(
        fixture.work.start(),
        Arc::clone(handle.order()),
        transaction,
        effects,
        RouterDelivery::new(&handle, &fixture.storage, &GlobalChunkAllocator, None),
        None,
        EffectsDiagnostics {
            identity: EffectsIdentity::Account(fixture.registration.account().clone()),
            commit_operation: "iq_set_commit",
            delivery_operation: "iq_set_effects",
        },
    )
    .finished()
    .await
    .ok_or("lost write")?;
    Ok(finished.map(|_| ()))
}

fn requests(
    registry: &ExtensionRegistry<GlobalChunkAllocator, RedbStorage>,
) -> TestResult<Vec<String>> {
    samples(registry.collectors(), "pep_requests_total")
}

fn samples(sources: &[Arc<dyn CollectorSource>], family: &str) -> TestResult<Vec<String>> {
    let mut metrics = Registry::default();
    for source in sources {
        metrics.register_collector(source.collector());
    }
    let mut output = String::new();
    prometheus_client::encoding::text::encode(&mut output, &metrics)?;
    Ok(output
        .lines()
        .filter(|line| line.starts_with(family))
        .map(String::from)
        .collect())
}

#[test]
fn a_personal_eventing_write_counts_as_done_only_once_it_commits() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut extensions = Extensions::default();
        extensions.register_factory(Box::new(RosterFactory))?;
        extensions.register(Arc::new(Disco))?;
        extensions.register_factory(Box::new(PepFactory::default()))?;
        let registry = extensions.enable_host("localhost", ["roster", "disco", "pep"])?;
        let handler = registry
            .iq()
            .find(IqScope::Account, IqRequestType::Set, PUBSUB, "pubsub")
            .ok_or("missing route")?;
        let mut jids = Arena::try_new(Default::default())?;
        let sender = Jid::parse_in("bob@localhost/phone", &mut jids)?.resolve(&jids)?;
        let publish = format!(
            "<pubsub xmlns='{PUBSUB}'><publish node='n'><item id='1'><a xmlns='urn:a'/></item></publish></pubsub>"
        );
        let payload = parse_element(
            publish.as_bytes(),
            ParserConfig {
                max_stanza_bytes: NonZeroUsize::new(4_096).ok_or("zero maximum")?,
                arena: Default::default(),
            },
            GlobalChunkAllocator,
        )
        .await?;
        let delivery =
            RouterDelivery::new(&fixture.router.handle(), &fixture.storage, &GlobalChunkAllocator, None);
        let discovery = Discovery::default();
        let staged = async || {
            let mut transaction = fixture.storage.begin_write().await?;
            let request = IqRequest {
                sender,
                target: sender.bare(),
                discovery: &discovery,
                sessions: &delivery,
                requester: None,
                lang: None,
                space: None,
                payload: payload.value().resolve(payload.arena())?,
            };
            let mut response = Arena::try_new(Default::default())?;
            let reply = handler
                .set(request, &mut transaction, &delivery, &mut response)
                .await
                .map_err(|_| "refused publish")?;
            TestResult::Ok((transaction, reply.effects))
        };

        let (transaction, effects) = staged().await?;
        let (transaction, release) = fail_commit(transaction);
        release.send(()).map_err(|_| "commit was cancelled")?;
        let failed = finish_write(&fixture, transaction, effects).await?;
        assert!(matches!(failed, Err(EffectsError::Commit(_))));
        assert_eq!(requests(&registry)?, [""; 0]);

        let (transaction, effects) = staged().await?;
        assert!(finish_write(&fixture, transaction, effects).await?.is_ok());
        assert_eq!(
            requests(&registry)?,
            [r#"pep_requests_total{operation="publish",outcome="ok"} 1"#]
        );
        fixture.finish().await
    })
}

#[test]
fn a_session_goes_on_when_the_commit_of_its_bookmark_import_fails() -> TestResult {
    let backend = UncertainCommitBackend::default();
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(&[]).await?;
        let owner = fixture.registration.account().clone();
        let storage = memory_storage(backend.clone())?;
        let mut initial = storage.begin_write().await?;
        initial
            .create_account(NewAccount {
                key: owner.clone(),
                credentials: credentials(),
            })
            .await?;
        let list = PrivateXmlChange {
            namespace: "storage:bookmarks",
            name: "storage",
            xml: Some(
                "<storage xmlns='storage:bookmarks' xml:lang='' xml:space='default'><conference jid='a@r'/></storage>",
            ),
        };
        initial
            .update_private_xml(&owner, &[list], PrivateXmlQuota::default())
            .await?;
        initial.commit().await?;
        fixture.storage = storage;

        let mut extensions = Extensions::default();
        for factory in lonewolf_extension::builtin("0.0.0") {
            extensions.register_factory(factory)?;
        }
        let registry =
            extensions.enable_host("localhost", ["roster", "disco", "private", "pep"])?;
        let collectors = registry.collectors().to_vec();
        fixture.router = fixture
            .router
            .with_extensions(std::collections::BTreeMap::from([(
                "localhost".into(),
                registry,
            )]));
        let registration = fixture
            .router
            .handle()
            .register(
                &owner,
                Some("importing"),
                NonZeroUsize::new(2).ok_or("resource limit")?,
            )
            .await?;
        let (_, incoming) = async_channel::bounded(1);
        let mut outbox = fixture.outbox(GlobalChunkAllocator, ControlledWriter::default());
        outbox.liveness = registration.liveness();
        let mut session = BoundSession {
            registration,
            router: fixture.router.handle(),
            storage: fixture.storage.clone(),
            allocator: GlobalChunkAllocator,
            work: fixture.work.handle(),
            presence: ResourcePresence::default(),
            recipients: RecipientLimiter::new(
                NonZeroUsize::MIN,
                NonZeroUsize::MIN,
                Instant::now(),
                crate::c2s::metrics::C2sWorkerMetrics::detached(),
            ),
            incoming,
            outbox,
        };

        backend.fail_next_sync.store(true, Ordering::SeqCst);
        assert!(session.announce_bound().await.is_ok());
        assert!(!backend.fail_next_sync.load(Ordering::SeqCst));
        assert_eq!(
            samples(&collectors, "pep_bookmark")?,
            [r#"pep_bookmark_imports_total{source="private_xml",outcome="failed"} 1"#]
        );
        drop(session);
        fixture.finish().await?;

        let recovered = memory_storage(backend)?;
        let snapshot = recovered.begin_read().await?;
        let is_marked = snapshot
            .bookmarks_imported(&owner, BookmarkSource::PrivateXml)
            .await?;
        let has_node = snapshot
            .pubsub_node(owner.as_str(), NATIVE_NODE)
            .await?
            .is_some();
        assert_eq!(is_marked, has_node);
        Ok(())
    })
}
