// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::disco::Disco;
use lonewolf_extension::iq::IqRequest;
use lonewolf_extension::pep::PepFactory;
use lonewolf_extension::roster::RosterFactory;
use lonewolf_extension::{Effects, ExtensionRegistry, Extensions};
use lonewolf_storage::WriteTransaction;
use lonewolf_xmpp::parser::{ParserConfig, parse_element};
use prometheus_client::registry::Registry;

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
    let mut metrics = Registry::default();
    for source in registry.collectors() {
        metrics.register_collector(source.collector());
    }
    let mut output = String::new();
    prometheus_client::encoding::text::encode(&mut output, &metrics)?;
    Ok(output
        .lines()
        .filter(|line| line.starts_with("pep_requests_total"))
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
                received_at: std::time::SystemTime::UNIX_EPOCH,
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
