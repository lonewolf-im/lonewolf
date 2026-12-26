// SPDX-License-Identifier: Apache-2.0

use super::*;
use lonewolf_extension::Extensions;
use lonewolf_extension::roster::Roster;

async fn roster_request(
    kind: &str,
    attributes: &str,
    item: &str,
) -> TestResult<Parsed<Stanza, GlobalChunkAllocator>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'><iq type='{kind}' id='own'{attributes}><query xmlns='jabber:iq:roster'>{item}</query></iq>"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(4096).ok_or("stanza limit")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
        return Err("expected IQ".into());
    };
    Ok(parsed)
}

async fn roster_session(
    fixture: &Fixture,
) -> TestResult<(
    Router<GlobalChunkAllocator>,
    BoundSession<'_, GlobalChunkAllocator, ControlledWriter>,
)> {
    let mut extensions = Extensions::default();
    extensions.register(Arc::new(Roster::default()))?;
    let router = Router::new(
        Hosts::new(&Config::default().hosts, None)?,
        LocalRouter::new(GlobalChunkAllocator),
    )
    .with_extensions(std::collections::BTreeMap::from([(
        "localhost".into(),
        extensions.enable_host("localhost", ["roster"])?,
    )]));
    let registration = router
        .handle()
        .register(
            fixture.registration.account(),
            Some("desk"),
            NonZeroUsize::MIN,
        )
        .await?;
    let (_sender, incoming) = async_channel::bounded(1);
    let session = fixture.bound_session(
        GlobalChunkAllocator,
        registration,
        router.handle(),
        incoming,
    )?;
    Ok((router, session))
}

#[test]
fn a_session_that_outlives_its_account_finds_its_roster_unavailable() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(&[]).await?;
        let (router, mut session) = roster_session(&fixture).await?;
        let mut deletion = fixture.storage.begin_write().await?;
        deletion
            .delete_account(fixture.registration.account())
            .await?;
        deletion.commit().await?;

        for (kind, item) in [("get", ""), ("set", "<item jid='carol@localhost'/>")] {
            for attributes in ["", " to='bob@localhost'"] {
                session
                    .handle_stanza(roster_request(kind, attributes, item).await?)
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                session
                    .outbox
                    .flush()
                    .await
                    .map_err(|error| format!("{error:?}"))?;
                let reply = session.outbox.writer.written.pop().ok_or("missing reply")?;
                assert!(reply.contains("<service-unavailable "), "{reply}");
                assert!(session.outbox.writer.written.is_empty());
            }
        }
        drop(session);
        router.shutdown().await?;
        fixture.finish().await
    }))?
}

#[test]
fn an_ended_session_gets_no_refusal_for_the_roster_of_another_account() -> TestResult {
    Runtime::new()?.block_on(crate::test_time::timeout(Duration::from_secs(5), async {
        let fixture = Fixture::new(&[]).await?;
        let (router, mut session) = roster_session(&fixture).await?;
        router
            .handle()
            .retire_account(fixture.registration.account())
            .await?;
        session
            .handle_stanza(roster_request("set", " to='alice@localhost'", "").await?)
            .await
            .map_err(|error| format!("{error:?}"))?;
        session
            .outbox
            .flush()
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(session.outbox.writer.written.is_empty());
        drop(session);
        router.shutdown().await?;
        fixture.finish().await
    }))?
}
