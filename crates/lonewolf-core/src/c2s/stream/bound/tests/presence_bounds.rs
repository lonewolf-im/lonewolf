// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::parser::Parsed;

use super::*;

async fn parsed_large(xml: &str) -> TestResult<Parsed<Stanza, GlobalChunkAllocator>> {
    let xml = format!(
        "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client'>{xml}"
    );
    let mut parser = XmppParser::new(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: NonZeroUsize::new(262_144).ok_or("limit")?,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    );
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamStart { .. })
    ));
    match parser.next_event().await? {
        Some(StreamEvent::Stanza(stanza)) => Ok(stanza),
        _ => Err("missing stanza".into()),
    }
}

async fn bind<'a>(
    fixture: &'a Fixture,
    resource: &str,
) -> TestResult<BoundSession<'a, GlobalChunkAllocator, ControlledWriter>> {
    let router = fixture.router.handle();
    let registration = router
        .register(
            fixture.registration.account(),
            Some(resource),
            NonZeroUsize::new(4).ok_or("resource limit")?,
        )
        .await?;
    let (_, incoming) = async_channel::bounded(1);
    fixture.bound_session(GlobalChunkAllocator, registration, router, incoming)
}

async fn assert_refused(presence: String) -> TestResult {
    let fixture = Fixture::new(&[]).await?;
    let mut sender = bind(&fixture, "desk").await?;
    let mut sibling = bind(&fixture, "phone").await?;
    sibling
        .handle_availability(parsed("<presence/>").await?, true)
        .await
        .map_err(|error| format!("{error:?}"))?;
    sibling
        .outbox
        .flush()
        .await
        .map_err(|error| format!("{error:?}"))?;
    drop(sibling.registration.take_queued());
    sender
        .handle_availability(parsed_large(&presence).await?, true)
        .await
        .map_err(|error| format!("{error:?}"))?;
    sender
        .outbox
        .flush()
        .await
        .map_err(|error| format!("{error:?}"))?;
    assert_eq!(sender.outbox.writer.written.len(), 1);
    let reply = &sender.outbox.writer.written[0];
    assert!(reply.contains("not-acceptable"));
    assert!(reply.contains("Presence exceeds the 128-element or 64 KiB server memory limit."));
    assert!(reply.contains(r#"type="error""#));
    assert!(!reply.contains("<a/>") && !reply.contains("urn:test:x"));
    assert!(reply.len() < 1024);
    assert!(sender.presence.priority.is_none());
    assert!(sibling.registration.take_queued().is_empty());
    sender
        .handle_availability(parsed("<presence id='ok'/>").await?, true)
        .await
        .map_err(|error| format!("{error:?}"))?;
    sender
        .outbox
        .flush()
        .await
        .map_err(|error| format!("{error:?}"))?;
    assert!(
        sender
            .outbox
            .writer
            .written
            .iter()
            .any(|xml| xml.contains(r#"id="ok""#))
    );
    assert!(sender.presence.priority.is_some());
    assert_eq!(sibling.registration.take_queued().len(), 1);
    drop((sender, sibling));
    fixture.finish().await
}

#[test]
fn presence_with_too_many_elements_but_little_content_is_refused_and_not_stored_or_broadcast()
-> TestResult {
    Runtime::new()?.block_on(assert_refused(format!(
        "<presence id='many'><x xmlns='urn:test:x'>{}</x></presence>",
        "<a/>".repeat(129)
    )))
}

#[test]
fn presence_with_few_elements_but_too_much_content_is_refused_and_not_stored_or_broadcast()
-> TestResult {
    Runtime::new()?.block_on(assert_refused(format!(
        "<presence id='large'><status>{}</status></presence>",
        "s".repeat(80_000)
    )))
}

#[test]
fn presence_at_the_element_limit_is_accepted() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut session = bind(&fixture, "desk").await?;
        session
            .handle_availability(
                parsed_large(&format!(
                    "<presence id='edge'><x xmlns='urn:test:x'>{}</x></presence>",
                    "<a/>".repeat(127)
                ))
                .await?,
                true,
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        session
            .outbox
            .flush()
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(session.presence.priority.is_some());
        drop(session);
        fixture.finish().await
    })
}

#[test]
fn ordinary_presence_with_a_status_and_payload_is_accepted() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut session = bind(&fixture, "desk").await?;
        session
            .handle_availability(
                parsed_large(&format!(
                    "<presence id='plain'><show>away</show><status>{}</status><c xmlns='http://jabber.org/protocol/caps' hash='sha-1' node='urn:test' ver='abc'/><x xmlns='vcard-temp:x:update'><photo>abc</photo></x></presence>",
                    "s".repeat(2000)
                ))
                .await?,
                true,
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        session
            .outbox
            .flush()
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(session.presence.priority.is_some());
        assert!(!session.outbox.writer.written[0].contains("not-acceptable"));
        drop(session);
        fixture.finish().await
    })
}

#[test]
fn dense_unavailable_presence_still_goes_offline_and_is_broadcast_without_its_payload() -> TestResult
{
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut sender = bind(&fixture, "desk").await?;
        let mut sibling = bind(&fixture, "phone").await?;
        for session in [&mut sender, &mut sibling] {
            session
                .handle_availability(parsed("<presence/>").await?, true)
                .await
                .map_err(|error| format!("{error:?}"))?;
            session
                .outbox
                .flush()
                .await
                .map_err(|error| format!("{error:?}"))?;
        }
        drop(sibling.registration.take_queued());
        sender
            .handle_availability(
                parsed_large(&format!(
                    "<presence type='unavailable' id='away'><x xmlns='urn:test:x'>{}</x></presence>",
                    "<a/>".repeat(25_000)
                ))
                .await?,
                false,
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert!(sender.presence.priority.is_none());
        let queued = sibling.registration.take_queued();
        assert_eq!(queued.len(), 1);
        let mut xml = String::new();
        queued[0].stanza.resolve()?.write_xml(&mut xml)?;
        assert!(xml.contains(r#"type="unavailable""#), "{xml}");
        assert!(xml.contains("alice@localhost/desk") || xml.contains("bob@localhost/desk"), "{xml}");
        assert!(!xml.contains("urn:test:x") && !xml.contains("<a/>"), "{xml}");
        drop((sender, sibling, queued));
        fixture.finish().await
    })
}
