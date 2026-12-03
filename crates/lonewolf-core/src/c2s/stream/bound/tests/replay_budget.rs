// SPDX-License-Identifier: Apache-2.0

use lonewolf_storage::roster::{PendingSubscription, RosterJid};
use lonewolf_xmpp::jid::Jid;

use super::super::replay::REPLAY_BYTES;
use super::*;
use crate::xml_stream::retained_charge;

#[derive(Default)]
struct HoldingWriter {
    held: Vec<Outgoing<GlobalChunkAllocator>>,
    peak: usize,
    largest: usize,
    flushes: usize,
    written: usize,
    ids: Vec<String>,
    xml: Vec<String>,
    fail_after: Option<usize>,
    recreate_on_flush: Option<(RedbStorage, AccountKey)>,
}

impl OutboxWriter<GlobalChunkAllocator> for HoldingWriter {
    async fn write(&mut self, output: Outgoing<GlobalChunkAllocator>) -> Result<(), CloseOutcome> {
        if self.fail_after.is_some_and(|limit| self.written >= limit) {
            return Err(CloseOutcome::TransportError);
        }
        let charge = match &output {
            Outgoing::Routed(stanza) | Outgoing::Delivered { stanza, .. } => {
                retained_charge(stanza)
            }
            Outgoing::Owned { .. } => 0,
        };
        self.largest = self.largest.max(charge);
        if let Outgoing::Delivered { stanza, .. } | Outgoing::Routed(stanza) = &output {
            self.ids
                .push(stanza.resolve()?.id()?.unwrap_or_default().to_owned());
            let mut xml = String::new();
            stanza
                .resolve()?
                .write_xml(&mut xml)
                .map_err(|_| CloseOutcome::InternalError)?;
            self.xml.push(xml);
        }
        self.held.push(output);
        self.written += 1;
        self.peak = self.peak.max(
            self.held
                .iter()
                .map(|held| match held {
                    Outgoing::Delivered { stanza, .. } => retained_charge(stanza),
                    _ => 0,
                })
                .sum(),
        );
        Ok(())
    }

    async fn flush(&mut self, _: OutputSequence) -> Result<(), CloseOutcome> {
        if let Some((storage, account)) = self.recreate_on_flush.take() {
            let mut transaction = storage
                .begin_write()
                .await
                .map_err(|_| CloseOutcome::InternalError)?;
            transaction
                .delete_account(&account)
                .await
                .map_err(|_| CloseOutcome::InternalError)?;
            transaction
                .clear_offline_messages(&account)
                .await
                .map_err(|_| CloseOutcome::InternalError)?;
            transaction
                .create_account(NewAccount {
                    key: account.clone(),
                    credentials: credentials(),
                })
                .await
                .map_err(|_| CloseOutcome::InternalError)?;
            for _ in 0..2 {
                transaction
                    .push_offline_message(&account, 0, MESSAGE)
                    .await
                    .map_err(|_| CloseOutcome::InternalError)?;
            }
            transaction
                .commit()
                .await
                .map_err(|_| CloseOutcome::InternalError)?;
        }
        self.held.clear();
        self.flushes += 1;
        Ok(())
    }
}

fn pending(sender: &RosterJid, record: &[u8]) -> PendingSubscription {
    PendingSubscription {
        sender: sender.clone(),
        stanza: record.into(),
    }
}

fn dense(prefix: &str) -> Vec<u8> {
    format!(
        "{prefix}<x xmlns='urn:test:x'>{}</x>",
        "<a/>".repeat(25_000)
    )
    .into_bytes()
}

#[test]
fn offline_replay_waits_for_written_records_instead_of_holding_them_all() -> TestResult {
    Runtime::new()?.block_on(async {
        let records: Vec<Vec<u8>> = (0..4)
            .map(|index| {
                let mut record = dense(&format!(
                    "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='stored{index}'>"
                ));
                record.extend_from_slice(b"</message>");
                record
            })
            .collect();
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.written, 4);
        assert_eq!(
            outbox.writer.ids,
            ["stored0", "stored1", "stored2", "stored3"]
        );
        assert!(outbox.writer.flushes >= 1);
        assert!(outbox.writer.peak <= REPLAY_BYTES + outbox.writer.largest);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn pending_subscription_replay_waits_for_written_records_instead_of_holding_them_all() -> TestResult
{
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut arena = Arena::try_new(Default::default())?;
        let sender = RosterJid::from(Jid::parse_in("alice@remote.example", &mut arena)?.resolve(&arena)?);
        let mut requests = Vec::new();
        for index in 0..4 {
            let mut record = dense(&format!(
                "<presence xmlns='jabber:client' from='alice@remote.example' to='bob@localhost' type='subscribe' id='pending{index}'>"
            ));
            record.extend_from_slice(b"</presence>");
            requests.push(pending(&sender, &record));
        }
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Requests(requests));
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.written, 4);
        assert_eq!(
            outbox.writer.ids,
            ["pending0", "pending1", "pending2", "pending3"]
        );
        assert!(outbox.writer.flushes >= 1);
        assert!(outbox.writer.peak <= REPLAY_BYTES + outbox.writer.largest);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

fn oversized(prefix: &str, suffix: &str) -> Vec<u8> {
    format!(
        "{prefix}<x xmlns='urn:test:x'>{}</x>{suffix}",
        "<a/>".repeat(50_000)
    )
    .into_bytes()
}

#[test]
fn offline_records_beyond_the_replay_budget_are_skipped_and_later_ones_replay() -> TestResult {
    Runtime::new()?.block_on(async {
        let record = |id: &str| {
            format!("<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='{id}'/>")
                .into_bytes()
        };
        let records = [
            record("first"),
            oversized(
                "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='huge'>",
                "</message>",
            ),
            record("last"),
        ];
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.written, 2);
        assert_eq!(outbox.writer.ids, ["first", "last"]);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn pending_records_beyond_the_replay_budget_replay_without_payload_and_later_ones_follow()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut arena = Arena::try_new(Default::default())?;
        let sender =
            RosterJid::from(Jid::parse_in("alice@remote.example", &mut arena)?.resolve(&arena)?);
        let head = |id: &str| {
            format!("<presence xmlns='jabber:client' from='alice@remote.example' to='bob@localhost' type='subscribe' id='{id}'>")
        };
        let requests = vec![
            pending(&sender, format!("{}</presence>", head("first")).as_bytes()),
            pending(&sender, &oversized(&head("huge"), "</presence>")),
            pending(&sender, format!("{}</presence>", head("last")).as_bytes()),
        ];
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Requests(requests));
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.ids, ["first", "", "last"]);
        let xml = &outbox.writer.xml[1];
        assert!(xml.contains(r#"type="subscribe""#), "{xml}");
        assert!(xml.contains(r#"from="alice@remote.example""#), "{xml}");
        assert!(xml.contains(r#"to="bob@localhost""#), "{xml}");
        assert!(!xml.contains("urn:test:x") && !xml.contains("<a/>"), "{xml}");
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn parser_limits_while_replaying_are_invalid_content_and_other_failures_are_not() {
    use lonewolf_util::arena::{AllocationError, ArenaError};
    use lonewolf_xmpp::jid::JidError;
    use lonewolf_xmpp::parser::ParseError;
    use lonewolf_xmpp::stanza::BuildError;
    for limit in [
        BuildError::TreeLimitExceeded,
        BuildError::Allocation(ArenaError::ArenaLimitExceeded),
        BuildError::Jid(JidError::AllocationFailed(ArenaError::ArenaLimitExceeded)),
    ] {
        assert!(matches!(
            StoredRecordError::from(ParseError::Build(limit)),
            StoredRecordError::InvalidContent
        ));
    }
    for failure in [
        BuildError::Allocation(ArenaError::Allocation(AllocationError::Exhausted)),
        BuildError::Jid(JidError::AllocationFailed(ArenaError::Allocation(
            AllocationError::Exhausted,
        ))),
    ] {
        assert!(matches!(
            StoredRecordError::from(ParseError::Build(failure)),
            StoredRecordError::ReplayFailure
        ));
    }
}

#[test]
fn only_invalid_stored_senders_are_skipped_and_storage_failures_are_not() {
    use lonewolf_util::arena::ArenaError;
    use lonewolf_xmpp::jid::{JidError, JidPart};

    use super::super::is_invalid_address;
    for part in [
        JidPart::Localpart,
        JidPart::Domainpart,
        JidPart::Resourcepart,
    ] {
        assert!(is_invalid_address(&JidError::EmptyPart(part)));
        assert!(is_invalid_address(&JidError::PartTooLong(part)));
        assert!(is_invalid_address(&JidError::InvalidPart(part)));
    }
    assert!(!is_invalid_address(&JidError::AllocationFailed(
        ArenaError::ArenaLimitExceeded
    )));
    assert!(!is_invalid_address(&JidError::AccessFailed(
        lonewolf_util::arena::HandleError::WrongArena
    )));
}

#[test]
fn offline_records_replay_up_to_the_stored_namespace_limit() -> TestResult {
    use lonewolf_xmpp::parser::{STORED_NAMESPACE_BINDINGS, STREAM_HEADER_NAMESPACE_BINDINGS};

    Runtime::new()?.block_on(async {
        let record = |id: &str, extra: usize| {
            let declarations: String = (0..STORED_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS - 1 + extra)
                .map(|index| format!(" xmlns:p{index}='urn:test:{index}'"))
                .collect();
            format!("<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='{id}'{declarations}/>")
                .into_bytes()
        };
        let records = [record("fits", 0), record("over", 2), record("also-fits", 0)];
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Offline {
            backlog: fixture.backlog().await?,
            handler: Arc::new(Offline::new(Default::default())),
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.written, 2);
        assert_eq!(outbox.writer.ids, ["fits", "also-fits"]);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn a_backlog_larger_than_one_read_replays_in_the_same_session() -> TestResult {
    Runtime::new()?.block_on(async {
        let records: Vec<Vec<u8>> = (0..3)
            .map(|index| {
                format!(
                    "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='big{index}'><body>{}</body></message>",
                    "x".repeat(1_500_000)
                )
                .into_bytes()
            })
            .collect();
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let handler: Arc<dyn MessageHandler<GlobalChunkAllocator, RedbStorage>> =
            Arc::new(Offline::new(Default::default()));
        let read = fixture.storage.begin_read().await?;
        let backlog = handler
            .backlog(fixture.registration.account(), &read)
            .await
            .map_err(|error| format!("{error:?}"))?
            .ok_or("missing backlog")?;
        drop(read);
        assert_eq!(backlog.messages.len(), 2);
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Offline { backlog, handler });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.ids, ["big0", "big1", "big2"]);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn a_pending_request_listed_without_its_payload_replays_as_a_request_from_its_sender() -> TestResult
{
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let mut arena = Arena::try_new(Default::default())?;
        let sender =
            RosterJid::from(Jid::parse_in("alice@remote.example", &mut arena)?.resolve(&arena)?);
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Requests(vec![pending(&sender, b"")]));
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.xml.len(), 1);
        let xml = &outbox.writer.xml[0];
        assert!(xml.contains(r#"type="subscribe""#), "{xml}");
        assert!(xml.contains(r#"from="alice@remote.example""#), "{xml}");
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

fn big_records(count: usize, size: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|index| {
            format!(
                "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='big{index}'><body>{}</body></message>",
                "x".repeat(size)
            )
            .into_bytes()
        })
        .collect()
}

async fn handler_backlog(
    fixture: &Fixture,
    handler: &Arc<dyn MessageHandler<GlobalChunkAllocator, RedbStorage>>,
) -> TestResult<Option<Backlog>> {
    let read = fixture.storage.begin_read().await?;
    Ok(handler
        .backlog(fixture.registration.account(), &read)
        .await
        .map_err(|error| format!("{error:?}"))?)
}

#[test]
fn an_interrupted_replay_does_not_resend_pages_that_were_flushed() -> TestResult {
    Runtime::new()?.block_on(async {
        let records = big_records(3, 1_500_000);
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let handler: Arc<dyn MessageHandler<GlobalChunkAllocator, RedbStorage>> =
            Arc::new(Offline::new(Default::default()));
        let backlog = handler_backlog(&fixture, &handler)
            .await?
            .ok_or("backlog")?;
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            HoldingWriter {
                fail_after: Some(2),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline {
            backlog,
            handler: handler.clone(),
        });
        assert!(outbox.flush().await.is_err());
        assert_eq!(outbox.writer.ids, ["big0", "big1"]);
        let pending = outbox.acknowledgement.take().ok_or("acknowledgement")?;
        let _ = pending.task.await;
        let next = handler_backlog(&fixture, &handler).await?.ok_or("rest")?;
        assert_eq!(next.messages.len(), 1);
        assert_eq!(next.messages[0].sequence.get(), 3);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn a_replay_stops_when_the_account_is_created_again_between_pages() -> TestResult {
    Runtime::new()?.block_on(async {
        let records = big_records(3, 2_500_000);
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let handler: Arc<dyn MessageHandler<GlobalChunkAllocator, RedbStorage>> =
            Arc::new(Offline::new(Default::default()));
        let backlog = handler_backlog(&fixture, &handler)
            .await?
            .ok_or("backlog")?;
        let mut outbox = fixture.outbox(
            GlobalChunkAllocator,
            HoldingWriter {
                recreate_on_flush: Some((
                    fixture.storage.clone(),
                    fixture.registration.account().clone(),
                )),
                ..Default::default()
            },
        );
        outbox.push(Output::Offline { backlog, handler });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        assert_eq!(outbox.writer.ids, ["big0"]);
        if let Some(pending) = outbox.acknowledgement.take() {
            let _ = pending.task.await;
        }
        let read = fixture.storage.begin_read().await?;
        let remaining = read
            .offline_messages(fixture.registration.account())
            .await?;
        let sequences: Vec<u64> = remaining
            .iter()
            .map(|message| message.sequence.get())
            .collect();
        assert_eq!(sequences, [4, 5]);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}

#[test]
fn acknowledgement_covers_only_what_was_loaded_when_a_handler_does_not_page() -> TestResult {
    Runtime::new()?.block_on(async {
        let records = big_records(3, 1_500_000);
        let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
        let fixture = Fixture::new(&slices).await?;
        let paging: Arc<dyn MessageHandler<GlobalChunkAllocator, RedbStorage>> =
            Arc::new(Offline::new(Default::default()));
        let backlog = handler_backlog(&fixture, &paging).await?.ok_or("backlog")?;
        assert_eq!((backlog.messages.len(), backlog.through.get()), (2, 3));
        let (done, acknowledged) = oneshot::channel();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.push(Output::Offline {
            backlog,
            handler: Arc::new(AckNotice(PlMutex::new(Some(done)))),
        });
        outbox.flush().await.map_err(|error| format!("{error:?}"))?;
        acknowledged.await?;
        drop(fixture.storage.begin_write().await?);
        assert_eq!(outbox.writer.ids, ["big0", "big1"]);
        assert_eq!(fixture.count().await?, 1);
        drop(outbox);
        fixture.finish().await?;
        Ok(())
    })
}
