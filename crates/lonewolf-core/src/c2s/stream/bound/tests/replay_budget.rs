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
}

impl OutboxWriter<GlobalChunkAllocator> for HoldingWriter {
    async fn write(&mut self, output: Outgoing<GlobalChunkAllocator>) -> Result<(), CloseOutcome> {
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
