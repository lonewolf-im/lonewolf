// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::presence::PresenceHandler;
use lonewolf_storage::roster::{PendingPage, RosterJid};
use lonewolf_xmpp::jid::Jid;

use super::super::replay::{REPLAY_BYTES, ReplayCounts};
use super::*;
use crate::retention_fixtures::declarations;
use crate::xml_stream::retained_charge;

pub(super) const DENSE: usize = 25_000;
const OVER_ARENA_LIMIT: usize = 50_000;

#[derive(Default)]
struct HoldingWriter {
    held: Vec<Outgoing<GlobalChunkAllocator>>,
    peak: usize,
    largest: usize,
    flushes: usize,
    ids: Vec<String>,
}

impl OutboxWriter<GlobalChunkAllocator> for HoldingWriter {
    async fn write(&mut self, output: Outgoing<GlobalChunkAllocator>) -> Result<(), CloseOutcome> {
        let (charge, id) = match &output {
            Outgoing::Routed(stanza) | Outgoing::Delivered { stanza, .. } => (
                retained_charge(stanza),
                stanza.resolve()?.id()?.map(str::to_owned),
            ),
            Outgoing::Owned { stanza, arena } => {
                (0, stanza.resolve(arena)?.id()?.map(str::to_owned))
            }
        };
        self.largest = self.largest.max(charge);
        self.ids.push(id.unwrap_or_default());
        self.held.push(output);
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

pub(super) struct NoPending;

impl PresenceHandler<GlobalChunkAllocator, RedbStorage> for NoPending {}

fn payload(elements: usize) -> String {
    format!("<x xmlns='urn:test:x'>{}</x>", "<a/>".repeat(elements))
}

fn offline(id: &str, elements: usize) -> Vec<u8> {
    format!(
        "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='{id}'>{}</message>",
        payload(elements)
    )
    .into_bytes()
}

pub(super) fn subscription(id: &str, elements: usize) -> Vec<u8> {
    format!(
        "<presence xmlns='jabber:client' from='alice@remote.example' to='bob@localhost' type='subscribe' id='{id}'>{}</presence>",
        payload(elements)
    )
    .into_bytes()
}

pub(super) fn pending_page(records: impl IntoIterator<Item = Vec<u8>>) -> TestResult<PendingPage> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let sender =
        RosterJid::from(Jid::parse_in("alice@remote.example", &mut arena)?.resolve(&arena)?);
    let mut page = PendingPage::new();
    page.start_read();
    for record in records {
        page.push(sender.clone(), &record);
    }
    page.finish_read(true);
    Ok(page)
}

async fn replay_offline(records: &[Vec<u8>]) -> TestResult<(ReplayCounts, HoldingWriter)> {
    let slices: Vec<&[u8]> = records.iter().map(Vec::as_slice).collect();
    let fixture = Fixture::new(&slices).await?;
    let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
    let counts = outbox
        .write_offline(
            fixture.backlog().await?,
            Arc::new(Offline::new(Default::default())),
            None,
        )
        .await
        .map_err(|error| format!("{error:?}"))?;
    let mut writer = std::mem::take(&mut outbox.writer);
    writer.held.clear();
    drop(outbox);
    fixture.finish().await?;
    Ok((counts, writer))
}

#[test]
fn offline_replay_waits_for_written_records_instead_of_holding_them_all() -> TestResult {
    Runtime::new()?.block_on(async {
        let records: Vec<Vec<u8>> = (0..4)
            .map(|index| offline(&format!("stored{index}"), DENSE))
            .collect();
        let (counts, writer) = replay_offline(&records).await?;
        assert_eq!(counts.written, 4);
        assert_eq!(writer.ids, ["stored0", "stored1", "stored2", "stored3"]);
        assert!(writer.flushes >= 1);
        assert!(writer.peak <= REPLAY_BYTES + writer.largest);
        Ok(())
    })
}

#[test]
fn pending_subscription_replay_waits_for_written_records_instead_of_holding_them_all() -> TestResult
{
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let page =
            pending_page((0..4).map(|index| subscription(&format!("pending{index}"), DENSE)))?;
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        let written = outbox
            .write_pending_requests(
                page,
                "desk".into(),
                Arc::new(NoPending),
                fixture.router.handle(),
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(written, 4);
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

#[test]
fn offline_records_beyond_the_replay_arena_limit_are_skipped_and_later_ones_replay() -> TestResult {
    Runtime::new()?.block_on(async {
        let records = [
            offline("first", 0),
            offline("huge", OVER_ARENA_LIMIT),
            offline("last", 0),
        ];
        let (counts, writer) = replay_offline(&records).await?;
        assert_eq!((counts.written, counts.skipped), (2, 1));
        assert_eq!(writer.ids, ["first", "last"]);
        Ok(())
    })
}

#[test]
fn pending_records_beyond_the_replay_arena_limit_replay_without_payload_and_later_ones_follow()
-> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(&[]).await?;
        let page = pending_page([
            subscription("first", 0),
            subscription("huge", OVER_ARENA_LIMIT),
            subscription("last", 0),
        ])?;
        let metrics = crate::c2s::metrics::C2sMetrics::detached();
        let mut outbox = fixture.outbox(GlobalChunkAllocator, HoldingWriter::default());
        outbox.metrics = metrics.worker(0, 0);
        let written = outbox
            .write_pending_requests(
                page,
                "desk".into(),
                Arc::new(NoPending),
                fixture.router.handle(),
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(written, 3);
        assert_eq!(outbox.writer.ids, ["first", "", "last"]);
        let body = metrics.render()?;
        for outcome in [("delivered", 3), ("invalid", 0)] {
            let sample = format!(
                r#"lonewolf_c2s_replay_records_total{{listener="0",kind="subscription_request",outcome="{}"}} {}"#,
                outcome.0, outcome.1
            );
            assert!(body.lines().any(|line| line == sample), "{body}");
        }
        let Outgoing::Delivered { stanza, .. } = &outbox.writer.held[1] else {
            return Err("missing replayed request".into());
        };
        let mut xml = String::new();
        stanza.resolve()?.write_xml(&mut xml)?;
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
            let count = STORED_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS - 1 + extra;
            format!(
                "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='{id}'{}/>",
                declarations(count)
            )
            .into_bytes()
        };
        let records = [record("fits", 0), record("over", 2), record("also-fits", 0)];
        let (counts, writer) = replay_offline(&records).await?;
        assert_eq!((counts.written, counts.skipped), (2, 1));
        assert_eq!(writer.ids, ["fits", "also-fits"]);
        Ok(())
    })
}
