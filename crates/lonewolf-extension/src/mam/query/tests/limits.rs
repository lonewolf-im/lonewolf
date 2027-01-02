// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::num::{NonZeroU64, NonZeroUsize};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};

use futures_executor::block_on;
use lonewolf_storage::archive::{ArchiveGuard, ArchiveOrder, NewArchiveEntry};
use lonewolf_util::arena::{
    AllocationError, Arena, ArenaConfig, Chunk, ChunkAllocator, GlobalChunkAllocator,
};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{MessageType, StanzaErrorCondition};

use super::{
    Archive, BALCONY, EVERYTHING, JULIET, ORCHARD, Page, ROMEO, START, TestResult, field, filter,
    paging, texts,
};
use crate::archive::{ArchiveDirection, ArchiveId};
use crate::detached::{self, Unreadable};
use crate::mam::entry::{AccountMeta, AccountRenderer, MAX_PAYLOAD_BYTES};
use crate::mam::query::page::{self, MAX_RESULT_BYTES, readable};
use crate::mam::tests::key;

pub(super) const PAYLOAD_LIMIT: usize = 262_144;
/// Where the message begins inside a result.
const FORWARDED: &str = "Z\"/>";

fn document(children: &str) -> String {
    format!(
        "<retained xmlns=\"urn:lonewolf:muc:retained\" xml:lang=\"\" xml:space=\"default\">{children}</retained>"
    )
}

fn body(text: &str) -> String {
    document(&format!("<body xmlns=\"jabber:client\">{text}</body>"))
}

fn sized(bytes: usize) -> String {
    body(&"x".repeat(bytes - body("").len()))
}

/// A short document that takes much memory once it is parsed.
fn dense(elements: usize) -> String {
    document(&format!(
        "<a xmlns=\"urn:example\">{}</a>",
        "<b/>".repeat(elements)
    ))
}

fn parsed_bytes(document: &str) -> TestResult<usize> {
    let parsed = block_on(detached::parse(document, MAX_PAYLOAD_BYTES));
    let parsed = parsed.map_err(|error| format!("{error:?}"))?;
    Ok(parsed.arena().stats().reserved_bytes)
}

pub(super) fn meta(from: &str) -> Vec<u8> {
    let meta = AccountMeta {
        direction: ArchiveDirection::Received,
        kind: MessageType::Chat,
        from,
        to: JULIET,
        id: None,
        lang: None,
    };
    meta.encode()
}

fn message(from: &str, content: &str) -> String {
    format!(
        "<message xmlns=\"jabber:client\" from=\"{from}\" to=\"{JULIET}\" type=\"chat\"{content}"
    )
}

impl Archive {
    pub(super) fn store_raw<P: AsRef<[u8]>>(
        &self,
        entries: impl IntoIterator<Item = (Vec<u8>, P)>,
    ) -> TestResult<Vec<String>> {
        let owner = key(JULIET)?;
        let entries = entries
            .into_iter()
            .zip(0..)
            .map(|((meta, payload), index)| NewArchiveEntry {
                archive: JULIET.into(),
                guard: ArchiveGuard::Account(owner.clone()),
                received_at: (START + index) * 1_000,
                peer: ROMEO.into(),
                meta: meta.into(),
                payload: payload.as_ref().into(),
                max_bytes: NonZeroU64::MAX,
            })
            .collect();
        Ok(texts(&self.append(entries)?))
    }
}

fn forwarded(page: &Page, index: usize) -> TestResult<&str> {
    let result = page.results.get(index).ok_or("no result")?;
    let (_, message) = result.split_once(FORWARDED).ok_or("no delay")?;
    message
        .strip_suffix("</forwarded></result></message>")
        .ok_or_else(|| "text after the message".into())
}

#[test]
fn a_page_holds_as_many_payload_bytes_as_the_limit() -> TestResult {
    let half = PAYLOAD_LIMIT / 2;
    for (sizes, sent) in [([half, half, 200], 2), ([half, half + 1, 200], 1)] {
        for backward in [false, true] {
            let archive = Archive::new()?;
            let mut sizes = sizes;
            if backward {
                sizes.reverse();
            }
            let entries = sizes.map(|size| (meta(ORCHARD), sized(size)));
            let ids = archive.store_raw(entries)?;
            let (content, expected) = if backward {
                (paging("<before/>"), &ids[3 - sent..])
            } else {
                (String::new(), &ids[..sent])
            };
            let page = archive.page(&content)?;
            assert_eq!(page.ids, expected, "{sizes:?}");
            assert!(!page.complete);
        }
    }
    Ok(())
}

#[test]
fn an_entry_over_the_payload_limit_is_returned_alone() -> TestResult {
    let archive = Archive::new()?;
    let sizes = [200, PAYLOAD_LIMIT + 1, 200];
    let ids = archive.store_raw(sizes.map(|size| (meta(ORCHARD), sized(size))))?;
    let mut after = String::new();
    for (index, id) in ids.iter().enumerate() {
        let page = archive.page(&paging(&after))?;
        assert_eq!(page.ids, [id.as_str()]);
        assert!(page.results[0].len() > sizes[index]);
        assert_eq!(page.complete, index == 2);
        after = format!("<after>{id}</after>");
    }
    Ok(())
}

#[test]
fn the_payload_limit_counts_over_several_reads() -> TestResult {
    let archive = Archive::new()?;
    let third = PAYLOAD_LIMIT / 3;
    let entries = [third, third, third, 200].map(|size| (meta(ORCHARD), sized(size)));
    let ids = archive.store_raw(entries)?;
    let named = ids.iter().map(|id| &**id).collect::<Vec<_>>();
    for fields in [field("ids", &named), field("with", &[ORCHARD])] {
        for (position, sent) in [("", 0..3), ("<before/>", 1..4)] {
            let page = archive.page(&format!("{}{}", filter(&fields), paging(position)))?;
            assert_eq!(page.ids, ids[sent], "{fields} {position}");
            assert!(!page.complete, "{fields} {position}");
        }
    }
    Ok(())
}

#[test]
fn only_returned_entries_count_towards_the_payload_limit() -> TestResult {
    let archive = Archive::new()?;
    let street = "romeo@montague.example/street";
    let entries = [street, ORCHARD, ORCHARD, street, ORCHARD, street]
        .map(|from| (meta(from), sized(PAYLOAD_LIMIT / 3)));
    let ids = archive.store_raw(entries)?;
    let page = archive.page(&filter(&field("with", &[street])))?;
    assert_eq!(page.ids, [&*ids[0], &*ids[3], &*ids[5]]);
    assert!(page.complete);
    Ok(())
}

#[test]
fn a_message_that_is_too_deep_to_forward_loses_its_content() -> TestResult {
    let archive = Archive::new()?;
    let nested = |depth: usize| {
        format!(
            "<message from='{ORCHARD}' to='{JULIET}' type='chat'><body>Hi</body><a xmlns='urn:example'>{}{}</message>",
            "<a>".repeat(depth - 1),
            "</a>".repeat(depth)
        )
    };
    let messages = [124, 125, 127, 1].map(nested);
    let messages = messages.into_iter().zip(0..);
    let messages = messages.map(|(message, index)| ((START + index) * 1_000, message));
    let ids = texts(&archive.store(messages)?);
    let page = archive.page("")?;
    assert_eq!(page.ids, ids);
    assert!(page.complete);
    for (index, kept) in [true, false, false, true].into_iter().enumerate() {
        let sent = forwarded(&page, index)?;
        if kept {
            assert!(sent.contains(">Hi</body><a xmlns=\"urn:example\""));
        } else {
            assert_eq!(sent, message(ORCHARD, "/>"));
        }
    }
    Ok(())
}

#[test]
fn an_entry_that_cannot_be_read_has_a_result_without_content() -> TestResult {
    let archive = Archive::new()?;
    let readable = body("Hi");
    let without_context = readable.replace(" xml:space=\"default\"", "");
    let payloads: [&[u8]; 6] = [
        b"\xff\xfe",
        b"",
        b"<retained",
        readable.as_bytes(),
        without_context.as_bytes(),
        readable.as_bytes(),
    ];
    let mut entries = payloads.map(|payload| (meta(ORCHARD), payload));
    entries[5].0.clear();
    let ids = archive.store_raw(entries)?;
    let empty = message(ORCHARD, "/>");
    let whole = message(
        ORCHARD,
        "><body xmlns=\"jabber:client\">Hi</body></message>",
    );
    let expected = [
        &*empty,
        &*empty,
        &*empty,
        &*whole,
        &*empty,
        "<message xmlns=\"jabber:client\"/>",
    ];
    for content in [
        String::new(),
        paging("<before/>"),
        filter(&field("with", &[ROMEO])),
        filter(&field(
            "ids",
            &ids.iter().map(|id| &**id).collect::<Vec<_>>(),
        )),
    ] {
        let page = archive.page(&content)?;
        assert_eq!(page.ids, ids, "{content}");
        assert!(page.complete, "{content}");
        for (index, expected) in expected.into_iter().enumerate() {
            assert_eq!(forwarded(&page, index)?, expected, "{content}");
        }
    }
    let one_resource = archive.page(&filter(&field("with", &[ORCHARD])))?;
    assert_eq!(one_resource.ids, ids[..5]);
    let mut after = String::new();
    for id in &ids {
        let page = archive.page(&paging(&format!("<max>1</max>{after}")))?;
        assert_eq!(page.ids, [id.as_str()]);
        after = format!("<after>{id}</after>");
    }
    Ok(())
}

#[test]
fn an_entry_that_takes_too_much_memory_loses_its_content() -> TestResult {
    let archive = Archive::new()?;
    let large = dense(30_000);
    let parsed = parsed_bytes(&large)?;
    assert!(parsed > MAX_RESULT_BYTES, "{parsed}");
    let ids = archive.store_raw([large, body("Hi")].map(|payload| (meta(ORCHARD), payload)))?;
    let page = archive.page("")?;
    assert_eq!(page.ids, ids);
    assert!(page.complete);
    assert_eq!(forwarded(&page, 0)?, message(ORCHARD, "/>"));
    assert!(forwarded(&page, 1)?.contains("Hi"));
    assert!(page.arena_bytes < 100_000, "{}", page.arena_bytes);
    Ok(())
}

#[test]
fn a_message_with_many_children_keeps_its_content() -> TestResult {
    let archive = Archive::new()?;
    // The list of children grows by doubling, so the result takes more memory than the stored message.
    let large = document(&"<b xmlns=\"urn:example\"/>".repeat(19_000));
    let parsed = parsed_bytes(&large)?;
    assert!(parsed < MAX_RESULT_BYTES, "{parsed}");
    let ids = archive.store_raw([(meta(ORCHARD), large)])?;
    let query_id = format!(" queryid='{}'", "q".repeat(1_024));
    let page = archive
        .answer(EVERYTHING, &query_id, "")?
        .map_err(|error| format!("{error:?}"))?;
    assert_eq!(page.ids, ids);
    let sent = forwarded(&page, 0)?;
    assert_eq!(sent.matches("<b xmlns=\"urn:example\"/>").count(), 19_000);
    assert!(page.arena_bytes > MAX_RESULT_BYTES, "{}", page.arena_bytes);
    Ok(())
}

#[test]
fn a_page_ends_before_its_results_take_too_much_memory() -> TestResult {
    let archive = Archive::new()?;
    let large = dense(11_000);
    let parsed = parsed_bytes(&large)?;
    assert!(2 * parsed < MAX_RESULT_BYTES && 3 * parsed > MAX_RESULT_BYTES);
    let ids = archive.store_raw((0..3).map(|_| (meta(ORCHARD), &large)))?;
    let whole = format!("{}</a></message>", "<b/>".repeat(11_000));
    let second = format!("<after>{}</after>", ids[1]);
    for (set, expected, complete) in [
        ("", &ids[..2], false),
        (&*second, &ids[2..], true),
        ("<before/>", &ids[1..], false),
    ] {
        let page = archive.page(&paging(set))?;
        assert_eq!(page.ids, expected);
        assert_eq!(page.complete, complete);
        for index in 0..expected.len() {
            assert!(forwarded(&page, index)?.ends_with(&whole));
        }
        assert!(page.arena_bytes <= MAX_RESULT_BYTES, "{}", page.arena_bytes);
    }
    Ok(())
}

#[test]
fn other_tasks_run_between_the_steps_of_a_page() -> TestResult {
    for (document, entries, waits) in [
        (sized(200), 20, false),
        (sized(200), 100, true),
        (sized(4_200), 1, true),
        (sized(4_000), 1, false),
    ] {
        let mut arena = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let mut names = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
        let archive = Jid::parse_in(JULIET, &mut names)?;
        let requester = Jid::parse_in(BALCONY, &mut names)?;
        let (archive, requester) = (archive.resolve(&names)?, requester.resolve(&names)?);
        let mut page = page::Page::new(archive, requester, None, 100, &mut arena)
            .map_err(|error| format!("{error:?}"))?;
        let meta = meta(ORCHARD);
        let mut add = pin!(async {
            for index in 0..entries {
                let id = ArchiveId::new(index, 0);
                let added = page.add(id, &meta, document.as_bytes(), &AccountRenderer);
                assert_eq!(added.await, Ok(true));
            }
        });
        let mut context = Context::from_waker(Waker::noop());
        assert_eq!(
            add.as_mut().poll(&mut context).is_pending(),
            waits,
            "{entries} entries of {} bytes",
            document.len()
        );
    }
    Ok(())
}

#[test]
fn only_a_damaged_document_counts_as_unreadable() {
    assert_eq!(readable(Ok(())), Ok(Some(())));
    assert_eq!(readable::<()>(Err(Unreadable::Corrupt)), Ok(None));
    assert_eq!(
        readable::<()>(Err(Unreadable::Overloaded)),
        Err(StanzaErrorCondition::InternalServerError.into())
    );
}

struct Limited(AtomicUsize);

// Each block keeps the global allocator's layout and ownership contract.
unsafe impl ChunkAllocator for Limited {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        self.0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .map_err(|_| AllocationError::Exhausted)?;
        GlobalChunkAllocator.allocate(layout)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn an_entry_keeps_its_content_or_fails_when_memory_runs_out() -> TestResult {
    let document = sized(20_000);
    let meta = meta(ORCHARD);
    let mut names = Arena::<GlobalChunkAllocator>::try_new(ArenaConfig::default())?;
    let archive = Jid::parse_in(JULIET, &mut names)?;
    let requester = Jid::parse_in(BALCONY, &mut names)?;
    let (archive, requester) = (archive.resolve(&names)?, requester.resolve(&names)?);
    // The first chunk has room for a result without content.
    let config = ArenaConfig {
        chunk_size: NonZeroUsize::new(16_384).ok_or("zero")?,
        ..ArenaConfig::default()
    };
    let mut failures = 0;
    for chunks in 1.. {
        let allocator = Arc::new(Limited(AtomicUsize::new(chunks)));
        let mut arena = Arena::try_new_in(config, allocator)?;
        let answer = block_on(async {
            let mut page = page::Page::new(archive, requester, None, 1, &mut arena)?;
            let id = ArchiveId::new(0, 0);
            page.add(id, &meta, document.as_bytes(), &AccountRenderer)
                .await?;
            page.finish(page::End::Complete, ArchiveOrder::OldestFirst, false)
        });
        match answer {
            Ok(answer) => {
                assert!(Page::read(&answer, &arena)?.results[0].len() > document.len());
                break;
            }
            Err(error) => {
                assert_eq!(error.condition(), StanzaErrorCondition::InternalServerError);
                failures += 1;
            }
        }
    }
    assert!(failures > 0);
    Ok(())
}
