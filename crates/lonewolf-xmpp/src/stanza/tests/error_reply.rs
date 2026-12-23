// SPDX-License-Identifier: Apache-2.0

use std::alloc::Layout;
use std::num::NonZeroUsize;
use std::sync::Arc;

use lonewolf_util::arena::{
    AllocationError, Arena, ArenaConfig, ArenaError, Chunk, ChunkAllocator,
    DEFAULT_MAX_RESERVED_BYTES, GlobalChunkAllocator,
};
use parking_lot::Mutex as PlMutex;

use super::{TestResult, stanza_xml};
use crate::jid::Jid;
use crate::stanza::{
    ApplicationCondition, BuildError, CLIENT_NAMESPACE, Element, IqType, MAX_ELEMENT_NODES,
    MessageType, Stanza, StanzaError, StanzaErrorClass, StanzaErrorCondition, StanzaErrorText,
    StanzaNamespace, StanzaType,
};

const ERROR: StanzaError = StanzaError {
    condition: StanzaErrorCondition::ServiceUnavailable,
    class: StanzaErrorClass::Wait,
    application: Some(ApplicationCondition {
        name: "closed",
        namespace: "urn:test:errors",
        attribute: None,
    }),
    text: StanzaErrorText::Static("Come back later."),
};
const ERROR_XML: &str = r#"<error type="wait"><service-unavailable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">Come back later.</text><closed xmlns="urn:test:errors"/></error>"#;

#[derive(Default)]
struct Log {
    live: usize,
    /// The bytes in use when each chunk was requested.
    requests: Vec<usize>,
    /// The request that fails, counted from one.
    fails_at: Option<usize>,
    /// Whether each returned chunk was all zeros.
    returned_clean: Vec<bool>,
}

#[derive(Default)]
struct Recorder(PlMutex<Log>);

impl Recorder {
    fn failing_at(request: usize) -> Arc<Self> {
        Arc::new(Self(PlMutex::new(Log {
            fails_at: Some(request),
            ..Log::default()
        })))
    }

    fn requests(&self) -> Vec<usize> {
        self.0.lock().requests.clone()
    }

    fn take_returned(&self) -> Vec<bool> {
        std::mem::take(&mut self.0.lock().returned_clean)
    }
}

// Zeroing each block before handing it out keeps every byte initialized for the check on its return.
unsafe impl ChunkAllocator for Recorder {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        let mut log = self.0.lock();
        let live = log.live;
        log.requests.push(live);
        if log.fails_at == Some(log.requests.len()) {
            return Err(AllocationError::Exhausted);
        }
        let chunk = GlobalChunkAllocator.allocate(layout)?;
        unsafe { chunk.as_ptr().write_bytes(0, chunk.capacity()) };
        log.live += chunk.capacity();
        Ok(chunk)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        let bytes = unsafe { std::slice::from_raw_parts(chunk.as_ptr(), chunk.capacity()) };
        let clean = bytes.iter().all(|byte| *byte == 0);
        let mut log = self.0.lock();
        log.live -= chunk.capacity();
        log.returned_clean.push(clean);
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

fn message(
    arena: &mut Arena<impl ChunkAllocator>,
    bodies: &[&str],
) -> Result<Stanza, Box<dyn std::error::Error>> {
    let from = Jid::parse_in("bob@example.net/phone", arena)?;
    let to = Jid::parse_in("alice@example.com/desk", arena)?;
    let bodies = bodies
        .iter()
        .map(|text| {
            Element::builder_in("body", CLIENT_NAMESPACE, arena)?
                .text(text)?
                .build()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut builder = Stanza::builder_in(
        StanzaType::Message(MessageType::Chat),
        StanzaNamespace::Client,
        arena,
    )
    .from(Some(from))?
    .to(Some(to))?
    .id(Some("m1"))?
    .lang(Some("es"))?;
    for body in bodies {
        builder = builder.child(body)?;
    }
    Ok(builder.build()?)
}

/// A message that takes more memory than the limit of a reply, in two parts that fit it.
fn oversized() -> Result<(Stanza, Arena), Box<dyn std::error::Error>> {
    let mut arena = Arena::try_new(ArenaConfig {
        max_reserved_bytes: NonZeroUsize::new(2 * DEFAULT_MAX_RESERVED_BYTES).ok_or("limit")?,
        ..ArenaConfig::default()
    })?;
    let part = "x".repeat(DEFAULT_MAX_RESERVED_BYTES / 8 * 5);
    let stanza = message(&mut arena, &[&part, &part])?;
    Ok((stanza, arena))
}

fn fill(arena: &mut Arena<impl ChunkAllocator>) {
    while arena.try_alloc(1_u8).is_ok() {}
}

fn reply_xml(to: &str, payload: &str) -> String {
    format!(
        r#"<message xmlns="jabber:client" from="alice@example.com/desk" {to}id="m1" type="error" xml:lang="es">{payload}{ERROR_XML}</message>"#
    )
}

#[test]
fn an_error_reply_repeats_the_payload_that_fits() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let source = message(&mut arena, &["hi"])?;
    let view = source.resolve(&arena)?;
    let allocator = Arc::new(Recorder::default());
    let (reply, output) = view.error_reply(&allocator, view.from()?, ERROR)?;
    assert_eq!(
        stanza_xml(reply, &output)?,
        reply_xml(r#"to="bob@example.net/phone" "#, "<body>hi</body>")
    );
    assert_eq!(allocator.requests(), [0]);
    Ok(())
}

#[test]
fn an_error_reply_leaves_out_only_the_payload_that_exceeds_the_memory_limit() -> TestResult {
    let (source, arena) = oversized()?;
    let view = source.resolve(&arena)?;
    for (to, expected) in [(view.from()?, r#"to="bob@example.net/phone" "#), (None, "")] {
        let (reply, output) = view.error_reply(&GlobalChunkAllocator, to, ERROR)?;
        assert_eq!(stanza_xml(reply, &output)?, reply_xml(expected, ""));
    }
    Ok(())
}

#[test]
fn the_copy_that_does_not_fit_is_released_before_the_reply_without_the_payload() -> TestResult {
    let (source, arena) = oversized()?;
    let allocator = Arc::new(Recorder::default());
    let (_, output) = source
        .resolve(&arena)?
        .error_reply(&allocator, None, ERROR)?;
    let requests = allocator.requests();
    assert!(requests.iter().any(|live| *live > 0), "{requests:?}");
    assert_eq!(requests.last(), Some(&0), "{requests:?}");
    assert!(output.stats().reserved_bytes < 64 * 1024);
    Ok(())
}

#[test]
fn both_copies_are_wiped_if_the_source_is() -> TestResult {
    for wipes in [true, false] {
        let (source, arena) = oversized()?;
        if wipes {
            arena.wipe_on_release();
        }
        let allocator = Arc::new(Recorder::default());
        let (_, output) = source
            .resolve(&arena)?
            .error_reply(&allocator, None, ERROR)?;
        let failed_copy = allocator.take_returned();
        drop(output);
        let reply = allocator.take_returned();
        for returned in [failed_copy, reply] {
            assert!(!returned.is_empty());
            assert_eq!(returned.iter().all(|clean| *clean), wipes, "{returned:?}");
        }
    }
    Ok(())
}

#[test]
fn a_reply_without_the_payload_is_wiped_if_the_source_is() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let source = message(&mut arena, &["hi"])?;
    arena.wipe_on_release();
    let (reply, output) =
        source
            .resolve(&arena)?
            .error_reply_without_payload(&GlobalChunkAllocator, None, ERROR)?;
    assert_eq!(stanza_xml(reply, &output)?, reply_xml("", ""));
    assert!(output.wipes_on_release());
    Ok(())
}

#[test]
fn a_shortage_of_shared_memory_fails_the_reply() -> TestResult {
    let (source, arena) = oversized()?;
    for request in [1, 2] {
        let allocator = Recorder::failing_at(request);
        assert_eq!(
            source
                .resolve(&arena)?
                .error_reply(&allocator, None, ERROR)
                .err(),
            Some(BuildError::Allocation(ArenaError::Allocation(
                AllocationError::Exhausted
            )))
        );
        assert_eq!(allocator.requests().len(), request);
    }
    Ok(())
}

#[test]
fn a_reply_in_the_arena_of_its_source_stays_there_if_it_fits() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let source = message(&mut arena, &["hi"])?;
    let to = Jid::parse_in("carol@example.org", &mut arena)?;
    let allocator = Arc::new(Recorder::default());
    for (to, expected) in [(Some(to), r#"to="carol@example.org" "#), (None, "")] {
        let mut own = Arena::try_new_in(ArenaConfig::default(), allocator.clone())?;
        let source = source.resolve(&arena)?.clone_in(&mut own)?;
        let to = match to {
            Some(to) => Some(to.resolve(&arena)?.clone_in(&mut own)?),
            None => None,
        };
        let requests = allocator.requests().len();
        let (reply, output) = source.into_error_reply(own, &allocator, to, ERROR)?;
        assert_eq!(
            stanza_xml(reply, &output)?,
            reply_xml(expected, "<body>hi</body>")
        );
        assert_eq!(allocator.requests().len(), requests);
    }
    Ok(())
}

#[test]
fn a_reply_that_exceeds_the_arena_of_its_source_gets_its_own_without_the_payload() -> TestResult {
    for wipes in [true, false] {
        for addressed in [true, false] {
            let mut arena = Arena::try_new(ArenaConfig {
                max_reserved_bytes: NonZeroUsize::new(16 * 1024).ok_or("limit")?,
                ..ArenaConfig::default()
            })?;
            let source = message(&mut arena, &["hi"])?;
            let to = addressed
                .then(|| Jid::parse_in("carol@example.org", &mut arena))
                .transpose()?;
            if wipes {
                arena.wipe_on_release();
            }
            fill(&mut arena);
            let (reply, output) =
                source.into_error_reply(arena, &GlobalChunkAllocator, to, ERROR)?;
            let expected = if addressed {
                r#"to="carol@example.org" "#
            } else {
                ""
            };
            assert_eq!(stanza_xml(reply, &output)?, reply_xml(expected, ""));
            assert_eq!(output.wipes_on_release(), wipes);
        }
    }
    Ok(())
}

#[test]
fn a_reply_that_exceeds_the_tree_limit_leaves_out_the_payload() -> TestResult {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let mut tree = Element::builder_in("node", "urn:tree", &mut arena)?.build()?;
    for _ in 1..MAX_ELEMENT_NODES.ilog2() {
        tree = Element::builder_in("node", "urn:tree", &mut arena)?
            .child(tree)?
            .child(tree)?
            .build()?;
    }
    let source = Stanza::builder_in(
        StanzaType::Iq(IqType::Get),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("q1"))?
    .child(tree)?
    .build()?;
    let (reply, output) = source.into_error_reply(arena, &GlobalChunkAllocator, None, ERROR)?;
    assert_eq!(
        stanza_xml(reply, &output)?,
        format!(r#"<iq xmlns="jabber:client" id="q1" type="error">{ERROR_XML}</iq>"#)
    );
    Ok(())
}

#[test]
fn a_shortage_of_shared_memory_fails_the_reply_in_the_arena_of_its_source() -> TestResult {
    let allocator = Recorder::failing_at(2);
    let mut arena = Arena::try_new_in(ArenaConfig::default(), allocator.clone())?;
    let source = message(&mut arena, &["hi"])?;
    while arena.stats().reserved_bytes - arena.stats().used_bytes > 512 {
        arena.try_alloc([0_u8; 64])?;
    }
    assert_eq!(
        source
            .into_error_reply(arena, &allocator, None, ERROR)
            .err(),
        Some(BuildError::Allocation(ArenaError::Allocation(
            AllocationError::Exhausted
        )))
    );
    assert_eq!(allocator.requests().len(), 2);
    Ok(())
}
