// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use compio::runtime::Runtime;
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::parser::{ParserConfig, XmppParser};

use super::super::*;
use crate::retention_fixtures::{self, REMOTE_CHAT, charged_len, serialized_len};
use crate::test_allocator::ReservedBytes;

type TestResult = Result<(), Box<dyn std::error::Error>>;
const HEADER: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:client' version='1.0'>";

fn parser(input: &[u8]) -> XmppParser<std::io::Cursor<Vec<u8>>, GlobalChunkAllocator> {
    XmppParser::new(
        std::io::Cursor::new(input.to_vec()),
        ParserConfig {
            max_stanza_bytes: std::num::NonZeroUsize::new(10_000)
                .unwrap_or(std::num::NonZeroUsize::MIN),
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    )
}

#[test]
fn peer_error_classifier_ignores_text_and_requires_exact_root_namespace() -> TestResult {
    Runtime::new()?.block_on(async {
        for (xml, expected) in [
            ("<stream:error><policy-violation xmlns='urn:ietf:params:xml:ns:xmpp-streams'/><text xmlns='urn:ietf:params:xml:ns:xmpp-streams'>private</text></stream:error>", Some(StreamErrorCondition::PolicyViolation)),
            ("<stream:error><unsupported-feature xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error>", Some(StreamErrorCondition::UnsupportedFeature)),
            ("<stream:error><unknown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error>", Some(StreamErrorCondition::UndefinedCondition)),
            ("<stream:error/>", Some(StreamErrorCondition::UndefinedCondition)),
            ("<stream:error><bad-format xmlns='urn:ietf:params:xml:ns:xmpp-streams'/><policy-violation xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error>", Some(StreamErrorCondition::UndefinedCondition)),
            ("<error xmlns='urn:other'><bad-format xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></error>", None),
        ] {
            let mut input = parser(format!("{HEADER}{xml}").as_bytes());
            input.next_event().await.map_err(|outcome| format!("{outcome:?}"))?;
            let event = input.next_event().await.map_err(|outcome| format!("{outcome:?}"))?.ok_or("missing event")?;
            assert_eq!(peer_stream_error(&event).map_err(|outcome| format!("{outcome:?}"))?, expected);
        }
        Ok(())
    })
}

#[test]
fn serialized_len_stops_counting_past_the_limit() -> TestResult {
    Runtime::new()?.block_on(async {
        let body = "x".repeat(500);
        let xml = format!("{HEADER}<message type='chat' id='m'><body>{body}</body></message>");
        let mut input = parser(xml.as_bytes());
        input
            .next_event()
            .await
            .map_err(|outcome| format!("{outcome:?}"))?;
        let Some(lonewolf_xmpp::parser::StreamEvent::Stanza(parsed)) = input
            .next_event()
            .await
            .map_err(|outcome| format!("{outcome:?}"))?
        else {
            return Err("missing stanza".into());
        };
        let stanza = RoutedStanza::from_parsed(parsed);
        let full = serialized_len(&stanza, StanzaNamespace::Client, usize::MAX).ok_or("length")?;
        assert!(full > 500);
        assert_eq!(
            serialized_len(&stanza, StanzaNamespace::Client, full),
            Some(full)
        );
        assert_eq!(
            serialized_len(&stanza, StanzaNamespace::Client, full - 1),
            Some(full)
        );
        assert_eq!(
            serialized_len(&stanza, StanzaNamespace::Client, 10),
            Some(11)
        );
        assert_eq!(serialized_len(&stanza, StanzaNamespace::Client, 0), Some(1));
        Ok(())
    })
}

#[test]
fn stanzas_in_one_pair_arena_each_answer_for_the_whole_arena() -> TestResult {
    use lonewolf_util::arena::Arena;
    use lonewolf_xmpp::stanza::{Element, MessageType, Stanza, StanzaType};
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let body = Element::builder_in("body", "urn:test", &mut arena)?
        .text(&"x".repeat(40_000))?
        .build()?;
    let mut stanzas = Vec::new();
    for _ in 0..2 {
        stanzas.push(
            Stanza::builder_in(
                StanzaType::Message(MessageType::Chat),
                StanzaNamespace::Client,
                &mut arena,
            )
            .child(body)?
            .build()?,
        );
    }
    let second = stanzas.remove(1);
    let (first, second) = RoutedStanza::from_parts_pair(stanzas.remove(0), second, arena);
    let reserved = first.reserved_bytes();
    assert_eq!(retained_charge(&first), reserved / 4);
    assert_eq!(retained_charge(&second), reserved / 4);
    Ok(())
}

#[test]
fn compaction_copies_sparse_stanzas_settles_dense_ones_and_examines_each_once() -> TestResult {
    Runtime::new()?.block_on(async {
        let allocator = Arc::new(ReservedBytes::default());
        for (source, copied) in [
            (
                retention_fixtures::dense(REMOTE_CHAT, allocator.clone()).await?,
                false,
            ),
            (
                retention_fixtures::redundant(REMOTE_CHAT, allocator.clone()).await?,
                true,
            ),
            (
                retention_fixtures::removed_delay(allocator.clone()).await?,
                true,
            ),
        ] {
            assert!(!source.is_settled());
            let before = allocator.allocations();
            let first = compact(source.clone());
            assert!(first.is_settled());
            assert_eq!(allocator.allocations() > before, copied);
            if copied {
                let written =
                    serialized_len(&source, StanzaNamespace::Client, usize::MAX).ok_or("length")?;
                assert!(source.reserved_bytes() > 16 * written);
                assert!(first.reserved_bytes() <= source.reserved_bytes() / 4);
            } else {
                assert_eq!(first.reserved_bytes(), source.reserved_bytes());
            }
            let (mut original, mut compacted) = (String::new(), String::new());
            source.resolve()?.write_xml(&mut original)?;
            first.resolve()?.write_xml(&mut compacted)?;
            assert_eq!(compacted, original);
            let before = allocator.allocations();
            let second = compact(first.clone());
            assert_eq!(allocator.allocations(), before);
            assert_eq!(second.reserved_bytes(), first.reserved_bytes());
            assert!(second.is_settled());
        }
        let estimate = retention_fixtures::dense(REMOTE_CHAT, allocator)
            .await?
            .resolve()?
            .compact_estimate(100)?;
        assert_eq!(estimate, 101);
        Ok(())
    })
}

#[test]
fn compaction_leaves_a_stanza_within_the_floor_unexamined() -> TestResult {
    Runtime::new()?.block_on(async {
        let allocator = Arc::new(ReservedBytes::default());
        let tight = retention_fixtures::parse(
            &format!("{REMOTE_CHAT}<body>hi</body></message>"),
            allocator.clone(),
        )
        .await?;
        let tight = RoutedStanza::from_parsed(tight);
        let before = allocator.allocations();
        let compacted = compact(tight.clone());
        assert_eq!(allocator.allocations(), before);
        assert_eq!(compacted.reserved_bytes(), tight.reserved_bytes());
        assert!(!compacted.is_settled());
        Ok(())
    })
}

#[test]
fn a_dense_stanza_is_charged_its_retained_storage_up_to_the_limit() -> TestResult {
    Runtime::new()?.block_on(async {
        let dense = retention_fixtures::dense(REMOTE_CHAT, GlobalChunkAllocator).await?;
        let written =
            serialized_len(&dense, StanzaNamespace::Client, usize::MAX).ok_or("length")?;
        let charge = retained_charge(&dense);
        assert!(charge > written);
        assert_eq!(
            charged_len(&dense, StanzaNamespace::Client, usize::MAX),
            Some(charge)
        );
        assert_eq!(
            charged_len(&dense, StanzaNamespace::Client, written),
            Some(written)
        );
        Ok(())
    })
}

#[test]
fn attributes_escape_reserved_characters_and_preserve_whitespace() {
    let mut output = String::new();
    escape_attribute(&mut output, "a&<'\"\n\r\t>");
    assert_eq!(output, "a&amp;&lt;&apos;&quot;&#xA;&#xD;&#x9;>");
}

#[test]
fn stream_errors_include_the_condition_and_footer() {
    assert_eq!(
        stream_error_xml(StreamErrorCondition::HostUnknown),
        "<stream:error><host-unknown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/></stream:error></stream:stream>"
    );
}

#[test]
fn versions_normalize_digit_strings_without_integer_limits() {
    for (input, expected) in [
        ("1.0", Some(("1", "0"))),
        ("0001.009", Some(("1", "9"))),
        ("0000.000", Some(("0", "0"))),
        ("2.0", Some(("2", "0"))),
        ("12.3", Some(("12", "3"))),
        (
            "999999999999999999999.0",
            Some(("999999999999999999999", "0")),
        ),
        ("", None),
        ("1", None),
        ("1.", None),
        (".0", None),
        ("1.a", None),
        ("1.0.1", None),
        ("+1.0", None),
        ("١.0", None),
    ] {
        assert_eq!(version_components(input), expected, "{input}");
    }
}
