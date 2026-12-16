// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::mem::discriminant;

use super::*;
use crate::parser::discard::COMPARED_NAMES;
use crate::parser::{
    ELEMENT_MARGIN, INGRESS_STANZA_ELEMENTS, MAX_STANZA_ELEMENTS, STREAM_HEADER_NAMESPACE_BINDINGS,
};
use crate::stanza::{StanzaKind, StanzaNamespace};
use crate::test_support::heap;

const SERVER_OPEN: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' xml:lang='es'>";
const ENVELOPE: &str = "from='u@peer.test/r' to='v@local.test' id='refused'";
const SENTINEL: &str = "<presence from='u@peer.test' to='v@local.test' id='sentinel'/>";
const STANZA_BYTES: usize = 524_288;

fn refusing<R, A: ChunkAllocator>(parser: XmppParser<R, A>) -> XmppParser<R, A> {
    parser
        .with_element_limit(MAX_STANZA_ELEMENTS)
        .reject_prefixed_content_per_stanza()
        .refuse_excess_per_stanza()
}

async fn opened(
    input: &str,
    chunk: usize,
) -> TestResult<XmppParser<Fragmented<'_>, GlobalChunkAllocator>> {
    let mut parser = refusing(XmppParser::new(
        Fragmented::new(input.as_bytes(), chunk),
        config(STANZA_BYTES)?,
        GlobalChunkAllocator,
    ));
    open(&mut parser).await?;
    Ok(parser)
}

fn attributes(count: usize) -> String {
    (0..count).map(|index| format!(" a{index}=''")).collect()
}

fn nest(depth: usize, content: &str) -> String {
    format!("{}{content}{}", "<a>".repeat(depth), "</a>".repeat(depth))
}

fn dense() -> String {
    format!("<a{}/>", attributes(129)).repeat(400)
}

/// The most namespace declarations that fit on a child, and one more.
const DECLARATIONS: usize = MAX_NAMESPACE_BINDINGS - STREAM_HEADER_NAMESPACE_BINDINGS;

/// Content that fits each limit exactly, with content that exceeds it by one unit.
fn boundaries() -> Vec<(&'static str, String, String)> {
    let child = |attributes: String| format!("<a{attributes}/>");
    vec![
        (
            "depth",
            nest(MAX_ELEMENT_DEPTH - 1, ""),
            nest(MAX_ELEMENT_DEPTH, ""),
        ),
        (
            "attributes",
            child(attributes(MAX_ATTRIBUTES_PER_ELEMENT)),
            child(attributes(MAX_ATTRIBUTES_PER_ELEMENT + 1)),
        ),
        (
            "declarations",
            child(declarations(DECLARATIONS)),
            child(declarations(DECLARATIONS + 1)),
        ),
        (
            "elements",
            "<a/>".repeat(MAX_STANZA_ELEMENTS - 1),
            "<a/>".repeat(MAX_STANZA_ELEMENTS),
        ),
        (
            "memory",
            format!("<a{}/>", attributes(129)).repeat(50),
            dense(),
        ),
    ]
}

async fn rejected<R: AsyncBufRead + Unpin, A: ChunkAllocator + Clone>(
    parser: &mut XmppParser<R, A>,
) -> TestResult<Parsed<crate::stanza::RejectedStanza, A>> {
    match parser.next_event().await? {
        Some(StreamEvent::RejectedStanza(parsed)) => Ok(parsed),
        Some(StreamEvent::Stanza(_)) => Err("accepted the stanza".into()),
        _ => Err("expected a refused stanza".into()),
    }
}

async fn sentinel<R: AsyncBufRead + Unpin, A: ChunkAllocator + Clone>(
    parser: &mut XmppParser<R, A>,
) -> TestResult {
    let parsed = stanza(parser).await?;
    let view = parsed.value().resolve(parsed.arena())?;
    assert_eq!(view.id()?, Some("sentinel"));
    assert_eq!(view.namespace(), StanzaNamespace::Server);
    Ok(())
}

async fn assert_refused(xml: &str, chunk: usize) -> TestResult {
    let input = format!("{SERVER_OPEN}{xml}{SENTINEL}{CLOSE}");
    let mut parser = opened(&input, chunk).await?;
    let parsed = rejected(&mut parser)
        .await
        .map_err(|error| format!("{error}: {xml:.200}"))?;
    let refused = parsed.value();
    assert_eq!(refused.reason(), StanzaRejection::PolicyViolation);
    assert_eq!(refused.kind(), StanzaKind::Message);
    assert_eq!(refused.namespace(), StanzaNamespace::Server);
    assert!(refused.can_reply());
    assert!(!refused.invalid_from() && !refused.invalid_to());
    assert_eq!(
        refused.from(parsed.arena())?.map(|jid| jid.as_str()),
        Some("u@peer.test/r")
    );
    assert_eq!(
        refused.to(parsed.arena())?.map(|jid| jid.as_str()),
        Some("v@local.test")
    );
    assert_eq!(refused.id(parsed.arena())?, Some("refused"));
    let mut output = Arena::try_new(ArenaConfig::default())?;
    let reply = refused.error_copied_in(
        parsed.arena(),
        "local.test",
        StanzaNamespace::Client,
        &mut output,
    )?;
    let mut xml = String::new();
    reply.resolve(&output)?.write_xml(&mut xml)?;
    assert_eq!(
        xml,
        "<message xmlns=\"jabber:client\" from=\"v@local.test\" to=\"u@peer.test/r\" id=\"refused\" type=\"error\" xml:lang=\"es\"><error type=\"wait\"><policy-violation xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request violates a server policy. Change the request before retrying.</text></error></message>"
    );
    sentinel(&mut parser).await?;
    assert!(matches!(
        parser.next_event().await?,
        Some(StreamEvent::StreamEnd)
    ));
    Ok(())
}

#[test]
fn a_stanza_that_exceeds_a_limit_is_refused_alone_and_the_largest_one_is_accepted() -> TestResult {
    block_on(async {
        for (limit, largest, excess) in boundaries() {
            for chunk in [4096, usize::MAX] {
                let input = format!(
                    "{SERVER_OPEN}<message {ENVELOPE}>{largest}</message>{SENTINEL}{CLOSE}"
                );
                let mut parser = opened(&input, chunk).await?;
                let parsed = stanza(&mut parser)
                    .await
                    .map_err(|error| format!("{limit}: {error}"))?;
                assert_eq!(
                    parsed.value().resolve(parsed.arena())?.id()?,
                    Some("refused")
                );
                sentinel(&mut parser).await?;
                assert_refused(&format!("<message {ENVELOPE}>{excess}</message>"), chunk).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn an_excess_on_the_root_tag_is_refused_with_its_envelope() -> TestResult {
    block_on(async {
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT);
        for xml in [
            format!("<message{many} {ENVELOPE}/>"),
            format!("<message {ENVELOPE}{many}/>"),
            format!("<message{many} {ENVELOPE}><body>hi</body></message>"),
            format!("<message{many} xmlns='jabber:server' {ENVELOPE}><message/></message>"),
            format!(
                "<message {}{ENVELOPE}/>",
                declarations(DECLARATIONS + 1) + " "
            ),
            format!(
                "<message {ENVELOPE}{}>text<body/></message>",
                declarations(DECLARATIONS + 1)
            ),
        ] {
            for chunk in [1, usize::MAX] {
                assert_refused(&xml, chunk).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn the_end_of_a_refused_stanza_is_found_past_anything_that_resembles_it() -> TestResult {
    block_on(async {
        let deep = nest(MAX_ELEMENT_DEPTH * 3, "<message></message>") + "</message>";
        for rest in [
            "</message>",
            "</message \r\n>",
            "<message/></message>",
            "<message></message></message>",
            "<message><message><message/></message></message></message>",
            "<message id='a'  to = \"b\" ></message\t></message>",
            "<![CDATA[</message>]]></message>",
            "<![CDATA[]]]]><![CDATA[></message>]]></message>",
            "&lt;/message&gt;]]&#62;]></message>",
            "<a b='&lt;/message>'/></message>",
            "<a b='/>' c=\"'\" d='\"'/></message>",
            "<a b='x'/><a/><a /></message>",
            "<é:ñ xmlns:é='urn:x' é:b='李🐺'>李🐺</é:ñ></message>",
            "&amp;&apos;&quot;&gt;&#9;&#x1F43A;&#0000000000000065;</message>",
            deep.as_str(),
        ] {
            let xml = format!("<message {ENVELOPE}>{}{rest}", nest(MAX_ELEMENT_DEPTH, ""));
            for chunk in [1, 2, 3, usize::MAX] {
                assert_refused(&xml, chunk)
                    .await
                    .map_err(|error| format!("{error}, rest={rest:.60}, chunk={chunk}"))?;
            }
        }
        Ok(())
    })
}

type Expected = fn() -> ParseError;

/// Malformed endings of a stanza, with the error for each one.
const MALFORMED: &[(&str, Expected)] = &[
    ("</b></message>", || ParseError::NotWellFormed),
    ("</messages>", || ParseError::NotWellFormed),
    ("<a></b></message>", || ParseError::NotWellFormed),
    ("<a></message>", || ParseError::NotWellFormed),
    ("<a b='1' b='2'/></message>", || ParseError::NotWellFormed),
    ("<a b='1'c='2'/></message>", || ParseError::NotWellFormed),
    ("<a b=1/></message>", || ParseError::NotWellFormed),
    ("<a b/></message>", || ParseError::NotWellFormed),
    ("<a b = = '1'/></message>", || ParseError::NotWellFormed),
    ("<a / ></message>", || ParseError::NotWellFormed),
    ("<a b='<'/></message>", || ParseError::NotWellFormed),
    ("<a b='\u{1}'/></message>", || ParseError::NotWellFormed),
    ("<a b='&#0;'/></message>", || ParseError::NotWellFormed),
    ("<a b='&amp'/></message>", || ParseError::NotWellFormed),
    ("<a b='&other;'/></message>", || ParseError::RestrictedXml),
    ("<1/></message>", || ParseError::NotWellFormed),
    ("< a/></message>", || ParseError::NotWellFormed),
    ("<></message>", || ParseError::NotWellFormed),
    ("<:a/></message>", || ParseError::NotWellFormed),
    ("<xml:/></message>", || ParseError::NotWellFormed),
    ("<xml:a:b/></message>", || ParseError::NotWellFormed),
    ("</ message>", || ParseError::NotWellFormed),
    ("</message a='b'>", || ParseError::NotWellFormed),
    ("]]></message>", || ParseError::NotWellFormed),
    ("]]]></message>", || ParseError::NotWellFormed),
    ("<![CDATA[\u{1}]]></message>", || ParseError::NotWellFormed),
    ("<![cdata[x]]></message>", || ParseError::NotWellFormed),
    ("<!a></message>", || ParseError::NotWellFormed),
    ("\u{1}</message>", || ParseError::NotWellFormed),
    ("\u{ffff}</message>", || ParseError::NotWellFormed),
    ("&#1;</message>", || ParseError::NotWellFormed),
    ("&#xFFFE;</message>", || ParseError::NotWellFormed),
    ("&#4294967361;</message>", || ParseError::NotWellFormed),
    ("&#+65;</message>", || ParseError::NotWellFormed),
    ("&#X41;</message>", || ParseError::NotWellFormed),
    ("&#x;</message>", || ParseError::NotWellFormed),
    ("&;</message>", || ParseError::NotWellFormed),
    ("& </message>", || ParseError::NotWellFormed),
    ("&1;</message>", || ParseError::NotWellFormed),
    ("&ampe;</message>", || ParseError::RestrictedXml),
    ("&AMP;</message>", || ParseError::RestrictedXml),
    ("&écu;</message>", || ParseError::RestrictedXml),
    ("<!-- note --></message>", || ParseError::RestrictedXml),
    ("<!DOCTYPE a></message>", || ParseError::RestrictedXml),
    ("<?a b?></message>", || ParseError::RestrictedXml),
    ("<?xml version='1.0'?></message>", || {
        ParseError::NotWellFormed
    }),
];

async fn failure(input: &[u8], refuse: bool, chunk: usize) -> TestResult<ParseError> {
    let mut parser = XmppParser::new(
        Fragmented::new(input, chunk),
        config(STANZA_BYTES)?,
        GlobalChunkAllocator,
    );
    if refuse {
        parser = refusing(parser);
    }
    open(&mut parser).await?;
    let Err(error) = parser.next_event().await else {
        return Err("accepted malformed input".into());
    };
    assert!(matches!(
        parser.next_event().await,
        Err(ParseError::ParserFailed)
    ));
    assert!(matches!(parser.restart(), Err(ParseError::ParserFailed)));
    Ok(error)
}

#[test]
fn malformed_xml_in_the_rest_of_a_refused_stanza_fails_as_in_an_accepted_one() -> TestResult {
    block_on(async {
        for (rest, expected) in MALFORMED {
            for (excess, refuse) in [(String::new(), false), (nest(MAX_ELEMENT_DEPTH, ""), true)] {
                let input =
                    format!("{SERVER_OPEN}<message {ENVELOPE}>{excess}{rest}{SENTINEL}{CLOSE}");
                for chunk in [1, usize::MAX] {
                    let error = failure(input.as_bytes(), refuse, chunk)
                        .await
                        .map_err(|error| format!("{error}: {rest}, refuse={refuse}"))?;
                    assert_eq!(
                        discriminant(&error),
                        discriminant(&expected()),
                        "{rest}, refuse={refuse}: {error:?}"
                    );
                }
            }
        }
        for rest in [
            b"\xff".as_slice(),
            b"\xc3<a/>",
            b"<a b='\xf0\x9f'/>",
            b"<\xed\xa0\x80/>",
        ] {
            let mut input = format!(
                "{SERVER_OPEN}<message {ENVELOPE}>{}",
                nest(MAX_ELEMENT_DEPTH, "")
            )
            .into_bytes();
            input.extend_from_slice(rest);
            input.extend_from_slice(b"</message>");
            for chunk in [1, usize::MAX] {
                assert!(matches!(
                    failure(&input, true, chunk).await?,
                    ParseError::UnsupportedEncoding
                ));
            }
        }
        Ok(())
    })
}

#[test]
fn the_tag_and_text_that_meet_a_limit_must_be_well_formed() -> TestResult {
    block_on(async {
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT);
        for content in [
            format!("<message {ENVELOPE}{many} from='u@peer.test/other'/>"),
            format!("<message {ENVELOPE}{many} xmlns='a' xmlns='b'/>"),
            format!("<message {ENVELOPE}{many} a='&amp'/>"),
            format!("<message {ENVELOPE}{many} a='<'/>"),
            format!("<message {ENVELOPE}{many} 1='a'/>"),
            format!("<message {ENVELOPE}><a{many} b='' 1=''/></message>"),
            format!(
                "<message {ENVELOPE}>{}",
                nest(MAX_ELEMENT_DEPTH - 1, "<a 1=''/>")
            ),
        ] {
            let input = format!("{SERVER_OPEN}{content}{SENTINEL}");
            assert!(
                matches!(
                    failure(input.as_bytes(), true, usize::MAX).await?,
                    ParseError::NotWellFormed
                ),
                "{content:.200}"
            );
        }

        let full = "<a/>t".repeat(MAX_ELEMENT_NODES / 2 - 1);
        let input = format!("{SERVER_OPEN}<message {ENVELOPE}><a><a>{full}\u{1}<a/>");
        let mut parser = XmppParser::new(
            input.as_bytes(),
            config(STANZA_BYTES)?,
            GlobalChunkAllocator,
        )
        .refuse_excess_per_stanza();
        open(&mut parser).await?;
        assert!(matches!(
            parser.next_event().await,
            Err(ParseError::NotWellFormed)
        ));
        Ok(())
    })
}

#[test]
fn input_that_ends_in_a_refused_stanza_fails_as_in_an_accepted_one() -> TestResult {
    block_on(async {
        for &(partial, kind) in TRUNCATED_TOKENS {
            let partial = partial.strip_prefix("<message>").ok_or("partial stanza")?;
            let input = format!(
                "{SERVER_OPEN}<message {ENVELOPE}>{}{partial}",
                nest(MAX_ELEMENT_DEPTH, "")
            );
            for chunk in [1, usize::MAX] {
                let error = failure(input.as_bytes(), true, chunk).await?;
                assert!(
                    matches!(
                        (kind, &error),
                        ("eof", ParseError::UnexpectedEof) | ("syntax", ParseError::NotWellFormed)
                    ),
                    "{partial}: {error:?}"
                );
            }
        }
        Ok(())
    })
}

#[test]
fn an_excess_fails_the_stream_unless_it_is_refused_per_stanza_and_is_in_a_stanza() -> TestResult {
    block_on(async {
        for (limit, _, excess) in boundaries() {
            let message = format!("{SERVER_OPEN}<message {ENVELOPE}>{excess}</message>{SENTINEL}");
            let mut parser = XmppParser::new(
                message.as_bytes(),
                config(STANZA_BYTES)?,
                GlobalChunkAllocator,
            )
            .with_element_limit(MAX_STANZA_ELEMENTS);
            open(&mut parser).await?;
            let Err(error) = parser.next_event().await else {
                return Err(format!("{limit}: expected a failure").into());
            };
            assert!(error.exceeds_stanza_limit(), "{limit}: {error:?}");

            let features = format!("{SERVER_OPEN}<stream:features>{excess}</stream:features>");
            let error = failure(features.as_bytes(), true, usize::MAX).await?;
            assert!(error.exceeds_stanza_limit(), "{limit}: {error:?}");
        }
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT + 1);
        for root in [
            format!("<body{many}/>"),
            format!("<s:message xmlns:s='jabber:server'{many}/>"),
            format!("<message xmlns='urn:x'{many}/>"),
            format!("<a xmlns='urn:x'><message xmlns='jabber:server'{many}/></a>"),
        ] {
            let error =
                failure(format!("{SERVER_OPEN}{root}").as_bytes(), true, usize::MAX).await?;
            assert!(matches!(error, ParseError::TooManyAttributes), "{root:.60}");
        }
        let header = SERVER_OPEN.replace('>', &format!("{many}>"));
        let mut parser = refusing(XmppParser::new(
            header.as_bytes(),
            config(STANZA_BYTES)?,
            GlobalChunkAllocator,
        ));
        assert!(matches!(
            parser.next_event().await,
            Err(ParseError::TooManyAttributes)
        ));
        Ok(())
    })
}

#[test]
fn a_refused_stanza_allows_a_reply_unless_it_is_an_error_or_an_iq_result() -> TestResult {
    block_on(async {
        let inner = nest(MAX_ELEMENT_DEPTH, "");
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT);
        for (kind, stanza_type, expected) in [
            ("message", "", true),
            ("message", "type='groupchat'", true),
            ("message", "type='error'", false),
            ("presence", "", true),
            ("presence", "type='error'", false),
            ("iq", "type='get'", true),
            ("iq", "type='set'", true),
            ("iq", "type='result'", false),
            ("iq", "type='error'", false),
        ] {
            for xml in [
                format!("<{kind} {ENVELOPE} {stanza_type}>{inner}</{kind}>"),
                format!("<{kind} {ENVELOPE}{many} {stanza_type}/>"),
            ] {
                let input = format!("{SERVER_OPEN}{xml}{SENTINEL}");
                let mut parser = opened(&input, usize::MAX).await?;
                let parsed = rejected(&mut parser).await?;
                assert_eq!(parsed.value().kind().as_str(), kind);
                assert_eq!(parsed.value().can_reply(), expected, "{kind} {stanza_type}");
                sentinel(&mut parser).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn a_refused_stanza_reports_missing_and_invalid_addresses() -> TestResult {
    block_on(async {
        let inner = nest(MAX_ELEMENT_DEPTH, "");
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT);
        for (addresses, invalid_from, invalid_to, from, to) in [
            (
                "from='\u{2665}@peer.test' to='v@local.test'",
                true,
                false,
                None,
                Some("v@local.test"),
            ),
            (
                "from='u@peer.test' to='\u{2665}@local.test'",
                false,
                true,
                Some("u@peer.test"),
                None,
            ),
            (
                "to='v@local.test'",
                false,
                false,
                None,
                Some("v@local.test"),
            ),
            (
                "from='u@peer.test'",
                false,
                false,
                Some("u@peer.test"),
                None,
            ),
        ] {
            for (content, policy) in [
                (format!(" {addresses}>{inner}</message>"), true),
                (format!(" {addresses}{many}/>"), true),
                (format!(" {addresses}></message>"), false),
                (
                    format!(" {addresses}><error xmlns='jabber:client'/></message>"),
                    false,
                ),
            ] {
                let input = format!("{SERVER_OPEN}<message{content}{SENTINEL}");
                let mut parser = opened(&input, usize::MAX).await?;
                let parsed = rejected(&mut parser).await?;
                let refused = parsed.value();
                assert_eq!(refused.invalid_from(), invalid_from, "{content:.60}");
                assert_eq!(refused.invalid_to(), invalid_to, "{content:.60}");
                let reason = if invalid_from || invalid_to {
                    StanzaRejection::JidMalformed
                } else if policy {
                    StanzaRejection::PolicyViolation
                } else {
                    StanzaRejection::BadRequest
                };
                assert_eq!(refused.reason(), reason, "{content:.60}");
                assert_eq!(refused.from(parsed.arena())?.map(|jid| jid.as_str()), from);
                assert_eq!(refused.to(parsed.arena())?.map(|jid| jid.as_str()), to);
                sentinel(&mut parser).await?;
            }
        }
        Ok(())
    })
}

#[test]
fn the_byte_limit_covers_the_discarded_part_of_a_stanza() -> TestResult {
    block_on(async {
        let start = format!("<message {ENVELOPE}>{}", nest(MAX_ELEMENT_DEPTH, ""));
        for (filler, end) in [
            ("a", "</message>"),
            ("<a/>", "</message>"),
            (" ", "</message>"),
            ("<a b='c'>d</a>", "</message  >"),
        ] {
            let rest = format!("{}{end}", filler.repeat(2000));
            let length = start.len() + rest.len();
            for (limit, accepted) in [(length, true), (length - 1, false)] {
                let input = format!("{SERVER_OPEN}{start}{rest}{SENTINEL}");
                let mut parser = refusing(XmppParser::new(
                    Fragmented::new(input.as_bytes(), 512),
                    config(limit)?,
                    GlobalChunkAllocator,
                ));
                open(&mut parser).await?;
                if accepted {
                    rejected(&mut parser).await?;
                    sentinel(&mut parser).await?;
                } else {
                    assert!(matches!(
                        parser.next_event().await,
                        Err(ParseError::SizeLimitExceeded { limit: reported }) if reported == limit
                    ));
                }
            }
        }
        Ok(())
    })
}

#[test]
fn cancelling_while_the_rest_is_discarded_makes_the_parser_unusable() -> TestResult {
    block_on(async {
        let input = format!(
            "{SERVER_OPEN}<message {ENVELOPE}>{}<a>",
            nest(MAX_ELEMENT_DEPTH, "")
        );
        let mut source = Fragmented::new(input.as_bytes(), usize::MAX);
        source.stall_at_end = true;
        let consumed = source.consumed.clone();
        let mut parser = refusing(XmppParser::new(
            source,
            config(STANZA_BYTES)?,
            GlobalChunkAllocator,
        ));
        open(&mut parser).await?;
        {
            let mut future = pin!(parser.next_event());
            let mut context = Context::from_waker(Waker::noop());
            while consumed.load(Ordering::Relaxed) < input.len() {
                assert!(future.as_mut().poll(&mut context).is_pending());
            }
            assert!(future.as_mut().poll(&mut context).is_pending());
        }
        assert!(matches!(
            parser.next_event().await,
            Err(ParseError::ParserFailed)
        ));
        assert!(matches!(parser.restart(), Err(ParseError::ParserFailed)));
        Ok(())
    })
}

#[test]
fn the_declarations_of_the_stream_header_survive_a_refusal() -> TestResult {
    block_on(async {
        let many = attributes(MAX_ATTRIBUTES_PER_ELEMENT);
        for excess in [
            format!("<message {ENVELOPE}><a xmlns='urn:a' xmlns:x='urn:y'{many}/></message>"),
            format!("<message {ENVELOPE} xmlns:x='urn:y'{many} xmlns='jabber:server'/>"),
        ] {
            let input = format!(
                "{}{excess}<message {ENVELOPE}><x:a/></message>",
                SERVER_OPEN.replace("xml:lang", "xmlns:x='urn:x' xml:lang")
            );
            let mut parser = opened(&input, usize::MAX).await?;
            rejected(&mut parser).await?;
            let parsed = stanza(&mut parser).await?;
            let view = parsed.value().resolve(parsed.arena())?;
            assert_eq!(view.namespace(), StanzaNamespace::Server);
            assert!(view.child("a", "urn:x")?.is_some());
        }
        Ok(())
    })
}

/// Runs out once, after a number of allocations.
struct Shortage(AtomicUsize);

// Each chunk keeps the global allocator's layout and ownership contract.
unsafe impl ChunkAllocator for Shortage {
    fn allocate(&self, layout: Layout) -> Result<Chunk, AllocationError> {
        if self.0.fetch_sub(1, Ordering::Relaxed) == 0 {
            return Err(AllocationError::Exhausted);
        }
        GlobalChunkAllocator.allocate(layout)
    }

    unsafe fn deallocate(&self, chunk: Chunk) {
        unsafe { GlobalChunkAllocator.deallocate(chunk) };
    }
}

#[test]
fn a_shortage_of_shared_memory_fails_the_stream() -> TestResult {
    block_on(async {
        let input = format!(
            "{SERVER_OPEN}<message {ENVELOPE}>{}</message>",
            nest(MAX_ELEMENT_DEPTH, "")
        );
        let mut refusals = 0;
        for allocations in 1..200 {
            let mut parser = refusing(XmppParser::new(
                input.as_bytes(),
                config(STANZA_BYTES)?,
                Arc::new(Shortage(AtomicUsize::new(allocations))),
            ));
            open(&mut parser).await?;
            match parser.next_event().await {
                Ok(Some(StreamEvent::RejectedStanza(_))) => refusals += 1,
                Err(ParseError::Build(BuildError::Allocation(ArenaError::Allocation(
                    AllocationError::Exhausted,
                )))) if refusals == 0 => {}
                _ => return Err(format!("allocations={allocations}").into()),
            }
        }
        assert!((1..198).contains(&refusals), "{refusals}");
        Ok(())
    })
}

#[test]
fn every_memory_limit_either_accepts_or_refuses_a_stanza() -> TestResult {
    block_on(async {
        let long = "a".repeat(1000);
        let mut outcomes = [0, 0];
        for (xml, least) in [
            (
                format!(
                    "<message {ENVELOPE} xmlns:p='urn:p' p:a='1'>{}<body>{}</body>{}</message>",
                    nest(5, "text"),
                    "text".repeat(100),
                    "<p:a b='c'/>".repeat(20)
                ),
                2048,
            ),
            (
                format!("<message from='{long}@peer.test' to='{long}@local.test' id='refused'/>"),
                4096,
            ),
        ] {
            let input = format!("{SERVER_OPEN}{xml}{SENTINEL}");
            for budget in (least..32 * 1024).step_by(16) {
                let mut limits = config(STANZA_BYTES)?;
                limits.arena.chunk_size = NonZeroUsize::new(256).ok_or("chunk size")?;
                limits.arena.max_reserved_bytes = NonZeroUsize::new(budget).ok_or("budget")?;
                let mut parser = refusing(XmppParser::new(
                    input.as_bytes(),
                    limits,
                    GlobalChunkAllocator,
                ));
                open(&mut parser)
                    .await
                    .map_err(|error| format!("header, budget={budget}: {error}"))?;
                match parser
                    .next_event()
                    .await
                    .map_err(|error| format!("budget={budget}: {error}"))?
                {
                    Some(StreamEvent::Stanza(_)) => outcomes[0] += 1,
                    Some(StreamEvent::RejectedStanza(parsed)) => {
                        assert_eq!(parsed.value().reason(), StanzaRejection::PolicyViolation);
                        assert_eq!(parsed.value().id(parsed.arena())?, Some("refused"));
                        outcomes[1] += 1;
                    }
                    _ => return Err(format!("budget={budget}").into()),
                }
                sentinel(&mut parser).await?;
            }
        }
        assert!(outcomes.iter().all(|count| *count > 100), "{outcomes:?}");
        Ok(())
    })
}

#[test]
fn an_id_that_alone_exceeds_the_memory_limit_leaves_no_reply() -> TestResult {
    block_on(async {
        for end in ["/>", "><body>hi</body></message>"] {
            let input = format!(
                "{SERVER_OPEN}<message from='u@peer.test' to='v@local.test' id='{}'{end}{SENTINEL}",
                "a".repeat(16 * 1024)
            );
            let mut limits = config(STANZA_BYTES)?;
            limits.arena.max_reserved_bytes = NonZeroUsize::new(8 * 1024).ok_or("budget")?;
            let mut parser = refusing(XmppParser::new(
                input.as_bytes(),
                limits,
                GlobalChunkAllocator,
            ));
            open(&mut parser).await?;
            let parsed = rejected(&mut parser).await?;
            assert!(!parsed.value().can_reply());
            assert_eq!(parsed.value().id(parsed.arena())?, None);
            assert!(parsed.value().from(parsed.arena())?.is_some());
            sentinel(&mut parser).await?;
        }
        Ok(())
    })
}

#[test]
fn stanzas_at_the_element_limit_without_attributes_fit_the_memory_limit_after_conversion()
-> TestResult {
    block_on(async {
        for (unit, elements) in [
            ("<a/>", 1),
            ("<a></a>", 1),
            ("t<a/>", 1),
            ("<a>t</a>", 1),
            ("<a><b/></a>", 2),
        ] {
            for container in ["<x>", "<x xmlns='urn:x'>"] {
                let input = format!(
                    "{SERVER_OPEN}<message {ENVELOPE}>{container}{}</x></message>",
                    unit.repeat((MAX_STANZA_ELEMENTS - 2) / elements)
                );
                let mut parser = opened(&input, usize::MAX).await?;
                let parsed = stanza(&mut parser)
                    .await
                    .map_err(|error| format!("{container}{unit}: {error}"))?;
                let (stanza, mut arena) = parsed.into_parts();
                stanza
                    .rescope_derive_in(StanzaNamespace::Client, &mut arena)
                    .map_err(|error| format!("{container}{unit}: {error}"))?;
            }
        }
        Ok(())
    })
}

#[test]
fn clients_leave_room_for_the_elements_that_servers_add() -> TestResult {
    block_on(async {
        assert_eq!(
            INGRESS_STANZA_ELEMENTS + ELEMENT_MARGIN,
            MAX_STANZA_ELEMENTS
        );
        let content = "<a/>".repeat(INGRESS_STANZA_ELEMENTS - 1);
        for (added, accepted) in [(ELEMENT_MARGIN, true), (ELEMENT_MARGIN + 1, false)] {
            let input = format!(
                "{SERVER_OPEN}<message {ENVELOPE}>{content}{}</message>",
                "<b/>".repeat(added)
            );
            let mut parser = opened(&input, usize::MAX).await?;
            let event = parser.next_event().await?;
            assert_eq!(matches!(event, Some(StreamEvent::Stanza(_))), accepted);
        }
        Ok(())
    })
}

#[test]
fn stored_elements_are_not_limited_like_arriving_ones() -> TestResult {
    block_on(async {
        let content = "<a/>".repeat(MAX_STANZA_ELEMENTS * 2 - 2);
        let mut limits = config(STANZA_BYTES)?;
        limits.arena.max_reserved_bytes = NonZeroUsize::new(32 * 1024 * 1024).ok_or("budget")?;
        let document = format!("<x>{content}</x>");
        parse_stored_document(document.as_bytes(), limits, GlobalChunkAllocator).await?;
        let record = format!("{SERVER_OPEN}<message {ENVELOPE}>{content}</message>");
        let mut parser = XmppParser::new(record.as_bytes(), limits, GlobalChunkAllocator);
        open(&mut parser).await?;
        stanza(&mut parser).await?;
        Ok(())
    })
}

struct Measured<'a> {
    bytes: &'a [u8],
    position: usize,
    /// The position from which the memory of the parser is measured, and the memory before the stanza.
    from: usize,
    baseline: isize,
    peak: &'a Cell<isize>,
    before: &'a Cell<isize>,
}

impl Measured<'_> {
    fn measure(&self) {
        let live = heap::live() - self.baseline;
        let peak = if self.position > self.from {
            self.peak
        } else {
            self.before
        };
        peak.set(peak.get().max(live));
    }
}

impl AsyncBufRead for Measured<'_> {
    fn poll_fill_buf(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<&[u8]>> {
        let this = self.get_mut();
        this.measure();
        let end = this.bytes.len().min(this.position + 1024);
        Poll::Ready(Ok(&this.bytes[this.position..end]))
    }

    fn consume(self: Pin<&mut Self>, amount: usize) {
        let this = self.get_mut();
        this.position += amount;
        this.measure();
    }
}

impl AsyncRead for Measured<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let bytes = std::task::ready!(self.as_mut().poll_fill_buf(cx))?;
        let count = bytes.len().min(buf.remaining());
        buf.put_slice(&bytes[..count]);
        self.consume(count);
        Poll::Ready(Ok(()))
    }
}

/// The rest of a message, up to the byte limit, in the shapes that cost the most.
fn long_rests(length: usize) -> Vec<(&'static str, String)> {
    let fill = |unit: &str| unit.repeat(length / unit.len());
    vec![
        ("text", fill("text ") + "</message>"),
        ("other text", fill("李") + "</message>"),
        ("empty elements", fill("<a/>") + "</message>"),
        ("nested elements", {
            let depth = length / 7;
            format!("{}{}</message>", "<a>".repeat(depth), "</a>".repeat(depth))
        }),
        ("nested messages", {
            let depth = length / 19;
            format!(
                "{}{}</message>",
                "<message>".repeat(depth),
                "</message>".repeat(depth)
            )
        }),
        ("attributes of one element", {
            let attributes = (0..length / 12)
                .map(|index| format!(" a{index:06}=''"))
                .collect::<String>();
            format!("<a{attributes}/></message>")
        }),
        ("attributes of many elements", {
            let element = format!("<a{}/>", attributes(MAX_ATTRIBUTES_PER_ELEMENT));
            fill(&element) + "</message>"
        }),
        ("one value", format!("<a b='{}'/></message>", fill("v"))),
        ("one name", format!("<{}/></message>", fill("n"))),
        ("one end tag", format!("</message{}>", fill(" "))),
        ("one entity", format!("&#{}65;</message>", fill("0"))),
        ("sections", fill("<![CDATA[]]>") + "</message>"),
    ]
}

#[test]
fn a_refused_stanza_releases_its_memory_at_the_limit_and_the_rest_needs_no_more() -> TestResult {
    const ALLOWANCE: isize = 32 * 1024;
    const LONG: usize = 200_000;
    let long = "a".repeat(LONG);
    let (deep, end) = (
        "<a>".repeat(MAX_ELEMENT_DEPTH),
        "</a>".repeat(MAX_ELEMENT_DEPTH),
    );
    block_on(async {
        for (held, excess, end) in [
            ("elements", dense(), ""),
            ("count", "<a/>".repeat(MAX_STANZA_ELEMENTS), ""),
            ("depth", deep.clone(), end.as_str()),
            ("text", format!("{long}{deep}"), end.as_str()),
            ("attribute", format!("<a b='{long}'/>{deep}"), end.as_str()),
            (
                "namespace",
                deep.replacen('>', &format!(" xmlns:p='{long}'>"), 1),
                end.as_str(),
            ),
        ] {
            let mut rests: Vec<_> = long_rests(LONG)
                .into_iter()
                .map(|(shape, rest)| (shape, format!("{end}{rest}{SENTINEL}"), true))
                .collect();
            rests.push(("long end tag", format!("{end}</{long}>"), false));
            for (shape, rest, well_formed) in rests {
                let start = format!("{SERVER_OPEN}<message {ENVELOPE}>{excess}");
                let input = format!("{start}{rest}");
                let (peak, before) = (Cell::new(0), Cell::new(0));
                let mut parser = refusing(XmppParser::new(
                    Measured {
                        bytes: input.as_bytes(),
                        position: 0,
                        from: start.len() + 1024,
                        baseline: heap::live(),
                        peak: &peak,
                        before: &before,
                    },
                    config(1024 * 1024)?,
                    GlobalChunkAllocator,
                ));
                open(&mut parser).await?;
                let result = parser.next_event().await;
                assert!(
                    peak.get() < ALLOWANCE,
                    "{held}, {shape}: {} bytes while discarding",
                    peak.get()
                );
                if !matches!(held, "count" | "depth") {
                    assert!(before.get() > LONG as isize, "{held}: {}", before.get());
                }
                if well_formed {
                    assert!(
                        matches!(result, Ok(Some(StreamEvent::RejectedStanza(_)))),
                        "{held}, {shape}"
                    );
                    drop(result);
                    sentinel(&mut parser).await?;
                } else {
                    assert!(
                        matches!(result, Err(ParseError::NotWellFormed)),
                        "{held}, {shape}"
                    );
                }
            }
        }
        Ok(())
    })
}

#[test]
fn discarding_compares_each_attribute_name_with_a_bounded_number_of_others() -> TestResult {
    block_on(async {
        for (shape, rest) in long_rests(400_000) {
            let input = format!(
                "{SERVER_OPEN}<message {ENVELOPE}>{}{rest}{SENTINEL}",
                nest(MAX_ELEMENT_DEPTH, "")
            );
            let mut parser = opened(&input, 4096).await?;
            COMPARED_NAMES.set(0);
            rejected(&mut parser).await?;
            let compared = COMPARED_NAMES.get();
            assert!(
                compared <= rest.len() / 5 * MAX_ATTRIBUTES_PER_ELEMENT / 2,
                "{shape}: {compared}"
            );
            if shape == "attributes of one element" {
                assert!(compared <= MAX_ATTRIBUTES_PER_ELEMENT.pow(2), "{compared}");
            }
        }
        Ok(())
    })
}

fn random_content(random: &mut Random, depth: usize, output: &mut String) {
    for _ in 0..random.below(4) {
        match random.below(8) {
            0 | 1 => output.push_str(random.pick(&["text", " ", "]]", "]", "é李🐺", "\r\n", ">"])),
            2 => output.push_str(random.pick(&["&amp;", "&#65;", "&#x41;", "&quot;", "]]&gt;"])),
            3 => output.push_str(random.pick(&[
                "<![CDATA[x]]>",
                "<![CDATA[]]]>",
                "<![CDATA[</message>&<]]>",
            ])),
            4 => output.push_str(random.pick(&[
                "<a/>",
                "<message/>",
                "<b c='d'/>",
                "<b c = \"'\" />",
            ])),
            _ => {
                let name = random.pick(&["a", "message", "é"]).to_owned();
                let attributes = random
                    .pick(&["", " ", " b='1'", " b='>' c=\"/>\"", " b='&lt;'\n"])
                    .to_owned();
                output.push_str(&format!("<{name}{attributes}>"));
                if depth < 6 {
                    random_content(random, depth + 1, output);
                }
                output.push_str(&format!("</{name}{}>", random.pick(&["", " "])));
            }
        }
    }
}

async fn outcomes(input: &str, refuse: bool, chunk: usize) -> TestResult<(usize, bool)> {
    let mut parser = XmppParser::new(
        Fragmented::new(input.as_bytes(), chunk),
        config(STANZA_BYTES)?,
        GlobalChunkAllocator,
    );
    if refuse {
        parser = refusing(parser);
    }
    open(&mut parser).await?;
    let mut stanzas = 0;
    loop {
        match parser.next_event().await {
            Ok(Some(StreamEvent::Stanza(_) | StreamEvent::RejectedStanza(_))) => stanzas += 1,
            Ok(Some(StreamEvent::StreamEnd)) => return Ok((stanzas, true)),
            Ok(_) => {}
            Err(_) => return Ok((stanzas, false)),
        }
    }
}

#[test]
fn discarding_accepts_and_fails_on_the_same_random_content_as_parsing() -> TestResult {
    const MUTATIONS: [&str; 17] = [
        "<", ">", "/", "&", ";", "'", "\"", "=", "]", "!", "?", " ", "a", "-", "#", "\u{1}", "</a>",
    ];
    block_on(async {
        let mut random = Random(0x9e37_79b9_7f4a_7c15);
        let mut totals = [0, 0];
        for _ in 0..4000 {
            let mut content = String::new();
            random_content(&mut random, 0, &mut content);
            content.push_str("</message>");
            if random.below(2) == 0 {
                let position = random.below(content.chars().count());
                let (start, ch) = content.char_indices().nth(position).ok_or("position")?;
                let end = if random.below(2) == 0 {
                    start + ch.len_utf8()
                } else {
                    start
                };
                content.replace_range(start..end, random.pick(&MUTATIONS));
            }
            let chunk = [1, 2, 7, usize::MAX][random.below(4)];
            let wrap = |excess: &str| {
                format!("{SERVER_OPEN}<message {ENVELOPE}>{excess}{content}{SENTINEL}{CLOSE}")
            };
            let expected = outcomes(&wrap(""), false, chunk).await?;
            let excess = nest(MAX_ELEMENT_DEPTH, "");
            let actual = outcomes(&wrap(&excess), true, chunk).await?;
            assert_eq!(actual, expected, "{content}");
            totals[usize::from(expected.1)] += 1;
        }
        assert!(totals.iter().all(|total| *total > 500), "{totals:?}");
        Ok(())
    })
}
