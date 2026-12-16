// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::pin::pin;
use std::task::{Context, Poll};
use std::time::Duration;

use compio::net::TcpListener;
use compio::runtime::Runtime;
use compio::time::timeout;
use futures_util::poll;
use lonewolf_util::arena::{AllocationError, ArenaError, GlobalChunkAllocator};
use lonewolf_xmpp::parser::{MAX_ATTRIBUTES_PER_ELEMENT, parse_element};
use lonewolf_xmpp::stanza::{BuildError, StanzaRejection};
use tokio::io::{AsyncWriteExt as _, BufReader};

use super::*;
use crate::xml_stream::{STREAM_FOOTER, stream_error_xml};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestReader = S2sReader<GlobalChunkAllocator, io::Cursor<Vec<u8>>>;
const HEADER: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' version='1.0' to='local.test' from='peer.test'>";

fn success<T>(result: Result<T, S2sError>) -> TestResult<T> {
    result.map_err(|error| format!("{error:?}").into())
}

fn limits() -> S2sReaderLimits {
    S2sReaderLimits {
        max_stanza_bytes: NonZeroUsize::new(16_384).unwrap_or(NonZeroUsize::MIN),
        stanzas: EventRate {
            per_second: NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
            burst: NonZeroUsize::new(100).unwrap_or(NonZeroUsize::MIN),
        },
        xml: ByteRate::default(),
    }
}

fn reader(xml: &str, limits: &S2sReaderLimits) -> TestReader {
    S2sReader::new(
        io::Cursor::new(xml.as_bytes().to_owned()),
        limits,
        GlobalChunkAllocator,
        None,
    )
}

async fn header(xml: &str) -> TestResult<(Parsed<Element, GlobalChunkAllocator>, String)> {
    let mut reader = reader(xml, &limits());
    let Some(StreamEvent::StreamStart {
        header,
        content_namespace,
        ..
    }) = success(reader.next_event().await)?
    else {
        return Err("expected stream header".into());
    };
    Ok((header, content_namespace))
}

async fn element(xml: &str) -> TestResult<Parsed<Element, GlobalChunkAllocator>> {
    Ok(parse_element(
        xml.as_bytes(),
        ParserConfig {
            max_stanza_bytes: limits().max_stanza_bytes,
            arena: ArenaConfig::default(),
        },
        GlobalChunkAllocator,
    )
    .await?)
}

#[test]
fn initial_headers_normalize_domains_and_accept_extra_namespaces() -> TestResult {
    Runtime::new()?.block_on(async {
        for (xml, to, from) in [
            (HEADER.to_owned(), "local.test", Some("peer.test")),
            (
                HEADER.replace("version='1.0'", "version='2.0'"),
                "local.test",
                Some("peer.test"),
            ),
            (
                HEADER.replace("version='1.0'", "version='12.3'"),
                "local.test",
                Some("peer.test"),
            ),
            (
                HEADER.replace("version='1.0'", "version='01.0'"),
                "local.test",
                Some("peer.test"),
            ),
            (
                HEADER.replace("version='1.0'", "version='999999999999999999999.0'"),
                "local.test",
                Some("peer.test"),
            ),
            (HEADER.replace("from='peer.test'", ""), "local.test", None),
            (
                HEADER.replace(
                    "version='1.0'",
                    "version='0001.009' xml:lang='en-US' xmlns:db='jabber:server:dialback'",
                ),
                "local.test",
                Some("peer.test"),
            ),
            (
                HEADER
                    .replace("local.test", "LOCAL.TEST")
                    .replace("peer.test", "PEER.TEST"),
                "local.test",
                Some("peer.test"),
            ),
            (
                HEADER.replace(" xmlns='jabber:server'", ""),
                "local.test",
                Some("peer.test"),
            ),
        ] {
            let (header, namespace) = header(&xml).await?;
            let result = validate_initial_header(&header, &namespace)
                .map_err(|error| format!("{error:?}"))?;
            assert_eq!(result.to.as_ref(), to);
            assert_eq!(result.from.as_deref(), from);
        }
        Ok(())
    })
}

#[test]
fn initial_headers_reject_namespace_version_language_and_nondomain_jids() -> TestResult {
    Runtime::new()?.block_on(async {
        for (xml, condition) in [
            (
                HEADER.replace("jabber:server", "jabber:client"),
                StreamErrorCondition::InvalidNamespace,
            ),
            (
                HEADER.replace("jabber:server", "urn:unknown"),
                StreamErrorCondition::InvalidNamespace,
            ),
            (
                HEADER.replace(" version='1.0'", ""),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='0.9'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='0000.009'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1.'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='.0'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1.a'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1.0.1'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='+1.0'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1.0' xml:lang='en_US'"),
                StreamErrorCondition::InvalidXml,
            ),
            (
                HEADER.replace(" to='local.test'", ""),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("local.test", ""),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("local.test", "user@local.test"),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("local.test", "local.test/resource"),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("peer.test", ""),
                StreamErrorCondition::InvalidFrom,
            ),
            (
                HEADER.replace("peer.test", "user@peer.test"),
                StreamErrorCondition::InvalidFrom,
            ),
            (
                HEADER.replace("peer.test", "peer.test/resource"),
                StreamErrorCondition::InvalidFrom,
            ),
        ] {
            let (header, namespace) = header(&xml).await?;
            assert_eq!(
                validate_initial_header(&header, &namespace),
                Err(condition),
                "{xml}"
            );
        }
        Ok(())
    })
}

#[test]
fn response_headers_allow_missing_from_and_validate_normalized_identity() -> TestResult {
    Runtime::new()?.block_on(async {
        for xml in [
            HEADER.to_owned(),
            HEADER.replace("peer.test", "PEER.TEST"),
            HEADER.replace(" from='peer.test'", ""),
        ] {
            let (header, namespace) = header(&xml).await?;
            assert_eq!(
                validate_response_header(&header, &namespace, "PEER.TEST"),
                Ok(())
            );
        }
        for (xml, condition) in [
            (
                HEADER.replace("peer.test", "other.test"),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("peer.test", "user@peer.test"),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("peer.test", "peer.test/resource"),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("peer.test", ""),
                StreamErrorCondition::HostUnknown,
            ),
            (
                HEADER.replace("jabber:server", "jabber:client"),
                StreamErrorCondition::InvalidNamespace,
            ),
            (
                HEADER.replace(" version='1.0'", ""),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='2.0'"),
                StreamErrorCondition::UnsupportedVersion,
            ),
            (
                HEADER.replace("version='1.0'", "version='1.0' xml:lang='?'"),
                StreamErrorCondition::InvalidXml,
            ),
        ] {
            let (header, namespace) = header(&xml).await?;
            assert_eq!(
                validate_response_header(&header, &namespace, "peer.test"),
                Err(condition)
            );
        }
        Ok(())
    })
}

#[test]
fn header_builders_escape_attributes_and_generate_fresh_lowercase_hex_ids() -> TestResult {
    Runtime::new()?.block_on(async {
        assert_eq!(initial_header_xml("local.test", "peer.test"), "<?xml version='1.0'?><stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' from='local.test' to='peer.test' version='1.0' xml:lang='en'>");
        let value = "a&<'\"\n\r\t>";
        let escaped = "a&amp;&lt;&apos;&quot;&#xA;&#xD;&#x9;>";
        assert_eq!(
            initial_header_xml(value, value),
            format!("{HEADER_PREFIX}{escaped}' to='{escaped}' version='1.0' xml:lang='en'>")
        );
        let mut ids = Vec::new();
        for to in [Some(value), None, Some("peer.test")] {
            let xml = success(response_header_xml(value, to))?;
            let (parsed, namespace) = header(&xml).await?;
            assert_eq!(namespace, SERVER_NAMESPACE);
            let view = parsed.value().resolve(parsed.arena())?;
            let id = view.attribute("id", "")?.ok_or("missing id")?;
            assert_eq!(id.len(), 32);
            assert!(
                id.bytes()
                    .all(|ch| ch.is_ascii_digit() || (b'a'..=b'f').contains(&ch))
            );
            assert!(!ids.iter().any(|previous| previous == id));
            ids.push(id.to_owned());
            assert_eq!(view.attribute("from", "")?, Some(value));
            assert_eq!(view.attribute("to", "")?, to);
            let to_xml = to
                .map(|to| {
                    let mut escaped = String::new();
                    escape_attribute(&mut escaped, to);
                    format!(" to='{escaped}'")
                })
                .unwrap_or_default();
            assert_eq!(
                xml,
                format!("{HEADER_PREFIX}{escaped}' id='{id}'{to_xml} version='1.0' xml:lang='en'>")
            );
        }
        Ok(())
    })
}

#[test]
fn rejection_headers_answer_with_the_lower_version_or_none() -> TestResult {
    Runtime::new()?.block_on(async {
        for (version_attribute, expected, wire_version) in [
            ("", ResponseVersion::Omitted, None),
            (" version='0.9'", ResponseVersion::ZeroMajor("9".into()), Some("0.9")),
            (" version='00.009'", ResponseVersion::ZeroMajor("9".into()), Some("0.9")),
            (" version='0.0'", ResponseVersion::ZeroMajor("0".into()), Some("0.0")),
            (" version='1.0'", ResponseVersion::Current, Some("1.0")),
            (" version='2.5'", ResponseVersion::Current, Some("1.0")),
            (" version='1.x'", ResponseVersion::Current, Some("1.0")),
        ] {
            let (parsed, _) = header(&format!(
                "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' to='local.test'{version_attribute}>"
            ))
            .await?;
            let version = response_version(&parsed);
            assert_eq!(version, expected, "{version_attribute}");
            let xml = success(rejection_header_xml("local.test", &version))?;
            let (response, _) = header(&xml).await?;
            let view = response.value().resolve(response.arena())?;
            assert_eq!(view.attribute("from", "")?, Some("local.test"));
            assert_eq!(view.attribute("to", "")?, None);
            assert_eq!(
                view.attribute("version", "")?,
                wire_version,
                "{version_attribute}"
            );
        }
        Ok(())
    })
}

#[test]
fn constants_and_negotiation_builders_emit_exact_xml() {
    assert_eq!(
        STARTTLS_REQUIRED_FEATURES,
        "<stream:features><starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'><required/></starttls></stream:features>"
    );
    assert_eq!(
        EXTERNAL_FEATURES,
        "<stream:features><mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms></stream:features>"
    );
    assert_eq!(EMPTY_FEATURES, "<stream:features/>");
    assert_eq!(
        STARTTLS,
        "<starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>"
    );
    assert_eq!(
        PROCEED,
        "<proceed xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>"
    );
    assert_eq!(
        TLS_FAILURE,
        "<failure xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>"
    );
    assert_eq!(
        SASL_SUCCESS,
        "<success xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>"
    );
    assert_eq!(
        EMPTY_CHALLENGE,
        "<challenge xmlns='urn:ietf:params:xml:ns:xmpp-sasl'/>"
    );
    assert_eq!(
        auth_external_xml("peer.test"),
        "<auth xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='EXTERNAL'>cGVlci50ZXN0</auth>"
    );
    assert_eq!(
        auth_external_xml(""),
        "<auth xmlns='urn:ietf:params:xml:ns:xmpp-sasl' mechanism='EXTERNAL'>=</auth>"
    );
    for (failure, name) in [
        (SaslFailure::Aborted, "aborted"),
        (SaslFailure::IncorrectEncoding, "incorrect-encoding"),
        (SaslFailure::InvalidAuthzid, "invalid-authzid"),
        (SaslFailure::InvalidMechanism, "invalid-mechanism"),
        (SaslFailure::MalformedRequest, "malformed-request"),
        (SaslFailure::NotAuthorized, "not-authorized"),
    ] {
        assert_eq!(
            sasl_failure_xml(failure),
            format!("<failure xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><{name}/></failure>")
        );
    }
}

#[test]
fn feature_parsing_selects_namespaces_and_exact_mechanism_text() -> TestResult {
    Runtime::new()?.block_on(async {
        for (body, expected) in [
            ("<starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'><required/></starttls>", Features { limits: None, bidi: false, starttls: true, external: false }),
            ("<mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms>", Features { limits: None, bidi: false, starttls: false, external: true }),
            ("<mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>SCRAM-SHA-256</mechanism><mechanism>EXTERNAL</mechanism></mechanisms>", Features { limits: None, bidi: false, starttls: false, external: true }),
            ("<bidi xmlns='urn:xmpp:features:bidi'/>", Features { starttls: false, external: false, bidi: true, limits: None }),
            ("<bidi xmlns='urn:xmpp:bidi'/>", Features::default()),
            ("<mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms><bidi xmlns='urn:xmpp:features:bidi'/>", Features { starttls: false, external: true, bidi: true, limits: None }),
            ("<dialback xmlns='urn:xmpp:features:dialback'/>", Features::default()),
            ("<starttls xmlns='urn:wrong'/><mechanisms xmlns='urn:wrong'><mechanism>EXTERNAL</mechanism></mechanisms>", Features::default()),
            ("<mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism> EXTERNAL</mechanism><mechanism>external</mechanism><mechanism xmlns='urn:wrong'>EXTERNAL</mechanism></mechanisms>", Features::default()),
            ("<starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'/><mechanisms xmlns='urn:ietf:params:xml:ns:xmpp-sasl'><mechanism>EXTERNAL</mechanism></mechanisms>", Features { limits: None, bidi: false, starttls: true, external: true }),
        ] {
            let parsed = element(&format!("<stream:features xmlns:stream='http://etherx.jabber.org/streams'>{body}</stream:features>")).await?;
            assert_eq!(parse_features(&parsed)?, expected);
        }
        Ok(())
    })
}

#[test]
fn external_auth_distinguishes_absent_empty_encoded_and_malformed_responses() -> TestResult {
    Runtime::new()?.block_on(async {
        for (body, mechanism, expected) in [
            ("", "EXTERNAL", Ok(Auth::NoInitialResponse)),
            ("=", "EXTERNAL", Ok(Auth::Response(Vec::new()))),
            (
                "cGVlci50ZXN0",
                "EXTERNAL",
                Ok(Auth::Response(b"peer.test".to_vec())),
            ),
            (
                "w6k=",
                "EXTERNAL",
                Ok(Auth::Response("é".as_bytes().to_vec())),
            ),
            ("?", "EXTERNAL", Err(SaslFailure::IncorrectEncoding)),
            ("=AAA", "EXTERNAL", Err(SaslFailure::IncorrectEncoding)),
            (
                "cGVlci50ZXN0=",
                "EXTERNAL",
                Err(SaslFailure::IncorrectEncoding),
            ),
            ("/w==", "EXTERNAL", Err(SaslFailure::MalformedRequest)),
            (
                "cGVlci50ZXN0",
                "external",
                Err(SaslFailure::InvalidMechanism),
            ),
            ("=", "SCRAM-SHA-256", Err(SaslFailure::InvalidMechanism)),
        ] {
            let parsed = element(&format!(
                "<auth xmlns='{SASL_NAMESPACE}' mechanism='{mechanism}'>{body}</auth>"
            ))
            .await?;
            assert_eq!(parse_auth(&parsed), expected);
        }
        assert_eq!(
            parse_auth(&element(&format!("<auth xmlns='{SASL_NAMESPACE}'/>")).await?),
            Err(SaslFailure::InvalidMechanism)
        );
        assert_eq!(
            parse_auth(
                &element(&format!(
                    "<auth xmlns='{SASL_NAMESPACE}' mechanism='EXTERNAL'/>"
                ))
                .await?
            ),
            Ok(Auth::NoInitialResponse)
        );
        Ok(())
    })
}

#[test]
fn reader_leaves_all_bytes_after_starttls_and_proceed_in_memory_pipe() -> TestResult {
    Runtime::new()?.block_on(async {
        for negotiation in [STARTTLS, PROCEED] {
            let (input, mut output) = tokio::io::duplex(4_096);
            let tail = b"\x16\x03\x03\0\x06\xff\0TLS!";
            output
                .write_all(format!("{HEADER}{negotiation}").as_bytes())
                .await?;
            output.write_all(tail).await?;
            let mut reader = S2sReader::new(
                BufReader::with_capacity(1, input),
                &limits(),
                GlobalChunkAllocator,
                None,
            );
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamStart { .. })
            ));
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::Element(_))
            ));
            let mut raw = success(reader.take_input().await)?.0.into_inner();
            let mut remaining = [0; 11];
            raw.read_exact(&mut remaining).await?;
            assert_eq!(&remaining, tail);
        }
        Ok(())
    })
}

#[test]
fn plain_tcp_reader_preserves_tls_record_bytes_in_raw_transport() -> TestResult {
    Runtime::new()?.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let client = TcpStream::connect(listener.local_addr()?).await?;
        let (input, _) = listener.accept().await?;
        let tail = b"\x16\x03\x03\0\x04TLS!";
        let mut xml = format!("{HEADER}{STARTTLS}").into_bytes();
        xml.extend_from_slice(tail);
        let compio::buf::BufResult(result, _) =
            compio::io::AsyncWriteExt::write_all(&mut &client, xml).await;
        result?;
        let mut reader = S2sReader::plain(input.clone(), &limits(), GlobalChunkAllocator, None);
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::Element(_))
        ));
        drop(success(reader.take_input().await)?);
        let compio::buf::BufResult(result, remaining) =
            compio::io::AsyncReadExt::read_exact(&mut &input, vec![0; tail.len()]).await;
        result?;
        assert_eq!(remaining.as_slice(), tail);
        Ok(())
    })
}

#[test]
fn reader_surfaces_peer_conditions_and_undefined_errors() -> TestResult {
    Runtime::new()?.block_on(async {
        for (body, condition) in [
            ("<host-unknown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/>", StreamErrorCondition::HostUnknown),
            ("", StreamErrorCondition::UndefinedCondition),
            ("<unknown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/>", StreamErrorCondition::UndefinedCondition),
            ("<text xmlns='urn:ietf:params:xml:ns:xmpp-streams'>private</text>", StreamErrorCondition::UndefinedCondition),
            ("<host-unknown xmlns='urn:ietf:params:xml:ns:xmpp-streams'/><conflict xmlns='urn:ietf:params:xml:ns:xmpp-streams'/>", StreamErrorCondition::UndefinedCondition),
        ] {
            let mut reader = reader(&format!("{HEADER}<stream:error>{body}</stream:error>"), &limits());
            assert!(matches!(success(reader.next_event().await)?, Some(StreamEvent::StreamStart { .. })));
            assert!(matches!(reader.next_event().await, Err(S2sError::PeerError(actual)) if actual == condition));
        }
        Ok(())
    })
}

#[test]
fn stanza_budget_charges_valid_and_rejected_stanzas_and_survives_cancellation() -> TestResult {
    Runtime::new()?.block_on(async {
        for stanza in [
            "<message from='peer.test' to='local.test'/>",
            "<iq type='unknown'/>",
        ] {
            let mut limits = limits();
            limits.stanzas = EventRate {
                per_second: NonZeroUsize::MIN,
                burst: NonZeroUsize::MIN,
            };
            let mut reader = reader(
                &format!(
                    "{HEADER}<message from='peer.test' to='local.test'/>{stanza}</stream:stream>"
                ),
                &limits,
            );
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamStart { .. })
            ));
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::Stanza(_))
            ));
            {
                let mut next = pin!(reader.next_event());
                assert!(poll!(next.as_mut()).is_pending());
            }
            let event = success(timeout(Duration::from_secs(5), reader.next_event()).await?)?;
            assert!(matches!(
                (stanza, event),
                (
                    "<message from='peer.test' to='local.test'/>",
                    Some(StreamEvent::Stanza(_))
                ) | ("<iq type='unknown'/>", Some(StreamEvent::RejectedStanza(_)))
            ));
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamEnd)
            ));
            assert!(success(reader.next_event().await)?.is_none());
        }
        Ok(())
    })
}

#[test]
fn negotiation_elements_and_whitespace_do_not_charge_stanza_budget() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.stanzas.burst = NonZeroUsize::MIN;
        let mut reader = reader(
            &format!("{HEADER} \r\n{STARTTLS}{PROCEED}{SASL_SUCCESS}<message from='peer.test' to='local.test'/></stream:stream>"),
            &limits,
        );
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        for _ in 0..3 {
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::Element(_))
            ));
        }
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamEnd)
        ));
        Ok(())
    })
}

#[test]
fn restart_retains_stanza_allowance_and_unread_bytes() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.stanzas = EventRate {
            per_second: NonZeroUsize::MIN,
            burst: NonZeroUsize::MIN,
        };
        let mut reader = reader(&format!("{HEADER}<message from='peer.test' to='local.test'/>{HEADER}<message from='peer.test' to='local.test'/>"), &limits);
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        success(reader.restart())?;
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        {
            let mut next = pin!(reader.next_event());
            assert!(poll!(next.as_mut()).is_pending());
        }
        assert!(matches!(
            success(timeout(Duration::from_secs(5), reader.next_event()).await?)?,
            Some(StreamEvent::Stanza(_))
        ));
        Ok(())
    })
}

#[test]
fn byte_budget_delays_xml_before_event_delivery() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.xml = ByteRate {
            bytes_per_second: NonZeroUsize::new(100).ok_or("rate")?,
            burst_bytes: NonZeroUsize::new(HEADER.len()).ok_or("burst")?,
        };
        let mut reader = reader(
            &format!("{HEADER}<message from='peer.test' to='local.test'/>"),
            &limits,
        );
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        {
            let mut next = pin!(reader.next_event());
            assert!(poll!(next.as_mut()).is_pending());
        }
        assert!(matches!(
            success(timeout(Duration::from_secs(5), reader.next_event()).await?)?,
            Some(StreamEvent::Stanza(_))
        ));
        Ok(())
    })
}

/// A stanza that exceeds a limit in its root tag, so the parser discards everything after it.
fn over_limit(content: &str) -> String {
    let attributes: String = (0..=MAX_ATTRIBUTES_PER_ELEMENT)
        .map(|index| format!(" a{index}=''"))
        .collect();
    format!("<message from='u@peer.test' to='v@local.test'{attributes}>{content}</message>")
}

#[test]
fn an_excess_ends_the_stream_before_authentication_and_refuses_one_stanza_after_it() -> TestResult {
    Runtime::new()?.block_on(async {
        let stanza = over_limit("<body>discarded</body>");
        for excess in [stanza.as_str(), &stanza.replace("message", "unknown")] {
            let mut reader = reader(&format!("{HEADER}{excess}"), &limits());
            success(reader.next_event().await)?;
            assert!(matches!(
                reader.next_event().await,
                Err(S2sError::Stream(StreamErrorCondition::PolicyViolation))
            ));
        }
        let mut reader = reader(
            &format!(
                "{HEADER}{HEADER}{stanza}<message from='peer.test' to='local.test'/>{}",
                stanza.replace("message", "unknown")
            ),
            &limits(),
        );
        success(reader.next_event().await)?;
        success(reader.restart())?;
        success(reader.next_event().await)?;
        let Some(StreamEvent::RejectedStanza(refused)) = success(reader.next_event().await)? else {
            return Err("expected a refused stanza".into());
        };
        let (refused, _) = refused.into_parts();
        assert_eq!(refused.reason(), StanzaRejection::PolicyViolation);
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        assert!(matches!(
            reader.next_event().await,
            Err(S2sError::Stream(StreamErrorCondition::PolicyViolation))
        ));
        Ok(())
    })
}

#[test]
fn discarded_content_stays_under_the_byte_limit_and_the_byte_and_stanza_rates() -> TestResult {
    Runtime::new()?.block_on(async {
        let stanza = over_limit(&format!("<body>{}</body>", "x".repeat(4_096)));
        let input = format!("{HEADER}{HEADER}{stanza}{stanza}");
        let discarding = async |limits: &S2sReaderLimits| -> TestResult<TestReader> {
            let mut reader = reader(&input, limits);
            success(reader.next_event().await)?;
            success(reader.restart())?;
            success(reader.next_event().await)?;
            Ok(reader)
        };

        let mut short = limits();
        short.max_stanza_bytes = NonZeroUsize::new(stanza.len() - 1).ok_or("size")?;
        assert!(matches!(
            discarding(&short).await?.next_event().await,
            Err(S2sError::Stream(StreamErrorCondition::PolicyViolation))
        ));

        let mut few_bytes = limits();
        few_bytes.xml = ByteRate {
            bytes_per_second: NonZeroUsize::MIN,
            burst_bytes: NonZeroUsize::new(input.len() - 2 * stanza.len() + stanza.len() / 2)
                .ok_or("burst")?,
        };
        let mut reader = discarding(&few_bytes).await?;
        for _ in 0..3 {
            assert!(poll!(pin!(reader.next_event())).is_pending());
        }

        let mut few_stanzas = limits();
        few_stanzas.max_stanza_bytes = NonZeroUsize::new(stanza.len()).ok_or("size")?;
        few_stanzas.stanzas = EventRate {
            per_second: NonZeroUsize::MIN,
            burst: NonZeroUsize::MIN,
        };
        let mut reader = discarding(&few_stanzas).await?;
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::RejectedStanza(_))
        ));
        for _ in 0..3 {
            assert!(poll!(pin!(reader.next_event())).is_pending());
        }
        Ok(())
    })
}

#[test]
fn take_input_abandons_pending_parse_and_token_wait_without_losing_trailing_bytes() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.stanzas = EventRate {
            per_second: NonZeroUsize::MIN,
            burst: NonZeroUsize::MIN,
        };
        let mut reader = reader(&format!("{HEADER}<message from='peer.test' to='local.test'/><message from='peer.test' to='local.test'/>trailing"), &limits);
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        {
            let mut next = pin!(reader.next_event());
            assert!(poll!(next.as_mut()).is_pending());
        }
        let mut input = success(reader.take_input().await)?.0;
        let mut remaining = Vec::new();
        input.read_to_end(&mut remaining).await?;
        assert_eq!(remaining, b"trailing");
        let (input, mut output) = tokio::io::duplex(4_096);
        output.write_all(HEADER.as_bytes()).await?;
        let mut reader = S2sReader::new(BufReader::new(input), &limits, GlobalChunkAllocator, None);
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        {
            let mut next = pin!(reader.next_event());
            assert!(poll!(next.as_mut()).is_pending());
        }
        let mut input = success(reader.take_input().await)?.0;
        output.write_all(b"remaining").await?;
        let mut remaining = [0; 9];
        input.read_exact(&mut remaining).await?;
        assert_eq!(&remaining, b"remaining");
        Ok(())
    })
}

#[test]
fn reader_maps_oversize_malformed_and_truncated_input() -> TestResult {
    Runtime::new()?.block_on(async {
        for (xml, size, expected) in [
            (
                format!("{HEADER}<message><body>too large</body></message>"),
                16,
                S2sError::Stream(StreamErrorCondition::PolicyViolation),
            ),
            (
                format!("{HEADER}<message></presence>"),
                1024,
                S2sError::Stream(StreamErrorCondition::NotWellFormed),
            ),
            (
                format!("{HEADER}<message>"),
                1024,
                S2sError::Stream(StreamErrorCondition::BadFormat),
            ),
        ] {
            let mut limits = limits();
            limits.max_stanza_bytes = NonZeroUsize::new(size).ok_or("size")?;
            let mut reader = reader(&xml, &limits);
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamStart { .. })
            ));
            assert!(matches!(reader.next_event().await, Err(actual) if actual == expected));
        }
        Ok(())
    })
}

#[test]
fn parse_and_io_errors_match_c2s_conditions_and_preserve_timeout() {
    for (error, expected) in [
        (
            ParseError::NotWellFormed,
            S2sError::Stream(StreamErrorCondition::NotWellFormed),
        ),
        (
            ParseError::UnboundNamespacePrefix,
            S2sError::Stream(StreamErrorCondition::NotWellFormed),
        ),
        (
            ParseError::RestrictedXml,
            S2sError::Stream(StreamErrorCondition::RestrictedXml),
        ),
        (
            ParseError::UnsupportedEncoding,
            S2sError::Stream(StreamErrorCondition::UnsupportedEncoding),
        ),
        (
            ParseError::InvalidNamespace,
            S2sError::Stream(StreamErrorCondition::InvalidNamespace),
        ),
        (
            ParseError::BadNamespacePrefix,
            S2sError::Stream(StreamErrorCondition::BadNamespacePrefix),
        ),
        (
            ParseError::InvalidXml,
            S2sError::Stream(StreamErrorCondition::InvalidXml),
        ),
        (
            ParseError::UnexpectedEvent,
            S2sError::Stream(StreamErrorCondition::BadFormat),
        ),
        (
            ParseError::UnexpectedEof,
            S2sError::Stream(StreamErrorCondition::BadFormat),
        ),
        (
            ParseError::ParserFailed,
            S2sError::Stream(StreamErrorCondition::BadFormat),
        ),
        (
            ParseError::TooManyAttributes,
            S2sError::Stream(StreamErrorCondition::PolicyViolation),
        ),
        (
            ParseError::Build(BuildError::InvalidText),
            S2sError::Stream(StreamErrorCondition::BadFormat),
        ),
        (
            ParseError::Build(BuildError::TreeLimitExceeded),
            S2sError::Stream(StreamErrorCondition::PolicyViolation),
        ),
        (
            ParseError::Build(BuildError::Allocation(ArenaError::ArenaLimitExceeded)),
            S2sError::Stream(StreamErrorCondition::PolicyViolation),
        ),
        (
            ParseError::Build(BuildError::Allocation(ArenaError::Allocation(
                AllocationError::Exhausted,
            ))),
            S2sError::Internal,
        ),
        (
            ParseError::from(quick_xml::Error::from(io::Error::from(
                io::ErrorKind::TimedOut,
            ))),
            S2sError::Timeout,
        ),
        (
            ParseError::from(quick_xml::Error::from(io::Error::from(
                io::ErrorKind::BrokenPipe,
            ))),
            S2sError::Io,
        ),
    ] {
        assert_eq!(S2sError::from(error), expected);
    }
    assert_eq!(
        S2sError::from(io::Error::from(io::ErrorKind::TimedOut)),
        S2sError::Timeout
    );
    assert_eq!(
        S2sError::from(io::Error::from(io::ErrorKind::ConnectionReset)),
        S2sError::Io
    );
}

#[derive(Clone, Default)]
struct Output(Rc<std::cell::RefCell<Vec<u8>>>);

impl AsyncWrite for Output {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.borrow_mut().extend_from_slice(bytes);
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[test]
fn writer_buffers_stanzas_and_flushes_send_and_one_footer() -> TestResult {
    Runtime::new()?.block_on(async {
        let output = Output::default();
        let mut writer = S2sWriter::new(output.clone());
        success(writer.send(EMPTY_FEATURES).await)?;
        assert_eq!(output.0.borrow().as_slice(), EMPTY_FEATURES.as_bytes());
        let mut input = reader(
            &format!("{HEADER}<message from='peer.test' to='local.test'><body>hello</body></message>"),
            &limits(),
        );
        assert!(matches!(
            success(input.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let Some(StreamEvent::Stanza(parsed)) = success(input.next_event().await)? else {
            return Err("stanza".into());
        };
        let stanza = parsed.value().resolve(parsed.arena())?;
        success(writer.write_stanza(&stanza).await)?;
        assert_eq!(output.0.borrow().as_slice(), EMPTY_FEATURES.as_bytes());
        success(writer.flush().await)?;
        assert_eq!(
            output.0.borrow().as_slice(),
            br#"<stream:features/><message xmlns:stream="http://etherx.jabber.org/streams" xmlns="jabber:server" from="peer.test" to="local.test"><body>hello</body></message>"#
        );
        for condition in [None, Some(StreamErrorCondition::HostUnknown)] {
            let output = Output::default();
            let mut writer = S2sWriter::opened(output.clone());
            success(writer.close(condition).await)?;
            let expected = condition
                .map(stream_error_xml)
                .unwrap_or_else(|| STREAM_FOOTER.to_owned());
            assert_eq!(output.0.borrow().as_slice(), expected.as_bytes());
        }
        Ok(())
    })
}

fn metric_body(metrics: &Arc<S2sMetrics>) -> TestResult<String> {
    let mut registry = prometheus_client::registry::Registry::default();
    metrics.register(registry.sub_registry_with_prefix("lonewolf"));
    let mut body = String::new();
    prometheus_client::encoding::text::encode(&mut body, &registry)?;
    Ok(body)
}

#[test]
fn transfer_preserves_exhausted_xml_allowance_observer_and_reported_wait() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.xml = ByteRate {
            bytes_per_second: NonZeroUsize::MIN,
            burst_bytes: NonZeroUsize::new(HEADER.len()).ok_or("burst")?,
        };
        let metrics = S2sMetrics::new(1);
        let mut before = S2sReader::new(
            io::Cursor::new(HEADER.as_bytes().to_vec()),
            &limits,
            GlobalChunkAllocator,
            Some(Arc::clone(&metrics)),
        );
        assert!(matches!(
            success(before.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        let (_, state) = success(before.take_input().await)?;
        let mut after = S2sReader::from_state(
            io::Cursor::new(HEADER.as_bytes().to_vec()),
            state,
            GlobalChunkAllocator,
        );
        for _ in 0..3 {
            assert!(poll!(pin!(after.next_event())).is_pending());
        }
        let body = metric_body(&metrics)?;
        assert!(
            body.contains(
                "lonewolf_s2s_rate_limited_total{limit=\"incoming_xml_per_connection\"} 1\n"
            ),
            "{body}"
        );
        let (_, state) = success(after.take_input().await)?;
        let mut again = S2sReader::from_state(
            io::Cursor::new(HEADER.as_bytes().to_vec()),
            state,
            GlobalChunkAllocator,
        );
        for _ in 0..3 {
            assert!(poll!(pin!(again.next_event())).is_pending());
        }
        assert_eq!(metric_body(&metrics)?, body);
        Ok(())
    })
}

#[test]
fn transfer_preserves_stanza_budget_and_counts_one_wait_per_stanza() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.stanzas = EventRate {
            per_second: NonZeroUsize::MIN,
            burst: NonZeroUsize::MIN,
        };
        let metrics = S2sMetrics::new(1);
        let input = format!("{HEADER}<message from='peer.test' to='local.test'/>").into_bytes();
        let mut before = S2sReader::new(
            io::Cursor::new(input.clone()),
            &limits,
            GlobalChunkAllocator,
            Some(Arc::clone(&metrics)),
        );
        success(before.next_event().await)?;
        assert!(matches!(
            success(before.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        let (_, state) = success(before.take_input().await)?;
        assert_eq!(state.limiter.available(), 0);
        let mut after = S2sReader::from_state(io::Cursor::new(input), state, GlobalChunkAllocator);
        assert!(matches!(
            success(after.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        for _ in 0..3 {
            assert!(poll!(pin!(after.next_event())).is_pending());
        }
        let body = metric_body(&metrics)?;
        assert!(
            body.contains(
                "lonewolf_s2s_rate_limited_total{limit=\"incoming_stanzas_per_connection\"} 1\n"
            ),
            "{body}"
        );
        Ok(())
    })
}

#[test]
fn restart_preserves_xml_budget_and_transport_pending_does_not_count() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut limits = limits();
        limits.xml = ByteRate {
            bytes_per_second: NonZeroUsize::MIN,
            burst_bytes: NonZeroUsize::new(HEADER.len()).ok_or("burst")?,
        };
        let metrics = S2sMetrics::new(1);
        let (input, mut output) = tokio::io::duplex(4096);
        let mut reader = S2sReader::new(
            BufReader::new(input),
            &limits,
            GlobalChunkAllocator,
            Some(Arc::clone(&metrics)),
        );
        for _ in 0..3 {
            assert!(poll!(pin!(reader.next_event())).is_pending());
        }
        assert!(!metric_body(&metrics)?.contains("lonewolf_s2s_rate_limited_total{"));
        output.write_all(HEADER.as_bytes()).await?;
        assert!(matches!(
            success(reader.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        success(reader.restart())?;
        output.write_all(HEADER.as_bytes()).await?;
        for _ in 0..3 {
            assert!(poll!(pin!(reader.next_event())).is_pending());
        }
        let body = metric_body(&metrics)?;
        assert!(
            body.contains(
                "lonewolf_s2s_rate_limited_total{limit=\"incoming_xml_per_connection\"} 1\n"
            ),
            "{body}"
        );
        Ok(())
    })
}

#[test]
fn transport_end_preserves_buffered_bytes_rejects_io_errors_and_is_terminal_on_cancellation()
-> TestResult {
    use std::cell::Cell;
    use std::rc::Rc;
    use tokio::io::{AsyncRead, ReadBuf};

    struct Input {
        bytes: io::Cursor<Vec<u8>>,
        tail: Option<io::ErrorKind>,
        pending: bool,
        polls: Rc<Cell<usize>>,
        dropped: Rc<Cell<bool>>,
    }
    impl AsyncRead for Input {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buffer: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let position = self.bytes.position() as usize;
            if position < self.bytes.get_ref().len() {
                let count = buffer
                    .remaining()
                    .min(self.bytes.get_ref().len() - position);
                buffer.put_slice(&self.bytes.get_ref()[position..position + count]);
                self.bytes.set_position((position + count) as u64);
                return Poll::Ready(Ok(()));
            }
            assert!(buffer.remaining() > 0);
            self.polls.set(self.polls.get() + 1);
            if self.pending {
                Poll::Pending
            } else if let Some(kind) = self.tail {
                Poll::Ready(Err(io::Error::from(kind)))
            } else {
                Poll::Ready(Ok(()))
            }
        }
    }
    impl Drop for Input {
        fn drop(&mut self) {
            self.dropped.set(true);
        }
    }

    Runtime::new()?.block_on(async {
        for (suffix, error, pending) in [
            ("", None, false),
            ("x", None, false),
            ("", Some(io::ErrorKind::ConnectionReset), false),
            ("", Some(io::ErrorKind::UnexpectedEof), false),
            ("", Some(io::ErrorKind::BrokenPipe), false),
            ("", None, true),
        ] {
            let polls = Rc::new(Cell::new(0));
            let dropped = Rc::new(Cell::new(false));
            let input = Input {
                bytes: io::Cursor::new(format!("{HEADER}</stream:stream>{suffix}").into_bytes()),
                tail: error,
                pending,
                polls: Rc::clone(&polls),
                dropped: Rc::clone(&dropped),
            };
            let mut reader =
                S2sReader::new(BufReader::new(input), &limits(), GlobalChunkAllocator, None);
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamStart { .. })
            ));
            assert!(matches!(
                success(reader.next_event().await)?,
                Some(StreamEvent::StreamEnd)
            ));
            if pending {
                {
                    let mut ending = pin!(reader.read_transport_end());
                    assert!(poll!(ending.as_mut()).is_pending());
                    assert!(!dropped.get());
                }
            } else if error.is_some() || !suffix.is_empty() {
                assert!(matches!(
                    reader.read_transport_end().await,
                    Err(S2sError::Io)
                ));
            } else {
                success(reader.read_transport_end().await)?;
            }
            assert_eq!(polls.get(), usize::from(suffix.is_empty()));
            assert!(dropped.get());
            assert!(matches!(reader.next_event().await, Err(S2sError::Internal)));
        }
        Ok(())
    })
}

#[test]
fn peer_limits_are_writer_local_and_control_elements_are_preflighted() -> TestResult {
    Runtime::new()?.block_on(async {
        use super::limits::StreamLimits;
        let output = Output::default();
        let mut writer = S2sWriter::new(output.clone());
        assert_eq!(writer.peer_limits(), StreamLimits::default());
        writer.update_peer_limits(Some(StreamLimits {
            max_bytes: Some(4),
            idle_seconds: Some(0),
        }));
        success(writer.send("<x/>").await)?;
        assert_eq!(output.0.borrow().as_slice(), b"<x/>");
        writer.update_peer_limits(None);
        assert!(matches!(
            writer.send("<xx/>").await,
            Err(S2sError::Stream(StreamErrorCondition::PolicyViolation))
        ));
        assert_eq!(output.0.borrow().as_slice(), b"<x/>");
        writer.update_peer_limits(Some(StreamLimits {
            max_bytes: Some(0),
            idle_seconds: None,
        }));
        assert!(matches!(
            writer.send("<x/>").await,
            Err(S2sError::Stream(StreamErrorCondition::PolicyViolation))
        ));
        success(writer.send_header(HEADER).await)?;
        success(
            writer
                .close(Some(StreamErrorCondition::PolicyViolation))
                .await,
        )?;
        assert!(std::str::from_utf8(&output.0.borrow())?.ends_with("</stream:stream>"));
        let fresh = S2sWriter::new(Output::default());
        assert_eq!(fresh.peer_limits(), StreamLimits::default());
        writer.update_peer_limits(Some(StreamLimits::default()));
        assert_eq!(writer.peer_limits(), fresh.peer_limits());
        Ok(())
    })
}

#[test]
fn size_preflight_matches_serializer_with_escaping_unicode_and_namespaces() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut input = reader(&format!("{HEADER}<message from='a@peer.test/r' to='b@local.test/r'><x:payload xmlns:x='urn:payload' x:a='&amp;&quot;'>é&amp;&lt;🙂</x:payload></message>"), &limits());
        assert!(matches!(success(input.next_event().await)?, Some(StreamEvent::StreamStart { .. })));
        let Some(StreamEvent::Stanza(parsed)) = success(input.next_event().await)? else { return Err("stanza".into()); };
        let source = parsed.value().resolve(parsed.arena())?;
        let mut arena = Arena::try_new(Default::default())?;
        let scoped = source.rescope_in(lonewolf_xmpp::stanza::StanzaNamespace::Server, &mut arena)?;
        let view = scoped.resolve(&arena)?;
        let mut actual = Vec::new();
        view.write_xml_async(&mut actual).await.map_err(|e| format!("{e:?}"))?;
        let length: u32 = actual.len().try_into()?;
        assert!(success(super::limits::stanza_fits(&view, length).await)?);
        assert!(!success(super::limits::stanza_fits(&view, length - 1).await)?);
        assert!(!success(super::limits::stanza_fits(&view, 0).await)?);
        let xml = std::str::from_utf8(&actual)?;
        assert!(xml.contains("urn:payload") && xml.contains("&amp;") && xml.contains("🙂"));
        Ok(())
    })
}

#[test]
fn restart_distinguishes_pending_extracted_and_ready_failed_parsers() -> TestResult {
    Runtime::new()?.block_on(async {
        let (input, mut output) = tokio::io::duplex(4_096);
        output.write_all(HEADER.as_bytes()).await?;
        let mut pending =
            S2sReader::new(BufReader::new(input), &limits(), GlobalChunkAllocator, None);
        assert!(matches!(
            success(pending.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        {
            let mut next = pin!(pending.next_event());
            assert!(poll!(next.as_mut()).is_pending());
        }
        assert!(matches!(pending.restart(), Err(S2sError::Internal)));
        output
            .write_all(b"<message from='peer.test' to='local.test'/>")
            .await?;
        assert!(matches!(
            success(pending.next_event().await)?,
            Some(StreamEvent::Stanza(_))
        ));
        drop(success(pending.take_input().await)?);
        assert!(matches!(pending.restart(), Err(S2sError::Internal)));
        assert!(matches!(
            pending.take_input().await,
            Err(S2sError::Internal)
        ));

        let mut failed = reader(&format!("{HEADER}<message></presence>"), &limits());
        assert!(matches!(
            success(failed.next_event().await)?,
            Some(StreamEvent::StreamStart { .. })
        ));
        assert!(failed.next_event().await.is_err());
        assert!(matches!(
            failed.restart(),
            Err(S2sError::Stream(StreamErrorCondition::BadFormat))
        ));
        drop(success(failed.take_input().await)?);
        assert!(matches!(failed.restart(), Err(S2sError::Internal)));
        Ok(())
    })
}

#[cfg(feature = "test-support")]
#[test]
fn transport_end_receipt_requires_consumed_eof_and_cannot_repeat() -> TestResult {
    use crate::s2s::metrics::Direction;
    use tokio::io::{AsyncRead, ReadBuf};

    struct Input {
        bytes: io::Cursor<Vec<u8>>,
        tail: usize,
    }
    impl AsyncRead for Input {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            output: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            if self.bytes.position() < self.bytes.get_ref().len() as u64 {
                return Pin::new(&mut self.bytes).poll_read(cx, output);
            }
            match self.tail {
                0 => Poll::Ready(Ok(())),
                1 => {
                    output.put_slice(b"x");
                    Poll::Ready(Ok(()))
                }
                2 => Poll::Ready(Err(io::ErrorKind::ConnectionReset.into())),
                _ => Poll::Pending,
            }
        }
    }
    Runtime::new()?.block_on(async {
        for direction in [Direction::Inbound, Direction::Outbound] {
            for tail in 0..4 {
                let metrics = S2sMetrics::new(1);
                let mut reader = S2sReader::new(
                    BufReader::new(Input {
                        bytes: io::Cursor::new(format!("{HEADER}</stream:stream>").into_bytes()),
                        tail,
                    }),
                    &limits(),
                    GlobalChunkAllocator,
                    Some(Arc::clone(&metrics)),
                )
                .with_transport_direction(direction);
                assert!(matches!(
                    success(reader.next_event().await)?,
                    Some(StreamEvent::StreamStart { .. })
                ));
                assert!(matches!(
                    success(reader.next_event().await)?,
                    Some(StreamEvent::StreamEnd)
                ));
                if tail == 3 {
                    assert!(poll!(pin!(reader.read_transport_end())).is_pending());
                } else if tail == 0 {
                    success(reader.read_transport_end().await)?;
                } else {
                    assert!(matches!(
                        reader.read_transport_end().await,
                        Err(S2sError::Io)
                    ));
                }
                let mut expected = [0; 2];
                expected[direction as usize] = u64::from(tail == 0);
                assert_eq!(metrics.shutdown_state().transport_ends, expected);
                assert!(matches!(
                    reader.read_transport_end().await,
                    Err(S2sError::Internal)
                ));
                assert_eq!(metrics.shutdown_state().transport_ends, expected);
            }
        }
        Ok(())
    })
}
