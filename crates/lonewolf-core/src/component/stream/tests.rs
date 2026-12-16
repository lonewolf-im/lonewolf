// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::pin::pin;

use compio::runtime::Runtime;
use futures_util::poll;
use lonewolf_util::arena::GlobalChunkAllocator;
use lonewolf_xmpp::parser::MAX_ATTRIBUTES_PER_ELEMENT;

use super::*;
use crate::config::limits::{ByteRate, EventRate};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
type TestReader = ComponentReader<GlobalChunkAllocator, io::Cursor<Vec<u8>>>;

const HEADER: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept' to='muc.localhost'>";

fn success<T>(result: Result<T, ComponentError>) -> TestResult<T> {
    result.map_err(|error| format!("{error:?}").into())
}

async fn opened(limits: &ComponentLimits, stanzas: &str) -> TestResult<TestReader> {
    let mut reader = ComponentReader::new(
        io::Cursor::new(format!("{HEADER}{stanzas}").into_bytes()),
        limits,
        GlobalChunkAllocator,
        ComponentMetrics::new(1, 1),
    );
    success(reader.next_event().await)?;
    Ok(reader)
}

/// A stanza that exceeds a limit in its root tag, so the parser discards everything after it.
fn over_limit() -> String {
    let attributes: String = (0..=MAX_ATTRIBUTES_PER_ELEMENT)
        .map(|index| format!(" a{index}=''"))
        .collect();
    format!(
        "<message from='room@muc.localhost' to='alice@localhost'{attributes}><body>{}</body></message>",
        "x".repeat(4_096)
    )
}

#[test]
fn discarded_content_stays_under_the_byte_limit_and_the_byte_and_stanza_rates() -> TestResult {
    Runtime::new()?.block_on(async {
        let stanza = over_limit();
        let stanzas = stanza.repeat(2);

        let limits = ComponentLimits {
            max_stanza_bytes: NonZeroUsize::new(stanza.len() - 1).ok_or("size")?,
            ..Default::default()
        };
        let mut reader = opened(&limits, &stanzas).await?;
        success(reader.refuse_excess_per_stanza())?;
        assert!(matches!(
            reader.next_event().await,
            Err(ComponentError::Stream(
                StreamErrorCondition::PolicyViolation
            ))
        ));

        let limits = ComponentLimits {
            incoming_xml_per_connection: ByteRate {
                bytes_per_second: NonZeroUsize::MIN,
                burst_bytes: NonZeroUsize::new(HEADER.len() + stanza.len() / 2).ok_or("burst")?,
            },
            ..Default::default()
        };
        let mut reader = opened(&limits, &stanzas).await?;
        success(reader.refuse_excess_per_stanza())?;
        for _ in 0..3 {
            assert!(poll!(pin!(reader.next_event())).is_pending());
        }

        let limits = ComponentLimits {
            incoming_stanzas_per_connection: EventRate {
                per_second: NonZeroUsize::MIN,
                burst: NonZeroUsize::MIN,
            },
            ..Default::default()
        };
        let mut reader = opened(&limits, &stanzas).await?;
        success(reader.refuse_excess_per_stanza())?;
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
fn response_header_has_exact_bytes_and_escaped_domain() -> Result<(), ComponentError> {
    for domain in [None, Some("muc.localhost"), Some("a'&<>\"\n\r\t")] {
        let (xml, id) = response_header_xml(domain)?;
        assert_eq!(id.len(), 32);
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        );
        let suffix = match domain {
            None => "",
            Some("muc.localhost") => " from='muc.localhost'",
            Some(_) => " from='a&apos;&amp;&lt;>&quot;&#xA;&#xD;&#x9;'",
        };
        assert_eq!(
            xml,
            format!(
                "<?xml version='1.0'?><stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept' id='{id}'{suffix}>"
            )
        );
    }
    Ok(())
}

#[test]
fn parser_errors_keep_the_federation_stream_conditions() {
    for (error, condition) in [
        (
            ParseError::SizeLimitExceeded { limit: 10_000 },
            StreamErrorCondition::PolicyViolation,
        ),
        (
            ParseError::TooManyAttributes,
            StreamErrorCondition::PolicyViolation,
        ),
        (
            ParseError::InvalidNamespace,
            StreamErrorCondition::InvalidNamespace,
        ),
        (
            ParseError::BadNamespacePrefix,
            StreamErrorCondition::BadNamespacePrefix,
        ),
        (ParseError::InvalidXml, StreamErrorCondition::InvalidXml),
        (
            ParseError::NotWellFormed,
            StreamErrorCondition::NotWellFormed,
        ),
        (
            ParseError::RestrictedXml,
            StreamErrorCondition::RestrictedXml,
        ),
        (
            ParseError::UnsupportedEncoding,
            StreamErrorCondition::UnsupportedEncoding,
        ),
        (ParseError::UnexpectedEvent, StreamErrorCondition::BadFormat),
    ] {
        assert_eq!(
            ComponentError::from(error),
            ComponentError::Stream(condition)
        );
    }
}
