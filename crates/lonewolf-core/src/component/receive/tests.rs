// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use compio::runtime::Runtime;
use lonewolf_storage::RedbStorage;
use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::parser::MAX_STANZA_ELEMENTS;
use prometheus_client::registry::Registry;

use super::*;
use crate::component::credentials;
use crate::component::registry::{ComponentLink, ComponentRegistry};
use crate::component::stream::ComponentReader;
use crate::config::{ComponentLimits, Config};
use crate::delivery::WorkGroup;
use crate::hosts::Hosts;
use crate::router::{Router, local::LocalRouter};
use crate::stages::ingress::peer::refusal;
use crate::test_allocator::FailingOnce;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const DOMAIN: &str = "muc.localhost";
const HEADER: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:component:accept'>";

struct Fixture<A: ChunkAllocator = GlobalChunkAllocator> {
    context: Context<A>,
    link: ComponentLink<A>,
    metrics: Arc<ComponentMetrics>,
    limits: ComponentLimits,
    _directory: tempfile::TempDir,
}

impl<A: ChunkAllocator + Clone + 'static> Fixture<A> {
    fn new(allocator: A) -> TestResult<Self> {
        let config = Config::default();
        let components =
            toml::from_str("[domains.'muc.localhost']\nsecret='component-test-secret-0001'")?;
        let metrics = ComponentMetrics::new(1, 1);
        let registry = ComponentRegistry::new(
            &components,
            credentials::load(&components)?,
            &config.limits.components,
            Arc::clone(&metrics),
        );
        let link = registry.attach(DOMAIN).map_err(|_| "attachment")?;
        let router = Router::new(
            Hosts::new(&config.hosts, None)?,
            LocalRouter::new(allocator.clone()),
        );
        let directory = tempfile::tempdir()?;
        Ok(Self {
            context: Context {
                router: router.handle(),
                storage: RedbStorage::open(directory.path().join("state.redb"))?,
                allocator,
                work: WorkGroup::new().handle(),
                connection_id: link.id(),
                registry,
            },
            link,
            metrics,
            limits: config.limits.components,
            _directory: directory,
        })
    }

    async fn event(&self, xml: &str) -> TestResult<StreamEvent<A>> {
        let mut reader = ComponentReader::new(
            Cursor::new(format!("{HEADER}{xml}").into_bytes()),
            &self.limits,
            self.context.allocator.clone(),
            Arc::clone(&self.metrics),
        );
        assert!(matches!(
            reader
                .next_event()
                .await
                .map_err(|error| format!("{error:?}"))?,
            Some(StreamEvent::StreamStart { .. })
        ));
        reader
            .refuse_excess_per_stanza()
            .map_err(|error| format!("{error:?}"))?;
        reader
            .next_event()
            .await
            .map_err(|error| format!("{error:?}"))?
            .ok_or_else(|| "missing component event".into())
    }

    /// Returns the result and whether the stanza reached delivery.
    async fn process(&self, event: StreamEvent<A>) -> (Result<(), StreamErrorCondition>, bool) {
        let mut delivered = false;
        let result = process(event, DOMAIN, &self.metrics, &self.context, async |_| {
            delivered = true;
            Ok(())
        })
        .await;
        (result, delivered)
    }

    async fn refused(&mut self, xml: &str) -> TestResult<Option<String>> {
        let event = self.event(xml).await?;
        assert_eq!(self.process(event).await, (Ok(()), false), "{xml:.120}");
        self.link
            .try_next()
            .map(|reply| {
                let mut xml = String::new();
                reply.resolve()?.write_xml(&mut xml)?;
                Ok(xml)
            })
            .transpose()
    }

    fn render(&self) -> Result<String, std::fmt::Error> {
        let mut registry = Registry::default();
        self.metrics
            .register(registry.sub_registry_with_prefix("lonewolf"));
        let mut output = String::new();
        prometheus_client::encoding::text::encode(&mut output, &registry)?;
        Ok(output)
    }
}

const REFUSED_CHILDREN: [&str; 4] = [
    "<error xmlns='jabber:client'/>",
    "<error xmlns='jabber:server'/>",
    "<subject xmlns='jabber:server'>news</subject>",
    "<x xmlns='jabber:server'/>",
];

const BAD_REQUEST: &str = "<error type=\"modify\"><bad-request xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request has an invalid structure or value. Check the request format.</text></error>";

fn error(kind: &str, from: &str, content: &str) -> String {
    format!(
        "<{kind} xmlns=\"jabber:client\" from=\"{from}\" to=\"room@muc.localhost/a\" id=\"refused\" type=\"error\" xml:lang=\"es\">{content}</{kind}>"
    )
}

#[test]
fn validation_checks_namespace_then_required_addresses_then_sender_domain() -> TestResult {
    let mut arena = Arena::try_new_in(Default::default(), GlobalChunkAllocator)?;
    let from = Jid::parse_in("room@muc.localhost/a", &mut arena)?;
    let foreign = Jid::parse_in("room@other.localhost/a", &mut arena)?;
    let from = from.resolve(&arena)?;
    let foreign = foreign.resolve(&arena)?;
    for namespace in [StanzaNamespace::Client, StanzaNamespace::Server] {
        assert_eq!(
            validate(namespace, None, true, "muc.localhost"),
            Err(StreamErrorCondition::InvalidNamespace)
        );
    }
    for from in [None, Some(from), Some(foreign)] {
        assert_eq!(
            validate(
                StanzaNamespace::ComponentAccept,
                from,
                true,
                "muc.localhost"
            ),
            Err(StreamErrorCondition::ImproperAddressing)
        );
    }
    assert_eq!(
        validate(
            StanzaNamespace::ComponentAccept,
            Some(foreign),
            false,
            "muc.localhost"
        ),
        Err(StreamErrorCondition::InvalidFrom)
    );
    for from in [None, Some(from)] {
        assert_eq!(
            validate(
                StanzaNamespace::ComponentAccept,
                from,
                false,
                "muc.localhost"
            ),
            Ok(())
        );
    }
    Ok(())
}

#[test]
fn violation_outcomes_preserve_parser_conditions_as_protocol_errors() {
    for (condition, expected) in [
        (
            StreamErrorCondition::ImproperAddressing,
            StreamClose::ImproperAddressing,
        ),
        (StreamErrorCondition::InvalidFrom, StreamClose::InvalidFrom),
        (
            StreamErrorCondition::InvalidNamespace,
            StreamClose::InvalidNamespace,
        ),
        (
            StreamErrorCondition::UnsupportedStanzaType,
            StreamClose::UnsupportedStanzaType,
        ),
        (
            StreamErrorCondition::InternalServerError,
            StreamClose::InternalError,
        ),
        (
            StreamErrorCondition::PolicyViolation,
            StreamClose::ProtocolError,
        ),
        (
            StreamErrorCondition::NotWellFormed,
            StreamClose::ProtocolError,
        ),
        (
            StreamErrorCondition::RestrictedXml,
            StreamClose::ProtocolError,
        ),
        (StreamErrorCondition::BadFormat, StreamClose::ProtocolError),
        (StreamErrorCondition::InvalidXml, StreamClose::ProtocolError),
        (
            StreamErrorCondition::BadNamespacePrefix,
            StreamClose::ProtocolError,
        ),
        (
            StreamErrorCondition::UnsupportedEncoding,
            StreamClose::ProtocolError,
        ),
    ] {
        assert_eq!(violation_close(condition).as_str(), expected.as_str());
    }
}

#[test]
fn stanzas_with_children_in_another_stanza_namespace_are_counted_and_refused_without_delivery()
-> TestResult {
    Runtime::new()?.block_on(async {
        for (kind, stanza_type, replies) in [
            ("message", "", true),
            ("message", "type='chat'", true),
            ("message", "type='groupchat'", true),
            ("presence", "", false),
            ("presence", "type='subscribe'", false),
            ("iq", "type='get'", true),
            ("iq", "type='set'", true),
            ("iq", "type='result'", false),
        ] {
            for child in REFUSED_CHILDREN {
                let mut fixture = Fixture::new(GlobalChunkAllocator)?;
                let reply = fixture
                    .refused(&format!(
                        "<{kind} from='room@muc.localhost/a' to='alice@localhost/desk' id='refused' xml:lang='es' {stanza_type}>{child}</{kind}>"
                    ))
                    .await?;
                assert_eq!(
                    reply,
                    replies.then(|| error(kind, "alice@localhost/desk", BAD_REQUEST)),
                    "{kind} {stanza_type} {child}"
                );
                let sample =
                    format!("lonewolf_component_stanzas_received_total{{kind=\"{kind}\"}} 1");
                assert!(fixture.render()?.lines().any(|line| line == sample));
            }
        }
        Ok(())
    })
}

#[test]
fn error_stanzas_with_children_in_another_stanza_namespace_are_dropped_without_a_reply()
-> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(GlobalChunkAllocator)?;
        for kind in ["message", "presence", "iq"] {
            for child in REFUSED_CHILDREN {
                let reply = fixture
                    .refused(&format!(
                        "<{kind} from='room@muc.localhost/a' to='alice@localhost/desk' id='refused' type='error'>{child}<error type='cancel'/></{kind}>"
                    ))
                    .await?;
                assert_eq!(reply, None, "{kind} {child}");
            }
        }
        Ok(())
    })
}

#[test]
fn stanzas_over_a_limit_are_counted_once_and_refused_without_delivery() -> TestResult {
    Runtime::new()?.block_on(async {
        for (kind, stanza_type, replies) in refusal::test_support::REFUSED_TYPES {
            for (excess, attributes, content) in refusal::test_support::excesses() {
                let mut fixture = Fixture::new(GlobalChunkAllocator)?;
                let reply = fixture
                    .refused(&format!(
                        "<{kind} from='room@muc.localhost/a' to='alice@localhost/desk' id='refused' xml:lang='es' {stanza_type}{attributes}>{content}</{kind}>"
                    ))
                    .await?;
                assert_eq!(
                    reply,
                    replies.then(|| error(kind, "alice@localhost/desk", refusal::test_support::POLICY_VIOLATION)),
                    "{kind} {stanza_type} {excess}"
                );
                let sample =
                    format!("lonewolf_component_stanzas_received_total{{kind=\"{kind}\"}} 1");
                assert!(fixture.render()?.lines().any(|line| line == sample));
            }
        }
        Ok(())
    })
}

#[test]
fn every_accepted_stanza_leaves_room_for_a_copy_with_an_error() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(GlobalChunkAllocator)?;
        refusal::test_support::assert_accepted_stanzas_can_be_copied(async |content| {
            let event = fixture
                .event(&format!(
                    "<iq type='get' from='room@muc.localhost/a' to='alice@localhost/desk' id='q'>{content}</iq>"
                ))
                .await?;
            let mut copied = None;
            let result = process(
                event,
                "muc.localhost",
                &fixture.metrics,
                &fixture.context,
                async |stanza| {
                    copied = Some(refusal::test_support::copy_with_an_error(&stanza));
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            TestResult::Ok(copied)
        })
        .await
    })
}

#[test]
fn a_stanza_is_accepted_up_to_the_element_limit() -> TestResult {
    Runtime::new()?.block_on(async {
        let fixture = Fixture::new(GlobalChunkAllocator)?;
        for (elements, accepted) in [
            (MAX_STANZA_ELEMENTS, true),
            (MAX_STANZA_ELEMENTS + 1, false),
        ] {
            let event = fixture
                .event(&format!(
                    "<message from='room@muc.localhost/a' to='alice@localhost/desk'>{}</message>",
                    refusal::test_support::counted(elements, "")
                ))
                .await?;
            assert_eq!(
                fixture.process(event).await,
                (Ok(()), accepted),
                "{elements}"
            );
        }
        Ok(())
    })
}

#[test]
fn stanzas_with_an_invalid_address_are_refused_from_the_default_host_or_dropped() -> TestResult {
    Runtime::new()?.block_on(async {
        for (kind, stanza_type, replies) in refusal::test_support::REFUSED_TYPES {
            for (excess, attributes, content) in refusal::test_support::excesses()
                .into_iter()
                .chain([("none", String::new(), String::new())])
            {
                for (from, to, valid_from) in [
                    ("room@muc.localhost/a", "\u{2665}@localhost", true),
                    ("\u{2665}@muc.localhost", "alice@localhost/desk", false),
                    ("\u{2665}@muc.localhost", "\u{2665}@localhost", false),
                ] {
                    let mut fixture = Fixture::new(GlobalChunkAllocator)?;
                    let reply = fixture
                        .refused(&format!(
                            "<{kind} from='{from}' to='{to}' id='refused' xml:lang='es' {stanza_type}{attributes}>{content}</{kind}>"
                        ))
                        .await?;
                    assert_eq!(
                        reply,
                        (replies && valid_from).then(|| error(kind, "localhost", refusal::test_support::JID_MALFORMED)),
                        "{kind} {stanza_type} {excess} from {from} to {to}"
                    );
                    let sample =
                        format!("lonewolf_component_stanzas_received_total{{kind=\"{kind}\"}} 1");
                    assert!(fixture.render()?.lines().any(|line| line == sample));
                }
            }
        }
        Ok(())
    })
}

#[test]
fn address_violations_end_the_stream_before_content_is_refused() -> TestResult {
    Runtime::new()?.block_on(async {
        let mut fixture = Fixture::new(GlobalChunkAllocator)?;
        for (addresses, expected) in [
            (
                "from='room@other.localhost/a' to='alice@localhost/desk'",
                StreamErrorCondition::InvalidFrom,
            ),
            (
                "from='room@other.localhost/a' to='\u{2665}@localhost'",
                StreamErrorCondition::InvalidFrom,
            ),
            (
                "from='\u{2665}@muc.localhost'",
                StreamErrorCondition::ImproperAddressing,
            ),
            (
                "to='\u{2665}@localhost'",
                StreamErrorCondition::ImproperAddressing,
            ),
            (
                "xmlns='jabber:client' from='room@muc.localhost/a' to='alice@localhost/desk'",
                StreamErrorCondition::InvalidNamespace,
            ),
        ] {
            for (excess, attributes, content) in
                refusal::test_support::excesses().into_iter().chain([(
                    "foreign child",
                    String::new(),
                    "<error xmlns='jabber:server'/>".to_owned(),
                )])
            {
                let event = fixture
                    .event(&format!(
                        "<message {addresses}{attributes}>{content}</message>"
                    ))
                    .await?;
                assert_eq!(
                    fixture.process(event).await,
                    (Err(expected), false),
                    "{addresses} {excess}"
                );
                assert!(fixture.link.try_next().is_none());
                assert!(
                    !fixture
                        .render()?
                        .contains("component_stanzas_received_total")
                );
            }
        }
        Ok(())
    })
}

#[test]
fn an_allocator_failure_in_conversion_or_refusal_ends_the_stream() -> TestResult {
    Runtime::new()?.block_on(async {
        for content in [
            format!("<body>{}</body>", "<a/>".repeat(100)),
            "<error xmlns='jabber:client'/>".to_owned(),
        ] {
            let allocator = Arc::new(FailingOnce::default());
            let fixture = Fixture::new(allocator.clone())?;
            let event = fixture
                .event(&format!(
                    "<message from='room@muc.localhost/a' to='alice@localhost/desk'>{content}</message>"
                ))
                .await?;
            allocator.fail_next();
            assert_eq!(
                fixture.process(event).await,
                (Err(StreamErrorCondition::InternalServerError), false)
            );
        }
        Ok(())
    })
}
