// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::parser::StreamEvent;
use lonewolf_xmpp::stanza::StanzaNamespace;
use lonewolf_xmpp::stream::StreamErrorCondition;

use super::{InboundPeer, IngressContext};
use crate::router::RoutedStanza;
use crate::s2s::metrics::{S2sMetrics, StreamClose};
use crate::stages::ingress::delay;

pub(crate) fn violation_close(condition: StreamErrorCondition) -> StreamClose {
    match condition {
        StreamErrorCondition::Reset => StreamClose::CertificateExpired,
        StreamErrorCondition::SystemShutdown => StreamClose::Shutdown,
        StreamErrorCondition::Conflict => StreamClose::Conflict,
        StreamErrorCondition::ImproperAddressing => StreamClose::ImproperAddressing,
        StreamErrorCondition::HostUnknown => StreamClose::HostUnknown,
        StreamErrorCondition::InvalidFrom => StreamClose::InvalidFrom,
        StreamErrorCondition::InvalidNamespace => StreamClose::InvalidNamespace,
        StreamErrorCondition::UnsupportedStanzaType => StreamClose::UnsupportedStanzaType,
        StreamErrorCondition::InternalServerError => StreamClose::InternalError,
        _ => StreamClose::ProtocolError,
    }
}

pub(crate) fn reader_violation_close(condition: StreamErrorCondition) -> StreamClose {
    match condition {
        StreamErrorCondition::InvalidNamespace => StreamClose::InvalidNamespace,
        StreamErrorCondition::UnsupportedStanzaType => StreamClose::UnsupportedStanzaType,
        _ => StreamClose::ProtocolError,
    }
}

pub(crate) fn validate(
    namespace: StanzaNamespace,
    from: Option<JidRef<'_>>,
    to: Option<JidRef<'_>>,
    peer: &InboundPeer,
) -> Result<(), StreamErrorCondition> {
    if namespace != StanzaNamespace::Server {
        return Err(StreamErrorCondition::InvalidNamespace);
    }
    let (Some(from), Some(to)) = (from, to) else {
        return Err(StreamErrorCondition::ImproperAddressing);
    };
    if to.domainpart() != peer.local.as_ref() {
        return Err(StreamErrorCondition::HostUnknown);
    }
    if from.domainpart() != peer.remote.as_ref() {
        return Err(StreamErrorCondition::InvalidFrom);
    }
    Ok(())
}

pub(crate) fn stanza_kind<A: ChunkAllocator>(event: &StreamEvent<A>) -> &'static str {
    match event {
        StreamEvent::Stanza(parsed) => parsed
            .value()
            .resolve(parsed.arena())
            .map(|view| view.kind().as_str())
            .unwrap_or("stanza"),
        StreamEvent::RejectedStanza(parsed) => parsed.value().kind().as_str(),
        StreamEvent::Element(_) => "element",
        _ => "stream",
    }
}

pub(crate) async fn process<A, F>(
    event: StreamEvent<A>,
    peer: &InboundPeer,
    metrics: &S2sMetrics,
    context: &IngressContext<A>,
    count_bidi: bool,
    deliver: F,
) -> Result<(), StreamErrorCondition>
where
    A: ChunkAllocator + Clone + 'static,
    F: AsyncFnOnce(RoutedStanza<A>) -> Result<(), StreamErrorCondition>,
{
    match event {
        StreamEvent::Stanza(parsed) => {
            {
                let view = parsed
                    .value()
                    .resolve(parsed.arena())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                validate(
                    view.namespace(),
                    view.from()
                        .map_err(|_| StreamErrorCondition::InternalServerError)?,
                    view.to()
                        .map_err(|_| StreamErrorCondition::InternalServerError)?,
                    peer,
                )?;
                metrics.stanza_received(view.kind());
                if count_bidi {
                    metrics.bidi_stanza_received(view.kind());
                }
            }
            let (stanza, mut arena) = parsed.into_parts();
            let stanza = stanza
                .rescope_derive_in(StanzaNamespace::Client, &mut arena)
                .and_then(|stanza| {
                    delay::discard_forged(stanza, &mut arena, |domain| {
                        context.router.serves_domain(domain)
                    })
                })
                .map_err(|_| StreamErrorCondition::InternalServerError)?;
            deliver(RoutedStanza::from_parts(stanza, arena)).await
        }
        StreamEvent::RejectedStanza(parsed) => {
            let rejected = parsed.value();
            if rejected.namespace() != StanzaNamespace::Server {
                return Err(StreamErrorCondition::InvalidNamespace);
            }
            if rejected.invalid_from() || rejected.invalid_to() {
                return Err(StreamErrorCondition::ImproperAddressing);
            }
            validate(
                rejected.namespace(),
                rejected
                    .from(parsed.arena())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?,
                rejected
                    .to(parsed.arena())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?,
                peer,
            )?;
            metrics.stanza_received(rejected.kind());
            if count_bidi {
                metrics.bidi_stanza_received(rejected.kind());
            }
            if rejected.can_reply() {
                let mut output = Arena::try_new_in(Default::default(), context.allocator.clone())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let sender = rejected
                    .from(parsed.arena())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?
                    .ok_or(StreamErrorCondition::ImproperAddressing)?
                    .clone_in(&mut output)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let target = rejected
                    .to(parsed.arena())
                    .map_err(|_| StreamErrorCondition::InternalServerError)?
                    .ok_or(StreamErrorCondition::ImproperAddressing)?
                    .clone_in(&mut output)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let (rejected, mut arena) = parsed.into_parts();
                let sender = sender
                    .resolve(&output)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?
                    .clone_in(&mut arena)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let target = target
                    .resolve(&output)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?
                    .clone_in(&mut arena)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let reply = rejected
                    .error_in(sender, target, &mut arena)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let reply = reply
                    .resolve(&arena)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let reply = reply
                    .rescope_in(StanzaNamespace::Client, &mut output)
                    .map_err(|_| StreamErrorCondition::InternalServerError)?;
                let _ = context
                    .router
                    .route_remote(RoutedStanza::from_parts(reply, output));
            }
            Ok(())
        }
        StreamEvent::Element(parsed) => {
            let element = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| StreamErrorCondition::InternalServerError)?;
            if matches!(element.name(), "message" | "iq" | "presence")
                && element.namespace() != "jabber:server"
            {
                Err(StreamErrorCondition::InvalidNamespace)
            } else {
                Err(StreamErrorCondition::UnsupportedStanzaType)
            }
        }
        _ => Err(StreamErrorCondition::UnsupportedStanzaType),
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use compio::runtime::Runtime;
    use lonewolf_storage::RedbStorage;
    use lonewolf_util::arena::GlobalChunkAllocator;
    use lonewolf_xmpp::stanza::CLIENT_NAMESPACE;
    use prometheus_client::registry::Registry;

    use super::*;
    use crate::config::Config;
    use crate::delivery::WorkGroup;
    use crate::hosts::Hosts;
    use crate::router::{Router, local::LocalRouter};
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
    use crate::s2s::stream::{S2sReader, S2sReaderLimits};
    use crate::test_allocator::{FailingOnce, ReservedBytes};

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;
    const HEADER: &str = "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server' version='1.0'>";
    const RECEIVED_MESSAGE: &str = "lonewolf_s2s_stanzas_received_total{kind=\"message\"} 1";

    struct Fixture<A: ChunkAllocator = GlobalChunkAllocator> {
        context: IngressContext<A>,
        metrics: Arc<S2sMetrics>,
        limits: S2sReaderLimits,
        _directory: tempfile::TempDir,
    }

    impl Fixture {
        fn new() -> TestResult<Self> {
            Self::with_allocator(GlobalChunkAllocator)
        }
    }

    impl<A: ChunkAllocator + Clone + 'static> Fixture<A> {
        fn with_allocator(allocator: A) -> TestResult<Self> {
            let config = Config::default();
            let hosts = Hosts::new(&config.hosts, None)?;
            let router = Router::new(hosts, LocalRouter::new(allocator.clone()));
            let directory = tempfile::tempdir()?;
            Ok(Self {
                context: IngressContext {
                    router: router.handle(),
                    storage: RedbStorage::open(directory.path().join("state.redb"))?,
                    allocator,
                    work: WorkGroup::new().handle(),
                },
                metrics: S2sMetrics::new(0),
                limits: S2sReaderLimits {
                    max_stanza_bytes: config.limits.s2s.max_stanza_bytes,
                    stanzas: config.limits.s2s.incoming_stanzas_per_connection,
                    xml: config.limits.s2s.incoming_xml_per_connection,
                },
                _directory: directory,
            })
        }

        async fn event(&self, xml: &str) -> TestResult<StreamEvent<A>> {
            let mut reader = S2sReader::new(
                Cursor::new(format!("{HEADER}{xml}").into_bytes()),
                &self.limits,
                self.context.allocator.clone(),
                None,
            );
            assert!(matches!(
                reader
                    .next_event()
                    .await
                    .map_err(|error| format!("{error:?}"))?,
                Some(StreamEvent::StreamStart { .. })
            ));
            reader
                .next_event()
                .await
                .map_err(|error| format!("{error:?}"))?
                .ok_or_else(|| "missing peer event".into())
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

    fn peer() -> InboundPeer {
        InboundPeer {
            local: "local.test".into(),
            remote: "peer.test".into(),
            connection_id: 1,
        }
    }

    const CHAT: &str =
        "<message from='u@peer.test/r' to='v@local.test' type='chat'><body>hello</body></message>";

    #[test]
    fn inbound_stanza_reaches_delivery_without_another_arena() -> TestResult {
        Runtime::new()?.block_on(async {
            let allocator = Arc::new(ReservedBytes::default());
            let fixture = Fixture::with_allocator(allocator.clone())?;
            let event = fixture.event(CHAT).await?;
            let after_parse = allocator.allocations();
            assert!(after_parse > 0);
            let mut at_delivery = None;
            let result = process(
                event,
                &peer(),
                &fixture.metrics,
                &fixture.context,
                false,
                async |_| {
                    at_delivery = Some(allocator.allocations());
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            assert_eq!(at_delivery, Some(after_parse));
            Ok(())
        })
    }

    #[test]
    fn inbound_stanza_is_delivered_as_client_namespace() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            let event = fixture.event(CHAT).await?;
            let StreamEvent::Stanza(parsed) = &event else {
                return Err("missing parsed stanza".into());
            };
            let mut reference_arena = Arena::try_new_in(Default::default(), GlobalChunkAllocator)?;
            let reference = parsed
                .value()
                .resolve(parsed.arena())?
                .rescope_in(StanzaNamespace::Client, &mut reference_arena)?;
            let mut expected = String::new();
            reference
                .resolve(&reference_arena)?
                .write_xml(&mut expected)?;
            let mut delivered = false;
            let result = process(
                event,
                &peer(),
                &fixture.metrics,
                &fixture.context,
                false,
                async |stanza| {
                    let view = stanza
                        .resolve()
                        .map_err(|_| StreamErrorCondition::InternalServerError)?;
                    assert_eq!(view.namespace(), StanzaNamespace::Client);
                    let body = view
                        .child("body", CLIENT_NAMESPACE)
                        .map_err(|_| StreamErrorCondition::InternalServerError)?;
                    assert!(body.is_some());
                    let mut actual = String::new();
                    view.write_xml(&mut actual)
                        .map_err(|_| StreamErrorCondition::InternalServerError)?;
                    assert_eq!(actual, expected);
                    delivered = true;
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            assert!(delivered);
            Ok(())
        })
    }

    #[test]
    fn valid_stanza_is_rescoped_and_counted_before_delivery() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            let event = fixture
                .event("<message from='u@peer.test/r' to='v@local.test'/>")
                .await?;
            assert_eq!(stanza_kind(&event), "message");
            let mut delivered = false;
            let result = process(
                event,
                &peer(),
                &fixture.metrics,
                &fixture.context,
                false,
                async |stanza| {
                    let view = stanza
                        .resolve()
                        .map_err(|_| StreamErrorCondition::InternalServerError)?;
                    assert_eq!(view.namespace(), StanzaNamespace::Client);
                    assert!(
                        fixture
                            .render()
                            .map_err(|_| StreamErrorCondition::InternalServerError)?
                            .lines()
                            .any(|line| line == RECEIVED_MESSAGE)
                    );
                    delivered = true;
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Ok(()));
            assert!(delivered);
            Ok(())
        })
    }

    #[test]
    fn address_violations_return_their_stream_conditions_without_delivery() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            for (xml, expected) in [
                (
                    "<message from='u@foreign.test/r' to='v@local.test'/>",
                    StreamErrorCondition::InvalidFrom,
                ),
                (
                    "<message from='u@peer.test/r' to='v@foreign.test'/>",
                    StreamErrorCondition::HostUnknown,
                ),
                (
                    "<message from='u@peer.test/r'/>",
                    StreamErrorCondition::ImproperAddressing,
                ),
                (
                    "<message xmlns='jabber:client' from='u@peer.test/r' to='v@local.test'/>",
                    StreamErrorCondition::InvalidNamespace,
                ),
                (
                    "<message from='u@foreign.test/r' to='v@local.test'><error xmlns='jabber:client'/></message>",
                    StreamErrorCondition::InvalidFrom,
                ),
                (
                    "<message from='u@peer.test/r' to='v@foreign.test'><error xmlns='jabber:client'/></message>",
                    StreamErrorCondition::HostUnknown,
                ),
            ] {
                let event = fixture.event(xml).await?;
                let mut delivered = false;
                let result = process(
                    event,
                    &peer(),
                    &fixture.metrics,
                    &fixture.context,
                    false,
                    async |_| {
                        delivered = true;
                        Ok(())
                    },
                )
                .await;
                assert_eq!(result, Err(expected));
                assert!(!delivered);
                assert!(!fixture.render()?.contains("s2s_stanzas_received_total"));
            }
            Ok(())
        })
    }

    #[test]
    fn non_stanza_elements_are_unsupported() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            let event = fixture
                .event("<db:result xmlns:db='jabber:server:dialback'/>")
                .await?;
            assert_eq!(stanza_kind(&event), "element");
            let mut delivered = false;
            let result = process(
                event,
                &peer(),
                &fixture.metrics,
                &fixture.context,
                false,
                async |_| {
                    delivered = true;
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Err(StreamErrorCondition::UnsupportedStanzaType));
            assert!(!delivered);
            Ok(())
        })
    }

    #[test]
    fn delivery_errors_are_returned_unchanged() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            let event = fixture
                .event("<message from='u@peer.test/r' to='v@local.test'/>")
                .await?;
            let mut delivered = false;
            let result = process(
                event,
                &peer(),
                &fixture.metrics,
                &fixture.context,
                false,
                async |_| {
                    delivered = true;
                    Err(StreamErrorCondition::SystemShutdown)
                },
            )
            .await;
            assert_eq!(result, Err(StreamErrorCondition::SystemShutdown));
            assert!(delivered);
            Ok(())
        })
    }

    struct Answering {
        fixture: Fixture,
        remote: RemoteFixture,
    }

    impl Answering {
        fn new() -> TestResult<Self> {
            let mut fixture = Fixture::new()?;
            let remote = RemoteFixture::new(AdmissionState::Link)?;
            fixture.context.router =
                Router::new(remote.hosts(), LocalRouter::new(GlobalChunkAllocator))
                    .with_remote(remote.remote())
                    .handle();
            Ok(Self { fixture, remote })
        }

        async fn refused(&self, xml: &str) -> TestResult<Option<String>> {
            let event = self.fixture.event(xml).await?;
            let peer = InboundPeer {
                local: "example.com".into(),
                remote: "remote.test".into(),
                connection_id: 1,
            };
            let mut delivered = false;
            let result = process(
                event,
                &peer,
                &self.fixture.metrics,
                &self.fixture.context,
                true,
                async |_| {
                    delivered = true;
                    Ok(())
                },
            )
            .await;
            assert_eq!(result, Ok(()), "{:.120}", xml);
            assert!(!delivered, "{:.120}", xml);
            self.remote
                .receive()?
                .map(|reply| {
                    let mut xml = String::new();
                    reply.resolve()?.write_xml(&mut xml)?;
                    Ok(xml)
                })
                .transpose()
        }
    }

    const REFUSED_CHILDREN: [&str; 4] = [
        "<error xmlns='jabber:client'/>",
        "<error xmlns='jabber:component:accept'/>",
        "<subject xmlns='jabber:component:accept'>news</subject>",
        "<x xmlns='jabber:component:accept'/>",
    ];

    fn bad_request(kind: &str) -> String {
        format!(
            "<{kind} xmlns=\"jabber:client\" from=\"v@example.com/desk\" to=\"u@remote.test/r\" id=\"refused\" type=\"error\" xml:lang=\"es\"><error type=\"modify\"><bad-request xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request has an invalid structure or value. Check the request format.</text></error></{kind}>"
        )
    }

    #[test]
    fn stanzas_with_children_in_another_stanza_namespace_are_counted_and_refused_without_delivery()
    -> TestResult {
        Runtime::new()?.block_on(async {
            for (kind, stanza_type, replies) in [
                ("message", "", true),
                ("message", "type='chat'", true),
                ("message", "type='groupchat'", true),
                ("presence", "", true),
                ("presence", "type='subscribe'", true),
                ("iq", "type='get'", true),
                ("iq", "type='set'", true),
                ("iq", "type='result'", false),
            ] {
                for child in REFUSED_CHILDREN {
                    let answering = Answering::new()?;
                    let reply = answering
                        .refused(&format!(
                            "<{kind} from='u@remote.test/r' to='v@example.com/desk' id='refused' xml:lang='es' {stanza_type}>{child}</{kind}>"
                        ))
                        .await?;
                    assert_eq!(reply, replies.then(|| bad_request(kind)), "{kind} {stanza_type} {child}");
                    let metrics = answering.fixture.render()?;
                    for name in ["stanzas_received", "bidi_stanzas_received"] {
                        let sample = format!("lonewolf_s2s_{name}_total{{kind=\"{kind}\"}} 1");
                        assert!(metrics.lines().any(|line| line == sample), "{sample}");
                    }
                }
            }
            Ok(())
        })
    }

    #[test]
    fn error_stanzas_with_children_in_another_stanza_namespace_are_dropped_without_a_reply()
    -> TestResult {
        Runtime::new()?.block_on(async {
            let answering = Answering::new()?;
            for kind in ["message", "presence", "iq"] {
                for child in REFUSED_CHILDREN {
                    let reply = answering
                        .refused(&format!(
                            "<{kind} from='u@remote.test/r' to='v@example.com/desk' id='refused' type='error'>{child}<error type='cancel'/></{kind}>"
                        ))
                        .await?;
                    assert_eq!(reply, None, "{kind} {child}");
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
                let fixture = Fixture::with_allocator(allocator.clone())?;
                let event = fixture
                    .event(&format!(
                        "<message from='u@peer.test/r' to='v@local.test'>{content}</message>"
                    ))
                    .await?;
                allocator.fail_next();
                let mut delivered = false;
                let result = process(
                    event,
                    &peer(),
                    &fixture.metrics,
                    &fixture.context,
                    false,
                    async |_| {
                        delivered = true;
                        Ok(())
                    },
                )
                .await;
                assert_eq!(result, Err(StreamErrorCondition::InternalServerError));
                assert!(!delivered);
            }
            Ok(())
        })
    }
}
