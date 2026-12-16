// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::parser::StreamEvent;
use lonewolf_xmpp::stanza::StanzaNamespace;
use lonewolf_xmpp::stream::StreamErrorCondition;

use super::{InboundPeer, IngressContext};
use crate::router::RoutedStanza;
use crate::s2s::log_domain;
use crate::s2s::metrics::{S2sMetrics, StreamClose};
use crate::stages::ingress::peer::refusal::{Converted, Refused, convert};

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
            match convert(parsed, &context.allocator, |domain| {
                context.router.serves_domain(domain)
            })? {
                Converted::Stanza(stanza) => deliver(stanza).await,
                Converted::Refused(refused) => refuse(&refused, peer, context),
            }
        }
        StreamEvent::RejectedStanza(parsed) => {
            let refused = Refused::from(parsed);
            validate(
                refused.namespace(),
                refused.sender()?,
                refused.recipient()?,
                peer,
            )?;
            metrics.stanza_received(refused.kind());
            if count_bidi {
                metrics.bidi_stanza_received(refused.kind());
            }
            refuse(&refused, peer, context)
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

fn refuse<A: ChunkAllocator + Clone + 'static>(
    refused: &Refused<A>,
    peer: &InboundPeer,
    context: &IngressContext<A>,
) -> Result<(), StreamErrorCondition> {
    let answered = refused
        .reply(&context.router, &context.allocator)?
        .is_some_and(|reply| context.router.route_remote(reply).is_ok());
    tracing::debug!(
        remote_domain = %log_domain(&peer.remote),
        stanza_kind = refused.kind().as_str(),
        reason = refused.reason().as_str(),
        answered,
        "s2s stanza refused"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use compio::runtime::Runtime;
    use lonewolf_storage::RedbStorage;
    use lonewolf_util::arena::{Arena, GlobalChunkAllocator};
    use lonewolf_xmpp::parser::MAX_STANZA_ELEMENTS;
    use lonewolf_xmpp::stanza::CLIENT_NAMESPACE;
    use prometheus_client::registry::Registry;

    use super::*;
    use crate::config::Config;
    use crate::delivery::WorkGroup;
    use crate::hosts::Hosts;
    use crate::router::{Router, local::LocalRouter};
    use crate::s2s::outbound::test_support::{AdmissionState, Fixture as RemoteFixture};
    use crate::s2s::stream::{S2sReader, S2sReaderLimits};
    use crate::stages::ingress::peer::refusal;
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
                Cursor::new(format!("{HEADER}{HEADER}{xml}").into_bytes()),
                &self.limits,
                self.context.allocator.clone(),
                None,
            );
            for authenticated in [false, true] {
                if authenticated {
                    reader.restart().map_err(|error| format!("{error:?}"))?;
                }
                assert!(matches!(
                    reader
                        .next_event()
                        .await
                        .map_err(|error| format!("{error:?}"))?,
                    Some(StreamEvent::StreamStart { .. })
                ));
            }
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
            let (result, reply) = self.process(xml).await?;
            assert_eq!(result, Ok(()), "{:.120}", xml);
            Ok(reply)
        }

        async fn process(
            &self,
            xml: &str,
        ) -> TestResult<(Result<(), StreamErrorCondition>, Option<String>)> {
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
            assert!(!delivered, "{:.120}", xml);
            let reply = self
                .remote
                .receive()?
                .map(|reply| {
                    let mut xml = String::new();
                    reply.resolve()?.write_xml(&mut xml)?;
                    TestResult::Ok(xml)
                })
                .transpose()?;
            Ok((result, reply))
        }
    }

    fn error(kind: &str, from: &str, content: &str) -> String {
        format!(
            "<{kind} xmlns=\"jabber:client\" from=\"{from}\" to=\"u@remote.test/r\" id=\"refused\" type=\"error\" xml:lang=\"es\">{content}</{kind}>"
        )
    }

    const REFUSED_CHILDREN: [&str; 4] = [
        "<error xmlns='jabber:client'/>",
        "<error xmlns='jabber:component:accept'/>",
        "<subject xmlns='jabber:component:accept'>news</subject>",
        "<x xmlns='jabber:component:accept'/>",
    ];

    const BAD_REQUEST: &str = "<error type=\"modify\"><bad-request xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request has an invalid structure or value. Check the request format.</text></error>";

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
                    let answering = Answering::new()?;
                    let reply = answering
                        .refused(&format!(
                            "<{kind} from='u@remote.test/r' to='v@example.com/desk' id='refused' xml:lang='es' {stanza_type}>{child}</{kind}>"
                        ))
                        .await?;
                    assert_eq!(
                        reply,
                        replies.then(|| error(kind, "v@example.com/desk", BAD_REQUEST)),
                        "{kind} {stanza_type} {child}"
                    );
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
    fn stanzas_over_a_limit_are_counted_once_and_refused_without_delivery() -> TestResult {
        Runtime::new()?.block_on(async {
            for (kind, stanza_type, replies) in refusal::test_support::REFUSED_TYPES {
                for (excess, attributes, content) in refusal::test_support::excesses() {
                    let answering = Answering::new()?;
                    let reply = answering
                        .refused(&format!(
                            "<{kind} from='u@remote.test/r' to='v@example.com/desk' id='refused' xml:lang='es' {stanza_type}{attributes}>{content}</{kind}>"
                        ))
                        .await?;
                    assert_eq!(
                        reply,
                        replies.then(|| error(kind, "v@example.com/desk", refusal::test_support::POLICY_VIOLATION)),
                        "{kind} {stanza_type} {excess}"
                    );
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
    fn every_accepted_stanza_leaves_room_for_a_copy_with_an_error() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            refusal::test_support::assert_accepted_stanzas_can_be_copied(async |content| {
                let event = fixture
                    .event(&format!(
                        "<iq type='get' from='u@peer.test/r' to='v@local.test' id='q'>{content}</iq>"
                    ))
                    .await?;
                let mut copied = None;
                let result = process(
                    event,
                    &peer(),
                    &fixture.metrics,
                    &fixture.context,
                    false,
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
            let fixture = Fixture::new()?;
            for (elements, accepted) in [
                (MAX_STANZA_ELEMENTS, true),
                (MAX_STANZA_ELEMENTS + 1, false),
            ] {
                let event = fixture
                    .event(&format!(
                        "<message from='u@peer.test/r' to='v@local.test'>{}</message>",
                        refusal::test_support::counted(elements, "")
                    ))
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
                        Ok(())
                    },
                )
                .await;
                assert_eq!((result, delivered), (Ok(()), accepted), "{elements}");
            }
            Ok(())
        })
    }

    #[test]
    fn an_invalid_address_ends_the_stream_whatever_the_stanza_is_and_holds() -> TestResult {
        Runtime::new()?.block_on(async {
            let answering = Answering::new()?;
            let contents = refusal::test_support::excesses().into_iter().chain([
                ("nothing", String::new(), String::new()),
                ("text", String::new(), "text".to_owned()),
                (
                    "foreign child",
                    String::new(),
                    REFUSED_CHILDREN[0].to_owned(),
                ),
            ]);
            for (name, attributes, content) in contents {
                for (kind, stanza_type, _) in refusal::test_support::REFUSED_TYPES {
                    for (from, to) in [
                        ("u@remote.test/r", "\u{2665}@example.com"),
                        ("\u{2665}@remote.test", "v@example.com/desk"),
                        ("\u{2665}@remote.test", "\u{2665}@example.com"),
                        ("u@foreign.test/r", "\u{2665}@example.com"),
                        ("\u{2665}@remote.test", "v@foreign.test"),
                    ] {
                        let (result, reply) = answering
                            .process(&format!(
                                "<{kind} from='{from}' to='{to}' id='refused' {stanza_type}{attributes}>{content}</{kind}>"
                            ))
                            .await?;
                        assert_eq!(
                            (result, reply),
                            (Err(StreamErrorCondition::ImproperAddressing), None),
                            "{kind} {stanza_type} {name} from {from} to {to}"
                        );
                    }
                }
            }
            assert!(
                !answering
                    .fixture
                    .render()?
                    .contains("stanzas_received_total")
            );
            Ok(())
        })
    }

    #[test]
    fn address_violations_end_the_stream_before_an_excess_is_refused() -> TestResult {
        Runtime::new()?.block_on(async {
            let fixture = Fixture::new()?;
            for (addresses, expected) in [
                (
                    "from='u@foreign.test/r' to='v@local.test'",
                    StreamErrorCondition::InvalidFrom,
                ),
                (
                    "from='u@peer.test/r' to='v@foreign.test'",
                    StreamErrorCondition::HostUnknown,
                ),
                (
                    "from='u@peer.test/r'",
                    StreamErrorCondition::ImproperAddressing,
                ),
                (
                    "to='v@local.test'",
                    StreamErrorCondition::ImproperAddressing,
                ),
                (
                    "xmlns='jabber:client' from='u@peer.test/r' to='v@local.test'",
                    StreamErrorCondition::InvalidNamespace,
                ),
            ] {
                for (excess, attributes, content) in refusal::test_support::excesses() {
                    let event = fixture
                        .event(&format!(
                            "<message {addresses}{attributes}>{content}</message>"
                        ))
                        .await?;
                    let result = process(
                        event,
                        &peer(),
                        &fixture.metrics,
                        &fixture.context,
                        false,
                        async |_| Ok(()),
                    )
                    .await;
                    assert_eq!(result, Err(expected), "{addresses} {excess}");
                    assert!(!fixture.render()?.contains("s2s_stanzas_received_total"));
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
