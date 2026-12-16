// SPDX-License-Identifier: Apache-2.0

use std::cell::Cell;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use compio::io::compat::{AsyncReadStream, AsyncStream};
use compio::net::TcpStream;
use futures_rustls::{LazyConfigAcceptor, TlsAcceptor};
use futures_util::io::AsyncReadExt as _;
use lonewolf_util::arena::ChunkAllocator;
use lonewolf_util::rate_limited_reader::{RateLimitState, RateLimitedReader};
use lonewolf_xmpp::parser::{
    INGRESS_NAMESPACE_BINDINGS, INGRESS_STANZA_ELEMENTS, Parsed, ParserConfig, StreamEvent,
    XmppParser,
};
use lonewolf_xmpp::stanza::{CLIENT_NAMESPACE, Element};
use tokio::io::BufReader;
use tokio_util::compat::FuturesAsyncReadCompatExt;

use crate::xml_stream::peer_stream_error;

use super::StreamSettings;
use super::certificate::CertificateMonitor;
use super::close::{self, CloseContext};
use super::header::{
    ResponseVersion, response_to_from_header, response_version_from_header, validate_header,
};
use super::outcome::CloseOutcome;
use super::renegotiation::RecordGuard;
use super::session::{
    ClosingInput, IO_BUFFER_BYTES, ReadMode, Reader, Session, TlsTransport, Writer, namespace_error,
};
use super::traffic::C2sTraffic;
use crate::hosts::Hosts;
use crate::hosts::client_identity::VerifiedClient;
use crate::xml_stream::limiter::StanzaLimiter;
use crate::xml_stream::traffic::{ObservedIo, WriteProgress};

pub(super) const STARTTLS_NAMESPACE: &str = "urn:ietf:params:xml:ns:xmpp-tls";
pub(super) const STARTTLS_FEATURES: &str = "<stream:features><starttls xmlns='urn:ietf:params:xml:ns:xmpp-tls'><required/></starttls></stream:features>";
pub(super) const STARTTLS_PROCEED: &str = "<proceed xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>";
pub(super) const STARTTLS_FAILURE: &str = "<failure xmlns='urn:ietf:params:xml:ns:xmpp-tls'/>";

pub(super) struct Established<A: ChunkAllocator> {
    pub(super) session: Session<A>,
    pub(super) client: Option<VerifiedClient>,
    pub(super) monitor: Option<CertificateMonitor>,
    pub(super) client_from: Option<String>,
    pub(super) binding: TlsBinding,
    pub(super) auth_started_at: Instant,
}

pub(super) struct TlsBinding {
    pub(super) exporter: [u8; 32],
    pub(super) server_end_point: Arc<[u8]>,
}

pub(super) async fn establish<A: ChunkAllocator + Clone>(
    transport: TcpStream,
    hosts: &Hosts,
    settings: &StreamSettings<A>,
    context: CloseContext,
) -> Result<Established<A>, CloseOutcome> {
    if settings.tls_mode == crate::config::TlsMode::Direct {
        let accepted = super::run_phase(
            context.phase_deadline,
            CloseOutcome::EstablishmentTimeout,
            pin!(context.interrupt(accept_direct(transport, hosts, settings))),
        )
        .await;
        return match accepted {
            Ok(accepted) => complete_tls(accepted, hosts, settings, context).await,
            Err(outcome) => {
                context.abort();
                Err(outcome)
            }
        };
    }
    let closing = Rc::new(Cell::new(ReadMode::Open));
    // One-byte reads cannot consume TLS records before the STARTTLS boundary.
    let input = Box::pin(AsyncReadStream::with_capacity(1, transport.clone())).compat();
    let parser = XmppParser::new(
        ClosingInput::new(
            RateLimitedReader::new(
                input,
                settings.xml_bytes_per_second,
                settings.xml_burst_bytes,
            ),
            Rc::clone(&closing),
        ),
        ParserConfig::for_stanza_limit(settings.max_stanza_bytes),
        settings.allocator.clone(),
    )
    .with_namespace_limit(INGRESS_NAMESPACE_BINDINGS)
    .with_element_limit(INGRESS_STANZA_ELEMENTS);
    let mut reader = Reader::with_mode(
        parser,
        StanzaLimiter::new(settings.stanzas_per_second, settings.stanza_burst),
        closing,
        settings.metrics.clone(),
    );
    let mut writer = Writer::new(
        Box::pin(AsyncStream::new(transport.clone())),
        hosts.default_host_name().to_owned(),
        settings.metrics.clone(),
    );
    let plain = super::run_phase(
        context.phase_deadline,
        CloseOutcome::EstablishmentTimeout,
        pin!(context.interrupt(async {
            let header = match reader.next_event().await {
                Ok(Some(StreamEvent::StreamStart {
                    header,
                    content_namespace,
                    extra_header_namespaces,
                })) => match validate_header(
                    &header,
                    &content_namespace,
                    extra_header_namespaces,
                    hosts,
                ) {
                    Ok(header) => header,
                    Err(outcome) => {
                        let (version, outcome) = match response_version_from_header(&header) {
                            Ok(version) => (version, outcome),
                            Err(outcome) => (ResponseVersion::Current, outcome),
                        };
                        return Err(writer
                            .reject_header(
                                response_to_from_header(&header).as_deref(),
                                content_namespace == CLIENT_NAMESPACE,
                                version,
                                outcome,
                            )
                            .await);
                    }
                },
                Err(CloseOutcome::Eof) => return Err(CloseOutcome::Eof),
                Err(outcome) => {
                    return Err(writer
                        .reject_header(None, false, ResponseVersion::Current, outcome)
                        .await);
                }
                _ => return Err(CloseOutcome::ParserError),
            };
            writer.set_host(header.host.clone());
            writer.send_header(&header).await?;
            writer.send(STARTTLS_FEATURES).await?;
            match reader.next_event().await? {
                Some(StreamEvent::Element(element)) if is_starttls(&element) => {
                    let Some(handshake) = hosts.tls_handshake(&header.host).await else {
                        writer.send(STARTTLS_FAILURE).await?;
                        return Err(CloseOutcome::StartTlsRejected);
                    };
                    writer.send_protocol_switch(STARTTLS_PROCEED).await?;
                    Ok((header.host, handshake))
                }
                Some(StreamEvent::Element(element)) if is_starttls_element(&element) => {
                    writer.send(STARTTLS_FAILURE).await?;
                    Err(CloseOutcome::StartTlsRejected)
                }
                Some(StreamEvent::StreamEnd) | None => Err(CloseOutcome::StreamEnd),
                Some(event) => {
                    if let Some(condition) = peer_stream_error(&event)? {
                        return Err(CloseOutcome::PeerError(condition));
                    }
                    Err(namespace_error(&event).unwrap_or(CloseOutcome::UnsupportedInput))
                }
            }
        })),
    )
    .await;
    let (selected_host, handshake) = match plain {
        Ok(host) => host,
        Err(outcome) => {
            return Err(
                close::finish_plain(&mut reader, &mut writer, outcome.into(), &context).await,
            );
        }
    };
    let rate_state = match super::run_phase(
        context.phase_deadline,
        CloseOutcome::EstablishmentTimeout,
        pin!(reader.take_input()),
    )
    .await
    {
        Ok(input) => input.into_rate_limited().into_state(),
        Err(outcome) => {
            context.abort();
            return Err(outcome);
        }
    };
    drop(writer);
    let traffic = C2sTraffic::new(
        settings.metrics.clone(),
        WriteProgress::new(crate::clock::now()),
    );
    let transport = super::run_phase(
        context.phase_deadline,
        CloseOutcome::EstablishmentTimeout,
        pin!(context.interrupt(async {
            let acceptor = TlsAcceptor::from(handshake.config);
            acceptor
                .accept(RecordGuard::new(
                    Box::pin(AsyncStream::new(ObservedIo::new(
                        transport.clone(),
                        traffic.clone(),
                    ))),
                    transport,
                ))
                .await
                .map_err(|_| CloseOutcome::TlsFailure)
        })),
    )
    .await;
    let transport = match transport {
        Ok(transport) => transport,
        Err(outcome) => {
            context.abort();
            return Err(outcome);
        }
    };
    complete_tls(
        AcceptedTls {
            transport,
            selected_host,
            server_end_point: handshake.server_end_point,
            rate_state: Some(rate_state),
            traffic,
        },
        hosts,
        settings,
        context,
    )
    .await
}

struct AcceptedTls {
    transport: TlsTransport,
    selected_host: String,
    server_end_point: Arc<[u8]>,
    rate_state: Option<RateLimitState>,
    traffic: C2sTraffic,
}

async fn accept_direct<A: ChunkAllocator>(
    transport: TcpStream,
    hosts: &Hosts,
    settings: &StreamSettings<A>,
) -> Result<AcceptedTls, CloseOutcome> {
    let traffic = C2sTraffic::new(
        settings.metrics.clone(),
        WriteProgress::new(crate::clock::now()),
    );
    let io = RecordGuard::new(
        Box::pin(AsyncStream::new(ObservedIo::new(
            transport.clone(),
            traffic.clone(),
        ))),
        transport,
    );
    let accepted = LazyConfigAcceptor::new(rustls::server::Acceptor::default(), io)
        .await
        .map_err(|_| CloseOutcome::TlsFailure)?;
    let host = hosts
        .host_for_sni(accepted.client_hello().server_name())
        .ok_or(CloseOutcome::TlsFailure)?
        .to_owned();
    let handshake = hosts
        .direct_tls_handshake(&host, b"xmpp-client")
        .await
        .ok_or(CloseOutcome::TlsFailure)?;
    let transport = accepted
        .into_stream(handshake.config)
        .await
        .map_err(|_| CloseOutcome::TlsFailure)?;
    Ok(AcceptedTls {
        transport,
        selected_host: host,
        server_end_point: handshake.server_end_point,
        rate_state: None,
        traffic,
    })
}

async fn complete_tls<A: ChunkAllocator + Clone>(
    accepted: AcceptedTls,
    hosts: &Hosts,
    settings: &StreamSettings<A>,
    context: CloseContext,
) -> Result<Established<A>, CloseOutcome> {
    let AcceptedTls {
        mut transport,
        selected_host,
        server_end_point,
        rate_state,
        traffic,
    } = accepted;
    let version = transport.get_ref().1.protocol_version();
    transport.get_mut().0.handshake_complete(version);
    let (client, exporter) = prepare_tls(&mut transport, &context, async |transport| {
        let client = match transport.get_ref().1.peer_certificates() {
            Some(chain) if !chain.is_empty() => {
                let policy = hosts
                    .client_certificate_policy(&selected_host)
                    .ok_or(CloseOutcome::TlsFailure)?;
                Some(
                    policy
                        .verify_client(chain.iter().cloned().collect())
                        .await
                        .map_err(|_| CloseOutcome::TlsFailure)?,
                )
            }
            _ => None,
        };
        let mut exporter = [0_u8; 32];
        transport
            .get_ref()
            .1
            .export_keying_material(&mut exporter, b"EXPORTER-Channel-Binding", Some(&[]))
            .map_err(|_| CloseOutcome::TlsFailure)?;
        Ok((client, exporter))
    })
    .await?;
    let (read, write) = transport.split();
    let closing = Rc::new(Cell::new(ReadMode::Open));
    let input = BufReader::with_capacity(IO_BUFFER_BYTES, read.compat());
    let input = match rate_state {
        Some(state) => RateLimitedReader::from_state(input, state),
        None => RateLimitedReader::new(
            input,
            settings.xml_bytes_per_second,
            settings.xml_burst_bytes,
        ),
    };
    let parser = XmppParser::new(
        ClosingInput::new(input, Rc::clone(&closing)),
        ParserConfig::for_stanza_limit(settings.max_stanza_bytes),
        settings.allocator.clone(),
    )
    .with_namespace_limit(INGRESS_NAMESPACE_BINDINGS)
    .with_element_limit(INGRESS_STANZA_ELEMENTS);
    let mut session = Session::new(
        parser,
        write,
        selected_host,
        StanzaLimiter::new(settings.stanzas_per_second, settings.stanza_burst),
        closing,
        context.clone(),
        traffic,
    );
    if settings.tls_mode == crate::config::TlsMode::Direct {
        session.use_selected_host_as_default();
    }
    let opened = super::run_phase(
        context.phase_deadline,
        CloseOutcome::EstablishmentTimeout,
        pin!(context.interrupt(async {
            #[cfg(feature = "test-support")]
            crate::test_support::ManualClock::record(
                crate::test_support::ClockEvent::ReadingProtectedHeader,
            );
            let header = session.read_header(hosts).await?;
            if header.host != session.host() {
                return Err(session
                    .writer
                    .reject_header(
                        header.response_to.as_deref(),
                        header.client_content_namespace,
                        ResponseVersion::Current,
                        CloseOutcome::HostUnknown,
                    )
                    .await);
            }
            session.writer.send_header(&header).await?;
            let features = if client
                .as_ref()
                .is_some_and(|client| !client.identities().accounts.is_empty())
            {
                &settings.external_sasl_features
            } else {
                &settings.sasl_features
            };
            let features = features
                .as_deref()
                .ok_or(CloseOutcome::NoAuthenticationMechanism)?;
            session.writer.send(features).await?;
            Ok(header)
        })),
    )
    .await;
    let header = match opened {
        Ok(header) => header,
        Err(outcome) => return Err(session.finish(outcome).await),
    };
    Ok(Established {
        session,
        client,
        monitor: None,
        client_from: header.response_to,
        binding: TlsBinding {
            exporter,
            server_end_point,
        },
        auth_started_at: crate::clock::now(),
    })
}

pub(super) async fn prepare_tls<T>(
    transport: &mut TlsTransport,
    context: &CloseContext,
    preparation: impl AsyncFnOnce(&TlsTransport) -> Result<T, CloseOutcome>,
) -> Result<T, CloseOutcome> {
    let result = super::run_phase(
        context.phase_deadline,
        CloseOutcome::EstablishmentTimeout,
        pin!(context.interrupt(preparation(transport))),
    )
    .await;
    match result {
        Ok(prepared) => Ok(prepared),
        Err(outcome) => Err(close::finish_tls(transport, outcome, context).await),
    }
}

fn is_starttls<A: ChunkAllocator>(element: &Parsed<Element, A>) -> bool {
    let Ok(view) = element.value().resolve(element.arena()) else {
        return false;
    };
    view.name() == "starttls"
        && view.namespace() == STARTTLS_NAMESPACE
        && !element.has_explicit_attributes()
        && view
            .children()
            .is_ok_and(|mut children| children.next().is_none())
        && view.text().is_ok_and(|text| text.is_none())
}

pub(super) fn is_starttls_element<A: ChunkAllocator>(element: &Parsed<Element, A>) -> bool {
    element
        .value()
        .resolve(element.arena())
        .is_ok_and(|element| {
            element.name() == "starttls" && element.namespace() == STARTTLS_NAMESPACE
        })
}

#[cfg(test)]
mod tests;
