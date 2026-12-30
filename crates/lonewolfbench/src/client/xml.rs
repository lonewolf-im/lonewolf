// SPDX-License-Identifier: Apache-2.0

use std::{
    fmt::{Display, Write},
    num::NonZeroUsize,
};

use lonewolf_util::arena::{Arena, ArenaConfig, ArenaRead, GlobalChunkAllocator};
use lonewolf_xmpp::{
    jid::Jid,
    parser::{ParseError, ParserConfig, StreamEvent, XmppParser},
    stanza::{
        CLIENT_NAMESPACE, ElementRef, IqType, MessageType, NodeRef, PresenceType, STREAM_NAMESPACE,
        StanzaRef, StanzaType,
    },
};
use tokio::io::{AsyncRead, BufReader};

use super::{
    BenchResult, BodyValidation, CorrelationId, PepRoute, ReceiveRoute, ReceivedEvent,
    ReceivedKind, RoomRoute, failure,
};

pub(super) const TLS_NS: &str = "urn:ietf:params:xml:ns:xmpp-tls";
pub(super) const SASL_NS: &str = "urn:ietf:params:xml:ns:xmpp-sasl";
pub(super) const BIND_NS: &str = "urn:ietf:params:xml:ns:xmpp-bind";
const MUC_NS: &str = "http://jabber.org/protocol/muc";
const MUC_OWNER_NS: &str = "http://jabber.org/protocol/muc#owner";
const MUC_USER_NS: &str = "http://jabber.org/protocol/muc#user";
const ROOM_SETUP_ID: &str = "room-setup";
const CAPS_NS: &str = "http://jabber.org/protocol/caps";
const DISCO_INFO_NS: &str = "http://jabber.org/protocol/disco#info";
const PUBSUB_NS: &str = "http://jabber.org/protocol/pubsub";
const PUBSUB_EVENT_NS: &str = "http://jabber.org/protocol/pubsub#event";
const DELAY_NS: &str = "urn:xmpp:delay";
/// Names the node of each account, its payload and the client in its capabilities.
const PEP_NODE: &str = "urn:lonewolf:bench:pep";
/// The hash of [`CAPABILITIES`].
pub(super) const CAPS_VERSION: &str = "yvraiaXL9cUKhmpoAtMUNqdfOk0=";
pub(super) const CAPABILITIES: &str = "<identity category='client' type='pc' name='lonewolfbench'/><feature var='http://jabber.org/protocol/caps'/><feature var='http://jabber.org/protocol/disco#info'/><feature var='urn:lonewolf:bench:pep+notify'/>";
pub(super) type Parser<R> = XmppParser<BufReader<R>, GlobalChunkAllocator>;
type Event = StreamEvent<GlobalChunkAllocator>;

pub(super) fn config() -> ParserConfig {
    ParserConfig {
        max_stanza_bytes: const { NonZeroUsize::new(262_144).unwrap() },
        arena: ArenaConfig {
            chunk_size: const { NonZeroUsize::new(4096).unwrap() },
            max_reserved_bytes: const { NonZeroUsize::new(4 * 1024 * 1024).unwrap() },
        },
    }
}

pub(super) fn parser<R: AsyncRead>(reader: R) -> Parser<R> {
    XmppParser::new(BufReader::new(reader), config(), GlobalChunkAllocator)
}

pub(super) fn canonical_jid(value: &str) -> BenchResult<String> {
    let mut arena = Arena::try_new(config().arena).map_err(|_| failure("xml_arena"))?;
    let jid = Jid::parse_in(value, &mut arena).map_err(|_| failure("jid_invalid"))?;
    Ok(jid
        .resolve(&arena)
        .map_err(|_| failure("xml_arena"))?
        .as_str()
        .to_owned())
}

pub(super) fn escape(output: &mut String, value: &str) -> BenchResult<()> {
    for ch in value.chars() {
        match ch {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '>' => output.push_str("&gt;"),
            '\'' => output.push_str("&apos;"),
            '"' => output.push_str("&quot;"),
            '\t' | '\n' | '\r' => {
                write!(output, "&#{};", u32::from(ch)).map_err(|_| failure("xml_encode"))?;
            }
            ch if ch >= '\u{20}' && ch != '\u{fffe}' && ch != '\u{ffff}' => output.push(ch),
            _ => return Err(failure("xml_character")),
        }
    }
    Ok(())
}

/// Tells the server that this session wants the items of the node.
pub(crate) fn available() -> String {
    format!(
        "<presence><c xmlns='{CAPS_NS}' hash='sha-1' node='{PEP_NODE}' ver='{CAPS_VERSION}'/></presence>"
    )
}

/// The reply to the server that asks what the capabilities stand for.
pub(crate) fn capabilities(domain: &str, id: &str) -> BenchResult<String> {
    let mut stanza = String::from("<iq type='result' to='");
    escape(&mut stanza, domain)?;
    stanza.push_str("' id='");
    escape(&mut stanza, id)?;
    write!(
        stanza,
        "'><query xmlns='{DISCO_INFO_NS}' node='{PEP_NODE}#{CAPS_VERSION}'>{CAPABILITIES}</query></iq>"
    )
    .map_err(|_| failure("xml_encode"))?;
    Ok(stanza)
}

/// Gives a node its first item, with an ID that no operation has.
pub(crate) fn publish_first(payload: &str) -> BenchResult<String> {
    let mut stanza = String::new();
    publish(&mut stanza, "first", payload)?;
    Ok(stanza)
}

/// The item has the ID of the request, so that its notifications name the operation.
pub(super) fn publish(stanza: &mut String, id: impl Display, payload: &str) -> BenchResult<()> {
    write!(
        stanza,
        "<iq type='set' id='{id}'><pubsub xmlns='{PUBSUB_NS}'><publish node='{PEP_NODE}'><item id='{id}'><data xmlns='{PEP_NODE}'>{payload}</data></item></publish></pubsub></iq>"
    )
    .map_err(|_| failure("xml_encode"))
}

pub(super) fn stream_header(domain: &str) -> BenchResult<String> {
    let mut header = String::from(
        "<stream:stream xmlns='jabber:client' xmlns:stream='http://etherx.jabber.org/streams' version='1.0' to='",
    );
    escape(&mut header, domain)?;
    header.push_str("'>");
    Ok(header)
}

pub(crate) fn room_join(room: &str, nickname: &str) -> BenchResult<String> {
    let mut stanza = String::from("<presence to='");
    escape(&mut stanza, room)?;
    stanza.push('/');
    escape(&mut stanza, nickname)?;
    stanza.push_str("'><x xmlns='");
    stanza.push_str(MUC_NS);
    stanza.push_str("'/></presence>");
    Ok(stanza)
}

/// The owner's submission that opens a new room.
pub(crate) fn room_configuration(room: &str, persistent: bool) -> BenchResult<String> {
    let mut stanza = String::from("<iq type='set' to='");
    escape(&mut stanza, room)?;
    stanza.push_str("' id='");
    stanza.push_str(ROOM_SETUP_ID);
    stanza.push_str("'><query xmlns='");
    stanza.push_str(MUC_OWNER_NS);
    stanza.push_str("'><x xmlns='jabber:x:data' type='submit'");
    stanza.push_str(if persistent {
        "><field var='muc#roomconfig_persistentroom'><value>1</value></field></x>"
    } else {
        "/>"
    });
    stanza.push_str("</query></iq>");
    Ok(stanza)
}

pub(super) async fn next<R: AsyncRead + Unpin>(parser: &mut Parser<R>) -> BenchResult<Event> {
    parser
        .next_event()
        .await
        .map_err(|error| {
            failure(
                if error.is_transport_error() || matches!(error, ParseError::UnexpectedEof) {
                    "xml_read"
                } else {
                    "xml_protocol"
                },
            )
        })?
        .ok_or_else(|| failure("stream_ended"))
}

pub(super) async fn features<R: AsyncRead + Unpin>(
    parser: &mut Parser<R>,
    domain: &str,
    name: &str,
    namespace: &str,
) -> BenchResult<()> {
    match next(parser).await? {
        StreamEvent::StreamStart {
            header,
            content_namespace,
            ..
        } => {
            let root = header
                .value()
                .resolve(header.arena())
                .map_err(|_| failure("xml_arena"))?;
            if content_namespace != CLIENT_NAMESPACE
                || attr(&root, "version")? != Some("1.0")
                || attr(&root, "from")? != Some(domain)
            {
                return Err(failure("stream_identity"));
            }
        }
        _ => return Err(failure("stream_header")),
    }
    match next(parser).await? {
        StreamEvent::Element(parsed) => {
            let root = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            if root.name() != "features" || root.namespace() != STREAM_NAMESPACE {
                return Err(failure("stream_features"));
            }
            let feature = root
                .child(name, namespace)
                .map_err(|_| failure("xml_arena"))?
                .ok_or_else(|| failure("required_feature_missing"))?;
            if name == "mechanisms" {
                let mut found = false;
                for child in feature.children().map_err(|_| failure("xml_arena"))? {
                    if let NodeRef::Element(child) = child.map_err(|_| failure("xml_arena"))?
                        && child.name() == "mechanism"
                        && child.namespace() == SASL_NS
                        && child.text().map_err(|_| failure("xml_arena"))? == Some("SCRAM-SHA-256")
                    {
                        found = true;
                    }
                }
                if !found {
                    return Err(failure("scram_mechanism_missing"));
                }
            }
            Ok(())
        }
        _ => Err(failure("stream_features")),
    }
}

pub(super) async fn sasl<R: AsyncRead + Unpin>(
    parser: &mut Parser<R>,
    name: &str,
) -> BenchResult<zeroize::Zeroizing<String>> {
    match next(parser).await? {
        StreamEvent::Element(parsed) => {
            let root = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            if root.name() != name || root.namespace() != SASL_NS {
                return Err(failure("authentication_failed"));
            }
            let text = root
                .text()
                .map_err(|_| failure("xml_arena"))?
                .ok_or_else(|| failure("scram_encoding"))?;
            if text.len() > 4096usize.div_ceil(3) * 4 {
                return Err(failure("scram_size"));
            }
            Ok(zeroize::Zeroizing::new(text.to_owned()))
        }
        _ => Err(failure("authentication_failed")),
    }
}

pub(super) async fn proceed<R: AsyncRead + Unpin>(parser: &mut Parser<R>) -> BenchResult<()> {
    match next(parser).await? {
        StreamEvent::Element(parsed) => {
            let root = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            if root.name() == "proceed"
                && root.namespace() == TLS_NS
                && root
                    .children()
                    .map_err(|_| failure("xml_arena"))?
                    .next()
                    .is_none()
            {
                Ok(())
            } else {
                Err(failure("starttls_rejected"))
            }
        }
        _ => Err(failure("starttls_rejected")),
    }
}

pub(super) async fn binding<R: AsyncRead + Unpin>(
    parser: &mut Parser<R>,
    expected: &str,
) -> BenchResult<String> {
    match next(parser).await? {
        StreamEvent::Stanza(parsed) => {
            let stanza = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            if stanza.stanza_type() != StanzaType::Iq(IqType::Result)
                || stanza.id().map_err(|_| failure("xml_arena"))? != Some("bind")
            {
                return Err(failure("binding_failed"));
            }
            let mut children = stanza.children().map_err(|_| failure("xml_arena"))?;
            let bind = children
                .next()
                .ok_or_else(|| failure("binding_failed"))?
                .map_err(|_| failure("xml_arena"))?;
            if children.next().is_some() || bind.name() != "bind" || bind.namespace() != BIND_NS {
                return Err(failure("binding_failed"));
            }
            let mut jid = None;
            for child in bind.children().map_err(|_| failure("xml_arena"))? {
                match child.map_err(|_| failure("xml_arena"))? {
                    NodeRef::Element(element)
                        if jid.is_none()
                            && element.name() == "jid"
                            && element.namespace() == BIND_NS =>
                    {
                        jid = Some(element)
                    }
                    NodeRef::Text(text)
                        if text
                            .bytes()
                            .all(|byte| matches!(byte, b' ' | b'\t' | b'\r' | b'\n')) => {}
                    _ => return Err(failure("binding_failed")),
                }
            }
            let Some(jid) = jid else {
                return Err(failure("binding_failed"));
            };
            let jid = canonical_jid(
                jid.text()
                    .map_err(|_| failure("xml_arena"))?
                    .ok_or_else(|| failure("binding_failed"))?,
            )?;
            if jid != expected {
                return Err(failure("binding_identity"));
            }
            Ok(jid)
        }
        _ => Err(failure("binding_failed")),
    }
}

pub(super) fn received(
    event: Event,
    bound_jid: &str,
    route: Option<&ReceiveRoute>,
) -> BenchResult<ReceivedEvent> {
    let kind = match event {
        StreamEvent::StreamEnd => ReceivedKind::StreamEnd,
        StreamEvent::Stanza(parsed) => {
            let stanza = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            let correlation = stanza
                .id()
                .map_err(|_| failure("xml_arena"))?
                .and_then(CorrelationId::parse);
            if stanza.stanza_type().is_error() {
                let condition = stanza
                    .child("error", CLIENT_NAMESPACE)
                    .map_err(|_| failure("xml_arena"))?
                    .map(|error| error_condition(&error))
                    .transpose()?
                    .unwrap_or("undefined-condition");
                ReceivedKind::StanzaError {
                    correlation,
                    condition,
                }
            } else if stanza.stanza_type() == StanzaType::Message(MessageType::Chat) {
                let from = stanza
                    .from()
                    .map_err(|_| failure("xml_arena"))?
                    .map(|v| v.as_str().to_owned());
                let to = stanza
                    .to()
                    .map_err(|_| failure("xml_arena"))?
                    .map(|v| v.as_str().to_owned());
                let body = body(&stanza)?.unwrap_or(BodyValidation {
                    bytes: 0,
                    ascii_x: false,
                });
                let route_valid = to.as_deref() == Some(bound_jid)
                    && from.as_deref().is_some_and(|value| value.contains('/'))
                    && route.is_none_or(|route| {
                        from.as_deref() == Some(route.from.as_str())
                            && body.bytes == route.body_bytes
                            && body.ascii_x
                    });
                ReceivedKind::Chat {
                    correlation,
                    from,
                    to,
                    body,
                    route_valid,
                }
            } else {
                ReceivedKind::Unexpected
            }
        }
        StreamEvent::Element(parsed) => {
            let root = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| failure("xml_arena"))?;
            if root.name() == "error" && root.namespace() == STREAM_NAMESPACE {
                ReceivedKind::StreamError
            } else {
                ReceivedKind::Unexpected
            }
        }
        _ => ReceivedKind::Unexpected,
    };
    Ok(ReceivedEvent {
        at: tokio::time::Instant::now(),
        kind,
    })
}

/// Returns None for a stanza that the reader drops.
pub(super) fn room_received(
    event: Event,
    bound_jid: &str,
    route: &RoomRoute,
) -> BenchResult<Option<ReceivedEvent>> {
    if let StreamEvent::Stanza(parsed) = &event {
        let stanza = parsed
            .value()
            .resolve(parsed.arena())
            .map_err(|_| failure("xml_arena"))?;
        if !stanza.stanza_type().is_error() {
            return Ok(
                room_kind(&stanza, bound_jid, route)?.map(|kind| ReceivedEvent {
                    at: tokio::time::Instant::now(),
                    kind,
                }),
            );
        }
    }
    received(event, bound_jid, None).map(Some)
}

fn room_kind<R: ArenaRead>(
    stanza: &StanzaRef<'_, R>,
    bound_jid: &str,
    route: &RoomRoute,
) -> BenchResult<Option<ReceivedKind>> {
    let from = stanza
        .from()
        .map_err(|_| failure("xml_arena"))?
        .map(|jid| jid.as_str());
    let Some(nickname) = from.and_then(|from| {
        let rest = from.strip_prefix(route.room.as_str())?;
        if rest.is_empty() {
            Some(None)
        } else {
            rest.strip_prefix('/').map(Some)
        }
    }) else {
        return Ok(Some(ReceivedKind::Unexpected));
    };
    let own = nickname == Some(route.nickname.as_str());
    Ok(match stanza.stanza_type() {
        StanzaType::Presence(PresenceType::Available) => {
            let (joined, created) = if own {
                join_statuses(stanza)?
            } else {
                (false, false)
            };
            joined.then_some(ReceivedKind::RoomJoined { created })
        }
        StanzaType::Presence(PresenceType::Unavailable) => own.then_some(ReceivedKind::Unexpected),
        StanzaType::Iq(IqType::Result)
            if nickname.is_none()
                && stanza.id().map_err(|_| failure("xml_arena"))? == Some(ROOM_SETUP_ID) =>
        {
            Some(ReceivedKind::RoomConfigured)
        }
        StanzaType::Message(MessageType::Groupchat) => match (body(stanza)?, nickname) {
            (None, _) => None,
            (Some(body), Some(nickname)) => Some(ReceivedKind::Groupchat {
                correlation: stanza
                    .id()
                    .map_err(|_| failure("xml_arena"))?
                    .and_then(CorrelationId::parse),
                sender: account_of(nickname),
                valid: stanza
                    .to()
                    .map_err(|_| failure("xml_arena"))?
                    .is_some_and(|to| to.as_str() == bound_jid)
                    && body.ascii_x
                    && body.bytes == route.body_bytes,
            }),
            (Some(_), None) => Some(ReceivedKind::Unexpected),
        },
        _ => Some(ReceivedKind::Unexpected),
    })
}

/// Whether a presence carries the status of the receiver's own join, and whether that join created the room.
fn join_statuses<R: ArenaRead>(stanza: &StanzaRef<'_, R>) -> BenchResult<(bool, bool)> {
    let (mut own, mut created) = (false, false);
    let Some(user) = stanza
        .child("x", MUC_USER_NS)
        .map_err(|_| failure("xml_arena"))?
    else {
        return Ok((own, created));
    };
    for node in user.children().map_err(|_| failure("xml_arena"))? {
        if let NodeRef::Element(status) = node.map_err(|_| failure("xml_arena"))?
            && status.name() == "status"
            && status.namespace() == MUC_USER_NS
        {
            match attr(&status, "code")? {
                Some("110") => own = true,
                Some("201") => created = true,
                _ => {}
            }
        }
    }
    Ok((own, created))
}

fn account_of(nickname: &str) -> Option<u32> {
    let digits = nickname.strip_prefix('o')?;
    let padded = digits.len() > 1 && digits.starts_with('0');
    (!padded && digits.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| digits.parse().ok())
        .flatten()
}

/// Returns None for a stanza that the reader drops.
pub(super) fn pep_received(
    event: Event,
    bound_jid: &str,
    route: &PepRoute,
) -> BenchResult<Option<ReceivedEvent>> {
    if let StreamEvent::Stanza(parsed) = &event {
        let stanza = parsed
            .value()
            .resolve(parsed.arena())
            .map_err(|_| failure("xml_arena"))?;
        if !stanza.stanza_type().is_error() {
            return Ok(
                pep_kind(&stanza, bound_jid, route)?.map(|kind| ReceivedEvent {
                    at: tokio::time::Instant::now(),
                    kind,
                }),
            );
        }
    }
    received(event, bound_jid, None).map(Some)
}

fn pep_kind<R: ArenaRead>(
    stanza: &StanzaRef<'_, R>,
    bound_jid: &str,
    route: &PepRoute,
) -> BenchResult<Option<ReceivedKind>> {
    let from = stanza
        .from()
        .map_err(|_| failure("xml_arena"))?
        .map(|jid| jid.as_str());
    let own = bound_jid.split('/').next();
    let id = stanza.id().map_err(|_| failure("xml_arena"))?;
    Ok(Some(match stanza.stanza_type() {
        StanzaType::Presence(PresenceType::Available | PresenceType::Unavailable) => {
            return Ok(None);
        }
        StanzaType::Iq(IqType::Get)
            if stanza
                .child("query", DISCO_INFO_NS)
                .map_err(|_| failure("xml_arena"))?
                .is_some() =>
        {
            ReceivedKind::CapabilitiesRequest {
                id: id.unwrap_or_default().into(),
            }
        }
        StanzaType::Iq(IqType::Result) if from.is_none() || from == own => {
            ReceivedKind::Published {
                correlation: id.and_then(CorrelationId::parse),
            }
        }
        StanzaType::Message(MessageType::Headline) => {
            match stanza
                .child("event", PUBSUB_EVENT_NS)
                .map_err(|_| failure("xml_arena"))?
            {
                Some(event) => {
                    let (correlation, valid) = published_item(&event, route.item_bytes)?;
                    ReceivedKind::Notification {
                        correlation,
                        owner: from.and_then(|from| route.accounts.get(from).copied()),
                        newest: stanza
                            .child("delay", DELAY_NS)
                            .map_err(|_| failure("xml_arena"))?
                            .is_some(),
                        valid: valid
                            && stanza
                                .to()
                                .map_err(|_| failure("xml_arena"))?
                                .is_some_and(|to| to.as_str() == bound_jid),
                    }
                }
                None => ReceivedKind::Unexpected,
            }
        }
        _ => ReceivedKind::Unexpected,
    }))
}

/// The operation that published the only item of an event, and whether the node and the payload are right.
fn published_item<R: ArenaRead>(
    event: &ElementRef<'_, R>,
    item_bytes: usize,
) -> BenchResult<(Option<CorrelationId>, bool)> {
    let Some(items) = only_child(event, "items", PUBSUB_EVENT_NS)? else {
        return Ok((None, false));
    };
    let Some(item) = only_child(&items, "item", PUBSUB_EVENT_NS)? else {
        return Ok((None, false));
    };
    let valid = attr(&items, "node")? == Some(PEP_NODE)
        && match only_child(&item, "data", PEP_NODE)? {
            Some(data) => payload(&data)? == (item_bytes, true),
            None => false,
        };
    Ok((attr(&item, "id")?.and_then(CorrelationId::parse), valid))
}

fn only_child<'a, R: ArenaRead>(
    parent: &ElementRef<'a, R>,
    name: &str,
    namespace: &str,
) -> BenchResult<Option<ElementRef<'a, R>>> {
    let mut children = parent.children().map_err(|_| failure("xml_arena"))?;
    let child = children
        .next()
        .transpose()
        .map_err(|_| failure("xml_arena"))?;
    Ok(match (child, children.next()) {
        (Some(NodeRef::Element(child)), None)
            if child.name() == name && child.namespace() == namespace =>
        {
            Some(child)
        }
        _ => None,
    })
}

/// The length of the text in an element, and whether the element holds only `x` characters.
fn payload<R: ArenaRead>(element: &ElementRef<'_, R>) -> BenchResult<(usize, bool)> {
    Ok(match element.text().map_err(|_| failure("xml_arena"))? {
        Some(text) => (text.len(), text.bytes().all(|byte| byte == b'x')),
        None => (
            0,
            element
                .children()
                .map_err(|_| failure("xml_arena"))?
                .next()
                .is_none(),
        ),
    })
}

/// None without a body. Only a single body of `x` characters is `ascii_x`.
fn body<R: ArenaRead>(stanza: &StanzaRef<'_, R>) -> BenchResult<Option<BodyValidation>> {
    let mut bodies = 0;
    let mut bytes = 0;
    let mut valid = false;
    for child in stanza.children().map_err(|_| failure("xml_arena"))? {
        let child = child.map_err(|_| failure("xml_arena"))?;
        if child.name() == "body" && child.namespace() == CLIENT_NAMESPACE {
            bodies += 1;
            (bytes, valid) = payload(&child)?;
        }
    }
    Ok((bodies > 0).then_some(BodyValidation {
        bytes,
        ascii_x: valid && bodies == 1,
    }))
}

fn attr<'a, R: ArenaRead>(element: &ElementRef<'a, R>, name: &str) -> BenchResult<Option<&'a str>> {
    element
        .attribute(name, "")
        .map_err(|_| failure("xml_arena"))
}

fn error_condition<R: ArenaRead>(element: &ElementRef<'_, R>) -> BenchResult<&'static str> {
    for node in element.children().map_err(|_| failure("xml_arena"))? {
        if let NodeRef::Element(child) = node.map_err(|_| failure("xml_arena"))?
            && child.namespace() == "urn:ietf:params:xml:ns:xmpp-stanzas"
        {
            return Ok(match child.name() {
                "service-unavailable" => "service-unavailable",
                "resource-constraint" => "resource-constraint",
                "forbidden" => "forbidden",
                "not-allowed" => "not-allowed",
                "item-not-found" => "item-not-found",
                "jid-malformed" => "jid-malformed",
                _ => "undefined-condition",
            });
        }
    }
    Ok("undefined-condition")
}
