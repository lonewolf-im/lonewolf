// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ChunkAllocator};
use lonewolf_xmpp::jid::JidRef;
use lonewolf_xmpp::parser::Parsed;
use lonewolf_xmpp::stanza::{
    BuildError, RejectedStanza, RoutedStanza, Stanza, StanzaKind, StanzaNamespace,
};
use lonewolf_xmpp::stream::StreamErrorCondition;

use crate::stages::ingress::delay;

/// An address attribute of a stanza from a server or component.
#[derive(Clone, Copy)]
pub(crate) enum PeerAddress<'a> {
    Missing,
    Invalid,
    Valid(JidRef<'a>),
}

impl<'a> From<Option<JidRef<'a>>> for PeerAddress<'a> {
    fn from(address: Option<JidRef<'a>>) -> Self {
        address.map_or(Self::Missing, Self::Valid)
    }
}

impl PeerAddress<'_> {
    pub(crate) fn is_missing(self) -> bool {
        matches!(self, Self::Missing)
    }

    /// Reports an address known to be outside `domain`, which an invalid one never is.
    pub(crate) fn is_outside(self, domain: &str) -> bool {
        matches!(self, Self::Valid(address) if address.domainpart() != domain)
    }
}

pub(crate) enum Converted<A: ChunkAllocator> {
    Stanza(RoutedStanza<A>),
    Refused(Refused<A>),
}

/// Converts a stanza to `jabber:client`, or refuses it if it exceeds a limit only then.
pub(crate) fn convert<A: ChunkAllocator + Clone>(
    parsed: Parsed<Stanza, A>,
    allocator: &A,
    served: impl Fn(&str) -> bool + Copy,
) -> Result<Converted<A>, StreamErrorCondition> {
    let (source, mut arena) = parsed.into_parts();
    let converted = source
        .rescope_derive_in(StanzaNamespace::Client, &mut arena)
        .and_then(|stanza| delay::discard_forged(stanza, &mut arena, served));
    match converted {
        Ok(stanza) => Ok(Converted::Stanza(RoutedStanza::from_parts(stanza, arena))),
        Err(error) if error.exceeds_stanza_limit() => Refused::exceeding(source, &arena, allocator)
            .map(Converted::Refused)
            .map_err(|_| StreamErrorCondition::InternalServerError),
        Err(_) => Err(StreamErrorCondition::InternalServerError),
    }
}

/// A stanza from a server or component that is dropped, with what a reply to its sender needs.
pub(crate) struct Refused<A: ChunkAllocator> {
    stanza: RejectedStanza,
    arena: Arena<A>,
}

impl<A: ChunkAllocator> From<Parsed<RejectedStanza, A>> for Refused<A> {
    fn from(parsed: Parsed<RejectedStanza, A>) -> Self {
        let (stanza, arena) = parsed.into_parts();
        Self { stanza, arena }
    }
}

impl<A: ChunkAllocator + Clone> Refused<A> {
    fn exceeding(source: Stanza, full: &Arena<A>, allocator: &A) -> Result<Self, BuildError> {
        let mut arena = Arena::try_new_in(Default::default(), allocator.clone())?;
        let stanza = RejectedStanza::exceeding_limit_in(&source.resolve(full)?, &mut arena)?;
        Ok(Self { stanza, arena })
    }

    pub(crate) fn kind(&self) -> StanzaKind {
        self.stanza.kind()
    }

    pub(crate) fn namespace(&self) -> StanzaNamespace {
        self.stanza.namespace()
    }

    pub(crate) fn sender(&self) -> Result<PeerAddress<'_>, StreamErrorCondition> {
        if self.stanza.invalid_from() {
            return Ok(PeerAddress::Invalid);
        }
        self.stanza
            .from(&self.arena)
            .map(PeerAddress::from)
            .map_err(|_| StreamErrorCondition::InternalServerError)
    }

    pub(crate) fn recipient(&self) -> Result<PeerAddress<'_>, StreamErrorCondition> {
        if self.stanza.invalid_to() {
            return Ok(PeerAddress::Invalid);
        }
        self.stanza
            .to(&self.arena)
            .map(PeerAddress::from)
            .map_err(|_| StreamErrorCondition::InternalServerError)
    }

    /// Returns the error for the sender, which comes from `server` if the recipient's address is invalid.
    pub(crate) fn reply(
        &self,
        server: &str,
        allocator: &A,
    ) -> Result<Option<RoutedStanza<A>>, StreamErrorCondition> {
        if !self.is_answered() {
            return Ok(None);
        }
        let mut output = Arena::try_new_in(Default::default(), allocator.clone())
            .map_err(|_| StreamErrorCondition::InternalServerError)?;
        let reply = self
            .stanza
            .error_copied_in(&self.arena, server, StanzaNamespace::Client, &mut output)
            .map_err(|_| StreamErrorCondition::InternalServerError)?;
        Ok(Some(RoutedStanza::from_parts(reply, output)))
    }

    /// A refused presence gets no reply, because a room on another server can take a presence error as a
    /// sign that the occupant is gone and remove them.
    fn is_answered(&self) -> bool {
        self.stanza.kind() != StanzaKind::Presence
            && self.stanza.can_reply()
            && !self.stanza.invalid_from()
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use lonewolf_util::arena::ChunkAllocator;
    use lonewolf_xmpp::parser::{MAX_ATTRIBUTES_PER_ELEMENT, MAX_STANZA_ELEMENTS};
    use lonewolf_xmpp::stanza::{RoutedStanza, StanzaErrorCondition};

    use crate::stages::ingress::peer_rejection_reply;

    pub(crate) const POLICY_VIOLATION: &str = "<error type=\"wait\"><policy-violation xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">The request violates a server policy. Change the request before retrying.</text></error>";
    pub(crate) const JID_MALFORMED: &str = "<error type=\"modify\"><jid-malformed xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">An address is invalid. Use a valid XMPP address.</text></error>";

    /// Each kind of stanza, with whether its refusal gets a reply.
    pub(crate) const REFUSED_TYPES: [(&str, &str, bool); 13] = [
        ("message", "", true),
        ("message", "type='chat'", true),
        ("message", "type='groupchat'", true),
        ("message", "type='error'", false),
        ("presence", "", false),
        ("presence", "type='unavailable'", false),
        ("presence", "type='subscribe'", false),
        ("presence", "type='probe'", false),
        ("presence", "type='error'", false),
        ("iq", "type='get'", true),
        ("iq", "type='set'", true),
        ("iq", "type='result'", false),
        ("iq", "type='error'", false),
    ];

    /// Whether the error reply that repeats `stanza` fits the memory limit.
    pub(crate) fn copy_with_an_error<A: ChunkAllocator + Clone + Default>(
        stanza: &RoutedStanza<A>,
    ) -> bool {
        let condition = StanzaErrorCondition::ServiceUnavailable;
        peer_rejection_reply(
            &A::default(),
            stanza,
            condition,
            None,
            condition.default_text(),
        )
        .is_ok()
    }

    /// Content that only fits the memory limit until it is converted to `jabber:client`.
    pub(crate) fn unconvertible() -> String {
        format!("<x>{}</x>", "<a>t</a>t".repeat(MAX_STANZA_ELEMENTS - 100))
    }

    /// Content that gives its stanza `elements` elements, with `attributes` on most of them.
    pub(crate) fn counted(elements: usize, attributes: &str) -> String {
        let children = format!("<a{attributes}/>").repeat(elements - 2);
        format!("<x xmlns='urn:x'>{children}</x>")
    }

    /// Finds the largest stanza that is accepted under the memory limit, and checks a copy of each accepted one.
    ///
    /// `copied` returns `None` for a refused stanza, or whether a copy with an error fits.
    pub(crate) async fn assert_accepted_stanzas_can_be_copied<E>(
        mut copied: impl AsyncFnMut(String) -> Result<Option<bool>, E>,
    ) -> Result<(), E> {
        let (mut accepted, mut refused) = (2, MAX_STANZA_ELEMENTS);
        while refused - accepted > 1 {
            let elements = usize::midpoint(accepted, refused);
            match copied(counted(elements, " a='' b='' c='' d='' e=''")).await? {
                Some(fits) => {
                    assert!(fits, "{elements}");
                    accepted = elements;
                }
                None => refused = elements,
            }
        }
        assert!(accepted > 2 && refused < MAX_STANZA_ELEMENTS);
        Ok(())
    }

    /// Attributes and content for a stanza that exceeds a limit at a different point each.
    pub(crate) fn excesses() -> [(&'static str, String, String); 3] {
        let attributes: String = (0..=MAX_ATTRIBUTES_PER_ELEMENT)
            .map(|index| format!(" a{index}=''"))
            .collect();
        [
            ("root tag", attributes.clone(), String::new()),
            ("child", String::new(), format!("<a{attributes}/>")),
            ("conversion", String::new(), unconvertible()),
        ]
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use compio::runtime::Runtime;
    use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};
    use lonewolf_xmpp::parser::{ParserConfig, StreamEvent, XmppParser};

    use super::*;
    use crate::stages::ingress::peer::PEER_ARENA;
    use crate::test_allocator::ReservedBytes;

    #[test]
    fn a_refusal_is_answered_whatever_the_length_of_the_id_that_it_keeps()
    -> Result<(), Box<dyn std::error::Error>> {
        Runtime::new()?.block_on(async {
            let mut outcomes = [0, 0];
            let full = PEER_ARENA.max_reserved_bytes.get();
            for spare in [0, 4, 8, 16, 32, 64].map(|kib| kib * 1024) {
                let input = format!(
                    "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server'><message from='u@peer.test/r' to='v@local.test' id='{}'><a xmlns='urn:x'>{}</a></message>",
                    "i".repeat(full - spare),
                    test_support::excesses()[1].2
                );
                let mut parser = XmppParser::new(
                    input.as_bytes(),
                    ParserConfig {
                        max_stanza_bytes: NonZeroUsize::new(input.len()).ok_or("limit")?,
                        arena: PEER_ARENA,
                    },
                    GlobalChunkAllocator,
                )
                .refuse_excess_per_stanza();
                parser.next_event().await?;
                let Some(StreamEvent::RejectedStanza(parsed)) = parser.next_event().await? else {
                    return Err("expected a refusal".into());
                };
                let answerable = parsed.value().can_reply();
                let reply = Refused::from(parsed)
                    .reply("local.test", &GlobalChunkAllocator)
                    .map_err(|_| "reply failed")?;
                assert_eq!(reply.is_some(), answerable, "{spare}");
                outcomes[usize::from(answerable)] += 1;
            }
            assert!(outcomes.iter().all(|count| *count > 0), "{outcomes:?}");
            Ok(())
        })
    }

    #[test]
    fn a_refused_conversion_keeps_only_what_the_reply_needs()
    -> Result<(), Box<dyn std::error::Error>> {
        Runtime::new()?.block_on(async {
            let allocator = Arc::new(ReservedBytes::default());
            let input = format!(
                "<stream:stream xmlns:stream='http://etherx.jabber.org/streams' xmlns='jabber:server'><message from='u@peer.test/r' to='v@local.test' id='refused'>{}</message>",
                test_support::unconvertible()
            );
            let mut parser = XmppParser::new(
                input.as_bytes(),
                ParserConfig {
                    max_stanza_bytes: NonZeroUsize::new(524_288).ok_or("limit")?,
                    arena: ArenaConfig::default(),
                },
                Arc::clone(&allocator),
            );
            parser.next_event().await?;
            let Some(StreamEvent::Stanza(parsed)) = parser.next_event().await? else {
                return Err("expected a stanza that fits until its conversion".into());
            };
            assert!(allocator.live() > 1024 * 1024);
            let Ok(Converted::Refused(refused)) = convert(parsed, &allocator, |_| false) else {
                return Err("expected a refusal".into());
            };
            assert!(allocator.live() < 64 * 1024, "{}", allocator.live());
            let reply = refused
                .reply("local.test", &allocator)
                .map_err(|_| "reply failed")?
                .ok_or("missing reply")?;
            assert_eq!(reply.resolve()?.id()?, Some("refused"));
            Ok(())
        })
    }
}
