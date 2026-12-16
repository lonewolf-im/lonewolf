// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::ChunkAllocator;
use lonewolf_xmpp::parser::StreamEvent;
use lonewolf_xmpp::stanza::StanzaNamespace;
use lonewolf_xmpp::stream::StreamErrorCondition;

use super::ingress::Context;
use super::metrics::{ComponentMetrics, StreamClose};
use crate::router::RoutedStanza;
use crate::stages::ingress::peer::refusal::{Converted, PeerAddress, Refused, convert};

pub(crate) fn violation_close(condition: StreamErrorCondition) -> StreamClose {
    match condition {
        StreamErrorCondition::ImproperAddressing => StreamClose::ImproperAddressing,
        StreamErrorCondition::InvalidFrom => StreamClose::InvalidFrom,
        StreamErrorCondition::InvalidNamespace => StreamClose::InvalidNamespace,
        StreamErrorCondition::UnsupportedStanzaType => StreamClose::UnsupportedStanzaType,
        StreamErrorCondition::InternalServerError => StreamClose::InternalError,
        _ => StreamClose::ProtocolError,
    }
}

pub(crate) fn validate<'a>(
    namespace: StanzaNamespace,
    from: impl Into<PeerAddress<'a>>,
    to: impl Into<PeerAddress<'a>>,
    domain: &str,
) -> Result<(), StreamErrorCondition> {
    let (from, to) = (from.into(), to.into());
    if namespace != StanzaNamespace::ComponentAccept {
        return Err(StreamErrorCondition::InvalidNamespace);
    }
    if from.is_missing() || to.is_missing() {
        return Err(StreamErrorCondition::ImproperAddressing);
    }
    if from.is_outside(domain) {
        return Err(StreamErrorCondition::InvalidFrom);
    }
    Ok(())
}

pub(crate) async fn process<A, F>(
    event: StreamEvent<A>,
    domain: &str,
    metrics: &ComponentMetrics,
    context: &Context<A>,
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
                    domain,
                )?;
                metrics.stanza_received(view.kind());
            }
            match convert(parsed, &context.allocator, |served| {
                served != domain && context.router.serves_domain(served)
            })? {
                Converted::Stanza(stanza) => deliver(stanza).await,
                Converted::Refused(refused) => refuse(&refused, domain, context),
            }
        }
        StreamEvent::RejectedStanza(parsed) => {
            let refused = Refused::from(parsed);
            validate(
                refused.namespace(),
                refused.sender()?,
                refused.recipient()?,
                domain,
            )?;
            metrics.stanza_received(refused.kind());
            refuse(&refused, domain, context)
        }
        StreamEvent::Element(parsed) => {
            let element = parsed
                .value()
                .resolve(parsed.arena())
                .map_err(|_| StreamErrorCondition::InternalServerError)?;
            if matches!(element.name(), "message" | "iq" | "presence")
                && element.namespace() != "jabber:component:accept"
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
    domain: &str,
    context: &Context<A>,
) -> Result<(), StreamErrorCondition> {
    if let Some(reply) = refused.reply(context.router.default_host(), &context.allocator)? {
        let _ = context.registry.reply(domain, context.connection_id, reply);
    }
    Ok(())
}

#[cfg(test)]
mod tests;
