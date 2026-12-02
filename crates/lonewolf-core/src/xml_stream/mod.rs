// SPDX-License-Identifier: Apache-2.0

use lonewolf_util::arena::{Arena, ArenaRead, ChunkAllocator, HandleError};
use lonewolf_xmpp::parser::StreamEvent;
use lonewolf_xmpp::stanza::{
    CopyError, IqType, NodeRef, RoutedStanza, STANZA_ERROR_NAMESPACE, STREAM_NAMESPACE, Stanza,
    StanzaErrorClass, StanzaErrorCondition, StanzaNamespace, StanzaRef, StanzaType,
    error_element_in, error_element_with_class_in,
};
use lonewolf_xmpp::stream::{STREAM_ERROR_NAMESPACE, StreamError, StreamErrorCondition};

pub(crate) mod limiter;
pub(crate) mod parse;
pub(crate) mod reader;
pub(crate) mod traffic;
pub(crate) mod writer;

pub(crate) const STREAM_FOOTER: &str = "</stream:stream>";

/// Counts the bytes a stream in `namespace` writes and stops once the count passes `limit`.
///
/// Returns `limit + 1` for a longer stanza.
#[cfg(test)]
pub(crate) fn serialized_len<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    namespace: StanzaNamespace,
    limit: usize,
) -> Option<usize> {
    stanza.resolve().ok()?.written_len_as(namespace, limit).ok()
}

/// Arenas that reserve no more than this are never copied before queueing.
const COMPACTION_FLOOR: usize = 16 * 1024;
/// A queue charges one part in this many of a stanza's retained storage.
const RETENTION_RATIO: usize = 4;

/// Returns the bytes a queue charges for the storage a stanza keeps alive.
///
/// Stanzas built together in one arena each answer for an equal part of it.
///
/// A queue that charges at least this much per entry keeps its retained storage within
/// `RETENTION_RATIO` times its byte budget, plus the entry it always admits when empty.
pub(crate) fn retained_charge<A: ChunkAllocator>(stanza: &RoutedStanza<A>) -> usize {
    stanza.retained_share() / RETENTION_RATIO
}

/// Copies a stanza into a smaller arena when its arena reserves far more than a copy needs.
///
/// Stanzas in arenas up to `COMPACTION_FLOOR` and stanzas whose structure
/// dominates their storage are returned unchanged, without allocating. A copy that
/// does not need at most three quarters of the original storage is discarded.
/// A stanza that was examined once is returned later without a further walk.
pub(crate) fn compact<A: ChunkAllocator + Clone>(stanza: RoutedStanza<A>) -> RoutedStanza<A> {
    let reserved = stanza.retained_bytes();
    if stanza.is_settled() || reserved <= COMPACTION_FLOOR {
        return stanza;
    }
    let limit = reserved / RETENTION_RATIO;
    let worthwhile = stanza
        .resolve()
        .and_then(|view| view.compact_estimate(limit))
        .is_ok_and(|estimate| estimate <= limit);
    if !worthwhile {
        return stanza.settled();
    }
    match stanza.copied_within(reserved / 4 * 3) {
        Ok(copy) => copy,
        Err(CopyError::DoesNotFit) => stanza.settled(),
        Err(CopyError::OutOfMemory) => stanza,
    }
}

/// Returns the bytes a queue charges: the written length or, if larger, the retained-storage charge.
///
/// The retained-storage charge never exceeds `limit`, so an empty queue accepts every stanza
/// whose written length fits. A longer stanza reports `limit + 1`.
#[cfg(test)]
pub(crate) fn charged_len<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    namespace: StanzaNamespace,
    limit: usize,
) -> Option<usize> {
    serialized_len(stanza, namespace, limit).map(|len| {
        if len > limit {
            len
        } else {
            len.max(retained_charge(stanza).min(limit))
        }
    })
}

/// Like [`charged_len`], and also returns the most declarations that the written stanza keeps in scope.
pub(crate) fn charged_extent<A: ChunkAllocator>(
    stanza: &RoutedStanza<A>,
    namespace: StanzaNamespace,
    limit: usize,
) -> Option<(usize, usize)> {
    let extent = stanza
        .resolve()
        .ok()?
        .written_extent_as(namespace, limit)
        .ok()?;
    let len = if extent.len > limit {
        extent.len
    } else {
        extent.len.max(retained_charge(stanza).min(limit))
    };
    Some((len, extent.declarations))
}

fn defined_condition(answer: &StanzaRef<'_, impl ArenaRead>) -> Option<StanzaErrorCondition> {
    let error = answer.child("error", answer.namespace().as_str()).ok()??;
    error.children().ok()?.find_map(|child| {
        let NodeRef::Element(child) = child.ok()? else {
            return None;
        };
        (child.namespace() == STANZA_ERROR_NAMESPACE)
            .then(|| StanzaErrorCondition::from_name(child.name()))
            .flatten()
    })
}

/// Builds the payload-free error that takes the place of an IQ answer that cannot be sent.
///
/// An error answer keeps its defined condition and that condition's usual type. Any other answer
/// gets `resource-constraint` with type `cancel`, since the same answer would be refused again.
/// Returns nothing for any other stanza or when the answer lacks an ID or addresses.
pub(crate) fn refusal_of_answer<A: ChunkAllocator + Clone>(
    answer: &RoutedStanza<A>,
) -> Option<RoutedStanza<A>> {
    let view = answer.resolve().ok()?;
    let kept = match view.stanza_type() {
        StanzaType::Iq(IqType::Result) => None,
        StanzaType::Iq(IqType::Error) => defined_condition(&view),
        _ => return None,
    };
    let id = view.id().ok()??;
    let mut arena = Arena::try_new_in(Default::default(), answer.allocator().clone()).ok()?;
    let from = view.from().ok()??.clone_in(&mut arena).ok()?;
    let to = view.to().ok()??.clone_in(&mut arena).ok()?;
    let error = match kept {
        Some(condition) => error_element_in(
            view.namespace(),
            condition,
            None,
            condition.default_text(),
            &mut arena,
        ),
        None => {
            let condition = StanzaErrorCondition::ResourceConstraint;
            error_element_with_class_in(
                view.namespace(),
                condition,
                StanzaErrorClass::Cancel,
                None,
                condition.default_text(),
                &mut arena,
            )
        }
    }
    .ok()?;
    let refusal = Stanza::builder_in(StanzaType::Iq(IqType::Error), view.namespace(), &mut arena)
        .id(Some(id))
        .ok()?
        .lang(view.lang().ok()?)
        .ok()?
        .from(Some(from))
        .ok()?
        .to(Some(to))
        .ok()?
        .child(error)
        .ok()?
        .build()
        .ok()?;
    Some(RoutedStanza::from_parts(refusal, arena))
}

pub(crate) fn version_components(version: &str) -> Option<(&str, &str)> {
    let (major, minor) = version.split_once('.')?;
    if major.is_empty()
        || minor.is_empty()
        || !major.bytes().all(|digit| digit.is_ascii_digit())
        || !minor.bytes().all(|digit| digit.is_ascii_digit())
    {
        return None;
    }
    Some((normalized_component(major), normalized_component(minor)))
}

fn normalized_component(component: &str) -> &str {
    let normalized = component.trim_start_matches('0');
    if normalized.is_empty() {
        "0"
    } else {
        normalized
    }
}

pub(crate) fn escape_attribute(output: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '&' => output.push_str("&amp;"),
            '<' => output.push_str("&lt;"),
            '\'' => output.push_str("&apos;"),
            '"' => output.push_str("&quot;"),
            '\n' => output.push_str("&#xA;"),
            '\r' => output.push_str("&#xD;"),
            '\t' => output.push_str("&#x9;"),
            _ => output.push(ch),
        }
    }
}

pub(crate) fn stream_error_xml(condition: StreamErrorCondition) -> String {
    let mut xml = String::with_capacity(128);
    let _ = StreamError::new(condition).write_xml(&mut xml);
    xml.push_str(STREAM_FOOTER);
    xml
}

pub(crate) fn peer_stream_error<A: ChunkAllocator>(
    event: &StreamEvent<A>,
) -> Result<Option<StreamErrorCondition>, HandleError> {
    let StreamEvent::Element(parsed) = event else {
        return Ok(None);
    };
    let element = parsed.value().resolve(parsed.arena())?;
    if element.namespace() != STREAM_NAMESPACE || element.name() != "error" {
        return Ok(None);
    }
    let mut condition = None;
    for child in element.children()? {
        if let NodeRef::Element(child) = child?
            && child.namespace() == STREAM_ERROR_NAMESPACE
            && child.name() != "text"
        {
            if condition.is_some() {
                return Ok(Some(StreamErrorCondition::UndefinedCondition));
            }
            condition = Some(
                StreamErrorCondition::from_name(child.name())
                    .unwrap_or(StreamErrorCondition::UndefinedCondition),
            );
        }
    }
    Ok(Some(
        condition.unwrap_or(StreamErrorCondition::UndefinedCondition),
    ))
}

#[cfg(test)]
mod tests;
