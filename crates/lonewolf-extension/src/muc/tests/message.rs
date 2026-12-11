// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use lonewolf_util::arena::{Arena, ArenaConfig, ArenaError};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{
    BuildError, Element, MessageType, RoutedStanza, Stanza, StanzaNamespace, StanzaType,
};

use super::config::moderated_room_with_bob;
use super::rooms::{ALICE, BOB, BODY, ROOM, assert_reflected_to, groupchat_with};
use super::support::{El, G, Harness, describe, el, stanza};
use crate::muc::message::{CopyRefusal, copy_cap, groupchat_copy};
use crate::muc::{RoomRefusal, StanzaErrorCondition};

const CLIENT: &str = "jabber:client";

type TestResult = Result<(), Box<dyn Error>>;

fn arena(max_reserved_bytes: usize, chunk_size: usize) -> Result<Arena<G>, Box<dyn Error>> {
    Ok(Arena::try_new(ArenaConfig {
        chunk_size: NonZeroUsize::new(chunk_size).ok_or("zero chunk")?,
        max_reserved_bytes: NonZeroUsize::new(max_reserved_bytes).ok_or("zero limit")?,
    })?)
}

fn padded_groupchat(body: usize) -> Result<RoutedStanza<G>, Box<dyn Error>> {
    let mut arena = arena(4 << 20, 4 * 1024)?;
    let _ = Element::builder_in("padding", "urn:lonewolf:test:padding", &mut arena)?
        .attribute("fill", "", &"p".repeat(1 << 20))?
        .build()?;
    let from = Jid::parse_in("alice@localhost/desk", &mut arena)?;
    let to = Jid::parse_in("room@conference.localhost", &mut arena)?;
    let body = Element::builder_in("body", "jabber:client", &mut arena)?
        .text(&"x".repeat(body))?
        .build()?;
    let stanza: Stanza = Stanza::builder_in(
        StanzaType::Message(MessageType::Groupchat),
        StanzaNamespace::Client,
        &mut arena,
    )
    .id(Some("copy"))?
    .from(Some(from))?
    .to(Some(to))?
    .child(body)?
    .build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn a_queued_groupchat_keeps_a_right_sized_copy() -> TestResult {
    let message = padded_groupchat(1_024)?;
    assert!(
        message.reserved_bytes() >= 1 << 20,
        "the arena is mostly unused"
    );
    let copy = groupchat_copy(&message.resolve()?, 8_192, arena(8 << 20, 4 * 1024)?)
        .map_err(|refusal| format!("{refusal:?}"))?;
    assert!(copy.is_settled());
    assert!(
        copy.reserved_bytes() <= 16 * 1024,
        "{} bytes reserved",
        copy.reserved_bytes()
    );
    assert_eq!(describe(&copy), describe(&message));
    Ok(())
}

#[test]
fn the_copy_cap_is_sixteen_kibibytes_plus_384_bytes_per_allowed_element() {
    assert_eq!(copy_cap(1_024), 28 * 1024);
    assert_eq!(copy_cap(8_192), 112 * 1024);
    assert_eq!(copy_cap(65_536), 784 * 1024);
}

#[test]
fn a_copy_over_the_copy_cap_is_refused() -> TestResult {
    for max in [1_024, 8_192] {
        let cap = copy_cap(max);
        let message = padded_groupchat(100)?;
        let at_cap = groupchat_copy(&message.resolve()?, max, arena(8 << 20, cap)?);
        assert_eq!(
            at_cap.map(|copy| copy.reserved_bytes()).ok(),
            Some(cap),
            "{max}"
        );
        let beyond = groupchat_copy(&message.resolve()?, max, arena(8 << 20, cap + 1)?);
        assert_eq!(beyond.err(), Some(CopyRefusal::TooLarge), "{max}");
    }
    Ok(())
}

fn nested_chains(elements: usize, pad: usize) -> Vec<El> {
    let mut remaining = elements;
    let mut chains = Vec::new();
    while remaining > 0 {
        let depth = remaining.min(64);
        remaining -= depth;
        let chain = (0..depth).fold(None, |inner: Option<El>, level| {
            let text = if level == 0 && chains.is_empty() {
                "t".repeat(1 + pad)
            } else {
                "t".to_owned()
            };
            let element = el("e", CLIENT).text(&text);
            Some(match inner {
                Some(inner) => element.child(inner),
                None => element,
            })
        });
        chains.extend(chain);
    }
    chains
}

fn groupchat_of(children: &[El]) -> RoutedStanza<G> {
    stanza(
        StanzaType::Message(MessageType::Groupchat),
        "alice@localhost/desk",
        "room@conference.localhost",
        Some("copy"),
        children,
    )
}

fn written_len(message: &RoutedStanza<G>) -> Result<usize, Box<dyn Error>> {
    let view = message.resolve()?;
    Ok(view.written_extent_as(view.namespace(), usize::MAX)?.len)
}

#[test]
fn attribute_free_messages_within_the_bounds_fit_the_copy_cap() -> TestResult {
    for max in [1_024, 8_192, 65_536] {
        let elements = max / 32;
        let empty: Vec<El> = (0..elements).map(|_| el("e", CLIENT)).collect();
        let message = groupchat_of(&empty);
        let copy = groupchat_copy(&message.resolve()?, max, arena(8 << 20, 4 * 1024)?)
            .map_err(|refusal| format!("{max} empty children: {refusal:?}"))?;
        assert!(copy.reserved_bytes() <= copy_cap(max), "{max}");

        let base = written_len(&groupchat_of(&nested_chains(elements, 0)))?;
        let message = groupchat_of(&nested_chains(elements, max - base));
        assert_eq!(written_len(&message)?, max, "{max}");
        let copy = groupchat_copy(&message.resolve()?, max, arena(8 << 20, 4 * 1024)?)
            .map_err(|refusal| format!("{max} nested chains: {refusal:?}"))?;
        assert!(copy.reserved_bytes() <= copy_cap(max), "{max}");
    }
    Ok(())
}

#[test]
fn a_copy_that_cannot_be_allocated_is_unavailable() -> TestResult {
    let message = padded_groupchat(100)?;
    let refusal = groupchat_copy(&message.resolve()?, 8_192, arena(256, 128)?);
    assert_eq!(refusal.err(), Some(CopyRefusal::Unavailable));
    Ok(())
}

#[test]
fn copy_failures_map_to_their_stanza_errors() {
    assert_eq!(
        CopyRefusal::from(BuildError::Allocation(ArenaError::ArenaLimitExceeded)),
        CopyRefusal::Unavailable
    );
    assert_eq!(
        CopyRefusal::from(BuildError::InvalidName),
        CopyRefusal::Internal
    );
    for (refusal, expected) in [
        (CopyRefusal::TooLarge, RoomRefusal::TooLarge),
        (
            CopyRefusal::Unavailable,
            RoomRefusal::Condition(StanzaErrorCondition::ResourceConstraint),
        ),
        (
            CopyRefusal::Internal,
            RoomRefusal::Condition(StanzaErrorCondition::InternalServerError),
        ),
    ] {
        assert_eq!(RoomRefusal::from(refusal), expected);
    }
}

#[test]
fn a_visitor_message_in_a_moderated_room_is_forbidden_and_reflected_to_nobody() {
    let h = Harness::new(None);
    moderated_room_with_bob(&h, Vec::new());
    h.send(groupchat_with(
        BOB,
        "hysf1v37",
        &[el("body", CLIENT).text(BODY)],
    ))
    .unwrap();
    let delivered: Vec<(String, String, String)> = h
        .delivered()
        .into_iter()
        .map(|out| (out.to, out.from, out.xml))
        .collect();
    let error = format!(
        "<message xmlns=\"jabber:client\" from=\"{ROOM}\" to=\"{BOB}\" id=\"hysf1v37\" type=\"error\"><error type=\"auth\"><forbidden xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\"/><text xmlns=\"urn:ietf:params:xml:ns:xmpp-stanzas\" xml:lang=\"en\">You do not have permission to perform this operation.</text></error></message>"
    );
    assert_eq!(delivered, [(BOB.to_owned(), ROOM.to_owned(), error)]);

    h.send(groupchat_with(
        ALICE,
        "after",
        &[el("body", CLIENT).text(BODY)],
    ))
    .unwrap();
    assert_reflected_to(&h, "after", &[ALICE, BOB]);
}
