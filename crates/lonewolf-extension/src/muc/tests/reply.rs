// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{Element, IqType, Stanza, StanzaNamespace, StanzaType};

use crate::discovery::{INFO_NAMESPACE, ITEMS_NAMESPACE, QueryKind};
use crate::muc::disco::service_reply;

type TestResult = Result<(), Box<dyn Error>>;
pub(super) type TestArena = Arena<GlobalChunkAllocator>;

pub(super) fn request(padding: usize, arena: &mut TestArena) -> Result<Stanza, Box<dyn Error>> {
    let from = Jid::parse_in("alice@localhost/desk", arena)?;
    let to = Jid::parse_in("conference.localhost", arena)?;
    let extra = if padding > 0 {
        let padding = "x".repeat(padding);
        Some(
            Element::builder_in("padding", "urn:test:padding", arena)?
                .attribute("value", "", &padding)?
                .text(&padding)?
                .build()?,
        )
    } else {
        None
    };
    let mut query = Element::builder_in("query", INFO_NAMESPACE, arena)?;
    if let Some(extra) = extra {
        query = query.child(extra)?;
    }
    let query = query.build()?;
    Ok(
        Stanza::builder_in(StanzaType::Iq(IqType::Get), StanzaNamespace::Client, arena)
            .id(Some("request"))?
            .from(Some(from))?
            .to(Some(to))?
            .child(query)?
            .build()?,
    )
}

fn reply_bytes(padding: usize, kind: QueryKind) -> Result<usize, Box<dyn Error>> {
    let mut source: TestArena = Arena::try_new(ArenaConfig::default())?;
    let stanza = request(padding, &mut source)?;
    let view = stanza.resolve(&source)?;
    let mut arena: TestArena = Arena::try_new(ArenaConfig::default())?;
    let reply = service_reply(&view, kind, &mut arena)?;
    let result = reply.resolve(&arena)?;
    assert_eq!(result.stanza_type(), StanzaType::Iq(IqType::Result));
    assert_eq!(result.id()?, Some("request"));
    assert_eq!(
        result.from()?.map(|jid| jid.as_str()),
        Some("conference.localhost")
    );
    assert_eq!(
        result.to()?.map(|jid| jid.as_str()),
        Some("alice@localhost/desk")
    );
    let payload = result.children()?.next().transpose()?.ok_or("no payload")?;
    let namespace = match kind {
        QueryKind::Info => INFO_NAMESPACE,
        QueryKind::Items => ITEMS_NAMESPACE,
    };
    assert_eq!(payload.namespace(), namespace);
    Ok(arena.stats().used_bytes)
}

#[test]
fn discovery_reply_does_not_retain_the_request() -> TestResult {
    for kind in [QueryKind::Info, QueryKind::Items] {
        let minimal = reply_bytes(0, kind)?;
        assert_eq!(reply_bytes(256 * 1024, kind)?, minimal);
    }
    Ok(())
}
