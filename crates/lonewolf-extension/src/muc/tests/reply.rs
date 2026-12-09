// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::{Element, IqType, NodeRef, Stanza, StanzaNamespace, StanzaType};

use crate::discovery::{INFO_NAMESPACE, ITEMS_NAMESPACE, QueryKind};
use crate::muc::disco::{
    MAX_ROOM_LIST_REPLY_BYTES, reply_envelope_len, room_item_len, service_reply,
};
use crate::muc::room::Listing;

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
    let reply = service_reply(&view, kind, &Listing::default(), &mut arena)?;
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

const SERVICE: &str = "conference.localhost";
const ALICE: &str = "alice@localhost/desk";

/// Builds the addresses without preparation, because the largest parts a JID allows exceed the length of a DNS name.
fn unprepared(text: &str, arena: &mut TestArena) -> Result<Jid, Box<dyn Error>> {
    let (bare, resource) = text
        .split_once('/')
        .map_or((text, None), |(bare, resource)| (bare, Some(resource)));
    let (local, domain) = bare
        .split_once('@')
        .map_or((None, bare), |(local, domain)| (Some(local), domain));
    Ok(Jid::from_trusted_parts_in(local, domain, resource, arena)?)
}

fn items_request(
    from: &str,
    to: &str,
    id: Option<&str>,
    arena: &mut TestArena,
) -> Result<Stanza, Box<dyn Error>> {
    let from = unprepared(from, arena)?;
    let to = unprepared(to, arena)?;
    let query = Element::builder_in("query", ITEMS_NAMESPACE, arena)?.build()?;
    Ok(
        Stanza::builder_in(StanzaType::Iq(IqType::Get), StanzaNamespace::Client, arena)
            .id(id)?
            .from(Some(from))?
            .to(Some(to))?
            .child(query)?
            .build()?,
    )
}

fn room_list(
    from: &str,
    to: &str,
    id: Option<&str>,
    listing: &Listing,
) -> Result<(String, Vec<String>), Box<dyn Error>> {
    let mut source: TestArena = Arena::try_new(ArenaConfig::default())?;
    let request = items_request(from, to, id, &mut source)?;
    let view = request.resolve(&source)?;
    let mut arena: TestArena = Arena::try_new(ArenaConfig::default())?;
    let reply = service_reply(&view, QueryKind::Items, listing, &mut arena)?;
    let reply = reply.resolve(&arena)?;
    assert_eq!(reply.stanza_type(), StanzaType::Iq(IqType::Result));
    let mut xml = String::new();
    reply.write_xml(&mut xml)?;
    let query = reply.children()?.next().transpose()?.ok_or("no query")?;
    let mut rooms = Vec::new();
    for item in query.children()? {
        if let NodeRef::Element(item) = item? {
            let jid = item.attribute("jid", "")?.ok_or("item without a jid")?;
            let (room, service) = jid.split_once('@').ok_or("item without a room")?;
            assert_eq!(service, to);
            rooms.push(room.to_owned());
        }
    }
    Ok((xml, rooms))
}

fn domain_of_length(length: usize) -> String {
    let mut domain = String::with_capacity(length);
    while domain.len() < length {
        if !domain.is_empty() {
            domain.push('.');
        }
        let label = (length - domain.len()).min(63);
        domain.push_str(&"d".repeat(label));
    }
    domain
}

#[test]
fn room_list_reply_stays_within_the_reply_bound() -> TestResult {
    let listing = Listing::default();
    let name = "A \"Dark\" Cave & <Heath> with a long name for its witches";
    let mut rooms: Vec<String> = (0..400).map(|room| format!("room-{room:03}")).collect();
    for room in rooms.iter().rev() {
        listing.set(room, Some(name));
    }
    rooms.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    for id in ["zb8q41f4".to_owned(), "\"i\t".repeat(700)] {
        let (xml, listed) = room_list(ALICE, SERVICE, Some(&id), &listing)?;
        assert!(xml.len() <= MAX_ROOM_LIST_REPLY_BYTES, "{}", xml.len());
        assert!(!listed.is_empty() && listed.len() < rooms.len());
        assert_eq!(listed, rooms[..listed.len()], "list order");
        let measured = reply_envelope_len(Some(&id), SERVICE, ALICE)
            + listed
                .iter()
                .map(|room| room_item_len(room, SERVICE, Some(name)))
                .sum::<usize>();
        assert_eq!(
            xml.len(),
            measured,
            "the measurement follows the serializer"
        );
        let next = room_item_len(&rooms[listed.len()], SERVICE, Some(name));
        assert!(xml.len() + next > MAX_ROOM_LIST_REPLY_BYTES);
    }
    Ok(())
}

#[test]
fn largest_addresses_still_fit_one_maximal_room() -> TestResult {
    let service = domain_of_length(1_023);
    let requester = format!(
        "{}@{}/{}",
        "h".repeat(1_023),
        domain_of_length(1_023),
        "r".repeat(1_023)
    );
    assert_eq!((service.len(), requester.len()), (1_023, 3_071));
    let id = "i".repeat(36);
    let room = "c".repeat(1_023);
    let name = "\"".repeat(256);
    assert_eq!(room_item_len(&room, &service, Some(&name)), 3_605);
    let listing = Listing::default();
    listing.set(&room, Some(&name));
    let (xml, listed) = room_list(&requester, &service, Some(&id), &listing)?;
    assert_eq!(listed, [room]);
    assert!(xml.len() <= MAX_ROOM_LIST_REPLY_BYTES, "{}", xml.len());
    assert_eq!(xml.len(), 127 + 36 + 1_023 + 3_071 + 3_605);
    Ok(())
}

#[test]
fn room_list_is_empty_when_the_request_leaves_no_room_for_one_item() -> TestResult {
    let listing = Listing::default();
    listing.set("coven", None);
    assert_eq!(room_item_len("coven", SERVICE, None), 40);
    assert_eq!(reply_envelope_len(None, SERVICE, ALICE), 167);

    let (xml, listed) = room_list(ALICE, SERVICE, Some(&"a".repeat(9_794)), &listing)?;
    assert!(listed.is_empty());
    assert!(
        xml.ends_with(&format!("<query xmlns=\"{ITEMS_NAMESPACE}\"/></iq>")),
        "{}",
        &xml[xml.len() - 80..]
    );

    let (xml, listed) = room_list(ALICE, SERVICE, Some(&"a".repeat(9_793)), &listing)?;
    assert_eq!(listed, ["coven"]);
    assert_eq!(xml.len(), MAX_ROOM_LIST_REPLY_BYTES);
    Ok(())
}
