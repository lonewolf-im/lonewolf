// SPDX-License-Identifier: Apache-2.0

use std::error::Error;

use lonewolf_util::arena::{Arena, ArenaConfig, GlobalChunkAllocator};
use lonewolf_xmpp::jid::Jid;
use lonewolf_xmpp::stanza::rsm::{self, Page, Reply};
use lonewolf_xmpp::stanza::{Element, IqType, NodeRef, Stanza, StanzaNamespace, StanzaType};

use crate::discovery::{INFO_NAMESPACE, ITEMS_NAMESPACE};
use crate::muc::disco::{
    MAX_ROOM_LIST_REPLY_BYTES, ServiceQuery, reply_envelope_len, room_item_len, service_reply,
};
use crate::muc::room::Listing;

pub(super) type TestResult = Result<(), Box<dyn Error>>;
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

fn reply_bytes(padding: usize, query: ServiceQuery<'_>) -> Result<usize, Box<dyn Error>> {
    let mut source: TestArena = Arena::try_new(ArenaConfig::default())?;
    let stanza = request(padding, &mut source)?;
    let view = stanza.resolve(&source)?;
    let mut arena: TestArena = Arena::try_new(ArenaConfig::default())?;
    let reply = service_reply(&view, query, &Listing::default(), &mut arena)?;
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
    let namespace = match query {
        ServiceQuery::Info => INFO_NAMESPACE,
        ServiceQuery::Items(_) => ITEMS_NAMESPACE,
    };
    assert_eq!(payload.namespace(), namespace);
    Ok(arena.stats().used_bytes)
}

#[test]
fn discovery_reply_does_not_retain_the_request() -> TestResult {
    for query in [ServiceQuery::Info, ServiceQuery::Items(None)] {
        let minimal = reply_bytes(0, query)?;
        assert_eq!(reply_bytes(256 * 1024, query)?, minimal);
    }
    Ok(())
}

pub(super) const SERVICE: &str = "conference.localhost";
pub(super) const ALICE: &str = "alice@localhost/desk";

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

/// The children of a `<set/>` as name and text; an empty text leaves the element empty.
pub(super) type SetRequest<'a> = &'a [(&'a str, &'a str)];

fn items_request(
    from: &str,
    to: &str,
    id: Option<&str>,
    set: Option<SetRequest<'_>>,
    arena: &mut TestArena,
) -> Result<Stanza, Box<dyn Error>> {
    let from = unprepared(from, arena)?;
    let to = unprepared(to, arena)?;
    let set = match set {
        Some(children) => {
            let mut built = Vec::with_capacity(children.len());
            for (name, text) in children {
                let mut child = Element::builder_in(name, rsm::NAMESPACE, arena)?;
                if !text.is_empty() {
                    child = child.text(text)?;
                }
                built.push(child.build()?);
            }
            let mut set = Element::builder_in("set", rsm::NAMESPACE, arena)?;
            for child in built {
                set = set.child(child)?;
            }
            Some(set.build()?)
        }
        None => None,
    };
    let mut query = Element::builder_in("query", ITEMS_NAMESPACE, arena)?;
    if let Some(set) = set {
        query = query.child(set)?;
    }
    let query = query.build()?;
    Ok(
        Stanza::builder_in(StanzaType::Iq(IqType::Get), StanzaNamespace::Client, arena)
            .id(id)?
            .from(Some(from))?
            .to(Some(to))?
            .child(query)?
            .build()?,
    )
}

#[derive(Debug, Eq, PartialEq)]
pub(super) struct RoomList {
    pub(super) xml: String,
    pub(super) rooms: Vec<String>,
    /// The serialized `<set/>`, which must follow every item.
    pub(super) set: Option<String>,
}

/// Reads the request's `<set/>` as the handler does and answers it from `listing`.
pub(super) fn room_list(
    from: &str,
    to: &str,
    id: Option<&str>,
    set: Option<SetRequest<'_>>,
    listing: &Listing,
) -> Result<RoomList, Box<dyn Error>> {
    let mut source: TestArena = Arena::try_new(ArenaConfig::default())?;
    let request = items_request(from, to, id, set, &mut source)?;
    let view = request.resolve(&source)?;
    let query = view.children()?.next().transpose()?.ok_or("no query")?;
    let paging = rsm::Request::parse(&query).map_err(|condition| condition.as_str())?;
    let mut arena: TestArena = Arena::try_new(ArenaConfig::default())?;
    let reply = service_reply(&view, ServiceQuery::Items(paging), listing, &mut arena)?;
    let reply = reply.resolve(&arena)?;
    assert_eq!(reply.stanza_type(), StanzaType::Iq(IqType::Result));
    let mut xml = String::new();
    reply.write_xml(&mut xml)?;
    assert_eq!(
        reply.written_len_as(StanzaNamespace::Client, usize::MAX)?,
        xml.len()
    );
    let query = reply.children()?.next().transpose()?.ok_or("no query")?;
    let mut rooms = Vec::new();
    let mut set = None;
    for child in query.children()? {
        let NodeRef::Element(child) = child? else {
            return Err("text in the query".into());
        };
        if set.is_some() {
            return Err("a child after the set".into());
        }
        if (child.name(), child.namespace()) == ("set", rsm::NAMESPACE) {
            let start = xml.find("<set ").ok_or("set not written")?;
            let end = start + xml[start..].find("</set>").ok_or("set not closed")? + "</set>".len();
            set = Some(xml[start..end].to_owned());
            continue;
        }
        assert_eq!(child.name(), "item");
        let jid = child.attribute("jid", "")?.ok_or("item without a jid")?;
        let (room, service) = jid.split_once('@').ok_or("item without a room")?;
        assert_eq!(service, to);
        rooms.push(room.to_owned());
    }
    Ok(RoomList { xml, rooms, set })
}

/// The largest `<set/>` that a page from `first` to `last` can carry in a list of `count` rooms.
pub(super) fn largest_set_len(first: &str, last: &str, count: usize) -> usize {
    Reply {
        page: Some(Page {
            first,
            index: Some(count - 1),
            last,
        }),
        count: Some(count),
    }
    .written_len()
}

pub(super) fn domain_of_length(length: usize) -> String {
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
        let list = room_list(ALICE, SERVICE, Some(&id), None, &listing)?;
        assert!(
            list.xml.len() <= MAX_ROOM_LIST_REPLY_BYTES,
            "{}",
            list.xml.len()
        );
        let listed = &list.rooms;
        assert!(!listed.is_empty() && listed.len() < rooms.len());
        assert_eq!(*listed, rooms[..listed.len()], "list order");
        let (first, last) = (&listed[0], &listed[listed.len() - 1]);
        let set = Reply {
            page: Some(Page {
                first,
                index: Some(0),
                last,
            }),
            count: Some(rooms.len()),
        };
        assert_eq!(
            list.set,
            Some(format!(
                "<set xmlns=\"{}\"><first index=\"0\">{first}</first><last>{last}</last><count>400</count></set>",
                rsm::NAMESPACE
            ))
        );
        let items = reply_envelope_len(Some(&id), SERVICE, ALICE)
            + listed
                .iter()
                .map(|room| room_item_len(room, SERVICE, Some(name)))
                .sum::<usize>();
        assert_eq!(
            list.xml.len(),
            items + set.written_len(),
            "the measurement follows the serializer"
        );
        let next = &rooms[listed.len()];
        assert!(
            items + room_item_len(next, SERVICE, Some(name)) + largest_set_len(first, next, 400)
                > MAX_ROOM_LIST_REPLY_BYTES
        );
    }
    Ok(())
}

#[test]
fn largest_addresses_still_fit_one_maximal_room() -> TestResult {
    let service = domain_of_length(253);
    let requester = format!(
        "{}@{}/{}",
        "h".repeat(1_023),
        domain_of_length(1_023),
        "r".repeat(1_023)
    );
    assert_eq!((service.len(), requester.len()), (253, 3_071));
    let id = "i".repeat(1_546);
    let room = "c".repeat(1_023);
    let name = "\"".repeat(256);
    assert_eq!(room_item_len(&room, &service, Some(&name)), 2_835);
    let listing = Listing::default();
    listing.set(&room, Some(&name));
    let list = room_list(&requester, &service, Some(&id), None, &listing)?;
    assert_eq!(list.rooms, [room]);
    assert_eq!(list.set, None);
    assert_eq!(list.xml.len(), 127 + 1_546 + 253 + 3_071 + 2_835);
    Ok(())
}

#[test]
fn room_list_is_count_only_when_the_request_leaves_no_room_for_one_item() -> TestResult {
    let listing = Listing::default();
    listing.set("coven", None);
    assert_eq!(room_item_len("coven", SERVICE, None), 40);
    assert_eq!(reply_envelope_len(None, SERVICE, ALICE), 167);
    assert_eq!(largest_set_len("coven", "coven", 1), 114);
    let count_only = format!("<set xmlns=\"{}\"><count>1</count></set>", rsm::NAMESPACE);
    assert_eq!(count_only.len(), 66);

    let list = room_list(ALICE, SERVICE, Some(&"a".repeat(9_679)), None, &listing)?;
    assert_eq!((list.rooms, list.set), (vec!["coven".to_owned()], None));

    let list = room_list(ALICE, SERVICE, Some(&"a".repeat(9_680)), None, &listing)?;
    assert!(list.rooms.is_empty());
    assert_eq!(list.set, Some(count_only.clone()));

    let list = room_list(ALICE, SERVICE, Some(&"a".repeat(9_767)), None, &listing)?;
    assert_eq!(list.set, Some(count_only));
    assert_eq!(list.xml.len(), MAX_ROOM_LIST_REPLY_BYTES);

    let list = room_list(ALICE, SERVICE, Some(&"a".repeat(9_768)), None, &listing)?;
    assert_eq!((list.rooms.len(), list.set), (0, None));
    assert!(
        list.xml
            .ends_with(&format!("<query xmlns=\"{ITEMS_NAMESPACE}\"/></iq>")),
        "{}",
        &list.xml[list.xml.len() - 80..]
    );
    Ok(())
}
