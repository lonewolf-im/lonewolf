// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;
use std::error::Error;

use lonewolf_xmpp::stanza::rsm::{NAMESPACE as RSM, Page, Reply};
use lonewolf_xmpp::stanza::{IqType, RoutedStanza, StanzaErrorCondition, StanzaType};

use super::budget::unlock;
use super::reply::{
    ALICE, RoomList, SERVICE, SetRequest, TestResult, domain_of_length, largest_set_len, room_list,
};
use super::rooms::{ROOM, iq, join, open_room};
use super::support::{El, G, Harness, el, stanza};
use crate::muc::ADMIN_NAMESPACE;
use crate::muc::admin::{MAX_ADMIN_LIST_REPLY_BYTES, admin_envelope_len, role_item_len};
use crate::muc::disco::{MAX_ROOM_LIST_REPLY_BYTES, reply_envelope_len, room_item_len};
use crate::muc::room::{Listing, Member, Role};

const ITEMS: &str = "http://jabber.org/protocol/disco#items";
const INFO: &str = "http://jabber.org/protocol/disco#info";
const SHORT_SERVICE: &str = "c.x";

fn numbered(count: usize) -> Vec<String> {
    (0..count).map(|room| format!("room{room:02}")).collect()
}

fn listing_of(rooms: &[String], name: Option<&str>) -> Listing {
    let listing = Listing::default();
    for room in rooms.iter().rev() {
        listing.set(room, name);
    }
    listing
}

fn thirty_seven() -> (Vec<String>, Listing) {
    let rooms = numbered(37);
    let listing = listing_of(&rooms, None);
    (rooms, listing)
}

fn page(listing: &Listing, set: Option<SetRequest<'_>>) -> Result<RoomList, Box<dyn Error>> {
    room_list(ALICE, SERVICE, Some("page"), set, listing)
}

fn page_set(first: &str, index: usize, last: &str, count: usize) -> String {
    format!(
        "<set xmlns=\"{RSM}\"><first index=\"{index}\">{first}</first><last>{last}</last><count>{count}</count></set>"
    )
}

fn count_only(count: usize) -> String {
    format!("<set xmlns=\"{RSM}\"><count>{count}</count></set>")
}

fn assert_page(list: &RoomList, rooms: &[String], set: impl Into<Option<String>>) {
    assert_eq!(list.rooms, rooms, "{}", list.xml);
    assert_eq!(list.set, set.into(), "{}", list.xml);
}

fn assert_empty_query(list: &RoomList) {
    assert_eq!((list.rooms.len(), list.set.as_deref()), (0, None));
    assert!(
        list.xml
            .ends_with(&format!("<query xmlns=\"{ITEMS}\"/></iq>")),
        "{}",
        list.xml
    );
}

#[test]
fn first_page_holds_max_rooms_with_first_last_and_count() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let list = page(&listing, Some(&[("max", "3")]))?;
    assert_page(&list, &rooms[..3], page_set("room00", 0, "room02", 37));
    Ok(())
}

#[test]
fn next_page_starts_right_after_the_uid() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let list = page(&listing, Some(&[("max", "3"), ("after", "room02")]))?;
    assert_page(&list, &rooms[3..6], page_set("room03", 3, "room05", 37));
    Ok(())
}

#[test]
fn uid_of_a_removed_room_reads_from_its_position() -> TestResult {
    let (rooms, listing) = thirty_seven();
    listing.remove("room03");
    let list = page(&listing, Some(&[("max", "3"), ("after", "room03")]))?;
    assert_page(&list, &rooms[4..7], page_set("room04", 3, "room06", 36));
    let list = page(&listing, Some(&[("max", "3"), ("before", "room03")]))?;
    assert_page(&list, &rooms[..3], page_set("room00", 0, "room02", 36));
    Ok(())
}

#[test]
fn previous_page_ends_right_before_the_uid_in_list_order() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let list = page(&listing, Some(&[("max", "3"), ("before", "room05")]))?;
    assert_page(&list, &rooms[2..5], page_set("room02", 2, "room04", 37));
    Ok(())
}

#[test]
fn last_page_holds_the_last_rooms_and_its_index() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let last = page_set("room34", 34, "room36", 37);
    let list = page(&listing, Some(&[("max", "3"), ("before", "")]))?;
    assert_page(&list, &rooms[34..], last.clone());
    let list = page(&listing, Some(&[("max", "10"), ("after", "room33")]))?;
    assert_page(&list, &rooms[34..], last);
    Ok(())
}

#[test]
fn index_page_starts_at_that_position_and_reports_it() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let list = page(&listing, Some(&[("max", "3"), ("index", "10")]))?;
    assert_page(&list, &rooms[10..13], page_set("room10", 10, "room12", 37));
    assert_eq!(
        page(&listing, Some(&[("max", "3"), ("index", "0")]))?,
        page(&listing, Some(&[("max", "3")]))?
    );
    let list = page(&listing, Some(&[("max", "10"), ("index", "35")]))?;
    assert_page(&list, &rooms[35..], page_set("room35", 35, "room36", 37));
    let list = page(&listing, Some(&[("index", "36")]))?;
    assert_page(&list, &rooms[36..], page_set("room36", 36, "room36", 37));
    Ok(())
}

#[test]
fn index_at_or_past_the_count_gives_only_the_count() -> TestResult {
    let (_, listing) = thirty_seven();
    for set in [
        &[("index", "37")][..],
        &[("max", "3"), ("index", "38")],
        &[("index", "2147483647")],
    ] {
        assert_page(&page(&listing, Some(set))?, &[], count_only(37));
    }
    Ok(())
}

#[test]
fn single_room_page_has_equal_first_and_last() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let list = page(&listing, Some(&[("max", "1")]))?;
    assert_page(&list, &rooms[..1], page_set("room00", 0, "room00", 37));
    let list = page(&listing, Some(&[("max", "3"), ("after", "room35")]))?;
    assert_page(&list, &rooms[36..], page_set("room36", 36, "room36", 37));
    Ok(())
}

#[test]
fn empty_page_has_only_the_count() -> TestResult {
    let (_, listing) = thirty_seven();
    for set in [&[("after", "room36")], &[("before", "room00")]] {
        assert_page(&page(&listing, Some(set))?, &[], count_only(37));
    }
    Ok(())
}

#[test]
fn max_zero_returns_only_the_count() -> TestResult {
    let (_, listing) = thirty_seven();
    assert_page(&page(&listing, Some(&[("max", "0")]))?, &[], count_only(37));
    Ok(())
}

#[test]
fn no_listable_room_gets_an_empty_query_whatever_the_request() -> TestResult {
    let listing = Listing::default();
    for set in [
        None,
        Some(&[("max", "0")][..]),
        Some(&[("max", "3")]),
        Some(&[("after", "x")]),
        Some(&[("before", "x")]),
        Some(&[("before", "")]),
        Some(&[("index", "0")]),
    ] {
        assert_empty_query(&page(&listing, set)?);
    }
    Ok(())
}

fn three_hundred() -> (Vec<String>, Listing) {
    let rooms: Vec<String> = (0..300).map(|room| format!("{room:03}")).collect();
    let listing = listing_of(&rooms, None);
    (rooms, listing)
}

#[test]
fn max_above_the_page_maximum_is_clamped() -> TestResult {
    let (rooms, listing) = three_hundred();
    for set in [&[][..], &[("max", "256")], &[("max", "1000")]] {
        let list = room_list(ALICE, SHORT_SERVICE, Some("page"), Some(set), &listing)?;
        assert_page(&list, &rooms[..256], page_set("000", 0, "255", 300));
    }
    Ok(())
}

const LONG_NAME: &str = "A heath where three witches meet in thunder, lightning, or in rain, and wait upon the battle's end";

fn long_rooms() -> (Vec<String>, Listing, String) {
    let name = LONG_NAME.repeat(3)[..256].to_owned();
    let rooms: Vec<String> = (0..60)
        .map(|room| format!("{room:02}{}", "r".repeat(198)))
        .collect();
    let listing = listing_of(&rooms, Some(&name));
    (rooms, listing, name)
}

#[derive(Clone, Copy, Debug)]
enum Walk {
    Forward,
    Backward,
    FromIndex(usize),
    Unpaged,
}

#[test]
fn page_stops_at_the_reply_bound_with_the_set_reserved() -> TestResult {
    let (rooms, listing, name) = long_rooms();
    let count = rooms.len();
    for id in ["0123456789".to_owned(), "i".repeat(2_000)] {
        for walk in [
            Walk::Forward,
            Walk::Backward,
            Walk::FromIndex(10),
            Walk::Unpaged,
        ] {
            let set: Option<SetRequest<'_>> = match walk {
                Walk::Forward => Some(&[("max", "256")]),
                Walk::Backward => Some(&[("max", "256"), ("before", "")]),
                Walk::FromIndex(_) => Some(&[("max", "256"), ("index", "10")]),
                Walk::Unpaged => None,
            };
            let list = room_list(ALICE, SERVICE, Some(&id), set, &listing)?;
            assert!(
                list.xml.len() <= MAX_ROOM_LIST_REPLY_BYTES,
                "{walk:?}: {}",
                list.xml.len()
            );
            let length = list.rooms.len();
            assert!(length > 0 && length < count, "{walk:?}: {length}");
            let start = match walk {
                Walk::Forward | Walk::Unpaged => 0,
                Walk::Backward => count - length,
                Walk::FromIndex(index) => index,
            };
            assert_eq!(list.rooms, rooms[start..start + length], "{walk:?}");
            let (first, last) = (&rooms[start], &rooms[start + length - 1]);
            assert_eq!(
                list.set,
                Some(page_set(first, start, last, count)),
                "{walk:?}"
            );
            let items = reply_envelope_len(Some(&id), SERVICE, ALICE)
                + length * room_item_len(first, SERVICE, Some(&name));
            let set = Reply {
                page: Some(Page {
                    first,
                    index: Some(start),
                    last,
                }),
                count: Some(count),
            };
            assert_eq!(list.xml.len(), items + set.written_len(), "{walk:?}");
            let (next, grown) = match walk {
                Walk::Backward => {
                    let next = &rooms[start - 1];
                    (next, largest_set_len(next, last, count))
                }
                _ => {
                    let next = &rooms[start + length];
                    (next, largest_set_len(first, next, count))
                }
            };
            assert!(
                items + room_item_len(next, SERVICE, Some(&name)) + grown
                    > MAX_ROOM_LIST_REPLY_BYTES,
                "{walk:?}: the page could hold one more room"
            );
        }
    }
    Ok(())
}

#[test]
fn one_maximal_room_fits_a_page_under_a_253_byte_conference_domain() -> TestResult {
    let service = domain_of_length(253);
    assert_eq!(service.split('.').count(), 4);
    let requester = format!(
        "{}@{}/{}",
        "h".repeat(1_023),
        domain_of_length(1_023),
        "r".repeat(1_023)
    );
    assert_eq!(requester.len(), 3_071);
    let id = "i".repeat(1_546);
    let room = "c".repeat(1_023);
    let listing = Listing::default();
    listing.set(&room, Some(&"\"".repeat(256)));
    listing.set("d", None);
    let list = room_list(
        &requester,
        &service,
        Some(&id),
        Some(&[("max", "1")]),
        &listing,
    )?;
    assert_page(
        &list,
        std::slice::from_ref(&room),
        page_set(&room, 0, &room, 2),
    );
    assert!(
        list.xml.len() <= MAX_ROOM_LIST_REPLY_BYTES,
        "{}",
        list.xml.len()
    );
    Ok(())
}

#[test]
fn page_is_count_only_when_the_request_leaves_no_room_for_one_item() -> TestResult {
    let rooms: Vec<String> = (0..3)
        .map(|room| format!("{room}{}", "w".repeat(899)))
        .collect();
    let listing = listing_of(&rooms, None);
    let id = "a".repeat(9_000);
    for set in [Some(&[("max", "5")][..]), None] {
        let list = room_list(ALICE, SERVICE, Some(&id), set, &listing)?;
        assert_page(&list, &[], count_only(3));
    }
    Ok(())
}

#[test]
fn reply_is_an_empty_query_when_not_even_the_count_fits() -> TestResult {
    let (_, listing) = thirty_seven();
    let id = "a".repeat(9_990);
    for set in [Some(&[("max", "3")][..]), None] {
        assert_empty_query(&room_list(ALICE, SERVICE, Some(&id), set, &listing)?);
    }
    Ok(())
}

#[test]
fn unpaged_list_that_fits_has_no_set() -> TestResult {
    let rooms = numbered(3);
    let list = page(&listing_of(&rooms, None), None)?;
    assert_page(&list, &rooms, None);
    Ok(())
}

#[test]
fn unpaged_list_that_does_not_fit_gets_the_first_page_and_a_set() -> TestResult {
    let (rooms, listing) = three_hundred();
    let list = room_list(ALICE, SHORT_SERVICE, Some("page"), None, &listing)?;
    assert_page(&list, &rooms[..256], page_set("000", 0, "255", 300));

    let (rooms, listing, _) = long_rooms();
    let list = page(&listing, None)?;
    let length = list.rooms.len();
    assert!(length > 0 && length < rooms.len(), "{length}");
    assert_page(
        &list,
        &rooms[..length],
        page_set(&rooms[0], 0, &rooms[length - 1], 60),
    );
    Ok(())
}

#[test]
fn any_uid_within_the_bound_reads_from_its_position() -> TestResult {
    let (rooms, listing) = thirty_seven();
    let first = page_set("room00", 0, "room02", 37);
    let list = page(&listing, Some(&[("max", "3"), ("after", "Room05")]))?;
    assert_page(&list, &rooms[..3], first.clone());
    let list = page(&listing, Some(&[("max", "3"), ("after", "")]))?;
    assert_page(&list, &rooms[..3], first);
    let list = page(&listing, Some(&[("max", "3"), ("after", "room05x")]))?;
    assert_page(&list, &rooms[6..9], page_set("room06", 6, "room08", 37));
    let farthest = "z".repeat(1_023);
    let list = page(&listing, Some(&[("max", "3"), ("after", &farthest)]))?;
    assert_page(&list, &[], count_only(37));
    Ok(())
}

#[test]
fn uid_of_a_hidden_room_reads_like_an_unused_address() -> TestResult {
    let listing = Listing::default();
    listing.set("alpha", None);
    listing.set("delta", None);
    let after_bravo = page(&listing, Some(&[("after", "bravo")]))?;
    assert_page(
        &after_bravo,
        &["delta".to_owned()],
        page_set("delta", 1, "delta", 2),
    );
    assert_eq!(page(&listing, Some(&[("after", "brazil")]))?, after_bravo);
    let before_charlie = page(&listing, Some(&[("before", "charlie")]))?;
    assert_page(
        &before_charlie,
        &["alpha".to_owned()],
        page_set("alpha", 0, "alpha", 2),
    );
    assert_eq!(
        page(&listing, Some(&[("before", "chopin")]))?,
        before_charlie
    );
    Ok(())
}

fn spaced(number: u32) -> String {
    format!("room{number:03}")
}

fn number_of(room: &str) -> u32 {
    room[4..].parse().unwrap()
}

#[test]
fn forward_paging_neither_repeats_nor_skips_while_rooms_change() -> TestResult {
    for backward in [false, true] {
        let listing = Listing::default();
        let mut listed: BTreeSet<String> = (0..20).map(|room| spaced(room * 10)).collect();
        for room in &listed {
            listing.set(room, None);
        }
        let mut throughout = listed.clone();
        let mut seen: Vec<String> = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..listed.len() * 2 {
            let set = match (&cursor, backward) {
                (None, false) => vec![("max", "3")],
                (None, true) => vec![("max", "3"), ("before", "")],
                (Some(cursor), false) => vec![("max", "3"), ("after", cursor.as_str())],
                (Some(cursor), true) => vec![("max", "3"), ("before", cursor.as_str())],
            };
            let list = page(&listing, Some(&set))?;
            if list.rooms.is_empty() {
                break;
            }
            assert!(
                list.rooms.windows(2).all(|pair| pair[0] < pair[1]),
                "{:?}",
                list.rooms
            );
            let mut rooms = list.rooms.clone();
            if backward {
                rooms.reverse();
            }
            seen.extend(rooms);
            let edge = if backward {
                list.rooms[0].clone()
            } else {
                list.rooms[list.rooms.len() - 1].clone()
            };
            let at = number_of(&edge);
            let (behind, ahead, later) = if backward {
                (Some(at + 5), at.checked_sub(5), at.checked_sub(40))
            } else {
                (at.checked_sub(5), Some(at + 5), Some(at + 40))
            };
            for room in [behind, ahead].into_iter().flatten().map(spaced) {
                listing.set(&room, None);
                listed.insert(room);
            }
            if let Some(room) = later.map(spaced).filter(|room| listed.contains(room)) {
                listing.remove(&room);
                listed.remove(&room);
                throughout.remove(&room);
            }
            cursor = Some(edge);
        }
        let unique: BTreeSet<&String> = seen.iter().collect();
        assert_eq!(unique.len(), seen.len(), "a room repeated: {seen:?}");
        let mut ordered = seen.clone();
        ordered.sort_unstable();
        if backward {
            ordered.reverse();
        }
        assert_eq!(seen, ordered, "pages out of list order");
        let missing: Vec<&String> = throughout
            .iter()
            .filter(|room| !unique.contains(room))
            .collect();
        assert!(missing.is_empty(), "skipped {missing:?} in {seen:?}");
    }
    Ok(())
}

fn paging_set(set: &[(&'static str, &str)]) -> El {
    let mut paging = el("set", RSM);
    for (name, text) in set {
        let mut child = el(name, RSM);
        if !text.is_empty() {
            child = child.text(text);
        }
        paging = paging.child(child);
    }
    paging
}

fn items_query(set: &[(&'static str, &str)]) -> El {
    el("query", ITEMS).child(paging_set(set))
}

fn refusal(h: &Harness, kind: IqType, query: El) -> Option<StanzaErrorCondition> {
    h.send(iq(kind, ALICE, SERVICE, query))
        .err()
        .map(|error| error.condition())
}

fn listed_harness() -> Harness {
    let h = Harness::new(None);
    for room in numbered(37) {
        h.registry().listing().set(&room, None);
    }
    h
}

#[test]
fn index_request_is_served() {
    let h = listed_harness();
    h.send(iq(
        IqType::Get,
        ALICE,
        SERVICE,
        items_query(&[("max", "3"), ("index", "10")]),
    ))
    .unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    let items = (10..13)
        .map(|room| format!("<item jid=\"room{room}@{SERVICE}\"/>"))
        .collect::<String>();
    assert!(
        routed[0].contains(&format!(
            "<query xmlns=\"{ITEMS}\">{items}<set xmlns=\"{RSM}\"><first index=\"10\">room10</first><last>room12</last><count>37</count></set></query>"
        )),
        "{}",
        routed[0]
    );
}

#[test]
fn malformed_set_is_bad_request() {
    let h = listed_harness();
    for set in [
        &[("max", "x")][..],
        &[("index", "1"), ("after", "room02")],
        &[("index", "1"), ("before", "")],
    ] {
        assert_eq!(
            refusal(&h, IqType::Get, items_query(set)),
            Some(StanzaErrorCondition::BadRequest),
            "{set:?}"
        );
    }
    assert!(h.routed().is_empty());
}

#[test]
fn uid_longer_than_a_room_id_is_item_not_found() {
    let h = listed_harness();
    let uid = "z".repeat(1_024);
    for position in ["after", "before"] {
        assert_eq!(
            refusal(&h, IqType::Get, items_query(&[(position, &uid)])),
            Some(StanzaErrorCondition::ItemNotFound),
            "{position}"
        );
    }
    assert!(h.routed().is_empty());
}

#[test]
fn node_is_checked_before_paging() {
    let h = listed_harness();
    let query = items_query(&[("max", "x")]).attr("node", "x");
    assert_eq!(
        refusal(&h, IqType::Get, query),
        Some(StanzaErrorCondition::ItemNotFound)
    );
}

#[test]
fn paging_request_of_type_set_keeps_service_unavailable() {
    let h = listed_harness();
    for set in [&[("max", "3")][..], &[("max", "x")]] {
        assert_eq!(
            refusal(&h, IqType::Set, items_query(set)),
            Some(StanzaErrorCondition::ServiceUnavailable),
            "{set:?}"
        );
    }
}

#[test]
fn room_items_and_service_info_ignore_a_paging_element() {
    let h = Harness::new(None);
    open_room(&h);
    let paging = el("set", RSM).child(el("max", RSM).text("x"));
    h.send(iq(
        IqType::Get,
        ALICE,
        ROOM,
        el("query", ITEMS).child(paging),
    ))
    .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(
        delivered[0]
            .xml
            .ends_with(&format!("<query xmlns=\"{ITEMS}\"/></iq>")),
        "{}",
        delivered[0].xml
    );

    let paging = el("set", RSM).child(el("max", RSM).text("x"));
    h.send(iq(
        IqType::Get,
        ALICE,
        SERVICE,
        el("query", INFO).child(paging),
    ))
    .unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert!(routed[0].contains("type=\"result\""), "{}", routed[0]);
    assert!(
        routed[0].contains("<identity category=\"conference\" type=\"text\"/>"),
        "{}",
        routed[0]
    );
}

#[test]
fn service_and_room_info_list_rsm() {
    let h = Harness::new(None);
    open_room(&h);
    let feature = format!("<feature var=\"{RSM}\"/>");
    h.send(iq(IqType::Get, ALICE, SERVICE, el("query", INFO)))
        .unwrap();
    let routed = h.routed();
    assert_eq!(routed.len(), 1, "{routed:?}");
    assert!(routed[0].contains(&feature), "{}", routed[0]);

    h.send(iq(IqType::Get, ALICE, ROOM, el("query", INFO)))
        .unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert!(
        delivered[0]
            .xml
            .contains("<identity category=\"conference\""),
        "{}",
        delivered[0].xml
    );
    assert!(delivered[0].xml.contains(&feature), "{}", delivered[0].xml);
}

fn participants_request(
    from: &str,
    id: &str,
    set: Option<&[(&'static str, &str)]>,
) -> RoutedStanza<G> {
    let mut query =
        el("query", ADMIN_NAMESPACE).child(el("item", ADMIN_NAMESPACE).attr("role", "participant"));
    if let Some(set) = set {
        query = query.child(paging_set(set));
    }
    stanza(StanzaType::Iq(IqType::Get), from, ROOM, Some(id), &[query])
}

fn participant(real: &str, nick: &str) -> Member {
    Member {
        nick: nick.into(),
        real: real.into(),
        affiliation: None,
        role: Role::Participant,
        presence: "".into(),
        shown: true,
    }
}

/// Opens the room under `owner` and lets each of `occupants`, as real JID and nick, join it as a participant.
fn room_of(owner: &str, owner_nick: &str, occupants: &[Member]) -> Harness {
    let h = Harness::new(None);
    h.send(join(owner, &format!("{ROOM}/{owner_nick}")))
        .unwrap();
    h.send(unlock(owner, ROOM)).unwrap();
    for occupant in occupants {
        h.send(join(&occupant.real, &format!("{ROOM}/{}", occupant.nick)))
            .unwrap();
    }
    assert!(!h.delivered().is_empty());
    h
}

#[derive(Debug)]
struct RoleList {
    xml: String,
    items: usize,
    set: Option<String>,
}

impl RoleList {
    fn last(&self) -> &str {
        let start = self.xml.find("<last>").expect(&self.xml) + "<last>".len();
        &self.xml[start..start + self.xml[start..].find("</last>").unwrap()]
    }
}

fn role_list(h: &Harness, from: &str, id: &str, set: Option<&[(&'static str, &str)]>) -> RoleList {
    h.send(participants_request(from, id, set)).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, from);
    let xml = delivered[0].xml.clone();
    let set = xml.find("<set ").map(|start| {
        let end = start + xml[start..].find("</set>").expect(&xml) + "</set>".len();
        assert!(xml[end..].starts_with("</query></iq>"), "{xml}");
        xml[start..end].to_owned()
    });
    RoleList {
        items: xml.matches("<item ").count(),
        xml,
        set,
    }
}

fn written_set(first: &str, index: usize, last: &str, count: usize) -> usize {
    Reply {
        page: Some(Page {
            first,
            index: Some(index),
            last,
        }),
        count: Some(count),
    }
    .written_len()
}

#[test]
fn role_list_lengths_follow_the_serializer_with_escaped_characters() {
    let owner = "alice@localhost/d\"e&s<k'>";
    let occupants = [
        participant("bob@localhost/ph\"o&ne", "Gu\"ild&en<stern'>"),
        participant("carol@localhost/t'a>b<let", "Ham&let\""),
        participant("dave@localhost/cave", "Polo"),
    ];
    let h = room_of(owner, "first\"witch&", &occupants);
    let id = "l\"i&s<t'1>\t";
    let envelope = admin_envelope_len(Some(id), ROOM, owner);

    let whole = role_list(&h, owner, id, None);
    assert_eq!((whole.items, whole.set.as_deref()), (3, None), "{whole:?}");
    let items: usize = occupants.iter().map(role_item_len).sum();
    assert_eq!(whole.xml.len(), envelope + items, "{}", whole.xml);

    let page = role_list(&h, owner, id, Some(&[("max", "2"), ("after", "Gu")]));
    assert_eq!(page.items, 2, "{page:?}");
    let (first, last) = (&occupants[0].nick, &occupants[1].nick);
    assert_eq!(
        page.xml.len(),
        envelope
            + role_item_len(&occupants[0])
            + role_item_len(&occupants[1])
            + written_set(first, 0, last, 3),
        "{}",
        page.xml
    );

    let count = role_list(&h, owner, id, Some(&[("max", "0")]));
    let count_only = Reply {
        page: None,
        count: Some(3),
    };
    assert_eq!(
        page_len(&count),
        (0, envelope + count_only.written_len()),
        "{count:?}"
    );

    let empty = role_list(&h, owner, "", Some(&[("max", "0")]));
    assert_eq!(
        empty.xml.len(),
        admin_envelope_len(Some(""), ROOM, owner) + count_only.written_len()
    );
}

fn page_len(list: &RoleList) -> (usize, usize) {
    (list.items, list.xml.len())
}

fn crowd(count: usize, nick: impl Fn(usize) -> String) -> Vec<Member> {
    (0..count)
        .map(|index| participant(&format!("user{index:02}@localhost/r"), &nick(index)))
        .collect()
}

#[test]
fn role_list_pages_stay_within_the_bound_and_end_before_the_first_item_that_does_not_fit() {
    let occupants = crowd(40, |index| format!("{index:02}{}", "\"".repeat(150)));
    let h = room_of(ALICE, "firstwitch", &occupants);
    let envelope = admin_envelope_len(Some("page"), ROOM, ALICE);
    let mut seen = 0;
    let mut after: Option<String> = None;
    while seen < occupants.len() {
        let set: Option<Vec<(&'static str, &str)>> =
            after.as_deref().map(|after| vec![("after", after)]);
        let list = role_list(&h, ALICE, "page", set.as_deref());
        assert!(list.items >= 2, "{list:?}");
        assert!(
            list.xml.len() <= MAX_ADMIN_LIST_REPLY_BYTES,
            "{}",
            list.xml.len()
        );
        let page = &occupants[seen..seen + list.items];
        let (first, last) = (&page[0].nick, &page[page.len() - 1].nick);
        assert_eq!(list.last(), last.as_ref());
        let used = envelope + page.iter().map(role_item_len).sum::<usize>();
        assert_eq!(
            list.xml.len(),
            used + written_set(first, seen, last, 40),
            "{}",
            list.xml
        );
        if let Some(next) = occupants.get(seen + list.items) {
            assert!(
                used + role_item_len(next) + written_set(first, seen, &next.nick, 40)
                    > MAX_ADMIN_LIST_REPLY_BYTES,
                "the page could hold one more item"
            );
        }
        seen += list.items;
        after = Some(last.to_string());
    }
    let after = after.unwrap();
    let past = role_list(&h, ALICE, "page", Some(&[("after", &after)]));
    assert_eq!(
        past.set,
        Some(format!("<set xmlns=\"{RSM}\"><count>40</count></set>"))
    );
}

#[test]
fn occupant_whose_item_exceeds_the_bound_is_a_page_of_one_that_paging_passes() {
    let huge = format!("m{}", "\"".repeat(1_022));
    let occupants = [
        participant("bob@localhost/phone", "b"),
        participant(&format!("carol@localhost/{}", "\"".repeat(1_023)), &huge),
        participant("dave@localhost/cave", "z"),
    ];
    assert!(role_item_len(&occupants[1]) > MAX_ADMIN_LIST_REPLY_BYTES);
    let h = room_of(ALICE, "firstwitch", &occupants);
    let first = role_list(&h, ALICE, "unpaged", None);
    assert_eq!((first.items, first.last()), (1, "b"), "{first:?}");
    let alone = role_list(&h, ALICE, "next", Some(&[("after", "b")]));
    assert_eq!((alone.items, alone.last()), (1, huge.as_str()));
    assert!(alone.xml.len() > MAX_ADMIN_LIST_REPLY_BYTES);
    let rest = role_list(&h, ALICE, "rest", Some(&[("after", &huge)]));
    assert_eq!((rest.items, rest.last()), (1, "z"));
    let back = role_list(&h, ALICE, "back", Some(&[("before", "z")]));
    assert_eq!((back.items, back.last()), (1, huge.as_str()));
}

#[test]
fn request_whose_id_and_addresses_use_up_the_bound_gets_pages_of_one_item() {
    let occupants = [
        participant("bob@localhost/phone", "b"),
        participant("carol@localhost/tablet", "c"),
        participant("dave@localhost/cave", "d"),
    ];
    let h = room_of(ALICE, "firstwitch", &occupants);
    let requester = format!("alice@localhost/{}", "\"".repeat(1_023));
    let id = "\"".repeat(1_024);
    assert!(admin_envelope_len(Some(&id), ROOM, &requester) > MAX_ADMIN_LIST_REPLY_BYTES);
    let mut after: Option<&str> = None;
    for (index, nick) in ["b", "c", "d"].into_iter().enumerate() {
        let set: Option<Vec<(&'static str, &str)>> = after.map(|after| vec![("after", after)]);
        let list = role_list(&h, &requester, &id, set.as_deref());
        assert_eq!(list.items, 1, "{list:?}");
        assert!(
            list.set.as_deref().is_some_and(
                |set| set.contains(&format!("<first index=\"{index}\">{nick}</first>"))
            ),
            "{:?}",
            list.set
        );
        after = Some(nick);
    }
}
