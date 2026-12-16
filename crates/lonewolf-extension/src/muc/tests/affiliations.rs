// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::rsm::{NAMESPACE as RSM, Page, Reply};
use lonewolf_xmpp::stanza::{IqType, RoutedStanza, StanzaErrorCondition, StanzaType};

use super::moderation::scratch;
use super::persistence::persistent_room;
use super::rooms::{
    ALICE, BOB, FIRSTWITCH, ROOM, assert_refused, error_of, iq, join, room_with_bob, unlock_request,
};
use super::support::{El, G, Harness, SERVICE, el, record, stanza};
use crate::muc::ADMIN_NAMESPACE;
use crate::muc::admin::{
    self, AdminRequest, MAX_ADMIN_ITEMS, MAX_ADMIN_LIST_REPLY_BYTES, MAX_ADMIN_REASON_BYTES,
    MAX_BARE_JID_BYTES, admin_envelope_len, affiliation_item_len, page_request,
};
use crate::muc::options::MAX_AFFILIATIONS_PER_ROOM;
use crate::muc::room::{
    Affiliation, AffiliationItem, MAX_RESERVED_NICK_BYTES, PagePosition, PageRequest,
};

const TREASON: &str = "Treason";
const BUDGET: usize = 9_000;

pub(super) fn item(affiliation: &str, jid: &str) -> El {
    el("item", ADMIN_NAMESPACE)
        .attr("affiliation", affiliation)
        .attr("jid", jid)
}

pub(super) fn because(item: El, reason: &str) -> El {
    item.child(el("reason", ADMIN_NAMESPACE).text(reason))
}

pub(super) fn query(items: Vec<El>) -> El {
    items
        .into_iter()
        .fold(el("query", ADMIN_NAMESPACE), El::child)
}

fn listed(affiliation: &str) -> El {
    el("item", ADMIN_NAMESPACE).attr("affiliation", affiliation)
}

fn paging(set: &[(&'static str, &str)]) -> El {
    set.iter().fold(el("set", RSM), |paging, (name, text)| {
        let child = el(name, RSM);
        paging.child(if text.is_empty() {
            child
        } else {
            child.text(text)
        })
    })
}

fn parse_set(items: Vec<El>) -> Result<Vec<AffiliationItem>, StanzaErrorCondition> {
    let request = stanza(
        StanzaType::Iq(IqType::Set),
        ALICE,
        ROOM,
        Some("ban1"),
        &[query(items)],
    );
    let view = request.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    match admin::parse(IqType::Set, &query, scratch)? {
        AdminRequest::Affiliations(items) => Ok(items),
        other => panic!("an affiliation set read as {other:?}"),
    }
}

fn parse_list(items: Vec<El>) -> Result<(Affiliation, PageRequest), StanzaErrorCondition> {
    let request = stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        ROOM,
        Some("ban2"),
        &[query(items)],
    );
    let view = request.resolve().unwrap();
    let query = view.children().unwrap().next().unwrap().unwrap();
    match admin::parse(IqType::Get, &query, scratch)? {
        AdminRequest::AffiliationList {
            affiliation,
            paging,
        } => Ok((affiliation, page_request(paging, BUDGET))),
        other => panic!("an affiliation list request read as {other:?}"),
    }
}

fn read(jid: &str, affiliation: Option<Affiliation>, reason: Option<&str>) -> AffiliationItem {
    AffiliationItem {
        jid: jid.into(),
        affiliation,
        nick: None,
        reason: reason.map(Into::into),
        local: false,
    }
}

/// A member item that sets the nickname, or releases it when `nick` is None.
fn read_nick(jid: &str, nick: Option<&str>) -> AffiliationItem {
    AffiliationItem {
        nick: Some(nick.map(Into::into)),
        ..read(jid, Some(Affiliation::Member), None)
    }
}

#[test]
fn affiliation_sets_of_the_specification_are_read() {
    let cambridge = "earlofcambridge@shakespeare.lit";
    let (scroop, grey) = (
        "lordscroop@shakespeare.lit",
        "sirthomasgrey@shakespeare.lit",
    );
    let (hag, hecate) = ("hag66@shakespeare.lit", "hecate@shakespeare.lit");
    let wicca = "wiccarocks@shakespeare.lit";
    let outcast = Some(Affiliation::Outcast);
    let cases = [
        (
            "Example 110",
            vec![item("outcast", cambridge)],
            vec![read(cambridge, outcast, None)],
        ),
        (
            "Example 111",
            vec![because(item("outcast", cambridge), TREASON)],
            vec![read(cambridge, outcast, Some(TREASON))],
        ),
        (
            "Example 118",
            vec![
                because(item("outcast", scroop), TREASON),
                because(item("outcast", grey), TREASON),
            ],
            vec![
                read(scroop, outcast, Some(TREASON)),
                read(grey, outcast, Some(TREASON)),
            ],
        ),
        (
            "Example 120",
            vec![item("member", hag).attr("nick", "thirdwitch")],
            vec![read_nick(hag, Some("thirdwitch"))],
        ),
        (
            "Example 124",
            vec![item("none", hag)],
            vec![read(hag, None, None)],
        ),
        (
            "Example 131",
            vec![item("none", hag), item("member", hecate)],
            vec![
                read(hag, None, None),
                read(hecate, Some(Affiliation::Member), None),
            ],
        ),
        (
            "Example 183",
            vec![item("owner", hecate)],
            vec![read(hecate, Some(Affiliation::Owner), None)],
        ),
        (
            "Example 186",
            vec![item("admin", wicca)],
            vec![read(wicca, Some(Affiliation::Admin), None)],
        ),
        (
            "Example 191",
            vec![item("none", wicca)],
            vec![read(wicca, None, None)],
        ),
        (
            "Example 198",
            vec![item("none", hag), item("admin", hecate)],
            vec![
                read(hag, None, None),
                read(hecate, Some(Affiliation::Admin), None),
            ],
        ),
    ];
    for (example, items, expected) in cases {
        assert_eq!(parse_set(items), Ok(expected), "{example}");
    }
}

#[test]
fn affiliation_list_requests_of_the_specification_are_read() {
    let unpaged = page_request(None, BUDGET);
    for (example, affiliation, expected) in [
        ("Example 116", "outcast", Affiliation::Outcast),
        ("Example 129", "member", Affiliation::Member),
        ("Example 181", "owner", Affiliation::Owner),
        ("Example 196", "admin", Affiliation::Admin),
    ] {
        assert_eq!(
            parse_list(vec![listed(affiliation)]),
            Ok((expected, unpaged.clone())),
            "{example}"
        );
    }
}

#[test]
fn an_address_is_normalized_to_its_bare_jid_or_its_domain() {
    assert_eq!(
        parse_set(vec![item("member", "Hag66@Shakespeare.LIT/pda")]),
        Ok(vec![read(
            "hag66@shakespeare.lit",
            Some(Affiliation::Member),
            None
        )])
    );
    assert_eq!(
        parse_set(vec![
            because(item("outcast", "Shakespeare.LIT/globe"), TREASON),
            item("none", "shakespeare.lit"),
        ]),
        Ok(vec![
            read("shakespeare.lit", Some(Affiliation::Outcast), Some(TREASON)),
            read("shakespeare.lit", None, None),
        ])
    );
}

#[test]
fn a_nickname_is_normalized_bounded_and_read_only_for_an_affiliation_that_holds_one() {
    let hag = "hag66@shakespeare.lit";
    let named = |affiliation, nick: &str| vec![item(affiliation, hag).attr("nick", nick)];
    let longest = "n".repeat(MAX_RESERVED_NICK_BYTES);
    for (nick, expected) in [
        ("third\u{a0}witch", Some("third witch")),
        (longest.as_str(), Some(longest.as_str())),
        ("\u{210c}eath", Some("Heath")),
        ("", None),
    ] {
        assert_eq!(
            parse_set(named("member", nick)),
            Ok(vec![read_nick(hag, expected)])
        );
    }
    let unusable = "third\u{200d}witch";
    for (nick, refusal) in [
        (
            "n".repeat(MAX_RESERVED_NICK_BYTES + 1),
            StanzaErrorCondition::NotAcceptable,
        ),
        ("n".repeat(8_000), StanzaErrorCondition::NotAcceptable),
        (unusable.to_owned(), StanzaErrorCondition::BadRequest),
        (" ".to_owned(), StanzaErrorCondition::BadRequest),
        ("\u{5d0}a".to_owned(), StanzaErrorCondition::BadRequest),
        ("\u{1f600}".to_owned(), StanzaErrorCondition::BadRequest),
        ("\u{fdfa}".repeat(8), StanzaErrorCondition::NotAcceptable),
    ] {
        for affiliation in ["member", "admin", "owner"] {
            assert_eq!(
                parse_set(named(affiliation, &nick)),
                Err(refusal),
                "{affiliation} {nick:?}"
            );
        }
    }
    for (affiliation, expected) in [("none", None), ("outcast", Some(Affiliation::Outcast))] {
        assert_eq!(
            parse_set(named(affiliation, unusable)),
            Ok(vec![read(hag, expected, None)])
        );
    }
}

#[test]
fn affiliation_sets_at_their_bounds_are_read_and_empty_reasons_dropped() {
    let items = (0..MAX_ADMIN_ITEMS)
        .map(|index| item("member", &format!("witch{index}@shakespeare.lit")))
        .collect();
    assert_eq!(
        parse_set(items).map(|items| items.len()),
        Ok(MAX_ADMIN_ITEMS)
    );
    let hag = "hag66@shakespeare.lit";
    let longest = "r".repeat(MAX_ADMIN_REASON_BYTES);
    assert_eq!(
        parse_set(vec![because(item("outcast", hag), &longest)]),
        Ok(vec![read(hag, Some(Affiliation::Outcast), Some(&longest))])
    );
    assert_eq!(
        parse_set(vec![because(item("outcast", hag), "")]),
        Ok(vec![read(hag, Some(Affiliation::Outcast), None)])
    );
}

#[test]
fn a_uid_as_long_as_the_longest_bare_jid_is_read() {
    let longest = "u".repeat(MAX_BARE_JID_BYTES);
    let (_, page) = parse_list(vec![listed("outcast"), paging(&[("after", &longest)])]).unwrap();
    assert_eq!(page.position, PagePosition::After(longest.into()));
}

#[test]
fn malformed_affiliation_requests_are_refused_before_the_room_sees_them() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let hag = "hag66@shakespeare.lit";
    let too_many = (0..=MAX_ADMIN_ITEMS)
        .map(|index| item("member", &format!("witch{index}@shakespeare.lit")))
        .collect();
    let too_long = "r".repeat(MAX_ADMIN_REASON_BYTES + 1);
    let long_uid = "u".repeat(MAX_BARE_JID_BYTES + 1);
    let cases = [
        (
            "a malformed address",
            IqType::Set,
            query(vec![item("member", "hag66@")]),
            ("modify", "jid-malformed"),
        ),
        (
            "a domain made a member",
            IqType::Set,
            query(vec![item("member", "shakespeare.lit")]),
            ("modify", "not-acceptable"),
        ),
        (
            "a domain made an admin",
            IqType::Set,
            query(vec![item("admin", "shakespeare.lit")]),
            ("modify", "not-acceptable"),
        ),
        (
            "an affiliation item then a role item",
            IqType::Set,
            query(vec![
                item("member", hag),
                el("item", ADMIN_NAMESPACE)
                    .attr("nick", "thirdwitch")
                    .attr("role", "none"),
            ]),
            ("modify", "bad-request"),
        ),
        (
            "no address",
            IqType::Set,
            query(vec![listed("member")]),
            ("modify", "bad-request"),
        ),
        (
            "an unknown affiliation",
            IqType::Set,
            query(vec![item("king", hag)]),
            ("modify", "bad-request"),
        ),
        (
            "too many items",
            IqType::Set,
            query(too_many),
            ("modify", "not-acceptable"),
        ),
        (
            "too long a reason",
            IqType::Set,
            query(vec![because(item("outcast", hag), &too_long)]),
            ("modify", "not-acceptable"),
        ),
        (
            "a list of no affiliation",
            IqType::Get,
            query(vec![listed("none")]),
            ("modify", "bad-request"),
        ),
        (
            "a list item with an address",
            IqType::Get,
            query(vec![listed("member"), listed("outcast")]),
            ("modify", "bad-request"),
        ),
        (
            "a UID longer than any bare JID",
            IqType::Get,
            query(vec![listed("outcast"), paging(&[("before", &long_uid)])]),
            ("cancel", "item-not-found"),
        ),
    ];
    for (shape, kind, payload, expected) in cases {
        let result = h.send(iq(kind, ALICE, ROOM, payload));
        assert!(result.is_err(), "{shape}: refused by the handler");
        assert_refused(&h, result, ALICE, expected);
        let delivered = h.delivered();
        assert!(delivered.is_empty(), "{shape}: {delivered:?}");
    }
}

fn set_affiliations(h: &Harness, from: &str, items: Vec<El>) {
    h.send(iq(IqType::Set, from, ROOM, query(items))).unwrap();
    let delivered = h.delivered();
    assert!(
        delivered
            .iter()
            .any(|out| out.to == from && out.xml.contains("type=\"result\"")),
        "{delivered:?}"
    );
}

#[derive(Debug)]
struct AffiliationList {
    xml: String,
    items: usize,
    set: Option<String>,
}

impl AffiliationList {
    fn last(&self) -> &str {
        let start = self.xml.find("<last>").expect(&self.xml) + "<last>".len();
        &self.xml[start..start + self.xml[start..].find("</last>").unwrap()]
    }
}

fn list_request(
    from: &str,
    id: &str,
    affiliation: &str,
    set: Option<&[(&'static str, &str)]>,
) -> RoutedStanza<G> {
    let mut items = vec![listed(affiliation)];
    items.extend(set.map(paging));
    stanza(
        StanzaType::Iq(IqType::Get),
        from,
        ROOM,
        Some(id),
        &[query(items)],
    )
}

fn affiliation_list(
    h: &Harness,
    from: &str,
    id: &str,
    affiliation: &str,
    set: Option<&[(&'static str, &str)]>,
) -> AffiliationList {
    h.send(list_request(from, id, affiliation, set)).unwrap();
    let delivered = h.delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
    assert_eq!(delivered[0].to, from);
    let xml = delivered[0].xml.clone();
    let set = xml.find("<set ").map(|start| {
        let end = start + xml[start..].find("</set>").expect(&xml) + "</set>".len();
        assert!(xml[end..].starts_with("</query></iq>"), "{xml}");
        xml[start..end].to_owned()
    });
    AffiliationList {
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
fn affiliation_item_lengths_follow_the_serializer_with_escaped_characters() {
    let owner = "alice@localhost/d\"e&s<k'>";
    let h = Harness::new(None);
    h.send(join(owner, FIRSTWITCH)).unwrap();
    h.send(unlock_request(owner)).unwrap();
    h.delivered();
    let quoted = "A \"worthy\" <fellow> & 'friend'";
    let escaped = "\"&<>'".repeat(MAX_ADMIN_REASON_BYTES / 5);
    let bans = [
        ("bob@localhost", Some(quoted)),
        ("carol@localhost", None),
        ("shakespeare.lit", Some(escaped.as_str())),
    ];
    let items = bans
        .iter()
        .map(|(jid, reason)| match reason {
            Some(reason) => because(item("outcast", jid), reason),
            None => item("outcast", jid),
        })
        .collect();
    set_affiliations(&h, owner, items);
    let id = "l\"i&s<t'1>\t";
    let envelope = admin_envelope_len(Some(id), ROOM, owner);
    let len = |(jid, reason): &(&str, Option<&str>)| {
        affiliation_item_len(Affiliation::Outcast, jid, None, *reason)
    };

    let whole = affiliation_list(&h, owner, id, "outcast", None);
    assert_eq!((whole.items, whole.set.as_deref()), (3, None), "{whole:?}");
    assert_eq!(
        whole.xml.len(),
        envelope + bans.iter().map(len).sum::<usize>(),
        "{}",
        whole.xml
    );

    let page = affiliation_list(
        &h,
        owner,
        id,
        "outcast",
        Some(&[("max", "2"), ("after", "b")]),
    );
    assert_eq!(page.items, 2, "{page:?}");
    assert_eq!(
        page.xml.len(),
        envelope + len(&bans[0]) + len(&bans[1]) + written_set(bans[0].0, 0, bans[1].0, 3),
        "{}",
        page.xml
    );

    set_affiliations(&h, owner, vec![item("member", "dave@localhost")]);
    let members = affiliation_list(&h, owner, id, "member", None);
    assert_eq!(
        members.xml.len(),
        envelope + affiliation_item_len(Affiliation::Member, "dave@localhost", None, None),
        "{}",
        members.xml
    );
}

#[test]
fn a_member_list_shows_nicknames_and_counts_them_at_a_page_boundary() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let nick = |index: usize| format!("{index:02}{}", "&".repeat(MAX_RESERVED_NICK_BYTES - 2));
    let jid = |index: usize| format!("m{index:02}@localhost");
    let members = 12;
    set_affiliations(
        &h,
        ALICE,
        (0..members)
            .map(|index| item("member", &jid(index)).attr("nick", &nick(index)))
            .collect(),
    );
    let len =
        |index| affiliation_item_len(Affiliation::Member, &jid(index), Some(&nick(index)), None);
    let envelope = admin_envelope_len(Some("page"), ROOM, ALICE);

    let first = affiliation_list(&h, ALICE, "page", "member", None);
    let shown = first.items;
    assert!(shown < members, "{shown}");
    let used = |items: usize| {
        envelope
            + (0..items).map(len).sum::<usize>()
            + written_set(&jid(0), 0, &jid(items - 1), members)
    };
    assert_eq!(first.xml.len(), used(shown), "{}", first.xml);
    assert!(used(shown) <= MAX_ADMIN_LIST_REPLY_BYTES);
    assert!(used(shown + 1) > MAX_ADMIN_LIST_REPLY_BYTES);
    assert!(
        first.xml.contains(&format!(
            "<item affiliation=\"member\" jid=\"m00@localhost\" nick=\"00{}\"/>",
            "&amp;".repeat(MAX_RESERVED_NICK_BYTES - 2)
        )),
        "{}",
        first.xml
    );

    set_affiliations(
        &h,
        ALICE,
        vec![
            item("member", &jid(0)).attr("nick", ""),
            item("none", &jid(1)),
        ],
    );
    let page = affiliation_list(&h, ALICE, "page", "member", Some(&[("max", "1")]));
    assert!(
        page.xml
            .contains("<item affiliation=\"member\" jid=\"m00@localhost\"/>"),
        "{}",
        page.xml
    );
}

#[test]
fn a_persistent_room_keeps_its_nicknames_across_a_restart() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let items = vec![
        item("owner", "alice@localhost").attr("nick", "firstwitch"),
        item("member", "bob@localhost").attr("nick", "thirdwitch"),
    ];
    h.send(iq(IqType::Set, ALICE, ROOM, query(items))).unwrap();
    h.sends_until_one_to(ALICE);
    assert_eq!(
        h.stored_rows(SERVICE, "room"),
        [("bob@localhost".to_owned(), b"\x02thirdwitch".to_vec())]
    );
    let stored = h.stored(SERVICE);

    let h = h.restarted(None).unwrap();
    assert_eq!(h.stored(SERVICE), stored, "startup writes nothing");
    for (affiliation, jid, nick) in [
        ("owner", "alice@localhost", "firstwitch"),
        ("member", "bob@localhost", "thirdwitch"),
    ] {
        let list = affiliation_list(&h, ALICE, "list", affiliation, None);
        let expected = format!("jid=\"{jid}\" nick=\"{nick}\"");
        assert!(list.xml.contains(&expected), "{}", list.xml);
    }
}

fn long_domain() -> String {
    let label = |letter: &str, len: usize| letter.repeat(len);
    [
        label("d", 63),
        label("e", 63),
        label("f", 63),
        label("g", 61),
    ]
    .join(".")
}

#[test]
fn ban_list_pages_stay_within_the_bound_with_the_longest_addresses_and_reasons() {
    let h = Harness::new(None);
    room_with_bob(&h);
    let domain = long_domain();
    assert_eq!(domain.len(), 253);
    let reason = "&".repeat(MAX_ADMIN_REASON_BYTES);
    let bans: Vec<String> = (0..24)
        .map(|index| format!("{index:02}{}@{domain}", "l".repeat(1_021)))
        .collect();
    for ban in &bans {
        set_affiliations(&h, ALICE, vec![because(item("outcast", ban), &reason)]);
    }
    let len = |jid: &str| affiliation_item_len(Affiliation::Outcast, jid, None, Some(&reason));
    let envelope = admin_envelope_len(Some("page"), ROOM, ALICE);
    let mut seen = 0;
    let mut after: Option<String> = None;
    while seen < bans.len() {
        let set: Option<Vec<(&'static str, &str)>> =
            after.as_deref().map(|after| vec![("after", after)]);
        let list = affiliation_list(&h, ALICE, "page", "outcast", set.as_deref());
        assert!(list.items >= 2, "{list:?}");
        assert!(
            list.xml.len() <= MAX_ADMIN_LIST_REPLY_BYTES,
            "{}",
            list.xml.len()
        );
        let page = &bans[seen..seen + list.items];
        let (first, last) = (&page[0], &page[page.len() - 1]);
        assert_eq!(list.last(), last);
        let used = envelope + page.iter().map(|jid| len(jid)).sum::<usize>();
        assert_eq!(
            list.xml.len(),
            used + written_set(first, seen, last, bans.len()),
            "{}",
            list.xml
        );
        if let Some(next) = bans.get(seen + list.items) {
            assert!(
                used + len(next) + written_set(first, seen, next, bans.len())
                    > MAX_ADMIN_LIST_REPLY_BYTES,
                "the page could hold one more item"
            );
        }
        seen += list.items;
        after = Some(last.clone());
    }
    let bob = affiliation_list(&h, BOB, "page", "outcast", Some(&[("max", "0")]));
    assert!(bob.xml.contains("<forbidden "), "{}", bob.xml);
    assert!(!bob.xml.contains("<count>"), "{}", bob.xml);
}

/// Sends an affiliation set to `room` and waits for its answer, which may follow a storage write.
fn stored_set(h: &Harness, from: &str, room: &str, items: Vec<El>) -> String {
    let jid = format!("{room}@{SERVICE}");
    h.send(iq(IqType::Set, from, &jid, query(items))).unwrap();
    let answers: Vec<String> = h
        .sends_until_one_to(from)
        .into_iter()
        .filter(|out| out.to == from && out.xml.starts_with("<iq"))
        .map(|out| out.xml)
        .collect();
    assert_eq!(answers.len(), 1, "{answers:?}");
    answers.into_iter().next().unwrap_or_default()
}

fn addresses(list: &AffiliationList) -> Vec<&str> {
    list.xml
        .split("jid=\"")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .collect()
}

fn count(h: &Harness, affiliation: &str) -> String {
    let list = affiliation_list(h, ALICE, "count", affiliation, Some(&[("max", "0")]));
    let start = list.xml.find("<count>").expect(&list.xml) + "<count>".len();
    list.xml[start..start + list.xml[start..].find("</count>").unwrap()].to_owned()
}

#[test]
fn a_persistent_room_keeps_its_lists_across_a_restart_and_startup_writes_nothing() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let answer = stored_set(
        &h,
        ALICE,
        "room",
        vec![
            because(item("outcast", "bob@localhost"), TREASON),
            item("member", "carol@localhost"),
            item("admin", "dave@localhost"),
        ],
    );
    assert!(answer.contains("type=\"result\""), "{answer}");
    let rows = h.stored_rows(SERVICE, "room");
    assert_eq!(rows.len(), 3);

    let h = h.restarted(None).unwrap();
    assert_eq!(h.stored_rows(SERVICE, "room"), rows);
    let bans = affiliation_list(&h, ALICE, "bans", "outcast", None);
    assert!(bans.xml.contains(TREASON), "{}", bans.xml);
    for (affiliation, jid) in [
        ("outcast", "bob@localhost"),
        ("member", "carol@localhost"),
        ("admin", "dave@localhost"),
    ] {
        let list = affiliation_list(&h, ALICE, "list", affiliation, None);
        assert_eq!(addresses(&list), [jid]);
    }
    let result = h.send(join(BOB, &format!("{ROOM}/bob")));
    assert_refused(&h, result, BOB, ("auth", "forbidden"));
}

#[test]
fn restore_skips_entries_it_cannot_read_and_keeps_the_others() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let longest_reason = [&[3][..], "r".repeat(MAX_ADMIN_REASON_BYTES).as_bytes()].concat();
    h.store_rows(
        SERVICE,
        "room",
        &[
            ("alice@localhost", b"\x01"),
            ("bob@localhost", b"\x03Treason"),
            ("carol@localhost", b"\x09"),
            ("dave@localhost", b"\x02"),
            ("erin@localhost", b"\x01\xff"),
            ("heath@localhost", &longest_reason),
            ("", b"\x02"),
        ],
    );
    let rows = h.stored_rows(SERVICE, "room");

    let h = h.restarted(None).unwrap();
    assert_eq!(
        h.stored_rows(SERVICE, "room"),
        rows,
        "skipped entries stay stored"
    );
    let owners = affiliation_list(&h, ALICE, "owners", "owner", None);
    assert_eq!(addresses(&owners), ["alice@localhost"]);
    let admins = affiliation_list(&h, ALICE, "admins", "admin", None);
    assert!(addresses(&admins).is_empty());
    let members = affiliation_list(&h, ALICE, "members", "member", None);
    assert_eq!(addresses(&members), ["dave@localhost"]);
    let bans = affiliation_list(&h, ALICE, "bans", "outcast", None);
    assert_eq!(addresses(&bans), ["bob@localhost", "heath@localhost"]);
}

#[test]
fn restore_keeps_at_most_the_entries_and_bytes_that_any_setting_allows() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    persistent_room(&h, ALICE, "coven");
    let many: Vec<String> = (0..=MAX_AFFILIATIONS_PER_ROOM)
        .map(|index| format!("m{index:04}@localhost"))
        .collect();
    let rows: Vec<(&str, &[u8])> = many
        .iter()
        .map(|jid| (jid.as_str(), &b"\x02"[..]))
        .collect();
    h.store_rows(SERVICE, "room", &rows);
    let long: Vec<String> = (0..=128)
        .map(|index| format!("{index:03}{}", "a".repeat(1_021)))
        .collect();
    let rows: Vec<(&str, &[u8])> = long
        .iter()
        .map(|jid| (jid.as_str(), &b"\x02"[..]))
        .collect();
    h.store_rows(SERVICE, "coven", &rows);

    let h = h.restarted(None).unwrap();
    assert_eq!(count(&h, "member"), MAX_AFFILIATIONS_PER_ROOM.to_string());
    let last = affiliation_list(&h, ALICE, "last", "member", Some(&[("before", "")]));
    assert_eq!(last.last(), many[MAX_AFFILIATIONS_PER_ROOM - 1]);
    let coven = format!("coven@{SERVICE}");
    h.send(stanza(
        StanzaType::Iq(IqType::Get),
        ALICE,
        &coven,
        Some("coven"),
        &[query(vec![listed("member"), paging(&[("max", "0")])])],
    ))
    .unwrap();
    let reply = h.delivered().remove(0).xml;
    assert!(reply.contains("<count>128</count>"), "{reply}");
}

#[test]
fn a_room_restored_beyond_a_lowered_limit_keeps_its_entries_and_refuses_only_additions() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let answer = stored_set(
        &h,
        ALICE,
        "room",
        vec![
            because(item("outcast", "bob@localhost"), TREASON),
            item("member", "carol@localhost"),
            item("admin", "dave@localhost"),
        ],
    );
    assert!(answer.contains("type=\"result\""), "{answer}");

    let lowered = Some("max_affiliations_per_room = 1");
    let h = h.restarted(lowered).unwrap();
    assert_eq!(count(&h, "member"), "1");
    assert_eq!(count(&h, "outcast"), "1");
    assert_eq!(count(&h, "admin"), "1");
    let result = h.send(join(BOB, &format!("{ROOM}/bob")));
    assert_refused(&h, result, BOB, ("auth", "forbidden"));

    let added = stored_set(&h, ALICE, "room", vec![item("member", "erin@localhost")]);
    assert_eq!(
        super::rooms::error_of(&added),
        ("wait".into(), "resource-constraint".into())
    );
    let removed = stored_set(&h, ALICE, "room", vec![item("none", "carol@localhost")]);
    assert!(removed.contains("type=\"result\""), "{removed}");
    let members = affiliation_list(&h, ALICE, "members", "member", None);
    assert!(addresses(&members).is_empty(), "{}", members.xml);
    assert!(
        h.stored_rows(SERVICE, "room")
            .iter()
            .all(|(jid, _)| jid != "carol@localhost")
    );
}

#[test]
fn a_record_without_entries_restores_as_a_room_without_lists() {
    let h = Harness::new(None);
    h.store_record(SERVICE, "room", &record("alice@localhost"));
    h.start().unwrap();

    for affiliation in ["admin", "member", "outcast"] {
        let list = affiliation_list(&h, ALICE, "empty", affiliation, None);
        assert!(addresses(&list).is_empty(), "{}", list.xml);
    }
    let owners = affiliation_list(&h, ALICE, "owners", "owner", None);
    assert_eq!(addresses(&owners), ["alice@localhost"]);
}

#[test]
fn restore_skips_entries_that_name_any_owner() {
    let h = Harness::new(None);
    let owners = [record("alice@localhost"), record("bob@localhost")].concat();
    h.store_record(SERVICE, "room", &owners);
    h.store_rows(
        SERVICE,
        "room",
        &[("bob@localhost", b"\x01"), ("carol@localhost", b"\x02")],
    );
    h.start().unwrap();

    let owners = affiliation_list(&h, BOB, "owners", "owner", None);
    assert_eq!(addresses(&owners), ["alice@localhost", "bob@localhost"]);
    let admins = affiliation_list(&h, BOB, "admins", "admin", None);
    assert!(addresses(&admins).is_empty(), "{}", admins.xml);
    let members = affiliation_list(&h, BOB, "members", "member", None);
    assert_eq!(addresses(&members), ["carol@localhost"]);
}

#[test]
fn an_owner_item_for_another_server_is_refused_in_a_persistent_room() {
    let h = Harness::new(None);
    persistent_room(&h, ALICE, "room");
    let room = format!("room@{SERVICE}");

    let remote = item("owner", "romeo@montague.lit/garden");
    h.send(iq(IqType::Set, ALICE, &room, query(vec![remote])))
        .unwrap();
    let refused = h.sends_until_one_to(ALICE);
    assert_eq!(
        error_of(&refused[0].xml),
        ("cancel".into(), "not-allowed".into())
    );
    assert!(
        refused[0].xml.contains("jid=\"romeo@montague.lit\""),
        "{}",
        refused[0].xml
    );

    h.send(iq(
        IqType::Set,
        ALICE,
        &room,
        query(vec![item("owner", "bob@localhost")]),
    ))
    .unwrap();
    assert!(
        h.sends_until_one_to(ALICE)[0]
            .xml
            .contains("type=\"result\"")
    );
    let owners = affiliation_list(&h, ALICE, "owners", "owner", None);
    assert_eq!(addresses(&owners), ["alice@localhost", "bob@localhost"]);
}
