// SPDX-License-Identifier: Apache-2.0

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, TestResult};

use super::config::{PUBLICROOM, field, notice_from, result_from, submit_to};
use super::{
    ALICE, BOB, CLIENT, DISCO_INFO, DISCO_ITEMS, INSTANT, RSM, SERVICE, alice, create, depart,
    expect_error, service_info, user,
};

pub(super) fn occupant(service: &str, room: &str) -> String {
    format!("{room}@{service}/firstwitch")
}

/// Creates `room` and makes it public; the owner stays joined so a temporary room lives on.
pub(super) fn open_public(owner: &mut Client, real: &str, service: &str, room: &str) -> TestResult {
    let address = format!("{room}@{service}");
    create(owner, real, &occupant(service, room))?;
    submit_to(owner, &address, "public", &[field(PUBLICROOM, &["1"])])?;
    owner.expect_xml(&result_from(&address, real, "public"))?;
    owner.expect_xml(&notice_from(&address, real))
}

pub(super) fn list(client: &mut Client, service: &str, id: &str, set: Option<&str>) -> TestResult {
    let set = set.map_or_else(String::new, |set| format!("<set xmlns='{RSM}'>{set}</set>"));
    client.send(&format!(
        "<iq type='get' to='{service}' id='{id}'><query xmlns='{DISCO_ITEMS}'>{set}</query></iq>"
    ))
}

pub(super) fn items(service: &str, rooms: &[&str]) -> String {
    rooms
        .iter()
        .map(|room| format!("<item jid='{room}@{service}'/>"))
        .collect()
}

pub(super) fn page_set(first: &str, index: usize, last: &str, count: usize) -> String {
    format!(
        "<set xmlns='{RSM}'><first index='{index}'>{first}</first><last>{last}</last><count>{count}</count></set>"
    )
}

pub(super) fn count_only(count: usize) -> String {
    format!("<set xmlns='{RSM}'><count>{count}</count></set>")
}

pub(super) fn page(service: &str, to: &str, id: &str, content: &str) -> String {
    format!(
        "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{service}' to='{to}'><query xmlns='{DISCO_ITEMS}'>{content}</query></iq>"
    )
}

fn read_page<'a>(reply: &'a Element, id: &str) -> TestResult<(Vec<&'a str>, Option<&'a Element>)> {
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    let query = reply.child(DISCO_ITEMS, "query")?;
    let mut rooms = Vec::new();
    let mut set = None;
    for child in &query.children {
        assert!(set.is_none(), "a child after the set: {reply:?}");
        if child.namespace == RSM && child.name == "set" {
            set = Some(child);
            continue;
        }
        child.assert_name(DISCO_ITEMS, "item");
        let jid = child.attribute("jid").ok_or("item without a jid")?;
        let room = jid
            .strip_suffix(&format!("@{SERVICE}"))
            .ok_or("item outside the service")?;
        rooms.push(room);
    }
    Ok((rooms, set))
}

fn features(reply: &Element, namespace: &str) -> TestResult<Vec<String>> {
    Ok(reply
        .child(namespace, "query")?
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var").map(str::to_owned))
        .collect())
}

#[test]
fn client_pages_forward_backward_by_position_and_to_the_last_page() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let rooms = ["r1", "r2", "r3", "r4", "r5"];
    for room in rooms {
        open_public(&mut alice, ALICE, SERVICE, room)?;
    }

    for (id, set, listed, reply_set) in [
        (
            "first",
            "<max>2</max>",
            &rooms[..2],
            page_set("r1", 0, "r2", 5),
        ),
        (
            "next",
            "<max>2</max><after>r2</after>",
            &rooms[2..4],
            page_set("r3", 2, "r4", 5),
        ),
        (
            "one-left",
            "<max>2</max><after>r4</after>",
            &rooms[4..],
            page_set("r5", 4, "r5", 5),
        ),
        ("past-last", "<after>r5</after>", &[][..], count_only(5)),
        (
            "previous",
            "<max>2</max><before>r3</before>",
            &rooms[..2],
            page_set("r1", 0, "r2", 5),
        ),
        (
            "last",
            "<max>2</max><before/>",
            &rooms[3..],
            page_set("r4", 3, "r5", 5),
        ),
        (
            "position",
            "<max>2</max><index>1</index>",
            &rooms[1..3],
            page_set("r2", 1, "r3", 5),
        ),
        (
            "past-count",
            "<max>2</max><index>5</index>",
            &[],
            count_only(5),
        ),
        ("count", "<max>0</max>", &[], count_only(5)),
    ] {
        list(&mut bob, SERVICE, id, Some(set))?;
        bob.expect_xml(&page(
            SERVICE,
            BOB,
            id,
            &format!("{}{reply_set}", items(SERVICE, listed)),
        ))?;
    }

    for room in rooms {
        depart(&mut alice, &occupant(SERVICE, room), &mut [])?;
    }
    bob.close()?;
    alice.close()
}

#[test]
fn hidden_and_locked_rooms_are_not_listed_counted_or_found_through_a_uid() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open_public(&mut alice, ALICE, SERVICE, "alpha")?;
    let bravo = format!("bravo@{SERVICE}");
    create(&mut alice, ALICE, &occupant(SERVICE, "bravo"))?;
    alice.send(&format!(
        "<iq type='set' to='{bravo}' id='bravo-instant'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&result_from(&bravo, ALICE, "bravo-instant"))?;
    create(&mut alice, ALICE, &occupant(SERVICE, "charlie"))?;
    open_public(&mut alice, ALICE, SERVICE, "delta")?;

    list(&mut bob, SERVICE, "unpaged", None)?;
    bob.expect_xml(&page(
        SERVICE,
        BOB,
        "unpaged",
        &items(SERVICE, &["alpha", "delta"]),
    ))?;
    let alpha = format!(
        "{}{}",
        items(SERVICE, &["alpha"]),
        page_set("alpha", 0, "alpha", 2)
    );
    let delta = format!(
        "{}{}",
        items(SERVICE, &["delta"]),
        page_set("delta", 1, "delta", 2)
    );
    for (id, set, content) in [
        (
            "max",
            "<max>10</max>",
            format!(
                "{}{}",
                items(SERVICE, &["alpha", "delta"]),
                page_set("alpha", 0, "delta", 2)
            ),
        ),
        ("position", "<index>1</index>", delta.clone()),
        ("after-hidden", "<after>bravo</after>", delta.clone()),
        ("after-unused", "<after>brazil</after>", delta),
        ("before-locked", "<before>charlie</before>", alpha.clone()),
        ("before-unused", "<before>chopin</before>", alpha),
    ] {
        list(&mut bob, SERVICE, id, Some(set))?;
        bob.expect_xml(&page(SERVICE, BOB, id, &content))?;
    }

    for room in ["alpha", "bravo", "charlie", "delta"] {
        depart(&mut alice, &occupant(SERVICE, room), &mut [])?;
    }
    bob.close()?;
    alice.close()
}

#[test]
fn unpaged_room_list_that_does_not_fit_gets_the_first_page_and_a_set() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let rooms: Vec<String> = (0..12)
        .map(|room| format!("{room:02}{}", "w".repeat(898)))
        .collect();
    for room in &rooms {
        open_public(&mut alice, ALICE, SERVICE, room)?;
    }

    list(&mut bob, SERVICE, "unpaged", None)?;
    let reply = bob.receive()?;
    let (first, set) = read_page(&reply, "unpaged")?;
    assert!(!first.is_empty() && first.len() < rooms.len(), "{reply:?}");
    assert_eq!(first, rooms[..first.len()], "list order");
    set.ok_or("partial list without a set")?
        .assert_xml(&page_set(&rooms[0], 0, first[first.len() - 1], 12))?;

    let mut paged: Vec<String> = first.iter().map(|room| (*room).to_owned()).collect();
    for turn in 0..rooms.len() {
        let id = format!("next-{turn}");
        let after = format!("<after>{}</after>", paged[paged.len() - 1]);
        list(&mut bob, SERVICE, &id, Some(&after))?;
        let reply = bob.receive()?;
        let (next, set) = read_page(&reply, &id)?;
        let set = set.ok_or("page without a set")?;
        if next.is_empty() {
            set.assert_xml(&count_only(12))?;
            break;
        }
        set.assert_xml(&page_set(next[0], paged.len(), next[next.len() - 1], 12))?;
        paged.extend(next.iter().map(|room| (*room).to_owned()));
    }
    assert_eq!(paged, rooms);

    for room in &rooms {
        depart(&mut alice, &occupant(SERVICE, room), &mut [])?;
    }
    bob.close()?;
    alice.close()
}

#[test]
fn paging_errors_follow_the_check_order() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open_public(&mut alice, ALICE, SERVICE, "r1")?;

    for (id, set) in [
        ("max-and-index", "<max>ten</max><index>1</index>"),
        ("after-and-before", "<after>a</after><before>b</before>"),
        (
            "index-and-after",
            "<max>2</max><index>1</index><after>r1</after>",
        ),
    ] {
        list(&mut bob, SERVICE, id, Some(set))?;
        expect_error(
            &bob.receive()?,
            CLIENT,
            "iq",
            (id, SERVICE, BOB),
            ("bad-request", "modify"),
        )?;
    }
    let long = format!("<after>{}</after>", "z".repeat(1_024));
    list(&mut bob, SERVICE, "long-uid", Some(&long))?;
    expect_error(
        &bob.receive()?,
        CLIENT,
        "iq",
        ("long-uid", SERVICE, BOB),
        ("item-not-found", "cancel"),
    )?;
    bob.send(&format!(
        "<iq type='set' to='{SERVICE}' id='set-type'><query xmlns='{DISCO_ITEMS}'><set xmlns='{RSM}'><max>2</max></set></query></iq>"
    ))?;
    expect_error(
        &bob.receive()?,
        CLIENT,
        "iq",
        ("set-type", SERVICE, BOB),
        ("service-unavailable", "cancel"),
    )?;
    let room = format!("r1@{SERVICE}");
    bob.send(&format!(
        "<iq type='get' to='{room}' id='room-items'><query xmlns='{DISCO_ITEMS}'><set xmlns='{RSM}'><max>x</max></set></query></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='room-items' from='{room}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;

    depart(&mut alice, &occupant(SERVICE, "r1"), &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn service_and_rooms_advertise_result_set_management_and_host_does_not() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    service_info(&mut bob, "service-info", SERVICE, BOB)?;

    open_public(&mut alice, ALICE, SERVICE, "r1")?;
    let room = format!("r1@{SERVICE}");
    for (id, target, advertised) in [
        ("room-info", room.as_str(), true),
        ("host-info", "localhost", false),
    ] {
        bob.send(&format!(
            "<iq type='get' to='{target}' id='{id}'><query xmlns='{DISCO_INFO}'/></iq>"
        ))?;
        let reply = bob.receive()?;
        assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
        assert_eq!(reply.attribute("from"), Some(target), "{reply:?}");
        let features = features(&reply, DISCO_INFO)?;
        assert!(!features.is_empty(), "{reply:?}");
        assert_eq!(
            features.iter().any(|feature| feature == RSM),
            advertised,
            "{reply:?}"
        );
    }
    bob.send(&format!(
        "<iq type='get' to='{room}' id='room-items'><query xmlns='{DISCO_ITEMS}'><set xmlns='{RSM}'><max>1</max></set></query></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='room-items' from='{room}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;

    depart(&mut alice, &occupant(SERVICE, "r1"), &mut [])?;
    bob.close()?;
    alice.close()
}
