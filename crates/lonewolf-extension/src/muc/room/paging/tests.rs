// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::rsm::{Page, Reply};

use super::{PagePosition, PageRequest, PageSet, Selection, select};

const UNBOUNDED: usize = usize::MAX;

fn entries(uids: &[&str], len: usize) -> Vec<(String, usize)> {
    uids.iter().map(|uid| ((*uid).to_owned(), len)).collect()
}

fn five() -> Vec<(String, usize)> {
    entries(
        &["Guildenstern", "Hamlet", "Polo", "rosencrantz", "yorick"],
        10,
    )
}

fn paged(max: usize, position: PagePosition, budget: usize) -> PageRequest {
    PageRequest {
        paged: true,
        max,
        position,
        budget,
    }
}

fn unpaged(budget: usize) -> PageRequest {
    PageRequest {
        paged: false,
        max: 256,
        position: PagePosition::Start,
        budget,
    }
}

fn pick(list: &[(String, usize)], request: &PageRequest) -> Selection {
    select(list, |(uid, _)| uid, |(_, len)| *len, request)
}

fn page(range: std::ops::Range<usize>, count: usize) -> Selection {
    Selection {
        set: Some(PageSet {
            index: Some(range.start),
            count,
        }),
        range,
    }
}

fn count_only(at: usize, count: usize) -> Selection {
    Selection {
        range: at..at,
        set: Some(PageSet { index: None, count }),
    }
}

fn set_len(list: &[(String, usize)], start: usize, end: usize) -> usize {
    Reply {
        page: Some(Page {
            first: &list[start].0,
            index: Some(start),
            last: &list[end - 1].0,
        }),
        count: Some(list.len()),
    }
    .written_len()
}

fn after(uid: &str) -> PagePosition {
    PagePosition::After(uid.into())
}

fn before(uid: &str) -> PagePosition {
    PagePosition::Before(uid.into())
}

#[test]
fn empty_list_has_neither_items_nor_a_set_whatever_the_request() {
    for request in [
        unpaged(UNBOUNDED),
        paged(0, PagePosition::Start, UNBOUNDED),
        paged(2, after("Hamlet"), UNBOUNDED),
        paged(2, PagePosition::End, UNBOUNDED),
        paged(2, PagePosition::Index(0), 0),
    ] {
        assert_eq!(
            pick(&[], &request),
            Selection {
                range: 0..0,
                set: None
            },
            "{request:?}"
        );
    }
}

#[test]
fn pages_move_forward_backward_and_by_position() {
    let list = five();
    for (position, expected) in [
        (PagePosition::Start, page(0..2, 5)),
        (after("Guildenstern"), page(1..3, 5)),
        (after("Polo"), page(3..5, 5)),
        (after("rosencrantz"), page(4..5, 5)),
        (before("rosencrantz"), page(1..3, 5)),
        (before("Hamlet"), page(0..1, 5)),
        (PagePosition::End, page(3..5, 5)),
        (PagePosition::Index(3), page(3..5, 5)),
        (PagePosition::Index(4), page(4..5, 5)),
    ] {
        assert_eq!(
            pick(&list, &paged(2, position.clone(), UNBOUNDED)),
            expected,
            "{position:?}"
        );
    }
}

#[test]
fn a_page_without_items_carries_only_the_count() {
    let list = five();
    for (max, position, at) in [
        (0, PagePosition::Start, 0),
        (0, after("Hamlet"), 2),
        (2, after("yorick"), 5),
        (2, before("Guildenstern"), 0),
        (2, PagePosition::Index(5), 5),
        (2, PagePosition::Index(usize::MAX), 5),
    ] {
        assert_eq!(
            pick(&list, &paged(max, position.clone(), UNBOUNDED)),
            count_only(at, 5),
            "{max} {position:?}"
        );
    }
}

#[test]
fn uid_that_names_nobody_reads_from_its_position_in_byte_order() {
    let list = five();
    for (position, expected) in [
        (after("Ham"), page(1..3, 5)),
        (after("Hamlet2"), page(2..4, 5)),
        (after("hamlet"), page(3..5, 5)),
        (after(""), page(0..2, 5)),
        (before("Ham"), page(0..1, 5)),
        (before("Q"), page(1..3, 5)),
        (before("zz"), page(3..5, 5)),
    ] {
        assert_eq!(
            pick(&list, &paged(2, position.clone(), UNBOUNDED)),
            expected,
            "{position:?}"
        );
    }
}

#[test]
fn unpaged_request_gets_the_whole_list_without_a_set_or_the_first_page_with_one() {
    let list = five();
    assert_eq!(
        pick(&list, &unpaged(UNBOUNDED)),
        Selection {
            range: 0..5,
            set: None
        }
    );
    assert_eq!(
        pick(&list, &paged(256, PagePosition::Start, UNBOUNDED)),
        page(0..5, 5)
    );
    let many: Vec<(String, usize)> = (0..300).map(|uid| (format!("{uid:03}"), 1)).collect();
    assert_eq!(pick(&many, &unpaged(UNBOUNDED)), page(0..256, 300));
}

#[test]
fn whole_list_needs_no_room_for_a_set() {
    let whole = Selection {
        range: 0..5,
        set: None,
    };
    let list = five();
    assert_eq!(pick(&list, &unpaged(50)), whole);
    assert_eq!(pick(&list, &unpaged(49)), page(0..1, 5));

    let list: Vec<(String, usize)> = five()
        .into_iter()
        .zip([100, 100, 100, 100, 200])
        .map(|((uid, _), len)| (uid, len))
        .collect();
    let partial = 400 + set_len(&list, 0, 4);
    assert!(partial < 600, "{partial}");
    assert_eq!(pick(&list, &unpaged(600)), whole);
    assert_eq!(pick(&list, &unpaged(599)), page(0..4, 5));
    assert_eq!(pick(&list, &unpaged(partial)), page(0..4, 5));
    assert_eq!(pick(&list, &unpaged(partial - 1)), page(0..3, 5));
}

#[test]
fn page_ends_before_the_first_item_that_does_not_fit_and_the_next_page_starts_with_it() {
    let list: Vec<(String, usize)> = ["a", "b", "c", "d", "e", "f"]
        .iter()
        .zip([100, 100, 700, 100, 100, 100])
        .map(|(uid, len)| ((*uid).to_owned(), len))
        .collect();
    let budget = 200 + set_len(&list, 0, 2);
    let first = pick(&list, &paged(256, PagePosition::Start, budget));
    assert_eq!(first, page(0..2, 6));
    let next = pick(&list, &paged(256, after("b"), budget));
    assert_eq!(next, page(2..3, 6), "the large item starts its own page");
    let rest = pick(&list, &paged(256, after("c"), budget));
    assert_eq!(rest, page(3..5, 6));
    assert_eq!(
        pick(&list, &paged(256, before("d"), budget)),
        page(2..3, 6),
        "backward paging stops at the same item"
    );
    assert_eq!(
        pick(&list, &paged(256, PagePosition::End, budget)),
        page(4..6, 6)
    );
}

#[test]
fn item_larger_than_the_bound_is_a_page_of_one_and_paging_passes_it() {
    let list: Vec<(String, usize)> = ["a", "b", "c"]
        .iter()
        .zip([10, 20_000, 10])
        .map(|(uid, len)| ((*uid).to_owned(), len))
        .collect();
    let budget = 1_000;
    assert_eq!(
        pick(&list, &paged(256, PagePosition::Start, budget)),
        page(0..1, 3)
    );
    assert_eq!(pick(&list, &paged(256, after("a"), budget)), page(1..2, 3));
    assert_eq!(pick(&list, &paged(256, after("b"), budget)), page(2..3, 3));
    assert_eq!(pick(&list, &paged(256, before("c"), budget)), page(1..2, 3));
    assert_eq!(pick(&list, &unpaged(budget)), page(0..1, 3));
}

#[test]
fn no_budget_left_gives_pages_of_one_item() {
    let list = five();
    for (position, expected) in [
        (PagePosition::Start, page(0..1, 5)),
        (after("Hamlet"), page(2..3, 5)),
        (before("Hamlet"), page(0..1, 5)),
        (PagePosition::End, page(4..5, 5)),
        (PagePosition::Index(3), page(3..4, 5)),
    ] {
        assert_eq!(
            pick(&list, &paged(256, position.clone(), 0)),
            expected,
            "{position:?}"
        );
    }
    assert_eq!(pick(&list, &unpaged(0)), page(0..1, 5));
}

#[test]
fn index_of_a_last_page_is_the_count_minus_its_length() {
    let list = five();
    for (max, position) in [
        (2, PagePosition::End),
        (3, PagePosition::End),
        (3, after("Hamlet")),
        (256, before("zz")),
    ] {
        let Selection { range, set } = pick(&list, &paged(max, position.clone(), UNBOUNDED));
        assert_eq!(range.end, 5, "{max} {position:?}");
        assert_eq!(
            set,
            Some(PageSet {
                index: Some(5 - range.len()),
                count: 5
            }),
            "{max} {position:?}"
        );
    }
}
