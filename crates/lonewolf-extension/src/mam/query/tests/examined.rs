// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::time::Duration;

use super::limits::{PAYLOAD_LIMIT, meta};
use super::{
    Allowed, Archive, EVERYTHING, JULIET, ORCHARD, Page, START, TestResult, chat, field, filter,
    paging, texts,
};
use crate::archive::ArchiveId;
use crate::mam::query::SCAN_ENTRIES;

fn examining(entries: usize) -> TestResult<Allowed> {
    Ok(Allowed {
        examined: NonZeroUsize::new(entries).ok_or("zero")?,
        ..EVERYTHING
    })
}

/// Ends each page after one read.
const NO_TIME: Allowed = Allowed {
    time: Duration::ZERO,
    ..EVERYTHING
};

fn from(resource: &str) -> String {
    format!("romeo@montague.example/{resource}")
}

/// Stores one message from each resource of Romeo.
fn store(archive: &Archive, resources: &[&str]) -> TestResult<Vec<String>> {
    let messages = resources
        .iter()
        .zip(0..)
        .map(|(resource, index)| ((START + index) * 1_000, chat(&from(resource), JULIET, "Hi")));
    Ok(texts(&archive.store(messages)?))
}

fn every(ids: &[String]) -> String {
    field("ids", &ids.iter().map(|id| &**id).collect::<Vec<_>>())
}

fn read(archive: &Archive, allowed: Allowed, content: &str) -> TestResult<Page> {
    archive
        .answer(allowed, "", content)?
        .map_err(|error| format!("{error:?}").into())
}

fn next(page: &Page, backward: bool) -> TestResult<String> {
    Ok(if backward {
        format!(
            "<before>{}</before>",
            page.first.as_ref().ok_or("no first")?
        )
    } else {
        format!("<after>{}</after>", page.last.as_ref().ok_or("no last")?)
    })
}

#[test]
fn a_page_without_a_match_ends_at_the_last_examined_entry() -> TestResult {
    let archive = Archive::new()?;
    let mut resources = ["orchard"; 12];
    resources[3] = "street";
    let ids = store(&archive, &resources)?;
    let with = field("with", &[&from("street")]);
    let form = filter(&with);
    let named = filter(&(with + &every(&ids)));
    let allowed = examining(4)?;
    for (position, sent, end, complete) in [
        (String::new(), &ids[3..4], Some(&ids[3]), false),
        (
            format!("<after>{}</after>", ids[3]),
            &[],
            Some(&ids[7]),
            false,
        ),
        (format!("<after>{}</after>", ids[7]), &[], None, true),
        ("<before/>".to_owned(), &[], Some(&ids[8]), false),
        (
            format!("<before>{}</before>", ids[8]),
            &[],
            Some(&ids[4]),
            false,
        ),
        (
            format!("<before>{}</before>", ids[4]),
            &ids[3..4],
            Some(&ids[3]),
            true,
        ),
    ] {
        for query in [&form, &named, &format!("{form}<flip-page/>")] {
            let page = read(&archive, allowed, &format!("{query}{}", paging(&position)))?;
            assert_eq!(page.ids, sent, "{position}");
            assert_eq!(page.first.as_ref(), end, "{position}");
            assert_eq!(page.last.as_ref(), end, "{position}");
            assert_eq!(page.complete, complete, "{position}");
        }
    }
    let empty = read(
        &archive,
        allowed,
        &format!("{form}{}", paging("<max>0</max><before/>")),
    )?;
    assert_eq!(
        empty.fin,
        format!(
            "<fin xmlns=\"urn:xmpp:mam:2\"><set xmlns=\"http://jabber.org/protocol/rsm\"><first>{0}</first><last>{0}</last></set></fin>",
            ids[8]
        )
    );
    Ok(())
}

#[test]
fn the_limit_counts_over_several_reads() -> TestResult {
    let archive = Archive::new()?;
    let ids = store(&archive, &["orchard"; 2 * SCAN_ENTRIES.get()])?;
    let examined = SCAN_ENTRIES.get() + 44;
    let form = filter(&field("with", &[&from("street")]));
    for (position, end) in [("", examined - 1), ("<before/>", ids.len() - examined)] {
        let content = format!("{form}{}", paging(position));
        let page = read(&archive, examining(examined)?, &content)?;
        assert_eq!(page.first.as_ref(), Some(&ids[end]), "{position}");
        assert!(!page.complete, "{position}");
    }
    Ok(())
}

#[test]
fn a_page_out_of_time_ends_after_one_read() -> TestResult {
    let archive = Archive::new()?;
    let ids = store(&archive, &["orchard"; 2 * SCAN_ENTRIES.get()])?;
    let form = filter(&field("with", &[&from("street")]));
    for (order, end) in [
        ("", SCAN_ENTRIES.get() - 1),
        ("<before/>", SCAN_ENTRIES.get()),
    ] {
        let page = read(&archive, NO_TIME, &format!("{form}{}", paging(order)))?;
        assert_eq!(page.first.as_ref(), Some(&ids[end]), "{order}");
        assert_eq!(page.last, page.first);
        assert!(!page.complete, "{order}");
        let rest = paging(&next(&page, !order.is_empty())?);
        let page = read(&archive, NO_TIME, &format!("{form}{rest}"))?;
        assert_eq!(page.first, None, "{order}");
        assert!(page.complete, "{order}");
    }
    Ok(())
}

/// Stores one long entry from each resource of Romeo. One read takes three of them.
fn store_long(archive: &Archive, resources: &[&str]) -> TestResult<Vec<String>> {
    let payload = [b'x'; PAYLOAD_LIMIT / 3];
    let entries = resources.iter().map(|name| (meta(&from(name)), payload));
    archive.store_raw(entries)
}

#[test]
fn a_page_with_results_can_end_for_time() -> TestResult {
    let archive = Archive::new()?;
    let ids = store_long(&archive, &["a", "b", "a", "a", "b", "b", "a", "b"])?;
    let form = filter(&field("with", &[&from("b")]));
    for (order, first, last) in [("", 1, 1), ("<before/>", 5, 7)] {
        let page = read(&archive, NO_TIME, &format!("{form}{}", paging(order)))?;
        assert_eq!(page.ids.first(), Some(&ids[first]), "{order}");
        assert_eq!(page.ids.last(), Some(&ids[last]), "{order}");
        assert_eq!(page.first.as_ref(), Some(&ids[first]), "{order}");
        assert_eq!(page.last.as_ref(), Some(&ids[last]), "{order}");
        assert!(!page.complete, "{order}");
    }
    Ok(())
}

/// Pages from one end of the archive to the other, and returns the results in archive order.
fn walk(
    archive: &Archive,
    stored: &[String],
    allowed: Allowed,
    (query, max): (&str, usize),
    backward: bool,
) -> TestResult<Vec<String>> {
    let mut position = if backward { "<before/>" } else { "" }.to_owned();
    let mut seen = Vec::new();
    let mut left = 0..stored.len();
    loop {
        let set = paging(&format!("<max>{max}</max>{position}"));
        let mut page = read(archive, allowed, &format!("{query}{set}"))?;
        page.ids.sort();
        if page.ids.is_empty() {
            assert_eq!(page.first, page.last);
        } else {
            assert_eq!(page.first.as_ref(), page.ids.first());
            assert_eq!(page.last.as_ref(), page.ids.last());
        }
        let at = if backward { 0 } else { seen.len() };
        seen.splice(at..at, page.ids.iter().cloned());
        if page.complete {
            return Ok(seen);
        }
        position = next(&page, backward)?;
        let end = if backward { page.first } else { page.last };
        let end = stored.iter().position(|id| Some(id) == end.as_ref());
        let end = end.ok_or("not an entry")?;
        assert!(left.contains(&end), "no progress: {end} of {left:?}");
        left = if backward {
            left.start..end
        } else {
            end + 1..left.end
        };
    }
}

#[test]
fn paging_past_the_limit_returns_every_match_once() -> TestResult {
    let archive = Archive::new()?;
    let resources = "abbcabbbbbbbbbbabcbbbba"
        .split("")
        .filter(|resource| !resource.is_empty())
        .collect::<Vec<_>>();
    let ids = store(&archive, &resources)?;
    for resource in ["a", "b", "c", "none"] {
        let expected = ids
            .iter()
            .zip(&resources)
            .filter(|(_, sender)| **sender == resource)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let with = field("with", &[&from(resource)]);
        for (examined, max, fields, flip) in [
            (1, 50, with.clone(), ""),
            (2, 1, with.clone(), "<flip-page/>"),
            (4, 50, with.clone(), "<flip-page/>"),
            (4, 2, with.clone(), ""),
            (5, 2, format!("{with}{}", every(&ids)), ""),
            (23, 50, with, ""),
        ] {
            let query = format!("{}{flip}", filter(&fields));
            for backward in [false, true] {
                let seen = walk(
                    &archive,
                    &ids,
                    examining(examined)?,
                    (&query, max),
                    backward,
                )?;
                assert_eq!(seen, expected, "{resource} {examined} {max} {backward}");
            }
        }
    }
    Ok(())
}

#[test]
fn paging_out_of_time_returns_every_match_once() -> TestResult {
    let archive = Archive::new()?;
    let resources = ["a", "b", "b", "b", "b", "b", "b", "b", "a", "a", "b"];
    let ids = store_long(&archive, &resources)?;
    for resource in ["a", "b", "none"] {
        let expected = ids
            .iter()
            .zip(&resources)
            .filter(|(_, sender)| **sender == resource)
            .map(|(id, _)| id.clone())
            .collect::<Vec<_>>();
        let with = field("with", &[&from(resource)]);
        for (fields, max, flip) in [
            (with.clone(), 50, ""),
            (with.clone(), 1, "<flip-page/>"),
            (with + &every(&ids), 50, ""),
        ] {
            let query = format!("{}{flip}", filter(&fields));
            for backward in [false, true] {
                let seen = walk(&archive, &ids, NO_TIME, (&query, max), backward)?;
                assert_eq!(seen, expected, "{resource} {max} {backward}");
            }
        }
    }
    Ok(())
}

#[test]
fn ids_of_another_contact_do_not_stop_a_client_out_of_time() -> TestResult {
    let archive = Archive::new()?;
    let nurse = "nurse@capulet.example/hall";
    let senders = [nurse, nurse, ORCHARD, nurse, ORCHARD, nurse, nurse];
    let messages = senders.iter().zip(START..);
    let ids = archive.store(messages.map(|(from, at)| (at * 1_000, chat(from, JULIET, "Hi"))))?;
    let ids = texts(&ids);
    let expected = [ids[2].clone(), ids[4].clone()];
    for with in ["romeo@montague.example", ORCHARD] {
        let query = filter(&(field("with", &[with]) + &every(&ids)));
        let page = read(&archive, NO_TIME, &query)?;
        assert_eq!(page.first.as_ref(), Some(&ids[0]), "{with}");
        assert!(!page.complete, "{with}");
        for backward in [false, true] {
            let seen = walk(&archive, &ids, NO_TIME, (&query, 50), backward)?;
            assert_eq!(seen, expected, "{with} {backward}");
        }
    }
    Ok(())
}

#[test]
fn a_page_without_a_match_names_no_entry_below_the_oldest_position() -> TestResult {
    let archive = Archive::new()?;
    let ids = store(&archive, &["orchard"; 12])?;
    let allowed = Allowed {
        oldest: ids[5].parse::<ArchiveId>()?.position(),
        ..examining(3)?
    };
    let form = filter(&field("with", &[&from("street")]));
    for (backward, ends) in [(false, [7, 10]), (true, [9, 6])] {
        let mut position = if backward { "<before/>" } else { "" }.to_owned();
        for end in ends {
            let page = read(&archive, allowed, &format!("{form}{}", paging(&position)))?;
            assert_eq!(page.first.as_ref(), Some(&ids[end]));
            assert!(!page.complete);
            position = next(&page, backward)?;
        }
        let page = read(&archive, allowed, &format!("{form}{}", paging(&position)))?;
        assert_eq!(page.first, None);
        assert!(page.complete);
    }
    Ok(())
}
