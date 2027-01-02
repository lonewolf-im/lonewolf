// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;

use super::limits::{PAYLOAD_LIMIT, meta};
use super::{
    Allowed, Archive, EVERYTHING, JULIET, Page, START, TestResult, chat, field, filter, paging,
    texts,
};
use crate::archive::ArchiveId;
use crate::mam::query::{SCAN_ENTRIES, SCAN_LIMIT, ScanLimit};

fn examining(entries: usize) -> TestResult<Allowed> {
    Ok(Allowed {
        scan_limit: ScanLimit {
            entries: NonZeroUsize::new(entries).ok_or("zero")?,
            ..SCAN_LIMIT
        },
        ..EVERYTHING
    })
}

fn reading(bytes: usize) -> TestResult<Allowed> {
    Ok(Allowed {
        scan_limit: ScanLimit {
            bytes: NonZeroUsize::new(bytes).ok_or("zero")?,
            ..SCAN_LIMIT
        },
        ..EVERYTHING
    })
}

fn from(resource: &str) -> String {
    format!("romeo@montague.example/{resource}")
}

/// Stores one message from each resource of Romeo, with four different sizes.
fn store(archive: &Archive, resources: &[&str]) -> TestResult<Vec<String>> {
    let bodies = [1, 400, 30, 1_000].map(|bytes| "x".repeat(bytes));
    let messages =
        resources
            .iter()
            .zip(bodies.iter().cycle())
            .zip(0..)
            .map(|((resource, body), index)| {
                let message = chat(&from(resource), JULIET, body);
                ((START + index) * 1_000, message)
            });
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
fn a_page_ends_with_the_entry_that_reaches_the_bytes() -> TestResult {
    let archive = Archive::new()?;
    let (meta, payload) = (meta(&from("orchard")), [b'x'; 2_000]);
    let size = meta.len() + payload.len();
    let ids = archive.store_raw(vec![(meta, payload); 9])?;
    let with = field("with", &[&from("street")]);
    let form = filter(&with);
    let named = filter(&(with + &every(&ids)));
    for (bytes, examined) in [
        (1, 1),
        (size, 1),
        (size + 1, 2),
        (4 * size - 1, 4),
        (4 * size, 4),
        (8 * size, 8),
    ] {
        for (position, end) in [("", examined - 1), ("<before/>", ids.len() - examined)] {
            for query in [&form, &named] {
                let content = format!("{query}{}", paging(position));
                let page = read(&archive, reading(bytes)?, &content)?;
                assert_eq!(page.first.as_ref(), Some(&ids[end]), "{bytes} {position}");
                assert_eq!(page.last, page.first);
                assert!(!page.complete, "{bytes} {position}");
            }
        }
    }
    let page = read(&archive, reading(9 * size)?, &form)?;
    assert_eq!(page.first, None);
    assert!(page.complete);
    Ok(())
}

#[test]
fn one_read_takes_at_most_262144_bytes_of_content() -> TestResult {
    let archive = Archive::new()?;
    let (meta, payload) = (meta(&from(&"x".repeat(500))), [b'x'; PAYLOAD_LIMIT / 64]);
    let bytes = 2 * 64 * (meta.len() + payload.len());
    let ids = archive.store_raw(vec![(meta, payload); 160])?;
    let form = filter(&field("with", &[&from("street")]));
    let page = read(&archive, reading(bytes)?, &form)?;
    assert_eq!(page.last.as_ref(), Some(&ids[127]));
    Ok(())
}

#[test]
fn the_bytes_include_the_metadata() -> TestResult {
    let archive = Archive::new()?;
    let meta = meta(&from("orchard"));
    let bytes = SCAN_ENTRIES.get() * meta.len();
    let ids = archive.store_raw(vec![(meta, ""); 3 * SCAN_ENTRIES.get()])?;
    let form = filter(&field("with", &[&from("street")]));
    for (bytes, reads) in [(bytes, 1), (bytes + 1, 2)] {
        let page = read(&archive, reading(bytes)?, &form)?;
        let end = reads * SCAN_ENTRIES.get() - 1;
        assert_eq!(page.last.as_ref(), Some(&ids[end]), "{bytes}");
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
        let named = format!("{with}{}", every(&ids));
        for (allowed, max, fields, flip) in [
            (examining(1)?, 50, &with, ""),
            (examining(2)?, 1, &with, "<flip-page/>"),
            (examining(4)?, 50, &with, "<flip-page/>"),
            (examining(4)?, 2, &with, ""),
            (examining(5)?, 2, &named, ""),
            (examining(23)?, 50, &with, ""),
            (reading(1)?, 50, &with, ""),
            (reading(1)?, 50, &named, "<flip-page/>"),
            (reading(900)?, 50, &with, "<flip-page/>"),
            (reading(900)?, 50, &named, ""),
            (reading(2_000)?, 2, &with, ""),
            (reading(2_000)?, 2, &named, ""),
        ] {
            let query = format!("{}{flip}", filter(fields));
            for backward in [false, true] {
                let seen = walk(&archive, &ids, allowed, (&query, max), backward)?;
                let case = (resource, allowed.scan_limit, max, backward);
                assert_eq!(seen, expected, "{case:?}");
            }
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
