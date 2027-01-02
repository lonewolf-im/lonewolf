// SPDX-License-Identifier: Apache-2.0

use super::{
    Archive, BALCONY, EVERYTHING, ORCHARD, ROMEO, START, TestResult, chat, field, filter, paging,
    texts,
};
use crate::mam::query::SCAN_ENTRIES;
use crate::mam::tests::{JULIET, NURSE};

#[test]
fn start_and_end_include_an_entry_at_exactly_that_time() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(5)?;
    for (fields, expected) in [
        (field("start", &["2010-07-10T23:08:27Z"]), 2..5),
        (field("end", &["2010-07-10T23:08:27Z"]), 0..3),
        (
            field("start", &["2010-07-10T23:08:26Z"]) + &field("end", &["2010-07-10T23:08:28Z"]),
            1..4,
        ),
        (
            field("start", &["2010-07-10T23:08:27Z"]) + &field("end", &["2010-07-10T23:08:27Z"]),
            2..3,
        ),
        (
            field("start", &["2010-07-10T23:08:28Z"]) + &field("end", &["2010-07-10T23:08:26Z"]),
            0..0,
        ),
    ] {
        let page = archive.page(&filter(&fields))?;
        assert_eq!(page.ids, ids[expected], "{fields}");
        assert!(page.complete);
    }
    Ok(())
}

#[test]
fn a_time_compares_with_the_milliseconds_of_an_entry() -> TestResult {
    let archive = Archive::new()?;
    let at = (START + 250) * 1_000;
    let messages = [at - 1, at, at + 999, at + 1_000];
    let messages = messages.map(|at| (at, chat(ORCHARD, JULIET, "Hi")));
    let ids = texts(&archive.store(messages)?);
    for (var, time, expected) in [
        ("start", "2010-07-10T23:08:25.250Z", 1..4),
        ("start", "2010-07-10T23:08:25.25Z", 1..4),
        ("start", "2010-07-11T01:08:25.250+02:00", 1..4),
        ("start", "2010-07-10T23:08:25.2490001Z", 1..4),
        ("start", "2010-07-10T23:08:25.2500001Z", 3..4),
        ("start", "1969-12-31T23:59:59Z", 0..4),
        ("end", "2010-07-10T23:08:25.250Z", 0..3),
        ("end", "2010-07-10T17:38:25.250-05:30", 0..3),
        ("end", "2010-07-10T23:08:25.2509999Z", 0..3),
        ("end", "2010-07-10T23:08:25.2499999Z", 0..1),
        ("end", "1969-12-31T23:59:59.999Z", 0..0),
        ("end", "9999-12-31T23:59:59Z", 0..4),
    ] {
        let page = archive.page(&filter(&field(var, &[time])))?;
        assert_eq!(page.ids, ids[expected], "{var} {time}");
    }
    Ok(())
}

/// The messages with one contact, with a contact whose address starts with the first one's, and to oneself.
fn conversations(archive: &Archive) -> TestResult<Vec<String>> {
    let messages = [
        chat(ORCHARD, JULIET, "From one resource"),
        chat(BALCONY, "romeo@montague.example/street", "To another"),
        chat(BALCONY, ROMEO, "To every resource"),
        chat("romeo@montague.example.org/orchard", JULIET, "Longer"),
        chat("aromeo@montague.example/orchard", JULIET, "Prefixed"),
        chat(BALCONY, JULIET, "To myself"),
        chat(BALCONY, "juliet@capulet.example/chamber", "To my resource"),
        chat("nurse@capulet.example/hall", JULIET, "From the nurse"),
        chat("montague.example", JULIET, "From the server"),
    ];
    let messages = messages.into_iter().zip(0..);
    let messages = messages.map(|(message, index)| ((START + index) * 1_000, message));
    Ok(texts(&archive.store(messages)?))
}

#[test]
fn with_selects_the_messages_of_one_address() -> TestResult {
    let archive = Archive::new()?;
    let ids = conversations(&archive)?;
    let empty: &[usize] = &[];
    for (with, expected) in [
        (ROMEO, &[0, 1, 2][..]),
        ("ROMEO@Montague.Example", &[0, 1, 2]),
        (ORCHARD, &[0]),
        ("romeo@montague.example/street", &[1]),
        ("Romeo@montague.example/street", &[1]),
        ("romeo@montague.example/Street", empty),
        ("romeo@montague.example/balcony", empty),
        (JULIET, &[5, 6]),
        ("juliet@capulet.example/chamber", &[6]),
        (BALCONY, &[5, 6]),
        (NURSE, &[7]),
        ("montague.example", &[8]),
        ("tybalt@capulet.example", empty),
    ] {
        let expected: Vec<&String> = expected.iter().map(|index| &ids[*index]).collect();
        for position in ["", "<before/>"] {
            let form = filter(&field("with", &[with]));
            let page = archive.page(&format!("{form}{}", paging(position)))?;
            assert_eq!(page.ids.iter().collect::<Vec<_>>(), expected, "{with}");
            assert!(page.complete, "{with}");
        }
    }
    Ok(())
}

#[test]
fn with_a_resource_pages_past_the_entries_of_other_resources() -> TestResult {
    let archive = Archive::new()?;
    let street = "romeo@montague.example/street";
    // More entries than one read takes lie between two that match.
    let messages = (0..600).map(|index| {
        let from = if index % 299 == 0 { street } else { ORCHARD };
        ((START + index) * 1_000, chat(from, JULIET, "Hi"))
    });
    let ids = texts(&archive.store(messages)?);
    let expected = [&ids[0], &ids[299], &ids[598]];
    let form = filter(&field("with", &[street]));
    let all = archive.page(&form)?;
    assert_eq!(all.ids.iter().collect::<Vec<_>>(), expected);
    assert!(all.complete);
    for (set, start, complete) in [
        ("<max>2</max>".to_owned(), 0, false),
        ("<max>2</max><before/>".to_owned(), 1, false),
        (format!("<max>2</max><after>{}</after>", ids[1]), 1, true),
        (
            format!("<max>2</max><before>{}</before>", ids[598]),
            0,
            true,
        ),
    ] {
        let page = archive.page(&format!("{form}{}", paging(&set)))?;
        let expected = &expected[start..start + 2];
        assert_eq!(page.ids.iter().collect::<Vec<_>>(), expected, "{set}");
        assert_eq!(page.complete, complete, "{set}");
    }
    Ok(())
}

#[test]
fn with_a_resource_returns_the_last_entry_of_a_read_once() -> TestResult {
    let archive = Archive::new()?;
    let street = "romeo@montague.example/street";
    let count = 2 * SCAN_ENTRIES.get() as u64;
    let messages = (0..count).map(|index| {
        let is_last = (index + 1) % (count / 2) == 0;
        let is_first = index % (count / 2) == 0;
        let from = if is_last || is_first { street } else { ORCHARD };
        ((START + index) * 1_000, chat(from, JULIET, "Hi"))
    });
    let ids = texts(&archive.store(messages)?);
    let half = ids.len() / 2;
    let expected = [&*ids[0], &*ids[half - 1], &*ids[half], &*ids[2 * half - 1]];
    let form = filter(&field("with", &[street]));
    for position in ["", "<before/>"] {
        let page = archive.page(&format!("{form}{}", paging(position)))?;
        assert_eq!(page.ids, expected, "{position}");
        assert!(page.complete, "{position}");
    }
    Ok(())
}

#[test]
fn with_combines_with_times_and_ids() -> TestResult {
    let archive = Archive::new()?;
    let ids = conversations(&archive)?;
    let with = field("with", &[ROMEO]);
    for (fields, expected) in [
        (field("start", &["2010-07-10T23:08:25.001Z"]), &[1, 2][..]),
        (field("end", &["2010-07-10T23:08:25.001Z"]), &[0, 1]),
        (field("after-id", &[&ids[1]]), &[2]),
        (field("before-id", &[&ids[3]]), &[0, 1, 2]),
        (field("ids", &[&ids[7], &ids[2], &ids[0]]), &[0, 2]),
    ] {
        let page = archive.page(&filter(&format!("{with}{fields}")))?;
        let expected: Vec<&String> = expected.iter().map(|index| &ids[*index]).collect();
        assert_eq!(page.ids.iter().collect::<Vec<_>>(), expected, "{fields}");
        assert!(page.complete, "{fields}");
    }
    Ok(())
}

#[test]
fn before_id_and_after_id_leave_out_their_entries_and_set_no_direction() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(6)?;
    let before = filter(&field("before-id", &[&ids[4]]));
    for (content, expected, complete) in [
        (before.clone(), 0..4, true),
        (format!("{before}{}", paging("<max>2</max>")), 0..2, false),
        (
            format!("{before}{}", paging("<max>2</max><before/>")),
            2..4,
            false,
        ),
        (filter(&field("after-id", &[&ids[1]])), 2..6, true),
        (filter(&field("before-id", &[&ids[0]])), 0..0, true),
        (filter(&field("after-id", &[&ids[5]])), 0..0, true),
    ] {
        let page = archive.page(&content)?;
        assert_eq!(page.ids, ids[expected], "{content}");
        assert_eq!(page.complete, complete, "{content}");
    }
    Ok(())
}

#[test]
fn ids_returns_the_named_entries_in_archive_order() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(6)?;
    let named = field("ids", &[&ids[4], &ids[1], &ids[3], &ids[1]]);
    let start = field("start", &["2010-07-10T23:08:28Z"]);
    let end = field("end", &["2010-07-10T23:08:28Z"]);
    for (content, expected, complete) in [
        (filter(&named), &[1, 3, 4][..], true),
        (filter(&format!("{named}{start}")), &[3, 4], true),
        (filter(&format!("{named}{end}")), &[1, 3], true),
        (filter(&named) + &paging("<max>2</max>"), &[1, 3][..], false),
        (
            filter(&named) + &paging("<max>2</max><before/>"),
            &[3, 4],
            false,
        ),
        (
            filter(&named) + &paging(&format!("<after>{}</after>", ids[1])),
            &[3, 4],
            true,
        ),
        (filter(&named) + "<flip-page/>", &[4, 3, 1], true),
        (filter(&named) + &paging("<max>0</max>"), &[], false),
    ] {
        let page = archive.page(&content)?;
        let expected: Vec<&String> = expected.iter().map(|index| &ids[*index]).collect();
        assert_eq!(page.ids.iter().collect::<Vec<_>>(), expected, "{content}");
        assert_eq!(page.complete, complete, "{content}");
    }
    Ok(())
}

#[test]
fn one_hundred_ids_are_allowed() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(100)?;
    let values: Vec<&str> = ids.iter().map(String::as_str).collect();
    let content = filter(&field("ids", &values)) + &paging("<max>100</max>");
    let page = archive.page(&content)?;
    assert_eq!(page.ids, ids);
    assert!(page.complete);
    Ok(())
}

#[test]
fn include_groupchat_changes_nothing() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(2)?;
    for value in ["true", "false", "1", "0"] {
        let page = archive.page(&filter(&field("include-groupchat", &[value])))?;
        assert_eq!(page.ids, ids, "{value}");
    }
    Ok(())
}

#[test]
fn entries_below_the_oldest_position_do_not_exist() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(4)?;
    let mut allowed = EVERYTHING;
    allowed.oldest = ids[2].parse::<crate::archive::ArchiveId>()?.position();
    let early = filter(&field("start", &["2010-07-10T00:00:00Z"]));
    for content in ["", &early, &paging("<before/>")] {
        let page = archive.answer(allowed, "", content)?;
        let page = page.map_err(|error| format!("{error:?}"))?;
        assert_eq!(page.ids, ids[2..], "{content}");
        assert!(page.complete, "{content}");
    }
    Ok(())
}
