// SPDX-License-Identifier: Apache-2.0

use super::{Archive, TestResult, field, filter, paging};

#[test]
fn a_query_without_a_form_returns_the_first_fifty_entries() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(51)?;
    let page = archive.page("")?;
    assert_eq!(page.ids, ids[..50]);
    assert_eq!(page.first.as_ref(), Some(&ids[0]));
    assert_eq!(page.last.as_ref(), Some(&ids[49]));
    assert!(!page.complete);
    Ok(())
}

#[test]
fn a_page_that_ends_with_the_archive_is_complete() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(50)?;
    for content in ["".to_owned(), paging("<before/>")] {
        let page = archive.page(&content)?;
        assert_eq!(page.ids, ids, "{content}");
        assert!(page.complete, "{content}");
    }
    Ok(())
}

#[test]
fn paging_forward_returns_every_entry_once() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(7)?;
    let mut seen = Vec::new();
    let mut after = String::new();
    for (size, complete) in [(3, false), (3, false), (1, true)] {
        let page = archive.page(&paging(&format!("<max>3</max>{after}")))?;
        assert_eq!(page.ids.len(), size);
        assert_eq!(page.complete, complete);
        assert_eq!(page.first.as_ref(), page.ids.first());
        assert_eq!(page.last.as_ref(), page.ids.last());
        after = format!("<after>{}</after>", page.last.ok_or("no last entry")?);
        seen.extend(page.ids);
    }
    assert_eq!(seen, ids);
    let beyond = archive.page(&paging(&after))?;
    assert!(beyond.ids.is_empty() && beyond.complete);
    Ok(())
}

#[test]
fn paging_backward_returns_every_entry_once_and_each_page_in_order() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(7)?;
    let mut seen = Vec::new();
    let mut before = "<before/>".to_owned();
    for (size, complete) in [(3, false), (3, false), (1, true)] {
        let page = archive.page(&paging(&format!("<max>3</max>{before}")))?;
        assert_eq!(page.ids.len(), size);
        assert_eq!(page.complete, complete);
        assert_eq!(page.first.as_ref(), page.ids.first());
        assert_eq!(page.last.as_ref(), page.ids.last());
        before = format!("<before>{}</before>", page.first.ok_or("no first entry")?);
        seen.splice(..0, page.ids);
    }
    assert_eq!(seen, ids);
    let beyond = archive.page(&paging(&before))?;
    assert!(beyond.ids.is_empty() && beyond.complete);
    Ok(())
}

#[test]
fn max_sets_the_page_up_to_one_hundred_entries() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(101)?;
    for max in [100, 101, 2_147_483_647] {
        let page = archive.page(&paging(&format!("<max>{max}</max>")))?;
        assert_eq!(page.ids, ids[..100], "{max}");
        assert!(!page.complete, "{max}");
    }
    Ok(())
}

#[test]
fn max_zero_returns_no_result_and_tells_whether_an_entry_matches() -> TestResult {
    let archive = Archive::new()?;
    for (stored, complete) in [(0, true), (2, false)] {
        archive.fill(stored)?;
        for position in ["", "<before/>"] {
            let page = archive.page(&paging(&format!("<max>0</max>{position}")))?;
            assert!(page.ids.is_empty());
            assert_eq!(page.first, None);
            assert_eq!(page.complete, complete, "{stored} {position}");
        }
    }
    Ok(())
}

#[test]
fn a_flipped_page_returns_the_same_entries_newest_first() -> TestResult {
    let archive = Archive::new()?;
    archive.fill(7)?;
    for position in ["", "<before/>"] {
        let set = paging(&format!("<max>3</max>{position}"));
        let page = archive.page(&set)?;
        let mut flipped = archive.page(&format!("{set}<flip-page/>"))?;
        assert_eq!(flipped.first, page.first);
        assert_eq!(flipped.last, page.last);
        assert_eq!(flipped.complete, page.complete);
        flipped.ids.reverse();
        flipped.results.reverse();
        assert_eq!(flipped.ids, page.ids);
        assert_eq!(flipped.results, page.results);
    }
    Ok(())
}

#[test]
fn a_flip_page_element_of_another_namespace_changes_nothing() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(3)?;
    let page = archive.page("<flip-page xmlns='urn:example'/>")?;
    assert_eq!(page.ids, ids);
    Ok(())
}

#[test]
fn a_page_between_two_ids_has_no_entry_outside_them() -> TestResult {
    let archive = Archive::new()?;
    let ids = archive.fill(7)?;
    let form = filter(&format!(
        "{}{}",
        field("after-id", &[&ids[0]]),
        field("before-id", &[&ids[6]])
    ));
    let forward = archive.page(&format!("{form}{}", paging("<max>3</max>")))?;
    assert_eq!(forward.ids, ids[1..4]);
    assert!(!forward.complete);
    let rest = paging(&format!("<max>2</max><after>{}</after>", ids[3]));
    let rest = archive.page(&format!("{form}{rest}"))?;
    assert_eq!(rest.ids, ids[4..6]);
    assert!(rest.complete);
    let backward = archive.page(&format!("{form}{}", paging("<max>3</max><before/>")))?;
    assert_eq!(backward.ids, ids[3..6]);
    assert!(!backward.complete);
    Ok(())
}
