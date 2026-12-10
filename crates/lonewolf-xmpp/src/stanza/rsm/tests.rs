// SPDX-License-Identifier: Apache-2.0

use std::error::Error;
use std::num::NonZeroUsize;

use futures_executor::block_on;
use lonewolf_util::arena::{ArenaConfig, GlobalChunkAllocator};

use super::*;
use crate::parser::{ParserConfig, parse_element};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const QUERY_NAMESPACE: &str = "http://jabber.org/protocol/disco#items";
const PAGE: Page<'static> = Page {
    first: "dove",
    index: Some(3),
    last: "finch",
};

fn assert_parses(
    children: &str,
    expected: Result<Option<Request<'_>>, StanzaErrorCondition>,
) -> TestResult {
    let query = block_on(parse_element(
        format!("<query xmlns='{QUERY_NAMESPACE}'>{children}</query>").as_bytes(),
        ParserConfig::for_stanza_limit(NonZeroUsize::new(65_536).ok_or("zero limit")?),
        GlobalChunkAllocator,
    ))?;
    let parent = query.value().resolve(query.arena())?;
    assert_eq!(Request::parse(&parent), expected, "{children}");
    Ok(())
}

fn set(children: &str) -> String {
    format!("<set xmlns='{NAMESPACE}'>{children}</set>")
}

fn assert_pages(children: &str, max: Option<u32>, position: Position<'_>) -> TestResult {
    assert_parses(children, Ok(Some(Request { max, position })))
}

fn xml(element: Element, arena: &Arena) -> TestResult<String> {
    let mut output = String::new();
    element.resolve(arena)?.write_xml(&mut output)?;
    Ok(output)
}

fn written(reply: Reply<'_>) -> TestResult<String> {
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let set = reply.build_in(&mut arena)?;
    xml(set, &arena)
}

#[test]
fn parse_returns_none_without_a_paging_element() -> TestResult {
    for children in [
        "",
        "text",
        "<set xmlns='urn:example:other'><max>3</max></set>",
    ] {
        assert_parses(children, Ok(None))?;
    }
    Ok(())
}

#[test]
fn parse_reads_children_in_any_order() -> TestResult {
    for children in [
        "<after>x</after><max>3</max>",
        "<max>3</max><after>x</after>",
    ] {
        assert_pages(&set(children), Some(3), Position::After("x"))?;
    }
    Ok(())
}

#[test]
fn parse_reads_each_position() -> TestResult {
    for (children, position) in [
        ("", Position::Start),
        ("<after>coven</after>", Position::After("coven")),
        ("<after/>", Position::After("")),
        ("<before>coven</before>", Position::Before("coven")),
        ("<before/>", Position::End),
        ("<index>4</index>", Position::Index(4)),
        ("<index>0</index>", Position::Index(0)),
    ] {
        assert_pages(&set(children), None, position)?;
    }
    Ok(())
}

#[test]
fn parse_accepts_every_xs_int_form_of_max_and_index() -> TestResult {
    for (text, value) in [
        ("0", 0),
        ("007", 7),
        ("+5", 5),
        (" 5\n", 5),
        ("2147483647", MAX_INT),
    ] {
        assert_pages(
            &set(&format!("<max>{text}</max>")),
            Some(value),
            Position::Start,
        )?;
        assert_pages(
            &set(&format!("<index>{text}</index>")),
            None,
            Position::Index(value),
        )?;
    }
    Ok(())
}

#[test]
fn parse_refuses_malformed_paging_elements() -> TestResult {
    let long = "9".repeat(30);
    let mut malformed = Vec::new();
    for text in ["", "abc", "-1", "-0", "1.5", "2147483648", &long] {
        malformed.push(set(&format!("<max>{text}</max>")));
    }
    for text in ["", "abc", "-1", "-0", "2147483648"] {
        malformed.push(set(&format!("<index>{text}</index>")));
    }
    for children in [
        "<max><x/></max>",
        "<index><x/></index>",
        "<after><x/></after>",
        "<before><x/></before>",
        "<after>a</after><before>b</before>",
        "<index>1</index><after>x</after>",
        "<index>1</index><after/>",
        "<index>1</index><before>x</before>",
        "<index>1</index><before/>",
        "<index>4</index><max>x</max>",
    ] {
        malformed.push(set(children));
    }
    for name in ["max", "index", "after", "before", "first", "last", "count"] {
        malformed.push(set(&format!("<{name}>1</{name}><{name}>1</{name}>")));
    }
    malformed.push(set("").repeat(2));
    for children in &malformed {
        assert_parses(children, Err(StanzaErrorCondition::BadRequest))?;
    }
    Ok(())
}

#[test]
fn parse_ignores_unknown_and_reply_only_children() -> TestResult {
    for paging in [
        set("<first>a</first><last>b</last><count>x</count><foo/>"),
        set("<max xmlns='urn:example:other'>x</max>"),
        format!("<set xmlns='{NAMESPACE}' max='x'>text</set>"),
    ] {
        assert_parses(&paging, Ok(Some(Request::default())))?;
    }
    Ok(())
}

#[test]
fn parse_keeps_uid_text_verbatim() -> TestResult {
    assert_pages(
        &set("<after> Coven&amp;</after>"),
        None,
        Position::After(" Coven&"),
    )
}

#[test]
fn reply_writes_first_last_then_count() -> TestResult {
    for (page, count, expected) in [
        (
            PAGE,
            37,
            "<set xmlns=\"http://jabber.org/protocol/rsm\"><first index=\"3\">dove</first><last>finch</last><count>37</count></set>",
        ),
        (
            Page {
                index: None,
                ..PAGE
            },
            37,
            "<set xmlns=\"http://jabber.org/protocol/rsm\"><first>dove</first><last>finch</last><count>37</count></set>",
        ),
        (
            Page {
                first: "dove",
                index: Some(0),
                last: "dove",
            },
            1,
            "<set xmlns=\"http://jabber.org/protocol/rsm\"><first index=\"0\">dove</first><last>dove</last><count>1</count></set>",
        ),
    ] {
        let reply = Reply {
            page: Some(page),
            count: Some(count),
        };
        assert_eq!(written(reply)?, expected);
    }
    Ok(())
}

#[test]
fn reply_without_a_page_has_no_first_or_last() -> TestResult {
    let reply = Reply {
        page: None,
        count: Some(37),
    };
    assert_eq!(
        written(reply)?,
        "<set xmlns=\"http://jabber.org/protocol/rsm\"><count>37</count></set>"
    );
    Ok(())
}

#[test]
fn written_len_matches_the_serialized_set_inside_a_query() -> TestResult {
    let ten_digits = Page {
        index: Some(1_000_000_000),
        ..PAGE
    };
    let escaped = Page {
        first: "a&b<c>d\re",
        index: Some(0),
        last: "\"q\" 'a'\t\n",
    };
    let multibyte = Page {
        first: "café",
        index: Some(1),
        last: "☃🐺",
    };
    let empty = Page {
        first: "",
        index: Some(0),
        last: "",
    };
    for reply in [
        Reply {
            page: Some(PAGE),
            count: Some(37),
        },
        Reply {
            page: Some(Page {
                index: None,
                ..PAGE
            }),
            count: Some(37),
        },
        Reply {
            page: None,
            count: Some(37),
        },
        Reply {
            page: None,
            count: None,
        },
        Reply {
            page: Some(escaped),
            count: None,
        },
        Reply {
            page: Some(multibyte),
            count: Some(2),
        },
        Reply {
            page: Some(ten_digits),
            count: Some(4_000_000_000),
        },
        Reply {
            page: Some(empty),
            count: Some(0),
        },
    ] {
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let item = Element::builder_in("item", QUERY_NAMESPACE, &mut arena)?
            .attribute("jid", "", "conference.localhost")?
            .build()?;
        let set = reply.build_in(&mut arena)?;
        let bare = Element::builder_in("query", QUERY_NAMESPACE, &mut arena)?
            .child(item)?
            .build()?;
        let paged = Element::builder_in("query", QUERY_NAMESPACE, &mut arena)?
            .child(item)?
            .child(set)?
            .build()?;
        assert_eq!(
            xml(paged, &arena)?.len(),
            xml(bare, &arena)?.len() + reply.written_len(),
            "{reply:?}"
        );
    }
    Ok(())
}
