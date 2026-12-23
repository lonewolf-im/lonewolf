// SPDX-License-Identifier: Apache-2.0

use crate::support::TestResult;

use super::fixtures::{
    NOT_FOUND, TUNE, expect_items, expect_owner_refusal, expect_refusal, paged, publish,
    publish_options, publish_with, retract, retrieve, suite, user,
};

#[test]
fn named_items_empty_nodes_and_missing_nodes_are_told_apart() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let three = publish_options(&[("pubsub#max_items", "3")]);
    for id in ["a", "b", "c"] {
        publish_with(&mut alice, "tune", id, TUNE, &three)?;
    }
    let named = retrieve(
        &mut alice,
        "<items node='tune'><item id='c'/><item id='missing'/><item id='a'/></items>",
    )?;
    assert_eq!((named.ids(), &named.set), (vec!["a", "c"], &None));

    publish(&mut alice, "empty", "a", TUNE)?;
    retract(&mut alice, "empty", "a")?;
    expect_items(&mut alice, "empty", "")?;
    expect_refusal(&mut alice, "get", "<items node='missing'/>", NOT_FOUND)?;
    alice.close()
}

#[test]
fn a_full_reply_is_followed_backwards_without_gap_or_repeat() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let unlimited = publish_options(&[("pubsub#max_items", "max")]);
    for id in ["a", "b", "c", "d", "e"] {
        let payload = format!("<blob xmlns='urn:test:blob'>{}</blob>", id.repeat(50_000));
        publish_with(&mut alice, "blobs", id, &payload, &unlimited)?;
    }
    let items = "<items node='blobs'/>";
    let mut page = retrieve(&mut alice, items)?;
    let mut pages = Vec::new();
    loop {
        for item in &page.items.children {
            let id = item.attribute("id").ok_or("missing id")?;
            assert_eq!(item.children[0].text, id.repeat(50_000));
        }
        pages.push(page.ids().join(""));
        let (first, count) = page.set.as_ref().ok_or("missing paging element")?;
        assert_eq!(count, "5");
        if page.ids().first() == Some(&"a") {
            break;
        }
        page = retrieve(&mut alice, &paged(items, None, Some(first)))?;
    }
    assert_eq!(pages, ["de", "bc", "a"]);

    let page = retrieve(&mut alice, &paged(items, Some(1), None))?;
    assert_eq!(page.ids(), ["e"]);
    let (first, _) = page.set.as_ref().ok_or("missing paging element")?;
    let page = retrieve(&mut alice, &paged(items, Some(1), Some(first)))?;
    assert_eq!(page.ids(), ["d"]);
    alice.close()
}

#[test]
fn unsupported_actions_name_the_missing_feature() -> TestResult {
    let suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    for (kind, actions, feature) in [
        ("get", "<subscriptions/>", "retrieve-subscriptions"),
        ("get", "<affiliations/>", "retrieve-affiliations"),
        (
            "get",
            "<options node='tune' jid='alice@localhost'/>",
            "subscription-options",
        ),
        ("get", "<default node='tune'/>", "retrieve-default-sub"),
        (
            "set",
            "<subscribe node='tune' jid='alice@localhost'/>",
            "subscribe",
        ),
        (
            "set",
            "<unsubscribe node='tune' jid='alice@localhost'/>",
            "subscribe",
        ),
    ] {
        let unsupported = format!("unsupported feature='{feature}'");
        expect_refusal(
            &mut alice,
            kind,
            actions,
            ("cancel", "feature-not-implemented", Some(&unsupported)),
        )?;
    }
    for (kind, actions, feature) in [
        (
            "get",
            "<subscriptions node='tune'/>",
            "manage-subscriptions",
        ),
        (
            "set",
            "<subscriptions node='tune'><subscription jid='bob@localhost' subscription='none'/></subscriptions>",
            "manage-subscriptions",
        ),
        ("get", "<affiliations node='tune'/>", "modify-affiliations"),
        (
            "set",
            "<affiliations node='tune'><affiliation jid='bob@localhost' affiliation='owner'/></affiliations>",
            "modify-affiliations",
        ),
    ] {
        let unsupported = format!("unsupported feature='{feature}'");
        expect_owner_refusal(
            &mut alice,
            kind,
            actions,
            ("cancel", "feature-not-implemented", Some(&unsupported)),
        )?;
    }
    for actions in ["", "<items node='a'/><items node='b'/>", "<unknown/>"] {
        expect_refusal(&mut alice, "get", actions, ("modify", "bad-request", None))?;
    }
    alice.close()
}
