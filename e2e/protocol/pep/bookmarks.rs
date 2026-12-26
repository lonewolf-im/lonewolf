// SPDX-License-Identifier: Apache-2.0

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    PUBSUB, Refusal, TUNE, ask_at, assert_published, assert_refused, check_notification, close,
    configuration, creation, expect_items, expect_news, expect_owner_refusal, expect_refusal,
    expect_settings, item, item_with, publish, publish_options, publishing,
    receive_reply_and_message, request, retraction, stored, user, want,
};

const NODE: &str = "urn:xmpp:bookmarks:1";
const PLAY: &str = "theplay@conference.shakespeare.lit";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const PHONE: &str = "alice@localhost/phone";
const TABLET: &str = "alice@localhost/tablet";
const BOB: &str = "bob@localhost/desk";

fn bookmark(name: &str) -> String {
    format!(
        "<conference xmlns='{NODE}' name='{name}' autojoin='true'><nick>JC</nick><extensions><state xmlns='urn:test:state' minimized='true'/></extensions></conference>"
    )
}

/// The longest address that a room can have.
fn longest_room() -> String {
    let domain = vec!["d".repeat(63); 16].join(".");
    format!("{}@{domain}", "r".repeat(1_023))
}

/// Expects the reply to a request of the desk and the notification of both devices.
fn expect_change(desk: &mut Client, phone: &mut Client, content: &str) -> TestResult<Element> {
    let (reply, message) = receive_reply_and_message(desk)?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    check_notification(&message, [ALICE, DESK, DESK], content)?;
    expect_news(phone, [ALICE, PHONE, DESK], content)?;
    Ok(reply)
}

#[test]
fn bookmarks_follow_every_device_of_the_account_and_stay_hidden_from_a_contact() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut desk = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut desk, "alice", &mut bob, "bob")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut desk, DESK, &[NODE], &[])?;
    want(&mut phone, PHONE, &[NODE], &[])?;
    want(&mut bob, BOB, &[NODE, "end"], &[])?;

    let options = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#max_items", "max"),
        ("pubsub#send_last_published_item", "never"),
        ("pubsub#access_model", "whitelist"),
    ]);
    let long = longest_room();
    let play = bookmark("The Play&apos;s the Thing");
    let orchard = bookmark("The Orchard");
    let renamed = bookmark("The Play");
    let kept = |room: &str, payload: &str| format!("<item id='{room}'>{}</item>", stored(payload));
    for (room, payload, all) in [
        (PLAY, &play, kept(PLAY, &play)),
        (&long, &orchard, kept(PLAY, &play) + &kept(&long, &orchard)),
        (
            PLAY,
            &renamed,
            kept(&long, &orchard) + &kept(PLAY, &renamed),
        ),
    ] {
        let actions = format!("{}{options}", publishing(NODE, room, payload));
        desk.send(&request("set", None, &actions))?;
        let reply = expect_change(&mut desk, &mut phone, &item_with(NODE, room, payload))?;
        assert_published(&reply, NODE, room)?;
        expect_items(&mut phone, NODE, &all)?;
    }
    expect_settings(
        &mut desk,
        NODE,
        &[
            ("pubsub#persist_items", &["1"]),
            ("pubsub#max_items", &["max"]),
            ("pubsub#send_last_published_item", &["never"]),
            ("pubsub#access_model", &["whitelist"]),
        ],
    )?;

    let retract = format!("<retract node='{NODE}' notify='true'><item id='{long}'/></retract>");
    desk.send(&request("set", None, &retract))?;
    let reply = expect_change(&mut desk, &mut phone, &retraction(NODE, &long))?;
    assert!(reply.children.is_empty(), "{reply:?}");

    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    want(&mut tablet, TABLET, &[NODE], &[])?;
    expect_items(&mut tablet, NODE, &kept(PLAY, &renamed))?;

    let all = format!("<items node='{NODE}'/>");
    assert_refused(
        &ask_at(&mut bob, Some(ALICE), PUBSUB, "get", &all)?,
        ("cancel", "not-allowed", Some("closed-node")),
    )?;
    // Notifications leave the account in order, so this one shows that bob got none about the bookmarks.
    publish(&mut desk, "end", "1", TUNE)?;
    expect_news(&mut bob, [ALICE, BOB, DESK], &item("end", "1"))?;
    close([desk, phone, tablet, bob])
}

#[test]
fn a_client_cannot_open_the_bookmarks_to_others() -> TestResult {
    const UNSUPPORTED: Refusal<'_> = ("modify", "not-acceptable", Some("unsupported-access-model"));

    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    let play = bookmark("The Play&apos;s the Thing");
    let publishing = publishing(NODE, PLAY, &play);
    for model in ["open", "presence", "roster"] {
        let access = [("pubsub#access_model", model)];
        let publish = format!("{publishing}{}", publish_options(&access));
        expect_refusal(&mut alice, "set", &publish, UNSUPPORTED)?;
        expect_refusal(&mut alice, "set", &creation(NODE, &access), UNSUPPORTED)?;
    }

    publish(&mut alice, NODE, PLAY, &play)?;
    let private: [(&str, &[&str]); 4] = [
        ("pubsub#persist_items", &["1"]),
        ("pubsub#max_items", &["max"]),
        ("pubsub#send_last_published_item", &["never"]),
        ("pubsub#access_model", &["whitelist"]),
    ];
    expect_settings(&mut alice, NODE, &private)?;
    for model in ["open", "presence", "roster"] {
        let access = configuration(NODE, &[("pubsub#access_model", model)]);
        expect_owner_refusal(&mut alice, "set", &access, UNSUPPORTED)?;
    }
    expect_settings(&mut alice, NODE, &private)?;
    close([alice])
}
