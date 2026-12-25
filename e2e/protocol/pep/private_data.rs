// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    PUBSUB, TUNE, ask_at, assert_refused, close, expect_items, expect_news, expect_settings, item,
    item_with, publish, publish_options, publish_with, stored, user, want,
};

const NODE: &str = "storage:bookmarks";
const DATA: &str = "<storage xmlns='storage:bookmarks'><conference jid='theplay@conference.shakespeare.lit' name='The Play' autojoin='true'><nick>JC</nick><password>Gl0b3</password></conference></storage>";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/desk";

#[test]
fn private_data_reaches_the_devices_of_the_account_and_nobody_else() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, PHONE, &[NODE], &[])?;
    want(&mut bob, BOB, &[NODE, "end"], &[])?;

    let private = publish_options(&[
        ("pubsub#persist_items", "true"),
        ("pubsub#access_model", "whitelist"),
    ]);
    publish_with(&mut alice, NODE, "current", DATA, &private)?;
    expect_news(
        &mut phone,
        [ALICE, PHONE, DESK],
        &item_with(NODE, "current", DATA),
    )?;
    expect_settings(
        &mut alice,
        NODE,
        &[
            ("pubsub#persist_items", &["1"]),
            ("pubsub#access_model", &["whitelist"]),
        ],
    )?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let kept = format!("<item id='current'>{}</item>", stored(DATA));
    expect_items(&mut tablet, NODE, &kept)?;

    let all = format!("<items node='{NODE}'/>");
    let one = format!("<items node='{NODE}'><item id='current'/></items>");
    for items in [all, one] {
        assert_refused(
            &ask_at(&mut bob, Some(ALICE), PUBSUB, "get", &items)?,
            ("cancel", "not-allowed", Some("closed-node")),
        )?;
    }
    // Notifications leave the account in order, so this one shows that bob got none about the private data.
    publish(&mut alice, "end", "1", TUNE)?;
    let end = item("end", "1");
    expect_news(&mut bob, [ALICE, BOB, DESK], &end)?;
    bob.send("<presence type='unavailable'/>")?;
    want(&mut bob, BOB, &[NODE, "end"], &[(ALICE, DESK, end)])?;
    close([alice, phone, tablet, bob])
}
