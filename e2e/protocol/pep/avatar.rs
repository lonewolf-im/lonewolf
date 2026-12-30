// SPDX-License-Identifier: Apache-2.0

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha1::{Digest, Sha1};

use crate::support::{C2sSuite, TestResult, mutually_subscribe};

use super::fixtures::{
    PUBSUB, close, expect_news, item_with, publish, retrieve_from, stored, user, want,
};

pub const DATA: &str = "urn:xmpp:avatar:data";
const METADATA: &str = "urn:xmpp:avatar:metadata";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const BOB: &str = "bob@localhost/desk";
/// What clients publish for a photo of 200 by 200 pixels, which are 108,004 characters of base64.
pub const PHOTO_BYTES: usize = 81_003;

/// The id of a picture and the payload with its data.
pub fn picture(size: usize) -> (String, String) {
    let image = vec![0xa5; size];
    let digest = Sha1::digest(&image);
    let id = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    let data = format!("<data xmlns='{DATA}'>{}</data>", STANDARD.encode(&image));
    (id, data)
}

#[test]
fn a_contact_hears_of_a_new_avatar_and_fetches_its_data_by_id() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[METADATA], &[])?;

    for size in [2_000, 30_000, PHOTO_BYTES] {
        let (id, data) = picture(size);
        let metadata = format!(
            "<metadata xmlns='{METADATA}'><info id='{id}' bytes='{size}' type='image/png' width='192' height='192'/></metadata>"
        );
        publish(&mut alice, DATA, &id, &data)?;
        publish(&mut alice, METADATA, &id, &metadata)?;
        let news = item_with(METADATA, &id, &metadata);
        expect_news(&mut bob, [ALICE, BOB, DESK], &news)?;

        let wanted = format!("<items node='{DATA}'><item id='{id}'/></items>");
        let page = retrieve_from(&mut bob, Some(ALICE), &wanted)?;
        page.items.assert_xml(&format!(
            "<items xmlns='{PUBSUB}' node='{DATA}'><item id='{id}'>{}</item></items>",
            stored(&data)
        ))?;
    }
    close([alice, bob])
}

#[test]
fn a_photo_reaches_a_contact_that_wants_the_data_itself() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[DATA], &[])?;

    let (id, data) = picture(PHOTO_BYTES);
    publish(&mut alice, DATA, &id, &data)?;
    let news = item_with(DATA, &id, &data);
    expect_news(&mut bob, [ALICE, BOB, DESK], &news)?;
    bob.send("<presence type='unavailable'/>")?;
    want(&mut bob, BOB, &[DATA], &[(ALICE, DESK, news)])?;
    close([alice, bob])
}
