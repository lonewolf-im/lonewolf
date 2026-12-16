// SPDX-License-Identifier: Apache-2.0

use std::fs;
use std::num::NonZeroUsize;

use compio::runtime::Runtime;
use lonewolf_storage::muc::{MucRoomReads, MucRoomWrites};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use serde_json::{Value, json};

use crate::support::{C2sSuite, PASSWORD, TestResult};

use super::affiliations::{affiliate, grant};
use super::config::{PUBLICROOM, field, result_from, submit_to};
use super::persistence::persistent_room;
use super::{
    ALICE, BOB, CLIENT, FIRSTWITCH, MUC_USER, ROOM, SERVICE, THIRDWITCH, alice, create, depart,
    enter_as_participant, item, join, presence, room_with_bob, statuses, subject, user,
};

const ROOMS: &str = "/v1/rooms?domain=conference.localhost";
const ROOM_PATH: &str = "/v1/rooms/room%40conference.localhost";
const TMP: &str = "tmp@conference.localhost";
const TMP_FIRSTWITCH: &str = "tmp@conference.localhost/firstwitch";
const TMP_THIRDWITCH: &str = "tmp@conference.localhost/thirdwitch";
const REASON: &str = "Closed by the operator";

fn destroyed(from: &str, to: &str, jid: Option<&str>, destroy: &str) -> String {
    format!(
        "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}{destroy}{}</x></presence>",
        item("none", "none", jid),
        statuses(&[110])
    )
}

fn with_reason(reason: &str) -> String {
    format!("<destroy><reason>{reason}</reason></destroy>")
}

fn listed(suite: &C2sSuite, target: &str) -> TestResult<Value> {
    let (status, body) = suite.admin_get(target)?;
    assert_eq!(status, 200, "{body}");
    Ok(body)
}

fn no_rooms(configured: bool) -> Value {
    json!({"configured": configured, "rooms": [], "next_cursor": null})
}

fn not_found() -> Value {
    json!({"error": {"code": "room_not_found"}})
}

fn reason_body(reason: &str) -> String {
    json!({ "reason": reason }).to_string()
}

fn unconfigure_muc(suite: &mut C2sSuite) -> TestResult {
    suite.stop()?;
    let config = suite.fixture_path().join("lonewolf.toml");
    let settings = fs::read_to_string(&config)?;
    assert_eq!(settings.matches("extensions = ['disco', 'muc']").count(), 1);
    fs::write(
        &config,
        settings.replace("extensions = ['disco', 'muc']", "extensions = ['disco']"),
    )?;
    suite.restart()
}

fn owned_room(state: &str, owners: &[&str], occupants: usize) -> Value {
    json!({
        "jid": ROOM,
        "state": state,
        "owners": owners,
        "persistent": true,
        "public": false,
        "occupants": occupants,
    })
}

fn only(configured: bool, room: Value) -> Value {
    json!({"configured": configured, "rooms": [room], "next_cursor": null})
}

#[test]
fn operator_lists_rooms_with_owners_persistence_visibility_and_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(&mut alice, &[field(PUBLICROOM, &["1"])])?;
    create(&mut alice, ALICE, TMP_FIRSTWITCH)?;
    submit_to(&mut alice, TMP, "unlock", &[])?;
    alice.expect_xml(&result_from(TMP, ALICE, "unlock"))?;
    join(&mut bob, TMP_THIRDWITCH)?;
    bob.expect_xml(&presence(
        TMP_FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(
        TMP_THIRDWITCH,
        BOB,
        &item("none", "participant", None),
        &[110],
    ))?;
    bob.expect_xml(&subject(TMP, BOB))?;
    alice.expect_xml(&presence(
        TMP_THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    let persistent = json!({
        "jid": ROOM,
        "state": "live",
        "owners": ["alice@localhost"],
        "persistent": true,
        "public": true,
        "occupants": 1,
    });
    let temporary = json!({
        "jid": TMP,
        "state": "live",
        "owners": ["alice@localhost"],
        "persistent": false,
        "public": false,
        "occupants": 2,
    });

    assert_eq!(
        listed(&suite, ROOMS)?,
        json!({
            "configured": true,
            "rooms": [persistent, temporary],
            "next_cursor": null,
        })
    );
    assert_eq!(
        listed(&suite, &format!("{ROOMS}&limit=1"))?,
        json!({"configured": true, "rooms": [persistent], "next_cursor": "room"})
    );
    assert_eq!(
        listed(&suite, &format!("{ROOMS}&limit=1&after=room"))?,
        json!({"configured": true, "rooms": [temporary], "next_cursor": null})
    );

    depart(&mut bob, TMP_THIRDWITCH, &mut [&mut alice])?;
    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn operator_destroys_a_room_with_a_reason_and_it_stays_gone_after_a_restart() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    persistent_room(&mut alice, &[])?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    assert_eq!(
        suite.admin_delete(ROOM_PATH, Some(&reason_body(REASON)))?,
        (204, None)
    );
    alice.expect_xml(&destroyed(
        FIRSTWITCH,
        ALICE,
        Some(ALICE),
        &with_reason(REASON),
    ))?;
    bob.expect_xml(&destroyed(THIRDWITCH, BOB, None, &with_reason(REASON)))?;
    alice.close()?;
    bob.close()?;
    assert_eq!(listed(&suite, ROOMS)?, no_rooms(true));

    suite.restart()?;
    assert_eq!(listed(&suite, ROOMS)?, no_rooms(true));
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    alice.close()?;
    Ok(())
}

#[test]
fn operator_destroys_a_temporary_room_without_a_reason() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    assert_eq!(suite.admin_delete(ROOM_PATH, None)?, (204, None));
    alice.expect_xml(&destroyed(FIRSTWITCH, ALICE, Some(ALICE), "<destroy/>"))?;
    bob.expect_xml(&destroyed(THIRDWITCH, BOB, None, "<destroy/>"))?;
    assert_eq!(
        suite.admin_delete(ROOM_PATH, None)?,
        (404, Some(not_found()))
    );

    alice.close()?;
    bob.close()?;
    Ok(())
}

#[test]
fn operator_destroy_reason_of_the_largest_size_reaches_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[])?;
    let largest = "x".repeat(1024);

    assert_eq!(
        suite.admin_delete(ROOM_PATH, Some(&reason_body(&format!("{largest}x"))))?,
        (400, Some(json!({"error": {"code": "invalid_reason"}})))
    );
    assert_eq!(
        listed(&suite, ROOMS)?,
        json!({
            "configured": true,
            "rooms": [{
                "jid": ROOM,
                "state": "live",
                "owners": ["alice@localhost"],
                "persistent": true,
                "public": false,
                "occupants": 1,
            }],
            "next_cursor": null,
        })
    );
    assert_eq!(
        suite.admin_delete(ROOM_PATH, Some(&reason_body(&largest)))?,
        (204, None)
    );
    alice.expect_xml(&destroyed(
        FIRSTWITCH,
        ALICE,
        Some(ALICE),
        &with_reason(&largest),
    ))?;

    alice.close()?;
    Ok(())
}

#[test]
fn operator_destroy_of_an_unknown_room_is_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;

    assert_eq!(
        suite.admin_delete("/v1/rooms/nobody%40conference.localhost", None)?,
        (404, Some(not_found()))
    );
    Ok(())
}

#[test]
fn operator_lists_and_deletes_an_undecodable_record() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    suite.stop()?;
    let storage = RedbStorage::open(suite.fixture_path().join("data/lonewolf.dat"))?;
    Runtime::new()?.block_on(async {
        let mut transaction = storage.begin_write().await?;
        transaction.put_muc_room(SERVICE, "broken", &[0xff]).await?;
        transaction.commit().await?;
        TestResult::Ok(())
    })?;
    drop(storage);
    suite.restart()?;

    assert_eq!(
        listed(&suite, ROOMS)?,
        json!({
            "configured": true,
            "rooms": [{
                "jid": "broken@conference.localhost",
                "state": "undecodable",
                "owners": null,
                "persistent": true,
                "public": null,
                "occupants": 0,
            }],
            "next_cursor": null,
        })
    );
    let broken = "/v1/rooms/broken%40conference.localhost";
    assert_eq!(suite.admin_delete(broken, None)?, (204, None));
    assert_eq!(listed(&suite, ROOMS)?, no_rooms(true));
    assert_eq!(suite.admin_delete(broken, None)?, (404, Some(not_found())));
    Ok(())
}

#[test]
fn operator_reaches_rooms_of_an_unconfigured_conference_domain() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[field(PUBLICROOM, &["1"])])?;
    alice.close()?;
    unconfigure_muc(&mut suite)?;

    assert_eq!(
        listed(&suite, ROOMS)?,
        json!({
            "configured": false,
            "rooms": [{
                "jid": ROOM,
                "state": "stored",
                "owners": ["alice@localhost"],
                "persistent": true,
                "public": true,
                "occupants": 0,
            }],
            "next_cursor": null,
        })
    );
    assert_eq!(suite.admin_delete(ROOM_PATH, None)?, (204, None));
    assert_eq!(listed(&suite, ROOMS)?, no_rooms(false));
    Ok(())
}

#[test]
fn operator_lists_every_owner_with_occupants_without_occupants_and_stored() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "owner1", &grant("owner", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owner1"))?;
    let owners = ["alice@localhost", "bob@localhost"];

    assert_eq!(
        listed(&suite, ROOMS)?,
        only(true, owned_room("live", &owners, 1))
    );
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    assert_eq!(
        listed(&suite, ROOMS)?,
        only(true, owned_room("live", &owners, 0))
    );
    alice.close()?;
    unconfigure_muc(&mut suite)?;
    assert_eq!(
        listed(&suite, ROOMS)?,
        only(false, owned_room("stored", &owners, 0))
    );
    Ok(())
}

#[test]
fn operator_list_drops_a_revoked_owner() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[])?;
    affiliate(&mut alice, "owner1", &grant("owner", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owner1"))?;
    assert_eq!(
        listed(&suite, ROOMS)?,
        only(
            true,
            owned_room("live", &["alice@localhost", "bob@localhost"], 1)
        )
    );

    affiliate(&mut alice, "owner2", &grant("none", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "owner2"))?;
    assert_eq!(
        listed(&suite, ROOMS)?,
        only(true, owned_room("live", &["alice@localhost"], 1))
    );

    alice.close()?;
    Ok(())
}

#[test]
fn operator_destroys_a_stored_room_whose_id_is_no_longer_valid() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    persistent_room(&mut alice, &[])?;
    alice.close()?;
    suite.stop()?;
    {
        let storage = RedbStorage::open(suite.fixture_path().join("data/lonewolf.dat"))?;
        Runtime::new()?.block_on(async {
            let mut writer = storage.begin_write().await?;
            let rooms = writer
                .muc_rooms_after(SERVICE, None, NonZeroUsize::MIN)
                .await?;
            writer
                .put_muc_room(SERVICE, "l\u{b7}\u{1e37}", &rooms[0].record)
                .await?;
            writer.commit().await?;
            TestResult::Ok(())
        })?;
    }
    suite.restart()?;
    let rooms = listed(&suite, ROOMS)?;
    assert_eq!(rooms["rooms"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        rooms["rooms"][0]["jid"],
        "l\u{b7}\u{1e37}@conference.localhost"
    );

    let invalid = "/v1/rooms/l%C2%B7%E1%B8%B7%40conference.localhost";
    assert_eq!(suite.admin_delete(invalid, None)?, (204, None));
    assert_eq!(suite.admin_delete(invalid, None)?, (404, Some(not_found())));
    let room = || only(true, owned_room("live", &["alice@localhost"], 0));
    assert_eq!(listed(&suite, ROOMS)?, room());
    suite.restart()?;
    assert_eq!(listed(&suite, ROOMS)?, room());
    Ok(())
}

#[test]
fn room_routes_validate_their_input() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let error = |code: &str| json!({"error": {"code": code}});

    assert_eq!(
        suite.admin_get("/v1/rooms")?,
        (400, error("invalid_request"))
    );
    assert_eq!(
        suite.admin_get("/v1/rooms?domain=alice%40localhost")?,
        (400, error("invalid_domain"))
    );
    assert_eq!(
        suite.admin_delete("/v1/rooms/conference.localhost", None)?,
        (400, Some(error("invalid_jid")))
    );
    Ok(())
}
