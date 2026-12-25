// SPDX-License-Identifier: Apache-2.0

use compio::runtime::Runtime;
use lonewolf_storage::account::{AccountKey, AccountWrites};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;

use crate::support::{C2sSuite, Client, PASSWORD, TestResult, mutually_subscribe};

use super::fixtures::{
    NOT_FOUND, PUBSUB, TUNE, ask_at, assert_refused, close, create, expect_silence, item, publish,
    receive_raw, remove_contact, request, subscribe_to_items, suite, unsubscribe, user,
};

const ALICE: &str = "alice@localhost";
const BOB: &str = "bob@localhost";
const BOB_DESK: &str = "bob@localhost/desk";
const TO_BOB: [&str; 3] = [ALICE, BOB_DESK, "alice@localhost/desk"];

fn appear(client: &mut Client) -> TestResult {
    client.send("<presence/>")?;
    expect_silence(client)
}

/// Deletes the record of an account as a release without personal eventing does, which leaves the rest behind.
fn delete_only_the_record(suite: &mut C2sSuite, account: &str) -> TestResult {
    suite.stop()?;
    let storage = RedbStorage::open(suite.fixture_path().join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let account = AccountKey::try_from(Jid::parse_in(account, &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut transaction = storage.begin_write().await?;
        transaction.delete_account(&account).await?;
        transaction.commit().await?;
        TestResult::Ok(())
    })?;
    drop(storage);
    suite.restart()
}

#[test]
fn an_account_created_again_inherits_nothing_that_an_older_release_left() -> TestResult {
    let mut suite = suite("")?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    for client in [&mut alice, &mut bob] {
        create(client, "tune", &[("pubsub#access_model", "open")])?;
        publish(client, "tune", "1", TUNE)?;
    }
    subscribe_to_items(&mut bob, TO_BOB, "tune", &item("tune", "1"))?;
    remove_contact(&mut alice, BOB)?;
    remove_contact(&mut bob, ALICE)?;
    close([alice, bob])?;
    delete_only_the_record(&mut suite, BOB)?;

    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = user(&suite, "bob")?;
    let items = "<items node='tune'/>";
    assert_refused(&ask_at(&mut bob, None, PUBSUB, "get", items)?, NOT_FOUND)?;
    let mut ask = |target| {
        alice.send(&request("get", Some(target), items))?;
        receive_raw(&mut alice)
    };
    let hidden = ask(BOB)?;
    assert!(hidden.contains("<service-unavailable "), "{hidden}");
    assert_eq!(hidden, ask("ghost@localhost")?.replace("ghost@", "bob@"));

    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    appear(&mut bob)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_silence(&mut bob)?;
    assert!(!unsubscribe(&mut bob, ALICE, "tune", BOB_DESK)?);
    subscribe_to_items(&mut bob, TO_BOB, "tune", &item("tune", "2"))?;
    close([alice, bob])
}
