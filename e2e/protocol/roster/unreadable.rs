// SPDX-License-Identifier: Apache-2.0

use std::fs;
use std::path::Path;

use compio::runtime::Runtime;
use lonewolf_storage::account::AccountKey;
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::{
    PendingSubscription, RosterItem, RosterJid, RosterQuota, RosterWrites, SubscriptionState,
};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::Arena;
use lonewolf_xmpp::jid::Jid;
use serde_json::json;

use super::{ROSTER_NAMESPACE, seed_accounts, subscription};
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::federation::workflow::{available, presence, roster};
use crate::support::{C2sSuite, PASSWORD, TestResult, barrier};

#[test]
fn a_request_from_an_address_with_an_invalid_prepared_form_does_not_reach_the_user() -> TestResult {
    let mut fixture = SingleServer::start_bidirectional_with_extensions("", "'roster'")?;
    fixture.suite.create_account("alice", PASSWORD)?;
    for sender in ["l\u{b7}l\u{323}", "L\u{b7}l\u{301}"] {
        let mut peer = authenticated(&fixture)?;
        peer.send(&format!(
            "<presence type='subscribe' from='{sender}@b.test' to='alice@a.test'/>"
        ))?;
        peer.expect_stream_error("improper-addressing")?;
        fixture
            .suite
            .wait_for_metric("lonewolf_s2s_bidi_streams{direction=\"inbound\"} 0")?;
    }
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    available(&mut alice, "alice@a.test", "desk")?;
    barrier(&mut alice)?;
    alice.close()?;
    fixture.stop()
}

#[test]
fn stored_contacts_with_an_unreadable_address_do_not_stop_their_owner() -> TestResult {
    let mut suite =
        C2sSuite::with_extensions_and_setup("'roster', 'blocking'", seed_unreadable_contacts)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let contacts = roster(&mut alice)?;
    let contacts = contacts.child(ROSTER_NAMESPACE, "query")?;
    assert_eq!(contacts.children.len(), 1);
    assert_eq!(
        contacts.child(ROSTER_NAMESPACE, "item")?.attribute("jid"),
        Some("carol@localhost")
    );
    available(&mut alice, "alice@localhost", "desk")?;
    presence(
        &mut alice,
        "bob@localhost",
        "alice@localhost",
        Some("subscribe"),
    )?;

    alice.send("<iq type='get' id='rules'><blocklist xmlns='urn:xmpp:blocking'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='rules' to='alice@localhost/desk'><blocklist xmlns='urn:xmpp:blocking'><item jid='dave@localhost'/></blocklist></iq>")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send("<message type='chat' to='alice@localhost/desk'><body>hello</body></message>")?;
    alice.expect_xml("<message xmlns='jabber:client' type='chat' from='bob@localhost/phone' to='alice@localhost/desk'><body>hello</body></message>")?;

    suite.delete_account("alice")?;
    alice.expect_stream_error("not-authorized")?;
    bob.close()?;
    suite.stop()
}

#[test]
fn the_operator_can_delete_a_stored_account_whose_username_is_no_longer_valid() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster', 'blocking'", |directory| {
        fs::create_dir(directory.join("data"))?;
        let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
        let mut arena = Arena::try_new(Default::default())?;
        let mut account = |name| -> TestResult<AccountKey> {
            let jid = Jid::from_trusted_parts_in(Some(name), "localhost", None, &mut arena)?;
            Ok(AccountKey::try_from(jid.resolve(&arena)?)?)
        };
        let (alice, invalid) = (account("alice")?, account("l\u{b7}\u{1e37}")?);
        Runtime::new()?.block_on(async {
            let mut writer = storage.begin_write().await?;
            seed_accounts(&mut writer, &[&alice, &invalid]).await?;
            writer.commit().await?;
            TestResult::Ok(())
        })
    })?;
    let alice = json!({"jid": "alice@localhost"});
    let invalid = json!({"jid": "l\u{b7}\u{1e37}@localhost"});
    assert_eq!(
        suite.admin_get("/v1/accounts")?,
        (
            200,
            json!({"accounts": [&alice, &invalid], "next_cursor": null})
        )
    );
    assert_eq!(
        suite.admin_get("/v1/accounts?after=l%C2%B7%E1%B8%B7%40localhost")?,
        (200, json!({"accounts": [], "next_cursor": null}))
    );

    suite.delete_account("l%C2%B7%E1%B8%B7")?;
    assert_eq!(
        suite.admin_get("/v1/accounts")?,
        (200, json!({"accounts": [&alice], "next_cursor": null}))
    );
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    available(&mut alice, "alice@localhost", "desk")?;
    alice.close()?;
    Ok(())
}

fn seed_unreadable_contacts(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(Default::default())?;
    let mut contact = |name| -> TestResult<RosterJid> {
        let jid = Jid::from_trusted_parts_in(Some(name), "localhost", None, &mut arena)?;
        Ok(RosterJid::from(jid.resolve(&arena)?))
    };
    let unreadable = contact("l\u{b7}\u{1e37}")?;
    let carol = contact("carol")?;
    let dave = contact("dave")?;
    let bob = contact("bob")?;
    let alice =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let bob_account =
        AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut writer = storage.begin_write().await?;
        seed_accounts(&mut writer, &[&alice, &bob_account]).await?;
        for jid in [&unreadable, &carol] {
            writer
                .put_roster_item(
                    &alice,
                    &RosterItem {
                        jid: jid.clone(),
                        name: None,
                        groups: Vec::new(),
                        subscription: subscription(SubscriptionState::None, false),
                    },
                    RosterQuota::default(),
                )
                .await?;
        }
        for sender in [&unreadable, &bob] {
            writer
                .put_pending_request(
                    &alice,
                    PendingSubscription {
                        sender: sender.clone(),
                        stanza: format!(
                            "<presence xmlns='jabber:client' type='subscribe' from='{}' to='alice@localhost'/>",
                            sender.as_str()
                        )
                        .into_bytes()
                        .into_boxed_slice(),
                    },
                    RosterQuota::default().max_items,
                )
                .await?;
        }
        writer
            .change_blocklist(&alice, BlockChange::Block(&[unreadable, dave]))
            .await?;
        writer.commit().await?;
        TestResult::Ok(())
    })
}
