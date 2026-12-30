// SPDX-License-Identifier: Apache-2.0

mod component;
mod s2s;

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramHash, ScramIterations, ScramSha1Verifier,
    ScramVerifier,
};
use lonewolf_core::test_support::SESSION_QUEUE_ENTRIES;
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::offline::OfflineWrites;
use lonewolf_storage::roster::RosterQuota;
use lonewolf_storage::roster::{
    PendingSubscription, RosterItem, RosterJid, RosterSubscription, RosterWrites, SubscriptionState,
};
use lonewolf_storage::{RedbStorage, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;
use time::macros::datetime;

use crate::support::clock::{Clock, with_clock};
use crate::support::{ALTERNATE_PASSWORD, OTHER_PASSWORD};
use crate::support::{C2sSuite, Client, Signal, TestResult};

fn accounts(suite: &C2sSuite) -> TestResult {
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", OTHER_PASSWORD)
}

fn barrier(client: &mut Client, full: &str) -> TestResult {
    client.send(&format!("<message to='{full}' type='chat' id='barrier'/>"))?;
    client.expect_xml(&format!(
        "<message xmlns='jabber:client' from='{full}' to='{full}' type='chat' id='barrier'/>"
    ))
}

pub(super) fn inspect(
    client: &mut Client,
    owner: &str,
    count: usize,
    through: u64,
    last_to: Option<&str>,
) -> TestResult {
    client.send("<iq type='get' id='inspect'><query xmlns='urn:lonewolf:test:offline'/></iq>")?;
    let last_to = last_to.map_or_else(String::new, |target| format!(" last_to='{target}'"));
    client.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='inspect' to='{owner}'><query xmlns='urn:lonewolf:test:offline' count='{count}' through='{through}'{last_to}/></iq>"))?;
    barrier(client, owner)
}

pub(super) fn receive_stored(client: &mut Client, expected: &str) -> TestResult {
    let mut message = client.receive()?;
    let delay = message.child("urn:xmpp:delay", "delay")?;
    assert_eq!(delay.attribute("from"), Some("localhost"));
    let stamp = delay.attribute("stamp").ok_or("missing delay stamp")?;
    assert_eq!(stamp.len(), 20);
    assert!(stamp.ends_with('Z') && stamp.as_bytes()[10] == b'T');
    message
        .children
        .retain(|child| child.namespace != "urn:xmpp:delay" || child.name != "delay");
    message.assert_xml(expected)
}

pub(super) fn await_empty(client: &mut Client, owner: &str) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        client.send("<iq type='get' id='empty'><query xmlns='urn:lonewolf:test:offline'/></iq>")?;
        let reply = client.receive()?;
        reply.assert_name("jabber:client", "iq");
        assert_eq!(reply.attribute("type"), Some("result"));
        let count = reply
            .child("urn:lonewolf:test:offline", "query")?
            .attribute("count")
            .ok_or("missing backlog count")?;
        if count == "0" {
            return barrier(client, owner);
        }
        if Instant::now() >= deadline {
            return Err("offline acknowledgement did not finish".into());
        }
    }
}

#[test]
fn default_host_answers_roster_get_and_delivers_offline_messages_on_login() -> TestResult {
    let suite = C2sSuite::start()?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<iq type='get' id='roster'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice
        .send("<message to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>")?;
    barrier(&mut alice, "alice@localhost/desk")?;

    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>",
    )?;
    barrier(&mut bob, "bob@localhost/phone")?;
    alice.close()?;
    bob.close()
}

#[test]
fn initial_replay_orders_echo_contacts_pending_requests_then_three_stored_messages() -> TestResult {
    let mut suite = C2sSuite::with_extensions_and_setup(
        "'roster', 'offline', 'test-offline-inspect'",
        seed_replay_roster,
    )?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    for index in 0..3 {
        alice.send(&format!(
            "<message to='bob@localhost' type='chat' id='stored-{index}'/>"
        ))?;
    }
    barrier(&mut alice, "alice@localhost/desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<presence xmlns='jabber:client' from='charlie@localhost' to='bob@localhost' type='subscribe' id='pending'/>")?;
    for index in 0..3 {
        receive_stored(
            &mut bob,
            &format!(
                "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored-{index}'/>"
            ),
        )?;
    }
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    alice.close()?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="subscription_request",outcome="delivered"} 1"#)?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="delivered"} 3"#)?;
    suite.stop()
}

fn seed_replay_roster(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    let alice = RosterJid::from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?);
    let alice_account =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let bob_contact = RosterJid::from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?);
    let charlie = RosterJid::from(Jid::parse_in("charlie@localhost", &mut arena)?.resolve(&arena)?);
    let iterations = ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?;
    let credentials = match (
        ScramVerifier::derive(ScramHash::Sha1, OTHER_PASSWORD, [1; 16], iterations)?,
        ScramVerifier::derive(ScramHash::Sha256, OTHER_PASSWORD, [2; 16], iterations)?,
    ) {
        (ScramVerifier::Sha1(sha1), ScramVerifier::Sha256(sha256)) => {
            ScramCredentials::both(sha1, sha256)
        }
        _ => return Err("unexpected verifier hashes".into()),
    };
    Runtime::new()?.block_on(async {
        let mut transaction = storage.begin_write().await?;
        transaction.create_account(NewAccount { key: bob.clone(), credentials }).await?;
        let iterations = ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?;
        let credentials = match (
            ScramVerifier::derive(ScramHash::Sha1, ALTERNATE_PASSWORD, [1;16], iterations)?,
            ScramVerifier::derive(ScramHash::Sha256, ALTERNATE_PASSWORD, [2;16], iterations)?,
        ) {
            (ScramVerifier::Sha1(sha1), ScramVerifier::Sha256(sha256)) => ScramCredentials::both(sha1, sha256),
            _ => return Err("unexpected verifier hashes".into()),
        };
        transaction.create_account(NewAccount { key: alice_account.clone(), credentials }).await?;
        transaction.put_roster_item(&alice_account, &RosterItem { jid: bob_contact, name: None, groups: Vec::new(), subscription: RosterSubscription { state: SubscriptionState::From, ..Default::default() } }, RosterQuota::default()).await?;
        transaction.put_roster_item(&bob, &RosterItem { jid: alice, name: None, groups: Vec::new(), subscription: RosterSubscription { state: SubscriptionState::To, ..Default::default() } }, RosterQuota::default()).await?;
        transaction.put_pending_request(&bob, PendingSubscription { sender: charlie, stanza: Box::from(b"<presence xmlns='jabber:client' from='charlie@localhost' to='bob@localhost' type='subscribe' id='pending'/>".as_slice()) }, std::num::NonZeroUsize::MAX).await?;
        transaction.commit().await?;
        Ok(())
    })
}

fn seed_offline_records(directory: &Path, messages: &[&[u8]]) -> TestResult {
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let owner = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut transaction = storage.begin_write().await?;
        for message in messages {
            transaction.push_offline_message(&owner, 0, message).await?;
        }
        transaction.commit().await?;
        Ok(())
    })
}

#[test]
fn corrupt_stored_records_are_skipped_and_removed_without_ending_the_stream() -> TestResult {
    let mut suite = C2sSuite::with_extensions_and_setup(
        "'offline', 'test-offline-inspect'",
        |directory| {
            seed_replay_roster(directory)?;
            seed_offline_records(directory, &[
            b"<message",
            b"<message xmlns='jabber:server' to='bob@localhost'/>",
            b"<message xmlns='jabber:client' to='bob@localhost'/><message to='bob@localhost'/>",
            b"<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='valid'/> \t\r\n",
        ])
        },
    )?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<message xmlns='jabber:client' to='bob@localhost/old' type='chat' id='valid'/>",
    )?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="delivered"} 1"#)?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="invalid"} 3"#)?;
    suite.stop()
}

#[test]
fn prefixed_stored_stanzas_are_skipped_and_allow_valid_replay() -> TestResult {
    let mut suite = C2sSuite::with_extensions_and_setup(
        "'offline', 'test-offline-inspect'",
        |directory| {
            seed_replay_roster(directory)?;
            seed_offline_records(directory, &[
                b"<c:message xmlns:c='jabber:client' xmlns='urn:x' to='bob@localhost' type='chat'><c:body>private stored body</c:body></c:message>",
                b"<message xmlns='jabber:client' to='bob@localhost'><c:body xmlns:c='jabber:client'>private stored body</c:body></message>",
                b"<message xmlns='jabber:client' to='bob@localhost' type='chat'><body><c:span xmlns:c='jabber:client'>private stored body</c:span></body></message>",
                b"<message xmlns='jabber:client' to='bob@localhost' type='chat' id='valid'/>",
            ])
        },
    )?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<message xmlns='jabber:client' to='bob@localhost' type='chat' id='valid'/>")?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="delivered"} 1"#)?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="invalid"} 3"#)?;
    suite.stop()
}

#[test]
fn replay_exceeds_mailbox_capacity_and_uses_stored_size_instead_of_the_receivers_input_limit()
-> TestResult {
    const RECORDS: usize = SESSION_QUEUE_ENTRIES + 1;
    let body = "x".repeat(12_000);
    let messages: Vec<Vec<u8>> = (0..RECORDS).map(|index| format!("<message xmlns='jabber:client' to='bob@localhost' type='chat' id='large-{index}'><body>{body}</body></message>").into_bytes()).collect();
    let suite = C2sSuite::with_hosts_limits_and_setup(
        &format!(
            "[hosts.localhost]\nextensions = ['offline', 'test-offline-inspect']\n[hosts.localhost.offline]\nmax_messages_per_account = {RECORDS}"
        ),
        "max_stanza_bytes = 10000",
        |directory| {
            seed_replay_roster(directory)?;
            let messages: Vec<&[u8]> = messages.iter().map(Vec::as_slice).collect();
            seed_offline_records(directory, &messages)
        },
    )?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<message to='bob@localhost' type='chat' id='live-after-eligibility'/>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    for index in 0..RECORDS {
        bob.expect_xml(&format!("<message xmlns='jabber:client' to='bob@localhost' type='chat' id='large-{index}'><body>{body}</body></message>"))?;
    }
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='live-after-eligibility'/>")?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    alice.close()
}

#[test]
fn stored_messages_follow_contact_presence_and_pending_requests_without_repeating_initial_replay()
-> TestResult {
    let suite = C2sSuite::with_extensions_and_setup(
        "'roster', 'offline', 'test-offline-inspect'",
        seed_replay_roster,
    )?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    for index in 0..3 {
        alice.send(&format!(
            "<message to='bob@localhost' type='chat' id='stored-{index}'/>"
        ))?;
    }
    barrier(&mut alice, "alice@localhost/desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence><priority>-1</priority></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>-1</priority></presence>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<presence xmlns='jabber:client' from='charlie@localhost' to='bob@localhost' type='subscribe' id='pending'/>")?;
    inspect(&mut bob, "bob@localhost/phone", 3, 3, Some("bob@localhost"))?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    for index in 0..3 {
        receive_stored(
            &mut bob,
            &format!(
                "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored-{index}'/>"
            ),
        )?;
    }
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    alice.close()
}

#[test]
fn offline_only_host_replays_three_messages_after_the_echo_and_a_second_login_gets_none()
-> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    for index in 0..3 {
        alice.send(&format!("<message to='bob@localhost' type='normal' id='stored-{index}'><body>Hello {index}</body></message>"))?;
    }
    barrier(&mut alice, "alice@localhost/desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    for index in 0..3 {
        receive_stored(
            &mut bob,
            &format!(
                "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='normal' id='stored-{index}'><body>Hello {index}</body></message>"
            ),
        )?;
    }
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "tablet")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    barrier(&mut bob, "bob@localhost/tablet")?;
    bob.close()?;
    alice.close()
}

#[test]
fn negative_initial_priority_defers_replay_until_it_is_raised_to_zero() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@localhost' type='chat' id='stored'/>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence><priority>-1</priority></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>-1</priority></presence>")?;
    inspect(&mut bob, "bob@localhost/phone", 1, 1, Some("bob@localhost"))?;
    bob.send("<presence><priority>0</priority></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>0</priority></presence>")?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored'/>",
    )?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    alice.close()
}

#[test]
fn bare_normal_and_missing_full_chat_store_while_missing_full_normal_is_rejected() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send(
        "<message to='bob@localhost' type='normal' id='normal'><body>Hello</body></message>",
    )?;
    alice.send(
        "<message to='bob@localhost/missing' type='chat' id='chat'><body>Hello</body></message>",
    )?;
    barrier(&mut alice, "alice@localhost/desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    inspect(
        &mut bob,
        "bob@localhost/phone",
        2,
        2,
        Some("bob@localhost/missing"),
    )?;
    alice.send("<message to='bob@localhost/missing' type='normal' id='rejected'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/missing' to='alice@localhost/desk' id='rejected' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>")?;
    inspect(
        &mut bob,
        "bob@localhost/phone",
        2,
        2,
        Some("bob@localhost/missing"),
    )?;
    bob.close()?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "missing")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/missing' to='bob@localhost'/>",
    )?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='normal' id='normal'><body>Hello</body></message>",
    )?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/missing' type='chat' id='chat'><body>Hello</body></message>",
    )?;
    await_empty(&mut bob, "bob@localhost/missing")?;
    bob.close()?;
    alice.close()
}

#[test]
fn missing_full_normal_is_rejected_without_storage_or_replay_for_every_sibling_state() -> TestResult
{
    for extensions in [
        "'offline', 'test-offline-inspect'",
        "'test-offline-inspect'",
    ] {
        for priority in [None, Some(-1), Some(0)] {
            let suite = C2sSuite::with_extensions(extensions)?;
            accounts(&suite)?;
            let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
            let mut sibling = if let Some(priority) = priority {
                let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
                bob.send(&format!(
                    "<presence><priority>{priority}</priority></presence>"
                ))?;
                bob.expect_xml(&format!("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>{priority}</priority></presence>"))?;
                inspect(&mut bob, "bob@localhost/phone", 0, 0, None)?;
                Some(bob)
            } else {
                None
            };
            alice.send("<message to='bob@localhost/missing' from='mallory@localhost' type='normal' id='missing'/>")?;
            alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/missing' to='alice@localhost/desk' id='missing' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>")?;
            if let Some(bob) = &mut sibling {
                inspect(bob, "bob@localhost/phone", 0, 0, None)?;
                bob.close()?;
            }
            let mut bob = suite.connect("bob", OTHER_PASSWORD, "missing")?;
            inspect(&mut bob, "bob@localhost/missing", 0, 0, None)?;
            bob.send("<presence/>")?;
            bob.expect_xml(
                "<presence xmlns='jabber:client' from='bob@localhost/missing' to='bob@localhost'/>",
            )?;
            inspect(&mut bob, "bob@localhost/missing", 0, 0, None)?;
            bob.close()?;
            alice.close()?;
        }
    }
    Ok(())
}

#[test]
fn standalone_chat_states_do_not_consume_the_two_message_quota() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions = ['offline', 'test-offline-inspect']\n[hosts.localhost.offline]\nmax_messages_per_account = 2",
    )?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@localhost' type='chat'><composing xmlns='http://jabber.org/protocol/chatstates'/></message>")?;
    alice.send("<message to='bob@localhost' type='chat'><active xmlns='http://jabber.org/protocol/chatstates'/><thread>discussion</thread></message>")?;
    alice.send("<message to='bob@localhost' type='chat' id='first'/>")?;
    alice.send("<message to='bob@localhost' type='chat' id='second'/>")?;
    alice.send("<message to='bob@localhost' type='chat' id='third'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost' to='alice@localhost/desk' id='third' type='error'><error type='wait'><resource-constraint xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The offline message queue has reached its limit of 2 messages. Retry after the recipient retrieves queued messages.</text></error></message>")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    inspect(&mut bob, "bob@localhost/phone", 2, 2, Some("bob@localhost"))?;
    bob.close()?;
    alice.close()
}

#[test]
fn headline_groupchat_and_error_keep_their_existing_offline_behaviour() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@localhost' type='headline' id='headline'/>")?;
    alice.send("<message to='bob@localhost' type='error' id='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>")?;
    alice.send("<message to='bob@localhost' type='groupchat' id='groupchat'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost' to='alice@localhost/desk' id='groupchat' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    inspect(&mut bob, "bob@localhost/phone", 0, 0, None)?;
    bob.close()?;
    alice.close()
}

#[test]
fn unknown_local_accounts_silently_discard_normal_and_chat_messages() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    for kind in ["normal", "chat"] {
        alice.send(&format!(
            "<message to='unknown@localhost' type='{kind}' id='unknown'><body>Hello</body></message>"
        ))?;
        barrier(&mut alice, "alice@localhost/desk")?;
    }
    alice.close()
}

#[test]
fn existing_offline_and_unknown_accounts_give_the_sender_the_same_silence() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    for kind in ["normal", "chat"] {
        for recipient in ["bob", "unknown"] {
            alice.send(&format!(
                "<message to='{recipient}@localhost' type='{kind}' id='{kind}'><body>Hello</body></message>"
            ))?;
            barrier(&mut alice, "alice@localhost/desk")?;
        }
    }
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    inspect(&mut bob, "bob@localhost/phone", 2, 2, Some("bob@localhost"))?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    for kind in ["normal", "chat"] {
        receive_stored(
            &mut bob,
            &format!(
                "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='{kind}' id='{kind}'><body>Hello</body></message>"
            ),
        )?;
    }
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    alice.close()
}

#[test]
fn negative_priority_recipient_gets_no_live_delivery_and_the_message_is_stored() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence><priority>-1</priority></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>-1</priority></presence>")?;
    alice
        .send("<message to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    inspect(&mut bob, "bob@localhost/phone", 1, 1, Some("bob@localhost"))?;
    bob.close()?;
    alice.close()
}

#[test]
fn unavailable_sender_can_store_a_message_to_its_own_account() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='alice@localhost' type='chat' id='self'/>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    inspect(
        &mut alice,
        "alice@localhost/desk",
        1,
        1,
        Some("alice@localhost"),
    )?;
    alice.close()
}

#[test]
fn recipient_host_selects_the_handler_and_quota() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions = []\n[hosts.'other.localhost']\nextensions = ['offline']\n[hosts.'other.localhost'.offline]\nmax_messages_per_account = 2\n[hosts.'other.localhost'.tls]\ncertificate_chain_path = 'certificate.pem'\nprivate_key_path = 'private-key.pem'",
    )?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account_jid("bob@other.localhost", OTHER_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@other.localhost' type='chat' id='first'/>")?;
    alice.send("<message to='bob@other.localhost' type='chat' id='second'/>")?;
    alice.send("<message to='bob@other.localhost' type='chat' id='third'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@other.localhost' to='alice@localhost/desk' id='third' type='error'><error type='wait'><resource-constraint xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The offline message queue has reached its limit of 2 messages. Retry after the recipient retrieves queued messages.</text></error></message>")?;
    alice.close()
}

#[test]
fn availability_fixed_before_store_commit_gets_the_chat_live_without_a_delay() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-slow-offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    alice
        .send("<message to='bob@localhost' type='chat' id='raced'><body>Hello</body></message>")?;
    suite.wait_for_signal(Signal::OfflineStoreWaiting, 1)?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='raced'><body>Hello</body></message>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    bob.close()?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "tablet")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    barrier(&mut bob, "bob@localhost/tablet")?;
    bob.close()?;
    alice.close()
}

#[test]
fn rejected_full_normal_stays_absent_when_a_sibling_becomes_eligible() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-slow-offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    alice.send("<message to='bob@localhost/missing' type='normal' id='raced'/>")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/missing' to='alice@localhost/desk' id='raced' type='error'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>")?;
    inspect(&mut bob, "bob@localhost/phone", 0, 0, None)?;
    bob.close()?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "missing")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/missing' to='bob@localhost'/>",
    )?;
    inspect(&mut bob, "bob@localhost/missing", 0, 0, None)?;
    bob.close()?;
    alice.close()
}

fn seed_retained_offline_message(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let jid = Jid::parse_in("bob@localhost", &mut arena)?;
    let key = AccountKey::try_from(jid.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut transaction = storage.begin_write().await?;
        transaction
            .create_account(NewAccount {
                key: key.clone(),
                credentials: ScramCredentials::new(ScramVerifier::Sha1(ScramSha1Verifier::new(
                    [11; 16],
                    SCRAM_POLICY_ITERATIONS,
                    [12; 20],
                    [13; 20],
                ))),
            })
            .await?;
        transaction
            .push_offline_message(
                &key,
                1,
                b"<message xmlns='jabber:client' to='bob@localhost'/>",
            )
            .await?;
        transaction.commit().await?;
        Ok(())
    })
}

#[test]
fn deleting_and_recreating_an_account_clears_backlog_when_offline_is_disabled() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup(
        "'test-offline-inspect'",
        seed_retained_offline_message,
    )?;
    suite.delete_account("bob")?;
    suite.create_account("bob", OTHER_PASSWORD)?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    inspect(&mut bob, "bob@localhost/phone", 0, 0, None)?;
    bob.send("<iq type='set' id='push'><push xmlns='urn:lonewolf:test:offline'/></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' type='result' id='push' to='bob@localhost/phone'><pushed xmlns='urn:lonewolf:test:offline' sequence='2'/></iq>")?;
    bob.close()
}

#[test]
fn deleting_and_recreating_an_account_clears_messages_before_eligible_replay() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-offline-inspect'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@localhost' type='chat' id='old'/>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    suite.delete_account("bob")?;
    suite.create_account("bob", OTHER_PASSWORD)?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    inspect(&mut bob, "bob@localhost/phone", 0, 0, None)?;
    bob.close()?;
    alice.close()
}

#[test]
fn sender_drains_more_than_mailbox_capacity_while_live_acknowledgement_is_blocked() -> TestResult {
    let suite = C2sSuite::with_extensions_limits_and_setup(
        "'test-blocked-offline-ack'",
        "incoming_stanzas_per_connection = { per_second = 1000, burst = 2000 }",
        |_| Ok(()),
    )?;
    accounts(&suite)?;
    suite.create_account("charlie", OTHER_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    let mut charlie = suite.connect("charlie", OTHER_PASSWORD, "laptop")?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.send("<message to='bob@localhost' type='chat' id='raced'/>")?;
    suite.wait_for_signal(Signal::OfflineStoreWaiting, 1)?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='raced'/>")?;
    suite.wait_for_signal(Signal::OfflineAcknowledgementWaiting, 1)?;
    for index in 0..=SESSION_QUEUE_ENTRIES {
        charlie.send(&format!(
            "<message to='alice@localhost/desk' type='chat' id='incoming-{index}'/>"
        ))?;
        alice.expect_xml(&format!("<message xmlns='jabber:client' from='charlie@localhost/laptop' to='alice@localhost/desk' type='chat' id='incoming-{index}'/>"))?;
    }
    bob.send("<iq to='localhost' type='get' id='release'><release xmlns='urn:lonewolf:test:offline'/></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' from='localhost' to='bob@localhost/phone' type='result' id='release'><released xmlns='urn:lonewolf:test:offline'/></iq>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    await_empty(&mut bob, "bob@localhost/phone")?;
    charlie.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn failed_live_acknowledgement_retains_the_stored_copy() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'test-blocked-offline-ack'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    alice.send("<message to='bob@localhost' type='chat' id='raced'/>")?;
    suite.wait_for_signal(Signal::OfflineStoreWaiting, 1)?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='raced'/>")?;
    suite.wait_for_signal(Signal::OfflineAcknowledgementWaiting, 1)?;
    bob.send("<iq to='localhost' type='get' id='release'><release xmlns='urn:lonewolf:test:offline' fail='true'/></iq>")?;
    bob.expect_xml("<iq xmlns='jabber:client' from='localhost' to='bob@localhost/phone' type='result' id='release'><released xmlns='urn:lonewolf:test:offline'/></iq>")?;
    barrier(&mut alice, "alice@localhost/desk")?;
    inspect(&mut bob, "bob@localhost/phone", 1, 1, Some("bob@localhost"))?;
    bob.close()?;
    alice.close()?;
    suite.stop()
}

#[test]
fn unknown_message_type_round_trips_through_offline_storage_with_inherited_language() -> TestResult
{
    let suite = C2sSuite::start()?;
    accounts(&suite)?;
    let mut alice = suite.unauthenticated_client()?;
    alice.authenticate("alice", ALTERNATE_PASSWORD)?;
    let mut alice = alice.restart();
    alice.open_with(&crate::support::OPEN.replace('>', " xml:lang='es'>"))?;
    alice.features()?;
    alice.bind(Some("desk"))?;
    alice.send("<message to='bob@localhost' type='future-type' id='stored' custom='kept'><body>Hello</body><extra xmlns='urn:test:payload'>value</extra></message>")?;
    alice.send("<iq type='get' id='sentinel'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' to='alice@localhost/desk' type='result' id='sentinel'><query xmlns='jabber:iq:roster'/></iq>")?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='future-type' id='stored' custom='kept' xml:lang='es'><body>Hello</body><extra xmlns='urn:test:payload'>value</extra></message>",
    )?;
    barrier(&mut bob, "bob@localhost/phone")?;
    alice.close()?;
    bob.close()
}

#[test]
fn offline_backlog_larger_than_one_page_replays_in_order_and_reports_pages() -> TestResult {
    use lonewolf_extension::REPLAY_PAGE_BYTES;

    let record_len = REPLAY_PAGE_BYTES.get() / 2;
    let messages: [String; 5] = std::array::from_fn(|index| {
        let mut xml = format!(
            "<message xmlns='jabber:client' to='bob@localhost' type='chat' id='page-{index}'><body>"
        );
        let suffix = "</body></message>";
        xml.extend(std::iter::repeat_n(
            'x',
            record_len - xml.len() - suffix.len(),
        ));
        xml.push_str(suffix);
        xml
    });
    let suite =
        C2sSuite::with_extensions_and_setup("'offline', 'test-offline-inspect'", |directory| {
            seed_replay_roster(directory)?;
            seed_offline_records(directory, &messages.each_ref().map(String::as_bytes))
        })?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    for message in &messages {
        bob.expect_xml(message)?;
    }
    await_empty(&mut bob, "bob@localhost/phone")?;
    suite.wait_for_metric(
        r#"lonewolf_c2s_replay_pages_total{listener="0",kind="offline_message"} 3"#,
    )?;
    suite.wait_for_metric(&format!(
        r#"lonewolf_c2s_replay_bytes_total{{listener="0",kind="offline_message"}} {}"#,
        messages.len() * record_len
    ))?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="delivered"} 5"#)?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="offline_message",outcome="invalid"} 0"#)?;
    bob.close()
}

#[test]
fn pending_requests_larger_than_one_page_replay_in_sender_order_and_drop_refused_senders()
-> TestResult {
    use lonewolf_extension::REPLAY_PAGE_BYTES;

    let record_len = REPLAY_PAGE_BYTES.get() / 2;
    let requests = ["p1", "p2", "p3", "spammer"].map(|localpart| {
        let sender = format!("{localpart}@localhost");
        let mut xml = format!(
            "<presence xmlns='jabber:client' from='{sender}' to='bob@localhost' type='subscribe' id='pending-{localpart}'><status>"
        );
        let suffix = "</status></presence>";
        xml.extend(std::iter::repeat_n('x', record_len - xml.len() - suffix.len()));
        xml.push_str(suffix);
        (sender, xml)
    });
    let suite = C2sSuite::with_extensions_and_setup("'roster', 'test-policy'", |directory| {
        seed_replay_roster(directory)?;
        let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
        let mut arena = Arena::try_new(ArenaConfig::default())?;
        let bob =
            AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
        Runtime::new()?.block_on(async {
            let mut transaction = storage.begin_write().await?;
            for (sender, xml) in &requests {
                let sender = RosterJid::from(Jid::parse_in(sender, &mut arena)?.resolve(&arena)?);
                transaction
                    .put_pending_request(
                        &bob,
                        PendingSubscription {
                            sender,
                            stanza: Box::from(xml.as_bytes()),
                        },
                        std::num::NonZeroUsize::MAX,
                    )
                    .await?;
            }
            transaction.commit().await?;
            Ok(())
        })
    })?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    let charlie = "<presence xmlns='jabber:client' from='charlie@localhost' to='bob@localhost' type='subscribe' id='pending'/>";
    bob.expect_xml(charlie)?;
    for (_, xml) in &requests[..3] {
        bob.expect_xml(xml)?;
    }
    barrier(&mut bob, "bob@localhost/phone")?;
    suite.wait_for_metric(
        r#"lonewolf_c2s_replay_pages_total{listener="0",kind="subscription_request"} 3"#,
    )?;
    suite.wait_for_metric(&format!(
        r#"lonewolf_c2s_replay_bytes_total{{listener="0",kind="subscription_request"}} {}"#,
        charlie.len() + requests.len() * record_len
    ))?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="subscription_request",outcome="delivered"} 4"#)?;
    suite.wait_for_metric(r#"lonewolf_c2s_replay_records_total{listener="0",kind="subscription_request",outcome="blocked"} 1"#)?;
    bob.close()
}

#[test]
fn replay_after_midnight_keeps_the_original_delay_stamp() -> TestResult {
    let suite = with_clock(C2sSuite::start)?;
    let clock = Clock::at(suite.fixture_path());
    clock.set_wall_before_handshake(datetime!(2026-01-31 23:59:58 UTC).into())?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice
        .send("<message to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>")?;
    barrier(&mut alice, "alice@localhost/desk")?;

    clock.advance_ms(3_000)?;
    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    bob.expect_xml(
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored'><body>Hello</body><delay xmlns='urn:xmpp:delay' from='localhost' stamp='2026-01-31T23:59:58Z'/></message>",
    )?;
    barrier(&mut bob, "bob@localhost/phone")?;
    alice.close()?;
    bob.close()
}

#[test]
fn stored_stanzas_preserve_local_and_stream_namespace_bindings() -> TestResult {
    let suite = C2sSuite::start()?;
    suite.create_account("alice", ALTERNATE_PASSWORD)?;
    suite.create_account("bob", ALTERNATE_PASSWORD)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    alice.send("<message to='bob@localhost' id='stored-qname' xmlns:w='urn:types'><payload xmlns='urn:x' type='w:Example'><nested xmlns:w='urn:nested' type='w:Example'/></payload></message>")?;
    alice.send("<message to='alice@localhost/desk' id='barrier'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='barrier'/>")?;
    let mut bob = suite.connect("bob", ALTERNATE_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    let delivered = bob.receive()?;
    delivered.assert_name("jabber:client", "message");
    assert_eq!(delivered.attribute("id"), Some("stored-qname"));
    assert_eq!(
        delivered.resolve_qname("stream:stream")?,
        (crate::support::xml::STREAM_NAMESPACE, "stream")
    );
    delivered.child("urn:xmpp:delay", "delay")?;
    let payload = delivered.child("urn:x", "payload")?;
    assert_eq!(
        payload.resolve_qname(payload.attribute("type").ok_or("type")?)?,
        ("urn:types", "Example")
    );
    let nested = payload.child("urn:x", "nested")?;
    assert_eq!(
        nested.resolve_qname(nested.attribute("type").ok_or("type")?)?,
        ("urn:nested", "Example")
    );
    alice.close()?;
    bob.close()
}

#[test]
fn messages_refused_for_a_child_in_another_stanza_namespace_are_not_stored() -> TestResult {
    let suite = C2sSuite::start()?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", ALTERNATE_PASSWORD, "desk")?;
    for child in [
        "<error xmlns='jabber:client'/>",
        "<error xmlns='jabber:server'/>",
        "<error xmlns='jabber:component:accept'/>",
        "<subject xmlns='jabber:server'>News</subject>",
        "<subject xmlns='jabber:component:accept'>News</subject>",
    ] {
        alice.send(&format!("<message to='bob@localhost' type='chat' id='refused'><body>Hello</body>{child}</message>"))?;
        let refusal = alice.receive()?;
        assert_eq!(refusal.attribute("id"), Some("refused"), "{refusal:?}");
        refusal
            .child("jabber:client", "error")?
            .child("urn:ietf:params:xml:ns:xmpp-stanzas", "bad-request")?;
    }
    alice
        .send("<message to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>")?;
    barrier(&mut alice, "alice@localhost/desk")?;

    let mut bob = suite.connect("bob", OTHER_PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><x xmlns='vcard-temp:x:update'><photo/></x></presence>",
    )?;
    receive_stored(
        &mut bob,
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='chat' id='stored'><body>Hello</body></message>",
    )?;
    barrier(&mut bob, "bob@localhost/phone")?;
    alice.close()?;
    bob.close()
}
