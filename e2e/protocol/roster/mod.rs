// SPDX-License-Identifier: Apache-2.0

pub(crate) mod component;
mod pending_limits;
mod s2s;
mod unreadable;

use std::fs;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use compio::runtime::Runtime;
use lonewolf_auth::scram::{
    SCRAM_POLICY_ITERATIONS, ScramCredentials, ScramHash, ScramIterations, ScramVerifier,
};
use lonewolf_core::test_support::SESSION_QUEUE_ENTRIES;
use lonewolf_storage::account::{AccountKey, AccountWrites, NewAccount};
use lonewolf_storage::roster::RosterQuota;
use lonewolf_storage::roster::{
    PendingSubscription, RosterItem, RosterJid, RosterSubscription, RosterWrites, SubscriptionState,
};
use lonewolf_storage::{RedbStorage, RedbWrite, Storage, WriteTransaction};
use lonewolf_util::arena::{Arena, ArenaConfig};
use lonewolf_xmpp::jid::Jid;

use crate::support::PASSWORD;
use crate::support::{C2sSuite, Client, TestResult};

const PENDING_SUBSCRIPTIONS: usize = SESSION_QUEUE_ENTRIES + 1;

const ROSTER_NAMESPACE: &str = "jabber:iq:roster";
const PROBE_NAMESPACE: &str = "urn:lonewolf:test:stream-probe";

fn server_query(observer: &mut Client, payload: &str) -> TestResult<crate::support::xml::Element> {
    observer.send(&format!(
        "<iq type='get' to='localhost' id='control'>{payload}</iq>"
    ))?;
    let reply = observer.receive()?;
    reply.assert_name("jabber:client", "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some("control"));
    assert_eq!(reply.attribute("from"), Some("localhost"));
    assert_eq!(reply.attribute("to"), Some("observer@localhost/watch"));
    Ok(reply)
}

fn control(observer: &mut Client, payload: &str) -> TestResult {
    let reply = server_query(observer, payload)?;
    assert!(reply.children.is_empty(), "{reply:?}");
    Ok(())
}

fn wait_for_probe(observer: &mut Client, expected: &str) -> TestResult {
    let reply = server_query(
        observer,
        &format!("<event xmlns='{PROBE_NAMESPACE}' name='{expected}'/>"),
    )?;
    assert_eq!(reply.children.len(), 1);
    assert_eq!(
        reply.child(PROBE_NAMESPACE, "event")?.attribute("name"),
        Some(expected)
    );
    Ok(())
}

fn wait_for_roster_version(observer: &mut Client, expected: u64) -> TestResult {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let reply = server_query(
            observer,
            "<roster-version xmlns='urn:lonewolf:test:iq' account='alice@localhost'/>",
        )?;
        assert_eq!(reply.children.len(), 1);
        let current: u64 = reply
            .child("urn:lonewolf:test:iq", "version")?
            .attribute("value")
            .ok_or("roster version")?
            .parse()?;
        if current >= expected {
            assert_eq!(current, expected);
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("roster version stayed at {current}, expected {expected}").into());
        }
    }
}

fn request_roster(client: &mut Client, id: &str, expected: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' id='{id}'><query xmlns='{ROSTER_NAMESPACE}'/></iq>"
    ))?;
    client.expect_xml(expected)
}

fn expect_roster_push(client: &mut Client, to: &str, item: &str) -> TestResult<String> {
    let push = client.receive()?;
    push.assert_name("jabber:client", "iq");
    assert_eq!(push.attribute("type"), Some("set"), "{push:?}");
    assert_eq!(push.attribute("to"), Some(to), "{push:?}");
    let id = push.attribute("id").ok_or("roster push has no ID")?.into();
    let query = push.child(ROSTER_NAMESPACE, "query")?;
    assert_eq!(query.children.len(), 1, "{push:?}");
    query.children[0].assert_xml(item)?;
    Ok(id)
}

fn receive_versioned_push(client: &mut Client, version: u64) -> TestResult<String> {
    let push = client.receive()?;
    push.assert_name("jabber:client", "iq");
    assert_eq!(
        push.attribute("id"),
        Some(format!("roster-{version}").as_str()),
        "{push:?}"
    );
    let query = push.child(ROSTER_NAMESPACE, "query")?;
    assert_eq!(
        query.attribute("ver"),
        Some(version.to_string().as_str()),
        "{push:?}"
    );
    assert_eq!(query.children.len(), 1, "{push:?}");
    let item = &query.children[0];
    Ok(item
        .attribute("jid")
        .ok_or("push item has no jid")?
        .to_owned())
}

async fn seed_accounts(repository: &mut RedbWrite, accounts: &[&AccountKey]) -> TestResult {
    for account in accounts {
        let iterations = ScramIterations::new(SCRAM_POLICY_ITERATIONS.get())?;
        let sha1 = ScramVerifier::derive(ScramHash::Sha1, PASSWORD, [1; 16], iterations)?;
        let sha256 = ScramVerifier::derive(ScramHash::Sha256, PASSWORD, [2; 16], iterations)?;
        let credentials = match (sha1, sha256) {
            (ScramVerifier::Sha1(sha1), ScramVerifier::Sha256(sha256)) => {
                ScramCredentials::both(sha1, sha256)
            }
            _ => return Err("unexpected verifier hashes".into()),
        };
        repository
            .create_account(NewAccount {
                key: (*account).clone(),
                credentials,
            })
            .await?;
    }
    Ok(())
}

fn seed_roster(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let owner = Jid::parse_in("alice@localhost", &mut arena)?;
    let contact = Jid::parse_in("bob@localhost", &mut arena)?;
    let owner = AccountKey::try_from(owner.resolve(&arena)?)?;
    let contact = RosterJid::from(contact.resolve(&arena)?);
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&owner]).await?;
        repository
            .put_roster_item(
                &owner,
                &RosterItem {
                    jid: contact,
                    name: Some("Bob Smith".into()),
                    groups: vec!["Friends".into(), "Work".into()],
                    subscription: RosterSubscription {
                        state: SubscriptionState::Both,
                        pending_out: true,
                        approved: true,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

pub(super) fn seed_mutual_subscription(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@localhost", &mut arena)?;
    let alice = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob = AccountKey::try_from(bob.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice, &bob]).await?;
        for (owner, contact) in [(&alice, &bob), (&bob, &alice)] {
            repository
                .put_roster_item(
                    owner,
                    &RosterItem {
                        jid: RosterJid::from(contact),
                        name: None,
                        groups: Vec::new(),
                        subscription: RosterSubscription {
                            state: SubscriptionState::Both,
                            pending_out: false,
                            approved: false,
                        },
                    },
                    RosterQuota::default(),
                )
                .await?;
        }
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn seed_many_contacts(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let owner = Jid::parse_in("alice@localhost", &mut arena)?;
    let owner = AccountKey::try_from(owner.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&owner]).await?;
        for index in 0..70 {
            let contact = Jid::parse_in(&format!("contact{index:02}@localhost"), &mut arena)?;
            repository
                .put_roster_item(
                    &owner,
                    &RosterItem {
                        jid: RosterJid::from(contact.resolve(&arena)?),
                        name: None,
                        groups: Vec::new(),
                        subscription: RosterSubscription::default(),
                    },
                    RosterQuota::default(),
                )
                .await?;
        }
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn seed_large_roster(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let owner = Jid::parse_in("alice@localhost", &mut arena)?;
    let owner = AccountKey::try_from(owner.resolve(&arena)?)?;
    let name: Box<str> = "n".repeat(1024).into();
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&owner]).await?;
        for index in 0..40 {
            let contact = Jid::parse_in(&format!("contact{index}@localhost"), &mut arena)?;
            repository
                .put_roster_item(
                    &owner,
                    &RosterItem {
                        jid: RosterJid::from(contact.resolve(&arena)?),
                        name: Some(name.clone()),
                        groups: Vec::new(),
                        subscription: RosterSubscription::default(),
                    },
                    RosterQuota::default(),
                )
                .await?;
        }
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn seed_pending_subscriptions(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let owner = Jid::parse_in("bob@localhost", &mut arena)?;
    let owner = AccountKey::try_from(owner.resolve(&arena)?)?;
    let mut subscriptions = Vec::new();
    for index in 0..PENDING_SUBSCRIPTIONS {
        let sender = format!("sender{index:04}@localhost");
        let jid = Jid::parse_in(&sender, &mut arena)?;
        subscriptions.push(PendingSubscription {
            sender: RosterJid::from(jid.resolve(&arena)?),
            stanza: format!(
                "<presence xmlns='jabber:client' type='subscribe' id='pending-{index:04}' from='{sender}' to='bob@localhost'/>"
            )
            .into_bytes()
            .into_boxed_slice(),
        });
    }
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&owner]).await?;
        for subscription in subscriptions {
            repository
                .put_pending_request(&owner, subscription, std::num::NonZeroUsize::MAX)
                .await?;
        }
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn seed_interrupted_subscription_approval(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@localhost", &mut arena)?;
    let alice_account = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob_account = AccountKey::try_from(bob.resolve(&arena)?)?;
    let alice_contact = RosterJid::from(alice.resolve(&arena)?);
    let bob_contact = RosterJid::from(bob.resolve(&arena)?);
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice_account, &bob_account]).await?;
        repository
            .put_roster_item(&alice_account, &RosterItem { jid: bob_contact.clone(), name: None, groups: Vec::new(), subscription: RosterSubscription { state: SubscriptionState::To, pending_out: false, approved: false, } }, RosterQuota::default())
            .await?;
        repository
            .put_pending_request(
                &bob_account,
                PendingSubscription {
                    sender: alice_contact,
                    stanza: b"<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>"
                        .to_vec()
                        .into_boxed_slice(),
                }, std::num::NonZeroUsize::MAX)
            .await?;
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn seed_pending_request_with_existing_permission(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@localhost", &mut arena)?;
    let alice_account = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob_account = AccountKey::try_from(bob.resolve(&arena)?)?;
    let alice_contact = RosterJid::from(alice.resolve(&arena)?);
    let bob_contact = RosterJid::from(bob.resolve(&arena)?);
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice_account, &bob_account]).await?;
        repository
            .put_roster_item(
                &alice_account,
                &RosterItem {
                    jid: bob_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::None,
                        pending_out: true,
                        approved: false,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository
            .put_roster_item(
                &bob_account,
                &RosterItem {
                    jid: alice_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::From,
                        pending_out: false,
                        approved: false,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

fn subscription(state: SubscriptionState, pending_out: bool) -> RosterSubscription {
    RosterSubscription {
        state,
        pending_out,
        approved: false,
    }
}

/// A pending outbound request in Alice's view is also stored as Bob's inbound request.
fn seed_alice_and_bob(
    directory: &Path,
    alice_view: RosterSubscription,
    bob_view: Option<RosterSubscription>,
) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@localhost", &mut arena)?;
    let alice = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob = AccountKey::try_from(bob.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice, &bob]).await?;
        let views = [(&alice, &bob, Some(alice_view)), (&bob, &alice, bob_view)];
        for (owner, contact, subscription) in views {
            let Some(subscription) = subscription else {
                continue;
            };
            repository
                .put_roster_item(
                    owner,
                    &RosterItem {
                        jid: RosterJid::from(contact),
                        name: None,
                        groups: Vec::new(),
                        subscription,
                    },
                    RosterQuota::default(),
                )
                .await?;
        }
        if alice_view.pending_out {
            repository
                .put_pending_request(
                    &bob,
                    PendingSubscription {
                        sender: RosterJid::from(&alice),
                        stanza: b"<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>"
                            .to_vec()
                            .into_boxed_slice(),
                    },
                    std::num::NonZeroUsize::MAX,
                )
                .await?;
        }
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

#[test]
fn subscription_request_reaches_an_available_contact_and_updates_the_roster() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut bob_tablet = suite.connect("bob", PASSWORD, "tablet")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob_tablet.send("<presence/>")?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' id='request' from='mallory@localhost/spy' to='bob@localhost/ignored'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    alice.send("<presence type='subscribe' id='repeat' to='bob@localhost'/>")?;
    alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;
    alice.send("<message to='bob@localhost/tablet' id='sentinel'/>")?;
    bob_tablet.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/tablet' id='sentinel'/>")?;
    request_roster(
        &mut alice,
        "pending-roster",
        "<iq xmlns='jabber:client' type='result' id='pending-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none' ask='subscribe'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_tablet.close()
}

#[test]
fn repeated_subscription_request_is_not_delivered_again() -> TestResult {
    const STORED_REQUEST: &str = "<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>";
    for (alice_view, bob_view, alice_item, bob_items) in [
        (
            subscription(SubscriptionState::None, true),
            None,
            "<item jid='bob@localhost' subscription='none' ask='subscribe'/>",
            "",
        ),
        (
            subscription(SubscriptionState::From, true),
            Some(subscription(SubscriptionState::To, false)),
            "<item jid='bob@localhost' subscription='from' ask='subscribe'/>",
            "<item jid='alice@localhost' subscription='to'/>",
        ),
    ] {
        let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
            seed_alice_and_bob(directory, alice_view, bob_view)
        })?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        let mut bob = suite.connect("bob", PASSWORD, "phone")?;
        mark_roster_version(&mut alice, "alice", 1)?;
        request_roster(
            &mut bob,
            "bob-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'>{bob_items}</query></iq>"
            ),
        )?;
        bob.send("<presence/>")?;
        bob.expect_xml(
            "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
        )?;
        bob.expect_xml(STORED_REQUEST)?;

        alice.send("<presence type='subscribe' id='repeat' to='bob@localhost'/>")?;
        alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
        bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;
        request_roster(
            &mut alice,
            "unchanged-alice-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'>{alice_item}</query></iq>"
            ),
        )?;
        request_roster(
            &mut bob,
            "unchanged-bob-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'>{bob_items}</query></iq>"
            ),
        )?;
        bob.close()?;

        let mut bob = suite.connect("bob", PASSWORD, "tablet")?;
        bob.send("<presence/>")?;
        bob.expect_xml(
            "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
        )?;
        bob.expect_xml(STORED_REQUEST)?;
        alice.send("<message to='bob@localhost/tablet' id='sentinel'/>")?;
        bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/tablet' id='sentinel'/>")?;

        alice.close()?;
        bob.close()?;
    }
    Ok(())
}

#[test]
fn subscription_approval_updates_both_rosters_and_delivers_current_presence() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut alice_tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice_tablet.send("<presence/>")?;
    alice_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/tablet' to='alice@localhost'/>",
    )?;
    bob.send("<presence><show>away</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;

    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'/>")?;
    bob.send("<presence type='subscribed' id='approval' from='mallory@localhost/spy' to='alice@localhost/desk'/>")?;
    let alice_pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_pending}'/>"))?;

    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='approval' from='bob@localhost' to='alice@localhost'/>")?;
    let alice_approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_approved}'/>"))?;
    alice_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><show>away</show></presence>")?;
    let bob_approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_approved}'/>"))?;
    bob.send("<presence id='update'><show>dnd</show><status>Busy</status></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='update' from='bob@localhost/phone' to='bob@localhost'><show>dnd</show><status>Busy</status></presence>")?;
    alice_tablet.expect_xml("<presence xmlns='jabber:client' id='update' from='bob@localhost/phone' to='alice@localhost'><show>dnd</show><status>Busy</status></presence>")?;
    bob.send("<presence type='unavailable' id='gone'><status>Bye</status></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='gone' from='bob@localhost/phone' to='bob@localhost'><status>Bye</status></presence>")?;
    alice_tablet.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='gone' from='bob@localhost/phone' to='alice@localhost'><status>Bye</status></presence>")?;
    bob.send("<presence id='again'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='again' from='bob@localhost/phone' to='bob@localhost'/>")?;
    alice_tablet.expect_xml("<presence xmlns='jabber:client' id='again' from='bob@localhost/phone' to='alice@localhost'/>")?;

    request_roster(
        &mut alice,
        "approved-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='approved-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "approved-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='approved-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;
    request_roster(
        &mut alice_tablet,
        "approved-tablet-roster",
        "<iq xmlns='jabber:client' type='result' id='approved-tablet-roster' to='alice@localhost/tablet'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;

    bob.send("<presence type='unavailable' id='final'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='final' from='bob@localhost/phone' to='bob@localhost'/>")?;
    alice_tablet.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='final' from='bob@localhost/phone' to='alice@localhost'/>")?;
    bob.close()?;
    alice.send("<message to='alice@localhost/tablet' id='sentinel'/>")?;
    alice_tablet.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/tablet' id='sentinel'/>")?;
    alice.close()?;
    alice_tablet.close()
}

#[test]
fn authorized_resources_receive_presence_and_abrupt_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    suite.create_account("bob", PASSWORD)?;
    suite.create_account("charlie", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut alice_phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    let mut bob_phone = suite.connect("bob", PASSWORD, "phone")?;
    let mut charlie = suite.connect("charlie", PASSWORD, "desk")?;

    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost'/>",
    )?;
    bob_phone.send("<presence/>")?;
    bob_phone.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost'/>",
    )?;
    bob_phone.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    charlie.send("<presence/>")?;
    charlie.expect_xml(
        "<presence xmlns='jabber:client' from='charlie@localhost/desk' to='charlie@localhost'/>",
    )?;

    alice.send("<presence id='first'><show>away</show></presence>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='first' from='alice@localhost/desk' to='alice@localhost'><show>away</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='first' from='alice@localhost/desk' to='bob@localhost'><show>away</show></presence>")?;
    bob_phone.expect_xml("<presence xmlns='jabber:client' id='first' from='alice@localhost/desk' to='bob@localhost'><show>away</show></presence>")?;
    alice.send("<message to='charlie@localhost/desk' id='sentinel'/>")?;
    charlie.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='charlie@localhost/desk' id='sentinel'/>")?;

    alice_phone.send("<presence id='second'/>")?;
    alice_phone.expect_xml("<presence xmlns='jabber:client' id='first' from='alice@localhost/desk' to='alice@localhost'><show>away</show></presence>")?;
    alice_phone.expect_xml("<presence xmlns='jabber:client' id='second' from='alice@localhost/phone' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='second' from='alice@localhost/phone' to='alice@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='second' from='alice@localhost/phone' to='bob@localhost'/>")?;
    bob_phone.expect_xml("<presence xmlns='jabber:client' id='second' from='alice@localhost/phone' to='bob@localhost'/>")?;

    drop(alice_phone);
    alice.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_phone.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    alice.send("<message to='bob@localhost/desk' id='after-close'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/desk' id='after-close'/>")?;

    charlie.close()?;
    alice.close()?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob_phone.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.close()?;
    bob_phone.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob_phone.close()
}

#[test]
fn a_subscriber_addressed_by_directed_presence_receives_one_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_mutual_subscription)?;
    suite.create_account("carol", PASSWORD)?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost'/>",
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;

    alice.send("<presence to='bob@localhost' id='direct'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='direct' from='alice@localhost/desk' to='bob@localhost'/>")?;
    alice.close()?;

    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' from='alice@localhost/desk' to='bob@localhost'/>")?;
    carol.send("<message to='bob@localhost/desk' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='carol@localhost/desk' to='bob@localhost/desk' id='sentinel'/>")?;
    bob.close()?;
    carol.close()
}

#[test]
fn a_subscriber_addressed_by_directed_presence_alone_is_told_when_it_ends() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_mutual_subscription)?;
    suite.create_account("carol", PASSWORD)?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/desk' to='bob@localhost'/>",
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<presence to='bob@localhost' id='direct'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='direct' from='alice@localhost/desk' to='bob@localhost'/>")?;
    alice.send("<presence type='unavailable' id='gone'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='gone' from='alice@localhost/desk' to='alice@localhost'/>")?;

    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' id='gone' from='alice@localhost/desk' to='bob@localhost'/>")?;
    alice.close()?;
    carol.send("<message to='bob@localhost/desk' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='carol@localhost/desk' to='bob@localhost/desk' id='sentinel'/>")?;
    bob.close()?;
    carol.close()
}

#[test]
fn a_reset_while_unavailable_presence_waits_for_its_turn_still_tells_directed_recipients()
-> TestResult {
    let suite = C2sSuite::with_extensions(
        "'roster', 'test-iq', 'test-stream-probe', 'test-session-observer'",
    )?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    suite.create_account("observer", PASSWORD)?;
    let mut observer = suite.connect("observer", PASSWORD, "watch")?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut slow = suite.connect("alice", PASSWORD, "slow")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    desk.send("<presence to='bob@localhost/desk'/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/desk'/>",
    )?;

    control(
        &mut observer,
        "<install xmlns='urn:lonewolf:test:stream-probe' jid='alice@localhost/desk'/>",
    )?;
    slow.send("<iq type='set' id='slow'><slow xmlns='urn:lonewolf:test:iq'/></iq>")?;
    control(
        &mut observer,
        "<effects-entered xmlns='urn:lonewolf:test:iq'/>",
    )?;
    desk.send("<presence type='unavailable'/>")?;
    wait_for_probe(&mut observer, "unavailable-admitted")?;
    desk.reset()?;
    for index in 0..8 {
        bob.send(&format!(
            "<message to='alice@localhost/desk' id='m{index}'/>"
        ))?;
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let reply = server_query(
            &mut observer,
            "<events xmlns='urn:lonewolf:test:sessions'/>",
        )?;
        assert_eq!(reply.children.len(), 1);
        let events = reply.child("urn:lonewolf:test:sessions", "events")?;
        let kinds = events
            .children
            .iter()
            .filter(|event| event.attribute("session") == Some("alice@localhost/desk"))
            .map(|event| event.attribute("kind").ok_or("session event has no kind"))
            .collect::<Result<Vec<_>, _>>()?;
        if kinds == ["bound", "ended"] {
            break;
        }
        assert!(["bound", "ended"].starts_with(&kinds), "{kinds:?}");
        assert!(Instant::now() < deadline, "reset not observed: {kinds:?}");
    }

    control(
        &mut observer,
        "<release-effects xmlns='urn:lonewolf:test:iq'/>",
    )?;
    slow.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='slow' to='alice@localhost/slow'/>",
    )?;
    bob.send("<iq type='get' to='localhost' id='reset-cutoff'><events xmlns='urn:lonewolf:test:sessions'/></iq>")?;
    let mut withdrawals = 0;
    let mut errors = [false; 8];
    let mut cutoff_received = false;
    for _ in 0..=9 {
        let reply = bob.receive()?;
        if reply.attribute("id") == Some("reset-cutoff") {
            reply.assert_xml("<iq xmlns='jabber:client' type='result' id='reset-cutoff' from='localhost' to='bob@localhost/desk'><events xmlns='urn:lonewolf:test:sessions'><event session='observer@localhost/watch' kind='bound'/><event session='alice@localhost/desk' kind='bound'/><event session='alice@localhost/slow' kind='bound'/><event session='bob@localhost/desk' kind='bound'/><event session='alice@localhost/desk' kind='ended'/></events></iq>")?;
            cutoff_received = true;
            break;
        }
        if reply.name == "presence" {
            reply.assert_xml("<presence xmlns='jabber:client' type='unavailable' from='alice@localhost/desk' to='bob@localhost/desk'/>")?;
            withdrawals += 1;
            assert_eq!(withdrawals, 1, "duplicate withdrawal: {reply:?}");
        } else {
            let id = reply.attribute("id").ok_or("message error has no ID")?;
            let index = ["m0", "m1", "m2", "m3", "m4", "m5", "m6", "m7"]
                .iter()
                .position(|expected| *expected == id)
                .ok_or("unexpected message error ID")?;
            assert!(!errors[index], "duplicate message error: {reply:?}");
            errors[index] = true;
            reply.assert_xml(&format!("<message xmlns='jabber:client' type='error' id='{id}' from='alice@localhost/desk' to='bob@localhost/desk'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>"))?;
        }
    }
    assert!(
        cutoff_received,
        "cutoff did not follow at most 9 preceding stanzas"
    );
    assert_eq!(withdrawals, 1, "missing withdrawal before cutoff");
    slow.close()?;
    control(
        &mut observer,
        "<remove xmlns='urn:lonewolf:test:stream-probe'/>",
    )?;
    observer.close()?;
    bob.send("</stream:stream>")?;
    bob.drain()
}

#[test]
fn disabled_roster_does_not_broadcast_stored_subscriptions() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("", seed_roster)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence id='online'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='alice@localhost'/>")?;
    alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;

    alice.close()?;
    bob.close()
}

#[test]
fn repeated_subscription_request_is_automatically_approved_without_roster_changes() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "initial-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "initial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' id='initial-request' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='initial-request' from='alice@localhost' to='bob@localhost'/>")?;
    let alice_pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_pending}'/>"))?;
    bob.send("<presence type='subscribed' id='approval' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='approval' from='bob@localhost' to='alice@localhost'/>")?;
    let alice_approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_approved}'/>"))?;
    let bob_approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_approved}'/>"))?;

    alice.send("<presence type='subscribe' id='repeat-request' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;
    request_roster(
        &mut alice,
        "unchanged-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "unchanged-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn automatic_approval_completes_an_outstanding_request() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup(
        "'roster'",
        seed_pending_request_with_existing_permission,
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "pending-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='pending-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none' ask='subscribe'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "permitted-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='permitted-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' id='repeat' to='bob@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='repeat' from='bob@localhost' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut bob,
        "unchanged-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn denied_subscription_clears_the_request_and_does_not_replay_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;

    bob.send("<presence type='unsubscribed' id='denied' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' id='denied' from='bob@localhost' to='alice@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    request_roster(
        &mut bob,
        "unchanged-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    bob.send("<presence type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    request_roster(
        &mut bob,
        "still-empty-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='still-empty-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn revoking_a_grant_sends_unavailable_before_unsubscribed_and_updates_both_rosters() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut bob_tablet = suite.connect("bob", PASSWORD, "tablet")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence><show>away</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    bob_tablet.send("<presence/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    expect_presence_pair(
        &mut alice,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><show>away</show></presence>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;

    bob.send("<presence type='unsubscribed' id='revoked' to='alice@localhost'/>")?;
    expect_presence_pair(
        &mut alice,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost' type='unavailable'/>",
    )?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' id='revoked' from='bob@localhost' to='alice@localhost'/>")?;
    let alice_revoked = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_revoked}'/>"))?;
    let bob_revoked = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_revoked}'/>"))?;
    request_roster(
        &mut alice,
        "revoked-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='revoked-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "revoked-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='revoked-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;

    bob.send("<presence type='unsubscribed' id='repeat' to='alice@localhost'/>")?;
    request_roster(
        &mut alice,
        "unchanged-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "unchanged-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.close()?;
    bob.close()?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_tablet.close()
}

#[test]
fn unsubscribe_notifies_the_contact_before_roster_push_and_unavailable_presence() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut bob_tablet = suite.connect("bob", PASSWORD, "tablet")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob_tablet,
        "bob-tablet-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-tablet-roster' to='bob@localhost/tablet'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob_tablet.send("<presence/>")?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    expect_presence_pair(
        &mut alice,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;
    let tablet_granted = expect_roster_push(
        &mut bob_tablet,
        "bob@localhost/tablet",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob_tablet.send(&format!("<iq type='result' id='{tablet_granted}'/>"))?;

    alice.send("<presence type='unsubscribe' id='stop' to='bob@localhost/phone'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' id='stop' from='alice@localhost' to='bob@localhost'/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' id='stop' from='alice@localhost' to='bob@localhost'/>")?;
    let bob_push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_push}'/>"))?;
    let tablet_push = expect_roster_push(
        &mut bob_tablet,
        "bob@localhost/tablet",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob_tablet.send(&format!("<iq type='result' id='{tablet_push}'/>"))?;
    let alice_push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_push}'/>"))?;
    expect_presence_pair(
        &mut alice,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost' type='unavailable'/>",
    )?;
    alice.send("<presence type='unsubscribe' id='repeat' to='bob@localhost'/>")?;
    request_roster(
        &mut alice,
        "unchanged-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "unchanged-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.close()?;
    bob.close()?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_tablet.close()
}

#[test]
fn unsubscribe_removes_a_pending_request_before_the_contact_comes_online() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='unsubscribe' id='withdraw' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{cleared}'/>"))?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    request_roster(
        &mut bob,
        "still-empty",
        "<iq xmlns='jabber:client' type='result' id='still-empty' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.close()?;
    bob.close()
}

#[test]
fn unsubscribe_from_a_mutual_subscription_keeps_the_reverse_grant() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;

    bob.send("<presence type='subscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='bob@localhost' to='alice@localhost'/>")?;
    let pending = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from' ask='subscribe'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='subscribed' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{approved}'/>"))?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{granted}'/>"))?;

    alice.send("<presence type='unsubscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let bob_push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='to'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_push}'/>"))?;
    let alice_push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='from'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_push}'/>"))?;
    alice.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    request_roster(
        &mut alice,
        "final-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='final-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='from'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "final-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='final-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='to'/></query></iq>",
    )?;
    alice.close()?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.close()
}

#[test]
fn unsubscribe_from_self_sends_one_final_roster_push() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='alice@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    let granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{granted}'/>"))?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;

    alice.send("<presence type='unsubscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='alice@localhost'/>")?;
    let withdrawn = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{withdrawn}'/>"))?;
    alice.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost' type='unavailable'/>")?;
    request_roster(
        &mut alice,
        "final-roster",
        "<iq xmlns='jabber:client' type='result' id='final-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.close()
}

#[test]
fn unsubscribe_updates_the_contact_roster_while_the_contact_is_offline() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;
    bob.close()?;

    alice.send("<presence type='unsubscribe' to='bob@localhost'/>")?;
    let withdrawn = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{withdrawn}'/>"))?;
    let mut bob = suite.connect("bob", PASSWORD, "tablet")?;
    request_roster(
        &mut bob,
        "final-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='final-bob-roster' to='bob@localhost/tablet'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.close()?;
    bob.close()
}

#[test]
fn deleting_a_subscriber_withdraws_its_subscription_and_later_revocation_is_a_no_op() -> TestResult
{
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;

    alice.close()?;
    suite.delete_account("alice")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let withdrawn = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{withdrawn}'/>"))?;
    bob.send("<presence type='unsubscribed' to='alice@localhost'/>")?;
    request_roster(
        &mut bob,
        "revoked-roster",
        "<iq xmlns='jabber:client' type='result' id='revoked-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    bob.close()
}

#[test]
fn self_subscription_revocation_sends_one_final_roster_push() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='alice@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    let granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{granted}'/>"))?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;

    alice.send("<presence type='unsubscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost' type='unavailable'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' from='alice@localhost' to='alice@localhost'/>")?;
    let revoked = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{revoked}'/>"))?;
    request_roster(
        &mut alice,
        "final-roster",
        "<iq xmlns='jabber:client' type='result' id='final-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.close()
}

#[test]
fn unsolicited_subscription_approval_is_kept_as_a_pre_approval() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "initial-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "initial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    bob.send("<presence type='subscribed' id='pre-approve' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' approved='true'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;
    bob.send("<presence type='subscribed' id='again' to='alice@localhost'/>")?;
    request_roster(
        &mut bob,
        "pre-approved-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='pre-approved-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none' approved='true'/></query></iq>",
    )?;
    request_roster(
        &mut alice,
        "unchanged-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn a_pre_approved_subscription_request_is_answered_on_the_contacts_behalf() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "initial-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "initial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence type='subscribed' id='pre-approve' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' approved='true'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;

    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='request' from='bob@localhost' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut bob,
        "granted-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='granted-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn unsubscribed_cancels_a_pre_approval() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "initial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.send("<presence type='subscribed' id='pre-approve' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' approved='true'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;

    bob.send("<presence type='unsubscribed' id='cancel' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;
    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'/>")?;

    alice.close()?;
    bob.close()
}

#[test]
fn subscription_approval_to_an_already_granted_contact_is_silently_ignored() -> TestResult {
    for (alice_view, bob_view, alice_item, bob_item) in [
        (
            subscription(SubscriptionState::From, false),
            subscription(SubscriptionState::To, false),
            "<item jid='bob@localhost' subscription='from'/>",
            "<item jid='alice@localhost' subscription='to'/>",
        ),
        (
            subscription(SubscriptionState::From, true),
            subscription(SubscriptionState::To, false),
            "<item jid='bob@localhost' subscription='from' ask='subscribe'/>",
            "<item jid='alice@localhost' subscription='to'/>",
        ),
        (
            subscription(SubscriptionState::Both, false),
            subscription(SubscriptionState::Both, false),
            "<item jid='bob@localhost' subscription='both'/>",
            "<item jid='alice@localhost' subscription='both'/>",
        ),
    ] {
        let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
            seed_alice_and_bob(directory, alice_view, Some(bob_view))
        })?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        let mut bob = suite.connect("bob", PASSWORD, "phone")?;
        alice.send(
            "<iq type='get' id='alice-roster'><query xmlns='jabber:iq:roster' ver=''/></iq>",
        )?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='1'>{alice_item}</query></iq>"))?;
        request_roster(
            &mut bob,
            "bob-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'>{bob_item}</query></iq>"
            ),
        )?;

        alice.send("<presence type='subscribed' id='ignored' to='bob@localhost'/>")?;
        mark_roster_version(&mut alice, "alice", 1)?;
        alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
        bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;
        request_roster(
            &mut alice,
            "unchanged-alice-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'>{alice_item}</query></iq>"
            ),
        )?;

        alice.close()?;
        bob.close()?;
    }
    Ok(())
}

#[test]
fn pre_approval_while_subscribed_or_requesting_sets_approved_without_routing() -> TestResult {
    for (alice_view, bob_view, approved_item, bob_items) in [
        (
            subscription(SubscriptionState::To, false),
            Some(subscription(SubscriptionState::From, false)),
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to' approved='true'/>",
            "<item jid='alice@localhost' subscription='from'/>",
        ),
        (
            subscription(SubscriptionState::None, true),
            None,
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe' approved='true'/>",
            "",
        ),
    ] {
        let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
            seed_alice_and_bob(directory, alice_view, bob_view)
        })?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        let mut bob = suite.connect("bob", PASSWORD, "phone")?;
        mark_roster_version(&mut alice, "alice", 1)?;
        request_roster(
            &mut bob,
            "bob-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'>{bob_items}</query></iq>"
            ),
        )?;

        alice.send("<presence type='subscribed' id='pre-approve' to='bob@localhost'/>")?;
        let push = expect_roster_push(&mut alice, "alice@localhost/desk", approved_item)?;
        alice.send(&format!("<iq type='result' id='{push}'/>"))?;
        alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
        bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;
        request_roster(
            &mut bob,
            "unchanged-bob-roster",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='unchanged-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'>{bob_items}</query></iq>"
            ),
        )?;

        alice.close()?;
        bob.close()?;
    }
    Ok(())
}

#[test]
fn unsubscribed_from_a_mutual_subscription_leaves_the_user_with_from() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_mutual_subscription)?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='both'/></query></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='both'/></query></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;

    bob.send("<presence type='unsubscribed' id='revoke' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' id='revoke' from='bob@localhost' to='alice@localhost'/>")?;
    let alice_push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='from'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_push}'/>"))?;
    let bob_push = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='to'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_push}'/>"))?;
    request_roster(
        &mut alice,
        "final-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='final-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='from'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "final-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='final-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='to'/></query></iq>",
    )?;

    alice.close()?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.close()
}

#[test]
fn denying_a_request_while_granting_presence_leaves_the_user_with_from() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
        seed_alice_and_bob(
            directory,
            subscription(SubscriptionState::From, true),
            Some(subscription(SubscriptionState::To, false)),
        )
    })?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='from' ask='subscribe'/></query></iq>",
    )?;

    bob.send("<presence type='unsubscribed' id='deny' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' id='deny' from='bob@localhost' to='alice@localhost'/>")?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='from'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut alice,
        "final-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='final-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='from'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "final-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='final-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='to'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn subscription_approval_retry_completes_an_interrupted_transition() -> TestResult {
    let suite =
        C2sSuite::with_extensions_and_setup("'roster'", seed_interrupted_subscription_approval)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "partial-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='partial-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "partial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='partial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    bob.send("<presence type='subscribed' id='retry' to='alice@localhost'/>")?;
    let bob_approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_approved}'/>"))?;

    request_roster(
        &mut alice,
        "unchanged-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "completed-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='completed-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn crossed_subscription_approvals_create_a_mutual_subscription() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut alice,
        "initial-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "initial-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.send("<presence type='subscribe' id='alice-request' to='bob@localhost'/>")?;
    let alice_pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_pending}'/>"))?;
    bob.send("<presence type='subscribe' id='bob-request' to='alice@localhost'/>")?;
    let bob_pending = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_pending}'/>"))?;

    bob.send("<presence type='subscribed' id='alice-approved' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='alice-approved' from='bob@localhost' to='alice@localhost'/>")?;
    let alice_to = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_to}'/>"))?;
    let bob_from = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from' ask='subscribe'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_from}'/>"))?;

    alice.send("<presence type='subscribed' id='bob-approved' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribed' id='bob-approved' from='alice@localhost' to='bob@localhost'/>")?;
    let bob_both = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{bob_both}'/>"))?;
    let alice_both = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_both}'/>"))?;

    request_roster(
        &mut alice,
        "mutual-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='mutual-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='both'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "mutual-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='mutual-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='both'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn subscription_request_is_delivered_when_an_offline_contact_becomes_available() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence type='subscribe' id='offline' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='offline' from='alice@localhost' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;

    bob.send("<presence><show>away</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    let mut bob_tablet = suite.connect("bob", PASSWORD, "tablet")?;
    bob_tablet.send("<presence/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='offline' from='alice@localhost' to='bob@localhost'><nick xmlns='http://jabber.org/protocol/nick'>Alice</nick></presence>")?;

    alice.close()?;
    bob.close()?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_tablet.close()
}

#[test]
fn all_stored_subscription_requests_are_replayed_beyond_the_resource_mailbox_capacity() -> TestResult
{
    let suite = C2sSuite::with_hosts_and_setup(
        &format!(
            "[hosts.localhost]\nextensions = ['roster']\n[hosts.localhost.roster]\nmax_pending_subscription_requests = {PENDING_SUBSCRIPTIONS}"
        ),
        seed_pending_subscriptions,
    )?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    for index in 0..PENDING_SUBSCRIPTIONS {
        bob.expect_xml(&format!(
            "<presence xmlns='jabber:client' type='subscribe' id='pending-{index:04}' from='sender{index:04}@localhost' to='bob@localhost'/>",
        ))?;
    }

    bob.close()
}

#[test]
fn subscription_request_to_a_missing_account_returns_an_error_without_mutating_the_roster()
-> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<presence type='subscribe' id='missing' to='bob@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='error' id='missing' from='bob@localhost' to='alice@localhost/desk'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></presence>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn subscription_request_rejected_by_the_recipient_host_does_not_mutate_the_roster() -> TestResult {
    let suite = C2sSuite::with_hosts(
        r#"
[hosts.localhost]
extensions = ["roster"]
[hosts."other.localhost"]
extensions = []
[hosts."other.localhost".tls]
certificate_chain_path = "certificate.pem"
private_key_path = "private-key.pem"
"#,
    )?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account_jid("bob@other.localhost", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<presence type='subscribe' id='disabled' to='bob@other.localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='error' id='disabled' from='bob@other.localhost' to='alice@localhost/desk'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></presence>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn remote_subscriptions_preserve_the_roster_and_version() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let seeded = "<item jid='bob@localhost' name='Bob Smith' subscription='both' ask='subscribe' approved='true'><group>Friends</group><group>Work</group></item>";
    let mut version = 1;
    let mut remote_item = String::new();
    alice.send("<iq type='get' id='before'><query xmlns='jabber:iq:roster' ver=''/></iq>")?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='before' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='1'>{seeded}</query></iq>"))?;
    for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
        for target in [
            "bob@remote.example",
            "bob@remote.example/phone",
            "remote.example",
            "remote.example/phone",
        ] {
            alice.send(&format!("<presence type='{kind}' from='mallory@localhost/spy' to='{target}' id='remote'><nick xmlns='http://jabber.org/protocol/nick'>Robert</nick></presence>"))?;
            if target == "bob@remote.example" && matches!(kind, "subscribed" | "unsubscribed") {
                version += 1;
                let approval = if kind == "subscribed" {
                    " approved='true'"
                } else {
                    ""
                };
                remote_item = format!("<item jid='{target}' subscription='none'{approval}/>");
                let push = expect_roster_push(
                    &mut alice,
                    "alice@localhost/desk",
                    &format!(
                        "<item xmlns='jabber:iq:roster' jid='{target}' subscription='none'{approval}/>"
                    ),
                )?;
                alice.send(&format!("<iq type='result' id='{push}'/>"))?;
            } else {
                alice.expect_xml(&format!("<presence xmlns='jabber:client' type='error' id='remote' from='{target}' to='alice@localhost/desk'><nick xmlns='http://jabber.org/protocol/nick'>Robert</nick><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></presence>"))?;
            }
            alice.send(
                "<iq type='get' id='unchanged'><query xmlns='jabber:iq:roster' ver=''/></iq>",
            )?;
            alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='unchanged' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='{version}'>{seeded}{remote_item}</query></iq>"))?;
        }
    }
    alice.close()
}

#[test]
fn remote_subscriptions_return_errors_with_the_sender_roster_disabled() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
        for target in [
            "bob@remote.example",
            "bob@remote.example/phone",
            "remote.example",
            "remote.example/phone",
        ] {
            alice.send(&format!("<presence type='{kind}' from='mallory@localhost/spy' to='{target}' id='remote'><nick xmlns='http://jabber.org/protocol/nick'>Robert</nick></presence>"))?;
            alice.expect_xml(&format!("<presence xmlns='jabber:client' type='error' id='remote' from='{target}' to='alice@localhost/desk'><nick xmlns='http://jabber.org/protocol/nick'>Robert</nick><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></presence>"))?;
        }
        alice.send(&format!(
            "<presence type='{kind}' to='bob@localhost/phone' id='local'/>"
        ))?;
    }
    alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;
    bob.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost/desk' id='sentinel'/>")?;
    alice.close()?;
    bob.close()
}

#[test]
fn remote_subscription_policy_denials_precede_routing_with_and_without_roster() -> TestResult {
    for extensions in ["'test-policy'", "'roster', 'test-policy'"] {
        let suite = C2sSuite::with_extensions(extensions)?;
        suite.create_account("alice", PASSWORD)?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
            alice.send(&format!(
                "<presence type='{kind}' to='blocked@remote.example/phone' id='denied'/>"
            ))?;
        }
        alice.send("<iq type='set' to='localhost' id='off'><toggle xmlns='urn:lonewolf:test:policy' enabled='false'/></iq>")?;
        alice.expect_xml("<iq xmlns='jabber:client' from='localhost' to='alice@localhost/desk' type='result' id='off'/>")?;
        for kind in ["subscribe", "subscribed", "unsubscribe", "unsubscribed"] {
            alice.send(&format!(
                "<presence type='{kind}' to='blocked@remote.example/phone' id='allowed'/>"
            ))?;
            alice.expect_xml("<presence xmlns='jabber:client' type='error' id='allowed' from='blocked@remote.example/phone' to='alice@localhost/desk'><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></presence>")?;
        }
        alice.close()?;
    }
    Ok(())
}

#[test]
fn enabled_roster_returns_an_empty_roster() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='get' id='roster'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>")?;

    alice.close()
}

#[test]
fn roster_get_with_an_item_returns_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='get' id='invalid-roster'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='invalid-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;

    alice.close()
}

#[test]
fn roster_get_returns_stored_items() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='get' id='stored-roster'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='stored-roster' to='alice@localhost/desk'>
            <query xmlns='jabber:iq:roster'>
                <item jid='bob@localhost' name='Bob Smith' subscription='both' ask='subscribe' approved='true'>
                    <group>Friends</group>
                    <group>Work</group>
                </item>
            </query>
        </iq>",
    )?;

    alice.close()
}

#[test]
fn roster_features_are_advertised_only_where_the_roster_is_enabled() -> TestResult {
    let with_roster = C2sSuite::with_extensions("'roster'")?;
    with_roster.create_account("alice", PASSWORD)?;
    let (mut client, features) =
        Client::authenticated_with_features(&with_roster, "alice", PASSWORD)?;
    features.child("urn:xmpp:features:rosterver", "ver")?;
    features.child("urn:xmpp:features:pre-approval", "sub")?;
    assert_eq!(features.children.len(), 3);
    client.close()?;
    drop(with_roster);

    let without_roster = C2sSuite::with_extensions("")?;
    without_roster.create_account("alice", PASSWORD)?;
    let (mut client, features) =
        Client::authenticated_with_features(&without_roster, "alice", PASSWORD)?;
    assert_eq!(features.children.len(), 1);
    client.close()
}

#[test]
fn versioned_roster_get_returns_nothing_when_the_client_holds_the_current_version() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let stored = "<query xmlns='jabber:iq:roster' ver='1'><item jid='bob@localhost' name='Bob Smith' subscription='both' ask='subscribe' approved='true'><group>Friends</group><group>Work</group></item></query>";

    alice.send("<iq type='get' id='initial'><query xmlns='jabber:iq:roster' ver=''/></iq>")?;
    alice.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='initial' to='alice@localhost/desk'>{stored}</iq>"
    ))?;
    alice.send("<iq type='get' id='cached'><query xmlns='jabber:iq:roster' ver='1'/></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='cached' to='alice@localhost/desk'/>",
    )?;
    for unknown in ["abc", "7"] {
        alice.send(&format!(
            "<iq type='get' id='unknown'><query xmlns='jabber:iq:roster' ver='{unknown}'/></iq>"
        ))?;
        alice.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='unknown' to='alice@localhost/desk'>{stored}</iq>"
        ))?;
    }
    alice.close()
}

#[test]
fn versioned_roster_get_with_a_stale_version_returns_the_full_roster() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    request_roster(
        &mut phone,
        "phone-roster",
        "<iq xmlns='jabber:client' type='result' id='phone-roster' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    desk.send("<iq type='get' id='desk-roster'><query xmlns='jabber:iq:roster' ver=''/></iq>")?;
    desk.expect_xml("<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='0'/></iq>")?;
    for contact in ["bob", "carol"] {
        desk.send(&format!(
            "<iq type='set' id='add-{contact}'><query xmlns='jabber:iq:roster'><item jid='{contact}@localhost'/></query></iq>"
        ))?;
        desk.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='add-{contact}' to='alice@localhost/desk'/>"
        ))?;
        let item = format!(
            "<item xmlns='jabber:iq:roster' jid='{contact}@localhost' subscription='none'/>"
        );
        let desk_push = expect_roster_push(&mut desk, "alice@localhost/desk", &item)?;
        let phone_push = expect_roster_push(&mut phone, "alice@localhost/phone", &item)?;
        desk.send(&format!("<iq type='result' id='{desk_push}'/>"))?;
        phone.send(&format!("<iq type='result' id='{phone_push}'/>"))?;
    }

    desk.send("<iq type='get' id='since-1'><query xmlns='jabber:iq:roster' ver='1'/></iq>")?;
    desk.expect_xml("<iq xmlns='jabber:client' type='result' id='since-1' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='2'><item jid='bob@localhost' subscription='none'/><item jid='carol@localhost' subscription='none'/></query></iq>")?;

    request_roster(
        &mut phone,
        "phone-after",
        "<iq xmlns='jabber:client' type='result' id='phone-after' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/><item jid='carol@localhost' subscription='none'/></query></iq>",
    )?;
    desk.close()?;
    phone.close()
}

#[test]
fn versioned_roster_get_returns_a_roster_larger_than_a_mailbox_whole() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_many_contacts)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    desk.send("<iq type='get' id='since-0'><query xmlns='jabber:iq:roster' ver='0'/></iq>")?;
    let result = desk.receive()?;
    assert_eq!(result.attribute("id"), Some("since-0"), "{result:?}");
    let query = result.child(ROSTER_NAMESPACE, "query")?;
    assert_eq!(query.attribute("ver"), Some("70"), "{result:?}");
    assert_eq!(query.children.len(), 70, "{result:?}");
    desk.send("<iq type='get' id='since-70'><query xmlns='jabber:iq:roster' ver='70'/></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='since-70' to='alice@localhost/desk'/>",
    )?;
    desk.close()
}

#[test]
fn versioned_roster_get_preceded_by_queued_pushes_returns_the_full_roster() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster', 'test-iq', 'test-stream-probe'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("observer", PASSWORD)?;
    let mut observer = suite.connect("observer", PASSWORD, "watch")?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut slow = suite.connect("alice", PASSWORD, "slow")?;
    let mut one = suite.connect("alice", PASSWORD, "one")?;
    let mut two = suite.connect("alice", PASSWORD, "two")?;
    request_roster(
        &mut desk,
        "desk-roster",
        "<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    control(
        &mut observer,
        "<install xmlns='urn:lonewolf:test:stream-probe' jid='alice@localhost/desk'/>",
    )?;
    slow.send("<iq type='set' id='slow'><slow xmlns='urn:lonewolf:test:iq'/></iq>")?;
    let marker = desk.receive()?;
    assert_eq!(marker.attribute("id"), Some("slow"), "{marker:?}");
    control(
        &mut observer,
        "<effects-entered xmlns='urn:lonewolf:test:iq'/>",
    )?;
    one.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    two.send("<iq type='set' id='add-carol'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query></iq>")?;
    wait_for_roster_version(&mut observer, 2)?;
    desk.send("<iq type='get' id='since-0'><query xmlns='jabber:iq:roster' ver='0'/></iq>")?;

    wait_for_probe(&mut observer, "iq-get-admitted")?;
    control(
        &mut observer,
        "<release-effects xmlns='urn:lonewolf:test:iq'/>",
    )?;

    let first = receive_versioned_push(&mut desk, 1)?;
    let second = receive_versioned_push(&mut desk, 2)?;
    let mut contacts = [first.as_str(), second.as_str()];
    contacts.sort_unstable();
    assert_eq!(contacts, ["bob@localhost", "carol@localhost"]);
    desk.expect_xml("<iq xmlns='jabber:client' type='result' id='since-0' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='2'><item jid='bob@localhost' subscription='none'/><item jid='carol@localhost' subscription='none'/></query></iq>")?;
    desk.send("<iq type='get' id='since-2'><query xmlns='jabber:iq:roster' ver='2'/></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='since-2' to='alice@localhost/desk'/>",
    )?;
    one.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-bob' to='alice@localhost/one'/>",
    )?;
    two.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-carol' to='alice@localhost/two'/>",
    )?;
    slow.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='slow' to='alice@localhost/slow'/>",
    )?;
    control(
        &mut observer,
        "<remove xmlns='urn:lonewolf:test:stream-probe'/>",
    )?;
    observer.close()?;
    desk.close()?;
    one.close()?;
    two.close()?;
    slow.close()
}

#[test]
fn a_rejected_roster_get_still_delivers_the_pushes_queued_before_it() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster', 'test-iq', 'test-stream-probe'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("observer", PASSWORD)?;
    let mut observer = suite.connect("observer", PASSWORD, "watch")?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut slow = suite.connect("alice", PASSWORD, "slow")?;
    let mut one = suite.connect("alice", PASSWORD, "one")?;
    let mut two = suite.connect("alice", PASSWORD, "two")?;
    request_roster(
        &mut desk,
        "desk-roster",
        "<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    control(
        &mut observer,
        "<install xmlns='urn:lonewolf:test:stream-probe' jid='alice@localhost/desk'/>",
    )?;
    slow.send("<iq type='set' id='slow'><slow xmlns='urn:lonewolf:test:iq'/></iq>")?;
    let marker = desk.receive()?;
    assert_eq!(marker.attribute("id"), Some("slow"), "{marker:?}");
    control(
        &mut observer,
        "<effects-entered xmlns='urn:lonewolf:test:iq'/>",
    )?;
    one.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    two.send("<iq type='set' id='add-carol'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query></iq>")?;
    wait_for_roster_version(&mut observer, 2)?;
    desk.send("<iq type='get' id='invalid'><query xmlns='jabber:iq:roster' ver='0'><item jid='bob@localhost'/></query></iq>")?;

    wait_for_probe(&mut observer, "iq-get-admitted")?;
    control(
        &mut observer,
        "<release-effects xmlns='urn:lonewolf:test:iq'/>",
    )?;

    let first = receive_versioned_push(&mut desk, 1)?;
    let second = receive_versioned_push(&mut desk, 2)?;
    let mut contacts = [first.as_str(), second.as_str()];
    contacts.sort_unstable();
    assert_eq!(contacts, ["bob@localhost", "carol@localhost"]);
    desk.expect_xml("<iq xmlns='jabber:client' type='error' id='invalid' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='0'><item jid='bob@localhost'/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;
    desk.send("<iq type='get' id='since-2'><query xmlns='jabber:iq:roster' ver='2'/></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='since-2' to='alice@localhost/desk'/>",
    )?;
    one.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-bob' to='alice@localhost/one'/>",
    )?;
    two.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-carol' to='alice@localhost/two'/>",
    )?;
    slow.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='slow' to='alice@localhost/slow'/>",
    )?;
    control(
        &mut observer,
        "<remove xmlns='urn:lonewolf:test:stream-probe'/>",
    )?;
    observer.close()?;
    desk.close()?;
    one.close()?;
    two.close()?;
    slow.close()
}

#[test]
fn versioned_roster_get_behind_a_removal_returns_the_full_roster() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    desk.send("<iq type='get' id='desk-roster'><query xmlns='jabber:iq:roster' ver=''/></iq>")?;
    desk.expect_xml("<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='0'/></iq>")?;
    for contact in ["bob", "carol"] {
        desk.send(&format!(
            "<iq type='set' id='add-{contact}'><query xmlns='jabber:iq:roster'><item jid='{contact}@localhost'/></query></iq>"
        ))?;
        desk.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='add-{contact}' to='alice@localhost/desk'/>"
        ))?;
        let push = expect_roster_push(
            &mut desk,
            "alice@localhost/desk",
            &format!(
                "<item xmlns='jabber:iq:roster' jid='{contact}@localhost' subscription='none'/>"
            ),
        )?;
        desk.send(&format!("<iq type='result' id='{push}'/>"))?;
    }
    desk.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    desk.expect_xml("<iq xmlns='jabber:client' type='set' id='roster-3' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='3'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    desk.send("<iq type='result' id='roster-3'/>")?;

    desk.send("<iq type='get' id='since-2'><query xmlns='jabber:iq:roster' ver='2'/></iq>")?;
    desk.expect_xml("<iq xmlns='jabber:client' type='result' id='since-2' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='3'><item jid='carol@localhost' subscription='none'/></query></iq>")?;
    desk.send("<iq type='get' id='since-3'><query xmlns='jabber:iq:roster' ver='3'/></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='since-3' to='alice@localhost/desk'/>",
    )?;
    desk.close()
}

#[test]
fn roster_get_for_a_missing_account_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<iq type='get' id='missing-roster' to='missing@localhost'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='missing-roster' from='missing@localhost' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>")?;
    alice.send("<message to='alice@localhost/desk' id='processed'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='processed'/>")?;
    alice.close()
}

#[test]
fn roster_set_for_a_missing_account_returns_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send("<iq type='set' id='missing-roster' to='missing@localhost'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='missing-roster' from='missing@localhost' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>")?;
    alice.send("<message to='alice@localhost/desk' id='processed'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='processed'/>")?;
    alice.close()
}

#[test]
fn roster_get_for_another_account_returns_forbidden() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send(
        "<iq type='get' id='other-roster' to='bob@localhost'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='other-roster' from='bob@localhost' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/><error type='auth'><forbidden xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>You do not have permission to perform this operation.</text></error></iq>")?;

    alice.close()
}

#[test]
fn roster_set_adds_an_item_and_pushes_it_to_interested_resources() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;

    request_roster(
        &mut desk,
        "desk-roster",
        "<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut phone,
        "phone-roster",
        "<iq xmlns='jabber:client' type='result' id='phone-roster' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    desk.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob Smith'><group>Friends</group><group>Work</group></item></query></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-bob' to='alice@localhost/desk'/>",
    )?;
    let item = "<item xmlns='jabber:iq:roster' jid='bob@localhost' name='Bob Smith' subscription='none'><group>Friends</group><group>Work</group></item>";
    let desk_push = expect_roster_push(&mut desk, "alice@localhost/desk", item)?;
    let phone_push = expect_roster_push(&mut phone, "alice@localhost/phone", item)?;
    desk.send(&format!("<iq type='result' id='{desk_push}'/>"))?;
    phone.send(&format!("<iq type='result' id='{phone_push}'/>"))?;

    request_roster(
        &mut tablet,
        "tablet-roster",
        "<iq xmlns='jabber:client' type='result' id='tablet-roster' to='alice@localhost/tablet'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob Smith' subscription='none'><group>Friends</group><group>Work</group></item></query></iq>",
    )?;

    desk.close()?;
    phone.close()?;
    tablet.close()
}

#[test]
fn roster_set_from_a_reset_connection_still_pushes_to_interested_resources() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    request_roster(
        &mut phone,
        "phone-roster",
        "<iq xmlns='jabber:client' type='result' id='phone-roster' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    desk.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    desk.reset()?;

    let item = "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>";
    let push = expect_roster_push(&mut phone, "alice@localhost/phone", item)?;
    phone.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut phone,
        "phone-roster-after",
        "<iq xmlns='jabber:client' type='result' id='phone-roster-after' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    phone.close()
}

#[test]
fn a_request_waiting_for_its_turn_keeps_receiving_deliveries() -> TestResult {
    let suite = C2sSuite::with_extensions_limits_and_setup(
        "'roster', 'test-iq'",
        "incoming_stanzas_per_connection = { per_second = 100_000, burst = 100_000 }",
        seed_mutual_subscription,
    )?;
    suite.create_account("observer", PASSWORD)?;
    let mut observer = suite.connect("observer", PASSWORD, "watch")?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let roster =
        "<query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='both'/></query>";
    request_roster(
        &mut phone,
        "phone-roster",
        &format!(
            "<iq xmlns='jabber:client' type='result' id='phone-roster' to='alice@localhost/phone'>{roster}</iq>"
        ),
    )?;
    request_roster(
        &mut tablet,
        "tablet-roster",
        &format!(
            "<iq xmlns='jabber:client' type='result' id='tablet-roster' to='alice@localhost/tablet'>{roster}</iq>"
        ),
    )?;
    tablet.send("<presence/>")?;
    tablet.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/tablet' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    expect_presence_pair(
        &mut bob,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
        "<presence xmlns='jabber:client' from='alice@localhost/tablet' to='bob@localhost'/>",
    )?;
    tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;

    desk.send("<iq type='set' id='slow'><slow xmlns='urn:lonewolf:test:iq'/></iq>")?;
    for interested in [&mut phone, &mut tablet] {
        let marker = interested.receive()?;
        assert_eq!(marker.attribute("id"), Some("slow"), "{marker:?}");
    }

    control(
        &mut observer,
        "<effects-entered xmlns='urn:lonewolf:test:iq'/>",
    )?;
    tablet.send("<iq type='set' id='add-carol'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query></iq>")?;
    wait_for_roster_version(&mut observer, 2)?;
    for index in 0..1200 {
        bob.send(&format!(
            "<presence><priority>{}</priority></presence>",
            index % 128
        ))
        .map_err(|error| format!("presence update {index}: {error}"))?;
        tablet.expect_xml(&format!(
            "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><priority>{}</priority></presence>",
            index % 128
        ))
        .map_err(|error| format!("tablet delivery {index}: {error}"))?;
        bob.expect_xml(&format!(
            "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><priority>{}</priority></presence>",
            index % 128
        ))
        .map_err(|error| format!("sender echo {index}: {error}"))?;
    }

    control(
        &mut observer,
        "<release-effects xmlns='urn:lonewolf:test:iq'/>",
    )?;
    tablet.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-carol' to='alice@localhost/tablet'/>",
    )?;
    let item = "<item xmlns='jabber:iq:roster' jid='carol@localhost' subscription='none'/>";
    let tablet_push = expect_roster_push(&mut tablet, "alice@localhost/tablet", item)?;
    let phone_push = expect_roster_push(&mut phone, "alice@localhost/phone", item)?;
    tablet.send(&format!("<iq type='result' id='{tablet_push}'/>"))?;
    phone.send(&format!("<iq type='result' id='{phone_push}'/>"))?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='slow' to='alice@localhost/desk'/>",
    )?;
    observer.close()?;
    desk.close()?;
    phone.close()?;
    tablet.close()
}

#[test]
fn a_client_that_stops_reading_does_not_hold_up_account_deletion() -> TestResult {
    let suite =
        C2sSuite::with_extensions_and_setup("'roster', 'test-stream-probe'", seed_large_roster)?;
    suite.create_account("observer", PASSWORD)?;
    let mut observer = suite.connect("observer", PASSWORD, "watch")?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    control(
        &mut observer,
        "<install xmlns='urn:lonewolf:test:stream-probe' jid='alice@localhost/desk'/>",
    )?;
    control(
        &mut observer,
        "<hold-write xmlns='urn:lonewolf:test:stream-probe'/>",
    )?;
    for index in 0..256 {
        desk.send(&format!(
            "<iq type='get' id='get-{index}'><query xmlns='{ROSTER_NAMESPACE}'/></iq>"
        ))?;
    }
    wait_for_probe(&mut observer, "write-held")?;

    suite.delete_account("alice")?;
    wait_for_probe(&mut observer, "write-cancelled")?;
    control(
        &mut observer,
        "<remove xmlns='urn:lonewolf:test:stream-probe'/>",
    )?;
    observer.close()?;
    phone.expect_stream_error("not-authorized")?;
    desk.drain()
}

#[test]
fn roster_set_updates_editable_fields_and_preserves_subscription_state() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob Smith' subscription='both' ask='subscribe' approved='true'><group>Friends</group><group>Work</group></item></query></iq>",
    )?;
    alice.send("<iq type='set' id='update-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Robert' subscription='from'><group>Family</group></item></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='update-bob' to='alice@localhost/desk'/>",
    )?;
    let item = "<item xmlns='jabber:iq:roster' jid='bob@localhost' name='Robert' subscription='both' ask='subscribe' approved='true'><group>Family</group></item>";
    let push = expect_roster_push(&mut alice, "alice@localhost/desk", item)?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut alice,
        "updated-roster",
        "<iq xmlns='jabber:client' type='result' id='updated-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Robert' subscription='both' ask='subscribe' approved='true'><group>Family</group></item></query></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_clears_the_name_and_all_groups() -> TestResult {
    // RFC 6121 §§2.1.2.6 and 2.4.1 define how omitted fields clear existing roster data.
    for (id, update, expected_name, expected_groups) in [
        (
            "omitted-name",
            "<item jid='bob@localhost'><group>Work</group></item>",
            "",
            &["Work"][..],
        ),
        ("empty-name", "<item jid='bob@localhost' name=''/>", "", &[]),
        (
            "no-groups",
            "<item jid='bob@localhost' name='Bob Smith'/>",
            "Bob Smith",
            &[],
        ),
    ] {
        let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
        let mut desk = suite.connect("alice", PASSWORD, "desk")?;
        let mut phone = suite.connect("alice", PASSWORD, "phone")?;
        request_roster(
            &mut phone,
            "before",
            "<iq xmlns='jabber:client' type='result' id='before' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob Smith' subscription='both' ask='subscribe' approved='true'><group>Friends</group><group>Work</group></item></query></iq>",
        )?;

        desk.send(&format!(
            "<iq type='set' id='{id}'><query xmlns='{ROSTER_NAMESPACE}'>{update}</query></iq>"
        ))?;
        desk.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='{id}' to='alice@localhost/desk'/>"
        ))?;
        let push = phone.receive()?;
        push.assert_name("jabber:client", "iq");
        assert_eq!(push.attribute("type"), Some("set"));
        assert_eq!(push.attribute("to"), Some("alice@localhost/phone"));
        let push_id = push.attribute("id").ok_or("roster push has no ID")?;
        phone.send(&format!("<iq type='result' id='{push_id}'/>"))?;

        desk.send(&format!(
            "<iq type='get' id='after'><query xmlns='{ROSTER_NAMESPACE}'/></iq>"
        ))?;
        let roster = desk.receive()?;
        roster.assert_name("jabber:client", "iq");
        assert_eq!(roster.attribute("type"), Some("result"));
        assert_eq!(roster.attribute("id"), Some("after"));
        for reply in [&push, &roster] {
            let query = reply.child(ROSTER_NAMESPACE, "query")?;
            assert_eq!(query.children.len(), 1, "{id}: {query:?}");
            let item = query.child(ROSTER_NAMESPACE, "item")?;
            assert_eq!(item.attribute("jid"), Some("bob@localhost"));
            assert_eq!(
                item.attribute("name").unwrap_or_default(),
                expected_name,
                "{id}"
            );
            let groups = item
                .children
                .iter()
                .filter(|child| child.namespace == ROSTER_NAMESPACE && child.name == "group")
                .map(|group| group.text.as_str());
            assert!(groups.eq(expected_groups.iter().copied()), "{id}: {item:?}");
            assert_eq!(item.attribute("subscription"), Some("both"));
            assert_eq!(item.attribute("ask"), Some("subscribe"));
            assert_eq!(item.attribute("approved"), Some("true"));
        }
        desk.close()?;
        phone.close()?;
    }
    Ok(())
}

#[test]
fn roster_set_with_multiple_items_returns_bad_request_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<iq type='set' id='multiple-items'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/><item jid='carol@localhost'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='multiple-items' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/><item jid='carol@localhost'/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_with_duplicate_groups_returns_bad_request_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<iq type='set' id='duplicate-groups'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'><group>Friends</group><group>Friends</group></item></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='duplicate-groups' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'><group>Friends</group><group>Friends</group></item></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_with_an_empty_group_returns_not_acceptable_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<iq type='set' id='empty-group'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'><group/></item></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='empty-group' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'><group/></item></query><error type='modify'><not-acceptable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>A request value exceeds an allowed limit or has an unsupported format.</text></error></iq>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_with_an_oversized_name_returns_not_acceptable_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let name = "n".repeat(1024);

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send(&format!("<iq type='set' id='long-name'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='{name}'><group>Friends</group></item></query></iq>"))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='long-name' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='{name}'><group>Friends</group></item></query><error type='modify'><not-acceptable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>A roster contact name can have at most 1023 bytes. Shorten the contact name.</text></error></iq>"))?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_with_an_oversized_group_returns_not_acceptable_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let group = "g".repeat(1024);

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send(&format!("<iq type='set' id='long-group'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob'><group>Friends</group><group>{group}</group></item></query></iq>"))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='long-group' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob'><group>Friends</group><group>{group}</group></item></query><error type='modify'><not-acceptable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>A roster group name can have at most 1023 bytes. Shorten the group name.</text></error></iq>"))?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

#[test]
fn roster_set_with_a_name_and_group_at_the_size_limit_is_accepted() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let name = "n".repeat(1023);
    let group = "g".repeat(1023);

    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send(&format!("<iq type='set' id='limit-item'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='{name}'><group>{group}</group></item></query></iq>"))?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='limit-item' to='alice@localhost/desk'/>",
    )?;
    let push = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        &format!(
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' name='{name}' subscription='none'><group>{group}</group></item>"
        ),
    )?;
    alice.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut alice,
        "stored-roster",
        &format!(
            "<iq xmlns='jabber:client' type='result' id='stored-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='{name}' subscription='none'><group>{group}</group></item></query></iq>"
        ),
    )?;

    alice.close()
}

#[test]
fn roster_set_for_another_account_returns_forbidden_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    request_roster(
        &mut bob,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<iq type='set' id='other-roster' to='bob@localhost'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='other-roster' from='bob@localhost' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='carol@localhost'/></query><error type='auth'><forbidden xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>You do not have permission to perform this operation.</text></error></iq>")?;
    request_roster(
        &mut bob,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn roster_set_without_an_item_returns_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='missing-item'><query xmlns='jabber:iq:roster'/></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='missing-item' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;

    alice.close()
}

#[test]
fn roster_set_without_an_item_jid_returns_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='missing-jid'><query xmlns='jabber:iq:roster'><item name='Bob'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='missing-jid' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item name='Bob'/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;

    alice.close()
}

#[test]
fn roster_set_with_a_full_jid_returns_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='full-jid'><query xmlns='jabber:iq:roster'><item jid='bob@localhost/phone'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='full-jid' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost/phone'/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>")?;

    alice.close()
}

#[test]
fn roster_set_with_an_ipv6_zone_returns_bad_request_without_mutating() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='pure-ipv6'><query xmlns='jabber:iq:roster'><item jid='bob@[FE80::1]'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='pure-ipv6' to='alice@localhost/desk'/>",
    )?;
    request_roster(
        &mut alice,
        "initial-roster",
        "<iq xmlns='jabber:client' type='result' id='initial-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@[fe80::1]' subscription='none'/></query></iq>",
    )?;

    for domain in ["[fe80::1%eth0]", "[fe80::1%25eth0]", "[fe80::1%25eth%32]"] {
        for fields in ["name='Scoped'", "subscription='remove'"] {
            alice.send(&format!("<iq type='set' id='scoped'><query xmlns='jabber:iq:roster'><item jid='bob@{domain}' {fields}/></query></iq>"))?;
            alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' id='scoped' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@{domain}' {fields}/></query><error type='modify'><bad-request xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The request has an invalid structure or value. Check the request format.</text></error></iq>"))?;
            request_roster(
                &mut alice,
                "unchanged-roster",
                "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@[fe80::1]' subscription='none'/></query></iq>",
            )?;
        }
    }
    alice.close()
}

#[test]
fn roster_set_does_not_push_to_an_uninterested_initiating_resource() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-bob' to='alice@localhost/desk'/>",
    )?;
    request_roster(
        &mut alice,
        "stored-roster",
        "<iq xmlns='jabber:client' type='result' id='stored-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;

    alice.close()
}

fn expect_presence_pair(client: &mut Client, phone: &str, tablet: &str) -> TestResult {
    let first = client.receive()?;
    let second = client.receive()?;
    let (from_phone, from_tablet) = if first.attribute("from") == Some("bob@localhost/phone") {
        (&first, &second)
    } else {
        (&second, &first)
    };
    from_phone.assert_xml(phone)?;
    from_tablet.assert_xml(tablet)
}

fn subscribe_alice_to_bob(
    alice: &mut Client,
    bob: &mut Client,
    others: &mut [&mut Client],
) -> TestResult {
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    for other in others.iter_mut() {
        other.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    }
    let pending = expect_roster_push(
        alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    let granted = expect_roster_push(
        bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))
}

#[test]
fn initial_presence_delivers_the_presence_of_granted_contacts() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    suite.create_account("charlie", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut bob_tablet = suite.connect("bob", PASSWORD, "tablet")?;
    let mut charlie = suite.connect("charlie", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut charlie,
        "charlie-roster",
        "<iq xmlns='jabber:client' type='result' id='charlie-roster' to='charlie@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence><show>away</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    bob_tablet.send("<presence/>")?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><show>away</show></presence>")?;
    bob_tablet.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='bob@localhost'/>",
    )?;
    charlie.send("<presence/>")?;
    charlie.expect_xml(
        "<presence xmlns='jabber:client' from='charlie@localhost/desk' to='charlie@localhost'/>",
    )?;

    subscribe_alice_to_bob(&mut alice, &mut bob, &mut [&mut bob_tablet])?;

    charlie.send("<presence type='subscribe' to='alice@localhost'/>")?;
    let charlie_pending = expect_roster_push(
        &mut charlie,
        "charlie@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    charlie.send(&format!("<iq type='result' id='{charlie_pending}'/>"))?;
    alice.send("<presence type='subscribed' to='charlie@localhost'/>")?;
    charlie.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='charlie@localhost'/>")?;
    let charlie_approved = expect_roster_push(
        &mut charlie,
        "charlie@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='to'/>",
    )?;
    charlie.send(&format!("<iq type='result' id='{charlie_approved}'/>"))?;
    let alice_granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='charlie@localhost' subscription='from'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{alice_granted}'/>"))?;

    alice.send("<presence id='online'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='alice@localhost'/>")?;
    expect_presence_pair(
        &mut alice,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><show>away</show></presence>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost'/>",
    )?;
    charlie.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='charlie@localhost'/>")?;
    alice.send("<message to='alice@localhost/desk' id='after-online'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='after-online'/>")?;

    alice.send("<presence id='update'><show>dnd</show></presence>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='update' from='alice@localhost/desk' to='alice@localhost'><show>dnd</show></presence>")?;
    charlie.expect_xml("<presence xmlns='jabber:client' id='update' from='alice@localhost/desk' to='charlie@localhost'><show>dnd</show></presence>")?;
    alice.send("<message to='alice@localhost/desk' id='after-update'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='after-update'/>")?;

    let mut alice_phone = suite.connect("alice", PASSWORD, "phone")?;
    alice_phone.send("<presence id='phone'/>")?;
    alice_phone.expect_xml("<presence xmlns='jabber:client' id='update' from='alice@localhost/desk' to='alice@localhost'><show>dnd</show></presence>")?;
    alice_phone.expect_xml("<presence xmlns='jabber:client' id='phone' from='alice@localhost/phone' to='alice@localhost'/>")?;
    expect_presence_pair(
        &mut alice_phone,
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><show>away</show></presence>",
        "<presence xmlns='jabber:client' from='bob@localhost/tablet' to='alice@localhost'/>",
    )?;
    alice.expect_xml("<presence xmlns='jabber:client' id='phone' from='alice@localhost/phone' to='alice@localhost'/>")?;
    charlie.expect_xml("<presence xmlns='jabber:client' id='phone' from='alice@localhost/phone' to='charlie@localhost'/>")?;

    alice.close()?;
    alice_phone.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost' type='unavailable'/>")?;
    charlie.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='charlie@localhost' type='unavailable'/>")?;
    alice_phone.close()?;
    charlie.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/phone' to='charlie@localhost' type='unavailable'/>")?;
    bob.close()?;
    bob_tablet.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost' type='unavailable'/>")?;
    bob_tablet.close()?;
    charlie.close()
}

#[test]
fn initial_presence_delivers_contact_presence_before_stored_subscription_requests() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    suite.create_account("dave", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut dave = suite.connect("dave", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence><status>Here</status></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'><status>Here</status></presence>")?;

    request_roster(
        &mut dave,
        "dave-roster",
        "<iq xmlns='jabber:client' type='result' id='dave-roster' to='dave@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    subscribe_alice_to_bob(&mut alice, &mut bob, &mut [])?;
    dave.send("<presence type='subscribe' id='stored' to='alice@localhost'/>")?;
    let stored = expect_roster_push(
        &mut dave,
        "dave@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    dave.send(&format!("<iq type='result' id='{stored}'/>"))?;

    alice.send("<presence id='online'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'><status>Here</status></presence>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='stored' from='dave@localhost' to='alice@localhost'/>")?;
    alice.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel'/>")?;

    alice.close()?;
    bob.close()?;
    dave.close()
}

#[test]
fn initial_presence_ignores_a_subscription_the_contact_never_granted() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_roster)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;

    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence id='online'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='alice@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='online' from='alice@localhost/desk' to='bob@localhost'/>")?;
    alice.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel'/>")?;

    alice.close()?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' from='alice@localhost/desk' to='bob@localhost'/>")?;
    bob.close()
}

#[test]
fn roster_removal_deletes_the_item_and_pushes_it_to_interested_resources() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    request_roster(
        &mut desk,
        "desk-roster",
        "<iq xmlns='jabber:client' type='result' id='desk-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut phone,
        "phone-roster",
        "<iq xmlns='jabber:client' type='result' id='phone-roster' to='alice@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    desk.send("<iq type='set' id='add-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' name='Bob'/></query></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='add-bob' to='alice@localhost/desk'/>",
    )?;
    let added =
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' name='Bob' subscription='none'/>";
    let desk_added = expect_roster_push(&mut desk, "alice@localhost/desk", added)?;
    let phone_added = expect_roster_push(&mut phone, "alice@localhost/phone", added)?;
    desk.send(&format!("<iq type='result' id='{desk_added}'/>"))?;
    phone.send(&format!("<iq type='result' id='{phone_added}'/>"))?;

    desk.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    desk.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>";
    let desk_removed = expect_roster_push(&mut desk, "alice@localhost/desk", removed)?;
    let phone_removed = expect_roster_push(&mut phone, "alice@localhost/phone", removed)?;
    desk.send(&format!("<iq type='result' id='{desk_removed}'/>"))?;
    phone.send(&format!("<iq type='result' id='{phone_removed}'/>"))?;
    request_roster(
        &mut tablet,
        "tablet-roster",
        "<iq xmlns='jabber:client' type='result' id='tablet-roster' to='alice@localhost/tablet'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    desk.close()?;
    phone.close()?;
    tablet.close()
}

#[test]
fn roster_removal_of_a_mutual_subscription_cancels_both_directions() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;

    bob.send("<presence type='subscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='bob@localhost' to='alice@localhost'/>")?;
    let pending = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from' ask='subscribe'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='subscribed' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{approved}'/>"))?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{granted}'/>"))?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    alice.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    request_roster(
        &mut alice,
        "empty-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='empty-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "cleared-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='cleared-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;

    alice.send("<presence id='hidden'><show>away</show></presence>")?;
    alice.expect_xml("<presence xmlns='jabber:client' id='hidden' from='alice@localhost/desk' to='alice@localhost'><show>away</show></presence>")?;
    bob.send("<presence id='hidden'><show>dnd</show></presence>")?;
    bob.expect_xml("<presence xmlns='jabber:client' id='hidden' from='bob@localhost/phone' to='bob@localhost'><show>dnd</show></presence>")?;
    alice.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel'/>")?;
    bob.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost/phone' id='sentinel'/>")?;

    alice.close()?;
    bob.close()
}

#[test]
fn roster_removal_withdraws_a_pending_subscription_request_silently() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' id='request' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='request' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    bob.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost/phone' id='sentinel'/>")?;
    bob.close()?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "bob-roster-again",
        "<iq xmlns='jabber:client' type='result' id='bob-roster-again' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.send("<message to='bob@localhost/phone' id='after-login'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost/phone' id='after-login'/>")?;
    request_roster(
        &mut alice,
        "empty-roster",
        "<iq xmlns='jabber:client' type='result' id='empty-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn roster_removal_of_a_missing_item_returns_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;

    alice.send("<iq type='set' id='missing'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' id='missing' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query><error type='cancel'><item-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested item is not available.</text></error></iq>")?;
    request_roster(
        &mut alice,
        "unchanged-roster",
        "<iq xmlns='jabber:client' type='result' id='unchanged-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

fn seed_unhosted_contact(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@unhosted.localhost", &mut arena)?;
    let alice_account = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob_account = AccountKey::try_from(bob.resolve(&arena)?)?;
    let alice_contact = RosterJid::from(alice.resolve(&arena)?);
    let bob_contact = RosterJid::from(bob.resolve(&arena)?);
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice_account, &bob_account]).await?;
        repository
            .put_roster_item(
                &alice_account,
                &RosterItem {
                    jid: bob_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::Both,
                        pending_out: false,
                        approved: false,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository
            .put_roster_item(
                &bob_account,
                &RosterItem {
                    jid: alice_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::Both,
                        pending_out: false,
                        approved: false,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

#[test]
fn roster_removal_of_a_contact_on_an_unhosted_domain_changes_only_the_owner() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", seed_unhosted_contact)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@unhosted.localhost' subscription='both'/></query></iq>",
    )?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@unhosted.localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@unhosted.localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    request_roster(
        &mut alice,
        "empty-roster",
        "<iq xmlns='jabber:client' type='result' id='empty-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;

    alice.close()
}

fn seed_one_sided_contact_subscription(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice = Jid::parse_in("alice@localhost", &mut arena)?;
    let bob = Jid::parse_in("bob@localhost", &mut arena)?;
    let alice_account = AccountKey::try_from(alice.resolve(&arena)?)?;
    let bob_account = AccountKey::try_from(bob.resolve(&arena)?)?;
    let alice_contact = RosterJid::from(alice.resolve(&arena)?);
    let bob_contact = RosterJid::from(bob.resolve(&arena)?);
    Runtime::new()?.block_on(async {
        let mut repository = storage.begin_write().await?;
        seed_accounts(&mut repository, &[&alice_account, &bob_account]).await?;
        repository
            .put_roster_item(
                &alice_account,
                &RosterItem {
                    jid: bob_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription::default(),
                },
                RosterQuota::default(),
            )
            .await?;
        repository
            .put_roster_item(
                &bob_account,
                &RosterItem {
                    jid: alice_contact.clone(),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::To,
                        pending_out: false,
                        approved: false,
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        repository.commit().await?;
        TestResult::Ok(())
    })?;
    Ok(())
}

#[test]
fn roster_removal_does_not_reveal_resources_the_owner_never_granted() -> TestResult {
    let suite =
        C2sSuite::with_extensions_and_setup("'roster'", seed_one_sided_contact_subscription)?;
    let mut alice = suite.connect("alice", PASSWORD, "private-device")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/private-device'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='to'/></query></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/private-device' to='alice@localhost'/>")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/private-device'/>")?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/private-device",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    let cleared = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    bob.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost/phone' id='sentinel'/>")?;

    alice.close()?;
    bob.close()
}

#[test]
fn roster_removal_of_an_outbound_subscription_sends_only_unsubscribe() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
        seed_alice_and_bob(
            directory,
            subscription(SubscriptionState::To, false),
            Some(subscription(SubscriptionState::From, false)),
        )
    })?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='to'/></query></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    alice.expect_xml("<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost' type='unavailable'/>")?;
    request_roster(
        &mut alice,
        "empty-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='empty-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "cleared-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='cleared-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn roster_removal_of_an_inbound_subscription_sends_only_unsubscribed() -> TestResult {
    let suite = C2sSuite::with_extensions_and_setup("'roster'", |directory| {
        seed_alice_and_bob(
            directory,
            subscription(SubscriptionState::From, false),
            Some(subscription(SubscriptionState::To, false)),
        )
    })?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='from'/></query></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='to'/></query></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;

    alice.send("<iq type='set' id='remove-bob'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
    alice.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='remove-bob' to='alice@localhost/desk'/>",
    )?;
    let removed = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{removed}'/>"))?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    bob.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost/desk' id='sentinel'/>")?;
    request_roster(
        &mut alice,
        "empty-alice-roster",
        "<iq xmlns='jabber:client' type='result' id='empty-alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "cleared-bob-roster",
        "<iq xmlns='jabber:client' type='result' id='cleared-bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;

    alice.close()?;
    bob.close()
}

#[test]
fn account_deletion_clears_the_roster_and_notifies_contacts() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    suite.create_account("charlie", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut charlie = suite.connect("charlie", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut charlie,
        "charlie-roster",
        "<iq xmlns='jabber:client' type='result' id='charlie-roster' to='charlie@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;

    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='bob@localhost' to='alice@localhost'/>")?;
    let approved = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{approved}'/>"))?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{granted}'/>"))?;
    bob.send("<presence type='subscribe' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='bob@localhost' to='alice@localhost'/>")?;
    let pending = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from' ask='subscribe'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{pending}'/>"))?;
    alice.send("<presence type='subscribed' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let approved = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='both'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{approved}'/>"))?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost'/>",
    )?;
    let granted = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='both'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{granted}'/>"))?;

    charlie.send("<presence type='subscribe' id='waiting' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='subscribe' id='waiting' from='charlie@localhost' to='alice@localhost'/>")?;
    let requested = expect_roster_push(
        &mut charlie,
        "charlie@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none' ask='subscribe'/>",
    )?;
    charlie.send(&format!("<iq type='result' id='{requested}'/>"))?;

    suite.delete_account("alice")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost' type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' from='alice@localhost' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut bob,
        "bob@localhost/phone",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    charlie.expect_xml("<presence xmlns='jabber:client' type='unsubscribed' from='alice@localhost' to='charlie@localhost'/>")?;
    let withdrawn = expect_roster_push(
        &mut charlie,
        "charlie@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    charlie.send(&format!("<iq type='result' id='{withdrawn}'/>"))?;
    request_roster(
        &mut bob,
        "bob-roster-after",
        "<iq xmlns='jabber:client' type='result' id='bob-roster-after' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut charlie,
        "charlie-roster-after",
        "<iq xmlns='jabber:client' type='result' id='charlie-roster-after' to='charlie@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    alice.expect_stream_error("not-authorized")?;

    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    request_roster(
        &mut alice,
        "fresh-roster",
        "<iq xmlns='jabber:client' type='result' id='fresh-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.send("<message to='alice@localhost/desk' id='sentinel'/>")?;
    alice.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost/desk' id='sentinel'/>")?;
    bob.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost/phone' id='sentinel'/>")?;

    alice.close()?;
    bob.close()?;
    charlie.close()
}

#[test]
fn online_pending_withdrawal_notifies_interested_contacts_without_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    request_roster(
        &mut alice,
        "alice-roster",
        "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    request_roster(
        &mut bob,
        "bob-roster",
        "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    let pending = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{pending}'/>"))?;

    alice.send("<presence type='unsubscribe' id='withdraw' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' id='withdraw' from='alice@localhost' to='bob@localhost'/>")?;
    let cleared = expect_roster_push(
        &mut alice,
        "alice@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>",
    )?;
    alice.send(&format!("<iq type='result' id='{cleared}'/>"))?;
    alice.send("<presence type='unsubscribe' id='repeat' to='bob@localhost'/>")?;
    request_roster(
        &mut alice,
        "unchanged",
        "<iq xmlns='jabber:client' type='result' id='unchanged' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut bob,
        "empty",
        "<iq xmlns='jabber:client' type='result' id='empty' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    bob.send("<presence type='unavailable'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='unavailable' from='bob@localhost/phone' to='bob@localhost'/>")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    request_roster(
        &mut bob,
        "no-replay",
        "<iq xmlns='jabber:client' type='result' id='no-replay' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.close()?;
    bob.close()
}

#[test]
fn full_subscription_controls_ignore_missing_resources_and_process_existing_resources() -> TestResult
{
    for kind in ["subscribed", "unsubscribe", "unsubscribed"] {
        let suite = C2sSuite::with_extensions("'roster'")?;
        suite.create_account("alice", PASSWORD)?;
        suite.create_account("bob", PASSWORD)?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        let mut bob = suite.connect("bob", PASSWORD, "phone")?;
        request_roster(
            &mut alice,
            "alice-roster",
            "<iq xmlns='jabber:client' type='result' id='alice-roster' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
        )?;
        request_roster(
            &mut bob,
            "bob-roster",
            "<iq xmlns='jabber:client' type='result' id='bob-roster' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
        )?;
        bob.send("<presence/>")?;
        bob.expect_xml(
            "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
        )?;
        alice.send("<presence type='subscribe' to='bob@localhost/missing'/>")?;
        bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
        let pending = expect_roster_push(
            &mut alice,
            "alice@localhost/desk",
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none' ask='subscribe'/>",
        )?;
        alice.send(&format!("<iq type='result' id='{pending}'/>"))?;
        alice.send("<presence type='subscribe' to='bob@localhost/phone'/>")?;
        alice.send("<message to='bob@localhost/phone' id='sentinel'/>")?;
        bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' id='sentinel'/>")?;

        if kind == "unsubscribe" {
            alice.send("<presence type='unsubscribe' to='bob@localhost/missing'/>")?;
        } else {
            bob.send(&format!(
                "<presence type='{kind}' to='alice@localhost/missing'/>"
            ))?;
        }
        if kind != "unsubscribe" {
            request_roster(
                &mut bob,
                "bob-barrier",
                "<iq xmlns='jabber:client' type='result' id='bob-barrier' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
            )?;
        }
        request_roster(
            &mut alice,
            "pending",
            "<iq xmlns='jabber:client' type='result' id='pending' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='none' ask='subscribe'/></query></iq>",
        )?;
        request_roster(
            &mut bob,
            "unchanged",
            "<iq xmlns='jabber:client' type='result' id='unchanged' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
        )?;

        if kind == "unsubscribe" {
            alice.send("<presence type='unsubscribe' to='bob@localhost/phone'/>")?;
            bob.expect_xml("<presence xmlns='jabber:client' type='unsubscribe' from='alice@localhost' to='bob@localhost'/>")?;
        } else {
            bob.send(&format!(
                "<presence type='{kind}' to='alice@localhost/desk'/>"
            ))?;
            alice.expect_xml(&format!("<presence xmlns='jabber:client' type='{kind}' from='bob@localhost' to='alice@localhost'/>"))?;
        }
        let alice_item = if kind == "subscribed" {
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='to'/>"
        } else {
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='none'/>"
        };
        let changed = expect_roster_push(&mut alice, "alice@localhost/desk", alice_item)?;
        alice.send(&format!("<iq type='result' id='{changed}'/>"))?;
        if kind == "subscribed" {
            let granted = expect_roster_push(
                &mut bob,
                "bob@localhost/phone",
                "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='from'/>",
            )?;
            bob.send(&format!("<iq type='result' id='{granted}'/>"))?;
            request_roster(
                &mut bob,
                "granted",
                "<iq xmlns='jabber:client' type='result' id='granted' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='from'/></query></iq>",
            )?;
        } else {
            request_roster(
                &mut bob,
                "empty",
                "<iq xmlns='jabber:client' type='result' id='empty' to='bob@localhost/phone'><query xmlns='jabber:iq:roster'/></iq>",
            )?;
        }
        alice.close()?;
        bob.close()?;
    }
    Ok(())
}

#[test]
fn full_subscription_controls_ignore_missing_accounts_and_resources_on_disabled_local_hosts()
-> TestResult {
    let suite = C2sSuite::with_hosts(
        r#"
[hosts.localhost]
extensions = ["roster"]
[hosts."other.localhost"]
extensions = []
[hosts."other.localhost".tls]
certificate_chain_path = "certificate.pem"
private_key_path = "private-key.pem"
"#,
    )?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account_jid("bob@other.localhost", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    for kind in ["subscribed", "unsubscribe", "unsubscribed"] {
        for target in ["bob@localhost/missing", "bob@other.localhost/missing"] {
            alice.send(&format!("<presence type='{kind}' to='{target}'/>"))?;
        }
    }
    request_roster(
        &mut alice,
        "unchanged",
        "<iq xmlns='jabber:client' type='result' id='unchanged' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    alice.close()
}

#[test]
fn sender_preapproval_handles_missing_remote_and_roster_disabled_contacts() -> TestResult {
    for target in [
        "future@localhost",
        "future@example.invalid",
        "future@other.localhost",
    ] {
        for interested in [false, true] {
            let suite = C2sSuite::with_hosts(
                r#"
[hosts.localhost]
extensions = ["roster"]
[hosts."other.localhost"]
extensions = []
[hosts."other.localhost".tls]
certificate_chain_path = "certificate.pem"
private_key_path = "private-key.pem"
"#,
            )?;
            suite.create_account("alice", PASSWORD)?;
            if target == "future@other.localhost" {
                suite.create_account_jid(target, PASSWORD)?;
            }
            let (mut alice, features) =
                Client::authenticated_with_features(&suite, "alice", PASSWORD)?;
            features.child("urn:xmpp:features:pre-approval", "sub")?;
            assert_eq!(alice.bind(Some("desk"))?, "alice@localhost/desk");
            let mut uninterested = suite.connect("alice", PASSWORD, "tablet")?;
            if interested {
                request_roster(
                    &mut alice,
                    "initial",
                    "<iq xmlns='jabber:client' type='result' id='initial' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
                )?;
            }
            alice.send(&format!(
                "<presence type='subscribed' from='mallory@localhost/spy' to='{target}'/>"
            ))?;
            if interested {
                let push = expect_roster_push(
                    &mut alice,
                    "alice@localhost/desk",
                    &format!(
                        "<item xmlns='jabber:iq:roster' jid='{target}' subscription='none' approved='true'/>"
                    ),
                )?;
                assert_eq!(push, "roster-1");
                alice.send(&format!("<iq type='result' id='{push}'/>"))?;
            }
            alice.send(
                "<iq type='get' id='approved'><query xmlns='jabber:iq:roster' ver=''/></iq>",
            )?;
            alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='approved' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='1'><item jid='{target}' subscription='none' approved='true'/></query></iq>"))?;
            alice.send(&format!("<presence type='subscribed' to='{target}'/><iq type='get' id='duplicate'><query xmlns='jabber:iq:roster' ver='1'/></iq>"))?;
            alice.expect_xml("<iq xmlns='jabber:client' type='result' id='duplicate' to='alice@localhost/desk'/>")?;
            alice.send(&format!("<presence type='unsubscribed' to='{target}'/>"))?;
            let push = expect_roster_push(
                &mut alice,
                "alice@localhost/desk",
                &format!("<item xmlns='jabber:iq:roster' jid='{target}' subscription='none'/>"),
            )?;
            assert_eq!(push, "roster-2");
            alice.send(&format!("<iq type='result' id='{push}'/><presence type='unsubscribed' to='{target}'/><iq type='get' id='cancelled'><query xmlns='jabber:iq:roster' ver=''/></iq>"))?;
            alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='cancelled' to='alice@localhost/desk'><query xmlns='jabber:iq:roster' ver='2'><item jid='{target}' subscription='none'/></query></iq>"))?;
            uninterested.send("<message to='alice@localhost/tablet' id='barrier'/>")?;
            uninterested.expect_xml("<message xmlns='jabber:client' from='alice@localhost/tablet' to='alice@localhost/tablet' id='barrier'/>")?;
            alice.close()?;
            uninterested.close()?;
        }
    }
    Ok(())
}

#[test]
fn roster_set_enforces_shared_item_and_byte_quota() -> TestResult {
    for (max_items, max_bytes) in [(1, 1024), (10, 60)] {
        let suite = C2sSuite::with_hosts(&format!(
            "[hosts.localhost]\nextensions=['roster']\n[hosts.localhost.roster]\nmax_items={max_items}\nmax_bytes={max_bytes}"
        ))?;
        suite.create_account("alice", PASSWORD)?;
        suite.create_account("bob", PASSWORD)?;
        let mut desk = suite.connect("alice", PASSWORD, "desk")?;
        let mut phone = suite.connect("alice", PASSWORD, "phone")?;
        let barrier = std::sync::Barrier::new(2);
        let outcomes = thread::scope(|scope| -> TestResult<Vec<bool>> {
            let mut workers = Vec::new();
            for (client, contact) in [
                (&mut desk, "one@remote.invalid"),
                (&mut phone, "two@remote.invalid"),
            ] {
                let barrier = &barrier;
                workers.push(scope.spawn(move || -> Result<bool,String> {
                    (|| -> TestResult<bool> {
                        barrier.wait();
                        client.send(&format!("<iq type='set' id='add'><query xmlns='jabber:iq:roster'><item jid='{contact}'/></query></iq>"))?;
                        let response=client.receive()?;
                        assert_eq!(response.attribute("id"),Some("add"));
                        match response.attribute("type") {
                            Some("result")=>Ok(true),
                            Some("error")=> {
                                let error = response.child("jabber:client", "error")?;
                                assert_eq!(error.attribute("type"), Some("wait"));
                                assert_eq!(error.children.len(), 2);
                                error.child("urn:ietf:params:xml:ns:xmpp-stanzas", "resource-constraint")?;
                                let text = error.child("urn:ietf:params:xml:ns:xmpp-stanzas", "text")?;
                                assert_eq!(text.attribute("xml:lang"), Some("en"));
                                assert_eq!(text.text, format!("The roster exceeds its quota of {max_items} contacts or {max_bytes} stored bytes. Remove contacts or reduce contact and group data."));
                                Ok(false)
                            }
                            _=>Err("unexpected quota reply".into()),
                        }
                    })().map_err(|e|e.to_string())
                }));
            }
            workers
                .into_iter()
                .map(|worker| {
                    worker
                        .join()
                        .map_err(|_| "writer panicked")?
                        .map_err(Into::into)
                })
                .collect()
        })?;
        assert_eq!(outcomes.iter().filter(|accepted| **accepted).count(), 1);
        let contact = if outcomes[0] {
            "one@remote.invalid"
        } else {
            "two@remote.invalid"
        };
        request_roster(
            &mut desk,
            "committed",
            &format!(
                "<iq xmlns='jabber:client' type='result' id='committed' to='alice@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='{contact}' subscription='none'/></query></iq>"
            ),
        )?;
        let mut bob = suite.connect("bob", PASSWORD, "desk")?;
        bob.send("<iq type='set' id='other'><query xmlns='jabber:iq:roster'><item jid='else@remote.invalid'/></query></iq>")?;
        bob.expect_xml(
            "<iq xmlns='jabber:client' type='result' id='other' to='bob@localhost/desk'/>",
        )?;
        desk.close()?;
        phone.close()?;
        bob.close()?;
    }
    Ok(())
}

fn seed_oversized_roster(directory: &Path) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    let carol =
        AccountKey::try_from(Jid::parse_in("carol@localhost", &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut tx = storage.begin_write().await?;
        seed_accounts(&mut tx, &[&alice, &bob, &carol]).await?;
        for contact in [
            "bob@localhost",
            "missing@localhost",
            "remote@remote.invalid",
        ] {
            let jid = RosterJid::from(Jid::parse_in(contact, &mut arena)?.resolve(&arena)?);
            tx.put_roster_item(
                &alice,
                &RosterItem {
                    jid,
                    name: Some("x".repeat(4096).into_boxed_str()),
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::Both,
                        ..Default::default()
                    },
                },
                RosterQuota::default(),
            )
            .await?;
        }
        tx.put_roster_item(
            &bob,
            &RosterItem {
                jid: RosterJid::from(&alice),
                name: None,
                groups: Vec::new(),
                subscription: RosterSubscription {
                    state: SubscriptionState::Both,
                    ..Default::default()
                },
            },
            RosterQuota::default(),
        )
        .await?;
        tx.commit().await?;
        Ok(())
    })
}

#[test]
fn oversized_roster_does_not_block_account_deletion() -> TestResult {
    let suite = C2sSuite::with_hosts_and_setup(
        "[hosts.localhost]\nextensions=['roster']\n[hosts.localhost.roster]\nmax_items=1\nmax_bytes=128",
        seed_oversized_roster,
    )?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    request_roster(
        &mut bob,
        "before",
        "<iq xmlns='jabber:client' type='result' id='before' to='bob@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='both'/></query></iq>",
    )?;
    suite.delete_account("alice")?;
    alice.expect_stream_error("not-authorized")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='unsubscribe'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='unsubscribed'/>")?;
    let push = expect_roster_push(
        &mut bob,
        "bob@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    bob.send(&format!("<iq type='result' id='{push}'/>"))?;
    request_roster(
        &mut bob,
        "after",
        "<iq xmlns='jabber:client' type='result' id='after' to='bob@localhost/desk'><query xmlns='jabber:iq:roster'><item jid='alice@localhost' subscription='none'/></query></iq>",
    )?;
    request_roster(
        &mut carol,
        "unrelated",
        "<iq xmlns='jabber:client' type='result' id='unrelated' to='carol@localhost/desk'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    suite.create_account("alice", PASSWORD)?;
    let mut fresh = suite.connect("alice", PASSWORD, "new")?;
    request_roster(
        &mut fresh,
        "fresh",
        "<iq xmlns='jabber:client' type='result' id='fresh' to='alice@localhost/new'><query xmlns='jabber:iq:roster'/></iq>",
    )?;
    fresh.close()?;
    bob.close()?;
    carol.close()
}

fn seed_legacy_subscription_metadata(
    directory: &Path,
    owner_large: bool,
    groups: bool,
    no_op: bool,
) -> TestResult {
    fs::create_dir(directory.join("data"))?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let bob = AccountKey::try_from(Jid::parse_in("bob@localhost", &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut tx = storage.begin_write().await?;
        seed_accounts(&mut tx, &[&alice, &bob]).await?;
        for (owner, contact) in [(&alice, &bob), (&bob, &alice)] {
            tx.put_roster_item(
                owner,
                &RosterItem {
                    jid: RosterJid::from(contact),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: if no_op && owner == &bob {
                            SubscriptionState::None
                        } else {
                            SubscriptionState::Both
                        },
                        ..Default::default()
                    },
                },
                Default::default(),
            )
            .await?;
            tx.put_pending_request(
                owner,
                PendingSubscription {
                    sender: RosterJid::from(contact),
                    stanza: format!(
                        "<presence xmlns='jabber:client' from='{}' to='{}' type='subscribe'/>",
                        contact.as_str(),
                        owner.as_str()
                    )
                    .into_bytes()
                    .into_boxed_slice(),
                },
                std::num::NonZeroUsize::new(10).ok_or("invalid limit")?,
            )
            .await?;
        }
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    let (owner, contact) = if owner_large {
        (&alice, &bob)
    } else {
        (&bob, &alice)
    };
    let mut encoded = vec![if no_op && owner == &bob { 0 } else { 3 }, 0];
    if groups {
        encoded.extend_from_slice(&u32::MAX.to_le_bytes());
        encoded.extend_from_slice(&9u32.to_le_bytes());
        for i in 0..9u8 {
            encoded.extend_from_slice(&1u32.to_le_bytes());
            encoded.push(b'a' + i);
        }
    } else {
        encoded.extend_from_slice(&256u32.to_le_bytes());
        encoded.extend_from_slice(&[b'x'; 256]);
        encoded.extend_from_slice(&0u32.to_le_bytes());
    }
    let tx = storage.as_ref().begin_write()?;
    let table = redb::TableDefinition::<&str, &[u8]>::new("lonewolf_roster_items");
    tx.open_table(table)?.insert(
        format!("{}\0{}", owner.as_str(), contact.as_str()).as_str(),
        encoded.as_slice(),
    )?;
    tx.commit()?;
    Ok(())
}

fn mark_roster_version(client: &mut Client, name: &str, version: u64) -> TestResult {
    client.send(&format!(
        "<iq type='get' id='version'><query xmlns='jabber:iq:roster' ver='{version}'/></iq>"
    ))?;
    client.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='version' to='{name}@localhost/desk'/>"
    ))
}

#[test]
fn legacy_metadata_does_not_block_removal_or_subscription_recovery() -> TestResult {
    for groups in [false, true] {
        for owner_large in [false, true] {
            for action in ["remove", "unsubscribe", "unsubscribed"] {
                let suite = C2sSuite::with_hosts_and_setup(
                    "[hosts.localhost]\nextensions=['roster']\n[hosts.localhost.roster]\nmax_bytes=128",
                    |directory| {
                        seed_legacy_subscription_metadata(directory, owner_large, groups, false)
                    },
                )?;
                let mut alice = suite.connect("alice", PASSWORD, "desk")?;
                let mut bob = suite.connect("bob", PASSWORD, "desk")?;
                mark_roster_version(&mut alice, "alice", 1)?;
                mark_roster_version(&mut bob, "bob", 1)?;
                if action == "remove" {
                    alice.send("<iq type='set' id='remove'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
                    alice.expect_xml("<iq xmlns='jabber:client' type='result' id='remove' to='alice@localhost/desk'/>")?;
                    expect_roster_push(
                        &mut alice,
                        "alice@localhost/desk",
                        "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
                    )?;
                    if owner_large {
                        bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='unsubscribe'/>")?;
                        bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='unsubscribed'/>")?;
                        expect_roster_push(
                            &mut bob,
                            "bob@localhost/desk",
                            "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
                        )?;
                        bob.close()?;
                    } else {
                        bob.expect_stream_error_after_stanzas("internal-server-error", 2)?;
                    }
                    alice.close()?;
                } else {
                    alice.send(&format!("<presence type='{action}' to='bob@localhost'/>"))?;
                    if owner_large {
                        bob.expect_xml(&format!("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='{action}'/>"))?;
                    }
                    let (alice_state, bob_state) = if action == "unsubscribe" {
                        ("from", "to")
                    } else {
                        ("to", "from")
                    };
                    if owner_large {
                        expect_roster_push(
                            &mut bob,
                            "bob@localhost/desk",
                            &format!(
                                "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='{bob_state}'/>"
                            ),
                        )?;
                        alice.expect_stream_error("internal-server-error")?;
                        bob.close()?;
                    } else {
                        expect_roster_push(
                            &mut alice,
                            "alice@localhost/desk",
                            &format!(
                                "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='{alice_state}'/>"
                            ),
                        )?;
                        bob.expect_stream_error_after_stanzas("internal-server-error", 2)?;
                        alice.close()?;
                    }
                }
                for name in ["alice", "bob"] {
                    let mut fresh = suite.connect(name, PASSWORD, "desk")?;
                    mark_roster_version(&mut fresh, name, 2)?;
                    fresh.close()?;
                }
            }
        }
        let suite = C2sSuite::with_hosts_and_setup(
            "[hosts.localhost]\nextensions=['roster']\n[hosts.localhost.roster]\nmax_bytes=128",
            |directory| seed_legacy_subscription_metadata(directory, false, groups, true),
        )?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        let mut bob = suite.connect("bob", PASSWORD, "desk")?;
        mark_roster_version(&mut alice, "alice", 1)?;
        mark_roster_version(&mut bob, "bob", 1)?;
        alice.send("<iq type='set' id='remove'><query xmlns='jabber:iq:roster'><item jid='bob@localhost' subscription='remove'/></query></iq>")?;
        alice.expect_xml(
            "<iq xmlns='jabber:client' type='result' id='remove' to='alice@localhost/desk'/>",
        )?;
        expect_roster_push(
            &mut alice,
            "alice@localhost/desk",
            "<item xmlns='jabber:iq:roster' jid='bob@localhost' subscription='remove'/>",
        )?;
        bob.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='bob@localhost' type='unsubscribed'/>")?;
        mark_roster_version(&mut bob, "bob", 1)?;
        alice.close()?;
        bob.close()?;
    }
    Ok(())
}

fn seed_corrupt_reciprocal_metadata(directory: &Path) -> TestResult {
    seed_oversized_roster(directory)?;
    let storage = RedbStorage::open(directory.join("data/lonewolf.dat"))?;
    let mut arena = Arena::try_new(ArenaConfig::default())?;
    let alice =
        AccountKey::try_from(Jid::parse_in("alice@localhost", &mut arena)?.resolve(&arena)?)?;
    let carol =
        AccountKey::try_from(Jid::parse_in("carol@localhost", &mut arena)?.resolve(&arena)?)?;
    Runtime::new()?.block_on(async {
        let mut tx = storage.begin_write().await?;
        for (owner, contact) in [(&alice, &carol), (&carol, &alice)] {
            tx.put_roster_item(
                owner,
                &RosterItem {
                    jid: RosterJid::from(contact),
                    name: None,
                    groups: Vec::new(),
                    subscription: RosterSubscription {
                        state: SubscriptionState::Both,
                        ..Default::default()
                    },
                },
                Default::default(),
            )
            .await?;
        }
        tx.commit().await?;
        Ok::<_, Box<dyn std::error::Error>>(())
    })?;
    let tx = storage.as_ref().begin_write()?;
    tx.open_table(redb::TableDefinition::<&str, &[u8]>::new(
        "lonewolf_roster_items",
    ))?
    .insert("bob@localhost\0alice@localhost", [3, 0].as_slice())?;
    tx.commit()?;
    Ok(())
}

#[test]
fn account_deletion_retires_corrupt_reciprocal_metadata_and_continues_healthy_notifications()
-> TestResult {
    let mut suite = C2sSuite::with_hosts_and_setup(
        "[hosts.localhost]\nextensions=['roster']\n[hosts.localhost.roster]\nmax_bytes=128",
        seed_corrupt_reciprocal_metadata,
    )?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    let mut carol = suite.connect("carol", PASSWORD, "desk")?;
    mark_roster_version(&mut bob, "bob", 1)?;
    mark_roster_version(&mut carol, "carol", 1)?;
    suite.delete_account("alice")?;
    bob.expect_stream_error_after_stanzas("internal-server-error", 2)?;
    carol.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='carol@localhost' type='unsubscribe'/>")?;
    carol.expect_xml("<presence xmlns='jabber:client' from='alice@localhost' to='carol@localhost' type='unsubscribed'/>")?;
    expect_roster_push(
        &mut carol,
        "carol@localhost/desk",
        "<item xmlns='jabber:iq:roster' jid='alice@localhost' subscription='none'/>",
    )?;
    mark_roster_version(&mut carol, "carol", 2)?;
    let mut bob = suite.connect("bob", PASSWORD, "desk")?;
    mark_roster_version(&mut bob, "bob", 2)?;
    bob.close()?;
    carol.close()?;
    suite.stop()
}

#[test]
fn roster_subscription_authorizes_full_jid_iq_until_revoked() -> TestResult {
    let suite = C2sSuite::with_extensions("'roster'")?;
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    alice.send("<presence/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='alice@localhost/desk' to='alice@localhost'/>",
    )?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='bob@localhost'/>",
    )?;
    alice.send("<presence type='subscribe' to='bob@localhost'/>")?;
    bob.expect_xml("<presence xmlns='jabber:client' type='subscribe' from='alice@localhost' to='bob@localhost'/>")?;
    bob.send("<presence type='subscribed' to='alice@localhost'/>")?;
    alice.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost'/>",
    )?;
    alice.send(
        "<iq type='get' to='bob@localhost/phone' id='allowed'><query xmlns='urn:test:iq'/></iq>",
    )?;
    bob.expect_xml("<iq xmlns='jabber:client' type='get' from='alice@localhost/desk' to='bob@localhost/phone' id='allowed'><query xmlns='urn:test:iq'/></iq>")?;
    bob.send("<presence type='unsubscribed' to='alice@localhost'/>")?;
    alice.expect_xml("<presence xmlns='jabber:client' type='unavailable' from='bob@localhost/phone' to='alice@localhost'/>")?;
    alice.send(
        "<iq type='set' to='bob@localhost/phone' id='revoked'><query xmlns='urn:test:iq'/></iq>",
    )?;
    alice.expect_xml("<iq xmlns='jabber:client' type='error' from='bob@localhost/phone' to='alice@localhost/desk' id='revoked'><query xmlns='urn:test:iq'/><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></iq>")?;
    alice.close()?;
    bob.close()
}
