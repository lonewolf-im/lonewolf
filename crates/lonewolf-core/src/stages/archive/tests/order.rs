// SPDX-License-Identifier: Apache-2.0

use std::pin::Pin;

use futures_util::FutureExt;
use futures_util::future::{join, join_all, join3};
use lonewolf_admin::AccountDeleter;
use lonewolf_extension::delivery::SessionTag;
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::account::AccountReads;
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::offline::OfflineReads;
use lonewolf_storage::roster::RosterJid;
use lonewolf_xmpp::stanza::StanzaType;

use super::*;
use crate::account_deletion;
use crate::router::MailboxEntry;

const CAROL: &str = "carol@localhost";
const PLAIN: &str = "dave@plain.test";

impl Fixture {
    /// Polls the message until handlers have prepared `total` entries, so that it waits for the writer.
    async fn reach_writer<T>(
        &self,
        mut message: Pin<&mut impl Future<Output = T>>,
        total: usize,
    ) -> TestResult {
        while self.archive.requests.lock().len() < total {
            if poll!(message.as_mut()).is_ready() {
                return Err("the message did not wait for the writer".into());
            }
            yield_now().await;
        }
        if poll!(message).is_ready() {
            return Err("the message did not wait for the writer".into());
        }
        Ok(())
    }

    fn is_held(&self, owner: &str) -> TestResult<bool> {
        let mut ticket = self.handle.order().ticket(vec![account(owner)?]);
        Ok(ticket.turn().now_or_never().is_none())
    }
}

fn is_message(stanza: &RoutedStanza<Allocator>) -> bool {
    stanza
        .resolve()
        .is_ok_and(|view| matches!(view.stanza_type(), StanzaType::Message(_)))
}

fn own_ids(
    received: Vec<MailboxEntry<Allocator>>,
    owner: &str,
    find: impl Fn(&RoutedStanza<Allocator>) -> TestResult<Vec<(String, String)>>,
) -> TestResult<Vec<ArchiveId>> {
    received
        .iter()
        .filter(|entry| is_message(&entry.stanza))
        .map(|entry| {
            let ids = find(&entry.stanza)?;
            let (_, id) = ids.iter().find(|(by, _)| by == owner).ok_or("no ID")?;
            id.parse().map_err(|_| "not an archive ID".into())
        })
        .collect()
}

/// Finds the IDs in a copy of either role, or in the message itself.
fn carried_ids(stanza: &RoutedStanza<Allocator>) -> TestResult<Vec<(String, String)>> {
    let view = stanza.resolve()?;
    for role in ["sent", "received"] {
        if let Some(copy) = view.child(role, "urn:xmpp:carbons:2")? {
            let message = copy
                .child("forwarded", "urn:xmpp:forward:0")?
                .ok_or("forwarded")?
                .child("message", "jabber:client")?
                .ok_or("message")?;
            let id = message
                .child("stanza-id", STANZA_ID_NAMESPACE)?
                .ok_or("stanza-id")?;
            return Ok(vec![(
                id.attribute("by", "")?.ok_or("by")?.into(),
                id.attribute("id", "")?.ok_or("id")?.into(),
            )]);
        }
    }
    stanza_ids(stanza)
}

/// Returns what the session received before it came online.
pub(super) async fn come_online(
    session: &Registration<Allocator>,
    priority: i8,
) -> TestResult<Vec<MailboxEntry<Allocator>>> {
    let xml = format!("<presence from='{}'/>", session.full_jid());
    let presence = RoutedStanza::from_parsed(parse(&xml, GlobalChunkAllocator).await?);
    let change = session
        .handle()
        .set_presence(Some(priority), presence, None)
        .await?;
    Ok(change.preceding)
}

#[test]
fn an_archived_message_keeps_every_local_partys_turn_until_it_is_queued() -> TestResult {
    run(async {
        let remote = "mallory@remote.test/desk";
        for names in [&[ARCHIVE][..], &[ARCHIVE, BLOCKING]] {
            for (from, to, owners, entries) in [
                (
                    "alice@localhost/desk",
                    "bob@localhost/phone",
                    &[ALICE, BOB][..],
                    2,
                ),
                ("alice@localhost/desk", "alice@localhost/phone", &[ALICE], 1),
                (
                    "alice@localhost/desk",
                    "dave@plain.test/phone",
                    &[ALICE, PLAIN],
                    1,
                ),
                (
                    "dave@plain.test/desk",
                    "bob@localhost/phone",
                    &[PLAIN, BOB],
                    1,
                ),
                (remote, "bob@localhost/phone", &[BOB], 1),
                ("service.test", "bob@localhost/phone", &[BOB], 1),
            ] {
                for owner in owners {
                    let fixture = Fixture::new(names)?;
                    fixture.accounts(&[ALICE, BOB, PLAIN]).await?;
                    let target = fixture.session(to).await?;
                    let sender = if from == remote || from == "service.test" {
                        None
                    } else {
                        Some(fixture.session(from).await?)
                    };
                    let origin = match &sender {
                        Some(session) => Origin::Session(session),
                        None if from == remote => Origin::Remote {
                            local: "localhost",
                            remote: "remote.test",
                        },
                        None => Origin::Service {
                            domain: "service.test",
                        },
                    };
                    let writer = fixture.storage.begin_write().await?;
                    let mut message = Box::pin(fixture.send(&origin, chat(from, to, "").await?));
                    fixture.reach_writer(message.as_mut(), entries).await?;
                    let mut next = fixture.handle.order().ticket(vec![account(owner)?]);
                    assert!(next.turn().now_or_never().is_none(), "{from} {to} {owner}");

                    drop(writer);
                    let queued = async {
                        next.turn().await;
                        target.take_queued().len()
                    };
                    let (sent, queued) = join(message, queued).await;
                    sent?;
                    assert_eq!(queued, 1, "{from} {to} {owner}");
                    assert_eq!(fixture.archive.take_reports().len(), entries);
                    drop((sender, target));
                    fixture.finish().await?;
                }
            }
        }
        Ok(())
    })
}

#[test]
fn a_newer_message_is_archived_and_delivered_after_an_older_one() -> TestResult {
    run(async {
        for names in [&[ARCHIVE][..], &[ARCHIVE, BLOCKING]] {
            for (first, second, to, entries) in [
                (
                    "alice@localhost/desk",
                    "carol@localhost/desk",
                    "bob@localhost/phone",
                    2,
                ),
                (
                    "bob@localhost/desk",
                    "bob@localhost/tablet",
                    "bob@localhost/phone",
                    1,
                ),
            ] {
                let fixture = Fixture::new(names)?;
                fixture.accounts(&[ALICE, BOB, CAROL]).await?;
                let older = fixture.session(first).await?;
                let newer = fixture.session(second).await?;
                let bob = fixture.session(to).await?;
                let (older, newer) = (Origin::Session(&older), Origin::Session(&newer));
                let writer = fixture.storage.begin_write().await?;
                let mut older = Box::pin(fixture.send(&older, chat(first, to, "").await?));
                let mut newer = Box::pin(fixture.send(&newer, chat(second, to, "").await?));
                fixture.reach_writer(older.as_mut(), entries).await?;
                for _ in 0..16 {
                    assert!(poll!(newer.as_mut()).is_pending());
                    yield_now().await;
                }
                assert_eq!(fixture.archive.requests.lock().len(), entries);

                drop(writer);
                let (older, newer) = join(older, newer).await;
                older?;
                newer?;
                let ids = fixture.ids(BOB).await?;
                assert_eq!(ids.len(), 2);
                assert_eq!(own_ids(bob.take_queued(), BOB, stanza_ids)?, ids);
                drop(bob);
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn concurrent_messages_arrive_in_the_order_of_their_archive_ids() -> TestResult {
    run(async {
        for names in [&[ARCHIVE][..], &[ARCHIVE, BLOCKING]] {
            for own in [false, true] {
                let fixture = Fixture::new(names)?;
                fixture.accounts(&[ALICE, BOB, CAROL]).await?;
                let bob = fixture.session("bob@localhost/phone").await?;
                let mut senders = Vec::new();
                for index in 0..12 {
                    let owner = match (own, index % 2) {
                        (true, _) => BOB,
                        (false, 0) => ALICE,
                        (false, _) => CAROL,
                    };
                    senders.push(fixture.session(&format!("{owner}/{index}")).await?);
                }
                let sent = join_all(senders.iter().map(async |sender| {
                    let stanza = chat(&sender.full_jid(), "bob@localhost/phone", "").await?;
                    fixture.send(&Origin::Session(sender), stanza).await
                }))
                .await;
                sent.into_iter().collect::<TestResult<Vec<_>>>()?;
                let ids = fixture.ids(BOB).await?;
                assert_eq!(ids.len(), senders.len());
                assert_eq!(own_ids(bob.take_queued(), BOB, stanza_ids)?, ids);
                drop((senders, bob));
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn only_an_archived_message_keeps_its_turn_until_its_copies_are_queued() -> TestResult {
    run(async {
        for archived in [true, false] {
            for role in [MessageRole::Sent, MessageRole::Received] {
                let fixture = Fixture::preparing(&[ARCHIVE, BLOCKING, WATCHER], move |_| {
                    Ok(archived.then(prepared_entry))
                })?;
                fixture.accounts(&[ALICE, BOB]).await?;
                let alice = fixture.session("alice@localhost/desk").await?;
                let bob = fixture.session("bob@localhost/phone").await?;
                let (gate, reached, resume) = Gate::new();
                fixture.watcher.gates.lock().push((role, gate));
                let origin = Origin::Session(&alice);
                let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
                let message = Box::pin(fixture.send(&origin, stanza));
                let Either::Right((Ok(()), message)) = select(message, reached).await else {
                    return Err("the observer did not run".into());
                };
                assert_eq!(bob.take_queued().len(), 1);
                assert_eq!(fixture.is_held(ALICE)?, archived, "{role:?}");
                assert_eq!(fixture.is_held(BOB)?, archived, "{role:?}");
                resume.send(()).map_err(|()| "the message is gone")?;
                message.await?;
                assert!(!fixture.is_held(ALICE)?);
                assert!(!fixture.is_held(BOB)?);
                drop((alice, bob));
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn a_rejected_message_keeps_its_turn_until_its_copies_are_queued() -> TestResult {
    run(async {
        for kind in [MessageType::Chat, MessageType::Groupchat] {
            let fixture = Fixture::new(&[ARCHIVE, WATCHER])?;
            fixture.accounts(&[ALICE]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let (gate, reached, resume) = Gate::new();
            fixture.watcher.gates.lock().push((MessageRole::Sent, gate));
            let origin = Origin::Session(&alice);
            let work = fixture.work.handle();
            let stage = Stage {
                router: &fixture.handle,
                storage: &fixture.storage,
                allocator: &GlobalChunkAllocator,
                work: &work,
            };
            let stanza = chat("alice@localhost/desk", BOB, "").await?;
            let message = Box::pin(handle(&stage, &origin, stanza, kind));
            let Either::Right((Ok(()), message)) = select(message, reached).await else {
                return Err("the observer did not run".into());
            };
            assert!(fixture.is_held(ALICE)?);
            assert!(fixture.is_held(BOB)?);
            resume.send(()).map_err(|()| "the message is gone")?;
            message
                .await
                .map_err(|StageFailure| "the message stage failed")?;
            assert!(!fixture.is_held(ALICE)?);
            drop(alice);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn carbons_copies_arrive_in_the_order_of_the_senders_archive_ids() -> TestResult {
    run(async {
        for bob_is_online in [true, false] {
            let fixture = Fixture::new(&[ARCHIVE, CARBONS, OFFLINE])?;
            fixture.accounts(&[ALICE, BOB, CAROL]).await?;
            let desk = fixture.session("alice@localhost/desk").await?;
            let phone = fixture.session("alice@localhost/phone").await?;
            let tablet = fixture.session("alice@localhost/tablet").await?;
            tablet.handle().tag(SessionTag::Carbons).await?;
            let bob = if bob_is_online {
                Some(fixture.session("bob@localhost/phone").await?)
            } else {
                None
            };
            let carol = fixture.session("carol@localhost/phone").await?;
            let (older, newer) = (Origin::Session(&desk), Origin::Session(&phone));
            let writer = fixture.storage.begin_write().await?;
            let to_bob = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
            let to_carol = chat("alice@localhost/phone", "carol@localhost/phone", "").await?;
            let mut older = Box::pin(fixture.send(&older, to_bob));
            let mut newer = Box::pin(fixture.send(&newer, to_carol));
            fixture.reach_writer(older.as_mut(), 2).await?;
            assert!(poll!(newer.as_mut()).is_pending());

            drop(writer);
            let (older, newer) = join(older, newer).await;
            older?;
            newer?;
            let ids = fixture.ids(ALICE).await?;
            assert_eq!(ids.len(), 2);
            assert_eq!(
                own_ids(tablet.take_queued(), ALICE, carried_ids)?,
                ids,
                "{bob_is_online}"
            );
            assert_eq!(carol.take_queued().len(), 1);
            drop((desk, phone, tablet, bob, carol));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn messages_are_stored_offline_in_the_order_of_their_archive_ids() -> TestResult {
    run(async {
        for names in [
            &[ARCHIVE, HELD_OFFLINE, WATCHER][..],
            &[ARCHIVE, HELD_OFFLINE, WATCHER, BLOCKING],
        ] {
            let fixture = Fixture::new(names)?;
            fixture.accounts(&[ALICE, BOB, CAROL]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let carol = fixture.session("carol@localhost/desk").await?;
            let (older, newer) = (Origin::Session(&alice), Origin::Session(&carol));
            let (gate, reached, resume) = Gate::new();
            *fixture.offline.gate.lock() = Some(gate);
            let older =
                Box::pin(fixture.send(&older, chat("alice@localhost/desk", BOB, "").await?));
            let Either::Right((Ok(()), mut older)) = select(older, reached).await else {
                return Err("the message was not stored offline".into());
            };
            let recipient = account(BOB)?;
            let mut next = fixture.handle.order().ticket(vec![recipient.clone()]);
            let mut newer =
                Box::pin(fixture.send(&newer, chat("carol@localhost/desk", BOB, "").await?));
            for _ in 0..16 {
                assert!(poll!(older.as_mut()).is_pending());
                assert!(poll!(newer.as_mut()).is_pending());
                yield_now().await;
            }
            assert!(next.turn().now_or_never().is_none());
            assert!(fixture.is_held(ALICE)?);
            assert_eq!(fixture.archive.requests.lock().len(), 2);

            let (gate, reached, resume_copies) = Gate::new();
            fixture.watcher.gates.lock().push((MessageRole::Sent, gate));
            resume.send(()).map_err(|()| "the message is gone")?;
            let Either::Right((Ok(()), older)) = select(older, reached).await else {
                return Err("the sender's observer did not run".into());
            };
            assert!(next.turn().now_or_never().is_none());

            resume_copies
                .send(())
                .map_err(|()| "the observer is gone")?;
            let count = async {
                next.turn().await;
                let read = fixture.storage.begin_read().await?;
                let count = read.offline_count(&recipient).await?;
                drop(next);
                TestResult::Ok(count)
            };
            let (older, newer, count) = join3(older, newer, count).await;
            older?;
            newer?;
            assert_eq!(count?, 1);
            let ids = fixture.ids(BOB).await?;
            assert_eq!(ids.len(), 2);
            let read = fixture.storage.begin_read().await?;
            let stored = read.offline_messages(&recipient).await?;
            let stored = stored
                .iter()
                .map(|message| String::from_utf8_lossy(&message.stanza).into_owned())
                .collect::<Vec<_>>();
            assert_eq!(stored.len(), 2);
            for (record, id) in stored.iter().zip(ids) {
                assert!(record.contains(&id.to_string()), "{record}");
            }
            drop((alice, carol));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn every_resource_gets_a_message_stored_offline_before_a_newer_one() -> TestResult {
    run(async {
        let plain = &[ARCHIVE, CARBONS, HELD_OFFLINE][..];
        let blocking = &[ARCHIVE, CARBONS, HELD_OFFLINE, BLOCKING][..];
        let direct = ("carol@localhost/desk", "bob@localhost/tablet");
        let sent_copy = ("bob@localhost/desk", "carol@localhost/phone");
        for (names, from, (newer_from, newer_to), priority) in [
            (plain, "alice@localhost/desk", direct, None),
            (plain, "alice@localhost/desk", direct, Some(-1)),
            (blocking, "alice@localhost/desk", direct, None),
            (plain, "alice@localhost/desk", sent_copy, Some(-1)),
            (plain, "bob@localhost/laptop", direct, None),
            (blocking, "bob@localhost/laptop", direct, None),
        ] {
            let fixture = Fixture::new(names)?;
            fixture.accounts(&[ALICE, BOB, CAROL]).await?;
            let first = fixture.session(from).await?;
            let second = fixture.session(newer_from).await?;
            let phone = fixture.session("carol@localhost/phone").await?;
            let tablet = fixture.session("bob@localhost/tablet").await?;
            tablet.handle().tag(SessionTag::Carbons).await?;
            if let Some(priority) = priority {
                come_online(&tablet, priority).await?;
            }
            let (older, newer) = (Origin::Session(&first), Origin::Session(&second));
            let (gate, reached, resume) = Gate::new();
            *fixture.offline.gate.lock() = Some(gate);
            let older = Box::pin(fixture.send(&older, chat(from, BOB, "").await?));
            let Either::Right((Ok(()), older)) = select(older, reached).await else {
                return Err("the message was not stored offline".into());
            };
            let newer_stanza = chat(newer_from, newer_to, "").await?;
            let mut newer = Box::pin(fixture.send(&newer, newer_stanza));
            for _ in 0..16 {
                assert!(poll!(newer.as_mut()).is_pending());
                yield_now().await;
            }

            resume.send(()).map_err(|()| "the message is gone")?;
            let (older, newer) = join(older, newer).await;
            older?;
            newer?;
            let ids = fixture.ids(BOB).await?;
            assert_eq!(ids.len(), 2);
            let mut seen = own_ids(tablet.take_queued(), BOB, carried_ids)?;
            seen.dedup();
            assert_eq!(seen, ids, "{names:?} {from} {newer_from} {priority:?}");
            drop((first, second, phone, tablet));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_resource_with_a_copy_never_gets_the_stored_message_again() -> TestResult {
    run(async {
        for names in [
            &[ARCHIVE, CARBONS, HELD_OFFLINE][..],
            &[ARCHIVE, CARBONS, HELD_OFFLINE, BLOCKING],
        ] {
            for phone_comes_online in [true, false] {
                let fixture = Fixture::new(names)?;
                let phone = fixture.session("bob@localhost/phone").await?;
                // Sessions of two accounts can have the same ID, and only the recipient's copies count.
                let mut index = 0;
                let watch = loop {
                    let full = format!("sender{index}@localhost/watch");
                    let watch = fixture.session(&full).await?;
                    if watch.session_id() == phone.session_id() {
                        break watch;
                    }
                    index += 1;
                };
                watch.handle().tag(SessionTag::Carbons).await?;
                fixture.accounts(&[watch.account().as_str(), BOB]).await?;
                let from = format!("{}/desk", watch.account().as_str());
                let desk = fixture.session(&from).await?;
                let tablet = fixture.session("bob@localhost/tablet").await?;
                tablet.handle().tag(SessionTag::Carbons).await?;
                let origin = Origin::Session(&desk);
                let (gate, reached, resume) = Gate::new();
                *fixture.offline.gate.lock() = Some(gate);
                let stanza = chat(&from, BOB, "").await?;
                let message = Box::pin(fixture.send(&origin, stanza));
                let Either::Right((Ok(()), message)) = select(message, reached).await else {
                    return Err("the message was not stored offline".into());
                };
                let recipient = account(BOB)?;
                let mut between = fixture.handle.order().ticket(vec![recipient.clone()]);
                resume.send(()).map_err(|()| "the message is gone")?;
                let turned = Box::pin(between.turn());
                let Either::Right(((), message)) = select(message, turned).await else {
                    return Err("the message did not wait for its second place".into());
                };
                let mut received = come_online(&tablet, 5).await?;
                if phone_comes_online {
                    come_online(&phone, 0).await?;
                }
                drop(between);
                message.await?;

                received.extend(tablet.take_queued());
                let ids = fixture.ids(BOB).await?;
                assert_eq!(own_ids(received, BOB, carried_ids)?, ids, "{names:?}");
                let mut rerouted = phone.take_queued();
                rerouted.retain(|entry| is_message(&entry.stanza));
                assert_eq!(rerouted.len(), usize::from(phone_comes_online));
                assert!(rerouted.iter().all(|entry| entry.release.is_some()));
                let read = fixture.storage.begin_read().await?;
                assert_eq!(read.offline_count(&recipient).await?, 1);
                assert_eq!(watch.take_queued().len(), 1);
                drop((desk, watch, phone, tablet));
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn a_blocked_resource_gets_no_copy_of_an_archived_message_stored_offline() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE, CARBONS, OFFLINE, BLOCKING])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let mut arena = Arena::try_new(Default::default())?;
        let blocked = Jid::parse_in("bob@localhost/tablet", &mut arena)?;
        let rules = [RosterJid::from(blocked.resolve(&arena)?)];
        let mut transaction = fixture.storage.begin_write().await?;
        transaction
            .change_blocklist(&account(ALICE)?, BlockChange::Block(&rules))
            .await?;
        transaction.commit().await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let tablet = fixture.session("bob@localhost/tablet").await?;
        let watch = fixture.session("bob@localhost/watch").await?;
        tablet.handle().tag(SessionTag::Carbons).await?;
        watch.handle().tag(SessionTag::Carbons).await?;

        let stanza = chat("alice@localhost/desk", BOB, "").await?;
        fixture.send(&Origin::Session(&alice), stanza).await?;

        let ids = fixture.ids(BOB).await?;
        assert_eq!(ids.len(), 1);
        assert_eq!(own_ids(watch.take_queued(), BOB, carried_ids)?, ids);
        assert!(tablet.take_queued().is_empty());
        drop((alice, tablet, watch));
        fixture.finish().await
    })
}

#[test]
fn only_an_archived_message_stored_offline_keeps_its_turn_until_its_copies_are_queued() -> TestResult
{
    run(async {
        for (archived, from, role) in [
            (true, "alice@localhost/desk", MessageRole::Received),
            (true, "bob@localhost/desk", MessageRole::Sent),
            (true, "bob@localhost/desk", MessageRole::Received),
            (false, "alice@localhost/desk", MessageRole::Received),
            (false, "bob@localhost/desk", MessageRole::Sent),
        ] {
            let fixture = Fixture::preparing(&[ARCHIVE, OFFLINE, WATCHER], move |_| {
                Ok(archived.then(prepared_entry))
            })?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let sender = fixture.session(from).await?;
            let (gate, reached, resume) = Gate::new();
            fixture.watcher.gates.lock().push((role, gate));
            let origin = Origin::Session(&sender);
            let message = Box::pin(fixture.send(&origin, chat(from, BOB, "").await?));
            let Either::Right((Ok(()), message)) = select(message, reached).await else {
                return Err("the observer did not run".into());
            };
            for _ in 0..16 {
                yield_now().await;
            }
            assert_eq!(fixture.is_held(BOB)?, archived, "{from} {role:?}");
            resume.send(()).map_err(|()| "the message is gone")?;
            message.await?;
            assert!(!fixture.is_held(BOB)?);
            let owner = sender.account().as_str();
            let sent = fixture.ids(owner).await?.first().copied();
            let received = fixture.ids(BOB).await?.first().copied();
            assert_eq!((sent.is_some(), received.is_some()), (archived, archived));
            assert_eq!(
                *fixture.watcher.events.lock(),
                [
                    (MessageRole::Sent, MessageOutcome::Stored, sent),
                    (MessageRole::Received, MessageOutcome::Stored, received),
                ]
            );
            drop(sender);
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_cancelled_message_releases_its_turn_and_reports_its_entries() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let writer = fixture.storage.begin_write().await?;
        let origin = Origin::Session(&alice);
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", "").await?;
        let mut message = Box::pin(fixture.send(&origin, stanza));
        fixture.reach_writer(message.as_mut(), 2).await?;
        assert!(fixture.is_held(ALICE)?);
        assert!(fixture.is_held(BOB)?);

        drop(message);
        let failed = [ALICE, BOB].map(|owner| (owner.into(), ArchiveReport::Failed));
        assert_eq!(fixture.archive.take_reports(), failed);
        assert!(!fixture.is_held(ALICE)?);
        assert!(!fixture.is_held(BOB)?);
        drop(writer);
        assert!(fixture.ids(ALICE).await?.is_empty());
        assert!(fixture.ids(BOB).await?.is_empty());
        assert!(bob.take_queued().is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn only_an_explicit_policy_makes_an_unarchived_message_wait_for_its_turn() -> TestResult {
    run(async {
        for (names, to, waits) in [
            (&[][..], "bob@localhost/phone", false),
            (&[CARBONS, OFFLINE], "bob@localhost/phone", false),
            (&[BLOCKING], "bob@localhost/phone", true),
            (&[BLOCKING], "alice@localhost/phone", true),
            (&[ARCHIVE], "bob@localhost/phone", true),
            (&[ARCHIVE], "alice@localhost/phone", true),
        ] {
            let fixture = Fixture::preparing(names, |_| Ok(None))?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let desk = fixture.session("alice@localhost/desk").await?;
            let target = fixture.session(to).await?;
            let ahead = vec![account(ALICE)?, account(BOB)?];
            let ahead = fixture.handle.order().ticket(ahead);
            let origin = Origin::Session(&desk);
            let writes = write_count(&fixture.storage)?;
            let stanza = chat("alice@localhost/desk", to, "").await?;
            let mut message = Box::pin(fixture.send(&origin, stanza));
            if waits {
                for _ in 0..16 {
                    assert!(poll!(message.as_mut()).is_pending());
                    yield_now().await;
                }
                assert!(target.take_queued().is_empty());
                drop(ahead);
                message.await?;
            } else {
                message.await?;
                drop(ahead);
            }
            assert_eq!(target.take_queued().len(), 1, "{names:?} {to}");
            assert_eq!(write_count(&fixture.storage)?, writes);
            drop((desk, target));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_message_in_flight_never_reaches_the_archive_of_a_recreated_account() -> TestResult {
    run(async {
        for deleted in [ALICE, BOB] {
            let fixture = Fixture::new(&[ARCHIVE])?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let (gate, reached, resume) = Gate::new();
            *fixture.archive.gate.lock() = Some(gate);
            let origin = Origin::Session(&alice);
            let stanza = chat("alice@localhost/desk", BOB, "").await?;
            let message = Box::pin(fixture.send(&origin, stanza));
            let Either::Right((Ok(()), message)) = select(message, reached).await else {
                return Err("the message did not wait for its entry".into());
            };

            let owner = account(deleted)?;
            let (deletion, requests) = account_deletion::channel();
            let worker = account_deletion::run(
                requests,
                &fixture.storage,
                &fixture.handle,
                &GlobalChunkAllocator,
            );
            let mut deletion = Box::pin(select(Box::pin(worker), deletion.delete(&owner)));
            while fixture
                .storage
                .begin_read()
                .await?
                .account(&owner)
                .await?
                .is_some()
            {
                assert!(poll!(deletion.as_mut()).is_pending());
                yield_now().await;
            }
            for _ in 0..16 {
                assert!(poll!(deletion.as_mut()).is_pending());
                yield_now().await;
            }

            resume.send(()).map_err(|()| "the message is gone")?;
            let recreate = async {
                let Either::Right((existed, _)) = deletion.await else {
                    return Err("the deletion worker ended".into());
                };
                assert!(existed?);
                fixture.accounts(&[deleted]).await
            };
            let (sent, recreated) = join(message, recreate).await;
            sent?;
            recreated?;
            assert!(fixture.ids(deleted).await?.is_empty());
            let kept = [ALICE, BOB].map(|owner| {
                let report = if owner == deleted {
                    ArchiveReport::NoAccount
                } else {
                    STORED
                };
                (owner.to_owned(), report)
            });
            assert_eq!(fixture.archive.take_reports(), kept);
            drop(alice);
            fixture.finish().await?;
        }
        Ok(())
    })
}
