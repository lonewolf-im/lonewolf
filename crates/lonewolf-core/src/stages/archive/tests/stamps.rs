// SPDX-License-Identifier: Apache-2.0

use std::iter;

use lonewolf_extension::delivery::SessionTag;
use lonewolf_extension::mam::NAME as MAM;

use super::order::come_online;
use super::*;

/// Puts `child` first many times as one shared element, so that a copy of the message takes far more memory.
async fn repeated(
    message: RoutedStanza<Allocator>,
    child: &str,
    times: usize,
) -> TestResult<RoutedStanza<Allocator>> {
    let source = chat(ALICE, BOB, child).await?;
    let (view, source) = (message.resolve()?, source.resolve()?);
    let mut arena = Arena::try_new(Default::default())?;
    let child = source.children()?.next().ok_or("no child")??;
    let child = child.clone_in(&mut arena)?;
    let own = view
        .children()?
        .map(|own| own?.clone_in(&mut arena))
        .collect::<Result<Vec<_>, _>>()?;
    let mut builder = view.to_builder_in_filtered(&mut arena, |_| Ok(false))?;
    for child in iter::repeat_n(child, times).chain(own) {
        builder = builder.child(child)?;
    }
    let stanza = builder.build()?;
    Ok(RoutedStanza::from_parts(stanza, arena))
}

#[test]
fn a_message_without_room_for_the_recipients_id_is_delivered_as_it_is() -> TestResult {
    run(async {
        let text = "x".repeat(100_000);
        for (text, times) in [("", 65_535), (&*text, 90)] {
            for (to, stored) in [(BOB, 1), (ALICE, 0)] {
                let fixture = Fixture::new(&[ARCHIVE])?;
                fixture.accounts(&[ALICE, BOB]).await?;
                let alice = fixture.session("alice@localhost/desk").await?;
                let to_full = format!("{to}/phone");
                let recipient = fixture.session(&to_full).await?;
                let stanza = chat("alice@localhost/desk", &to_full, "").await?;
                let stanza = repeated(stanza, &format!("<a>{text}</a>"), times).await?;
                let sent = fixture.send(&Origin::Session(&alice), stanza).await?;

                assert!(matches!(sent, MessageDisposition::Done));
                let delivered = recipient.take_queued();
                assert_eq!(delivered.len(), 1);
                let view = delivered[0].stanza.resolve()?;
                assert_eq!(view.children()?.count(), times);
                assert!(fixture.ids(BOB).await?.is_empty());
                assert_eq!(fixture.ids(ALICE).await?.len(), stored);
                let mut reports = vec![(to.into(), ArchiveReport::TooLarge)];
                reports.extend((stored == 1).then(|| (ALICE.into(), STORED)));
                assert_eq!(fixture.archive.take_reports(), reports);
                drop((alice, recipient));
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn a_message_too_large_to_lose_a_claimed_id_is_stored_nowhere_and_refused() -> TestResult {
    run(async {
        let refused = Some(StanzaErrorCondition::PolicyViolation);
        for (claimed, kind, answer) in [
            (ALICE, "chat", refused),
            (BOB, "chat", refused),
            (BOB, "error", None),
        ] {
            let fixture = Fixture::new(&[ARCHIVE])?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let bob = fixture.session("bob@localhost/phone").await?;
            let (from, to) = ("alice@localhost/desk", "bob@localhost/phone");
            let stanza = message(kind, from, to, &stanza_id(claimed, "claimed")).await?;
            let filler = format!("<a>{}</a>", "x".repeat(100_000));
            let stanza = repeated(stanza, &filler, 90).await?;
            let sent = fixture.send(&Origin::Session(&alice), stanza).await?;
            assert_eq!(rejection(&sent), answer);
            assert!(bob.take_queued().is_empty());
            assert!(fixture.ids(ALICE).await?.is_empty());
            assert!(fixture.ids(BOB).await?.is_empty());
            drop((alice, bob));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_message_is_delivered_however_much_memory_its_addresses_take() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[ARCHIVE])?;
        fixture.accounts(&[BOB]).await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let (from, to) = ("carol@remote.test/desk", "bob@localhost/phone");
        let stanza = chat(from, to, &stanza_id("BOB@localhost", "forged")).await?;
        // Normalization makes this character three times as long.
        let by = format!("x@x/{}", "\u{1d160}".repeat(85));
        let origin = Origin::Remote {
            local: "localhost",
            remote: "remote.test",
        };
        let stanza = repeated(stanza, &stanza_id(&by, "kept"), 7_000).await?;
        fixture.send(&origin, stanza).await?;
        let delivered = bob.take_queued();
        assert_eq!(delivered.len(), 1);
        let ids = stanza_ids(&delivered[0].stanza)?;
        assert!(ids[..7_000].iter().all(|(_, id)| id == "kept"));
        assert_eq!(
            ids[7_000..],
            [(BOB.into(), fixture.ids(BOB).await?[0].to_string())]
        );
        drop(bob);
        fixture.finish().await
    })
}

#[test]
fn no_message_carries_an_id_in_the_name_of_a_party_that_archives() -> TestResult {
    run(async {
        let (desk, tablet) = ("alice@localhost/desk", "alice@localhost/tablet");
        let (phone, watch) = ("bob@localhost/phone", "bob@localhost/watch");
        for kind in ["chat", "normal", "groupchat", "headline", "error"] {
            for (from, to) in [
                (desk, phone),
                (desk, BOB),
                (desk, tablet),
                (desk, ALICE),
                ("carol@remote.test/desk", phone),
                ("carol@remote.test/desk", BOB),
                ("room@rooms.localhost/carol", phone),
                ("room@rooms.localhost/carol", BOB),
            ] {
                let case = format!("{kind} from {from} to {to}");
                let fixture = Fixture::new(&[MAM, CARBONS])?;
                fixture.accounts(&[ALICE, BOB]).await?;
                let mut sessions = Vec::new();
                for full in [desk, tablet, phone, watch] {
                    let session = fixture.session(full).await?;
                    come_online(&session, 0).await?;
                    sessions.push(session);
                }
                sessions[1].handle().tag(SessionTag::Carbons).await?;
                sessions[3].handle().tag(SessionTag::Carbons).await?;
                for session in &sessions {
                    session.take_queued();
                }
                let origin = match from {
                    _ if from == desk => Origin::Session(&sessions[0]),
                    "carol@remote.test/desk" => Origin::Remote {
                        local: "localhost",
                        remote: "remote.test",
                    },
                    _ => Origin::Service {
                        domain: "rooms.localhost",
                    },
                };
                let bare = |full: &str| full.split('/').next().map(str::to_uppercase);
                let sender = bare(from).ok_or("sender")?;
                let recipient = bare(to).ok_or("recipient")?;
                let of_sender = if from == desk { "forged" } else { "kept" };
                let children = [
                    "<body>x</body>".into(),
                    stanza_id(&sender, of_sender),
                    stanza_id(&recipient, "forged"),
                    stanza_id(&format!("{recipient}/"), "forged"),
                    stanza_id("room@muc.test", "kept"),
                ]
                .concat();
                let stanza = message(kind, from, to, &children).await?;
                fixture.send(&origin, stanza).await?;

                let mut direct = 0;
                for session in &sessions {
                    for entry in session.take_queued() {
                        let mut xml = String::new();
                        entry.stanza.resolve()?.write_xml(&mut xml)?;
                        assert!(xml.contains("kept"), "{case}: {xml}");
                        assert!(!xml.contains("forged"), "{case}: {xml}");
                        direct += usize::from(!xml.contains("urn:xmpp:carbons:2"));
                    }
                }
                let arrives = to.contains('/') || !matches!(kind, "groupchat" | "error");
                assert_eq!(direct > 0, arrives, "{case}");
                let mut stored = 0;
                for owner in [ALICE, BOB] {
                    for (_, record) in archive_records(&fixture.storage, owner).await? {
                        assert!(record.contains("kept"), "{case}: {record}");
                        assert!(!record.contains("forged"), "{case}: {record}");
                        stored += 1;
                    }
                }
                assert_eq!(stored > 0, matches!(kind, "chat" | "normal"), "{case}");
                drop(sessions);
                fixture.finish().await?;
            }
        }
        Ok(())
    })
}

#[test]
fn only_an_archiving_server_removes_the_ids_in_the_name_of_its_account() -> TestResult {
    run(async {
        let claims = [("ALICE@localhost", "1"), (BOB, "2"), (ALICE, "3")];
        for (names, stores, to, kept) in [
            (&[ARCHIVE][..], false, BOB, &[][..]),
            (&[], false, BOB, &claims),
            (&[ARCHIVE], false, "bob@plain.test", &claims[1..2]),
            (&[ARCHIVE], true, "bob@plain.test", &claims[1..2]),
        ] {
            let fixture = Fixture::preparing(names, move |_| Ok(stores.then(prepared_entry)))?;
            fixture.accounts(&[ALICE, BOB, "bob@plain.test"]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let bob = fixture.session(&format!("{to}/phone")).await?;
            let children = claims.map(|(by, id)| stanza_id(by, id)).concat();
            let stanza = chat("alice@localhost/desk", &format!("{to}/phone"), &children).await?;
            fixture.send(&Origin::Session(&alice), stanza).await?;
            let found = stanza_ids(&bob.take_queued()[0].stanza)?;
            let found = found.iter().map(|(by, id)| (&**by, &**id));
            assert_eq!(found.collect::<Vec<_>>(), kept, "{to}");
            drop((alice, bob));
            fixture.finish().await?;
        }
        Ok(())
    })
}
