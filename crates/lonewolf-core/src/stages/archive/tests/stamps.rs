// SPDX-License-Identifier: Apache-2.0

use lonewolf_xmpp::stanza::Element;

use super::*;

/// Adds children that share one element, so that a copy of the message takes far more memory.
async fn repeated(
    to: &str,
    claims: &str,
    text: &str,
    times: usize,
) -> TestResult<RoutedStanza<Allocator>> {
    let message = chat("alice@localhost/desk", to, claims).await?;
    let mut arena = Arena::try_new(Default::default())?;
    let child = Element::builder_in("a", "urn:a", &mut arena)?
        .text(text)?
        .build()?;
    let mut builder = message.resolve()?.to_builder_in(&mut arena)?;
    for _ in 0..times {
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
                let stanza = repeated(&to_full, "", text, times).await?;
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
fn a_message_too_large_to_lose_a_claimed_id_is_refused_and_stored_nowhere() -> TestResult {
    run(async {
        for claimed in [ALICE, BOB] {
            let fixture = Fixture::new(&[ARCHIVE])?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let text = "x".repeat(100_000);
            let stanza = repeated(BOB, &stanza_id(claimed, "claimed"), &text, 90).await?;
            let sent = fixture.send(&Origin::Session(&alice), stanza).await?;
            let refused = Some(StanzaErrorCondition::PolicyViolation);
            assert_eq!(rejection(&sent), refused);
            assert!(fixture.ids(ALICE).await?.is_empty());
            assert!(fixture.ids(BOB).await?.is_empty());
            drop(alice);
            fixture.finish().await?;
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
