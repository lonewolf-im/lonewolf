// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::mam::NAME as MAM;
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;

use super::*;

const BODY: &str = "<body>Anon</body>";

#[test]
fn a_blocked_message_is_stored_in_neither_archive() -> TestResult {
    run(async {
        let remote = "carol@remote.test";
        for (blocks, blocked, from) in [
            (Some(BOB), ALICE, ALICE),
            (Some(ALICE), BOB, ALICE),
            (Some(BOB), remote, remote),
            (None, BOB, ALICE),
            (None, BOB, remote),
        ] {
            let fixture = Fixture::new(&[MAM, BLOCKING])?;
            fixture.accounts(&[ALICE, BOB]).await?;
            if let Some(owner) = blocks {
                let mut arena = Arena::try_new(Default::default())?;
                let blocked = Jid::parse_in(blocked, &mut arena)?;
                let rules = [RosterJid::from(blocked.resolve(&arena)?)];
                let mut transaction = fixture.storage.begin_write().await?;
                transaction
                    .change_blocklist(&account(owner)?, BlockChange::Block(&rules))
                    .await?;
                transaction.commit().await?;
            }
            let alice = fixture.session("alice@localhost/desk").await?;
            let bob = fixture.session("bob@localhost/phone").await?;
            let origin = if from == remote {
                Origin::Remote {
                    local: "localhost",
                    remote: "remote.test",
                }
            } else {
                Origin::Session(&alice)
            };
            let stanza = chat(&format!("{from}/desk"), "bob@localhost/phone", BODY).await?;
            fixture.send(&origin, stanza).await?;

            let accepted = usize::from(blocks.is_none());
            let case = format!("{blocks:?} {from}");
            assert_eq!(bob.take_queued().len(), accepted, "{case}");
            assert_eq!(fixture.ids(BOB).await?.len(), accepted, "{case}");
            assert_eq!(
                fixture.ids(ALICE).await?.len(),
                if from == ALICE { accepted } else { 0 },
                "{case}"
            );
            drop((alice, bob));
            fixture.finish().await?;
        }
        Ok(())
    })
}

#[test]
fn a_message_that_no_entry_can_hold_is_delivered_without_an_id() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[MAM])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        let children = format!("{BODY}<a xml:space='wide'/>{}", stanza_id(BOB, "forged"));
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", &children).await?;
        let sent = fixture.send(&Origin::Session(&alice), stanza).await?;
        assert!(matches!(sent, MessageDisposition::Done));
        let delivered = bob.take_queued();
        assert_eq!(delivered.len(), 1);
        assert!(stanza_ids(&delivered[0].stanza)?.is_empty());
        assert!(fixture.ids(ALICE).await?.is_empty());
        assert!(fixture.ids(BOB).await?.is_empty());
        drop((alice, bob));
        fixture.finish().await
    })
}

#[test]
fn a_message_of_many_elements_has_an_entry_for_both_parties() -> TestResult {
    run(async {
        let fixture = Fixture::new(&[MAM])?;
        fixture.accounts(&[ALICE, BOB]).await?;
        let alice = fixture.session("alice@localhost/desk").await?;
        let children = format!("{BODY}<a xmlns='urn:a'>{}</a>", "<a/>".repeat(17_000));
        let stanza = chat("alice@localhost/desk", "bob@localhost/phone", &children).await?;
        let bob = fixture.session("bob@localhost/phone").await?;
        fixture.send(&Origin::Session(&alice), stanza).await?;
        assert_eq!(bob.take_queued().len(), 1);
        assert_eq!(fixture.ids(ALICE).await?.len(), 1);
        assert_eq!(fixture.ids(BOB).await?.len(), 1);
        drop((alice, bob));
        fixture.finish().await
    })
}
