// SPDX-License-Identifier: Apache-2.0

use lonewolf_extension::delivery::SessionTag;
use lonewolf_storage::WriteTransaction;
use lonewolf_storage::blocking::{BlockChange, BlockingWrites};
use lonewolf_storage::roster::RosterJid;

use super::*;
use crate::stages::ingress::rejection_reply;

fn xml(stanza: &RoutedStanza<Allocator>) -> TestResult<String> {
    let mut xml = String::new();
    stanza.resolve()?.write_xml(&mut xml)?;
    Ok(xml)
}

fn error_to_sender(disposition: MessageDisposition<Allocator>) -> TestResult<String> {
    let reply = match disposition {
        MessageDisposition::Reply(Reply::Built(reply)) => reply,
        MessageDisposition::Reply(Reply::Error {
            stanza,
            condition,
            application,
            text,
        }) => rejection_reply(&GlobalChunkAllocator, &stanza, condition, application, text)
            .map_err(|StageFailure| "the reply failed")?,
        MessageDisposition::Done => return Err("the message was not refused".into()),
    };
    xml(&reply)
}

fn claims() -> String {
    [
        "<body>Anon</body>".into(),
        stanza_id("BOB@localhost", "claimed"),
        stanza_id("room@muc.test", "kept"),
    ]
    .concat()
}

#[test]
fn an_error_returns_the_message_as_its_sender_wrote_it() -> TestResult {
    run(async {
        for from in [
            "alice@localhost/desk",
            "carol@remote.test/desk",
            "service.test",
        ] {
            for kind in [MessageType::Chat, MessageType::Groupchat] {
                let mut errors = Vec::new();
                for exists in [true, false] {
                    for names in [&[][..], &[ARCHIVE]] {
                        let fixture = Fixture::new(names)?;
                        fixture
                            .accounts(if exists { &[ALICE, BOB] } else { &[ALICE] })
                            .await?;
                        let alice = fixture.session("alice@localhost/desk").await?;
                        let origin = match from {
                            "service.test" => Origin::Service { domain: from },
                            "carol@remote.test/desk" => Origin::Remote {
                                local: "localhost",
                                remote: "remote.test",
                            },
                            _ => Origin::Session(&alice),
                        };
                        let stanza = chat(from, BOB, &claims()).await?;
                        let work = fixture.work.handle();
                        let stage = Stage {
                            router: &fixture.handle,
                            storage: &fixture.storage,
                            allocator: &GlobalChunkAllocator,
                            work: &work,
                        };
                        let refused = handle(&stage, &origin, stanza, kind)
                            .await
                            .map_err(|StageFailure| "the message stage failed")?;
                        errors.push(error_to_sender(refused)?);
                        assert_eq!(
                            fixture.ids(BOB).await?.len(),
                            usize::from(exists && !names.is_empty()),
                            "{from}"
                        );
                        drop(alice);
                        fixture.finish().await?;
                    }
                }
                assert!(errors[0].contains("id=\"claimed\""), "{}", errors[0]);
                for error in &errors[1..] {
                    assert_eq!(*error, errors[0], "{from}");
                }
            }
        }
        Ok(())
    })
}

#[test]
fn the_error_of_a_full_offline_queue_carries_no_id_of_the_recipient() -> TestResult {
    run(async {
        let mut errors = Vec::new();
        for names in [&[OFFLINE][..], &[ARCHIVE, OFFLINE]] {
            let fixture = Fixture::new(names)?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let origin = Origin::Session(&alice);
            let refused = loop {
                let stanza = chat("alice@localhost/desk", BOB, &claims()).await?;
                let sent = fixture.send(&origin, stanza).await?;
                if !matches!(sent, MessageDisposition::Done) {
                    break sent;
                }
            };
            errors.push(error_to_sender(refused)?);
            drop(alice);
            fixture.finish().await?;
        }
        assert_eq!(errors[0], errors[1]);
        Ok(())
    })
}

#[test]
fn the_error_of_a_block_that_arrived_later_carries_no_id_of_the_recipient() -> TestResult {
    run(async {
        let mut errors = Vec::new();
        for blocked_before in [true, false] {
            let fixture = Fixture::new(&[ARCHIVE, BLOCKING, OFFLINE])?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let origin = Origin::Session(&alice);
            let block = async || -> TestResult {
                let mut arena = Arena::try_new(Default::default())?;
                let blocked = Jid::parse_in(ALICE, &mut arena)?;
                let rules = [RosterJid::from(blocked.resolve(&arena)?)];
                let mut transaction = fixture.storage.begin_write().await?;
                transaction
                    .change_blocklist(&account(BOB)?, BlockChange::Block(&rules))
                    .await?;
                transaction.commit().await?;
                Ok(())
            };
            let stanza = chat("alice@localhost/desk", BOB, &claims()).await?;
            let refused = if blocked_before {
                block().await?;
                fixture.send(&origin, stanza).await?
            } else {
                let (gate, reached, resume) = Gate::new();
                *fixture.archive.gate.lock() = Some(gate);
                let message = Box::pin(fixture.send(&origin, stanza));
                let Either::Right((Ok(()), message)) = select(message, reached).await else {
                    return Err("the archive did not prepare an entry".into());
                };
                block().await?;
                resume.send(()).map_err(|()| "the message is gone")?;
                message.await?
            };
            errors.push(error_to_sender(refused)?);
            assert_eq!(fixture.ids(BOB).await?.len(), usize::from(!blocked_before));
            drop(alice);
            fixture.finish().await?;
        }
        assert_eq!(errors[0], errors[1]);
        Ok(())
    })
}

#[test]
fn a_carbons_copy_of_an_error_carries_no_id_of_the_recipient() -> TestResult {
    run(async {
        let mut copies = Vec::new();
        for names in [&[CARBONS][..], &[ARCHIVE, CARBONS]] {
            let fixture = Fixture::new(names)?;
            fixture.accounts(&[ALICE, BOB]).await?;
            let alice = fixture.session("alice@localhost/desk").await?;
            let tablet = fixture.session("alice@localhost/tablet").await?;
            tablet.handle().tag(SessionTag::Carbons).await?;
            let stanza = chat("alice@localhost/desk", BOB, &claims()).await?;
            let refused = fixture.send(&Origin::Session(&alice), stanza).await?;
            let reply = error_to_sender(refused)?;
            let [sent, error] = &tablet.take_queued()[..] else {
                return Err("expected a copy of the message and one of its error".into());
            };
            let sent = xml(&sent.stanza)?;
            assert!(!sent.contains("by=\"bob@localhost\""), "{sent}");
            assert_eq!(
                sent.contains("by=\"alice@localhost\""),
                names.contains(&ARCHIVE),
                "{sent}"
            );
            copies.push((reply, xml(&error.stanza)?));
            drop((alice, tablet));
            fixture.finish().await?;
        }
        assert_eq!(copies[0], copies[1]);
        Ok(())
    })
}
