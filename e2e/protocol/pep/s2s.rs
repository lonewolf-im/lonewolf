// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::xml::Element;
use crate::support::{PASSWORD, TestResult};

use super::fixtures::{
    EXTENSIONS, INFO, OWNER, PUBSUB, TUNE, announce_from, answer_from, assert_refused,
    check_notification, close, expect_contact_request, expect_news, expect_silence, item, publish,
    publishing, receive_raw, remove_contact, request_in, start_with_contact, verification, want,
};

#[test]
fn a_remote_stranger_cannot_tell_a_service_from_a_missing_account() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: "'roster'".into(),
            b_extensions: EXTENSIONS.into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("romeo", PASSWORD)?;
    pair.b.create_account("alice", PASSWORD)?;
    let mut romeo = pair.a.connect("romeo", PASSWORD, "desk")?;
    let mut alice = pair.b.connect("alice", PASSWORD, "desk")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    for (namespace, kind, actions) in [
        (PUBSUB, "set", publishing("tune", "2", TUNE)),
        (
            PUBSUB,
            "set",
            "<retract node='tune'><item id='1'/></retract>".into(),
        ),
        (PUBSUB, "get", "<items node='tune'/>".into()),
        (PUBSUB, "get", "<items node='missing'/>".into()),
        (PUBSUB, "set", "<create node='tune'/>".into()),
        (OWNER, "get", "<configure node='tune'/>".into()),
        (OWNER, "get", "<configure node='missing'/>".into()),
        (OWNER, "get", "<default/>".into()),
        (OWNER, "set", "<purge node='tune'/>".into()),
        (OWNER, "set", "<delete node='tune'/>".into()),
    ] {
        romeo.send(&request_in(namespace, kind, Some("alice@b.test"), &actions))?;
        let hidden = receive_raw(&mut romeo)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        romeo.send(&request_in(namespace, kind, Some("ghost@b.test"), &actions))?;
        let missing = receive_raw(&mut romeo)?;
        assert_eq!(hidden, missing.replace("ghost@", "alice@"));
    }

    alice.send("<presence type='subscribed' to='romeo@a.test'/>")?;
    crate::support::barrier(&mut alice)?;
    romeo.send("<presence type='subscribe' to='alice@b.test'/>")?;
    for (namespace, kind, actions) in [
        (PUBSUB, "get", "<items node='tune'/>"),
        (OWNER, "set", "<delete node='tune'/>"),
    ] {
        romeo.send(&request_in(namespace, kind, Some("alice@b.test"), actions))?;
        let mut reply = romeo.receive()?;
        while reply.name == "presence" {
            reply = romeo.receive()?;
        }
        assert_refused(&reply, ("auth", "forbidden", None))?;
    }
    romeo.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

fn receive_other_than_presence(peer: &mut RawS2sPeer) -> TestResult<Element> {
    loop {
        let stanza = peer.receive()?;
        if stanza.name != "presence" {
            return Ok(stanza);
        }
    }
}

#[test]
fn a_contact_on_another_server_receives_new_items_and_the_last_one() -> TestResult {
    const BOB: &str = "bob@b.test/desk";
    const TO_BOB: [&str; 3] = ["alice@a.test", BOB, "alice@a.test/desk"];
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let ver = verification(&["tune", "waited"]);
    // The items of a node come in the order of the node names, so this one shows that nothing else is on its way.
    let waited = |peer: &mut RawS2sPeer| -> TestResult {
        let message = receive_other_than_presence(peer)?;
        let (_, stamp) = check_notification(&message, TO_BOB, &item("waited", "1"))?;
        assert!(stamp.is_some());
        Ok(())
    };
    publish(&mut alice, "waited", "1", TUNE)?;
    announce_from(&mut peer, BOB, &ver)?;
    let id = expect_contact_request(&mut peer, BOB, &ver)?;
    answer_from(&mut peer, BOB, &id, &["tune", "waited"])?;
    waited(&mut peer)?;
    let mut phone = fixture.suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, "alice@a.test/phone", &["end"], &[])?;

    publish(&mut alice, "tune", "1", TUNE)?;
    let (id, stamp) = check_notification(
        &receive_other_than_presence(&mut peer)?,
        TO_BOB,
        &item("tune", "1"),
    )?;
    assert_eq!(stamp, None);
    for from in [BOB, "bob@b.test"] {
        peer.send(&format!(
            "<message type='error' id='{id}' from='{from}' to='alice@a.test'><error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></message>"
        ))?;
    }
    peer.send(&format!(
        "<presence type='unavailable' from='{BOB}' to='alice@a.test'/>"
    ))?;
    fixture
        .suite
        .wait_for_metric("lonewolf_pep_tracked_resources{origin=\"remote\"} 0")?;
    expect_silence(&mut alice)?;
    expect_silence(&mut phone)?;

    publish(&mut alice, "tune", "2", TUNE)?;
    announce_from(&mut peer, BOB, &ver)?;
    let (_, stamp) = check_notification(
        &receive_other_than_presence(&mut peer)?,
        TO_BOB,
        &item("tune", "2"),
    )?;
    assert!(stamp.is_some());
    waited(&mut peer)?;
    publish(&mut alice, "tune", "3", TUNE)?;
    let (_, stamp) = check_notification(
        &receive_other_than_presence(&mut peer)?,
        TO_BOB,
        &item("tune", "3"),
    )?;
    assert_eq!(stamp, None);

    remove_contact(&mut alice, "bob@b.test")?;
    publish(&mut alice, "tune", "4", TUNE)?;
    publish(&mut alice, "end", "1", TUNE)?;
    expect_news(
        &mut phone,
        ["alice@a.test", "alice@a.test/phone", "alice@a.test/desk"],
        &item("end", "1"),
    )?;
    close([alice, phone])?;
    peer.send(&format!(
        "<iq type='get' id='last' from='b.test' to='a.test'><query xmlns='{INFO}'/></iq>"
    ))?;
    let reply = receive_other_than_presence(&mut peer)?;
    assert_eq!(reply.attribute("id"), Some("last"), "{reply:?}");
    peer.close()?;
    fixture.stop()
}
