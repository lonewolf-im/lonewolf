// SPDX-License-Identifier: Apache-2.0

use crate::blocking::change_rule;
use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::xml::Element;
use crate::support::{Client, PASSWORD, TestResult, barrier};

use super::avatar::{DATA, PHOTO_BYTES, picture};
use super::fixtures::{
    EXTENSIONS, INFO, OWNER, PUBSUB, TUNE, announce_from, answer_from, ask_at, assert_refused,
    assert_subscribed, check_notification, close, commits, create, expect_contact_request,
    expect_news, expect_silence, item, item_with, page_of, publish, publishing, receive_raw,
    receive_subscribed_item, remove_contact, request, request_in, retrieve_from,
    start_with_contact, stored, subscribe_to_items, subscription, unsubscribe, user, verification,
    want, write_transactions,
};

const BOB: &str = "bob@b.test/desk";
const TO_BOB: [&str; 3] = ["alice@a.test", BOB, "alice@a.test/desk"];

#[test]
fn a_remote_sender_reads_a_service_only_as_a_contact() -> TestResult {
    const ALICE: &str = "alice@b.test";
    const ROMEO: &str = "romeo@a.test/desk";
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
    create(&mut alice, "open", &[("pubsub#access_model", "open")])?;
    publish(&mut alice, "open", "1", TUNE)?;
    let before = write_transactions(&pair.b)?;
    for (namespace, kind, actions) in [
        (PUBSUB, "set", publishing("tune", "2", TUNE)),
        (PUBSUB, "set", subscription("subscribe", "tune", ROMEO)),
        (PUBSUB, "set", subscription("subscribe", "missing", ROMEO)),
        (PUBSUB, "set", subscription("unsubscribe", "open", ROMEO)),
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
    let subscribe = subscription("subscribe", "open", ROMEO);
    assert_refused(
        &ask_at(&mut romeo, Some(ALICE), PUBSUB, "set", &subscribe)?,
        (
            "auth",
            "not-authorized",
            Some("presence-subscription-required"),
        ),
    )?;
    assert_eq!(write_transactions(&pair.b)?, before);
    let open = retrieve_from(&mut romeo, Some(ALICE), "<items node='open'/>")?;
    assert_eq!(open.ids(), ["1"]);

    alice.send("<presence type='subscribed' to='romeo@a.test'/>")?;
    barrier(&mut alice)?;
    romeo.send("<presence type='subscribe' to='alice@b.test'/>")?;
    let delete = "<delete node='tune'/>";
    let reply = ask_at(&mut romeo, Some(ALICE), OWNER, "set", delete)?;
    assert_refused(&reply, ("auth", "forbidden", None))?;
    let tune = retrieve_from(&mut romeo, Some(ALICE), "<items node='tune'/>")?;
    assert_eq!(tune.ids(), ["1"]);

    let to_romeo = [ALICE, ROMEO, "alice@b.test/desk"];
    romeo.send("<presence/>")?;
    subscribe_to_items(&mut romeo, to_romeo, "tune", &item("tune", "1"))?;
    publish(&mut alice, "tune", "2", TUNE)?;
    expect_news(&mut romeo, to_romeo, &item("tune", "2"))?;
    assert!(unsubscribe(&mut romeo, ALICE, "tune", ROMEO)?);
    publish(&mut alice, "tune", "3", TUNE)?;
    expect_silence(&mut romeo)?;
    close([romeo, alice])?;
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

/// Checks that nothing but presence reached the peer before the reply to this request.
fn expect_nothing_more(peer: &mut RawS2sPeer) -> TestResult {
    peer.send(&format!(
        "<iq type='get' id='silence' from='b.test' to='a.test'><query xmlns='{INFO}'/></iq>"
    ))?;
    let reply = receive_other_than_presence(peer)?;
    assert_eq!(reply.attribute("id"), Some("silence"), "{reply:?}");
    Ok(())
}

/// Connects a client of Alice that wants the node `end`, and takes its presence from the peer.
fn connect_phone(fixture: &SingleServer, peer: &mut RawS2sPeer) -> TestResult<Client> {
    let mut phone = fixture.suite.connect("alice", PASSWORD, "phone")?;
    want(&mut phone, "alice@a.test/phone", &["end"], &[])?;
    expect_nothing_more(peer)?;
    Ok(phone)
}

/// Returns when every earlier change of Alice went out.
fn wait_for_turns(alice: &mut Client, phone: &mut Client, id: &str) -> TestResult {
    publish(alice, "end", id, TUNE)?;
    let to_phone = ["alice@a.test", "alice@a.test/phone", "alice@a.test/desk"];
    expect_news(phone, to_phone, &item("end", id))?;
    Ok(())
}

#[test]
fn a_contact_on_another_server_receives_new_items_and_the_last_one() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let mut phone = connect_phone(&fixture, &mut peer)?;
    let ver = verification(&["tune", "waited"]);
    // The items of a node come in the order of the node names, so this one shows that nothing else is on its way.
    let waited = |peer: &mut RawS2sPeer| -> TestResult {
        let message = receive_other_than_presence(peer)?;
        let (_, stamp) = check_notification(&message, TO_BOB, &item("waited", "1"))?;
        assert!(stamp.is_some());
        Ok(())
    };
    publish(&mut alice, "waited", "1", TUNE)?;
    wait_for_turns(&mut alice, &mut phone, "1")?;
    announce_from(&mut peer, BOB, &ver)?;
    let id = expect_contact_request(&mut peer, BOB, &ver)?;
    answer_from(&mut peer, BOB, &id, &["tune", "waited"])?;
    waited(&mut peer)?;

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
    wait_for_turns(&mut alice, &mut phone, "2")?;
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
    wait_for_turns(&mut alice, &mut phone, "3")?;
    close([alice, phone])?;
    peer.send(&format!(
        "<iq type='get' id='last' from='b.test' to='a.test'><query xmlns='{INFO}'/></iq>"
    ))?;
    let reply = receive_other_than_presence(&mut peer)?;
    assert_eq!(reply.attribute("id"), Some("last"), "{reply:?}");
    peer.close()?;
    fixture.stop()
}

/// Alice approves Bob after his client announced its capabilities and she published an item.
fn approve_while_online(ver: &str) -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture = SingleServer::start_bidirectional_with_extensions("", EXTENSIONS)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    alice.send("<presence type='subscribe' to='bob@b.test'/>")?;
    let request = peer.receive()?;
    assert_eq!(request.attribute("type"), Some("subscribe"), "{request:?}");
    peer.send("<presence type='subscribed' from='bob@b.test' to='alice@a.test'/>")?;
    announce_from(&mut peer, BOB, ver)?;
    fixture
        .suite
        .wait_for_metric("lonewolf_pep_tracked_resources{origin=\"remote\"} 1")?;
    publish(&mut alice, "tune", "1", TUNE)?;

    alice.send("<presence type='subscribed' to='bob@b.test'/>")?;
    barrier(&mut alice)?;
    peer.send("<presence type='subscribe' from='bob@b.test' to='alice@a.test'/>")?;
    let approval = peer.receive()?;
    assert_eq!(approval.name, "presence", "{approval:?}");
    assert_eq!(approval.attribute("type"), Some("subscribed"));
    Ok((fixture, peer, alice))
}

fn send_subscription(peer: &mut RawS2sPeer, node: &str, jid: &str) -> TestResult {
    peer.send(&format!(
        "<iq type='set' id='pep' from='{jid}' to='alice@a.test'><pubsub xmlns='{PUBSUB}'>{}</pubsub></iq>",
        subscription("subscribe", node, jid)
    ))
}

fn subscribe_from(peer: &mut RawS2sPeer, jid: &str) -> TestResult<Element> {
    send_subscription(peer, "tune", jid)?;
    receive_other_than_presence(peer)
}

/// Receives an IQ stanza and a message, which can come in either order.
fn receive_iq_and_message(peer: &mut RawS2sPeer) -> TestResult<[Element; 2]> {
    let mut received = [peer.receive()?, peer.receive()?];
    received.sort_by(|one, other| one.name.cmp(&other.name));
    assert_eq!(received[0].name, "iq", "{received:?}");
    Ok(received)
}

#[test]
fn a_contact_on_another_server_that_is_approved_while_online_receives_the_next_item() -> TestResult
{
    let ver = verification(&["tune"]);
    let (mut fixture, mut peer, mut alice) = approve_while_online(&ver)?;
    publish(&mut alice, "tune", "2", TUNE)?;
    let id = expect_contact_request(&mut peer, BOB, &ver)?;
    answer_from(&mut peer, BOB, &id, &["tune"])?;
    let (_, stamp) = check_notification(&peer.receive()?, TO_BOB, &item("tune", "2"))?;
    assert!(stamp.is_some());
    publish(&mut alice, "tune", "3", TUNE)?;
    let (_, stamp) = check_notification(&peer.receive()?, TO_BOB, &item("tune", "3"))?;
    assert_eq!(stamp, None);
    close([alice])?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_subscribed_contact_that_is_approved_while_online_receives_the_next_item() -> TestResult {
    let ver = verification(&["tune"]);
    let (mut fixture, mut peer, mut alice) = approve_while_online(&ver)?;
    send_subscription(&mut peer, "tune", BOB)?;
    let [reply, news] = receive_iq_and_message(&mut peer)?;
    assert_subscribed(&reply, "tune", BOB)?;
    let (_, stamp) = check_notification(&news, TO_BOB, &item("tune", "1"))?;
    assert!(stamp.is_some());

    publish(&mut alice, "tune", "2", TUNE)?;
    let [request, news] = receive_iq_and_message(&mut peer)?;
    let (_, stamp) = check_notification(&news, TO_BOB, &item("tune", "2"))?;
    assert_eq!(stamp, None);
    let id = request.attribute("id").ok_or("missing id")?;
    answer_from(&mut peer, BOB, id, &["tune"])?;
    let (_, stamp) = check_notification(&peer.receive()?, TO_BOB, &item("tune", "2"))?;
    assert!(stamp.is_some());

    publish(&mut alice, "tune", "3", TUNE)?;
    let (_, stamp) = check_notification(&peer.receive()?, TO_BOB, &item("tune", "3"))?;
    assert_eq!(stamp, None);
    assert_subscribed(&subscribe_from(&mut peer, BOB)?, "tune", BOB)?;
    close([alice])?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn every_client_of_a_contact_gets_the_newest_item_when_there_are_more_than_can_be_asked_at_once()
-> TestResult {
    const CLIENTS: usize = 6;
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let mut phone = connect_phone(&fixture, &mut peer)?;
    publish(&mut alice, "tune", "1", TUNE)?;
    wait_for_turns(&mut alice, &mut phone, "1")?;
    let client = |index: usize| format!("bob@b.test/{index}");
    let nodes = |index: usize| ["tune".to_owned(), format!("x{index}")];
    for index in 0..CLIENTS {
        let ver = verification(&nodes(index).each_ref().map(String::as_str));
        announce_from(&mut peer, &client(index), &ver)?;
    }
    let mut asked = Vec::new();
    let mut told = Vec::new();
    while told.len() < CLIENTS {
        let stanza = peer.receive()?;
        let to = stanza.attribute("to").ok_or("missing address")?.to_owned();
        if stanza.name == "iq" {
            let index = to.rsplit('/').next().ok_or("missing resource")?.parse()?;
            let id = stanza.attribute("id").ok_or("missing id")?;
            let nodes = nodes(index);
            answer_from(&mut peer, &to, id, &nodes.each_ref().map(String::as_str))?;
            asked.push(to);
        } else {
            let route = ["alice@a.test", &to, "alice@a.test/desk"];
            let (_, stamp) = check_notification(&stanza, route, &item("tune", "1"))?;
            assert!(stamp.is_some());
            told.push(to);
        }
    }
    for mut reached in [asked, told] {
        reached.sort_unstable();
        assert!(reached.into_iter().eq((0..CLIENTS).map(client)));
    }
    expect_nothing_more(&mut peer)?;
    close([alice, phone])?;
    let presence = peer.receive()?;
    assert_eq!(
        presence.attribute("type"),
        Some("unavailable"),
        "{presence:?}"
    );
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_contact_that_is_blocked_while_its_client_waits_is_not_asked() -> TestResult {
    let extensions = format!("{EXTENSIONS}, 'blocking'");
    let mut fixture = SingleServer::start_bidirectional_with_extensions("", &extensions)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    for contact in ["carol", "dave", "bob"] {
        alice.send(&format!(
            "<presence type='subscribed' to='{contact}@b.test'/>"
        ))?;
        barrier(&mut alice)?;
        peer.send(&format!(
            "<presence type='subscribe' from='{contact}@b.test' to='alice@a.test'/>"
        ))?;
        let approval = peer.receive()?;
        assert_eq!(approval.attribute("type"), Some("subscribed"));
    }
    let mut first = String::new();
    for client in [
        "carol@b.test/1",
        "carol@b.test/2",
        "dave@b.test/1",
        "dave@b.test/2",
    ] {
        let ver = verification(&[client]);
        announce_from(&mut peer, client, &ver)?;
        let id = expect_contact_request(&mut peer, client, &ver)?;
        if first.is_empty() {
            first = id;
        }
    }
    let queries =
        |outcome: &str| format!("lonewolf_pep_capability_queries_total{{outcome=\"{outcome}\"}} 1");
    announce_from(&mut peer, BOB, &verification(&["tune"]))?;
    fixture.suite.wait_for_metric(&queries("skipped"))?;
    change_rule(&mut alice, "block", "bob@b.test")?;
    answer_from(&mut peer, "carol@b.test/1", &first, &["carol@b.test/1"])?;
    fixture.suite.wait_for_metric(&queries("verified"))?;
    fixture.suite.wait_for_metric(&queries("error"))?;
    expect_nothing_more(&mut peer)?;
    close([alice])?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_node_takes_a_bounded_number_of_subscriptions_and_makes_room_only_for_known_contacts()
-> TestResult {
    const CONTACTS: usize = 65;
    let mut fixture = SingleServer::start_bidirectional_with_extensions("", EXTENSIONS)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    create(&mut alice, "tune", &[])?;
    for contact in 0..CONTACTS {
        alice.send(&format!(
            "<presence type='subscribed' to='u{contact}@b.test'/>"
        ))?;
    }
    barrier(&mut alice)?;
    for contact in 0..CONTACTS {
        peer.send(&format!(
            "<presence type='subscribe' from='u{contact}@b.test' to='alice@a.test'/>"
        ))?;
        let approval = peer.receive()?;
        assert_eq!(approval.attribute("type"), Some("subscribed"));
    }
    let subscribe = |peer: &mut RawS2sPeer, contact: usize, resource: usize| {
        let jid = format!("u{contact}@b.test/{resource}");
        TestResult::Ok((subscribe_from(peer, &jid)?, jid))
    };
    for contact in 0..CONTACTS - 1 {
        for resource in 0..4 {
            let (reply, jid) = subscribe(&mut peer, contact, resource)?;
            assert_subscribed(&reply, "tune", &jid)?;
        }
    }
    let (reply, _) = subscribe(&mut peer, CONTACTS - 1, 0)?;
    assert_refused(
        &reply,
        ("wait", "policy-violation", Some("too-many-subscriptions")),
    )?;
    let (reply, jid) = subscribe(&mut peer, 0, 4)?;
    assert_subscribed(&reply, "tune", &jid)?;
    for (outcome, count) in [("ok", 257), ("limit", 1)] {
        fixture.suite.wait_for_metric(&format!(
            "lonewolf_pep_requests_total{{operation=\"subscribe\",outcome=\"{outcome}\"}} {count}"
        ))?;
    }

    // The subscriptions of contacts take turns, so this item comes when the others found none.
    publish(&mut alice, "settled", "1", TUNE)?;
    let settled = "u0@b.test/settled";
    send_subscription(&mut peer, "settled", settled)?;
    receive_subscribed_item(
        || receive_other_than_presence(&mut peer),
        ["alice@a.test", settled, "alice@a.test/desk"],
        "settled",
        &item("settled", "1"),
    )?;

    publish(&mut alice, "tune", "1", TUNE)?;
    let mut recipients = Vec::new();
    for _ in 0..256 {
        let message = receive_other_than_presence(&mut peer)?;
        recipients.push(message.attribute("to").unwrap_or_default().to_owned());
    }
    recipients.sort_unstable();
    recipients.dedup();
    assert_eq!(recipients.len(), 256);
    assert!(!recipients.iter().any(|jid| jid == "u0@b.test/0"));
    close([alice])?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_repeated_subscription_from_another_server_is_not_written() -> TestResult {
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    create(&mut alice, "tune", &[])?;
    let before = commits(&fixture.suite)?;
    for _ in 0..2 {
        assert_subscribed(&subscribe_from(&mut peer, BOB)?, "tune", BOB)?;
        assert_eq!(commits(&fixture.suite)?, before + 1);
    }
    close([alice])?;
    peer.close()?;
    fixture.stop()
}

#[test]
fn a_photo_reaches_a_contact_on_another_server() -> TestResult {
    const ALICE: &str = "alice@a.test";
    let (mut fixture, mut peer, mut alice) = start_with_contact()?;
    let mut phone = connect_phone(&fixture, &mut peer)?;
    let (id, data) = picture(PHOTO_BYTES);
    publish(&mut alice, DATA, &id, &data)?;
    wait_for_turns(&mut alice, &mut phone, "1")?;

    let ver = verification(&[DATA]);
    announce_from(&mut peer, BOB, &ver)?;
    let query = expect_contact_request(&mut peer, BOB, &ver)?;
    answer_from(&mut peer, BOB, &query, &[DATA])?;
    let last = receive_other_than_presence(&mut peer)?;
    let (_, stamp) = check_notification(&last, TO_BOB, &item_with(DATA, &id, &data))?;
    assert!(stamp.is_some());

    let (id, data) = picture(PHOTO_BYTES - 1);
    publish(&mut alice, DATA, &id, &data)?;
    let news = receive_other_than_presence(&mut peer)?;
    let (_, stamp) = check_notification(&news, TO_BOB, &item_with(DATA, &id, &data))?;
    assert_eq!(stamp, None);

    let wanted = format!("<items node='{DATA}'><item id='{id}'/></items>");
    let request = request("get", Some(ALICE), &wanted);
    peer.send(&request.replacen("<iq ", &format!("<iq from='{BOB}' "), 1))?;
    let page = page_of(receive_other_than_presence(&mut peer)?)?;
    page.items.assert_xml(&format!(
        "<items xmlns='{PUBSUB}' node='{DATA}'><item id='{id}'>{}</item></items>",
        stored(&data)
    ))?;
    close([alice, phone])?;
    expect_nothing_more(&mut peer)?;
    peer.close()?;
    fixture.stop()
}

/// Connects contacts of Alice who all want the node `tune`.
fn start_with_contacts(
    options: &str,
    contacts: usize,
) -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture = SingleServer::start_bidirectional_with_extensions(options, EXTENSIONS)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    let ver = verification(&["tune"]);
    let client = |contact: usize| format!("u{contact}@b.test/desk");
    for contact in 0..contacts {
        alice.send(&format!(
            "<presence type='subscribed' to='u{contact}@b.test'/>"
        ))?;
        barrier(&mut alice)?;
        peer.send(&format!(
            "<presence type='subscribe' from='u{contact}@b.test' to='alice@a.test'/>"
        ))?;
        let approval = peer.receive()?;
        assert_eq!(approval.attribute("type"), Some("subscribed"));
        announce_from(&mut peer, &client(contact), &ver)?;
        if contact == 0 {
            let id = expect_contact_request(&mut peer, &client(contact), &ver)?;
            answer_from(&mut peer, &client(contact), &id, &["tune"])?;
        }
    }
    fixture.suite.wait_for_metric(&format!(
        "lonewolf_pep_tracked_resources{{origin=\"remote\"}} {contacts}"
    ))?;
    expect_nothing_more(&mut peer)?;
    Ok((fixture, peer, alice))
}

fn notifications(body: &str, outcome: &str) -> usize {
    let series =
        format!("lonewolf_pep_notifications_total{{kind=\"item\",outcome=\"{outcome}\"}} ");
    body.lines()
        .find_map(|line| line.strip_prefix(&series)?.parse().ok())
        .unwrap_or_default()
}

#[test]
fn messages_find_room_beside_the_notifications_to_a_server_that_does_not_read() -> TestResult {
    const CONTACTS: usize = 64;
    let options = "[limits.s2s]\nmax_queued_stanzas_per_link = 8";
    let (mut fixture, mut peer, mut alice) = start_with_contacts(options, CONTACTS)?;
    let mut carol = user(&fixture.suite, "carol")?;
    let payload = format!("<tune xmlns='urn:t'>{}</tune>", "x".repeat(200_000));
    let mut published = 0;
    let mut delivered = 0;
    loop {
        publish(&mut alice, "tune", "1", &payload)?;
        published += CONTACTS;
        let body = fixture.suite.wait_for_metrics("notifications", |body| {
            notifications(body, "delivered") + notifications(body, "busy") == published
        })?;
        let before = std::mem::replace(&mut delivered, notifications(&body, "delivered"));
        if delivered == before {
            break;
        }
    }

    let messages = ["1", "2", "3", "4"];
    for id in messages {
        carol.send(&format!(
            "<message type='chat' to='dave@b.test/desk' id='{id}'><body>hi</body></message>"
        ))?;
    }
    expect_silence(&mut carol)?;
    for _ in 0..delivered {
        let message = receive_other_than_presence(&mut peer)?;
        assert_eq!(message.attribute("type"), Some("headline"));
    }
    for id in messages {
        let message = receive_other_than_presence(&mut peer)?;
        assert_eq!(message.attribute("id"), Some(id));
    }
    close([alice, carol])?;
    expect_nothing_more(&mut peer)?;
    peer.close()?;
    fixture.stop()
}
