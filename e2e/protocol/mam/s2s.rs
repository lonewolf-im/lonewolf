// SPDX-License-Identifier: Apache-2.0

use super::{HELLO, MAM, condition, forbidden, request, stamp, stanza_id, stored_ids};
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::federation::workflow::ACCOUNTS;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult};

fn options() -> PairOptions {
    PairOptions {
        b_extensions: "'mam'".into(),
        ..PairOptions::default()
    }
}

#[test]
fn a_message_from_another_server_carries_the_archive_id_of_its_recipient() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, options())?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let (aj, bj) = (format!("{an}@{ad}"), format!("{bn}@{bd}"));
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    let claims = format!(
        "{}{}",
        stamp(&bj.to_uppercase(), "forged"),
        stamp(&aj, "own")
    );
    a.send(&format!(
        "<message type='chat' to='{bj}/phone' id='m1'>{HELLO}{claims}</message>"
    ))?;
    let received = b.receive()?;
    let claimed = received
        .children
        .iter()
        .filter(|child| child.name == "stanza-id")
        .map(|child| child.attribute("by"))
        .collect::<Vec<_>>();
    assert_eq!(claimed, [Some(&*aj), Some(&*bj)]);
    let id = received
        .children
        .last()
        .and_then(|child| child.attribute("id"))
        .ok_or("no ID")?
        .to_owned();

    b.send(&format!(
        "<message type='chat' to='{aj}/desk' id='m2'>{HELLO}</message>"
    ))?;
    let answer = a.receive()?;
    assert!(stanza_id(&answer, &aj).is_err());
    assert!(stanza_id(&answer, &bj).is_err());
    a.close()?;
    b.close()?;
    pair.stop()?;
    let stored = stored_ids(&mut pair.b, &bj)?;
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0], id);
    Ok(())
}

#[test]
fn another_server_gets_no_id_in_the_name_of_an_account_that_archives() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let options = PairOptions {
        a_extensions: "'mam'".into(),
        ..PairOptions::default()
    };
    let mut pair = FederatedPair::start(ad, bd, options)?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let (aj, bj) = (format!("{an}@{ad}"), format!("{bn}@{bd}"));
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    let error = "<error type='cancel'><gone xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error>";
    for (kind, error) in [("chat", ""), ("error", error)] {
        a.send(&format!(
            "<message type='{kind}' to='{bj}/phone' id='m1'>{HELLO}{}{}{error}</message>",
            stamp(&aj.to_uppercase(), "forged"),
            stamp("room@muc.test", "kept"),
        ))?;
        assert_eq!(stanza_id(&b.receive()?, "room@muc.test")?, "kept");
    }
    a.close()?;
    b.close()?;
    pair.stop()?;
    assert_eq!(stored_ids(&mut pair.a, &aj)?.len(), 1);
    Ok(())
}

#[test]
fn a_message_without_room_for_an_id_arrives_and_the_stream_goes_on() -> TestResult {
    let mut server = SingleServer::start_bidirectional_with_extensions("", "'disco', 'mam'")?;
    let mut peer = authenticated(&server)?;
    server.suite.create_account("alice", PASSWORD)?;
    let mut alice = server.suite.connect("alice", PASSWORD, "phone")?;
    let store = "<store xmlns='urn:xmpp:hints'/>";
    let dense = "<a xmlns='u' b=''>t<c d=''/>t<c d=''/>t<c d=''/></a>".repeat(3_620);
    let plain = "<a xmlns='u'/>".repeat(475);
    let head = "<message from='carol@b.test/desk' to='alice@a.test/phone' type='chat'";
    peer.send(&format!(
        "{head} id='large' pad='{}'>{store}{dense}{plain}</message>",
        "p".repeat(200_000)
    ))?;
    peer.send(&format!("{head} id='next'>{HELLO}</message>"))?;
    let large = alice.receive()?;
    assert_eq!(large.attribute("id"), Some("large"));
    assert_eq!(large.children.len(), 4_096);
    assert!(large.children.iter().all(|child| child.name != "stanza-id"));
    let next = alice.receive()?;
    assert_eq!(next.attribute("id"), Some("next"));
    let id = stanza_id(&next, "alice@a.test")?;
    alice.close()?;
    drop(peer);
    assert_eq!(stored_ids(&mut server.suite, "alice@a.test")?, [id]);
    Ok(())
}

#[test]
fn a_message_whose_addresses_take_much_memory_arrives_and_the_stream_goes_on() -> TestResult {
    let limits = "[limits.s2s]\nmax_stanza_bytes = 4194304";
    let server = SingleServer::start_bidirectional_with_extensions(limits, "'disco', 'mam'")?;
    let mut peer = authenticated(&server)?;
    server.suite.create_account("alice", PASSWORD)?;
    let mut alice = server.suite.connect("alice", PASSWORD, "phone")?;
    let head = "<message from='carol@b.test/desk' to='alice@a.test/phone' type='chat'";
    // Normalization makes this character three times as long.
    let id = stamp(&format!("x@x/{}", "\u{1d160}".repeat(85)), "kept");
    peer.send(&format!("{head} id='large'>{}</message>", id.repeat(7_000)))?;
    peer.send(&format!("{head} id='next'>{HELLO}</message>"))?;
    let large = alice.receive_with_max_bytes(4_194_304)?;
    assert_eq!(large.attribute("id"), Some("large"));
    assert_eq!(large.children.len(), 7_000);
    let next = alice.receive()?;
    assert_eq!(next.attribute("id"), Some("next"));
    stanza_id(&next, "alice@a.test")?;
    alice.close()
}

#[test]
fn an_error_to_another_server_does_not_show_whether_the_recipient_exists() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, options())?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    for to in [format!("{bn}@{bd}"), format!("nobody@{bd}")] {
        a.send(&format!(
            "<message type='chat' to='{to}' id='m1'>{HELLO}</message>"
        ))?;
        let error = a.receive()?;
        assert_eq!(error.attribute("type"), Some("error"));
        assert_eq!(error.attribute("from"), Some(&*to));
        let children = error
            .children
            .iter()
            .map(|child| child.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(children, ["body", "error"]);
    }
    a.close()?;
    pair.stop()?;
    assert_eq!(stored_ids(&mut pair.b, &format!("{bn}@{bd}"))?.len(), 1);
    Ok(())
}

#[test]
fn another_server_reads_no_archive() -> TestResult {
    let mut server = SingleServer::start_bidirectional_with_extensions("", "'disco', 'mam'")?;
    let mut peer = authenticated(&server)?;
    server.suite.create_account("alice", PASSWORD)?;
    let mut alice = server.suite.connect("alice", PASSWORD, "phone")?;
    alice.send(&format!(
        "<message type='chat' to='alice@a.test/phone' id='m1'>{HELLO}</message>"
    ))?;
    stanza_id(&alice.receive()?, "alice@a.test")?;
    for from in ["b.test", "alice@b.test", "alice@b.test/phone"] {
        for to in [
            "alice@a.test",
            "nobody@a.test",
            "alice@a.test/phone",
            "nobody@a.test/phone",
        ] {
            let attributes = format!(" from='{from}' to='{to}'");
            let get = |name: &str| {
                format!("<iq type='get' id='query'{attributes}><{name} xmlns='{MAM}'/></iq>")
            };
            let expected = forbidden(from, to).replacen("jabber:client", "jabber:server", 1);
            for query in [
                request("query", &attributes, ""),
                get("query"),
                get("metadata"),
            ] {
                peer.send(&query)?;
                peer.receive()?
                    .assert_xml(&expected)
                    .map_err(|error| format!("{query}: {error}"))?;
            }
        }
    }
    alice.close()?;
    drop(peer);
    server.stop()
}

#[test]
fn a_query_for_an_archive_on_another_server_reaches_it() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(
        ad,
        bd,
        PairOptions {
            a_extensions: "'mam'".into(),
            b_extensions: "'mam'".into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    for to in [format!("{bn}@{bd}"), format!("nobody@{bd}")] {
        a.send(&request("query", &format!(" to='{to}'"), ""))?;
        let reply = a.receive()?;
        assert_eq!(condition(&reply)?, "forbidden");
        assert_eq!(reply.attribute("from"), Some(&*to));
    }
    assert!(!pair.a.scrape_metrics()?.contains("lonewolf_mam_queries"));
    a.close()?;
    pair.stop()
}
