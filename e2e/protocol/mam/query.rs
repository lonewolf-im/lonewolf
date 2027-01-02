// SPDX-License-Identifier: Apache-2.0

use super::{HELLO, MAM, accounts, condition, request, stanza_id};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

const RSM: &str = "http://jabber.org/protocol/rsm";

fn paging(content: &str) -> String {
    format!("<set xmlns='{RSM}'>{content}</set>")
}

fn filter(var: &str, value: &str) -> String {
    format!(
        "<x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>{MAM}</value></field><field var='{var}'><value>{value}</value></field></x>"
    )
}

/// Receives the results of one query up to its reply, which must be a success.
pub(super) fn answer(client: &mut Client, id: &str) -> TestResult<(Vec<Element>, Element)> {
    let mut results = Vec::new();
    loop {
        let stanza = client.receive()?;
        if stanza.name == "message" {
            results.push(stanza);
            continue;
        }
        assert_eq!(stanza.attribute("id"), Some(id), "{stanza:?}");
        assert_eq!(stanza.attribute("type"), Some("result"), "{stanza:?}");
        let [fin] = <[Element; 1]>::try_from(stanza.children)
            .map_err(|children| format!("unexpected reply: {children:?}"))?;
        return Ok((results, fin));
    }
}

fn result_id(message: &Element) -> TestResult<&str> {
    let result = message.child(MAM, "result")?;
    Ok(result.attribute("id").ok_or("no ID")?)
}

pub(super) fn result_ids(results: &[Element]) -> TestResult<Vec<&str>> {
    results.iter().map(result_id).collect()
}

fn fin(first: &str, last: &str, complete: &str) -> String {
    format!(
        "<fin xmlns='{MAM}'{complete}><set xmlns='{RSM}'><first>{first}</first><last>{last}</last></set></fin>"
    )
}

/// Bob sends `count` messages to Alice, and the function returns their archive IDs.
fn messages(bob: &mut Client, alice: &mut Client, count: usize) -> TestResult<Vec<String>> {
    (0..count)
        .map(|index| {
            bob.send(&format!(
                "<message type='chat' to='alice@localhost/desk' id='m{index}'>{HELLO}</message>"
            ))?;
            stanza_id(&alice.receive()?, "alice@localhost")
        })
        .collect()
}

#[test]
fn a_resource_reads_what_its_account_sent_and_received_while_it_was_offline() -> TestResult {
    let suite = C2sSuite::with_extensions("'carbons', 'mam'")?;
    accounts(&suite)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send("<message type='chat' to='alice@localhost/desk' id='m1' xml:lang='en'><body>Hi &amp; hello</body><thread>t1</thread></message>")?;
    let received = stanza_id(&desk.receive()?, "alice@localhost")?;
    desk.send(&format!("<message type='chat' to='bob@localhost/phone' id='m2'>{HELLO}<request xmlns='urn:xmpp:receipts'/></message>"))?;
    let of_bob = stanza_id(&bob.receive()?, "bob@localhost")?;
    desk.close()?;

    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    tablet.send(&request("q1", "", "").replace("<query ", "<query queryid='f27' "))?;
    let (results, end) = answer(&mut tablet, "q1")?;
    let ids = result_ids(&results)?;
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], received);
    assert_ne!(ids[1], of_bob);
    end.assert_xml(&fin(ids[0], ids[1], " complete='true'"))?;
    for (result, message) in results.iter().zip([
        "<message xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost/desk' type='chat' id='m1' xml:lang='en'><body>Hi &amp; hello</body><thread>t1</thread></message>".to_owned(),
        format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' type='chat' id='m2'>{HELLO}<request xmlns='urn:xmpp:receipts'/></message>"),
    ]) {
        let forwarded = result
            .child(MAM, "result")?
            .child("urn:xmpp:forward:0", "forwarded")?;
        let stamp = forwarded
            .child("urn:xmpp:delay", "delay")?
            .attribute("stamp")
            .ok_or("no stamp")?;
        let id = result_id(result)?;
        result.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost' to='alice@localhost/tablet'><result xmlns='{MAM}' id='{id}' queryid='f27'><forwarded xmlns='urn:xmpp:forward:0'><delay xmlns='urn:xmpp:delay' stamp='{stamp}'/>{message}</forwarded></result></message>"))?;
    }

    tablet.send(&format!(
        "<iq type='get' id='m1' to='alice@localhost'><metadata xmlns='{MAM}'/></iq>"
    ))?;
    let stamps = results
        .iter()
        .map(|result| {
            let forwarded = result
                .child(MAM, "result")?
                .child("urn:xmpp:forward:0", "forwarded")?;
            let delay = forwarded.child("urn:xmpp:delay", "delay")?;
            Ok(delay.attribute("stamp").ok_or("no stamp")?)
        })
        .collect::<TestResult<Vec<_>>>()?;
    tablet.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='m1' from='alice@localhost' to='alice@localhost/tablet'><metadata xmlns='{MAM}'><start id='{}' timestamp='{}'/><end id='{}' timestamp='{}'/></metadata></iq>", ids[0], stamps[0], ids[1], stamps[1]))?;
    tablet.close()?;
    bob.close()
}

#[test]
fn a_live_copy_and_its_archived_message_have_the_same_id() -> TestResult {
    let suite = C2sSuite::with_extensions("'carbons', 'mam'")?;
    accounts(&suite)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    crate::carbons::enable(&mut tablet, "alice@localhost/tablet")?;
    desk.send(&format!(
        "<message type='chat' to='bob@localhost/phone' id='m1'>{HELLO}</message>"
    ))?;
    let of_bob = stanza_id(&bob.receive()?, "bob@localhost")?;
    let copy = tablet.receive()?;
    let copy = copy
        .child("urn:xmpp:carbons:2", "sent")?
        .child("urn:xmpp:forward:0", "forwarded")?
        .child("jabber:client", "message")?;
    let of_alice = stanza_id(copy, "alice@localhost")?;
    for (client, id) in [(&mut desk, of_alice), (&mut bob, of_bob)] {
        client.send(&request("q1", "", ""))?;
        let (results, _) = answer(client, "q1")?;
        assert_eq!(result_ids(&results)?, [id]);
    }
    desk.close()?;
    tablet.close()?;
    bob.close()
}

#[test]
fn pages_are_the_same_in_any_order_and_with_other_stanzas_in_between() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let ids = messages(&mut bob, &mut alice, 5)?;
    let first = request("first", "", &paging("<max>2</max>"));
    let second = request(
        "second",
        " to='alice@localhost'",
        &paging(&format!("<max>2</max><after>{}</after>", ids[1])),
    );
    for order in [["first", "second"], ["second", "first"]] {
        for name in order {
            let (query, expected) = if name == "first" {
                (&first, &ids[..2])
            } else {
                (&second, &ids[2..4])
            };
            alice.send(query)?;
            let (results, end) = answer(&mut alice, name)?;
            assert_eq!(result_ids(&results)?, expected);
            end.assert_xml(&fin(&expected[0], &expected[1], ""))?;
            barrier(&mut alice)?;
            bob.send(&format!(
                "<message type='normal' to='alice@localhost/desk' id='other'>{HELLO}</message>"
            ))?;
            stanza_id(&alice.receive()?, "alice@localhost")?;
        }
    }
    alice.close()?;
    bob.close()
}

#[test]
fn a_client_reads_the_latest_page_backward_and_flipped() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let ids = messages(&mut bob, &mut alice, 3)?;
    let latest = paging("<max>2</max><before/>");
    alice.send(&request("latest", "", &latest))?;
    let (results, end) = answer(&mut alice, "latest")?;
    assert_eq!(result_ids(&results)?, ids[1..]);
    end.assert_xml(&fin(&ids[1], &ids[2], ""))?;
    alice.send(&request("flipped", "", &format!("{latest}<flip-page/>")))?;
    let (results, end) = answer(&mut alice, "flipped")?;
    assert_eq!(result_ids(&results)?, [&*ids[2], &*ids[1]]);
    end.assert_xml(&fin(&ids[1], &ids[2], ""))?;
    let rest = paging(&format!("<max>2</max><before>{}</before>", ids[1]));
    alice.send(&request("rest", "", &rest))?;
    let (results, end) = answer(&mut alice, "rest")?;
    assert_eq!(result_ids(&results)?, ids[..1]);
    end.assert_xml(&fin(&ids[0], &ids[0], " complete='true'"))?;
    alice.close()?;
    bob.close()
}

#[test]
fn a_query_reads_the_messages_of_one_contact() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    suite.create_account("carol", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let mut carol = suite.connect("carol", PASSWORD, "phone")?;
    let of_bob = messages(&mut bob, &mut alice, 2)?;
    let of_carol = messages(&mut carol, &mut alice, 1)?;
    for (with, expected) in [
        ("Bob@localhost", &of_bob[..]),
        ("bob@localhost/phone", &of_bob[..]),
        ("bob@localhost/desk", &[]),
        ("carol@localhost", &of_carol[..]),
        ("alice@localhost", &[]),
    ] {
        alice.send(&request("q1", "", &filter("with", with)))?;
        let (results, _) = answer(&mut alice, "q1")?;
        assert_eq!(result_ids(&results)?, expected, "{with}");
    }
    alice.close()?;
    bob.close()?;
    carol.close()
}

#[test]
fn a_client_pages_past_a_message_that_is_too_deep_to_forward() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    bob.send(&format!(
        "<message type='chat' to='alice@localhost/desk' id='deep'>{HELLO}<a xmlns='urn:test'>{}{}</message>",
        "<a>".repeat(126),
        "</a>".repeat(127)
    ))?;
    let deep = stanza_id(&alice.receive()?, "alice@localhost")?;
    let next = messages(&mut bob, &mut alice, 1)?.remove(0);
    alice.send(&request("q1", "", &paging("<max>1</max>")))?;
    let (results, _) = answer(&mut alice, "q1")?;
    assert_eq!(result_ids(&results)?, [&*deep]);
    results[0]
        .child(MAM, "result")?
        .child("urn:xmpp:forward:0", "forwarded")?
        .child("jabber:client", "message")?
        .assert_xml("<message xmlns='jabber:client' from='bob@localhost/phone' to='alice@localhost/desk' type='chat' id='deep'/>")?;
    alice.send(&request(
        "q2",
        "",
        &paging(&format!("<after>{deep}</after>")),
    ))?;
    let (results, _) = answer(&mut alice, "q2")?;
    assert_eq!(result_ids(&results)?, [&*next]);
    alice.close()?;
    bob.close()
}

#[test]
fn a_client_gets_the_form() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send(&format!(
        "<iq type='get' id='f1'><query xmlns='{MAM}'/></iq>"
    ))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='f1' to='alice@localhost/desk'><query xmlns='{MAM}'><x xmlns='jabber:x:data' type='form'><field type='hidden' var='FORM_TYPE'><value>{MAM}</value></field><field type='jid-single' var='with'/><field type='text-single' var='start'/><field type='text-single' var='end'/><field type='text-single' var='before-id'/><field type='text-single' var='after-id'/><field type='list-multi' var='ids'><validate xmlns='http://jabber.org/protocol/xdata-validate' datatype='xs:string'><open/></validate></field><field type='boolean' var='include-groupchat'/></x></query></iq>"))?;
    alice.close()
}

#[test]
fn a_query_moves_the_sample_of_its_kind_and_outcome() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let ids = messages(&mut bob, &mut alice, 3)?;
    let series = |kind: &str, outcome: &str| {
        format!("lonewolf_mam_queries_total{{kind=\"{kind}\",outcome=\"{outcome}\"}}")
    };
    let results = "lonewolf_mam_results_total";
    assert!(!suite.scrape_metrics()?.contains("lonewolf_mam_queries"));
    for (content, kind, total) in [
        (String::new(), "page", 3),
        (filter("ids", &ids[1]), "ids", 4),
    ] {
        alice.send(&request("q1", "", &content))?;
        answer(&mut alice, "q1")?;
        assert_eq!(suite.metric_value(&series(kind, "ok"))?, 1);
        assert_eq!(suite.metric_value(results)?, total);
    }
    for (content, kind) in [("query", "form"), ("metadata", "metadata")] {
        alice.send(&format!(
            "<iq type='get' id='g1'><{content} xmlns='{MAM}'/></iq>"
        ))?;
        assert_eq!(alice.receive()?.attribute("type"), Some("result"));
        assert_eq!(suite.metric_value(&series(kind, "ok"))?, 1);
    }
    for (content, outcome, expected) in [
        (
            paging("<after>28482-98726-73623</after>"),
            "not_found",
            "item-not-found",
        ),
        (filter("start", "yesterday"), "invalid", "bad-request"),
        (
            filter("urn:example:subject", "Hi"),
            "unsupported",
            "feature-not-implemented",
        ),
    ] {
        alice.send(&request("q1", "", &content))?;
        let reply = alice.receive()?;
        assert_eq!(condition(&reply)?, expected);
        assert_eq!(reply.children.len(), 1);
        assert_eq!(suite.metric_value(&series("page", outcome))?, 1);
    }
    assert_eq!(suite.metric_value(results)?, 4);
    alice.close()?;
    bob.close()
}
