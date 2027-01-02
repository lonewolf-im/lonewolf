// SPDX-License-Identifier: Apache-2.0

mod access;
mod query;
mod retention;
mod s2s;

use std::num::NonZeroUsize;

use compio::runtime::Runtime;
use lonewolf_storage::archive::{ArchiveOrder, ArchivePage, ArchiveRange, ArchiveReads};
use lonewolf_storage::{RedbStorage, Storage};

use crate::carbons::{copy, enable};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

const HELLO: &str = "<body>Hello</body>";
const MAM: &str = "urn:xmpp:mam:2";

fn request(id: &str, attributes: &str, content: &str) -> String {
    format!("<iq type='set' id='{id}'{attributes}><query xmlns='{MAM}'>{content}</query></iq>")
}

/// The reply to a request `query` for an archive that `from` may not read at `to`.
fn forbidden(from: &str, to: &str) -> String {
    const ERRORS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
    format!(
        "<iq xmlns='jabber:client' type='error' id='query' from='{to}' to='{from}'><error type='auth'><forbidden xmlns='{ERRORS}'/><text xmlns='{ERRORS}' xml:lang='en'>This operation requires an omitted destination or your authenticated bare JID without a resource.</text></error></iq>"
    )
}

fn condition(reply: &Element) -> TestResult<&str> {
    let error = reply.child("jabber:client", "error")?;
    Ok(&error.children.first().ok_or("no condition")?.name)
}

fn accounts(suite: &C2sSuite) -> TestResult {
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)
}

fn available(client: &mut Client, full: &str) -> TestResult {
    let (bare, _) = full.split_once('/').ok_or("missing resource")?;
    client.send("<presence/>")?;
    client.expect_xml(&format!(
        "<presence xmlns='jabber:client' from='{full}' to='{bare}'/>"
    ))
}

/// Stops the server and returns the IDs that its storage holds for `archive`.
fn stored_ids(suite: &mut C2sSuite, archive: &str) -> TestResult<Vec<String>> {
    suite.stop()?;
    let storage = RedbStorage::open(suite.fixture_path().join("data/lonewolf.dat"))?;
    Runtime::new()?.block_on(async {
        let range = ArchiveRange {
            from: 0,
            through: u64::MAX,
            peer: None,
        };
        let page = storage
            .begin_read()
            .await?
            .archive_page(
                archive,
                range,
                ArchiveOrder::OldestFirst,
                NonZeroUsize::MAX,
                NonZeroUsize::MAX,
                ArchivePage::default(),
            )
            .await
            .map_err(|error| format!("{error:?}"))?;
        Ok(page
            .iter()
            .map(|(header, _)| header.id.to_string())
            .collect())
    })
}

/// The ID of the message's only stanza ID, which must name `by`.
fn stanza_id(message: &Element, by: &str) -> TestResult<String> {
    let ids = message
        .children
        .iter()
        .filter(|child| child.namespace == "urn:xmpp:sid:0" && child.name == "stanza-id")
        .map(|child| (child.attribute("by"), child.attribute("id")))
        .collect::<Vec<_>>();
    let [(Some(found), Some(id))] = ids[..] else {
        return Err(format!("expected one stanza ID: {ids:?}").into());
    };
    assert_eq!(found, by);
    Ok(id.into())
}

fn stamp(by: &str, id: &str) -> String {
    format!("<stanza-id xmlns='urn:xmpp:sid:0' by='{by}' id='{id}'/>")
}

#[test]
fn a_received_message_carries_the_archive_id_of_its_recipient() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let origin = "<origin-id xmlns='urn:xmpp:sid:0' id='o1'/>";
    alice.send(&format!("<message type='chat' to='bob@localhost/phone' id='m1'>{HELLO}{origin}<stanza-id xmlns='urn:xmpp:sid:0' by='Bob@localhost' id='forged'/></message>"))?;
    let received = bob.receive()?;
    let to_bob = stanza_id(&received, "bob@localhost")?;
    received.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' type='chat' id='m1'>{HELLO}{origin}{}</message>", stamp("bob@localhost", &to_bob)))?;
    bob.send(&format!(
        "<message type='chat' to='alice@localhost/desk' id='m2'>{HELLO}</message>"
    ))?;
    let to_alice = stanza_id(&alice.receive()?, "alice@localhost")?;
    alice.close()?;
    bob.close()?;

    let of_alice = stored_ids(&mut suite, "alice@localhost")?;
    let of_bob = stored_ids(&mut suite, "bob@localhost")?;
    assert_eq!((of_alice.len(), of_bob.len()), (2, 2));
    assert_eq!(of_alice[1], to_alice);
    assert_eq!(of_bob[0], to_bob);
    assert_ne!(of_alice[0], of_bob[0]);
    Ok(())
}

#[test]
fn the_sent_copy_of_another_resource_carries_the_archive_id_of_the_sender() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'carbons', 'mam'")?;
    accounts(&suite)?;
    let mut desk = suite.connect("alice", PASSWORD, "desk")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    enable(&mut tablet, "alice@localhost/tablet")?;
    desk.send(&format!("<message type='chat' to='bob@localhost/phone' id='m1'>{HELLO}<stanza-id xmlns='urn:xmpp:sid:0' by='ALICE@localhost' id='forged'/></message>"))?;
    stanza_id(&bob.receive()?, "bob@localhost")?;
    let sent = tablet.receive()?;
    let inner = sent
        .child("urn:xmpp:carbons:2", "sent")?
        .child("urn:xmpp:forward:0", "forwarded")?
        .child("jabber:client", "message")?;
    let id = stanza_id(inner, "alice@localhost")?;
    inner.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' type='chat' id='m1'>{HELLO}{}</message>", stamp("alice@localhost", &id)))?;
    desk.close()?;
    tablet.close()?;
    bob.close()?;
    assert_eq!(stored_ids(&mut suite, "alice@localhost")?, [id]);
    Ok(())
}

#[test]
fn an_offline_message_is_delivered_with_its_archive_id() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'offline', 'mam'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    alice.send(&format!(
        "<message type='chat' to='bob@localhost' id='m1'>{HELLO}{}</message>",
        stamp("Bob@localhost", "forged")
    ))?;
    barrier(&mut alice)?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    available(&mut bob, "bob@localhost/phone")?;
    let message = bob.receive()?;
    message.child("urn:xmpp:delay", "delay")?;
    let id = stanza_id(&message, "bob@localhost")?;
    alice.close()?;
    bob.close()?;
    assert_eq!(stored_ids(&mut suite, "bob@localhost")?, [id]);
    Ok(())
}

#[test]
fn only_an_account_with_an_archive_lists_its_features() -> TestResult {
    const ARCHIVE: [&str; 4] = [
        "urn:xmpp:mam:2",
        "urn:xmpp:mam:2#extended",
        "urn:xmpp:mam:2#groupchat-field",
        "urn:xmpp:sid:0",
    ];
    for (extensions, listed) in [("'disco', 'mam'", &ARCHIVE[..]), ("'disco'", &[])] {
        let suite = C2sSuite::with_extensions(extensions)?;
        suite.create_account("alice", PASSWORD)?;
        let mut alice = suite.connect("alice", PASSWORD, "desk")?;
        for (target, expected) in [("alice@localhost", listed), ("localhost", &[])] {
            alice.send(&format!("<iq type='get' to='{target}' id='info'><query xmlns='http://jabber.org/protocol/disco#info'/></iq>"))?;
            let reply = alice.receive()?;
            assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
            let features = reply
                .child("http://jabber.org/protocol/disco#info", "query")?
                .children
                .iter()
                .filter(|child| child.name == "feature")
                .filter_map(|child| child.attribute("var"))
                .filter(|feature| {
                    feature.starts_with("urn:xmpp:mam:") || feature.starts_with("urn:xmpp:sid:")
                })
                .collect::<Vec<_>>();
            assert_eq!(features, expected, "{extensions} {target}");
        }
        alice.close()?;
    }
    Ok(())
}

#[test]
fn without_the_extension_nothing_is_stamped_or_stored() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'carbons'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    enable(&mut tablet, "alice@localhost/tablet")?;
    alice.send(&format!(
        "<message type='chat' to='bob@localhost/phone' id='m1'>{HELLO}</message>"
    ))?;
    let plain = format!(
        "<message xmlns='jabber:client' from='alice@localhost/desk' to='bob@localhost/phone' type='chat' id='m1'>{HELLO}</message>"
    );
    bob.expect_xml(&plain)?;
    copy(
        &mut tablet,
        "alice@localhost/tablet",
        "sent",
        " type='chat'",
        &plain,
    )?;
    assert!(!suite.scrape_metrics()?.contains("mam_"));
    alice.close()?;
    tablet.close()?;
    bob.close()?;
    assert!(stored_ids(&mut suite, "alice@localhost")?.is_empty());
    assert!(stored_ids(&mut suite, "bob@localhost")?.is_empty());
    Ok(())
}

#[test]
fn an_error_does_not_show_whether_the_recipient_exists() -> TestResult {
    let suite = C2sSuite::with_extensions("'mam', 'carbons'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut tablet = suite.connect("alice", PASSWORD, "tablet")?;
    enable(&mut tablet, "alice@localhost/tablet")?;
    for to in ["bob@localhost", "nobody@localhost"] {
        let error = format!(
            "<message xmlns='jabber:client' from='{to}' to='alice@localhost/desk' type='error' id='m1'>{HELLO}<error type='cancel'><service-unavailable xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The requested service or operation is unavailable for this target. Check the address and requested feature.</text></error></message>"
        );
        alice.send(&format!(
            "<message type='chat' to='{to}' id='m1'>{HELLO}</message>"
        ))?;
        alice.expect_xml(&error)?;
        let sent = tablet.receive()?;
        let inner = sent
            .child("urn:xmpp:carbons:2", "sent")?
            .child("urn:xmpp:forward:0", "forwarded")?
            .child("jabber:client", "message")?;
        stanza_id(inner, "alice@localhost")?;
        copy(
            &mut tablet,
            "alice@localhost/tablet",
            "received",
            "",
            &error,
        )?;
    }
    alice.close()?;
    tablet.close()
}

#[test]
fn a_client_moves_the_sample_of_each_outcome() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions = ['mam']\n[hosts.localhost.mam]\nmax_archive_bytes = 1048576",
    )?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "desk")?;
    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    let outcome = |outcome: &str| format!("lonewolf_mam_messages_total{{outcome=\"{outcome}\"}}");
    let hinted = format!("{HELLO}<no-store xmlns='urn:xmpp:hints'/>");
    let unreadable = format!("{HELLO}<a xmlns='urn:test' xml:space='wide'/>");
    for (series, children) in [
        (outcome("stored"), HELLO),
        (outcome("hinted"), hinted.as_str()),
        (outcome("not_kept"), unreadable.as_str()),
    ] {
        assert!(!suite.scrape_metrics()?.contains(&series), "{series}");
        alice.send(&format!(
            "<message type='chat' to='bob@localhost/phone' id='m1'>{children}</message>"
        ))?;
        let received = bob.receive()?;
        assert_eq!(
            stanza_id(&received, "bob@localhost").is_ok(),
            children == HELLO,
            "{series}"
        );
        assert_eq!(suite.metric_value(&series)?, 2, "{series}");
    }

    assert!(!suite.scrape_metrics()?.contains(&outcome("no_account")));
    alice.send(&format!(
        "<message type='chat' to='nobody@localhost' id='m2'>{HELLO}</message>"
    ))?;
    assert_eq!(alice.receive()?.attribute("type"), Some("error"));
    assert_eq!(suite.metric_value(&outcome("no_account"))?, 1);
    assert_eq!(suite.metric_value(&outcome("stored"))?, 3);

    let removed = "lonewolf_mam_removed_entries_total{reason=\"quota\"}";
    assert!(!suite.scrape_metrics()?.contains(removed));
    let large = "x".repeat(200_000);
    for _ in 0..6 {
        alice.send(&format!(
            "<message type='chat' to='bob@localhost/phone' id='m3'><body>{large}</body></message>"
        ))?;
        bob.receive()?;
    }
    assert_eq!(
        suite.metric_value(removed)?,
        5,
        "the short messages and the first large one of each account"
    );
    alice.close()?;
    bob.close()
}
