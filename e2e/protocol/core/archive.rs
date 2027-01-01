// SPDX-License-Identifier: Apache-2.0

use crate::support::PASSWORD;

use crate::support::{C2sSuite, Client, TestResult};

const SENT: (&str, &str) = ("alice@localhost", "sent");
const RECEIVED: (&str, &str) = ("bob@localhost", "received");

fn accounts(suite: &C2sSuite) -> TestResult {
    suite.create_account("alice", PASSWORD)?;
    suite.create_account("bob", PASSWORD)
}

/// Returns the IDs of the stored entries, which must have exactly the expected owners and directions.
pub(crate) fn archived_ids<const N: usize>(
    client: &mut Client,
    expected: [(&str, &str); N],
) -> TestResult<[String; N]> {
    client.send("<iq type='get' to='localhost' id='entries'><entries xmlns='urn:lonewolf:test:archive'/></iq>")?;
    let reply = client.receive()?;
    assert_eq!(reply.attribute("id"), Some("entries"), "{reply:?}");
    let entries = reply.child("urn:lonewolf:test:archive", "entries")?;
    let found = entries
        .children
        .iter()
        .map(|entry| (entry.attribute("owner"), entry.attribute("direction")))
        .collect::<Vec<_>>();
    assert_eq!(
        found,
        expected.map(|(owner, direction)| (Some(owner), Some(direction)))
    );
    let ids = entries
        .children
        .iter()
        .map(|entry| entry.attribute("id").map(String::from).ok_or("no ID"))
        .collect::<Result<Vec<_>, _>>()?;
    assert!(ids.iter().all(|id| id.len() == 36), "{ids:?}");
    ids.try_into().map_err(|_| "wrong number of IDs".into())
}

#[test]
fn messages_get_the_recipients_stanza_id() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-archive'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    let mut bob = suite.connect("bob", PASSWORD, "res")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/res' to='bob@localhost'/>",
    )?;
    alice.send(
        "<message type='chat' to='bob@localhost' id='archived'><body>Hello</body></message>",
    )?;
    let message = bob.receive()?;
    let [_, received] = archived_ids(&mut alice, [SENT, RECEIVED])?;
    message.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/res' to='bob@localhost' type='chat' id='archived'><body>Hello</body><stanza-id xmlns='urn:xmpp:sid:0' id='{received}' by='bob@localhost'/></message>"))?;
    alice.close()?;
    bob.close()
}

#[test]
fn spoofed_stanza_ids_are_removed() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-archive'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    let mut bob = suite.connect("bob", PASSWORD, "res")?;
    alice.send("<message type='chat' to='bob@localhost/res' id='spoof'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='x'/><stanza-id xmlns='urn:xmpp:sid:0' by='other.example' id='y'/></message>")?;
    let message = bob.receive()?;
    let [_, received] = archived_ids(&mut alice, [SENT, RECEIVED])?;
    message.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/res' to='bob@localhost/res' type='chat' id='spoof'><stanza-id xmlns='urn:xmpp:sid:0' by='other.example' id='y'/><stanza-id xmlns='urn:xmpp:sid:0' id='{received}' by='bob@localhost'/></message>"))?;
    alice.close()?;
    bob.close()
}

#[test]
fn archive_rejection_stops_the_message() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-archive'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    let mut bob = suite.connect("bob", PASSWORD, "res")?;
    alice.send(
        "<message type='chat' to='bob@localhost/res' id='reject'><body>reject</body></message>",
    )?;
    alice.expect_xml("<message xmlns='jabber:client' from='bob@localhost/res' to='alice@localhost/res' type='error' id='reject'><body>reject</body><error type='wait'><resource-constraint xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot complete this request within its resource limits.</text></error></message>")?;
    archived_ids(&mut alice, [])?;
    alice.send("<message type='chat' to='bob@localhost/res' id='first'/>")?;
    let message = bob.receive()?;
    let [_, received] = archived_ids(&mut alice, [SENT, RECEIVED])?;
    message.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/res' to='bob@localhost/res' type='chat' id='first'><stanza-id xmlns='urn:xmpp:sid:0' id='{received}' by='bob@localhost'/></message>"))?;
    alice.close()?;
    bob.close()
}

#[test]
fn messages_within_one_account_are_archived_once() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-archive'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut sender = suite.connect("alice", PASSWORD, "a")?;
    let mut recipient = suite.connect("alice", PASSWORD, "b")?;
    sender.send("<message type='chat' to='alice@localhost/b' id='self'/>")?;
    let message = recipient.receive()?;
    let [id] = archived_ids(&mut sender, [SENT])?;
    message.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/a' to='alice@localhost/b' type='chat' id='self'><stanza-id xmlns='urn:xmpp:sid:0' id='{id}' by='alice@localhost'/></message>"))?;
    sender.close()?;
    recipient.close()
}

#[test]
fn offline_messages_keep_their_stanza_id() -> TestResult {
    let suite = C2sSuite::with_extensions("'offline', 'test-archive'")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    alice
        .send("<message type='chat' to='bob@localhost' id='stored'><body>Hello</body></message>")?;
    let stored = archived_ids(&mut alice, [SENT, RECEIVED])?;
    let mut bob = suite.connect("bob", PASSWORD, "res")?;
    bob.send("<presence/>")?;
    bob.expect_xml(
        "<presence xmlns='jabber:client' from='bob@localhost/res' to='bob@localhost'/>",
    )?;
    let mut message = bob.receive()?;
    let delay = message.child("urn:xmpp:delay", "delay")?;
    assert_eq!(delay.attribute("from"), Some("localhost"));
    assert!(delay.attribute("stamp").is_some());
    message
        .children
        .retain(|child| child.namespace != "urn:xmpp:delay" || child.name != "delay");
    message.assert_xml(&format!("<message xmlns='jabber:client' from='alice@localhost/res' to='bob@localhost' type='chat' id='stored'><body>Hello</body><stanza-id xmlns='urn:xmpp:sid:0' id='{}' by='bob@localhost'/></message>", stored[1]))?;
    assert_eq!(archived_ids(&mut alice, [SENT, RECEIVED])?, stored);
    alice.close()?;
    bob.close()
}

#[test]
fn two_archive_handlers_prevent_startup() -> TestResult {
    let error = C2sSuite::with_extensions("'test-archive', 'test-second-archive'")
        .err()
        .ok_or("server started with conflicting archives")?;
    assert!(
        error.to_string().contains("conflicting archive handlers"),
        "{error}"
    );
    Ok(())
}

#[test]
fn without_an_archive_messages_are_unchanged() -> TestResult {
    let suite = C2sSuite::with_extensions("")?;
    accounts(&suite)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    let mut bob = suite.connect("bob", PASSWORD, "res")?;
    alice.send("<message type='chat' to='bob@localhost/res' id='spoof'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='x'/><stanza-id xmlns='urn:xmpp:sid:0' by='other.example' id='y'/></message>")?;
    bob.expect_xml("<message xmlns='jabber:client' from='alice@localhost/res' to='bob@localhost/res' type='chat' id='spoof'><stanza-id xmlns='urn:xmpp:sid:0' by='bob@localhost' id='x'/><stanza-id xmlns='urn:xmpp:sid:0' by='other.example' id='y'/></message>")?;
    alice.close()?;
    bob.close()
}

#[test]
fn messages_to_and_from_services_are_archived() -> TestResult {
    let suite = C2sSuite::with_extensions("'test-archive', 'test-service'")?;
    suite.create_account("alice", PASSWORD)?;
    let mut alice = suite.connect("alice", PASSWORD, "res")?;
    alice
        .send("<message type='chat' to='echo.localhost' id='echo'><body>Hello</body></message>")?;
    let message = alice.receive()?;
    let [_, received] = archived_ids(&mut alice, [SENT, ("alice@localhost", "received")])?;
    message.assert_xml(&format!("<message xmlns='jabber:client' from='echo.localhost' to='alice@localhost/res' type='chat' id='echo'><body>Hello</body><stanza-id xmlns='urn:xmpp:sid:0' id='{received}' by='alice@localhost'/></message>"))?;
    alice.close()
}
