// SPDX-License-Identifier: Apache-2.0

use std::io::Read;
use std::sync::atomic::{AtomicU32, Ordering};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha1::{Digest, Sha1};

use crate::support::federation::peer::RawS2sPeer;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult, barrier};

pub const PUBSUB: &str = "http://jabber.org/protocol/pubsub";
pub const OWNER: &str = "http://jabber.org/protocol/pubsub#owner";
pub const EXTENSIONS: &str = "'roster', 'disco', 'pep'";
pub const INFO: &str = "http://jabber.org/protocol/disco#info";
pub const TUNE: &str = "<tune xmlns='http://jabber.org/protocol/tune'/>";
/// [`TUNE`] as the server keeps it.
pub const STORED_TUNE: &str =
    "<tune xmlns='http://jabber.org/protocol/tune' xml:lang='' xml:space='default'/>";
/// The `node` of the capabilities that test clients announce.
pub const CLIENT_NODE: &str = "https://client.example";

const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const ERRORS: &str = "http://jabber.org/protocol/pubsub#errors";
const RSM: &str = "http://jabber.org/protocol/rsm";
const FORMS: &str = "jabber:x:data";
const EVENT: &str = "http://jabber.org/protocol/pubsub#event";
const ADDRESS: &str = "http://jabber.org/protocol/address";
const DELAY: &str = "urn:xmpp:delay";

/// The class, the condition, and the pubsub condition of a refusal.
pub type Refusal<'a> = (&'a str, &'a str, Option<&'a str>);

pub const NOT_FOUND: Refusal<'_> = ("cancel", "item-not-found", None);
pub const UNNAMED: Refusal<'_> = ("modify", "bad-request", Some("nodeid-required"));

pub fn suite(options: &str) -> TestResult<C2sSuite> {
    C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions = [{EXTENSIONS}]\n[hosts.localhost.pep]\n{options}"
    ))
}

pub fn user(suite: &C2sSuite, name: &str) -> TestResult<Client> {
    suite.create_account(name, PASSWORD)?;
    suite.connect(name, PASSWORD, "desk")
}

/// How many write transactions the server committed.
pub fn commits(suite: &C2sSuite) -> TestResult<u64> {
    suite.metric_value("lonewolf_storage_commit_duration_seconds_count{store=\"primary\"}")
}

/// How many write transactions the server opened.
pub fn write_transactions(suite: &C2sSuite) -> TestResult<u64> {
    suite.metric_value("lonewolf_storage_write_wait_duration_seconds_count{store=\"primary\"}")
}

pub fn request(kind: &str, to: Option<&str>, actions: &str) -> String {
    request_in(PUBSUB, kind, to, actions)
}

pub fn request_in(namespace: &str, kind: &str, to: Option<&str>, actions: &str) -> String {
    let to = to.map(|to| format!(" to='{to}'")).unwrap_or_default();
    format!("<iq type='{kind}' id='pep'{to}><pubsub xmlns='{namespace}'>{actions}</pubsub></iq>")
}

pub fn capabilities(hash: Option<&str>, node: &str, ver: &str) -> String {
    let hash = hash
        .map(|hash| format!(" hash='{hash}'"))
        .unwrap_or_default();
    format!("<c xmlns='http://jabber.org/protocol/caps'{hash} node='{node}' ver='{ver}'/>")
}

/// The verification string of [`disco_info`] for the same nodes, which must be sorted.
pub fn verification(nodes: &[&str]) -> String {
    let features: String = nodes.iter().map(|node| format!("{node}+notify<")).collect();
    STANDARD.encode(Sha1::digest(format!("client/pc//test<{features}")))
}

/// The service discovery result of a client that wants notifications from `nodes`.
pub fn disco_info(nodes: &[&str]) -> String {
    let features: String = nodes
        .iter()
        .map(|node| format!("<feature var='{node}+notify'/>"))
        .collect();
    format!(
        "<query xmlns='{INFO}'><identity category='client' type='pc' name='test'/>{features}</query>"
    )
}

pub fn receive_other_than_presence(client: &mut Client) -> TestResult<Element> {
    loop {
        let stanza = client.receive()?;
        if stanza.name != "presence" {
            return Ok(stanza);
        }
    }
}

/// Receives the reply to a request and the notification that it causes, which can come in either order.
pub fn receive_reply_and_message(client: &mut Client) -> TestResult<(Element, Element)> {
    let first = receive_other_than_presence(client)?;
    let second = receive_other_than_presence(client)?;
    Ok(if first.name == "iq" {
        (first, second)
    } else {
        (second, first)
    })
}

/// Returns the ID of the next request, which must ask `to` for the content of `ver`.
pub fn expect_request(client: &mut Client, to: &str, ver: &str) -> TestResult<String> {
    let request = receive_other_than_presence(client)?;
    request_id(request, "jabber:client", domain(to), to, ver)
}

fn request_id(
    request: Element,
    namespace: &str,
    from: &str,
    to: &str,
    ver: &str,
) -> TestResult<String> {
    let id = request.attribute("id").ok_or("missing request ID")?.into();
    request.without_attribute("id").assert_xml(&format!(
        "<iq xmlns='{namespace}' type='get' from='{from}' to='{to}'><query xmlns='{INFO}' node='{CLIENT_NODE}#{ver}'/></iq>"
    ))?;
    Ok(id)
}

fn domain(resource: &str) -> &str {
    let bare = resource.split_once('/').map_or(resource, |(bare, _)| bare);
    bare.split_once('@').map_or(bare, |(_, domain)| domain)
}

/// Answers the server, which asked in the name of the host `from`.
pub fn answer(client: &mut Client, from: &str, id: &str, nodes: &[&str]) -> TestResult {
    client.send(&format!(
        "<iq type='result' to='{from}' id='{id}'>{}</iq>",
        disco_info(nodes)
    ))
}

/// Starts a server where `bob@b.test` and alice see each other's presence.
pub fn start_with_contact() -> TestResult<(SingleServer, RawS2sPeer, Client)> {
    let fixture = SingleServer::start_bidirectional_with_extensions("", EXTENSIONS)?;
    let mut peer = authenticated(&fixture)?;
    let mut alice = user(&fixture.suite, "alice")?;
    alice.send("<presence type='subscribed' to='bob@b.test'/>")?;
    barrier(&mut alice)?;
    peer.send("<presence type='subscribe' from='bob@b.test' to='alice@a.test'/>")?;
    let approval = peer.receive()?;
    approval.assert_name("jabber:server", "presence");
    assert_eq!(approval.attribute("type"), Some("subscribed"));
    alice.send("<presence type='subscribe' to='bob@b.test'/>")?;
    let request = peer.receive()?;
    assert_eq!(request.attribute("type"), Some("subscribe"), "{request:?}");
    peer.send(&format!(
        "<presence type='subscribed' from='bob@b.test' to='alice@a.test'/><iq type='get' id='settled' from='b.test' to='a.test'><query xmlns='{INFO}'/></iq>"
    ))?;
    let settled = peer.receive()?;
    assert_eq!(settled.attribute("id"), Some("settled"), "{settled:?}");
    Ok((fixture, peer, alice))
}

pub fn announce_from(peer: &mut RawS2sPeer, from: &str, ver: &str) -> TestResult {
    peer.send(&format!(
        "<presence from='{from}' to='alice@a.test'>{}</presence>",
        capabilities(Some("sha-1"), CLIENT_NODE, ver)
    ))
}

pub fn expect_contact_request(peer: &mut RawS2sPeer, to: &str, ver: &str) -> TestResult<String> {
    request_id(peer.receive()?, "jabber:server", "alice@a.test", to, ver)
}

pub fn answer_from(peer: &mut RawS2sPeer, from: &str, id: &str, nodes: &[&str]) -> TestResult {
    peer.send(&format!(
        "<iq type='result' from='{from}' to='alice@a.test' id='{id}'>{}</iq>",
        disco_info(nodes)
    ))
}

/// Checks that nothing but presence reached the client before the reply to this request.
pub fn expect_silence(client: &mut Client) -> TestResult {
    client.send("<iq type='get' id='silence'><query xmlns='urn:test:silence'/></iq>")?;
    let reply = receive_other_than_presence(client)?;
    assert_eq!(reply.attribute("id"), Some("silence"), "{reply:?}");
    Ok(())
}

/// Closes the streams and checks that nothing but presence was left to read.
pub fn close(clients: impl IntoIterator<Item = Client>) -> TestResult {
    for mut client in clients {
        client.send("</stream:stream>")?;
        while let Some(stanza) = client.receive_or_footer()? {
            assert_eq!(stanza.name, "presence", "{stanza:?}");
        }
        client.expect_eof()?;
    }
    Ok(())
}

pub fn regroup(client: &mut Client, contact: &str, group: &str) -> TestResult {
    set_roster(
        client,
        &format!("<item jid='{contact}'><group>{group}</group></item>"),
    )
}

pub fn remove_contact(client: &mut Client, contact: &str) -> TestResult {
    set_roster(
        client,
        &format!("<item jid='{contact}' subscription='remove'/>"),
    )
}

fn set_roster(client: &mut Client, item: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' id='roster'><query xmlns='jabber:iq:roster'>{item}</query></iq>"
    ))?;
    let reply = receive_other_than_presence(client)?;
    assert_eq!(reply.attribute("id"), Some("roster"), "{reply:?}");
    assert_done(&reply);
    Ok(())
}

/// The owner of a node, the publisher of its last item, and the content of the notification.
pub type LastItem<'a> = (&'a str, &'a str, String);

/// Makes `client` available with an interest in `nodes` and returns when it got all that this brings, which must be
/// these last items. Returns their stamps.
pub fn want(
    client: &mut Client,
    jid: &str,
    nodes: &[&str],
    expected: &[LastItem<'_>],
) -> TestResult<Vec<String>> {
    static CALLS: AtomicU32 = AtomicU32::new(0);
    let call = CALLS.fetch_add(1, Ordering::Relaxed);
    // An account gets its own items first and one round after another, so the second marker ends the first round.
    let markers = [1, 2].map(|round| format!("round-{call}-{round}"));
    for marker in &markers {
        publish(client, marker, "1", TUNE)?;
    }
    let mut nodes = nodes.to_vec();
    let mut received = Vec::new();
    for marker in &markers {
        nodes.push(marker);
        // The server cannot verify this hash, so it asks each client.
        let ver = nodes.join("+");
        client.send(&format!(
            "<presence>{}</presence>",
            capabilities(Some("sha-256"), CLIENT_NODE, &ver)
        ))?;
        loop {
            let stanza = receive_other_than_presence(client)?;
            if stanza.name == "iq" {
                let id = request_id(stanza, "jabber:client", domain(jid), jid, &ver)?;
                answer(client, domain(jid), &id, &nodes)?;
                continue;
            }
            let (owner, node, is_last) = origin(&stanza)?;
            if is_last {
                // A change that still waited brings the same item before.
                received.retain(|earlier| origin(earlier).ok() != Some((owner, node, false)));
                if node == Some(marker) {
                    break;
                }
            }
            received.push(stanza);
        }
    }
    assert_eq!(received.len(), expected.len(), "{received:?}");
    received
        .iter()
        .zip(expected)
        .map(|(message, (owner, publisher, content))| {
            let (_, stamp) = check_notification(message, [owner, jid, publisher], content)?;
            stamp.ok_or_else(|| format!("no stamp: {content}").into())
        })
        .collect()
}

/// The owner and the node of a notification, and whether it brings the last item.
fn origin(message: &Element) -> TestResult<(Option<&str>, Option<&str>, bool)> {
    let node = message.child(EVENT, "event")?.children[0].attribute("node");
    let is_last = message.child(DELAY, "delay").is_ok();
    Ok((message.attribute("from"), node, is_last))
}

pub fn item(node: &str, id: &str) -> String {
    item_with(node, id, TUNE)
}

/// The content of a notification of an item that was published with this payload.
pub fn item_with(node: &str, id: &str, payload: &str) -> String {
    format!(
        "<items node='{node}'><item id='{id}'>{}</item></items>",
        stored(payload)
    )
}

/// A payload as the server keeps it.
pub fn stored(payload: &str) -> String {
    payload.replacen(" xmlns=", " xml:lang='' xml:space='default' xmlns=", 1)
}

pub fn retraction(node: &str, id: &str) -> String {
    format!("<items node='{node}'><retract id='{id}'/></items>")
}

/// Checks a notification from `owner` to `to` with this content, which `requester` caused.
/// Returns the ID of the message and the stamp of an item that is not new.
pub fn check_notification(
    message: &Element,
    [owner, to, requester]: [&str; 3],
    content: &str,
) -> TestResult<(String, Option<String>)> {
    assert_eq!(message.name, "message", "{message:?}");
    for (name, value) in [("type", "headline"), ("from", owner), ("to", to)] {
        assert_eq!(message.attribute(name), Some(value), "{message:?}");
    }
    let id = message.attribute("id").ok_or("missing message ID")?.into();
    let (event, addresses, delay) = match message.children.as_slice() {
        [event, addresses] => (event, addresses, None),
        [event, addresses, delay] => (event, addresses, Some(delay)),
        _ => return Err(format!("unexpected children: {message:?}").into()),
    };
    event.assert_xml(&format!("<event xmlns='{EVENT}'>{content}</event>"))?;
    addresses.assert_xml(&format!(
        "<addresses xmlns='{ADDRESS}'><address type='replyto' jid='{requester}'/></addresses>"
    ))?;
    let stamp = delay.map(|delay| {
        let stamp = delay.attribute("stamp").ok_or("missing stamp")?;
        delay.assert_xml(&format!("<delay xmlns='{DELAY}' stamp='{stamp}'/>"))?;
        TestResult::Ok(stamp.into())
    });
    Ok((id, stamp.transpose()?))
}

/// Expects a notification of a change that just happened, and returns its ID. See [`check_notification`].
pub fn expect_news(client: &mut Client, route: [&str; 3], content: &str) -> TestResult<String> {
    let (id, stamp) = check_notification(&receive_other_than_presence(client)?, route, content)?;
    assert_eq!(stamp, None, "{content}");
    Ok(id)
}

/// Expects the item that a resource gets when it becomes available, and returns its stamp. See
/// [`check_notification`].
pub fn expect_last_item(
    client: &mut Client,
    route: [&str; 3],
    content: &str,
) -> TestResult<String> {
    let (_, stamp) = check_notification(&receive_other_than_presence(client)?, route, content)?;
    stamp.ok_or_else(|| format!("no stamp: {content}").into())
}

fn ask(client: &mut Client, kind: &str, actions: &str) -> TestResult<Element> {
    ask_in(client, PUBSUB, kind, actions)
}

/// Sends a request to the sender's own account.
fn ask_in(client: &mut Client, namespace: &str, kind: &str, actions: &str) -> TestResult<Element> {
    ask_at(client, None, namespace, kind, actions)
}

/// Sends a request to the account `to`, or to the sender's own one.
pub fn ask_at(
    client: &mut Client,
    to: Option<&str>,
    namespace: &str,
    kind: &str,
    actions: &str,
) -> TestResult<Element> {
    client.send(&request_in(namespace, kind, to, actions))?;
    let reply = receive_other_than_presence(client)?;
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("id"), Some("pep"), "{reply:?}");
    Ok(reply)
}

pub fn assert_refused(reply: &Element, (class, condition, pubsub): Refusal<'_>) -> TestResult {
    assert_eq!(reply.attribute("type"), Some("error"), "{reply:?}");
    let [error] = reply.children.as_slice() else {
        return Err(format!("expected only an error: {reply:?}").into());
    };
    assert_eq!(error.attribute("type"), Some(class), "{error:?}");
    error.child(STANZAS, condition)?;
    error.child(STANZAS, "text")?;
    match (&error.children[2..], pubsub) {
        ([], None) => Ok(()),
        ([actual], Some(expected)) => actual.assert_xml(&format!("<{expected} xmlns='{ERRORS}'/>")),
        _ => Err(format!("expected {pubsub:?}: {error:?}").into()),
    }
}

pub fn expect_refusal(
    client: &mut Client,
    kind: &str,
    actions: &str,
    refusal: Refusal<'_>,
) -> TestResult {
    assert_refused(&ask(client, kind, actions)?, refusal)
}

/// Expects the error of a read that finds nothing, which repeats the request.
pub fn assert_nothing_found(mut reply: Element, items: &str) -> TestResult {
    let request = reply.children.remove(0);
    request.assert_xml(&format!("<pubsub xmlns='{PUBSUB}'>{items}</pubsub>"))?;
    assert_refused(&reply, NOT_FOUND)
}

pub fn expect_nothing_found(client: &mut Client, items: &str) -> TestResult {
    assert_nothing_found(ask(client, "get", items)?, items)
}

pub fn expect_owner_refusal(
    client: &mut Client,
    kind: &str,
    actions: &str,
    refusal: Refusal<'_>,
) -> TestResult {
    assert_refused(&ask_in(client, OWNER, kind, actions)?, refusal)
}

fn assert_done(reply: &Element) {
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert!(reply.children.is_empty(), "{reply:?}");
}

pub fn subscription(action: &str, node: &str, jid: &str) -> String {
    format!("<{action} node='{node}' jid='{jid}'/>")
}

pub fn assert_subscribed(reply: &Element, node: &str, jid: &str) -> TestResult {
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    let [pubsub] = reply.children.as_slice() else {
        return Err(format!("expected one payload: {reply:?}").into());
    };
    pubsub.assert_xml(&format!(
        "<pubsub xmlns='{PUBSUB}'><subscription node='{node}' jid='{jid}' subscription='subscribed'/></pubsub>"
    ))
}

/// Subscribes an address of the client to a node that has no last item for it.
pub fn subscribe(client: &mut Client, owner: &str, node: &str, jid: &str) -> TestResult {
    let actions = subscription("subscribe", node, jid);
    let reply = ask_at(client, Some(owner), PUBSUB, "set", &actions)?;
    assert_subscribed(&reply, node, jid)
}

/// Subscribes the client to a node and expects its last item, which can come before the reply. Returns the stamp. See
/// [`check_notification`].
pub fn subscribe_to_items(
    client: &mut Client,
    route: [&str; 3],
    node: &str,
    content: &str,
) -> TestResult<String> {
    let [owner, jid, _] = route;
    let actions = subscription("subscribe", node, jid);
    client.send(&request_in(PUBSUB, "set", Some(owner), &actions))?;
    let (reply, message) = receive_reply_and_message(client)?;
    assert_subscribed(&reply, node, jid)?;
    let (_, stamp) = check_notification(&message, route, content)?;
    stamp.ok_or_else(|| format!("no stamp: {content}").into())
}

/// Receives the reply to a subscription and the last item that it brings, which can come first. A change that stored the
/// item and is still on its way comes before the last item.
pub fn receive_subscribed_item(
    mut receive: impl FnMut() -> TestResult<Element>,
    route: [&str; 3],
    node: &str,
    content: &str,
) -> TestResult {
    let (mut is_subscribed, mut stamp) = (false, None);
    while !is_subscribed || stamp.is_none() {
        let stanza = receive()?;
        if stanza.name == "iq" {
            assert_subscribed(&stanza, node, route[1])?;
            is_subscribed = true;
        } else {
            (_, stamp) = check_notification(&stanza, route, content)?;
        }
    }
    Ok(())
}

/// Ends the subscription of an address of the client and returns whether there was one.
pub fn unsubscribe(client: &mut Client, owner: &str, node: &str, jid: &str) -> TestResult<bool> {
    let actions = subscription("unsubscribe", node, jid);
    let reply = ask_at(client, Some(owner), PUBSUB, "set", &actions)?;
    if reply.attribute("type") == Some("result") {
        assert_done(&reply);
        return Ok(true);
    }
    assert_refused(
        &reply,
        ("cancel", "unexpected-request", Some("not-subscribed")),
    )?;
    Ok(false)
}

pub fn publishing(node: &str, id: &str, payload: &str) -> String {
    format!("<publish node='{node}'><item id='{id}'>{payload}</item></publish>")
}

fn submitted(form_type: &str, fields: &[(&str, &str)]) -> String {
    let fields: String = fields
        .iter()
        .map(|(var, value)| format!("<field var='{var}'><value>{value}</value></field>"))
        .collect();
    format!(
        "<x xmlns='{FORMS}' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#{form_type}</value></field>{fields}</x>"
    )
}

pub fn publish_options(fields: &[(&str, &str)]) -> String {
    let form = submitted("publish-options", fields);
    format!("<publish-options>{form}</publish-options>")
}

pub fn creation(node: &str, fields: &[(&str, &str)]) -> String {
    let form = submitted("node_config", fields);
    format!("<create node='{node}'/><configure>{form}</configure>")
}

pub fn configuration(node: &str, fields: &[(&str, &str)]) -> String {
    let form = submitted("node_config", fields);
    format!("<configure node='{node}'>{form}</configure>")
}

pub fn create(client: &mut Client, node: &str, fields: &[(&str, &str)]) -> TestResult {
    assert_done(&ask(client, "set", &creation(node, fields))?);
    Ok(())
}

/// Sends a request that changes a node and expects an empty result.
pub fn manage(client: &mut Client, actions: &str) -> TestResult {
    assert_done(&ask_in(client, OWNER, "set", actions)?);
    Ok(())
}

pub fn configure(client: &mut Client, node: &str, fields: &[(&str, &str)]) -> TestResult {
    manage(client, &configuration(node, fields))
}

/// Returns the element that holds the configuration form of a node, or the default one.
pub fn configuration_form(client: &mut Client, node: Option<&str>) -> TestResult<Element> {
    let actions = match node {
        Some(node) => format!("<configure node='{node}'/>"),
        None => "<default/>".into(),
    };
    let mut reply = ask_in(client, OWNER, "get", &actions)?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    let mut pubsub = reply.children.pop().ok_or("missing payload")?;
    pubsub.assert_name(OWNER, "pubsub");
    assert_eq!(pubsub.children.len(), 1, "{pubsub:?}");
    pubsub.children.pop().ok_or_else(|| "missing form".into())
}

pub fn expect_settings(
    client: &mut Client,
    node: &str,
    expected: &[(&str, &[&str])],
) -> TestResult {
    let form = configuration_form(client, Some(node))?;
    let fields = &form.child(FORMS, "x")?.children;
    for (var, values) in expected {
        let field = fields
            .iter()
            .find(|field| field.attribute("var") == Some(var))
            .ok_or_else(|| format!("missing {var}: {form:?}"))?;
        let actual: Vec<_> = field
            .children
            .iter()
            .filter(|child| child.name == "value")
            .map(|value| value.text.as_str())
            .collect();
        assert_eq!(actual, *values, "{var}");
    }
    Ok(())
}

pub fn publish(client: &mut Client, node: &str, id: &str, payload: &str) -> TestResult {
    publish_with(client, node, id, payload, "")
}

pub fn publish_with(
    client: &mut Client,
    node: &str,
    id: &str,
    payload: &str,
    options: &str,
) -> TestResult {
    let reply = ask(
        client,
        "set",
        &format!("{}{options}", publishing(node, id, payload)),
    )?;
    assert_published(&reply, node, id)
}

pub fn assert_published(reply: &Element, node: &str, id: &str) -> TestResult {
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    let [pubsub] = reply.children.as_slice() else {
        return Err(format!("expected one payload: {reply:?}").into());
    };
    pubsub.assert_xml(&format!(
        "<pubsub xmlns='{PUBSUB}'><publish node='{node}'><item id='{id}'/></publish></pubsub>"
    ))
}

/// Publishes without an item id and returns the one from the server.
pub fn publish_unnamed(client: &mut Client, node: &str) -> TestResult<String> {
    let actions = format!("<publish node='{node}'><item>{TUNE}</item></publish>");
    let reply = ask(client, "set", &actions)?;
    let publish = reply.child(PUBSUB, "pubsub")?.child(PUBSUB, "publish")?;
    assert_eq!(publish.attribute("node"), Some(node), "{publish:?}");
    let id = publish.child(PUBSUB, "item")?.attribute("id");
    Ok(id.ok_or("missing item id")?.into())
}

pub fn retract(client: &mut Client, node: &str, id: &str) -> TestResult {
    retract_with(client, node, id, "")
}

pub fn retract_with(client: &mut Client, node: &str, id: &str, attributes: &str) -> TestResult {
    let actions = format!("<retract node='{node}'{attributes}><item id='{id}'/></retract>");
    assert_done(&ask(client, "set", &actions)?);
    Ok(())
}

pub struct Page {
    pub items: Element,
    /// The first position and the item count of the paging element.
    pub set: Option<(String, String)>,
}

impl Page {
    pub fn ids(&self) -> Vec<&str> {
        self.items
            .children
            .iter()
            .map(|item| item.attribute("id").unwrap_or_default())
            .collect()
    }
}

pub fn retrieve(client: &mut Client, actions: &str) -> TestResult<Page> {
    retrieve_from(client, None, actions)
}

/// Retrieves items of the account `owner`, or of the client's own one.
pub fn retrieve_from(client: &mut Client, owner: Option<&str>, actions: &str) -> TestResult<Page> {
    page_of(ask_at(client, owner, PUBSUB, "get", actions)?)
}

pub fn page_of(mut reply: Element) -> TestResult<Page> {
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    let mut children = reply.children.pop().ok_or("missing payload")?.children;
    let set = match children.len() {
        1 => None,
        _ => children.pop(),
    }
    .map(|set| {
        set.assert_name(RSM, "set");
        TestResult::Ok((
            set.child(RSM, "first")?.text.clone(),
            set.child(RSM, "count")?.text.clone(),
        ))
    })
    .transpose()?;
    let items = children.pop().ok_or("missing items")?;
    items.assert_name(PUBSUB, "items");
    Ok(Page { items, set })
}

/// Asks for the page of at most `max` items before `position`, or for the newest page.
pub fn paged(items: &str, max: Option<u32>, position: Option<&str>) -> String {
    let max = max
        .map(|max| format!("<max>{max}</max>"))
        .unwrap_or_default();
    let position = position
        .map(|position| format!("<before>{position}</before>"))
        .unwrap_or_default();
    format!("{items}<set xmlns='{RSM}'>{max}{position}</set>")
}

pub fn expect_items(client: &mut Client, node: &str, items: &str) -> TestResult {
    let page = retrieve(client, &format!("<items node='{node}'/>"))?;
    assert_eq!(page.set, None);
    page.items.assert_xml(&format!(
        "<items xmlns='{PUBSUB}' node='{node}'>{items}</items>"
    ))
}

/// Receives one `<iq/>` or `<presence/>` with content, with the exact bytes that the server wrote.
pub fn receive_raw(client: &mut Client) -> TestResult<String> {
    assert!(!client.has_buffered_input());
    let mut raw = Vec::new();
    let mut chunk = [0; 4_096];
    while !raw.ends_with(b"</iq>") && !raw.ends_with(b"</presence>") {
        let read = client.transport().read(&mut chunk)?;
        if read == 0 {
            return Err("stream ended before the reply".into());
        }
        raw.extend_from_slice(&chunk[..read]);
    }
    Ok(String::from_utf8(raw)?)
}
