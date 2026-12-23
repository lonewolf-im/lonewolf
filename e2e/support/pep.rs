// SPDX-License-Identifier: Apache-2.0

use std::io::Read;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha1::{Digest, Sha1};

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

pub const PUBSUB: &str = "http://jabber.org/protocol/pubsub";
pub const OWNER: &str = "http://jabber.org/protocol/pubsub#owner";
pub const EXTENSIONS: &str = "'roster', 'disco', 'pep'";
pub const INFO: &str = "http://jabber.org/protocol/disco#info";
pub const TUNE: &str = "<tune xmlns='http://jabber.org/protocol/tune'/>";

const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const ERRORS: &str = "http://jabber.org/protocol/pubsub#errors";
const RSM: &str = "http://jabber.org/protocol/rsm";
const FORMS: &str = "jabber:x:data";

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

fn ask(client: &mut Client, kind: &str, actions: &str) -> TestResult<Element> {
    ask_in(client, PUBSUB, kind, actions)
}

/// Sends a request to the sender's own account.
fn ask_in(client: &mut Client, namespace: &str, kind: &str, actions: &str) -> TestResult<Element> {
    client.send(&request_in(namespace, kind, None, actions))?;
    let reply = client.receive()?;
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
    let actions = format!("<retract node='{node}'><item id='{id}'/></retract>");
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
    let mut reply = ask(client, "get", actions)?;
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

/// Receives one `<iq/>` with the exact bytes that the server wrote.
pub fn receive_raw(client: &mut Client) -> TestResult<String> {
    assert!(!client.has_buffered_input());
    let mut raw = Vec::new();
    let mut chunk = [0; 4_096];
    while !raw.ends_with(b"</iq>") {
        let read = client.transport().read(&mut chunk)?;
        if read == 0 {
            return Err("stream ended before the reply".into());
        }
        raw.extend_from_slice(&chunk[..read]);
    }
    Ok(String::from_utf8(raw)?)
}
