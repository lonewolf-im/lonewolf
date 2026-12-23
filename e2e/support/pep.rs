// SPDX-License-Identifier: Apache-2.0

use std::io::Read;

use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

pub const PUBSUB: &str = "http://jabber.org/protocol/pubsub";
pub const EXTENSIONS: &str = "'roster', 'disco', 'pep'";
pub const TUNE: &str = "<tune xmlns='http://jabber.org/protocol/tune'/>";

const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const ERRORS: &str = "http://jabber.org/protocol/pubsub#errors";
const RSM: &str = "http://jabber.org/protocol/rsm";

/// The class, the condition, and the pubsub condition of a refusal.
pub type Refusal<'a> = (&'a str, &'a str, Option<&'a str>);

pub const NOT_FOUND: Refusal<'_> = ("cancel", "item-not-found", None);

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
    let to = to.map(|to| format!(" to='{to}'")).unwrap_or_default();
    format!("<iq type='{kind}' id='pep'{to}><pubsub xmlns='{PUBSUB}'>{actions}</pubsub></iq>")
}

/// Sends a request to the sender's own account.
fn ask(client: &mut Client, kind: &str, actions: &str) -> TestResult<Element> {
    client.send(&request(kind, None, actions))?;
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

pub fn publishing(node: &str, id: &str, payload: &str) -> String {
    format!("<publish node='{node}'><item id='{id}'>{payload}</item></publish>")
}

pub fn publish_options(fields: &[(&str, &str)]) -> String {
    let fields: String = fields
        .iter()
        .map(|(var, value)| format!("<field var='{var}'><value>{value}</value></field>"))
        .collect();
    format!(
        "<publish-options><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/pubsub#publish-options</value></field>{fields}</x></publish-options>"
    )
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
    let reply = ask(client, "set", &actions)?;
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert!(reply.children.is_empty(), "{reply:?}");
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
