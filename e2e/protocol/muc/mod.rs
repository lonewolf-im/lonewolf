// SPDX-License-Identifier: Apache-2.0

mod admin;
mod affiliations;
mod config;
mod discovery;
mod failures;
mod history;
mod invitations;
mod metrics;
mod moderation;
mod nicknames;
mod occupants;
mod paging;
mod persistence;
mod private;
mod s2s;
mod subject;

use std::time::{Duration, Instant};

use lonewolf_core::RunError;
use lonewolf_extension::RegistrationError;

use crate::support::component::room::{CONFIG as COMPONENT, ping, through_ping};
use crate::support::component::{ComponentClient, NAMESPACE as COMPONENT_NAMESPACE, write_secret};
use crate::support::xml::Element;
use crate::support::{C2sSuite, Client, PASSWORD, TestResult};

const CLIENT: &str = "jabber:client";
const STANZAS: &str = "urn:ietf:params:xml:ns:xmpp-stanzas";
const DISCO_INFO: &str = "http://jabber.org/protocol/disco#info";
const DISCO_ITEMS: &str = "http://jabber.org/protocol/disco#items";
const MUC: &str = "http://jabber.org/protocol/muc";
const STABLE_ID: &str = "http://jabber.org/protocol/muc#stable_id";
const RSM: &str = "http://jabber.org/protocol/rsm";
const SERVICE: &str = "conference.localhost";
const ROOM: &str = "room@conference.localhost";
const ALICE: &str = "alice@localhost/desk";
const ALICE_PHONE: &str = "alice@localhost/phone";
const BOB: &str = "bob@localhost/phone";
const CAROL: &str = "carol@localhost/tablet";
const BLOCKING: &str = "urn:xmpp:blocking";
const MUC_USER: &str = "http://jabber.org/protocol/muc#user";
const MUC_OWNER: &str = "http://jabber.org/protocol/muc#owner";
const DELAY: &str = "urn:xmpp:delay";
const DATA: &str = "jabber:x:data";
const FIRSTWITCH: &str = "room@conference.localhost/firstwitch";
const SECONDWITCH: &str = "room@conference.localhost/secondwitch";
const THIRDWITCH: &str = "room@conference.localhost/thirdwitch";
const BODY: &str = "Harpier cries: 'tis time, 'tis time.";
const INSTANT: &str = "<query xmlns='http://jabber.org/protocol/muc#owner'><x xmlns='jabber:x:data' type='submit'/></query>";
const FOREIGN_DELAY: &str =
    "<delay xmlns='urn:xmpp:delay' from='other.example' stamp='2003-09-10T23:08:25Z'/>";
const ROOM_FEATURES: [&str; 11] = [
    "http://jabber.org/protocol/muc",
    "http://jabber.org/protocol/muc#register",
    "http://jabber.org/protocol/muc#stable_id",
    "http://jabber.org/protocol/rsm",
    "jabber:iq:register",
    "muc_hidden",
    "muc_open",
    "muc_semianonymous",
    "muc_temporary",
    "muc_unmoderated",
    "muc_unsecured",
];
const OTHER_HOST: &str = "[hosts.'other.localhost'.tls]\ncertificate_chain_path='certificate.pem'\nprivate_key_path='private-key.pem'";

fn alice(suite: &C2sSuite) -> TestResult<Client> {
    suite.create_account("alice", PASSWORD)?;
    suite.connect("alice", PASSWORD, "desk")
}

fn user(suite: &C2sSuite, name: &str, resource: &str) -> TestResult<Client> {
    suite.create_account(name, PASSWORD)?;
    suite.connect(name, PASSWORD, resource)
}

fn join(client: &mut Client, occupant: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}'><x xmlns='{MUC}'/></presence>"
    ))
}

fn item(affiliation: &str, role: &str, jid: Option<&str>) -> String {
    match jid {
        Some(jid) => format!("<item affiliation='{affiliation}' role='{role}' jid='{jid}'/>"),
        None => format!("<item affiliation='{affiliation}' role='{role}'/>"),
    }
}

fn renamed_item(affiliation: &str, role: &str, jid: Option<&str>, nick: &str) -> String {
    item(affiliation, role, jid).replacen("/>", &format!(" nick='{nick}'/>"), 1)
}

fn statuses(codes: &[u16]) -> String {
    codes
        .iter()
        .map(|code| format!("<status code='{code}'/>"))
        .collect()
}

fn presence(from: &str, to: &str, item: &str, codes: &[u16]) -> String {
    let codes = statuses(codes);
    format!(
        "<presence xmlns='{CLIENT}' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
    )
}

fn unavailable(from: &str, to: &str, item: &str, codes: &[u16]) -> String {
    let codes = statuses(codes);
    format!(
        "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
    )
}

/// Expects, in any order, one destroy notice to each `(owner, occupant)` pair's occupant address, for rooms destroyed
/// because their owner's account was deleted. The owner's departure from a room may come before that room's notice,
/// because the owner's sessions end while its rooms are destroyed.
fn expect_owner_gone(
    client: &mut Client,
    rooms: &[(&str, &str)],
    to: &str,
    wrap: impl Fn(String) -> String,
) -> TestResult {
    let mut pending = rooms.to_vec();
    while !pending.is_empty() {
        let stanza = client.receive()?;
        let from = stanza.attribute("from").unwrap_or_default();
        let index = pending
            .iter()
            .position(|(owner, occupant)| *owner == from || *occupant == from)
            .ok_or_else(|| format!("unexpected stanza {stanza:?}"))?;
        let (owner, occupant) = pending[index];
        if from == owner {
            stanza.assert_xml(&wrap(unavailable(
                owner,
                to,
                &item("owner", "none", None),
                &[],
            )))?;
            continue;
        }
        stanza.assert_xml(&wrap(format!(
            "<presence xmlns='{CLIENT}' type='unavailable' from='{occupant}' to='{to}'><x xmlns='{MUC_USER}'>{}<destroy/>{}</x></presence>",
            item("none", "none", None),
            statuses(&[110])
        )))?;
        pending.remove(index);
    }
    Ok(())
}

fn subject(room: &str, to: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' from='{room}' to='{to}'><subject/></message>"
    )
}

fn stored_subject(from: &str, to: &str, subjects: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' from='{from}' to='{to}'>{subjects}</message>"
    )
}

/// Expects `expected` with one added `<delay/>` from `room` whose stamp is a UTC date and time.
fn expect_delayed(client: &mut Client, room: &str, expected: &str) -> TestResult {
    let mut message = client.receive()?;
    let delays: Vec<&Element> = message
        .children
        .iter()
        .filter(|child| child.namespace == DELAY && child.name == "delay")
        .collect();
    assert_eq!(delays.len(), 1, "{message:?}");
    assert_eq!(delays[0].attribute("from"), Some(room), "{message:?}");
    let stamp = delays[0].attribute("stamp").ok_or("missing delay stamp")?;
    assert_eq!(stamp.len(), 20, "{stamp}");
    assert!(
        stamp.ends_with('Z') && stamp.as_bytes()[10] == b'T',
        "{stamp}"
    );
    message
        .children
        .retain(|child| child.namespace != DELAY || child.name != "delay");
    message.assert_xml(expected)
}

fn forged_delays(senders: &[&str]) -> String {
    senders
        .iter()
        .map(|from| format!("<delay xmlns='{DELAY}' from='{from}' stamp='2002-09-10T23:08:25Z'/>"))
        .collect()
}

fn groupchat(from: &str, to: &str, id: &str) -> String {
    format!(
        "<message xmlns='{CLIENT}' type='groupchat' id='{id}' from='{from}' to='{to}'><body>{BODY}</body></message>"
    )
}

fn create(owner: &mut Client, real: &str, occupant: &str) -> TestResult {
    let (room, _) = occupant
        .split_once('/')
        .ok_or("occupant JID without a nickname")?;
    join(owner, occupant)?;
    owner.expect_xml(&presence(
        occupant,
        real,
        &item("owner", "moderator", Some(real)),
        &[110, 201],
    ))?;
    owner.expect_xml(&subject(room, real))
}

fn unlock(owner: &mut Client, real: &str) -> TestResult {
    owner.send(&format!(
        "<iq type='set' to='{ROOM}' id='create1'>{INSTANT}</iq>"
    ))?;
    owner.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{ROOM}' to='{real}'/>"
    ))
}

fn open(owner: &mut Client, real: &str, occupant: &str) -> TestResult {
    create(owner, real, occupant)?;
    unlock(owner, real)
}

fn enter_as_participant(
    joiner: &mut Client,
    real: &str,
    occupant: &str,
    occupants: &[String],
) -> TestResult {
    enter_with_history(joiner, real, occupant, occupants, &[])
}

/// Expects each of `history` with its `<delay/>` from the room between the joiner's own presence and the subject.
fn enter_with_history(
    joiner: &mut Client,
    real: &str,
    occupant: &str,
    occupants: &[String],
    history: &[String],
) -> TestResult {
    join(joiner, occupant)?;
    for expected in occupants {
        joiner.expect_xml(expected)?;
    }
    joiner.expect_xml(&presence(
        occupant,
        real,
        &item("none", "participant", None),
        &[110],
    ))?;
    for expected in history {
        expect_delayed(joiner, ROOM, expected)?;
    }
    joiner.expect_xml(&subject(ROOM, real))
}

fn room_with_bob(suite: &C2sSuite) -> TestResult<(Client, Client)> {
    let mut alice = alice(suite)?;
    let mut bob = user(suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    Ok((alice, bob))
}

fn assert_departure(stanza: &Element, occupant: &str) {
    stanza.assert_name(CLIENT, "presence");
    assert_eq!(stanza.attribute("type"), Some("unavailable"), "{stanza:?}");
    assert_eq!(stanza.attribute("from"), Some(occupant), "{stanza:?}");
}

fn depart(leaver: &mut Client, occupant: &str, remaining: &mut [&mut Client]) -> TestResult {
    leaver.send(&format!("<presence type='unavailable' to='{occupant}'/>"))?;
    assert_departure(&leaver.receive()?, occupant);
    for client in remaining {
        assert_departure(&client.receive()?, occupant);
    }
    Ok(())
}

fn expect_refusal(client: &mut Client, expected: &str) -> TestResult {
    assert_refusal(client.receive()?, expected)
}

/// Compares a refusal without the optional error text, `by` attribute and echoed payload.
/// A presence refusal must still echo the `muc` element.
fn assert_refusal(mut stanza: Element, expected: &str) -> TestResult {
    let presence = stanza.name == "presence";
    stanza.children.retain(|child| {
        child.name == "error" || (presence && child.namespace == MUC && child.name == "x")
    });
    if let Some(index) = stanza
        .children
        .iter()
        .position(|child| child.name == "error")
    {
        let mut error = stanza.children.remove(index).without_attribute("by");
        error
            .children
            .retain(|child| !(child.namespace == STANZAS && child.name == "text"));
        stanza.children.insert(index, error);
    }
    stanza.assert_xml(expected)
}

fn presence_refusal(id: &str, from: &str, to: &str, error: &str) -> String {
    format!(
        "<presence xmlns='{CLIENT}' type='error' id='{id}' from='{from}' to='{to}'><x xmlns='{MUC}'/>{error}</presence>"
    )
}

fn stanza_error(error_type: &str, condition: &str) -> String {
    format!("<error type='{error_type}'><{condition} xmlns='{STANZAS}'/></error>")
}

fn described_error(error_type: &str, condition: &str, text: &str) -> String {
    format!(
        "<error type='{error_type}'><{condition} xmlns='{STANZAS}'/><text xmlns='{STANZAS}' xml:lang='en'>{text}</text></error>"
    )
}

fn refused_join(client: &mut Client, id: &str, occupant: &str) -> TestResult {
    client.send(&format!(
        "<presence to='{occupant}' id='{id}'><x xmlns='{MUC}'/></presence>"
    ))
}

fn expect_room_info(client: &mut Client, id: &str, to: &str) -> TestResult {
    let reply = client.receive()?;
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(ROOM), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(to), "{reply:?}");
    let query = reply.child(DISCO_INFO, "query")?;
    let identities = query
        .children
        .iter()
        .filter(|child| child.name == "identity")
        .map(|identity| (identity.attribute("category"), identity.attribute("type")))
        .collect::<Vec<_>>();
    assert_eq!(
        identities,
        [(Some("conference"), Some("text"))],
        "{reply:?}"
    );
    let mut features = query
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var"))
        .collect::<Vec<_>>();
    features.sort_unstable();
    assert_eq!(features, ROOM_FEATURES, "{reply:?}");
    assert_eq!(
        query.children.len(),
        identities.len() + features.len() + 1,
        "{reply:?}"
    );
    query
        .child(DATA, "x")?
        .assert_xml(&roominfo(&roominfo_field(
            "muc#roominfo_subjectmod",
            Some("boolean"),
            "Subject can be modified",
            "0",
        )))
}

fn roominfo(fields: &str) -> String {
    format!(
        "<x xmlns='{DATA}' type='result'><field type='hidden' var='FORM_TYPE'><value>http://jabber.org/protocol/muc#roominfo</value></field>{fields}</x>"
    )
}

fn roominfo_field(var: &str, kind: Option<&str>, label: &str, value: &str) -> String {
    let kind = kind.map_or_else(String::new, |kind| format!(" type='{kind}'"));
    format!("<field var='{var}' label='{label}'{kind}><value>{value}</value></field>")
}

fn expect_error(
    stanza: &Element,
    namespace: &str,
    kind: &str,
    (id, from, to): (&str, &str, &str),
    (condition, error_type): (&str, &str),
) -> TestResult {
    stanza.assert_name(namespace, kind);
    assert_eq!(stanza.attribute("type"), Some("error"), "{stanza:?}");
    assert_eq!(stanza.attribute("id"), Some(id), "{stanza:?}");
    assert_eq!(stanza.attribute("from"), Some(from), "{stanza:?}");
    assert_eq!(stanza.attribute("to"), Some(to), "{stanza:?}");
    let error = stanza.child(namespace, "error")?;
    assert_eq!(error.attribute("type"), Some(error_type), "{stanza:?}");
    error.child(STANZAS, condition)?;
    Ok(())
}

fn service_info(client: &mut Client, id: &str, service: &str, to: &str) -> TestResult {
    client.send(&format!(
        "<iq type='get' to='{service}' id='{id}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let reply = client.receive()?;
    assert_service_info(&reply, CLIENT, (id, service, to))
}

fn assert_service_info(
    reply: &Element,
    namespace: &str,
    (id, service, to): (&str, &str, &str),
) -> TestResult {
    reply.assert_name(namespace, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some(id), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(service), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(to), "{reply:?}");
    let query = reply.child(DISCO_INFO, "query")?;
    let identities = query
        .children
        .iter()
        .filter(|child| child.name == "identity")
        .map(|identity| (identity.attribute("category"), identity.attribute("type")))
        .collect::<Vec<_>>();
    assert_eq!(
        identities,
        [(Some("conference"), Some("text"))],
        "{reply:?}"
    );
    let mut features = query
        .children
        .iter()
        .filter(|child| child.name == "feature")
        .filter_map(|feature| feature.attribute("var"))
        .collect::<Vec<_>>();
    features.sort_unstable();
    assert_eq!(
        features,
        [DISCO_INFO, DISCO_ITEMS, MUC, STABLE_ID, RSM],
        "{reply:?}"
    );
    Ok(())
}

fn startup_error(started: TestResult<C2sSuite>) -> TestResult<RunError> {
    let error = started
        .err()
        .ok_or("started with a conflicting configuration")?;
    Ok(*error
        .downcast::<RunError>()
        .map_err(|error| format!("missing typed startup failure: {error}"))?)
}

fn assert_invalid_muc_options(error: &RunError, hosts: &[&str]) {
    assert!(
        matches!(
            error,
            RunError::Extensions {
                host,
                source: RegistrationError::InvalidOptions { extension: "muc", .. },
            } if hosts.contains(&host.as_str())
        ),
        "{error:?}"
    );
}

#[test]
fn host_items_list_the_conference_service() -> TestResult {
    for (options, service) in [
        ("", SERVICE),
        (
            "[hosts.localhost.muc]\ndomain='rooms.localhost'",
            "rooms.localhost",
        ),
    ] {
        let suite = C2sSuite::with_hosts(&format!(
            "[hosts.localhost]\nextensions=['disco', 'muc']\n{options}"
        ))?;
        let mut alice = alice(&suite)?;
        alice.send(&format!(
            "<iq type='get' to='localhost' id='host-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='host-items' from='localhost' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'><item jid='{service}'/></query></iq>"))?;
        service_info(&mut alice, "service-info", service, ALICE)?;
        alice.close()?;
    }
    Ok(())
}

#[test]
fn service_info_reports_conference_text() -> TestResult {
    let suite = C2sSuite::with_extensions("'muc'")?;
    let mut alice = alice(&suite)?;
    service_info(&mut alice, "lx09df27", SERVICE, ALICE)?;
    alice.close()
}

#[test]
fn disabled_muc_has_no_discovery_entry_and_no_route() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<iq type='get' to='localhost' id='host-items'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='host-items' from='localhost' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"))?;
    for target in [SERVICE, ROOM] {
        alice.send(&format!(
            "<iq type='get' to='{target}' id='unrouted'><query xmlns='{DISCO_INFO}'/></iq>"
        ))?;
        alice.expect_xml(&format!("<iq xmlns='jabber:client' type='error' to='alice@localhost/desk' id='unrouted' from='{target}'><query xmlns='{DISCO_INFO}'/><error type='cancel'><remote-server-not-found xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/><text xmlns='urn:ietf:params:xml:ns:xmpp-stanzas' xml:lang='en'>The server cannot deliver this request to a remote domain.</text></error></iq>"))?;
    }
    alice.close()
}

#[test]
fn room_and_occupant_requests_get_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for (kind, target, payload) in [
        ("get", ROOM, format!("<query xmlns='{DISCO_INFO}'/>")),
        ("get", ROOM, format!("<query xmlns='{DISCO_ITEMS}'/>")),
        ("get", ROOM, format!("<query xmlns='{MUC}#owner'/>")),
        (
            "set",
            ROOM,
            format!("<query xmlns='{MUC}#owner'><x xmlns='jabber:x:data' type='submit'/></query>"),
        ),
        (
            "get",
            "room@conference.localhost/thirdwitch",
            format!("<query xmlns='{DISCO_INFO}'/>"),
        ),
        (
            "get",
            "conference.localhost/thirdwitch",
            format!("<query xmlns='{DISCO_INFO}'/>"),
        ),
    ] {
        alice.send(&format!(
            "<iq type='{kind}' to='{target}' id='absent'>{payload}</iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("absent", target, ALICE),
            ("item-not-found", "cancel"),
        )?;
    }
    alice.close()
}

#[test]
fn other_service_requests_get_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for (kind, payload) in [
        ("get", "<ping xmlns='urn:xmpp:ping'/>".to_owned()),
        ("get", "<query xmlns='jabber:iq:version'/>".to_owned()),
        ("set", format!("<query xmlns='{DISCO_INFO}'/>")),
        ("set", format!("<query xmlns='{DISCO_ITEMS}'/>")),
    ] {
        alice.send(&format!(
            "<iq type='{kind}' to='{SERVICE}' id='unsupported'>{payload}</iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("unsupported", SERVICE, ALICE),
            ("service-unavailable", "cancel"),
        )?;
    }
    alice.close()
}

#[test]
fn groupchat_to_an_absent_room_gets_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='hysktf'><body>Harpier cries: 'tis time, 'tis time.</body></message>"
    ))?;
    expect_error(
        &alice.receive()?,
        CLIENT,
        "message",
        ("hysktf", ROOM, ALICE),
        ("item-not-found", "cancel"),
    )?;
    alice.close()
}

#[test]
fn presence_and_non_requests_to_the_service_are_ignored() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    alice.send(&format!(
        "<presence to='{SERVICE}' id='service-available'/>"
    ))?;
    alice.send(&format!(
        "<presence type='unavailable' to='{SERVICE}' id='service-unavailable'/>"
    ))?;
    alice.send(&format!(
        "<presence type='unavailable' to='{ROOM}/thirdwitch' id='absent-leave'/>"
    ))?;
    alice.send(&format!(
        "<iq type='result' to='{ROOM}' id='stray-result'/>"
    ))?;
    alice.send(&format!("<iq type='error' to='{SERVICE}' id='stray-error'><error type='cancel'><item-not-found xmlns='{STANZAS}'/></error></iq>"))?;
    alice.send(&format!("<message type='error' to='{ROOM}' id='stray-message'><error type='cancel'><item-not-found xmlns='{STANZAS}'/></error></message>"))?;
    service_info(&mut alice, "after-ignored", SERVICE, ALICE)?;
    alice.close()
}

#[test]
fn component_senders_get_service_unavailable_and_their_presence_is_ignored() -> TestResult {
    let mut suite = C2sSuite::with_components(&format!(
        "{COMPONENT}\n[hosts.localhost]\nextensions=['disco', 'ping', 'muc']"
    ))?;
    let mut component =
        ComponentClient::authenticated(&suite, "muc.localhost", "component-test-secret-0001")?;
    let sender = "hag66@muc.localhost/pda";
    component.send(&format!(
        "<presence from='{sender}' to='{ROOM}/thirdwitch' id='join'><x xmlns='{MUC}'/></presence>"
    ))?;
    component.send(&format!(
        "<presence type='unavailable' from='{sender}' to='{ROOM}/thirdwitch' id='leave'/>"
    ))?;
    component.send(&format!(
        "<iq type='get' from='{sender}' to='{ROOM}' id='room-info'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    expect_error(
        &component.receive()?,
        COMPONENT_NAMESPACE,
        "iq",
        ("room-info", ROOM, sender),
        ("service-unavailable", "cancel"),
    )?;
    component.send(&format!(
        "<message type='groupchat' from='{sender}' to='{ROOM}' id='room-message'><body>Harpier cries: 'tis time, 'tis time.</body></message>"
    ))?;
    expect_error(
        &component.receive()?,
        COMPONENT_NAMESPACE,
        "message",
        ("room-message", ROOM, sender),
        ("service-unavailable", "cancel"),
    )?;
    ping(&mut component, "after-component")?;
    assert!(through_ping(&mut component, "after-component")?.is_empty());
    component.close()?;
    suite.stop()
}

#[test]
fn invalid_muc_options_prevent_startup() -> TestResult {
    for options in [
        "rooms=1",
        "max_rooms=0",
        "max_occupants_per_room=0",
        "max_rooms=-1",
        "domain='Conference.localhost'",
        "domain='conference..localhost'",
        "domain='localhost'",
    ] {
        let error = startup_error(C2sSuite::with_hosts(&format!(
            "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\n{options}"
        )))?;
        assert_invalid_muc_options(&error, &["localhost"]);
    }
    Ok(())
}

#[test]
fn conference_domain_collisions_prevent_startup() -> TestResult {
    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\ndomain='other.localhost'\n[hosts.'other.localhost']\nextensions=['disco']\n{OTHER_HOST}"
    )))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == "other.localhost"),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.localhost.muc]\ndomain='echo.other.localhost'\n[hosts.'other.localhost']\nextensions=['test-service']\n{OTHER_HOST}"
    )))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == "echo.other.localhost"),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_components_and_setup(
        "[components.domains.'conference.localhost']\nsecret_file='component-secret'",
        "[hosts.localhost]\nextensions=['muc']",
        write_secret,
    ))?;
    assert!(
        matches!(error, RunError::ServiceDomain { ref domain } if domain == SERVICE),
        "{error:?}"
    );

    let error = startup_error(C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['muc']\n[hosts.'other.localhost']\nextensions=['muc']\n[hosts.'other.localhost'.muc]\ndomain='conference.localhost'\n{OTHER_HOST}"
    )))?;
    assert_invalid_muc_options(&error, &["localhost", "other.localhost"]);

    let error = startup_error(C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['muc']\n[s2s.routes]\n'conference.localhost'=['127.0.0.1:5269']",
    ))?;
    assert!(
        matches!(error, RunError::ServiceRoute { ref domain } if domain == SERVICE),
        "{error:?}"
    );
    Ok(())
}

#[test]
fn service_discovery_with_a_node_gets_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    for namespace in [DISCO_INFO, DISCO_ITEMS] {
        alice.send(&format!(
            "<iq type='get' to='{SERVICE}' id='node'><query xmlns='{namespace}' node='x'/></iq>"
        ))?;
        expect_error(
            &alice.receive()?,
            CLIENT,
            "iq",
            ("node", SERVICE, ALICE),
            ("item-not-found", "cancel"),
        )?;
    }
    alice.close()
}

#[test]
fn creator_receives_owner_presence_with_201() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;

    alice.send(&format!(
        "<presence to='{FIRSTWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' from='{FIRSTWITCH}' to='{ALICE}'><x xmlns='{MUC_USER}'><item affiliation='owner' role='moderator' jid='{ALICE}'/><status code='110'/><status code='201'/></x></presence>"))?;
    alice.expect_xml(&format!(
        "<message xmlns='jabber:client' type='groupchat' from='{ROOM}' to='{ALICE}'><subject/></message>"
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn second_user_cannot_enter_a_locked_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            THIRDWITCH,
            BOB,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;

    unlock(&mut alice, ALICE)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn owner_submission_unlocks_and_others_are_forbidden() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    alice.send(&format!(
        "<iq type='set' to='{ROOM}' id='create1'><query xmlns='{MUC_OWNER}'><x xmlns='jabber:x:data' type='submit'/></query></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='create1' from='{ROOM}' to='{ALICE}'/>"
    ))?;

    for (kind, id, payload) in [
        ("get", "configures", format!("<query xmlns='{MUC_OWNER}'/>")),
        ("set", "create2", INSTANT.to_owned()),
    ] {
        bob.send(&format!(
            "<iq type='{kind}' to='{ROOM}' id='{id}'>{payload}</iq>"
        ))?;
        expect_refusal(
            &mut bob,
            &format!(
                "<iq xmlns='jabber:client' type='error' id='{id}' from='{ROOM}' to='{BOB}'>{}</iq>",
                stanza_error("auth", "forbidden")
            ),
        )?;
    }

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn form_type_only_submission_creates_an_instant_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    alice.send(&format!(
        "<iq type='set' to='{ROOM}' id='create1'><query xmlns='{MUC_OWNER}'><x xmlns='jabber:x:data' type='submit'><field var='FORM_TYPE' type='hidden'><value>http://jabber.org/protocol/muc#roomconfig</value></field></x></query></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='create1' from='{ROOM}' to='{ALICE}'/>"
    ))?;

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn cancelled_creation_destroys_the_locked_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    join(&mut phone, SECONDWITCH)?;
    phone.expect_xml(&presence(
        FIRSTWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    phone.expect_xml(&presence(
        SECONDWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, ALICE_PHONE))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[],
    ))?;

    alice.send(&format!(
        "<iq type='set' to='{ROOM}' id='create2'><query xmlns='{MUC_OWNER}'><x xmlns='jabber:x:data' type='cancel'/></query></iq>"
    ))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{FIRSTWITCH}' to='{ALICE}'><x xmlns='{MUC_USER}'><item affiliation='none' role='none' jid='{ALICE}'/><destroy/><status code='110'/></x></presence>"))?;
    alice.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='create2' from='{ROOM}' to='{ALICE}'/>"
    ))?;
    phone.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{SECONDWITCH}' to='{ALICE_PHONE}'><x xmlns='{MUC_USER}'><item affiliation='none' role='none' jid='{ALICE_PHONE}'/><destroy/><status code='110'/></x></presence>"))?;

    create(&mut bob, BOB, THIRDWITCH)?;
    refused_join(&mut phone, "n13mt3l", SECONDWITCH)?;
    expect_refusal(
        &mut phone,
        &presence_refusal(
            "n13mt3l",
            SECONDWITCH,
            ALICE_PHONE,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;
    phone.close()?;
    alice.close()
}

#[test]
fn owner_leaving_before_unlock_destroys_the_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    alice.send(&format!("<presence type='unavailable' to='{FIRSTWITCH}'/>"))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{FIRSTWITCH}' to='{ALICE}'><x xmlns='{MUC_USER}'><item affiliation='none' role='none' jid='{ALICE}'/><destroy/><status code='110'/></x></presence>"))?;

    create(&mut bob, BOB, THIRDWITCH)?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn two_clients_join_and_see_each_other() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&format!("<presence xmlns='jabber:client' from='{FIRSTWITCH}' to='{BOB}'><x xmlns='{MUC_USER}'><item affiliation='owner' role='moderator'/></x></presence>"))?;
    bob.expect_xml(&format!("<presence xmlns='jabber:client' from='{THIRDWITCH}' to='{BOB}'><x xmlns='{MUC_USER}'><item affiliation='none' role='participant'/><status code='110'/></x></presence>"))?;
    bob.expect_xml(&format!(
        "<message xmlns='jabber:client' type='groupchat' from='{ROOM}' to='{BOB}'><subject/></message>"
    ))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' from='{THIRDWITCH}' to='{ALICE}'><x xmlns='{MUC_USER}'><item affiliation='none' role='participant' jid='{BOB}'/></x></presence>"))?;

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='hysf1v37'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "hysf1v37"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "hysf1v37"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn joiner_presence_is_retained_without_muc_payloads() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let forged = forged_delays(&["localhost", SERVICE]);
    let retained = format!(
        "<show>away</show><status>Thrice the brinded cat hath mew'd.</status><cauldron xmlns='urn:example:witchcraft' heat='high'><toe of='frog'/></cauldron>{FOREIGN_DELAY}"
    );

    bob.send(&format!(
        "<presence to='{THIRDWITCH}'>{forged}{retained}<x xmlns='{MUC}'/><x xmlns='{MUC_USER}'><item affiliation='owner' role='moderator' jid='mallory@localhost/forged'/><status code='201'/></x></presence>"
    ))?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    let bob_seen = |to: &str, jid, codes: &[u16]| {
        format!(
            "<presence xmlns='{CLIENT}' from='{THIRDWITCH}' to='{to}'>{retained}<x xmlns='{MUC_USER}'>{}{}</x></presence>",
            item("none", "participant", jid),
            statuses(codes)
        )
    };
    bob.expect_xml(&bob_seen(BOB, None, &[110]))?;
    bob.expect_xml(&subject(ROOM, BOB))?;
    alice.expect_xml(&bob_seen(ALICE, Some(BOB), &[]))?;

    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            bob_seen(CAROL, None, &[]),
        ],
    )?;
    let carol_joined = |to, jid| presence(SECONDWITCH, to, &item("none", "participant", jid), &[]);
    alice.expect_xml(&carol_joined(ALICE, Some(CAROL)))?;
    bob.expect_xml(&carol_joined(BOB, None))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice, &mut bob])?;
    carol.close()?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn rejoin_with_the_same_nickname_resends_the_room_state_to_the_joiner_only() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let owner_seen_by_bob = presence(FIRSTWITCH, BOB, &item("owner", "moderator", None), &[]);
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        std::slice::from_ref(&owner_seen_by_bob),
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    enter_as_participant(&mut bob, BOB, THIRDWITCH, &[owner_seen_by_bob])?;

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-resync'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-resync"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-resync"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn nickname_conflict_is_rejected() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    refused_join(&mut bob, "n13mt3l", FIRSTWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            FIRSTWITCH,
            BOB,
            &stanza_error("cancel", "conflict"),
        ),
    )?;

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn second_session_cannot_share_a_nickname() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut desk = alice(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    open(&mut desk, ALICE, FIRSTWITCH)?;

    refused_join(&mut phone, "n13mt3l", FIRSTWITCH)?;
    expect_refusal(
        &mut phone,
        &presence_refusal(
            "n13mt3l",
            FIRSTWITCH,
            ALICE_PHONE,
            &stanza_error("cancel", "conflict"),
        ),
    )?;

    depart(&mut desk, FIRSTWITCH, &mut [])?;
    phone.close()?;
    desk.close()
}

#[test]
fn groupchat_is_reflected_to_all_including_sender() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='hysf1v37'><body>{BODY}</body><active xmlns='http://jabber.org/protocol/chatstates'/></message>"
    ))?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&format!("<message xmlns='jabber:client' type='groupchat' id='hysf1v37' from='{THIRDWITCH}' to='{to}'><body>{BODY}</body><active xmlns='http://jabber.org/protocol/chatstates'/></message>"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn non_occupant_message_is_rejected() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='hysf1v37'><body>{BODY}</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='jabber:client' type='error' id='hysf1v37' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("modify", "not-acceptable")
        ),
    )?;

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-refusal'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-refusal"))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn groupchat_to_a_locked_room_gets_item_not_found() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;

    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='hysf1v37'><body>{BODY}</body></message>"
        ))?;
        expect_refusal(
            client,
            &format!(
                "<message xmlns='jabber:client' type='error' id='hysf1v37' from='{ROOM}' to='{to}'>{}</message>",
                stanza_error("cancel", "item-not-found")
            ),
        )?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn groupchat_to_an_occupant_is_a_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<message type='groupchat' to='{FIRSTWITCH}' id='bx71f29k'><body>I'll give thee a wind.</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='jabber:client' type='error' id='bx71f29k' from='{FIRSTWITCH}' to='{BOB}'>{}</message>",
            stanza_error("modify", "bad-request")
        ),
    )?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-private'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "after-private"))?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "after-private"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn other_message_types_get_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for (kind, to) in [
        (" type='chat'", ROOM),
        (" type='normal'", ROOM),
        ("", ROOM),
        (" type='headline'", ROOM),
        (" type='headline'", FIRSTWITCH),
    ] {
        alice.send(&format!(
            "<message{kind} to='{to}' id='hgn27af1'><body>I'll give thee a wind.</body></message>"
        ))?;
        expect_refusal(
            &mut alice,
            &format!(
                "<message xmlns='jabber:client' type='error' id='hgn27af1' from='{to}' to='{ALICE}'>{}</message>",
                stanza_error("cancel", "service-unavailable")
            ),
        )?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn participants_never_see_real_jids() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    join(&mut carol, SECONDWITCH)?;
    let mut occupants = [carol.receive()?, carol.receive()?];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    occupants[1].assert_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    bob.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110],
    ))?;
    carol.expect_xml(&unavailable(
        THIRDWITCH,
        CAROL,
        &item("none", "none", None),
        &[],
    ))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    carol.close()?;
    alice.close()
}

#[test]
fn leave_notifies_self_and_others() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<presence type='unavailable' to='{THIRDWITCH}'><status>Exit, pursued by a bear.</status></presence>"
    ))?;
    bob.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{THIRDWITCH}' to='{BOB}'><status>Exit, pursued by a bear.</status><x xmlns='{MUC_USER}'><item affiliation='none' role='none'/><status code='110'/></x></presence>"))?;
    alice.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{THIRDWITCH}' to='{ALICE}'><status>Exit, pursued by a bear.</status><x xmlns='{MUC_USER}'><item affiliation='none' role='none' jid='{BOB}'/></x></presence>"))?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-leave'><body>{BODY}</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='jabber:client' type='error' id='after-leave' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("modify", "not-acceptable")
        ),
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='still-open'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "still-open"))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn disconnect_notifies_remaining_occupants() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send("</stream:stream>")?;
    bob.drain()?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn presence_without_muc_element_from_a_stranger_is_answered_as_not_joined() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for occupant in [THIRDWITCH, "heath@conference.localhost/thirdwitch"] {
        bob.send(&format!("<presence to='{occupant}'/>"))?;
        let mut kick = bob.receive()?;
        for x in kick
            .children
            .iter_mut()
            .filter(|child| child.namespace == MUC_USER)
        {
            for item in x.children.iter_mut().filter(|child| child.name == "item") {
                item.children.retain(|child| child.name != "reason");
            }
        }
        kick.assert_xml(&unavailable(
            occupant,
            BOB,
            &item("none", "none", None),
            &[110, 307, 333],
        ))?;
    }

    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn join_without_a_nickname_is_jid_malformed() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;

    refused_join(&mut alice, "273hs51g", ROOM)?;
    expect_refusal(
        &mut alice,
        &presence_refusal(
            "273hs51g",
            ROOM,
            ALICE,
            &stanza_error("modify", "jid-malformed"),
        ),
    )?;

    create(&mut alice, ALICE, FIRSTWITCH)?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn invisible_nickname_is_jid_malformed() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let blank = format!("{ROOM}/ ");

    refused_join(&mut alice, "blank", &blank)?;
    expect_refusal(
        &mut alice,
        &presence_refusal(
            "blank",
            &blank,
            ALICE,
            &stanza_error("modify", "jid-malformed"),
        ),
    )?;

    create(&mut alice, ALICE, FIRSTWITCH)?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn oversized_join_presence_is_not_acceptable() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let status = "a".repeat(4_096);

    alice.send(&format!(
        "<presence to='{FIRSTWITCH}' id='oversized'><status>{status}</status><x xmlns='{MUC}'/></presence>"
    ))?;
    expect_refusal(
        &mut alice,
        &presence_refusal(
            "oversized",
            FIRSTWITCH,
            ALICE,
            &stanza_error("modify", "not-acceptable"),
        ),
    )?;

    create(&mut alice, ALICE, FIRSTWITCH)?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn room_limit_refuses_creation_with_resource_constraint() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_rooms=1",
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    let heath = "heath@conference.localhost/thirdwitch";

    refused_join(&mut bob, "n13mt3l", heath)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            heath,
            BOB,
            &stanza_error("wait", "resource-constraint"),
        ),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn creator_quota_refuses_a_creators_extra_room() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_rooms=32",
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let cauldron = "cauldron@conference.localhost/firstwitch";
    let heath = "heath@conference.localhost/firstwitch";
    create(&mut alice, ALICE, cauldron)?;
    create(&mut alice, ALICE, heath)?;

    refused_join(&mut alice, "n13mt3l", FIRSTWITCH)?;
    expect_refusal(
        &mut alice,
        &presence_refusal(
            "n13mt3l",
            FIRSTWITCH,
            ALICE,
            &stanza_error("wait", "resource-constraint"),
        ),
    )?;
    create(&mut bob, BOB, THIRDWITCH)?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    depart(&mut alice, cauldron, &mut [])?;
    depart(&mut alice, heath, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn full_room_refuses_participants_but_admits_owner_sessions() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_occupants_per_room=1",
    )?;
    let mut desk = alice(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut desk, ALICE, FIRSTWITCH)?;

    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    bob.expect_xml(&presence_refusal(
        "n13mt3l",
        THIRDWITCH,
        BOB,
        &described_error(
            "wait",
            "service-unavailable",
            "The room is full. Try again later.",
        ),
    ))?;

    join(&mut phone, SECONDWITCH)?;
    phone.expect_xml(&presence(
        FIRSTWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    phone.expect_xml(&presence(
        SECONDWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, ALICE_PHONE))?;
    desk.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[],
    ))?;

    depart(&mut phone, SECONDWITCH, &mut [&mut desk])?;
    depart(&mut desk, FIRSTWITCH, &mut [])?;
    bob.close()?;
    phone.close()?;
    desk.close()
}

#[test]
fn occupant_discovery_from_a_non_occupant_is_a_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for namespace in [DISCO_INFO, DISCO_ITEMS] {
        bob.send(&format!(
            "<iq type='get' to='{FIRSTWITCH}' id='occupant-disco'><query xmlns='{namespace}'/></iq>"
        ))?;
        expect_refusal(
            &mut bob,
            &format!(
                "<iq xmlns='jabber:client' type='error' id='occupant-disco' from='{FIRSTWITCH}' to='{BOB}'>{}</iq>",
                stanza_error("modify", "bad-request")
            ),
        )?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn iq_to_an_occupant_from_a_non_occupant_is_a_bad_request() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    for to in [THIRDWITCH, "room@conference.localhost/ghost"] {
        for payload in [
            "<query xmlns='jabber:iq:version'/>",
            "<ping xmlns='urn:xmpp:ping'/>",
        ] {
            carol.send(&format!(
                "<iq type='get' to='{to}' id='probe'>{payload}</iq>"
            ))?;
            expect_refusal(
                &mut carol,
                &format!(
                    "<iq xmlns='jabber:client' type='error' id='probe' from='{to}' to='{CAROL}'>{}</iq>",
                    stanza_error("modify", "bad-request")
                ),
            )?;
        }
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn other_room_requests_get_service_unavailable() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;

    for (kind, payload) in [
        ("get", "<query xmlns='jabber:iq:version'/>".to_owned()),
        ("get", "<ping xmlns='urn:xmpp:ping'/>".to_owned()),
        ("set", format!("<query xmlns='{DISCO_INFO}'/>")),
    ] {
        alice.send(&format!(
            "<iq type='{kind}' to='{ROOM}' id='unsupported'>{payload}</iq>"
        ))?;
        expect_refusal(
            &mut alice,
            &format!(
                "<iq xmlns='jabber:client' type='error' id='unsupported' from='{ROOM}' to='{ALICE}'>{}</iq>",
                stanza_error("cancel", "service-unavailable")
            ),
        )?;
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

fn block(client: &mut Client, real: &str, command: &str, jid: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' id='change'><{command} xmlns='{BLOCKING}'><item jid='{jid}'/></{command}></iq>"
    ))?;
    client.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='change' to='{real}'/>"
    ))
}

#[test]
fn simultaneous_creators_get_one_201() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;

    refused_join(&mut alice, "n13mt3l", FIRSTWITCH)?;
    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    let replies = [alice.receive()?, bob.receive()?];

    let identities = [(ALICE, FIRSTWITCH), (BOB, THIRDWITCH)];
    let mut creators = Vec::new();
    for (index, reply) in replies.into_iter().enumerate() {
        let (real, occupant) = identities[index];
        if reply.attribute("type") == Some("error") {
            assert_refusal(
                reply,
                &presence_refusal(
                    "n13mt3l",
                    occupant,
                    real,
                    &stanza_error("cancel", "item-not-found"),
                ),
            )?;
        } else {
            reply.assert_xml(&presence(
                occupant,
                real,
                &item("owner", "moderator", Some(real)),
                &[110, 201],
            ))?;
            creators.push(index);
        }
    }
    assert_eq!(
        creators.len(),
        1,
        "exactly one creator must receive status 201"
    );

    let (mut owner, mut guest) = if creators[0] == 0 {
        (alice, bob)
    } else {
        (bob, alice)
    };
    let (owner_real, owner_nick) = identities[creators[0]];
    let (guest_real, guest_nick) = identities[1 - creators[0]];
    owner.expect_xml(&subject(ROOM, owner_real))?;
    unlock(&mut owner, owner_real)?;
    enter_as_participant(
        &mut guest,
        guest_real,
        guest_nick,
        &[presence(
            owner_nick,
            guest_real,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    owner.expect_xml(&presence(
        guest_nick,
        owner_real,
        &item("none", "participant", Some(guest_real)),
        &[],
    ))?;

    depart(&mut guest, guest_nick, &mut [&mut owner])?;
    depart(&mut owner, owner_nick, &mut [])?;
    guest.close()?;
    owner.close()
}

#[test]
fn creator_departure_before_unlock_destroys_the_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut desk = alice(&suite)?;
    let mut phone = suite.connect("alice", PASSWORD, "phone")?;
    let mut bob = user(&suite, "bob", "phone")?;
    create(&mut desk, ALICE, FIRSTWITCH)?;
    join(&mut phone, SECONDWITCH)?;
    phone.expect_xml(&presence(
        FIRSTWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE)),
        &[],
    ))?;
    phone.expect_xml(&presence(
        SECONDWITCH,
        ALICE_PHONE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[110],
    ))?;
    phone.expect_xml(&subject(ROOM, ALICE_PHONE))?;
    desk.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("owner", "moderator", Some(ALICE_PHONE)),
        &[],
    ))?;

    desk.send(&format!("<presence type='unavailable' to='{FIRSTWITCH}'/>"))?;
    desk.expect_xml(&unavailable(
        FIRSTWITCH,
        ALICE,
        &item("owner", "none", Some(ALICE)),
        &[110],
    ))?;
    phone.expect_xml(&unavailable(
        FIRSTWITCH,
        ALICE_PHONE,
        &item("owner", "none", Some(ALICE)),
        &[],
    ))?;
    refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "n13mt3l",
            THIRDWITCH,
            BOB,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;

    phone.send(&format!(
        "<presence type='unavailable' to='{SECONDWITCH}'/>"
    ))?;
    phone.expect_xml(&format!("<presence xmlns='jabber:client' type='unavailable' from='{SECONDWITCH}' to='{ALICE_PHONE}'><x xmlns='{MUC_USER}'><item affiliation='none' role='none' jid='{ALICE_PHONE}'/><destroy/><status code='110'/></x></presence>"))?;

    create(&mut bob, BOB, THIRDWITCH)?;
    refused_join(&mut desk, "n13mt3l", FIRSTWITCH)?;
    expect_refusal(
        &mut desk,
        &presence_refusal(
            "n13mt3l",
            FIRSTWITCH,
            ALICE,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;
    phone.close()?;
    desk.close()
}

#[test]
fn rejoin_after_cleanup_creates_a_new_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;

    create(&mut bob, BOB, THIRDWITCH)?;
    refused_join(&mut alice, "n13mt3l", FIRSTWITCH)?;
    expect_refusal(
        &mut alice,
        &presence_refusal(
            "n13mt3l",
            FIRSTWITCH,
            ALICE,
            &stanza_error("cancel", "item-not-found"),
        ),
    )?;
    unlock(&mut bob, BOB)?;
    enter_as_participant(
        &mut alice,
        ALICE,
        FIRSTWITCH,
        &[presence(
            THIRDWITCH,
            ALICE,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    ))?;

    depart(&mut alice, FIRSTWITCH, &mut [&mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    alice.close()?;
    bob.close()
}

#[test]
fn disconnect_without_leave_removes_the_occupant() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.reset()?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    let mut bob = suite.connect("bob", PASSWORD, "phone")?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn replaced_session_does_not_remove_the_new_visit() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut old = user(&suite, "alice", "desk")?;
    open(&mut bob, BOB, THIRDWITCH)?;
    enter_as_participant(
        &mut old,
        ALICE,
        FIRSTWITCH,
        &[presence(
            THIRDWITCH,
            ALICE,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    ))?;

    old.close()?;
    // A bind made before the old session ends can be granted another resource.
    suite.wait_for_closed("stream_end", 1)?;
    let mut new = suite.connect("alice", PASSWORD, "desk")?;
    join(&mut new, FIRSTWITCH)?;
    bob.expect_xml(&unavailable(
        FIRSTWITCH,
        BOB,
        &item("none", "none", Some(ALICE)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        FIRSTWITCH,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    ))?;
    new.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    new.expect_xml(&presence(
        FIRSTWITCH,
        ALICE,
        &item("none", "participant", None),
        &[110],
    ))?;
    new.expect_xml(&subject(ROOM, ALICE))?;

    new.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-replacement'><body>{BODY}</body></message>"
    ))?;
    new.expect_xml(&groupchat(FIRSTWITCH, ALICE, "after-replacement"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "after-replacement"))?;

    depart(&mut new, FIRSTWITCH, &mut [&mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [])?;
    new.close()?;
    bob.close()
}

#[test]
fn occupant_who_blocks_the_room_is_removed() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'blocking', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    block(&mut bob, BOB, "block", ROOM)?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    block(&mut bob, BOB, "unblock", ROOM)?;
    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='after-block'><body>{BODY}</body></message>"
    ))?;
    expect_refusal(
        &mut bob,
        &format!(
            "<message xmlns='jabber:client' type='error' id='after-block' from='{ROOM}' to='{BOB}'>{}</message>",
            stanza_error("modify", "not-acceptable")
        ),
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    block(&mut alice, ALICE, "block", SERVICE)?;
    // The block withdraws the occupant on the session's own schedule and the blocked occupant
    // receives nothing, so the removal is only visible once the room can be created again.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        refused_join(&mut bob, "n13mt3l", THIRDWITCH)?;
        let reply = bob.receive()?;
        if reply.attribute("type") != Some("error") {
            reply.assert_xml(&presence(
                THIRDWITCH,
                BOB,
                &item("owner", "moderator", Some(BOB)),
                &[110, 201],
            ))?;
            break;
        }
        assert_refusal(
            reply,
            &presence_refusal(
                "n13mt3l",
                THIRDWITCH,
                BOB,
                &stanza_error("cancel", "item-not-found"),
            ),
        )?;
        assert!(
            Instant::now() < deadline,
            "the blocked sole occupant was never removed"
        );
    }
    bob.expect_xml(&subject(ROOM, BOB))?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_who_blocks_another_occupant_stays_joined() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'blocking', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    join(&mut carol, SECONDWITCH)?;
    let mut occupants = [carol.receive()?, carol.receive()?];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&presence(
        FIRSTWITCH,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    occupants[1].assert_xml(&presence(
        THIRDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        SECONDWITCH,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(ROOM, CAROL))?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    block(&mut bob, BOB, "block", SECONDWITCH)?;
    carol.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='from-blocked'><body>{BODY}</body></message>"
    ))?;
    carol.expect_xml(&groupchat(SECONDWITCH, CAROL, "from-blocked"))?;
    alice.expect_xml(&groupchat(SECONDWITCH, ALICE, "from-blocked"))?;
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='from-owner'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "from-owner"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "from-owner"))?;
    carol.expect_xml(&groupchat(FIRSTWITCH, CAROL, "from-owner"))?;

    bob.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='from-blocker'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&groupchat(THIRDWITCH, BOB, "from-blocker"))?;
    alice.expect_xml(&groupchat(THIRDWITCH, ALICE, "from-blocker"))?;
    carol.expect_xml(&groupchat(THIRDWITCH, CAROL, "from-blocker"))?;

    bob.send(&format!("<presence type='unavailable' to='{THIRDWITCH}'/>"))?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&unavailable(
        THIRDWITCH,
        CAROL,
        &item("none", "none", None),
        &[],
    ))?;

    depart(&mut carol, SECONDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    carol.close()?;
    alice.close()
}

#[test]
fn large_room_join_delivers_every_occupant() -> TestResult {
    const EXISTING: usize = 72;
    let suite = C2sSuite::with_extensions_limits_and_setup(
        "'disco', 'muc'",
        "connection_attempts_per_ip = { per_second = 1000, burst = 1000 }",
        |_| Ok(()),
    )?;
    let real = |index: usize| format!("occupant{index}@localhost/desk");
    let nick = |index: usize| format!("room@conference.localhost/nick{index}");
    let mut occupants = Vec::with_capacity(EXISTING);
    for index in 0..EXISTING {
        occupants.push(user(&suite, &format!("occupant{index}"), "desk")?);
    }
    let mut late = user(&suite, "late", "desk")?;
    let late_real = "late@localhost/desk";
    let late_nick = "room@conference.localhost/latecomer";

    open(&mut occupants[0], &real(0), &nick(0))?;
    for (index, client) in occupants.iter_mut().enumerate().skip(1) {
        join(client, &nick(index))?;
        for _ in 0..index {
            client.receive()?;
        }
        client.expect_xml(&presence(
            &nick(index),
            &real(index),
            &item("none", "participant", None),
            &[110],
        ))?;
        client.expect_xml(&subject(ROOM, &real(index)))?;
    }

    join(&mut late, late_nick)?;
    let mut expected = (0..EXISTING)
        .map(|index| {
            let role = if index == 0 {
                item("owner", "moderator", None)
            } else {
                item("none", "participant", None)
            };
            (nick(index), presence(&nick(index), late_real, &role, &[]))
        })
        .collect::<Vec<_>>();
    expected.sort();
    let mut delivered = (0..EXISTING)
        .map(|_| late.receive())
        .collect::<TestResult<Vec<_>>>()?;
    delivered.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    for (stanza, (_, expected)) in delivered.iter().zip(&expected) {
        stanza.assert_xml(expected)?;
    }
    late.expect_xml(&presence(
        late_nick,
        late_real,
        &item("none", "participant", None),
        &[110],
    ))?;
    late.expect_xml(&subject(ROOM, late_real))?;

    for (index, client) in occupants.iter_mut().enumerate() {
        let sees_jids = index == 0;
        for later in index + 1..EXISTING {
            let jid = sees_jids.then(|| real(later));
            client.expect_xml(&presence(
                &nick(later),
                &real(index),
                &item("none", "participant", jid.as_deref()),
                &[],
            ))?;
        }
        let jid = sees_jids.then_some(late_real);
        client.expect_xml(&presence(
            late_nick,
            &real(index),
            &item("none", "participant", jid),
            &[],
        ))?;
    }
    Ok(())
}

#[test]
fn oversized_groupchat_is_refused_with_policy_violation() -> TestResult {
    let suite = C2sSuite::with_hosts(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.localhost.muc]\nmax_message_bytes=1024",
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    let oversized = "x".repeat(2000);
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='big'><body>{oversized}</body></message>"
    ))?;
    expect_refusal(
        &mut alice,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='big' from='{ROOM}' to='{ALICE}'>{}</message>",
            stanza_error("modify", "policy-violation")
        ),
    )?;

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='small'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "small"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "small"))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn a_flooded_slow_occupant_keeps_its_place() -> TestResult {
    const BUSY: &str = "lonewolf_router_service_stanzas_total{outcome=\"busy\"}";
    const CHECK_EVERY: usize = 16;
    const LIMIT: usize = 16_384;
    const DAVE: &str = "dave@localhost/laptop";
    const FOURTHWITCH: &str = "room@conference.localhost/fourthwitch";
    let suite = C2sSuite::with_extensions_limits_and_setup(
        "'disco', 'muc'",
        "incoming_stanzas_per_connection = { per_second = 1_000_000, burst = 1_000_000 }\nincoming_xml_per_connection = { bytes_per_second = 1_073_741_824, burst_bytes = 1_073_741_824 }",
        |_| Ok(()),
    )?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "laptop")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let owner = presence(FIRSTWITCH, BOB, &item("owner", "moderator", None), &[]);
    enter_as_participant(&mut bob, BOB, THIRDWITCH, &[owner])?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    enter_as_participant(
        &mut carol,
        CAROL,
        SECONDWITCH,
        &[
            presence(FIRSTWITCH, CAROL, &item("owner", "moderator", None), &[]),
            presence(THIRDWITCH, CAROL, &item("none", "participant", None), &[]),
        ],
    )?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    let padding = "x".repeat(4096);
    let reflected = |index: usize, to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='flood{index}' from='{FIRSTWITCH}' to='{to}'><body>{padding}</body></message>"
        )
    };
    let mut sent = 0;
    while sent < LIMIT && (sent % CHECK_EVERY != 0 || suite.metric_value(BUSY)? == 0) {
        alice.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='flood{sent}'><body>{padding}</body></message>"
        ))?;
        alice.expect_xml(&reflected(sent, ALICE))?;
        bob.expect_xml(&reflected(sent, BOB))?;
        sent += 1;
    }
    assert!(
        suite.metric_value(BUSY)? > 0,
        "{sent} messages never filled the slow occupant's queue"
    );

    dave.send(&format!(
        "<presence to='{FOURTHWITCH}'><x xmlns='{MUC}'><history maxchars='0'/></x></presence>"
    ))?;
    let mut present = (0..3)
        .map(|_| dave.receive())
        .collect::<TestResult<Vec<_>>>()?;
    present.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    for (stanza, (from, role)) in present.iter().zip([
        (FIRSTWITCH, item("owner", "moderator", None)),
        (SECONDWITCH, item("none", "participant", None)),
        (THIRDWITCH, item("none", "participant", None)),
    ]) {
        stanza.assert_xml(&presence(from, DAVE, &role, &[]))?;
    }
    dave.expect_xml(&presence(
        FOURTHWITCH,
        DAVE,
        &item("none", "participant", None),
        &[110],
    ))?;
    dave.expect_xml(&subject(ROOM, DAVE))?;
    alice.expect_xml(&presence(
        FOURTHWITCH,
        ALICE,
        &item("none", "participant", Some(DAVE)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        FOURTHWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    let joined = presence(FOURTHWITCH, CAROL, &item("none", "participant", None), &[]);
    let mut next = 0;
    let mut kept = 0;
    let mut read = |carol: &mut Client| -> TestResult<String> {
        let stanza = carol.receive()?;
        if stanza.name == "presence" {
            stanza.assert_xml(&joined)?;
            return Ok(String::new());
        }
        let id = stanza.attribute("id").unwrap_or_default().to_owned();
        if id.starts_with("marker") {
            stanza.assert_xml(&groupchat(FIRSTWITCH, CAROL, &id))?;
            return Ok(id);
        }
        let index: usize = id
            .strip_prefix("flood")
            .ok_or_else(|| format!("carol received an unexpected message {id:?}"))?
            .parse()?;
        assert!(index >= next, "flood{index} arrived out of order");
        stanza.assert_xml(&reflected(index, CAROL))?;
        next = index + 1;
        kept += 1;
        Ok(id)
    };
    for round in 0.. {
        let busy = suite.metric_value(BUSY)?;
        let marker = format!("marker{round}");
        alice.send(&format!(
            "<message type='groupchat' to='{ROOM}' id='{marker}'><body>{BODY}</body></message>"
        ))?;
        for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB), (&mut dave, DAVE)] {
            client.expect_xml(&groupchat(FIRSTWITCH, to, &marker))?;
        }
        // Dave joined last, so the room sent to Carol before Dave received the marker and her outcome is counted.
        if suite.metric_value(BUSY)? > busy {
            for _ in 0..64 {
                read(&mut carol)?;
            }
            continue;
        }
        while read(&mut carol)? != marker {}
        break;
    }
    assert!(kept > 0, "the slow occupant received no message at all");
    assert!(
        kept < sent,
        "the slow occupant received all {sent} messages"
    );

    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='later'><body>{BODY}</body></message>"
    ))?;
    for (client, to) in [
        (&mut alice, ALICE),
        (&mut bob, BOB),
        (&mut carol, CAROL),
        (&mut dave, DAVE),
    ] {
        client.expect_xml(&groupchat(FIRSTWITCH, to, "later"))?;
    }

    depart(
        &mut carol,
        SECONDWITCH,
        &mut [&mut alice, &mut bob, &mut dave],
    )?;
    depart(&mut dave, FOURTHWITCH, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn join_to_the_service_address_with_a_nickname_creates_no_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;

    alice.send(&format!(
        "<presence to='{SERVICE}/thirdwitch'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.send(&format!(
        "<iq type='get' to='{SERVICE}' id='rooms'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='rooms' from='{SERVICE}' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    suite.wait_for_metric("lonewolf_muc_rooms 0")?;
    alice.close()
}

#[test]
fn room_id_in_another_case_reaches_the_same_room() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let coven = "coven@conference.localhost";
    let [firstwitch, secondwitch] =
        ["firstwitch", "secondwitch"].map(|nick| format!("{coven}/{nick}"));
    create(&mut alice, ALICE, &firstwitch)?;
    let public = config::field(config::PUBLICROOM, &["1"]);
    config::submit_to(&mut alice, coven, "create2", &[public])?;
    alice.expect_xml(&config::result_from(coven, ALICE, "create2"))?;
    alice.expect_xml(&config::notice_from(coven, ALICE))?;

    join(&mut bob, "COVEN@conference.localhost/secondwitch")?;
    let participant = |jid| item("none", "participant", jid);
    bob.expect_xml(&presence(
        &firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    ))?;
    bob.expect_xml(&presence(&secondwitch, BOB, &participant(None), &[110]))?;
    bob.expect_xml(&subject(coven, BOB))?;
    alice.expect_xml(&presence(&secondwitch, ALICE, &participant(Some(BOB)), &[]))?;

    bob.send(&format!(
        "<iq type='get' to='{SERVICE}' id='rooms'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='rooms' from='{SERVICE}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'><item jid='{coven}'/></query></iq>"
    ))?;

    depart(&mut bob, &secondwitch, &mut [&mut alice])?;
    depart(&mut alice, &firstwitch, &mut [])?;
    bob.close()?;
    alice.close()
}
