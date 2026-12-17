// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use parking_lot::Mutex as PlMutex;

use crate::support::federation::peer::{self, RawS2sListener, RawS2sPeer};
use crate::support::federation::single::{self, SingleServer};
use crate::support::federation::workflow::{
    ACCOUNTS, available, iq_reply, stanza_error, workflow_options,
};
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::xml::Element;
use crate::support::{Client, PASSWORD, TestResult, declarations};

use super::config::{
    DEFAULTS, MEMBERSONLY, MODERATEDROOM, PERSISTENTROOM, PROTECTED, PUBLICROOM, ROOMNAME, SECRET,
    Settings, WHOIS, field, form, join_with_password, notice_from, request_form_of, result_from,
    status_notice_from, submit_to,
};
use super::invitations::{budget_refusal, decline_in, direct_invitation, from_room, invite_in};
use super::moderation::{
    ADMIN, REASON, approval_form, ask_for_voice, changed, decide_voice, listed,
};
use super::nicknames::{
    approved_invitation, ask_registration, ask_reserved, decide_registration, named, register,
    registration, registration_approval_form, reserved, taken, unregister,
};
use super::occupants::{forwarded, with_show};
use super::paging::{count_only, items, list, occupant, open_public, page, page_set};
use super::{
    BODY, CLIENT, DELAY, DISCO_INFO, DISCO_ITEMS, INSTANT, MUC, MUC_OWNER, MUC_USER, RSM, STANZAS,
    assert_refusal, assert_service_info, create, depart, expect_delayed, expect_owner_gone,
    groupchat, item, presence, renamed_item, statuses, stored_subject, subject, unavailable,
};

const SERVICE: &str = "conference.a.test";
const ALICE: &str = "alice@a.test/desk";
const CAROL: &str = "carol@a.test/tablet";
const BOB: &str = "bob@b.test/phone";
const CHARLIE: &str = "charlie@c.test/pda";
const SERVER: &str = "jabber:server";
const THREAD: &str = "e0ffe42b28561960c6b12b944a092794b9683a38";

fn remote(xml: String) -> String {
    xml.replacen(
        &format!("xmlns='{CLIENT}'"),
        &format!("xmlns='{CLIENT}' xml:lang='en'"),
        1,
    )
}

fn start_federated_muc(covered: bool) -> TestResult<FederatedPair> {
    let mut options = workflow_options();
    if covered {
        options.a_certificate_names = vec![SERVICE.into()];
    }
    start_federated_muc_with(options)
}

fn start_federated_muc_with(mut options: PairOptions) -> TestResult<FederatedPair> {
    options.a_extensions.push_str(", 'muc'");
    let pair = FederatedPair::start("a.test", "b.test", options)?;
    let port = pair.a.s2s_addresses()?[0].port();
    pair.dns
        .srv(SERVICE, &[(0, 0, port, "conference-host.test")]);
    pair.dns.a("conference-host.test", Ipv4Addr::LOCALHOST);
    pair.a.create_account("alice", PASSWORD)?;
    pair.a.create_account("carol", PASSWORD)?;
    pair.b.create_account("bob", PASSWORD)?;
    Ok(pair)
}

#[test]
fn remote_peer_discovers_the_conference_service() -> TestResult {
    let (ad, _, bd, bn) = ACCOUNTS;
    let service = format!("conference.{ad}");
    let mut options = workflow_options();
    options.a_extensions.push_str(", 'muc'");
    let options = PairOptions {
        a_certificate_names: vec![service.clone()],
        ..options
    };
    let mut pair = FederatedPair::start(ad, bd, options)?;
    let port = pair.a.s2s_addresses()?[0].port();
    pair.dns
        .srv(&service, &[(0, 0, port, "conference-host.test")]);
    pair.dns.a("conference-host.test", Ipv4Addr::LOCALHOST);
    pair.b.create_account(bn, PASSWORD)?;
    let bob = format!("{bn}@{bd}/phone");
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    b.send(&format!(
        "<iq type='get' id='host-items' to='{ad}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    let items = iq_reply(&mut b, "host-items", "result", ad, &bob)?;
    let listed = items
        .child(DISCO_ITEMS, "query")?
        .children
        .iter()
        .filter(|item| item.name == "item")
        .map(|item| item.attribute("jid"))
        .collect::<Vec<_>>();
    assert_eq!(listed, [Some(service.as_str())], "{items:?}");
    b.send(&format!(
        "<iq type='get' id='service-info' to='{service}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    assert_service_info(&b.receive()?, CLIENT, ("service-info", &service, &bob))?;
    b.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn conference_domain_of_a_non_federating_host_does_not_federate() -> TestResult {
    let (ad, _, bd, bn) = ACCOUNTS;
    let owner = format!("owner.{ad}");
    let service = format!("conference.{owner}");
    let mut options = workflow_options();
    options.a_certificate_names = vec![owner.clone(), service.clone()];
    options.a_extra_toml = format!(
        "[hosts.'{owner}']\nfederation=false\nextensions=['muc']\n[hosts.'{owner}'.tls]\ncertificate_chain_path='certificate-host.pem'\nprivate_key_path='private-key-host.pem'"
    );
    let mut pair = FederatedPair::start(ad, bd, options)?;
    let port = pair.a.s2s_addresses()?[0].port();
    pair.dns
        .srv(&service, &[(0, 0, port, "conference-host.test")]);
    pair.dns.a("conference-host.test", Ipv4Addr::LOCALHOST);
    pair.b.create_account(bn, PASSWORD)?;
    let bob = format!("{bn}@{bd}/phone");
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    b.send(&format!(
        "<iq type='get' id='service-info' to='{service}'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let reply = iq_reply(&mut b, "service-info", "error", &service, &bob)?;
    stanza_error(&reply, "remote-server-timeout")?;
    b.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_joins_chats_and_leaves() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<message type='groupchat' to='{room}' id='from-remote'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&remote(groupchat(thirdwitch, BOB, "from-remote")))?;
    alice.expect_xml(&remote(groupchat(thirdwitch, ALICE, "from-remote")))?;
    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='from-local'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "from-local"))?;
    bob.expect_xml(&remote(groupchat(firstwitch, BOB, "from-local")))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    alice.send(&format!("<presence type='unavailable' to='{firstwitch}'/>"))?;
    alice.expect_xml(&unavailable(
        firstwitch,
        ALICE,
        &item("owner", "none", Some(ALICE)),
        &[110],
    ))?;

    let cauldron = "cauldron@conference.a.test";
    let remote_owner = "cauldron@conference.a.test/thirdwitch";
    let local_guest = "cauldron@conference.a.test/firstwitch";
    bob.send(&format!(
        "<presence to='{remote_owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        remote_owner,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110, 201],
    )))?;
    bob.expect_xml(&remote(subject(cauldron, BOB)))?;
    bob.send(&format!(
        "<iq type='set' to='{cauldron}' id='create2'>{INSTANT}</iq>"
    ))?;
    bob.expect_xml(&remote(format!(
        "<iq xmlns='{CLIENT}' type='result' id='create2' from='{cauldron}' to='{BOB}'/>"
    )))?;

    alice.send(&format!(
        "<presence to='{local_guest}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        remote_owner,
        ALICE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    alice.expect_xml(&presence(
        local_guest,
        ALICE,
        &item("none", "participant", None),
        &[110],
    ))?;
    alice.expect_xml(&subject(cauldron, ALICE))?;
    bob.expect_xml(&remote(presence(
        local_guest,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    )))?;

    alice.send(&format!(
        "<message type='groupchat' to='{cauldron}' id='to-remote-owner'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(local_guest, ALICE, "to-remote-owner"))?;
    bob.expect_xml(&remote(groupchat(local_guest, BOB, "to-remote-owner")))?;
    bob.send(&format!(
        "<message type='groupchat' to='{cauldron}' id='from-remote-owner'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&remote(groupchat(remote_owner, BOB, "from-remote-owner")))?;
    alice.expect_xml(&remote(groupchat(remote_owner, ALICE, "from-remote-owner")))?;

    alice.send(&format!(
        "<presence type='unavailable' to='{local_guest}'/>"
    ))?;
    alice.expect_xml(&unavailable(
        local_guest,
        ALICE,
        &item("none", "none", None),
        &[110],
    ))?;
    bob.expect_xml(&remote(unavailable(
        local_guest,
        BOB,
        &item("none", "none", Some(ALICE)),
        &[],
    )))?;
    bob.send(&format!(
        "<presence type='unavailable' to='{remote_owner}'/>"
    ))?;
    bob.expect_xml(&remote(unavailable(
        remote_owner,
        BOB,
        &item("owner", "none", Some(BOB)),
        &[110],
    )))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_owner_configures_a_temporary_room() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let cauldron = "cauldron@conference.a.test";
    let remote_owner = "cauldron@conference.a.test/thirdwitch";
    let local_guest = "cauldron@conference.a.test/firstwitch";
    let subject_text = "<subject>Fire Burn and Cauldron Bubble!</subject>";

    bob.send(&format!(
        "<presence to='{remote_owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        remote_owner,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110, 201],
    )))?;
    bob.expect_xml(&remote(subject(cauldron, BOB)))?;
    request_form_of(&mut bob, cauldron, "create1")?;
    bob.expect_xml(&remote(form(cauldron, BOB, "create1", &DEFAULTS)))?;
    submit_to(
        &mut bob,
        cauldron,
        "create2",
        &[field("muc#roomconfig_changesubject", &["1"])],
    )?;
    bob.expect_xml(&remote(result_from(cauldron, BOB, "create2")))?;
    bob.expect_xml(&remote(notice_from(cauldron, BOB)))?;
    request_form_of(&mut bob, cauldron, "configures")?;
    bob.expect_xml(&remote(form(
        cauldron,
        BOB,
        "configures",
        &Settings {
            changesubject: "1",
            ..DEFAULTS
        },
    )))?;

    alice.send(&format!(
        "<presence to='{local_guest}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        remote_owner,
        ALICE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    alice.expect_xml(&presence(
        local_guest,
        ALICE,
        &item("none", "participant", None),
        &[110],
    ))?;
    alice.expect_xml(&subject(cauldron, ALICE))?;
    bob.expect_xml(&remote(presence(
        local_guest,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    )))?;

    alice.send(&format!(
        "<message type='groupchat' to='{cauldron}' id='lh2bs617'>{subject_text}</message>"
    ))?;
    let reflected = |to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='lh2bs617' from='{local_guest}' to='{to}'>{subject_text}</message>"
        )
    };
    alice.expect_xml(&reflected(ALICE))?;
    bob.expect_xml(&remote(reflected(BOB)))?;

    alice.send(&format!(
        "<presence type='unavailable' to='{local_guest}'/>"
    ))?;
    alice.expect_xml(&unavailable(
        local_guest,
        ALICE,
        &item("none", "none", None),
        &[110],
    ))?;
    bob.expect_xml(&remote(unavailable(
        local_guest,
        BOB,
        &item("none", "none", Some(ALICE)),
        &[],
    )))?;
    bob.send(&format!(
        "<presence type='unavailable' to='{remote_owner}'/>"
    ))?;
    bob.expect_xml(&remote(unavailable(
        remote_owner,
        BOB,
        &item("owner", "none", Some(BOB)),
        &[110],
    )))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_cannot_make_a_room_persistent() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let cauldron = "cauldron@conference.a.test";
    let remote_owner = "cauldron@conference.a.test/thirdwitch";
    let joined = remote(presence(
        remote_owner,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110, 201],
    ));

    bob.send(&format!(
        "<presence to='{remote_owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&joined)?;
    bob.expect_xml(&remote(subject(cauldron, BOB)))?;
    submit_to(
        &mut bob,
        cauldron,
        "persist",
        &[field(PERSISTENTROOM, &["1"])],
    )?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<iq xmlns='{CLIENT}' type='error' id='persist' from='{cauldron}' to='{BOB}'><error type='modify'><not-acceptable xmlns='{STANZAS}'/></error></iq>"
        )),
    )?;
    submit_to(&mut bob, cauldron, "instant", &[])?;
    bob.expect_xml(&remote(result_from(cauldron, BOB, "instant")))?;

    bob.send(&format!(
        "<presence type='unavailable' to='{remote_owner}'/>"
    ))?;
    bob.expect_xml(&remote(unavailable(
        remote_owner,
        BOB,
        &item("owner", "none", Some(BOB)),
        &[110],
    )))?;
    bob.send(&format!(
        "<presence to='{remote_owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&joined)?;
    bob.expect_xml(&remote(subject(cauldron, BOB)))?;

    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_participant_never_sees_real_jids() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    let mut occupants = [bob.receive()?, bob.receive()?];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    occupants[1].assert_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;

    carol.send(&format!(
        "<message type='groupchat' to='{room}' id='from-local'><body>{BODY}</body></message>"
    ))?;
    carol.expect_xml(&groupchat(secondwitch, CAROL, "from-local"))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "from-local"))?;
    bob.expect_xml(&remote(groupchat(secondwitch, BOB, "from-local")))?;

    carol.send(&format!(
        "<presence type='unavailable' to='{secondwitch}'/>"
    ))?;
    carol.expect_xml(&unavailable(
        secondwitch,
        CAROL,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &item("none", "none", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&remote(unavailable(
        secondwitch,
        BOB,
        &item("none", "none", None),
        &[],
    )))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    alice.close()?;
    carol.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_changes_nickname_and_availability() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let oldhag = "room@conference.a.test/oldhag";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><show>xa</show></presence>"
    ))?;
    let xa = |to: &str, item: &str, codes: &[u16]| {
        let codes = statuses(codes);
        remote(format!(
            "<presence xmlns='{CLIENT}' from='{thirdwitch}' to='{to}'><show>xa</show><x xmlns='{MUC_USER}'>{item}{codes}</x></presence>"
        ))
    };
    bob.expect_xml(&xa(BOB, &item("none", "participant", None), &[110]))?;
    alice.expect_xml(&xa(ALICE, &item("none", "participant", Some(BOB)), &[]))?;
    carol.expect_xml(&xa(CAROL, &item("none", "participant", None), &[]))?;

    bob.send(&format!("<presence to='{oldhag}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &renamed_item("none", "participant", None, "oldhag"),
        &[303, 110],
    )))?;
    bob.expect_xml(&remote(presence(
        oldhag,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &renamed_item("none", "participant", Some(BOB), "oldhag"),
        &[303],
    ))?;
    alice.expect_xml(&presence(
        oldhag,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&unavailable(
        thirdwitch,
        CAROL,
        &renamed_item("none", "participant", None, "oldhag"),
        &[303],
    ))?;
    carol.expect_xml(&presence(
        oldhag,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;

    bob.send(&format!("<presence type='unavailable' to='{oldhag}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        oldhag,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        oldhag,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&unavailable(
        oldhag,
        CAROL,
        &item("none", "none", None),
        &[],
    ))?;
    carol.send(&format!(
        "<presence type='unavailable' to='{secondwitch}'/>"
    ))?;
    carol.expect_xml(&unavailable(
        secondwitch,
        CAROL,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &item("none", "none", Some(CAROL)),
        &[],
    ))?;

    alice.close()?;
    carol.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_receives_the_subject_without_real_jids() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let subject_text = "<subject>Fire Burn and Cauldron Bubble!</subject>";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    let bob_joins = |bob: &mut Client| -> TestResult {
        bob.send(&format!(
            "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
        ))?;
        bob.expect_xml(&remote(presence(
            firstwitch,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )))?;
        bob.expect_xml(&remote(presence(
            thirdwitch,
            BOB,
            &item("none", "participant", None),
            &[110],
        )))
    };
    let bob_seen = presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    );
    bob_joins(&mut bob)?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&bob_seen)?;

    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='lh2bs617'>{subject_text}</message>"
    ))?;
    let reflected = |to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='lh2bs617' from='{firstwitch}' to='{to}'>{subject_text}</message>"
        )
    };
    alice.expect_xml(&reflected(ALICE))?;
    bob.expect_xml(&remote(reflected(BOB)))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    bob_joins(&mut bob)?;
    expect_delayed(
        &mut bob,
        room,
        &remote(stored_subject(firstwitch, BOB, subject_text)),
    )?;
    alice.expect_xml(&bob_seen)?;

    alice.send(&format!("<presence type='unavailable' to='{firstwitch}'/>"))?;
    alice.expect_xml(&unavailable(
        firstwitch,
        ALICE,
        &item("owner", "none", Some(ALICE)),
        &[110],
    ))?;
    bob.expect_xml(&remote(unavailable(
        firstwitch,
        BOB,
        &item("owner", "none", None),
        &[],
    )))?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_joiner_receives_history_without_real_jids() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='from-owner'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "from-owner"))?;
    carol.expect_xml(&groupchat(firstwitch, CAROL, "from-owner"))?;
    carol.send(&format!(
        "<message type='groupchat' to='{room}' id='from-participant'><body>{BODY}</body></message>"
    ))?;
    carol.expect_xml(&groupchat(secondwitch, CAROL, "from-participant"))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "from-participant"))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    let mut received = Vec::new();
    for _ in 0..6 {
        received.push(bob.receive()?);
    }
    for stanza in &received {
        let xml = format!("{stanza:?}");
        assert!(
            !xml.contains("alice@a.test") && !xml.contains("carol@a.test"),
            "{xml}"
        );
    }
    let mut stanzas = received.into_iter();
    let mut occupants = [
        stanzas.next().ok_or("no owner presence")?,
        stanzas.next().ok_or("no participant presence")?,
    ];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    occupants[1].assert_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;
    stanzas
        .next()
        .ok_or("no own presence")?
        .assert_xml(&remote(presence(
            thirdwitch,
            BOB,
            &item("none", "participant", None),
            &[110],
        )))?;
    for (from, id) in [
        (firstwitch, "from-owner"),
        (secondwitch, "from-participant"),
    ] {
        let mut history = stanzas.next().ok_or("no history message")?;
        let delays = history
            .children
            .iter()
            .filter(|child| child.namespace == DELAY && child.name == "delay")
            .map(|delay| delay.attribute("from"))
            .collect::<Vec<_>>();
        assert_eq!(delays, [Some(room)], "{history:?}");
        history
            .children
            .retain(|child| child.namespace != DELAY || child.name != "delay");
        history.assert_xml(&remote(groupchat(from, BOB, id)))?;
    }
    stanzas
        .next()
        .ok_or("no subject")?
        .assert_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    carol.expect_xml(&unavailable(
        thirdwitch,
        CAROL,
        &item("none", "none", None),
        &[],
    ))?;
    carol.send(&format!(
        "<presence type='unavailable' to='{secondwitch}'/>"
    ))?;
    carol.expect_xml(&unavailable(
        secondwitch,
        CAROL,
        &item("none", "none", None),
        &[110],
    ))?;
    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &item("none", "none", Some(CAROL)),
        &[],
    ))?;

    alice.close()?;
    carol.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_exchanges_private_messages_without_real_jids() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let private = |from: &str, to: &str, id: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='chat' id='{id}' from='{from}' to='{to}'><body>{BODY}</body><x xmlns='{MUC_USER}'/></message>"
        )
    };

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<message type='chat' to='{firstwitch}' id='from-remote'><body>{BODY}</body><x xmlns='{MUC_USER}'><item jid='{BOB}'/></x></message>"
    ))?;
    alice.expect_xml(&remote(private(thirdwitch, ALICE, "from-remote")))?;
    alice.send(&format!(
        "<message type='chat' to='{thirdwitch}' id='from-local'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&remote(private(firstwitch, BOB, "from-local")))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

/// Opens `room@conference.a.test` with local `alice` as firstwitch and remote `bob` as thirdwitch.
fn room_with_remote_bob(pair: &FederatedPair) -> TestResult<(Client, Client)> {
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    Ok((alice, bob))
}

fn remote_bob_leaves(alice: &mut Client, bob: &mut Client) -> TestResult {
    let thirdwitch = "room@conference.a.test/thirdwitch";
    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))
}

#[test]
fn remote_joiner_enters_a_password_protected_room() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(
        &mut alice,
        room,
        "create1",
        &[field(PROTECTED, &["1"]), field(SECRET, &["cauldronburn"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}' id='djn4714'><x xmlns='{MUC}'><password>cauldronburnt</password></x></presence>"
    ))?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<presence xmlns='{CLIENT}' type='error' id='djn4714' from='{thirdwitch}' to='{BOB}'><x xmlns='{MUC}'/><error type='auth'><not-authorized xmlns='{STANZAS}'/></error></presence>"
        )),
    )?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_joins_a_moderated_room_as_visitor() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(MODERATEDROOM, &["1"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "visitor", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "visitor", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!(
        "<message type='groupchat' to='{room}' id='hysf1v37'><body>{BODY}</body></message>"
    ))?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<message xmlns='{CLIENT}' type='error' id='hysf1v37' from='{room}' to='{BOB}'><error type='auth'><forbidden xmlns='{STANZAS}'/></error></message>"
        )),
    )?;
    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='after-refusal'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "after-refusal"))?;
    bob.expect_xml(&remote(groupchat(firstwitch, BOB, "after-refusal")))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_visitor_asks_for_voice_and_a_local_moderator_approves() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(MODERATEDROOM, &["1"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "visitor", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "visitor", Some(BOB)),
        &[],
    ))?;

    ask_for_voice(&mut bob, room, "yd53c486")?;
    alice.expect_xml(&approval_form(room, ALICE, BOB, "thirdwitch"))?;
    decide_voice(
        &mut alice,
        room,
        "approve",
        ["participant", BOB, "thirdwitch", "true"],
    )?;
    let granted = |jid| changed("none", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(thirdwitch, ALICE, &granted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &granted(None), &[110])))?;
    bob.send(&format!(
        "<message type='groupchat' to='{room}' id='heard'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&remote(groupchat(thirdwitch, BOB, "heard")))?;
    alice.expect_xml(&remote(groupchat(thirdwitch, ALICE, "heard")))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_moderator_kicks_a_local_occupant() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;

    alice.send(&format!(
        "<iq type='set' to='{room}' id='mod1'><query xmlns='{ADMIN}'><item nick='thirdwitch' role='moderator'/></query></iq>"
    ))?;
    let promoted = |jid| changed("none", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "mod1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &promoted(Some(BOB)),
        &[110],
    )))?;
    carol.expect_xml(&presence(thirdwitch, CAROL, &promoted(None), &[]))?;

    bob.send(&format!(
        "<iq type='set' to='{room}' id='kick1'><query xmlns='{ADMIN}'><item nick='secondwitch' role='none'><reason>{REASON}</reason></item></query></iq>"
    ))?;
    let kicked = |jid| changed("none", "none", jid, Some("thirdwitch"), Some(REASON));
    carol.expect_xml(&unavailable(secondwitch, CAROL, &kicked(None), &[110, 307]))?;
    bob.expect_xml(&remote(result_from(room, BOB, "kick1")))?;
    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &kicked(Some(CAROL)),
        &[307],
    ))?;
    bob.expect_xml(&remote(unavailable(
        secondwitch,
        BOB,
        &kicked(Some(CAROL)),
        &[307],
    )))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", Some(BOB)),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    depart(&mut alice, firstwitch, &mut [])?;
    carol.close()?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_moderator_pages_a_role_list() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let list = |bob: &mut Client, id: &str, set: &str| {
        bob.send(&format!(
            "<iq type='get' to='{room}' id='{id}'><query xmlns='{ADMIN}'><item role='moderator'/><set xmlns='{RSM}'>{set}</set></query></iq>"
        ))
    };
    let result = |id: &str, content: &str| {
        remote(format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{BOB}'><query xmlns='{ADMIN}'>{content}</query></iq>"
        ))
    };

    list(&mut bob, "early", "<max>1</max>")?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<iq xmlns='{CLIENT}' type='error' id='early' from='{room}' to='{BOB}'><error type='auth'><forbidden xmlns='{STANZAS}'/></error></iq>"
        )),
    )?;

    alice.send(&format!(
        "<iq type='set' to='{room}' id='mod1'><query xmlns='{ADMIN}'><item nick='thirdwitch' role='moderator'/></query></iq>"
    ))?;
    let promoted = |jid| changed("none", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "mod1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &promoted(Some(BOB)),
        &[110],
    )))?;

    let alice_item = listed("owner", ALICE, "firstwitch", "moderator");
    let bob_item = listed("none", BOB, "thirdwitch", "moderator");
    list(&mut bob, "page1", "<max>1</max>")?;
    bob.expect_xml(&result(
        "page1",
        &format!("{alice_item}{}", page_set("firstwitch", 0, "firstwitch", 2)),
    ))?;
    list(&mut bob, "page2", "<max>1</max><after>firstwitch</after>")?;
    bob.expect_xml(&result(
        "page2",
        &format!("{bob_item}{}", page_set("thirdwitch", 1, "thirdwitch", 2)),
    ))?;
    list(&mut bob, "page3", "<after>thirdwitch</after>")?;
    bob.expect_xml(&result("page3", &count_only(2)))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", Some(BOB)),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_is_kicked_and_joins_again() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<iq type='set' to='{room}' id='kick1'><query xmlns='{ADMIN}'><item nick='thirdwitch' role='none'><reason>{REASON}</reason></item></query></iq>"
    ))?;
    let kicked = |jid| changed("none", "none", jid, Some("firstwitch"), Some(REASON));
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &kicked(None),
        &[110, 307],
    )))?;
    alice.expect_xml(&result_from(room, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &kicked(Some(BOB)), &[307]))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

fn affiliate_in(client: &mut Client, room: &str, id: &str, items: &str) -> TestResult {
    client.send(&format!(
        "<iq type='set' to='{room}' id='{id}'><query xmlns='{ADMIN}'>{items}</query></iq>"
    ))
}

#[test]
fn remote_user_is_banned_and_refused() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    affiliate_in(
        &mut alice,
        room,
        "ban1",
        &format!("<item affiliation='outcast' jid='bob@b.test'><reason>{REASON}</reason></item>"),
    )?;
    let banned = |jid| changed("outcast", "none", jid, Some("firstwitch"), Some(REASON));
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &banned(None),
        &[110, 301],
    )))?;
    alice.expect_xml(&result_from(room, ALICE, "ban1"))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &banned(Some(BOB)), &[301]))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}' id='again1'><x xmlns='{MUC}'/></presence>"
    ))?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<presence xmlns='{CLIENT}' type='error' id='again1' from='{thirdwitch}' to='{BOB}'><x xmlns='{MUC}'/><error type='auth'><forbidden xmlns='{STANZAS}'/></error></presence>"
        )),
    )?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_owner_keeps_a_room_temporary_until_demoted() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let remote_owner = "<item affiliation='owner' jid='bob@b.test'/>";
    let refusal = |id: &str, to: &str, error: &str| {
        format!("<iq xmlns='{CLIENT}' type='error' id='{id}' from='{room}' to='{to}'>{error}</iq>")
    };
    let not_acceptable =
        format!("<error type='modify'><not-acceptable xmlns='{STANZAS}'/></error>");

    affiliate_in(&mut alice, room, "owner1", remote_owner)?;
    let owner = |jid| changed("owner", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "owner1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &owner(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &owner(Some(BOB)),
        &[110],
    )))?;
    submit_to(
        &mut bob,
        room,
        "name1",
        &[field(ROOMNAME, &["A Dark Cave"])],
    )?;
    bob.expect_xml(&remote(result_from(room, BOB, "name1")))?;
    bob.expect_xml(&remote(notice_from(room, BOB)))?;
    alice.expect_xml(&notice_from(room, ALICE))?;

    submit_to(
        &mut alice,
        room,
        "persist1",
        &[field(PERSISTENTROOM, &["1"])],
    )?;
    assert_refusal(
        alice.receive()?,
        &refusal("persist1", ALICE, &not_acceptable),
    )?;
    submit_to(&mut bob, room, "persist2", &[field(PERSISTENTROOM, &["1"])])?;
    assert_refusal(
        bob.receive()?,
        &remote(refusal("persist2", BOB, &not_acceptable)),
    )?;

    affiliate_in(
        &mut alice,
        room,
        "admin1",
        "<item affiliation='admin' jid='bob@b.test'/>",
    )?;
    let admin = |jid| changed("admin", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "admin1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &admin(Some(BOB)),
        &[110],
    )))?;
    submit_to(
        &mut alice,
        room,
        "persist3",
        &[field(PERSISTENTROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "persist3"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    bob.expect_xml(&remote(notice_from(room, BOB)))?;

    affiliate_in(&mut alice, room, "owner2", remote_owner)?;
    assert_refusal(
        alice.receive()?,
        &refusal(
            "owner2",
            ALICE,
            &format!("<error type='cancel'><not-allowed xmlns='{STANZAS}'/></error>"),
        ),
    )?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    let left = |jid| item("admin", "none", jid);
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &left(Some(BOB)),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &left(Some(BOB)), &[]))?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_member_enters_a_members_only_room_and_leaves_when_revoked() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    pair.b.create_account("dave", PASSWORD)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let mut dave = pair.b.connect("dave", PASSWORD, "cave")?;
    let dave_real = "dave@b.test/cave";
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let fourthwitch = "room@conference.a.test/fourthwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(MEMBERSONLY, &["1"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    let member = "<item affiliation='member' jid='bob@b.test'/>";
    affiliate_in(&mut alice, room, "member1", member)?;
    alice.expect_xml(&result_from(room, ALICE, "member1"))?;

    let registration_required = |id: &str, occupant: &str, to: &str| {
        remote(format!(
            "<presence xmlns='{CLIENT}' type='error' id='{id}' from='{occupant}' to='{to}'><x xmlns='{MUC}'/><error type='auth'><registration-required xmlns='{STANZAS}'/></error></presence>"
        ))
    };
    dave.send(&format!(
        "<presence to='{fourthwitch}' id='stranger1'><x xmlns='{MUC}'/></presence>"
    ))?;
    assert_refusal(
        dave.receive()?,
        &registration_required("stranger1", fourthwitch, dave_real),
    )?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("member", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("member", "participant", Some(BOB)),
        &[],
    ))?;

    affiliate_in(
        &mut alice,
        room,
        "revoke1",
        &format!("<item affiliation='none' jid='bob@b.test'><reason>{REASON}</reason></item>"),
    )?;
    let revoked = |jid| changed("none", "none", jid, Some("firstwitch"), Some(REASON));
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &revoked(None),
        &[110, 321],
    )))?;
    alice.expect_xml(&result_from(room, ALICE, "revoke1"))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &revoked(Some(BOB)), &[321]))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}' id='again1'><x xmlns='{MUC}'/></presence>"
    ))?;
    assert_refusal(
        bob.receive()?,
        &registration_required("again1", thirdwitch, BOB),
    )?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    dave.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_member_holds_and_finds_a_reserved_nickname() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let oldhag = "room@conference.a.test/oldhag";

    ask_reserved(&mut bob, room, "none1")?;
    bob.expect_xml(&remote(reserved(room, BOB, "none1", None)))?;
    affiliate_in(
        &mut alice,
        room,
        "reserve1",
        &named("member", "bob@b.test", "oldhag"),
    )?;
    alice.expect_xml(&result_from(room, ALICE, "reserve1"))?;
    let granted = |jid| changed("member", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(thirdwitch, ALICE, &granted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &granted(None), &[110])))?;
    ask_reserved(&mut bob, room, "mine1")?;
    bob.expect_xml(&remote(reserved(room, BOB, "mine1", Some("oldhag"))))?;

    carol.send(&format!(
        "<presence to='{oldhag}' id='taken1'><x xmlns='{MUC}'/></presence>"
    ))?;
    assert_refusal(carol.receive()?, &taken("taken1", oldhag, CAROL))?;

    bob.send(&format!("<presence to='{oldhag}'/>"))?;
    let member = |jid| item("member", "participant", jid);
    let renamed = |jid| renamed_item("member", "participant", jid, "oldhag");
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &renamed(None),
        &[303, 110],
    )))?;
    bob.expect_xml(&remote(presence(oldhag, BOB, &member(None), &[110])))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &renamed(Some(BOB)), &[303]))?;
    alice.expect_xml(&presence(oldhag, ALICE, &member(Some(BOB)), &[]))?;

    depart(&mut bob, oldhag, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    for client in [&mut alice, &mut bob, &mut carol] {
        client.close()?;
    }
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_admin_bans_a_local_user_and_pages_the_ban_list() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    for (occupant, item) in [
        (firstwitch, item("owner", "moderator", None)),
        (thirdwitch, item("none", "participant", None)),
    ] {
        carol.expect_xml(&presence(occupant, CAROL, &item, &[]))?;
    }
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;

    affiliate_in(
        &mut alice,
        room,
        "admin1",
        "<item affiliation='admin' jid='bob@b.test'/>",
    )?;
    let admin = |jid| changed("admin", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "admin1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &admin(Some(BOB)),
        &[110],
    )))?;
    carol.expect_xml(&presence(thirdwitch, CAROL, &admin(None), &[]))?;

    let carol_ban =
        format!("<item affiliation='outcast' jid='carol@a.test'><reason>{REASON}</reason></item>");
    let dave_ban = "<item affiliation='outcast' jid='dave@a.test'/>";
    affiliate_in(&mut bob, room, "ban1", &format!("{carol_ban}{dave_ban}"))?;
    let banned = |jid| changed("outcast", "none", jid, Some("thirdwitch"), Some(REASON));
    carol.expect_xml(&unavailable(secondwitch, CAROL, &banned(None), &[110, 301]))?;
    bob.expect_xml(&remote(result_from(room, BOB, "ban1")))?;
    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &banned(Some(CAROL)),
        &[301],
    ))?;
    bob.expect_xml(&remote(unavailable(
        secondwitch,
        BOB,
        &banned(Some(CAROL)),
        &[301],
    )))?;

    for (id, set, content) in [
        (
            "page1",
            "<max>1</max>".to_owned(),
            format!(
                "{carol_ban}{}",
                page_set("carol@a.test", 0, "carol@a.test", 2)
            ),
        ),
        (
            "page2",
            "<max>1</max><after>carol@a.test</after>".to_owned(),
            format!("{dave_ban}{}", page_set("dave@a.test", 1, "dave@a.test", 2)),
        ),
        (
            "page3",
            "<after>dave@a.test</after>".to_owned(),
            count_only(2),
        ),
    ] {
        bob.send(&format!(
            "<iq type='get' to='{room}' id='{id}'><query xmlns='{ADMIN}'><item affiliation='outcast'/><set xmlns='{RSM}'>{set}</set></query></iq>"
        ))?;
        bob.expect_xml(&remote(format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{BOB}'><query xmlns='{ADMIN}'>{content}</query></iq>"
        )))?;
    }

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    let gone = item("admin", "none", Some(BOB));
    bob.expect_xml(&remote(unavailable(thirdwitch, BOB, &gone, &[110])))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &gone, &[]))?;
    depart(&mut alice, firstwitch, &mut [])?;
    carol.close()?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_member_reads_the_member_list_of_a_non_anonymous_room() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&status_notice_from(room, ALICE, &[172]))?;
    let member = "<item affiliation='member' jid='bob@b.test'/>";
    affiliate_in(&mut alice, room, "member1", member)?;
    alice.expect_xml(&result_from(room, ALICE, "member1"))?;

    let list = |bob: &mut Client, id: &str, affiliation: &str| {
        bob.send(&format!(
            "<iq type='get' to='{room}' id='{id}'><query xmlns='{ADMIN}'><item affiliation='{affiliation}'/></query></iq>"
        ))
    };
    list(&mut bob, "members", "member")?;
    bob.expect_xml(&remote(format!(
        "<iq xmlns='{CLIENT}' type='result' id='members' from='{room}' to='{BOB}'><query xmlns='{ADMIN}'>{member}</query></iq>"
    )))?;
    list(&mut bob, "bans", "outcast")?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<iq xmlns='{CLIENT}' type='error' id='bans' from='{room}' to='{BOB}'><error type='auth'><forbidden xmlns='{STANZAS}'/></error></iq>"
        )),
    )?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_participant_stops_receiving_real_jids_after_173() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";

    for (whois, code, show, seen) in [
        ("anyone", 172, "away", Some(ALICE)),
        ("moderators", 173, "xa", None),
    ] {
        submit_to(&mut alice, room, whois, &[field(WHOIS, &[whois])])?;
        alice.expect_xml(&result_from(room, ALICE, whois))?;
        alice.expect_xml(&status_notice_from(room, ALICE, &[code]))?;
        bob.expect_xml(&remote(status_notice_from(room, BOB, &[code])))?;

        alice.send(&format!(
            "<presence to='{firstwitch}'><show>{show}</show></presence>"
        ))?;
        alice.expect_xml(&with_show(
            firstwitch,
            ALICE,
            show,
            &item("owner", "moderator", Some(ALICE)),
            &[110],
        ))?;
        bob.expect_xml(&remote(with_show(
            firstwitch,
            BOB,
            show,
            &item("owner", "moderator", seen),
            &[],
        )))?;
    }

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn a_remote_occupant_with_an_adapted_nickname_is_seen_until_its_session_ends() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let heath = "room@conference.a.test/Heath";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;

    bob.send(&format!(
        "<presence to='{room}/\u{210c}eath'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        heath,
        BOB,
        &item("none", "participant", None),
        &[110, 210],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        heath,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bob.close()?;
    alice.expect_xml(&unavailable(
        heath,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_iq_round_trip_hides_real_jids() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let query = "<query xmlns='jabber:iq:version'/>";
    let version = "<query xmlns='jabber:iq:version'><name>Lonewolf</name></query>";

    bob.send(&format!(
        "<iq type='get' to='{firstwitch}' id='from-remote'>{query}</iq>"
    ))?;
    let id = forwarded(&mut alice, |id| {
        remote(format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{thirdwitch}' to='{ALICE}'>{query}</iq>"
        ))
    })?;
    alice.send(&format!(
        "<iq type='result' to='{thirdwitch}' id='{id}'>{version}</iq>"
    ))?;
    bob.expect_xml(&remote(format!(
        "<iq xmlns='{CLIENT}' type='result' id='from-remote' from='{firstwitch}' to='{BOB}'>{version}</iq>"
    )))?;

    alice.send(&format!(
        "<iq type='get' to='{thirdwitch}' id='from-local'>{query}</iq>"
    ))?;
    let id = forwarded(&mut bob, |id| {
        remote(format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{firstwitch}' to='{BOB}'>{query}</iq>"
        ))
    })?;
    bob.send(&format!(
        "<iq type='result' to='{firstwitch}' id='{id}'>{version}</iq>"
    ))?;
    alice.expect_xml(&remote(format!(
        "<iq xmlns='{CLIENT}' type='result' id='from-local' from='{thirdwitch}' to='{ALICE}'>{version}</iq>"
    )))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_target_vcard_request_reaches_its_server() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let thirdwitch = "room@conference.a.test/thirdwitch";
    bob.send(
        "<iq type='set' id='publish'><vCard xmlns='vcard-temp'><FN>Third Witch</FN></vCard></iq>",
    )?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='publish' to='{BOB}'/>"
    ))?;

    alice.send(&format!(
        "<iq type='get' to='{thirdwitch}' id='card1'><vCard xmlns='vcard-temp'/></iq>"
    ))?;
    let reply = alice.receive()?;
    reply.assert_name(CLIENT, "iq");
    assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
    assert_eq!(reply.attribute("id"), Some("card1"), "{reply:?}");
    assert_eq!(reply.attribute("from"), Some(thirdwitch), "{reply:?}");
    assert_eq!(reply.attribute("to"), Some(ALICE), "{reply:?}");
    let name = reply
        .child("vcard-temp", "vCard")?
        .child("vcard-temp", "FN")?;
    assert_eq!(name.text, "Third Witch");

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn uncovered_conference_domain_stays_local() -> TestResult {
    let mut pair = start_federated_muc(false)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let payload = format!("<body>{BODY}</body>");

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.send(&format!(
        "<message xml:lang='en' type='groupchat' to='{room}' id='uncovered'>{payload}</message>"
    ))?;
    bob.expect_xml(&format!(
        "<message xml:lang='en' xmlns='{CLIENT}' type='error' from='{room}' to='{BOB}' id='uncovered'>{payload}<error type='wait'><remote-server-timeout xmlns='{STANZAS}'/><text xmlns='{STANZAS}' xml:lang='en'>The server could not reach the remote domain in time.</text></error></message>"
    ))?;
    pair.a.wait_for_metric(
        "lonewolf_s2s_authentications_total{direction=\"inbound\",outcome=\"host_unknown\"} 1",
    )?;
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn authenticated_stream_cannot_carry_stanzas_to_an_uncovered_conference_domain() -> TestResult {
    let mut fixture = SingleServer::start_bidirectional_with_extensions("", "'muc'")?;
    fixture.suite.create_account("alice", PASSWORD)?;
    let mut alice = fixture.suite.connect("alice", PASSWORD, "desk")?;
    let mut peer = single::authenticated(&fixture)?;

    peer.send(&format!(
        "<presence from='{BOB}' to='room@conference.a.test/thirdwitch'><x xmlns='{MUC}'/></presence>"
    ))?;
    peer.expect_stream_error("host-unknown")?;

    alice.send(&format!(
        "<presence to='room@conference.a.test/firstwitch'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        "room@conference.a.test/firstwitch",
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject("room@conference.a.test", ALICE))?;

    alice.close()?;
    fixture.stop()
}

#[test]
fn room_discovery_from_a_remote_domain_or_bare_jid_is_answered() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let room = "room@conference.a.test";
    let absent = "none@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;

    let (mut peer, server) = ScriptedServer::start(&pair)?;
    for (id, from, to) in [
        ("domain", "c.test", room),
        ("bare", "charlie@c.test", room),
        ("absent", "c.test", absent),
    ] {
        peer.send(&format!(
            "<iq xmlns='{SERVER}' type='get' id='{id}' from='{from}' to='{to}'><query xmlns='{DISCO_INFO}'/></iq>"
        ))?;
    }
    let mut replies = server.accept()?;
    let mut answered = BTreeMap::new();
    for _ in 0..3 {
        let reply = replies.receive()?;
        reply.assert_name(SERVER, "iq");
        let id = reply
            .attribute("id")
            .ok_or("reply without an id")?
            .to_owned();
        answered.insert(id, reply);
    }
    assert_eq!(
        answered.keys().map(String::as_str).collect::<Vec<_>>(),
        ["absent", "bare", "domain"]
    );
    for (id, queried, requester) in [
        ("domain", room, "c.test"),
        ("bare", room, "charlie@c.test"),
        ("absent", absent, "c.test"),
    ] {
        let reply = &answered[id];
        assert_eq!(reply.attribute("from"), Some(queried), "{reply:?}");
        assert_eq!(reply.attribute("to"), Some(requester), "{reply:?}");
        if id == "absent" {
            assert_eq!(reply.attribute("type"), Some("error"), "{reply:?}");
            reply
                .child(SERVER, "error")?
                .child(STANZAS, "item-not-found")?;
        } else {
            assert_eq!(reply.attribute("type"), Some("result"), "{reply:?}");
            reply
                .child(DISCO_INFO, "query")?
                .child(DISCO_INFO, "identity")?;
        }
    }
    pair.a
        .wait_for_metric("lonewolf_router_service_stanzas_total{outcome=\"failed\"} 0")?;

    peer.close()?;
    replies.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn oversized_remote_groupchat_is_refused() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    alice.send(&format!(
        "<iq type='set' to='{room}' id='create1'>{INSTANT}</iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='create1' from='{room}' to='{ALICE}'/>"
    ))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    let oversized = "x".repeat(9000);
    bob.send(&format!(
        "<message type='groupchat' to='{room}' id='big'><body>{oversized}</body></message>"
    ))?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<message xmlns='{CLIENT}' type='error' id='big' from='{room}' to='{BOB}'><error type='modify'><policy-violation xmlns='{STANZAS}'/></error></message>"
        )),
    )?;

    bob.send(&format!(
        "<message type='groupchat' to='{room}' id='small'><body>{BODY}</body></message>"
    ))?;
    bob.expect_xml(&remote(groupchat(thirdwitch, BOB, "small")))?;
    alice.expect_xml(&remote(groupchat(thirdwitch, ALICE, "small")))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[],
    ))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_peer_lists_public_rooms() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let list = |bob: &mut Client, id: &str, items: &str| -> TestResult {
        bob.send(&format!(
            "<iq type='get' to='{SERVICE}' id='{id}'><query xmlns='{DISCO_ITEMS}'/></iq>"
        ))?;
        bob.expect_xml(&remote(format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{SERVICE}' to='{BOB}'><query xmlns='{DISCO_ITEMS}'>{items}</query></iq>"
        )))
    };
    list(&mut bob, "hidden", "")?;

    submit_to(
        &mut alice,
        room,
        "public",
        &[field(ROOMNAME, &["A Dark Cave"]), field(PUBLICROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "public"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    bob.expect_xml(&remote(notice_from(room, BOB)))?;
    list(
        &mut bob,
        "public",
        &format!("<item jid='{room}' name='A Dark Cave'/>"),
    )?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_peer_pages_through_public_rooms() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let rooms = ["r1", "r2", "r3"];
    for room in rooms {
        open_public(&mut alice, ALICE, SERVICE, room)?;
    }

    for (id, set, listed, reply_set) in [
        (
            "first",
            "<max>2</max>",
            &rooms[..2],
            page_set("r1", 0, "r2", 3),
        ),
        (
            "next",
            "<max>2</max><after>r2</after>",
            &rooms[2..],
            page_set("r3", 2, "r3", 3),
        ),
        (
            "position",
            "<max>2</max><index>1</index>",
            &rooms[1..],
            page_set("r2", 1, "r3", 3),
        ),
    ] {
        list(&mut bob, SERVICE, id, Some(set))?;
        bob.expect_xml(&remote(page(
            SERVICE,
            BOB,
            id,
            &format!("{}{reply_set}", items(SERVICE, listed)),
        )))?;
    }

    for room in rooms {
        depart(&mut alice, &occupant(SERVICE, room), &mut [])?;
    }
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupants_are_told_when_the_room_is_destroyed() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let destroyed = |from: &str, to: &str, jid: Option<&str>| {
        format!(
            "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}<destroy jid='coven@chat.shakespeare.lit'><reason>Macbeth doth come.</reason></destroy>{}</x></presence>",
            item("none", "none", jid),
            statuses(&[110])
        )
    };

    alice.send(&format!(
        "<iq type='set' to='{room}' id='begone'><query xmlns='{MUC_OWNER}'><destroy jid='coven@chat.shakespeare.lit'><reason>Macbeth doth come.</reason></destroy></query></iq>"
    ))?;
    alice.expect_xml(&destroyed(
        "room@conference.a.test/firstwitch",
        ALICE,
        Some(ALICE),
    ))?;
    alice.expect_xml(&result_from(room, ALICE, "begone"))?;
    bob.expect_xml(&remote(destroyed(
        "room@conference.a.test/thirdwitch",
        BOB,
        None,
    )))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn operator_destroy_tells_a_remote_occupant() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let destroyed = |from: &str, to: &str, jid: Option<&str>| {
        format!(
            "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}<destroy><reason>ops</reason></destroy>{}</x></presence>",
            item("none", "none", jid),
            statuses(&[110])
        )
    };

    assert_eq!(
        pair.a.admin_delete(
            "/v1/rooms/room%40conference.a.test",
            Some(r#"{"reason":"ops"}"#)
        )?,
        (204, None)
    );
    alice.expect_xml(&destroyed(
        "room@conference.a.test/firstwitch",
        ALICE,
        Some(ALICE),
    ))?;
    bob.expect_xml(&remote(destroyed(
        "room@conference.a.test/thirdwitch",
        BOB,
        None,
    )))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn deleting_the_owner_account_destroys_its_rooms_across_a_restart() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let rooms = [
        ("kept@conference.a.test", "1"),
        ("passing@conference.a.test", "0"),
    ];
    for (room, persistent) in rooms {
        let owner = format!("{room}/firstwitch");
        let guest = format!("{room}/thirdwitch");
        alice.send(&format!(
            "<presence to='{owner}'><x xmlns='{MUC}'/></presence>"
        ))?;
        alice.expect_xml(&presence(
            &owner,
            ALICE,
            &item("owner", "moderator", Some(ALICE)),
            &[110, 201],
        ))?;
        alice.expect_xml(&subject(room, ALICE))?;
        submit_to(
            &mut alice,
            room,
            "configure",
            &[
                field(PERSISTENTROOM, &[persistent]),
                field(PUBLICROOM, &["1"]),
            ],
        )?;
        alice.expect_xml(&result_from(room, ALICE, "configure"))?;
        alice.expect_xml(&notice_from(room, ALICE))?;
        bob.send(&format!(
            "<presence to='{guest}'><x xmlns='{MUC}'/></presence>"
        ))?;
        bob.expect_xml(&remote(presence(
            &owner,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )))?;
        bob.expect_xml(&remote(presence(
            &guest,
            BOB,
            &item("none", "participant", None),
            &[110],
        )))?;
        bob.expect_xml(&remote(subject(room, BOB)))?;
        alice.expect_xml(&presence(
            &guest,
            ALICE,
            &item("none", "participant", Some(BOB)),
            &[],
        ))?;
    }
    alice.send(&format!(
        "<iq type='get' id='listed' to='{SERVICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='listed' from='{SERVICE}' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'><item jid='{}'/><item jid='{}'/></query></iq>",
        rooms[0].0, rooms[1].0
    ))?;

    pair.a.delete_account("alice")?;
    let occupants =
        rooms.map(|(room, _)| (format!("{room}/firstwitch"), format!("{room}/thirdwitch")));
    let occupants = occupants
        .iter()
        .map(|(owner, guest)| (owner.as_str(), guest.as_str()))
        .collect::<Vec<_>>();
    expect_owner_gone(&mut bob, &occupants, BOB, remote)?;
    drop(alice);
    bob.close()?;

    pair.a.restart()?;
    pair.a.create_account("alice", PASSWORD)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    for (room, _) in rooms {
        alice.send(&format!(
            "<iq type='get' id='gone' to='{room}'><query xmlns='{DISCO_INFO}'/></iq>"
        ))?;
        let reply = iq_reply(&mut alice, "gone", "error", room, ALICE)?;
        stanza_error(&reply, "item-not-found")?;
    }
    alice.send(&format!(
        "<iq type='get' id='listed' to='{SERVICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    alice.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='listed' from='{SERVICE}' to='{ALICE}'><query xmlns='{DISCO_ITEMS}'/></iq>"
    ))?;
    let owner = format!("{}/firstwitch", rooms[0].0);
    alice.send(&format!(
        "<presence to='{owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        &owner,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(rooms[0].0, ALICE))?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_invitee_receives_the_password_and_enters_a_protected_members_only_room() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    available(&mut bob, "bob@b.test", "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(
        &mut alice,
        room,
        "create1",
        &[
            field(MEMBERSONLY, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;

    let reason = "Hey Bob, this is the place for all good witches!";
    invite_in(
        &mut alice,
        room,
        "inv1",
        &format!("<invite to='bob@b.test'><reason>{reason}</reason></invite>"),
    )?;
    bob.expect_xml(&remote(from_room(
        room,
        "bob@b.test",
        "inv1",
        &format!(
            "<invite from='alice@a.test'><reason>{reason}</reason></invite><password>cauldronburn</password>"
        ),
    )))?;

    join_with_password(&mut bob, thirdwitch, "enter1", "cauldronburn")?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("member", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("member", "participant", Some(BOB)),
        &[],
    ))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("member", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&unavailable(
        thirdwitch,
        ALICE,
        &item("member", "none", Some(BOB)),
        &[],
    ))?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_owner_invites_local_users_who_enter_or_decline() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    available(&mut bob, "bob@b.test", "phone")?;
    available(&mut carol, "carol@a.test", "tablet")?;
    available(&mut alice, "alice@a.test", "desk")?;
    let cauldron = "cauldron@conference.a.test";
    let remote_owner = "cauldron@conference.a.test/thirdwitch";
    let secondwitch = "cauldron@conference.a.test/secondwitch";
    bob.send(&format!(
        "<presence to='{remote_owner}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        remote_owner,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110, 201],
    )))?;
    bob.expect_xml(&remote(subject(cauldron, BOB)))?;
    submit_to(
        &mut bob,
        cauldron,
        "create1",
        &[
            field(MEMBERSONLY, &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
        ],
    )?;
    bob.expect_xml(&remote(result_from(cauldron, BOB, "create1")))?;
    bob.expect_xml(&remote(notice_from(cauldron, BOB)))?;

    let invite = |to: &str| format!("<invite to='{to}'><continue thread='{THREAD}'/></invite>");
    invite_in(
        &mut bob,
        cauldron,
        "inv1",
        &(invite("carol@a.test") + &invite("alice@a.test")),
    )?;
    let received = format!(
        "<invite from='bob@b.test'><continue thread='{THREAD}'/></invite><password>cauldronburn</password>"
    );
    carol.expect_xml(&from_room(cauldron, "carol@a.test", "inv1", &received))?;
    alice.expect_xml(&from_room(cauldron, "alice@a.test", "inv1", &received))?;

    join_with_password(&mut carol, secondwitch, "enter1", "cauldronburn")?;
    carol.expect_xml(&presence(
        remote_owner,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        secondwitch,
        CAROL,
        &item("member", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(cauldron, CAROL))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("member", "participant", Some(CAROL)),
        &[],
    )))?;

    let busy = "Sorry, too busy right now.";
    decline_in(&mut alice, cauldron, "dec1", "bob@b.test", busy)?;
    bob.expect_xml(&remote(from_room(
        cauldron,
        "bob@b.test",
        "dec1",
        &format!("<decline from='alice@a.test'><reason>{busy}</reason></decline>"),
    )))?;

    depart(&mut carol, secondwitch, &mut [&mut bob])?;
    depart(&mut bob, remote_owner, &mut [])?;
    alice.close()?;
    bob.close()?;
    carol.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_who_spends_the_invitation_budget_in_two_rooms_is_refused_in_both() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    available(&mut carol, "carol@a.test", "tablet")?;
    let rooms = ["room@conference.a.test", "cauldron@conference.a.test"];
    for room in rooms {
        let occupant = format!("{room}/thirdwitch");
        bob.send(&format!(
            "<presence to='{occupant}'><x xmlns='{MUC}'/></presence>"
        ))?;
        bob.expect_xml(&remote(presence(
            &occupant,
            BOB,
            &item("owner", "moderator", Some(BOB)),
            &[110, 201],
        )))?;
        bob.expect_xml(&remote(subject(room, BOB)))?;
        submit_to(&mut bob, room, "create1", &[])?;
        bob.expect_xml(&remote(result_from(room, BOB, "create1")))?;
    }

    let sixteen = "<invite to='carol@a.test'/>".repeat(16);
    for room in rooms {
        invite_in(&mut bob, room, "inv1", &sixteen)?;
        for _ in 0..16 {
            carol.expect_xml(&from_room(
                room,
                "carol@a.test",
                "inv1",
                "<invite from='bob@b.test'/>",
            ))?;
        }
    }
    for room in rooms {
        invite_in(&mut bob, room, "inv2", &sixteen)?;
        assert_refusal(bob.receive()?, &remote(budget_refusal(room, BOB, "inv2")))?;
    }

    bob.close()?;
    carol.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn an_admin_outside_the_room_adds_a_local_and_a_remote_member_who_are_invited_and_enter()
-> TestResult {
    let mut pair = start_federated_muc(true)?;
    pair.a.create_account("dave", PASSWORD)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut dave = pair.a.connect("dave", PASSWORD, "cave")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    available(&mut dave, "dave@a.test", "cave")?;
    available(&mut bob, "bob@b.test", "phone")?;
    let dave_real = "dave@a.test/cave";
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let fourthwitch = "room@conference.a.test/fourthwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(MEMBERSONLY, &["1"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    let admin = "<item affiliation='admin' jid='carol@a.test'/>";
    affiliate_in(&mut alice, room, "admin1", admin)?;
    alice.expect_xml(&result_from(room, ALICE, "admin1"))?;

    affiliate_in(
        &mut carol,
        room,
        "member1",
        "<item affiliation='member' jid='dave@a.test'><reason>Invitation from the Bard.</reason></item><item affiliation='member' jid='bob@b.test'/>",
    )?;
    carol.expect_xml(&result_from(room, CAROL, "member1"))?;
    let invitation = |to: &str, invite: &str| {
        format!(
            "<message xmlns='{CLIENT}' from='{room}' to='{to}'><x xmlns='{MUC_USER}'>{invite}</x></message>"
        )
    };
    dave.expect_xml(&invitation(
        "dave@a.test",
        "<invite from='carol@a.test'><reason>Invitation from the Bard.</reason></invite>",
    ))?;
    bob.expect_xml(&remote(invitation(
        "bob@b.test",
        "<invite from='carol@a.test'/>",
    )))?;

    dave.send(&format!(
        "<presence to='{fourthwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    dave.expect_xml(&presence(
        firstwitch,
        dave_real,
        &item("owner", "moderator", None),
        &[],
    ))?;
    dave.expect_xml(&presence(
        fourthwitch,
        dave_real,
        &item("member", "participant", None),
        &[110],
    ))?;
    dave.expect_xml(&subject(room, dave_real))?;
    alice.expect_xml(&presence(
        fourthwitch,
        ALICE,
        &item("member", "participant", Some(dave_real)),
        &[],
    ))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    for (occupant, row) in [
        (firstwitch, item("owner", "moderator", None)),
        (fourthwitch, item("member", "participant", None)),
    ] {
        bob.expect_xml(&remote(presence(occupant, BOB, &row, &[])))?;
    }
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("member", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    let entered = |to, jid| presence(thirdwitch, to, &item("member", "participant", jid), &[]);
    alice.expect_xml(&entered(ALICE, Some(BOB)))?;
    dave.expect_xml(&entered(dave_real, None))?;

    depart(&mut bob, thirdwitch, &mut [&mut alice, &mut dave])?;
    depart(&mut dave, fourthwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    carol.close()?;
    dave.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn direct_invitations_cross_a_federation_link_unchanged_in_both_directions() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    available(&mut alice, "alice@a.test", "desk")?;
    available(&mut bob, "bob@b.test", "phone")?;
    let invitation = direct_invitation("darkcave@conference.a.test");
    let received = |from: &str, to: &str, id: &str| {
        remote(format!(
            "<message xmlns='{CLIENT}' from='{from}' to='{to}' id='{id}'>{invitation}</message>"
        ))
    };

    alice.send(&format!(
        "<message to='bob@b.test' id='direct1'>{invitation}</message>"
    ))?;
    bob.expect_xml(&received(ALICE, "bob@b.test", "direct1"))?;
    bob.send(&format!(
        "<message to='alice@a.test' id='direct2'>{invitation}</message>"
    ))?;
    alice.expect_xml(&received(BOB, "alice@a.test", "direct2"))?;

    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_member_registers_and_releases_a_nickname() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let oldhag = "room@conference.a.test/oldhag";

    affiliate_in(
        &mut alice,
        room,
        "member1",
        "<item affiliation='member' jid='bob@b.test'/>",
    )?;
    alice.expect_xml(&result_from(room, ALICE, "member1"))?;
    let granted = |jid| changed("member", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&presence(thirdwitch, ALICE, &granted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &granted(None), &[110])))?;

    ask_registration(&mut bob, room, "form1")?;
    bob.expect_xml(&remote(registration(room, BOB, "form1", None)))?;
    register(&mut bob, room, "register1", "oldhag")?;
    bob.expect_xml(&remote(result_from(room, BOB, "register1")))?;
    ask_registration(&mut bob, room, "registered1")?;
    bob.expect_xml(&remote(registration(
        room,
        BOB,
        "registered1",
        Some("oldhag"),
    )))?;
    carol.send(&format!(
        "<presence to='{oldhag}' id='taken1'><x xmlns='{MUC}'/></presence>"
    ))?;
    assert_refusal(carol.receive()?, &taken("taken1", oldhag, CAROL))?;

    unregister(&mut bob, room, "release1")?;
    bob.expect_xml(&remote(result_from(room, BOB, "release1")))?;
    ask_registration(&mut bob, room, "form2")?;
    bob.expect_xml(&remote(registration(room, BOB, "form2", None)))?;

    depart(&mut bob, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    for client in [&mut alice, &mut bob, &mut carol] {
        client.close()?;
    }
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_asks_for_a_membership_and_enters_after_a_local_owner_approves() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    available(&mut bob, "bob@b.test", "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("owner", "moderator", Some(ALICE)),
        &[110, 201],
    ))?;
    alice.expect_xml(&subject(room, ALICE))?;
    submit_to(&mut alice, room, "create1", &[field(MEMBERSONLY, &["1"])])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;

    ask_registration(&mut bob, room, "form1")?;
    bob.expect_xml(&remote(registration(room, BOB, "form1", None)))?;
    register(&mut bob, room, "register1", "thirdwitch")?;
    bob.expect_xml(&remote(result_from(room, BOB, "register1")))?;
    alice.expect_xml(&registration_approval_form(
        room,
        ALICE,
        "bob@b.test",
        "thirdwitch",
    ))?;
    decide_registration(
        &mut alice,
        room,
        "approve1",
        ["bob@b.test", "thirdwitch", "1"],
    )?;
    bob.expect_xml(&remote(approved_invitation(
        room,
        "bob@b.test",
        "alice@a.test",
    )))?;
    ask_reserved(&mut bob, room, "node1")?;
    bob.expect_xml(&remote(reserved(room, BOB, "node1", Some("thirdwitch"))))?;

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("member", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("member", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

/// A server for `c.test` that the test plays itself.
struct ScriptedServer {
    listener: RawS2sListener,
    config: Arc<rustls::ServerConfig>,
}

impl ScriptedServer {
    /// Also returns the stream on which `c.test` sends to the conference service.
    fn start(pair: &FederatedPair) -> TestResult<(RawS2sPeer, Self)> {
        let directory = tempfile::tempdir()?;
        let identity = pair.ca.server(directory.path(), "charlie", &["c.test"])?;
        let listener = RawS2sListener::bind()?;
        pair.dns
            .srv("c.test", &[(0, 0, listener.address()?.port(), "c.c.test")]);
        pair.dns.a("c.c.test", Ipv4Addr::LOCALHOST);
        let mut peer = RawS2sPeer::connect(pair.a.s2s_addresses()?[0], "c.test", SERVICE)?;
        peer.expect_starttls_features()?;
        let mut peer = peer.start_tls(peer::client_config(&pair.ca, Arc::clone(&identity))?)?;
        peer.expect_external_offered()?;
        peer.auth_external(Some("c.test"))?;
        peer.expect_sasl_success()?;
        let peer = peer.restart("c.test", SERVICE)?;
        let config = peer::server_config(&pair.ca, identity, SERVICE)?;
        Ok((peer, Self { listener, config }))
    }

    /// The stream on which the conference service sends to `c.test`, which it opens once it has a stanza to send.
    fn accept(self) -> TestResult<RawS2sPeer> {
        self.listener.accept("c.test", SERVICE, self.config, true)
    }
}

fn on_the_wire(xml: String) -> String {
    xml.replace(CLIENT, SERVER)
}

fn ask_to_enter_as_charlie(peer: &mut RawS2sPeer) -> TestResult {
    peer.send(&format!(
        "<presence from='{CHARLIE}' to='room@conference.a.test/secondwitch'><x xmlns='{MUC}'><history maxstanzas='0'/></x></presence>"
    ))
}

fn expect_charlie_entered(alice: &mut Client, replies: &mut RawS2sPeer) -> TestResult {
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    for expected in [
        presence(firstwitch, CHARLIE, &item("owner", "moderator", None), &[]),
        presence(
            secondwitch,
            CHARLIE,
            &item("none", "participant", None),
            &[110],
        ),
        subject(room, CHARLIE),
    ] {
        replies.receive()?.assert_xml(&on_the_wire(expected))?;
    }
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CHARLIE)),
        &[],
    ))
}

/// Alice, the stream on which Charlie's server sends, and the one on which it receives.
fn room_with_scripted_charlie(
    pair: &FederatedPair,
) -> TestResult<(Client, RawS2sPeer, RawS2sPeer)> {
    let room = "room@conference.a.test";
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    create(&mut alice, ALICE, "room@conference.a.test/firstwitch")?;
    submit_to(&mut alice, room, "create1", &[])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    let (mut peer, server) = ScriptedServer::start(pair)?;
    ask_to_enter_as_charlie(&mut peer)?;
    let mut replies = server.accept()?;
    expect_charlie_entered(&mut alice, &mut replies)?;
    Ok((alice, peer, replies))
}

fn answer_as_charlie_with_service_unavailable(peer: &mut RawS2sPeer, id: &str) -> TestResult {
    peer.send(&format!(
        "<message type='error' from='{CHARLIE}' to='room@conference.a.test/firstwitch' id='{id}'><error type='cancel'><service-unavailable xmlns='{STANZAS}'/></error></message>"
    ))
}

#[test]
fn remote_user_whose_server_answers_a_room_message_with_an_error_is_removed_and_joins_again()
-> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut peer, mut replies) = room_with_scripted_charlie(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";

    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='unheard'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "unheard"))?;
    replies
        .receive()?
        .assert_xml(&on_the_wire(groupchat(firstwitch, CHARLIE, "unheard")))?;
    answer_as_charlie_with_service_unavailable(&mut peer, "unheard")?;

    alice.expect_xml(&unavailable(
        secondwitch,
        ALICE,
        &item("none", "none", Some(CHARLIE)),
        &[333],
    ))?;
    replies.receive()?.assert_xml(&on_the_wire(unavailable(
        secondwitch,
        CHARLIE,
        &item("none", "none", None),
        &[110, 333],
    )))?;
    pair.a
        .wait_for_metric("lonewolf_muc_departures_total{reason=\"error_reply\"} 1")?;

    ask_to_enter_as_charlie(&mut peer)?;
    expect_charlie_entered(&mut alice, &mut replies)?;

    peer.close()?;
    replies.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_learns_of_a_refused_join_then_enters_and_stays_after_a_refused_presence()
-> TestResult {
    let mut pair = start_federated_muc(true)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    create(&mut alice, ALICE, firstwitch)?;
    submit_to(&mut alice, room, "create1", &[])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    let (mut peer, server) = ScriptedServer::start(&pair)?;
    let deep = format!("{}{}", "<a>".repeat(130), "</a>".repeat(130));
    let refusal = |kind: &str, condition: &str| {
        format!(
            "<presence xmlns='{SERVER}' type='error' id='refused' from='{secondwitch}' to='{CHARLIE}'>{}</presence>",
            super::stanza_error(kind, condition)
        )
    };
    let malformed = refusal("modify", "bad-request");
    let excessive = refusal("wait", "policy-violation");

    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{secondwitch}' id='refused'><x xmlns='{MUC}'/><error/></presence>"
    ))?;
    let mut replies = server.accept()?;
    assert_refusal(replies.receive()?, &malformed)?;
    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{secondwitch}' id='refused'><x xmlns='{MUC}'/>{deep}</presence>"
    ))?;
    assert_refusal(replies.receive()?, &excessive)?;

    ask_to_enter_as_charlie(&mut peer)?;
    expect_charlie_entered(&mut alice, &mut replies)?;

    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{secondwitch}' id='refused'><show>away</show><error/></presence>"
    ))?;
    assert_refusal(replies.receive()?, &malformed)?;
    peer.send(&format!(
        "<presence type='unavailable' from='{CHARLIE}' to='{secondwitch}' id='refused'>{deep}</presence>"
    ))?;
    assert_refusal(replies.receive()?, &excessive)?;
    peer.send(&format!(
        "<message type='groupchat' from='{CHARLIE}' to='{room}' id='still-here'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "still-here"))?;
    replies
        .receive()?
        .assert_xml(&on_the_wire(groupchat(secondwitch, CHARLIE, "still-here")))?;

    peer.close()?;
    replies.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_whose_server_answers_a_private_message_with_an_error_stays() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut peer, mut replies) = room_with_scripted_charlie(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";

    alice.send(&format!(
        "<message type='chat' to='{secondwitch}' id='blocked'><body>{BODY}</body></message>"
    ))?;
    replies.receive()?.assert_xml(&format!(
        "<message xmlns='{SERVER}' type='chat' id='blocked' from='{firstwitch}' to='{CHARLIE}'><body>{BODY}</body><x xmlns='{MUC_USER}'/></message>"
    ))?;
    answer_as_charlie_with_service_unavailable(&mut peer, "blocked")?;

    peer.send(&format!(
        "<message type='groupchat' from='{CHARLIE}' to='{room}' id='still-here'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "still-here"))?;
    replies
        .receive()?
        .assert_xml(&on_the_wire(groupchat(secondwitch, CHARLIE, "still-here")))?;

    peer.close()?;
    replies.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn stanzas_with_an_error_child_never_hide_an_occupant_from_another_server() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let fourthwitch = "room@conference.a.test/fourthwitch";
    let errors = [CLIENT, SERVER, "jabber:component:accept"]
        .map(|namespace| format!("<error xmlns='{namespace}'/>"));
    let refusal = |kind: &str, from: &str| {
        format!(
            "<{kind} xmlns='{CLIENT}' type='error' id='refused' from='{from}' to='{CAROL}'><error type='modify'><bad-request xmlns='{STANZAS}'/></error></{kind}>"
        )
    };
    create(&mut alice, ALICE, firstwitch)?;
    submit_to(&mut alice, room, "create1", &[])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;

    for error in &errors {
        carol.send(&format!(
            "<presence to='{secondwitch}' id='refused'><x xmlns='{MUC}'/>{error}</presence>"
        ))?;
        assert_refusal(carol.receive()?, &refusal("presence", secondwitch))?;
    }
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    bob.expect_xml(&remote(subject(room, BOB)))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    for (occupant, codes) in [
        (firstwitch, &[][..]),
        (thirdwitch, &[]),
        (secondwitch, &[110]),
    ] {
        let affiliation = if occupant == firstwitch {
            item("owner", "moderator", None)
        } else {
            item("none", "participant", None)
        };
        carol.expect_xml(&presence(occupant, CAROL, &affiliation, codes))?;
    }
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;

    for error in &errors {
        carol.send(&format!(
            "<presence to='{secondwitch}' id='refused'><show>away</show>{error}</presence>"
        ))?;
        assert_refusal(carol.receive()?, &refusal("presence", secondwitch))?;
        carol.send(&format!(
            "<presence to='{fourthwitch}' id='refused'>{error}</presence>"
        ))?;
        assert_refusal(carol.receive()?, &refusal("presence", fourthwitch))?;
        carol.send(&format!(
            "<message type='groupchat' to='{room}' id='refused'><body>{BODY}</body>{error}</message>"
        ))?;
        assert_refusal(carol.receive()?, &refusal("message", room))?;
        carol.send(&format!(
            "<message type='chat' to='{thirdwitch}' id='refused'><body>{BODY}</body>{error}</message>"
        ))?;
        assert_refusal(carol.receive()?, &refusal("message", thirdwitch))?;
    }
    carol.send(&format!(
        "<message type='groupchat' to='{room}' id='plain'><body>{BODY}</body></message>"
    ))?;
    carol.expect_xml(&groupchat(secondwitch, CAROL, "plain"))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "plain"))?;
    bob.expect_xml(&remote(groupchat(secondwitch, BOB, "plain")))?;

    bob.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &item("none", "none", None),
        &[110],
    )))?;
    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("owner", "moderator", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("none", "participant", None),
        &[110],
    )))?;
    expect_delayed(
        &mut bob,
        room,
        &remote(groupchat(secondwitch, BOB, "plain")),
    )?;
    bob.expect_xml(&remote(subject(room, BOB)))?;

    for (client, real, jid) in [(&mut alice, ALICE, Some(BOB)), (&mut carol, CAROL, None)] {
        client.expect_xml(&unavailable(
            thirdwitch,
            real,
            &item("none", "none", jid),
            &[],
        ))?;
        client.expect_xml(&presence(
            thirdwitch,
            real,
            &item("none", "participant", jid),
            &[],
        ))?;
    }

    depart(&mut carol, secondwitch, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    carol.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn subject_in_another_stanza_namespace_is_refused_before_it_reaches_another_server() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let refusal = |id: &str, kind: &str, condition: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='error' id='{id}' from='{room}' to='{CAROL}'>{}</message>",
            super::stanza_error(kind, condition)
        )
    };
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    for (occupant, affiliation, role, codes) in [
        (firstwitch, "owner", "moderator", &[][..]),
        (thirdwitch, "none", "participant", &[]),
        (secondwitch, "none", "participant", &[110]),
    ] {
        carol.expect_xml(&presence(
            occupant,
            CAROL,
            &item(affiliation, role, None),
            codes,
        ))?;
    }
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &item("none", "participant", None),
        &[],
    )))?;

    for namespace in [SERVER, "jabber:component:accept"] {
        carol.send(&format!(
            "<message type='groupchat' to='{room}' id='foreign'><subject xmlns='{namespace}'>{BODY}</subject></message>"
        ))?;
        assert_refusal(
            carol.receive()?,
            &refusal("foreign", "modify", "bad-request"),
        )?;
    }
    carol.send(&format!(
        "<message type='groupchat' to='{room}' id='plain'><subject>{BODY}</subject></message>"
    ))?;
    assert_refusal(carol.receive()?, &refusal("plain", "auth", "forbidden"))?;

    carol.send(&format!(
        "<message type='groupchat' to='{room}' id='after'><body>{BODY}</body></message>"
    ))?;
    carol.expect_xml(&groupchat(secondwitch, CAROL, "after"))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "after"))?;
    bob.expect_xml(&remote(groupchat(secondwitch, BOB, "after")))?;

    depart(&mut carol, secondwitch, &mut [&mut alice, &mut bob])?;
    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    carol.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_participant_cannot_change_the_subject_from_any_stanza_namespace() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut peer, mut replies) = room_with_scripted_charlie(&pair)?;
    let room = "room@conference.a.test";
    let secondwitch = "room@conference.a.test/secondwitch";

    for (namespace, kind, condition) in [
        (SERVER, "auth", "forbidden"),
        (CLIENT, "auth", "forbidden"),
        ("jabber:component:accept", "modify", "bad-request"),
    ] {
        peer.send(&format!(
            "<message type='groupchat' from='{CHARLIE}' to='{room}' id='subject'><subject xmlns='{namespace}'>{BODY}</subject></message>"
        ))?;
        assert_refusal(
            replies.receive()?,
            &on_the_wire(format!(
                "<message xmlns='{CLIENT}' type='error' id='subject' from='{room}' to='{CHARLIE}'>{}</message>",
                super::stanza_error(kind, condition)
            )),
        )?;
    }
    peer.send(&format!(
        "<message type='groupchat' from='{CHARLIE}' to='{room}' id='after'><body xmlns='{CLIENT}'>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "after"))?;
    replies
        .receive()?
        .assert_xml(&on_the_wire(groupchat(secondwitch, CHARLIE, "after")))?;

    peer.close()?;
    replies.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

/// The most namespaces that a client may declare in a stanza.
const CLIENT_DECLARATIONS: usize = 54;

fn away(declared: usize) -> String {
    format!("<show{}>away</show>", declarations(declared))
}

/// All that a client may declare on an element `name`, around one that leaves the namespace of the stanza by its prefix.
fn around_a_prefixed_element(name: &str) -> String {
    format!(
        "<{name}{}>Fire Burn<p1:b/></{name}>",
        declarations(CLIENT_DECLARATIONS)
    )
}

#[test]
fn presence_at_the_declaration_limit_reaches_a_second_server_and_one_past_it_is_refused()
-> TestResult {
    let mut pair = start_federated_muc(true)?;
    pair.b.create_account("hecate", PASSWORD)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let oldhag = "room@conference.a.test/oldhag";
    let hecate_jid = "hecate@b.test/laptop";
    let hecatewitch = "room@conference.a.test/hecate";
    submit_to(&mut alice, room, "config1", &[field(WHOIS, &["anyone"])])?;
    alice.expect_xml(&result_from(room, ALICE, "config1"))?;
    alice.expect_xml(&status_notice_from(room, ALICE, &[172]))?;
    bob.expect_xml(&remote(status_notice_from(room, BOB, &[172])))?;

    let (mut peer, server) = ScriptedServer::start(&pair)?;
    // Another server can send one declaration more than a client, which takes this copy to its limit.
    let at_limit = away(CLIENT_DECLARATIONS + 1);
    let past_limit = away(CLIENT_DECLARATIONS + 2);
    let history = format!("<x xmlns='{MUC}'><history maxstanzas='0'/></x>");
    let no_echo = format!("<x xmlns='{MUC}'/>");
    let refusal = |occupant: &str| {
        on_the_wire(super::presence_refusal(
            "refused",
            occupant,
            CHARLIE,
            &super::stanza_error("modify", "not-acceptable"),
        ))
    };
    let charlie = item("none", "participant", Some(CHARLIE));

    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{secondwitch}' id='refused'>{history}{past_limit}</presence>"
    ))?;
    let mut replies = server.accept()?;
    assert_refusal(replies.receive()?, &refusal(secondwitch))?;
    peer.send(&format!(
        "<message type='groupchat' from='{CHARLIE}' to='{room}' id='refused'><body>{BODY}</body></message>"
    ))?;
    assert_refusal(
        replies.receive()?,
        &format!(
            "<message xmlns='{SERVER}' type='error' id='refused' from='{room}' to='{CHARLIE}'>{}</message>",
            super::stanza_error("modify", "not-acceptable")
        ),
    )?;

    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{secondwitch}'>{history}{at_limit}</presence>"
    ))?;
    for expected in [
        presence(
            firstwitch,
            CHARLIE,
            &item("owner", "moderator", Some(ALICE)),
            &[],
        ),
        presence(
            thirdwitch,
            CHARLIE,
            &item("none", "participant", Some(BOB)),
            &[],
        ),
        with_show(secondwitch, CHARLIE, "away", &charlie, &[100, 110]),
        subject(room, CHARLIE),
    ] {
        replies.receive()?.assert_xml(&on_the_wire(expected))?;
    }
    bob.expect_xml(&remote(with_show(secondwitch, BOB, "away", &charlie, &[])))?;
    alice.expect_xml(&with_show(secondwitch, ALICE, "away", &charlie, &[]))?;

    for occupant in [secondwitch, oldhag] {
        peer.send(&format!(
            "<presence from='{CHARLIE}' to='{occupant}' id='refused'>{past_limit}</presence>"
        ))?;
        assert_refusal(
            replies.receive()?,
            &refusal(occupant).replacen(&no_echo, "", 1),
        )?;
    }
    peer.send(&format!(
        "<message type='groupchat' from='{CHARLIE}' to='{room}' id='same-nick'><body>{BODY}</body></message>"
    ))?;
    replies
        .receive()?
        .assert_xml(&on_the_wire(groupchat(secondwitch, CHARLIE, "same-nick")))?;
    bob.expect_xml(&remote(groupchat(secondwitch, BOB, "same-nick")))?;
    alice.expect_xml(&groupchat(secondwitch, ALICE, "same-nick"))?;

    let levels: String = (0..CLIENT_DECLARATIONS)
        .map(|level| format!("<a xmlns='urn:test:{}'>", level % 2))
        .collect();
    for content in [
        format!(
            "<crowd xmlns='urn:test:crowd'{}/>",
            declarations(CLIENT_DECLARATIONS - 1)
        ),
        levels + &"</a>".repeat(CLIENT_DECLARATIONS),
        at_limit.clone(),
    ] {
        peer.send(&format!(
            "<presence from='{CHARLIE}' to='{secondwitch}'>{content}</presence>"
        ))?;
        let carrying = |to: &str, codes: &[u16]| {
            presence(secondwitch, to, &charlie, codes).replacen("<x ", &format!("{content}<x "), 1)
        };
        replies
            .receive()?
            .assert_xml(&on_the_wire(carrying(CHARLIE, &[110])))?;
        bob.expect_xml(&remote(carrying(BOB, &[])))?;
        alice.expect_xml(&carrying(ALICE, &[]))?;
    }

    peer.send(&format!(
        "<presence from='{CHARLIE}' to='{oldhag}'>{at_limit}</presence>"
    ))?;
    let renamed = renamed_item("none", "participant", Some(CHARLIE), "oldhag");
    for expected in [
        unavailable(secondwitch, CHARLIE, &renamed, &[303, 110]),
        with_show(oldhag, CHARLIE, "away", &charlie, &[110]),
    ] {
        replies.receive()?.assert_xml(&on_the_wire(expected))?;
    }
    bob.expect_xml(&remote(unavailable(secondwitch, BOB, &renamed, &[303])))?;
    bob.expect_xml(&remote(with_show(oldhag, BOB, "away", &charlie, &[])))?;
    alice.expect_xml(&unavailable(secondwitch, ALICE, &renamed, &[303]))?;
    alice.expect_xml(&with_show(oldhag, ALICE, "away", &charlie, &[]))?;

    let mut hecate = pair.b.connect("hecate", PASSWORD, "laptop")?;
    hecate.send(&format!(
        "<presence to='{hecatewitch}'>{history}</presence>"
    ))?;
    let newcomer = item("none", "participant", Some(hecate_jid));
    for expected in [
        presence(
            firstwitch,
            hecate_jid,
            &item("owner", "moderator", Some(ALICE)),
            &[],
        ),
        presence(
            thirdwitch,
            hecate_jid,
            &item("none", "participant", Some(BOB)),
            &[],
        ),
        with_show(oldhag, hecate_jid, "away", &charlie, &[]),
        presence(hecatewitch, hecate_jid, &newcomer, &[100, 110]),
        subject(room, hecate_jid),
    ] {
        hecate.expect_xml(&remote(expected))?;
    }
    replies
        .receive()?
        .assert_xml(&on_the_wire(presence(hecatewitch, CHARLIE, &newcomer, &[])))?;
    bob.expect_xml(&remote(presence(hecatewitch, BOB, &newcomer, &[])))?;
    alice.expect_xml(&presence(hecatewitch, ALICE, &newcomer, &[]))?;

    peer.send(&format!(
        "<presence type='unavailable' from='{CHARLIE}' to='{oldhag}'><status>Au revoir</status>{past_limit}</presence>"
    ))?;
    let gone = item("none", "none", Some(CHARLIE));
    let left = |to: &str, codes: &[u16]| {
        unavailable(oldhag, to, &gone, codes).replacen("<x ", "<status>Au revoir</status><x ", 1)
    };
    replies
        .receive()?
        .assert_xml(&on_the_wire(left(CHARLIE, &[110])))?;
    bob.expect_xml(&remote(left(BOB, &[])))?;
    hecate.expect_xml(&remote(left(hecate_jid, &[])))?;
    alice.expect_xml(&left(ALICE, &[]))?;

    depart(&mut hecate, hecatewitch, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    peer.close()?;
    replies.close()?;
    hecate.close()?;
    bob.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn every_declaration_that_a_client_may_send_in_presence_reaches_another_server() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let content = away(CLIENT_DECLARATIONS);
    let participant = item("none", "participant", None);

    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/>{content}</presence>"
    ))?;
    for expected in [
        presence(firstwitch, CAROL, &item("owner", "moderator", None), &[]),
        presence(thirdwitch, CAROL, &participant, &[]),
        with_show(secondwitch, CAROL, "away", &participant, &[110]),
        subject(room, CAROL),
    ] {
        carol.expect_xml(&expected)?;
    }
    bob.expect_xml(&remote(with_show(
        secondwitch,
        BOB,
        "away",
        &participant,
        &[],
    )))?;
    alice.expect_xml(&with_show(
        secondwitch,
        ALICE,
        "away",
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;

    let status = around_a_prefixed_element("status");
    carol.send(&format!("<presence to='{secondwitch}'>{status}</presence>"))?;
    let carrying = |to: &str, jid: Option<&str>, codes: &[u16]| {
        presence(secondwitch, to, &item("none", "participant", jid), codes).replacen(
            "<x ",
            &format!("{status}<x "),
            1,
        )
    };
    carol.expect_xml(&carrying(CAROL, None, &[110]))?;
    bob.expect_xml(&remote(carrying(BOB, None, &[])))?;
    alice.expect_xml(&carrying(ALICE, Some(CAROL), &[]))?;

    depart(&mut carol, secondwitch, &mut [&mut alice, &mut bob])?;
    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

/// Nests 11 elements with an attribute in the stream's namespace, each at another position, so that a copy declares 11
/// more namespaces than the `declared` ones.
fn with_stream_attributes(declared: usize) -> String {
    let nested: String = (0..11)
        .map(|level| {
            let plain: String = (0..level).map(|index| format!(" a{index}=''")).collect();
            format!("<a{plain} stream:a=''>")
        })
        .collect();
    format!(
        "<crowd xmlns='urn:test:crowd'{}>{nested}{}</crowd>",
        declarations(declared - 1),
        "</a>".repeat(11)
    )
}

#[test]
fn messages_at_the_declaration_limit_reach_every_server_and_one_past_it_is_refused() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    pair.b.create_account("hecate", PASSWORD)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut hecate = pair.b.connect("hecate", PASSWORD, "laptop")?;
    available(&mut hecate, "hecate@b.test", "laptop")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let hecate_jid = "hecate@b.test/laptop";
    let hecatewitch = "room@conference.a.test/hecate";
    let participant = item("none", "participant", None);
    submit_to(
        &mut alice,
        room,
        "config1",
        &[field("muc#roomconfig_changesubject", &["1"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "config1"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    bob.expect_xml(&remote(notice_from(room, BOB)))?;

    let (mut peer, server) = ScriptedServer::start(&pair)?;
    ask_to_enter_as_charlie(&mut peer)?;
    let mut replies = server.accept()?;
    for expected in [
        presence(firstwitch, CHARLIE, &item("owner", "moderator", None), &[]),
        presence(thirdwitch, CHARLIE, &participant, &[]),
        presence(secondwitch, CHARLIE, &participant, &[110]),
        subject(room, CHARLIE),
    ] {
        replies.receive()?.assert_xml(&on_the_wire(expected))?;
    }
    bob.expect_xml(&remote(presence(secondwitch, BOB, &participant, &[])))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &item("none", "participant", Some(CHARLIE)),
        &[],
    ))?;

    let crowd = |declared: usize| {
        format!(
            "<crowd xmlns='urn:test:crowd'{}/>",
            declarations(declared - 1)
        )
    };
    let body = |extension: &str| format!("<body>{BODY}</body>{extension}");
    let topic = |extension: &str| format!("<subject>Fire Burn{extension}</subject>");
    let at_limit = crowd(CLIENT_DECLARATIONS);
    let past_limit = crowd(CLIENT_DECLARATIONS + 1);
    // The copy of a message with these is at the limit. The copy of a subject declares one more.
    let with_attributes = with_stream_attributes(45);
    let past_limit_with_attributes = with_stream_attributes(46);
    let message = |from: &str, to: &str, id: &str, content: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='{id}' from='{from}' to='{to}'>{content}</message>"
        )
    };
    let refusal = |to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='error' id='over' from='{room}' to='{to}'>{}</message>",
            super::stanza_error("modify", "policy-violation")
        )
    };

    for content in [body(&past_limit), topic(&past_limit)] {
        peer.send(&format!(
            "<message type='groupchat' from='{CHARLIE}' to='{room}' id='over'>{content}</message>"
        ))?;
        assert_refusal(replies.receive()?, &on_the_wire(refusal(CHARLIE)))?;
    }
    for content in [body(&past_limit_with_attributes), topic(&with_attributes)] {
        alice.send(&format!(
            "<message type='groupchat' to='{room}' id='over'>{content}</message>"
        ))?;
        assert_refusal(alice.receive()?, &refusal(ALICE))?;
    }

    let local_body = around_a_prefixed_element("body");
    let local_topic = around_a_prefixed_element("subject");
    for (content, local) in [
        (body(&at_limit), &local_body),
        (topic(&at_limit), &local_topic),
    ] {
        peer.send(&format!(
            "<message type='groupchat' from='{CHARLIE}' to='{room}' id='remote'>{content}</message>"
        ))?;
        replies.receive()?.assert_xml(&on_the_wire(message(
            secondwitch,
            CHARLIE,
            "remote",
            &content,
        )))?;
        bob.expect_xml(&remote(message(secondwitch, BOB, "remote", &content)))?;
        alice.expect_xml(&message(secondwitch, ALICE, "remote", &content))?;

        alice.send(&format!(
            "<message type='groupchat' to='{room}' id='local'>{local}</message>"
        ))?;
        replies
            .receive()?
            .assert_xml(&on_the_wire(message(firstwitch, CHARLIE, "local", local)))?;
        bob.expect_xml(&remote(message(firstwitch, BOB, "local", local)))?;
        alice.expect_xml(&message(firstwitch, ALICE, "local", local))?;
    }
    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='attributes'>{}</message>",
        body(&with_attributes)
    ))?;
    for reflected in [replies.receive()?, bob.receive()?, alice.receive()?] {
        assert_eq!(reflected.attribute("id"), Some("attributes"));
        reflected.child("urn:test:crowd", "crowd")?;
    }

    alice.send(&format!(
        "<message type='chat' to='{thirdwitch}' id='private'>{}</message>",
        body(&at_limit)
    ))?;
    bob.expect_xml(&remote(format!(
        "<message xmlns='{CLIENT}' type='chat' id='private' from='{firstwitch}' to='{BOB}'>{}<x xmlns='{MUC_USER}'/></message>",
        body(&at_limit)
    )))?;
    alice.send(&format!(
        "<message to='{room}' id='invite'><x xmlns='{MUC_USER}'><invite to='hecate@b.test'/></x>{at_limit}</message>"
    ))?;
    hecate.expect_xml(&remote(from_room(
        room,
        "hecate@b.test",
        "invite",
        "<invite from='alice@a.test'/>",
    )))?;

    hecate.send(&format!(
        "<presence to='{hecatewitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    for expected in [
        presence(
            firstwitch,
            hecate_jid,
            &item("owner", "moderator", None),
            &[],
        ),
        presence(thirdwitch, hecate_jid, &participant, &[]),
        presence(secondwitch, hecate_jid, &participant, &[]),
        presence(hecatewitch, hecate_jid, &participant, &[110]),
    ] {
        hecate.expect_xml(&remote(expected))?;
    }
    for (from, id, content) in [
        (secondwitch, "remote", &body(&at_limit)),
        (firstwitch, "local", &local_body),
    ] {
        let kept = message(from, hecate_jid, id, content);
        expect_delayed(&mut hecate, room, &remote(kept))?;
    }
    let kept = hecate.receive()?;
    assert_eq!(kept.attribute("id"), Some("attributes"));
    kept.child("urn:test:crowd", "crowd")?;
    expect_delayed(
        &mut hecate,
        room,
        &remote(stored_subject(firstwitch, hecate_jid, &local_topic)),
    )?;
    replies.receive()?.assert_xml(&on_the_wire(presence(
        hecatewitch,
        CHARLIE,
        &participant,
        &[],
    )))?;
    bob.expect_xml(&remote(presence(hecatewitch, BOB, &participant, &[])))?;
    alice.expect_xml(&presence(
        hecatewitch,
        ALICE,
        &item("none", "participant", Some(hecate_jid)),
        &[],
    ))?;

    peer.send(&format!(
        "<presence type='unavailable' from='{CHARLIE}' to='{secondwitch}'/>"
    ))?;
    replies.receive()?.assert_xml(&on_the_wire(unavailable(
        secondwitch,
        CHARLIE,
        &item("none", "none", None),
        &[110],
    )))?;
    for client in [&mut hecate, &mut bob, &mut alice] {
        super::assert_departure(&client.receive()?, secondwitch);
    }
    depart(&mut hecate, hecatewitch, &mut [&mut alice, &mut bob])?;
    depart(&mut bob, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    peer.close()?;
    replies.close()?;
    hecate.close()?;
    bob.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_gets_its_own_shutdown_notice_before_the_link_closes() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut peer, mut replies) = room_with_scripted_charlie(&pair)?;
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";

    std::thread::scope(|scope| -> TestResult {
        let stopped = scope.spawn(|| pair.a.stop().map_err(|error| error.to_string()));
        replies.receive()?.assert_xml(&on_the_wire(unavailable(
            secondwitch,
            CHARLIE,
            &item("none", "none", None),
            &[110, 332],
        )))?;
        replies.answer_close()?;
        alice.expect_xml(&unavailable(
            firstwitch,
            ALICE,
            &item("owner", "none", Some(ALICE)),
            &[110, 332],
        ))?;
        alice.expect_stream_error("system-shutdown")?;
        peer.expect_stream_error("system-shutdown")?;
        stopped.join().map_err(|_| "shutdown thread panicked")??;
        Ok(())
    })?;
    pair.stop()?;
    Ok(())
}

fn say_in(client: &mut Client, room: &str, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{room}' id='{id}'><body>{BODY}</body></message>"
    ))
}

fn carol_enters_after_charlie(pair: &FederatedPair, alice: &mut Client) -> TestResult<Client> {
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    carol.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    let mut occupants = [carol.receive()?, carol.receive()?];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    occupants[1].assert_xml(&presence(
        secondwitch,
        CAROL,
        &item("none", "participant", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    Ok(carol)
}

/// Reads the room's copy of Alice's message `id`, and returns whether Charlie's removal came before it.
fn removed_before(client: &mut Client, to: &str, jid: Option<&str>, id: &str) -> TestResult<bool> {
    let secondwitch = "room@conference.a.test/secondwitch";
    let mut stanza = client.receive()?;
    let removed = stanza.name == "presence";
    if removed {
        stanza.assert_xml(&unavailable(
            secondwitch,
            to,
            &item("none", "none", jid),
            &[333],
        ))?;
        stanza = client.receive()?;
    }
    stanza.assert_xml(&groupchat("room@conference.a.test/firstwitch", to, id))?;
    Ok(removed)
}

#[test]
fn remote_user_whose_server_vanishes_is_removed_and_joins_again_when_it_returns() -> TestResult {
    let mut pair = start_federated_muc_with(PairOptions {
        a_certificate_names: vec![SERVICE.into()],
        limits: "failure_backoff_initial_secs = 1".into(),
        ..workflow_options()
    })?;
    let (mut alice, peer, replies) = room_with_scripted_charlie(&pair)?;
    let mut carol = carol_enters_after_charlie(&pair, &mut alice)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    drop(peer);
    drop(replies);
    for index in 0.. {
        assert!(index < 64, "Charlie stayed after {index} messages");
        let id = format!("lost{index}");
        say_in(&mut alice, room, &id)?;
        let removed = removed_before(&mut alice, ALICE, Some(CHARLIE), &id)?;
        assert_eq!(removed_before(&mut carol, CAROL, None, &id)?, removed);
        if removed {
            break;
        }
    }
    pair.a
        .wait_for_metric("lonewolf_muc_departures_total{reason=\"undeliverable\"} 1")?;
    say_in(&mut carol, room, "still-here")?;
    carol.expect_xml(&groupchat(thirdwitch, CAROL, "still-here"))?;
    alice.expect_xml(&groupchat(thirdwitch, ALICE, "still-here"))?;

    let (mut peer, server) = ScriptedServer::start(&pair)?;
    let mut back = String::new();
    for attempt in 0.. {
        assert!(
            attempt < 50,
            "Charlie could not join again in {attempt} attempts"
        );
        if attempt > 0 {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        ask_to_enter_as_charlie(&mut peer)?;
        alice.expect_xml(&presence(
            secondwitch,
            ALICE,
            &item("none", "participant", Some(CHARLIE)),
            &[],
        ))?;
        carol.expect_xml(&presence(
            secondwitch,
            CAROL,
            &item("none", "participant", None),
            &[],
        ))?;
        back = format!("back{attempt}");
        say_in(&mut alice, room, &back)?;
        let removed = removed_before(&mut alice, ALICE, Some(CHARLIE), &back)?;
        assert_eq!(removed_before(&mut carol, CAROL, None, &back)?, removed);
        if !removed {
            break;
        }
    }
    let mut replies = server.accept()?;
    let mut occupants = [replies.receive()?, replies.receive()?];
    occupants.sort_by(|left, right| left.attribute("from").cmp(&right.attribute("from")));
    occupants[0].assert_xml(&on_the_wire(presence(
        firstwitch,
        CHARLIE,
        &item("owner", "moderator", None),
        &[],
    )))?;
    occupants[1].assert_xml(&on_the_wire(presence(
        thirdwitch,
        CHARLIE,
        &item("none", "participant", None),
        &[],
    )))?;
    for expected in [
        presence(
            secondwitch,
            CHARLIE,
            &item("none", "participant", None),
            &[110],
        ),
        subject(room, CHARLIE),
        groupchat(firstwitch, CHARLIE, &back),
    ] {
        replies.receive()?.assert_xml(&on_the_wire(expected))?;
    }

    peer.close()?;
    replies.close()?;
    depart(&mut carol, thirdwitch, &mut [&mut alice])?;
    carol.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn every_remote_user_of_a_vanished_server_is_removed_once() -> TestResult {
    const DANA: &str = "dana@c.test/laptop";
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut peer, replies) = room_with_scripted_charlie(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let fourthwitch = "room@conference.a.test/fourthwitch";
    peer.send(&format!(
        "<presence from='{DANA}' to='{fourthwitch}'><x xmlns='{MUC}'><history maxstanzas='0'/></x></presence>"
    ))?;
    alice.expect_xml(&presence(
        fourthwitch,
        ALICE,
        &item("none", "participant", Some(DANA)),
        &[],
    ))?;

    drop(peer);
    drop(replies);
    let mut removed = Vec::new();
    for index in 0.. {
        assert!(index < 64, "{removed:?} left after {index} messages");
        let id = format!("lost{index}");
        say_in(&mut alice, room, &id)?;
        let mut stanza = alice.receive()?;
        while stanza.name == "presence" {
            let from = stanza.attribute("from").unwrap_or_default().to_owned();
            let real = match from.as_str() {
                occupant if occupant == secondwitch => CHARLIE,
                occupant if occupant == fourthwitch => DANA,
                _ => return Err(format!("unexpected presence {stanza:?}").into()),
            };
            assert!(!removed.contains(&from), "{from} left twice");
            stanza.assert_xml(&unavailable(
                &from,
                ALICE,
                &item("none", "none", Some(real)),
                &[333],
            ))?;
            removed.push(from);
            stanza = alice.receive()?;
        }
        stanza.assert_xml(&groupchat(firstwitch, ALICE, &id))?;
        if removed.len() == 2 {
            break;
        }
    }
    say_in(&mut alice, room, "alone")?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "alone"))?;
    pair.a
        .wait_for_metric("lonewolf_muc_departures_total{reason=\"undeliverable\"} 2")?;

    alice.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_server_that_stops_reading_does_not_hold_up_local_occupants() -> TestResult {
    const BUSY: &str = "lonewolf_router_service_stanzas_total{outcome=\"busy\"}";
    const CHECK_EVERY: usize = 8;
    const LIMIT: usize = 512;
    let mut pair = start_federated_muc_with(PairOptions {
        a_certificate_names: vec![SERVICE.into()],
        limits: "max_queued_stanzas_per_link = 16".into(),
        a_extra_toml: "[hosts.\"a.test\".muc]\nmax_message_bytes = 65_536\n[limits.c2s.profiles.default]\nincoming_stanzas_per_connection = { per_second = 1_000_000, burst = 1_000_000 }\nincoming_xml_per_connection = { bytes_per_second = 1_073_741_824, burst_bytes = 1_073_741_824 }".into(),
        ..workflow_options()
    })?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    create(&mut alice, ALICE, firstwitch)?;
    submit_to(&mut alice, room, "create1", &[])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    let (mut peer, server) = ScriptedServer::start(&pair)?;
    // A smaller buffer makes the reads of the negotiation below wait on TCP retransmission timers.
    server.listener.set_receive_buffer_size(65_536)?;
    ask_to_enter_as_charlie(&mut peer)?;
    let mut replies = server.accept()?;
    expect_charlie_entered(&mut alice, &mut replies)?;
    let mut carol = carol_enters_after_charlie(&pair, &mut alice)?;

    let padding = "x".repeat(32_768);
    let reflected = |index: usize, to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='flood{index}' from='{firstwitch}' to='{to}'><body>{padding}</body></message>"
        )
    };
    let flood = |index: usize, alice: &mut Client, carol: &mut Client| -> TestResult {
        alice.send(&format!(
            "<message type='groupchat' to='{room}' id='flood{index}'><body>{padding}</body></message>"
        ))?;
        alice.expect_xml(&reflected(index, ALICE))?;
        carol.expect_xml(&reflected(index, CAROL))
    };
    let mut sent = 0;
    while sent < LIMIT && (sent % CHECK_EVERY != 0 || pair.a.metric_value(BUSY)? == 0) {
        flood(sent, &mut alice, &mut carol)?;
        sent += 1;
    }
    assert!(
        pair.a.metric_value(BUSY)? > 0,
        "{sent} messages never filled the link to the remote server"
    );
    for index in sent..sent + CHECK_EVERY {
        flood(index, &mut alice, &mut carol)?;
    }
    say_in(&mut carol, room, "still-here")?;
    carol.expect_xml(&groupchat(thirdwitch, CAROL, "still-here"))?;
    alice.expect_xml(&groupchat(thirdwitch, ALICE, "still-here"))?;

    depart(&mut carol, thirdwitch, &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    drop(peer);
    drop(replies);
    carol.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}

const DIAG_BUSY: &str = "lonewolf_router_service_stanzas_total{outcome=\"busy\"}";
const DIAG_STALL: Duration = Duration::from_secs(2);
const DIAG_AFTER_KICK: Duration = Duration::from_secs(3);
const DIAG_READ_TIMEOUT: Duration = Duration::from_secs(30);
const DIAG_SAMPLES: usize = 2;
const DIAG_EXTRA_AFTER_BUSY: usize = 8;
const DIAG_FULL_LOG_LINES: usize = 4_000;
const DIAG_CHECK_METRICS: [&str; 5] = [
    "lonewolf_s2s_outbound_queued",
    "lonewolf_s2s_sent_bytes_total",
    "lonewolf_s2s_dropped_stanzas_total",
    "lonewolf_stanza_pool_heap_allocations",
    "lonewolf_router_service_stanzas_total",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DiagRemote {
    Absent,
    Stalled,
    Reading,
}

struct DiagPlan {
    name: &'static str,
    remote: DiagRemote,
    body_bytes: usize,
    limit: usize,
    until_busy: bool,
    check_every: Option<usize>,
}

struct Diag {
    name: String,
    started: Instant,
    pid: u32,
    metrics: SocketAddr,
    log_path: PathBuf,
    stall_log_lines: usize,
    samples_dir: tempfile::TempDir,
    ports: PlMutex<Vec<(u16, &'static str)>>,
    current: PlMutex<Option<(String, Instant)>>,
    kicker: PlMutex<Option<Client>>,
    finished: AtomicBool,
    stalls: AtomicUsize,
    samples: AtomicUsize,
    kicks: AtomicUsize,
    delivered: AtomicUsize,
    slowest: PlMutex<(Duration, String)>,
}

/// Raises its flag when dropped, so that helper threads stop even when the scenario fails or panics.
struct RaiseOnDrop<'a>(&'a AtomicBool);

impl Drop for RaiseOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Diag {
    fn new(
        name: String,
        stall_log_lines: usize,
        server: &crate::support::C2sSuite,
    ) -> TestResult<Self> {
        let metrics = server.metrics_address();
        Ok(Self {
            name,
            started: Instant::now(),
            pid: server.pid(),
            metrics,
            log_path: server.fixture_path().join("server.log"),
            stall_log_lines,
            samples_dir: tempfile::tempdir()?,
            ports: PlMutex::new(vec![
                (server.address.port(), "a.test c2s listener"),
                (server.s2s_addresses()?[0].port(), "a.test s2s listener"),
                (metrics.port(), "a.test metrics"),
            ]),
            current: PlMutex::new(None),
            kicker: PlMutex::new(None),
            finished: AtomicBool::new(false),
            stalls: AtomicUsize::new(0),
            samples: AtomicUsize::new(0),
            kicks: AtomicUsize::new(0),
            delivered: AtomicUsize::new(0),
            slowest: PlMutex::new((Duration::ZERO, String::new())),
        })
    }

    fn log(&self, message: std::fmt::Arguments<'_>) {
        eprintln!(
            "[diag:{}] +{:.1}ms {message}",
            self.name,
            diag_ms(self.started.elapsed())
        );
    }

    fn block(&self, title: &str, text: &str) {
        let mut out = String::with_capacity(text.len() * 2 + 128);
        let _ = writeln!(
            out,
            "[diag:{}] +{:.1}ms >> {title}",
            self.name,
            diag_ms(self.started.elapsed())
        );
        for line in text.lines() {
            let _ = writeln!(out, "[diag:{}] | {line}", self.name);
        }
        eprint!("{out}");
    }

    fn note_port(&self, port: u16, role: &'static str) {
        self.ports.lock().push((port, role));
    }

    fn step<T>(
        &self,
        label: impl Into<String>,
        op: impl FnOnce() -> TestResult<T>,
    ) -> TestResult<(T, Duration)> {
        let label = label.into();
        let begun = Instant::now();
        *self.current.lock() = Some((label.clone(), begun));
        let result = op();
        let took = begun.elapsed();
        *self.current.lock() = None;
        {
            let mut slowest = self.slowest.lock();
            if took > slowest.0 {
                *slowest = (took, label.clone());
            }
        }
        if took >= DIAG_STALL {
            self.stalls.fetch_add(1, Ordering::Relaxed);
            self.log(format_args!(
                "SLOW step '{label}' ended after {:.1}ms ok={}",
                diag_ms(took),
                result.is_ok()
            ));
        }
        match result {
            Ok(value) => Ok((value, took)),
            Err(error) => {
                self.log(format_args!(
                    "FAILED step '{label}' after {:.1}ms: {error:?}",
                    diag_ms(took)
                ));
                Err(error)
            }
        }
    }

    fn watch(&self) {
        let mut reported = None;
        let mut kicked = None;
        let mut followed = None;
        while !self.finished.load(Ordering::Acquire) {
            thread::sleep(Duration::from_millis(100));
            let Some((label, since)) = self.current.lock().clone() else {
                continue;
            };
            let waited = since.elapsed();
            if waited >= DIAG_STALL && reported != Some(since) {
                reported = Some(since);
                self.report(
                    &format!("STALL in step '{label}' after {:.1}ms", diag_ms(waited)),
                    true,
                );
                if self.current.lock().as_ref().map(|(_, at)| *at) == Some(since) {
                    let targets: &[&str] = if label.starts_with("alice") {
                        &[ALICE]
                    } else if label.starts_with("carol") {
                        &[CAROL]
                    } else {
                        &[ALICE, CAROL]
                    };
                    self.kick(targets, "stall");
                    kicked = Some((since, Instant::now()));
                }
            } else if let Some((stalled, at)) = kicked
                && stalled == since
                && followed != Some(since)
                && at.elapsed() >= DIAG_AFTER_KICK
            {
                followed = Some(since);
                self.report(
                    &format!(
                        "STILL STALLED in step '{label}' after {:.1}ms, {:.1}ms after the kick",
                        diag_ms(waited),
                        diag_ms(at.elapsed())
                    ),
                    false,
                );
            }
        }
    }

    /// Sends dave's chat message to each target, which starts a new write on the target's socket in the server.
    fn kick(&self, targets: &[&str], reason: &str) {
        let mut kicker = self.kicker.lock();
        let Some(dave) = kicker.as_mut() else {
            self.log(format_args!("KICK skipped: no kicker connection"));
            return;
        };
        for target in targets {
            let index = self.kicks.fetch_add(1, Ordering::Relaxed);
            let outcome = dave.send(&format!(
                "<message type='chat' to='{target}' id='kick{index}'><body>kick</body></message>"
            ));
            self.log(format_args!(
                "KICK kick{index} ({reason}) sent to {target}: {outcome:?}"
            ));
        }
    }

    fn report(&self, title: &str, sample: bool) {
        self.log(format_args!("{title}"));
        self.block("load", &diag_command("uptime", &[]));
        self.block("server threads", &self.threads());
        self.block("sockets", &self.sockets());
        self.block("server metrics", &self.metrics_text());
        self.block("server log tail", &self.log_tail(self.stall_log_lines));
        if sample {
            self.block("server stack sample", &self.sample());
        }
    }

    fn threads(&self) -> String {
        let pid = self.pid.to_string();
        if cfg!(target_os = "macos") {
            diag_command("ps", &["-M", "-p", &pid])
        } else {
            diag_command(
                "ps",
                &["-L", "-o", "tid,pcpu,stat,wchan:32,comm", "-p", &pid],
            )
        }
    }

    fn sockets(&self) -> String {
        let table = if cfg!(target_os = "macos") {
            diag_command("netstat", &["-anv", "-p", "tcp"])
        } else {
            diag_command("ss", &["-tanmi"])
        };
        let ports = self.ports.lock().clone();
        let mut out = String::with_capacity(4096);
        for (port, role) in &ports {
            let _ = writeln!(out, "port {port}: {role}");
        }
        let mut keep = false;
        for (index, line) in table.lines().enumerate() {
            if line.starts_with([' ', '\t']) {
                if keep {
                    let _ = writeln!(out, "{line}");
                }
                continue;
            }
            keep = index < 2
                || line.starts_with('[')
                || ports
                    .iter()
                    .any(|(port, _)| diag_mentions_port(line, *port));
            if keep {
                let _ = writeln!(out, "{line}");
            }
        }
        out
    }

    fn metrics_text(&self) -> String {
        let begun = Instant::now();
        match diag_scrape(self.metrics) {
            Ok(body) => {
                let mut out = format!("scrape answered in {:.1}ms\n", diag_ms(begun.elapsed()));
                for line in body.lines().filter(|line| {
                    !line.starts_with('#')
                        && !line.contains("_bucket{")
                        && !line.contains("_info{")
                        && !line.ends_with(" 0")
                }) {
                    let _ = writeln!(out, "{line}");
                }
                out
            }
            Err(error) => format!(
                "metrics scrape failed after {:.1}ms: {error}",
                diag_ms(begun.elapsed())
            ),
        }
    }

    fn log_tail(&self, lines: usize) -> String {
        match fs::read_to_string(&self.log_path) {
            Ok(log) => {
                let all: Vec<&str> = log.lines().collect();
                let skipped = all.len().saturating_sub(lines);
                let mut out = format!(
                    "{} lines, showing the last {}\n",
                    all.len(),
                    all.len() - skipped
                );
                out.push_str(&all[skipped..].join("\n"));
                out
            }
            Err(error) => format!("cannot read server log: {error}"),
        }
    }

    fn sample(&self) -> String {
        if !cfg!(target_os = "macos") {
            return "stack samples need macOS sample(1)".into();
        }
        let index = self.samples.fetch_add(1, Ordering::Relaxed);
        if index >= DIAG_SAMPLES {
            return format!("skipped: already took {DIAG_SAMPLES} samples");
        }
        let file = self.samples_dir.path().join(format!("sample-{index}.txt"));
        let file_arg = file.to_string_lossy().into_owned();
        let pid = self.pid.to_string();
        let mut attempts = String::new();
        for program in [&["sample"][..], &["sudo", "-n", "sample"][..]] {
            let mut args: Vec<&str> = program[1..].to_vec();
            args.extend([pid.as_str(), "2", "-mayDie", "-file", file_arg.as_str()]);
            let begun = Instant::now();
            let output = diag_command(program[0], &args);
            match fs::read_to_string(&file) {
                Ok(text) if !text.is_empty() => {
                    return format!(
                        "{attempts}{} took {:.1}ms\n{output}{text}",
                        program.join(" "),
                        diag_ms(begun.elapsed())
                    );
                }
                _ => {
                    let _ = writeln!(
                        attempts,
                        "{} produced no sample: {output}",
                        program.join(" ")
                    );
                }
            }
        }
        attempts
    }

    fn final_report(&self, outcome: &TestResult) {
        self.block("server metrics at the end", &self.metrics_text());
        self.block("server log of a.test", &self.log_tail(DIAG_FULL_LOG_LINES));
        let (slowest, label) = self.slowest.lock().clone();
        self.log(format_args!(
            "RESULT variant={} outcome={} delivered={} slow_steps={} kicks={} slowest_step='{label}' slowest_ms={:.1}",
            self.name,
            match outcome {
                Ok(()) => "completed".to_owned(),
                Err(error) => format!("error {error:?}"),
            },
            self.delivered.load(Ordering::Relaxed),
            self.stalls.load(Ordering::Relaxed),
            self.kicks.load(Ordering::Relaxed),
            diag_ms(slowest),
        ));
    }

    fn verdict(&self) -> TestResult {
        match self.stalls.load(Ordering::Relaxed) {
            0 => Ok(()),
            stalls => Err(format!("{stalls} steps took longer than {DIAG_STALL:?}").into()),
        }
    }
}

fn diag_ms(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.0
}

fn diag_command(program: &str, args: &[&str]) -> String {
    match Command::new(program).args(args).output() {
        Ok(output) => {
            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
            if !output.status.success() || !output.stderr.is_empty() {
                let _ = writeln!(
                    text,
                    "[{program} {}: {}]",
                    output.status,
                    String::from_utf8_lossy(&output.stderr).trim()
                );
            }
            text
        }
        Err(error) => format!("[cannot run {program}: {error}]\n"),
    }
}

fn diag_mentions_port(line: &str, port: u16) -> bool {
    let port = port.to_string();
    line.match_indices(port.as_str()).any(|(at, _)| {
        matches!(line[..at].chars().next_back(), Some('.' | ':'))
            && !line[at + port.len()..]
                .chars()
                .next()
                .is_some_and(|next| next.is_ascii_digit())
    })
}

fn diag_scrape(address: SocketAddr) -> Result<String, std::io::Error> {
    let timeout = Duration::from_secs(3);
    let mut stream = TcpStream::connect_timeout(&address, timeout)?;
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    Ok(response
        .split_once("\r\n\r\n")
        .map_or(response.as_str(), |(_, body)| body)
        .to_owned())
}

fn diag_system() -> String {
    let mut text = diag_command("uptime", &[]);
    if cfg!(target_os = "macos") {
        text.push_str(&diag_command("sw_vers", &[]));
        text.push_str(&diag_command(
            "sysctl",
            &[
                "hw.ncpu",
                "hw.memsize",
                "kern.ipc.maxsockbuf",
                "net.inet.tcp.sendspace",
                "net.inet.tcp.recvspace",
                "net.inet.tcp.autorcvbufmax",
                "net.inet.tcp.autosndbufmax",
                "net.inet.tcp.doautorcvbuf",
                "net.inet.tcp.doautosndbuf",
            ],
        ));
    } else {
        text.push_str(&diag_command(
            "sysctl",
            &[
                "net.ipv4.tcp_rmem",
                "net.ipv4.tcp_wmem",
                "net.core.rmem_max",
                "net.core.wmem_max",
            ],
        ));
    }
    text
}

fn diag_panic_message(panic: &(dyn std::any::Any + Send)) -> &str {
    panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panic.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic")
}

/// Receives the next stanza that is not one of dave's kicks.
fn diag_receive(diag: &Diag, client: &mut Client, who: &str) -> TestResult<Element> {
    loop {
        let stanza = client.receive()?;
        match stanza.attribute("id") {
            Some(id) if stanza.name == "message" && id.starts_with("kick") => {
                diag.log(format_args!("{who} received {id}"));
            }
            _ => return Ok(stanza),
        }
    }
}

fn diag_expect(diag: &Diag, client: &mut Client, who: &str, expected: &str) -> TestResult {
    diag_receive(diag, client, who)?.assert_xml(expected)
}

fn diag_depart(
    diag: &Diag,
    leaver: (&mut Client, &str),
    occupant: &str,
    remaining: Option<(&mut Client, &str)>,
) -> TestResult {
    let (leaver, who) = leaver;
    leaver.send(&format!("<presence type='unavailable' to='{occupant}'/>"))?;
    super::assert_departure(&diag_receive(diag, leaver, who)?, occupant);
    if let Some((client, who)) = remaining {
        super::assert_departure(&diag_receive(diag, client, who)?, occupant);
    }
    Ok(())
}

fn diag_run(plan: &DiagPlan) -> TestResult {
    let level = std::env::var("DIAG_LOG_LEVEL").unwrap_or_else(|_| "debug".into());
    let mut pair = start_federated_muc_with(PairOptions {
        a_certificate_names: vec![SERVICE.into()],
        limits: "max_queued_stanzas_per_link = 16".into(),
        a_extra_toml: format!(
            "[hosts.\"a.test\".muc]\nmax_message_bytes = 65_536\n[limits.c2s.profiles.default]\nincoming_stanzas_per_connection = {{ per_second = 1_000_000, burst = 1_000_000 }}\nincoming_xml_per_connection = {{ bytes_per_second = 1_073_741_824, burst_bytes = 1_073_741_824 }}\n[logging]\nlevel = {level:?}"
        ),
        ..workflow_options()
    })?;
    pair.a.create_account("dave", PASSWORD)?;
    let (name, stall_log_lines) = if level == "debug" {
        (plan.name.to_owned(), 300)
    } else {
        (format!("{}-{level}", plan.name), 1_500)
    };
    let diag = Diag::new(name, stall_log_lines, &pair.a)?;
    diag.log(format_args!(
        "plan remote={:?} body_bytes={} limit={} until_busy={} check_every={:?} server_log_level={level} server_pid={}",
        plan.remote, plan.body_bytes, plan.limit, plan.until_busy, plan.check_every, diag.pid
    ));
    diag.block("system", &diag_system());
    let outcome = thread::scope(|scope| {
        let watchdog = scope.spawn(|| diag.watch());
        let outcome = {
            let _finished = RaiseOnDrop(&diag.finished);
            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                diag_flow(&diag, &pair, plan)
            })) {
                Ok(outcome) => outcome,
                Err(panic) => Err(format!("panicked: {}", diag_panic_message(&*panic)).into()),
            }
        };
        if watchdog.join().is_err() {
            diag.log(format_args!("watchdog panicked"));
        }
        outcome
    });
    diag.final_report(&outcome);
    outcome?;
    if let Some(mut dave) = diag.kicker.lock().take() {
        diag.step("dave closes", || dave.close())?;
    }
    diag.step("stop both servers", || pair.stop())?;
    diag.verdict()
}

fn diag_flow(diag: &Diag, pair: &FederatedPair, plan: &DiagPlan) -> TestResult {
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let (mut alice, _) = diag.step("alice connects", || {
        pair.a.connect("alice", PASSWORD, "desk")
    })?;
    alice
        .transport()
        .sock
        .set_read_timeout(Some(DIAG_READ_TIMEOUT))?;
    diag.note_port(alice.transport().sock.local_addr()?.port(), "alice client");
    diag.step("alice creates the room", || {
        create(&mut alice, ALICE, firstwitch)?;
        submit_to(&mut alice, room, "create1", &[])?;
        alice.expect_xml(&result_from(room, ALICE, "create1"))
    })?;
    let remote = if plan.remote == DiagRemote::Absent {
        None
    } else {
        let ((mut peer, server), _) =
            diag.step("scripted c.test connects", || ScriptedServer::start(pair))?;
        server.listener.set_receive_buffer_size(65_536)?;
        diag.note_port(
            server.listener.address()?.port(),
            "scripted c.test listener, the link from conference.a.test",
        );
        diag.step("charlie asks to enter", || {
            ask_to_enter_as_charlie(&mut peer)
        })?;
        let (mut replies, _) = diag.step("scripted c.test accepts the link", || server.accept())?;
        diag.step("charlie entered", || {
            expect_charlie_entered(&mut alice, &mut replies)
        })?;
        Some((peer, replies))
    };
    let (mut carol, _) = diag.step("carol enters", || {
        diag_carol_enters(pair, &mut alice, remote.is_some())
    })?;
    carol
        .transport()
        .sock
        .set_read_timeout(Some(DIAG_READ_TIMEOUT))?;
    diag.note_port(carol.transport().sock.local_addr()?.port(), "carol client");
    let (mut dave, _) = diag.step("dave connects", || {
        pair.a.connect("dave", PASSWORD, "kicker")
    })?;
    diag.note_port(
        dave.transport().sock.local_addr()?.port(),
        "dave client, which sends kicks",
    );
    *diag.kicker.lock() = Some(dave);
    diag.kick(&[ALICE, CAROL], "warm-up");
    diag.step("alice reads the warm-up kick", || {
        diag_expect_kick(&mut alice)
    })?;
    diag.step("carol reads the warm-up kick", || {
        diag_expect_kick(&mut carol)
    })?;

    let (peer, replies) =
        remote.map_or((None, None), |(peer, replies)| (Some(peer), Some(replies)));
    let stop = AtomicBool::new(false);
    let drained = AtomicU64::new(0);
    let (replies, outcome) = thread::scope(|scope| {
        let _stop = RaiseOnDrop(&stop);
        let (kept, drain) = match replies {
            Some(replies) if plan.remote == DiagRemote::Reading => {
                let (stop, drained) = (&stop, &drained);
                (
                    None,
                    Some(scope.spawn(move || diag_drain(diag, replies, stop, drained))),
                )
            }
            other => (other, None),
        };
        let outcome = diag_flood(diag, pair, plan, &mut alice, &mut carol, &drained);
        stop.store(true, Ordering::Release);
        let replies = match drain {
            Some(handle) => handle.join().ok(),
            None => kept,
        };
        (replies, outcome)
    });
    diag.log(format_args!(
        "the scripted c.test read {} bytes from the link",
        drained.load(Ordering::Relaxed)
    ));
    outcome?;
    drop(peer);
    drop(replies);
    diag.step("carol closes", || carol.close())?;
    diag.step("alice closes", || alice.close())?;
    Ok(())
}

fn diag_expect_kick(client: &mut Client) -> TestResult {
    let stanza = client.receive()?;
    assert_eq!(stanza.name, "message", "{stanza:?}");
    assert!(
        stanza
            .attribute("id")
            .is_some_and(|id| id.starts_with("kick")),
        "{stanza:?}"
    );
    Ok(())
}

fn diag_carol_enters(
    pair: &FederatedPair,
    alice: &mut Client,
    with_charlie: bool,
) -> TestResult<Client> {
    if with_charlie {
        return carol_enters_after_charlie(pair, alice);
    }
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    carol.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    carol.expect_xml(&presence(
        firstwitch,
        CAROL,
        &item("owner", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(
        thirdwitch,
        CAROL,
        &item("none", "participant", None),
        &[110],
    ))?;
    carol.expect_xml(&subject(room, CAROL))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    Ok(carol)
}

fn diag_drain(
    diag: &Diag,
    mut replies: RawS2sPeer,
    stop: &AtomicBool,
    drained: &AtomicU64,
) -> RawS2sPeer {
    if let Err(error) = replies.set_read_timeout(Duration::from_millis(200)) {
        diag.log(format_args!(
            "cannot shorten the link read timeout: {error}"
        ));
    }
    let mut buffer = [0; 16_384];
    while !stop.load(Ordering::Acquire) {
        match replies.read_raw(&mut buffer) {
            Ok(0) => {
                diag.log(format_args!("the link from conference.a.test ended"));
                break;
            }
            Ok(count) => {
                drained.fetch_add(count as u64, Ordering::Relaxed);
            }
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(error) => {
                diag.log(format_args!("reading the link failed: {error}"));
                break;
            }
        }
    }
    replies
}

fn diag_flood(
    diag: &Diag,
    pair: &FederatedPair,
    plan: &DiagPlan,
    alice: &mut Client,
    carol: &mut Client,
    drained: &AtomicU64,
) -> TestResult {
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let padding = "x".repeat(plan.body_bytes);
    let mut sent = 0;
    let mut end = plan.limit;
    while sent < end {
        if let Some(every) = plan.check_every
            && sent % every == 0
        {
            let busy = diag_check(diag, pair, sent, drained)?;
            if plan.until_busy && busy > 0 && end == plan.limit {
                diag.log(format_args!("the link reported busy after {sent} messages"));
                end = sent + DIAG_EXTRA_AFTER_BUSY;
            }
        }
        let (_, send) = diag.step(format!("alice sends flood{sent}"), || {
            alice.send(&format!(
                "<message type='groupchat' to='{room}' id='flood{sent}'><body>{padding}</body></message>"
            ))
        })?;
        let (_, mine) = diag.step(format!("alice reads flood{sent}"), || {
            diag_expect(diag, alice, "alice", &format!(
                "<message xmlns='{CLIENT}' type='groupchat' id='flood{sent}' from='{firstwitch}' to='{ALICE}'><body>{padding}</body></message>"
            ))
        })?;
        let (_, theirs) = diag.step(format!("carol reads flood{sent}"), || {
            diag_expect(diag, carol, "carol", &format!(
                "<message xmlns='{CLIENT}' type='groupchat' id='flood{sent}' from='{firstwitch}' to='{CAROL}'><body>{padding}</body></message>"
            ))
        })?;
        diag.delivered.fetch_add(1, Ordering::Relaxed);
        diag.log(format_args!(
            "flood {sent}: send {:.1}ms alice {:.1}ms carol {:.1}ms",
            diag_ms(send),
            diag_ms(mine),
            diag_ms(theirs)
        ));
        sent += 1;
    }
    let busy = diag_check(diag, pair, sent, drained)?;
    if plan.until_busy && busy == 0 {
        return Err(format!("{sent} messages never filled the link to the remote server").into());
    }
    diag.step("carol sends still-here", || {
        say_in(carol, room, "still-here")
    })?;
    diag.step("carol reads still-here", || {
        diag_expect(
            diag,
            carol,
            "carol",
            &groupchat(thirdwitch, CAROL, "still-here"),
        )
    })?;
    diag.step("alice reads still-here", || {
        diag_expect(
            diag,
            alice,
            "alice",
            &groupchat(thirdwitch, ALICE, "still-here"),
        )
    })?;
    diag.step("carol departs", || {
        diag_depart(diag, (carol, "carol"), thirdwitch, Some((alice, "alice")))
    })?;
    diag.step("alice departs", || {
        diag_depart(diag, (alice, "alice"), firstwitch, None)
    })?;
    Ok(())
}

fn diag_check(
    diag: &Diag,
    pair: &FederatedPair,
    sent: usize,
    drained: &AtomicU64,
) -> TestResult<u64> {
    let (body, took) = diag.step(format!("metrics scrape after {sent}"), || {
        pair.a.scrape_metrics()
    })?;
    let mut busy = 0;
    let mut summary = String::with_capacity(512);
    for line in body.lines() {
        if let Some(value) = line
            .strip_prefix(DIAG_BUSY)
            .and_then(|rest| rest.strip_prefix(' '))
        {
            busy = value.parse()?;
        }
        if DIAG_CHECK_METRICS
            .iter()
            .any(|prefix| line.starts_with(prefix))
        {
            let _ = write!(summary, " | {line}");
        }
    }
    diag.log(format_args!(
        "check after {sent}: busy={busy} scrape {:.1}ms drained={}{summary}",
        diag_ms(took),
        drained.load(Ordering::Relaxed)
    ));
    Ok(busy)
}

#[test]
fn diag_v1_stalled_remote_large_until_busy() -> TestResult {
    diag_run(&DiagPlan {
        name: "v1",
        remote: DiagRemote::Stalled,
        body_bytes: 32_768,
        limit: 512,
        until_busy: true,
        check_every: Some(8),
    })
}

#[test]
fn diag_v2_no_remote_large() -> TestResult {
    diag_run(&DiagPlan {
        name: "v2",
        remote: DiagRemote::Absent,
        body_bytes: 32_768,
        limit: 512,
        until_busy: false,
        check_every: Some(8),
    })
}

#[test]
fn diag_v3_reading_remote_large() -> TestResult {
    diag_run(&DiagPlan {
        name: "v3",
        remote: DiagRemote::Reading,
        body_bytes: 32_768,
        limit: 512,
        until_busy: false,
        check_every: Some(8),
    })
}

#[test]
fn diag_v4_stalled_remote_large_without_scrapes() -> TestResult {
    diag_run(&DiagPlan {
        name: "v4",
        remote: DiagRemote::Stalled,
        body_bytes: 32_768,
        limit: 512,
        until_busy: false,
        check_every: None,
    })
}

#[test]
fn diag_v5_stalled_remote_small_until_busy() -> TestResult {
    diag_run(&DiagPlan {
        name: "v5",
        remote: DiagRemote::Stalled,
        body_bytes: 1_024,
        limit: 4_096,
        until_busy: true,
        check_every: Some(64),
    })
}
