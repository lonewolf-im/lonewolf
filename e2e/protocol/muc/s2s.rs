// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::sync::Arc;

use crate::support::federation::peer::{self, RawS2sListener, RawS2sPeer};
use crate::support::federation::single::{self, SingleServer};
use crate::support::federation::workflow::{
    ACCOUNTS, available, iq_reply, stanza_error, workflow_options,
};
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{Client, PASSWORD, TestResult, declarations};

use super::config::{
    DEFAULTS, LANG, MEMBERSONLY, MODERATEDROOM, PERSISTENTROOM, PROTECTED, PUBLICROOM, ROOMDESC,
    ROOMNAME, SECRET, Settings, WHOIS, field, form, join_with_password, notice_from,
    request_form_of, result_from, status_notice_from, submit_to,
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
    assert_refusal, assert_service_info, create, depart, described_error, expect_delayed,
    expect_owner_gone, groupchat, item, presence, presence_refusal, refused_join, renamed_item,
    roominfo, roominfo_field, statuses, stored_subject, subject, unavailable,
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
fn remote_sessions_of_one_user_share_a_nickname() -> TestResult {
    const BOB_DESK: &str = "bob@b.test/desk";
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut phone) = room_with_remote_bob(&pair)?;
    let mut desk = pair.b.connect("bob", PASSWORD, "desk")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let participant = |jid| item("none", "participant", jid);

    desk.send(&format!(
        "<presence to='{thirdwitch}'><priority>1</priority><x xmlns='{MUC}'/></presence>"
    ))?;
    desk.expect_xml(&remote(presence(
        firstwitch,
        BOB_DESK,
        &item("owner", "moderator", None),
        &[],
    )))?;
    let ranked = |to: &str, item: &str, codes: &[u16]| {
        format!(
            "<presence xmlns='{CLIENT}' from='{thirdwitch}' to='{to}'><priority>1</priority><x xmlns='{MUC_USER}'>{item}{}</x></presence>",
            statuses(codes)
        )
    };
    desk.expect_xml(&remote(ranked(BOB_DESK, &participant(None), &[110])))?;
    desk.expect_xml(&remote(subject(room, BOB_DESK)))?;
    alice.expect_xml(&remote(ranked(ALICE, &participant(Some(BOB_DESK)), &[])))?;
    phone.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &participant(None),
        &[110],
    )))?;

    alice.send(&format!(
        "<message type='groupchat' to='{room}' id='shared'><body>{BODY}</body></message>"
    ))?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "shared"))?;
    for (client, to) in [(&mut phone, BOB), (&mut desk, BOB_DESK)] {
        client.expect_xml(&remote(groupchat(firstwitch, to, "shared")))?;
    }

    desk.send(&format!("<presence type='unavailable' to='{thirdwitch}'/>"))?;
    desk.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB_DESK,
        &item("none", "none", None),
        &[110],
    )))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &participant(Some(BOB)), &[]))?;
    phone.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &participant(None),
        &[110],
    )))?;
    remote_bob_leaves(&mut alice, &mut phone)?;
    depart(&mut alice, firstwitch, &mut [])?;
    desk.close()?;
    phone.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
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

    let members_only = described_error(
        "auth",
        "registration-required",
        "Only members can enter this room.",
    );
    refused_join(&mut dave, "stranger1", fourthwitch)?;
    dave.expect_xml(&remote(presence_refusal(
        "stranger1",
        fourthwitch,
        dave_real,
        &members_only,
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
    refused_join(&mut bob, "again1", thirdwitch)?;
    bob.expect_xml(&remote(presence_refusal(
        "again1",
        thirdwitch,
        BOB,
        &members_only,
    )))?;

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
        // A new inbound stream lets the room connect back at once, so the listener must exist first.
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
    // Another server can send one declaration more than a client.
    let at_remote_limit = crowd(CLIENT_DECLARATIONS + 1);
    let past_limit = crowd(CLIENT_DECLARATIONS + 2);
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
        (body(&at_remote_limit), &local_body),
        (topic(&at_remote_limit), &local_topic),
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
        (secondwitch, "remote", &body(&at_remote_limit)),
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
    let mut pair = start_federated_muc(true)?;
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
    pair.a
        .wait_for_metric("lonewolf_s2s_outbound_links{state=\"backoff\"} 1")?;

    let (mut peer, server) = ScriptedServer::start(&pair)?;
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
    say_in(&mut alice, room, "back")?;
    assert!(
        !removed_before(&mut alice, ALICE, Some(CHARLIE), "back")?,
        "Charlie was removed again after his first join"
    );
    assert!(!removed_before(&mut carol, CAROL, None, "back")?);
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
        groupchat(firstwitch, CHARLIE, "back"),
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

#[test]
fn remote_user_reads_the_room_features_and_room_information() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    create(&mut alice, ALICE, firstwitch)?;
    submit_to(
        &mut alice,
        room,
        "configure",
        &[
            field(ROOMNAME, &["A Dark Cave"]),
            field(ROOMDESC, &["The place for all good witches!"]),
            field(LANG, &["en"]),
            field(PUBLICROOM, &["1"]),
            field("muc#roomconfig_changesubject", &["1"]),
            field(PROTECTED, &["1"]),
            field(SECRET, &["cauldronburn"]),
            field(WHOIS, &["anyone"]),
        ],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "configure"))?;
    alice.expect_xml(&status_notice_from(room, ALICE, &[172, 104]))?;

    bob.send(&format!(
        "<iq type='get' to='{room}' id='ik3vs715'><query xmlns='{DISCO_INFO}'/></iq>"
    ))?;
    let features: String = [
        "http://jabber.org/protocol/muc",
        "http://jabber.org/protocol/muc#register",
        "http://jabber.org/protocol/muc#self-ping-optimization",
        "http://jabber.org/protocol/muc#stable_id",
        "http://jabber.org/protocol/rsm",
        "jabber:iq:register",
        "muc_public",
        "muc_temporary",
        "muc_passwordprotected",
        "muc_nonanonymous",
        "muc_open",
        "muc_unmoderated",
    ]
    .iter()
    .map(|feature| format!("<feature var='{feature}'/>"))
    .collect();
    let fields = [
        roominfo_field(
            "muc#roominfo_description",
            None,
            "Description",
            "The place for all good witches!",
        ),
        roominfo_field("muc#roominfo_lang", None, "Language of discussion", "en"),
        roominfo_field(
            "muc#roominfo_subjectmod",
            Some("boolean"),
            "Subject can be modified",
            "1",
        ),
        roominfo_field("muc#roominfo_occupants", None, "Number of occupants", "1"),
    ]
    .concat();
    bob.expect_xml(&remote(format!(
        "<iq xmlns='{CLIENT}' type='result' id='ik3vs715' from='{room}' to='{BOB}'><query xmlns='{DISCO_INFO}'><identity category='conference' name='A Dark Cave' type='text'/>{features}{}</query></iq>",
        roominfo(&fields)
    )))?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn local_moderator_silences_and_voices_a_remote_occupant() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    submit_to(
        &mut alice,
        room,
        "moderated",
        &[field(MODERATEDROOM, &["1"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "moderated"))?;
    alice.expect_xml(&notice_from(room, ALICE))?;
    bob.expect_xml(&remote(notice_from(room, BOB)))?;

    affiliate_in(
        &mut alice,
        room,
        "voice1",
        "<item nick='thirdwitch' role='visitor'/>",
    )?;
    let silenced = |jid| changed("none", "visitor", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "voice1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &silenced(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &silenced(None), &[110])))?;
    say_in(&mut bob, room, "silenced")?;
    assert_refusal(
        bob.receive()?,
        &remote(format!(
            "<message xmlns='{CLIENT}' type='error' id='silenced' from='{room}' to='{BOB}'><error type='auth'><forbidden xmlns='{STANZAS}'/></error></message>"
        )),
    )?;
    say_in(&mut alice, room, "after-refusal")?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "after-refusal"))?;
    bob.expect_xml(&remote(groupchat(firstwitch, BOB, "after-refusal")))?;

    affiliate_in(
        &mut alice,
        room,
        "voice2",
        "<item nick='thirdwitch' role='participant'/>",
    )?;
    let voiced = |jid| changed("none", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "voice2"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &voiced(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &voiced(None), &[110])))?;
    say_in(&mut bob, room, "heard")?;
    bob.expect_xml(&remote(groupchat(thirdwitch, BOB, "heard")))?;
    alice.expect_xml(&remote(groupchat(thirdwitch, ALICE, "heard")))?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_admin_is_demoted_and_every_occupant_is_told() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let admins = |alice: &mut Client, id: &str, entries: &str| -> TestResult {
        alice.send(&format!(
            "<iq type='get' to='{room}' id='{id}'><query xmlns='{ADMIN}'><item affiliation='admin'/></query></iq>"
        ))?;
        alice.expect_xml(&format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{room}' to='{ALICE}'><query xmlns='{ADMIN}'>{entries}</query></iq>"
        ))
    };
    let admin_bob = "<item affiliation='admin' jid='bob@b.test'/>";

    affiliate_in(&mut alice, room, "admin1", admin_bob)?;
    let admin = |jid| changed("admin", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "admin1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &admin(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &admin(Some(BOB)),
        &[110],
    )))?;
    admins(&mut alice, "admins1", admin_bob)?;

    affiliate_in(
        &mut alice,
        room,
        "admin2",
        "<item affiliation='none' jid='bob@b.test'/>",
    )?;
    let demoted = |jid| changed("none", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "admin2"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &demoted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &demoted(None), &[110])))?;
    admins(&mut alice, "admins2", "")?;

    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn nicknames_of_a_remote_joiner_are_adapted_or_refused_like_local_ones() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    create(&mut alice, ALICE, firstwitch)?;
    submit_to(&mut alice, room, "create1", &[])?;
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;
    let enters = |bob: &mut Client, alice: &mut Client, asked: &str, kept: &str, codes: &[u16]| {
        let occupant = format!("{room}/{kept}");
        let participant = |jid| item("none", "participant", jid);
        bob.send(&format!(
            "<presence to='{room}/{asked}'><x xmlns='{MUC}'/></presence>"
        ))?;
        bob.expect_xml(&remote(presence(
            firstwitch,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )))?;
        bob.expect_xml(&remote(presence(&occupant, BOB, &participant(None), codes)))?;
        bob.expect_xml(&remote(subject(room, BOB)))?;
        alice.expect_xml(&presence(&occupant, ALICE, &participant(Some(BOB)), &[]))
    };
    let malformed = format!("<error type='modify'><jid-malformed xmlns='{STANZAS}'/></error>");

    enters(&mut bob, &mut alice, "\u{ff21}lice", "Alice", &[110, 210])?;
    depart(&mut bob, &format!("{room}/Alice"), &mut [&mut alice])?;

    for (id, nick) in [("emoji", "\u{1f600}"), ("blank", " ")] {
        let occupant = format!("{room}/{nick}");
        refused_join(&mut bob, id, &occupant)?;
        assert_refusal(
            bob.receive()?,
            &remote(presence_refusal(id, &occupant, BOB, &malformed)),
        )?;
    }
    refused_join(&mut bob, "space", &format!("{room}/\u{200b}\u{a0}"))?;
    assert_refusal(
        bob.receive()?,
        &format!(
            "<presence xmlns='{CLIENT}' type='error' id='space' from='b.test' to='{BOB}'>{malformed}</presence>"
        ),
    )?;

    enters(&mut bob, &mut alice, "FirstWitch", "FirstWitch", &[110])?;
    depart(&mut bob, &format!("{room}/FirstWitch"), &mut [&mut alice])?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_moderator_without_an_affiliation_gets_real_addresses_on_join() -> TestResult {
    const DAVE: &str = "dave@a.test/cave";
    let mut pair = start_federated_muc(true)?;
    pair.a.create_account("dave", PASSWORD)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let mut carol = pair.a.connect("carol", PASSWORD, "tablet")?;
    let mut dave = pair.a.connect("dave", PASSWORD, "cave")?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let secondwitch = "room@conference.a.test/secondwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";
    let fourthwitch = "room@conference.a.test/fourthwitch";
    let participant = |jid| item("none", "participant", jid);

    affiliate_in(
        &mut alice,
        room,
        "mod1",
        "<item nick='thirdwitch' role='moderator'/>",
    )?;
    let promoted = |jid| changed("none", "moderator", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "mod1"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &promoted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &promoted(Some(BOB)),
        &[110],
    )))?;
    carol.send(&format!(
        "<presence to='{secondwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        secondwitch,
        BOB,
        &participant(Some(CAROL)),
        &[],
    )))?;
    alice.expect_xml(&presence(
        secondwitch,
        ALICE,
        &participant(Some(CAROL)),
        &[],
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
        &item("none", "moderator", None),
        &[],
    ))?;
    carol.expect_xml(&presence(secondwitch, CAROL, &participant(None), &[110]))?;
    carol.expect_xml(&subject(room, CAROL))?;

    affiliate_in(
        &mut alice,
        room,
        "mod2",
        "<item nick='thirdwitch' role='participant'/>",
    )?;
    let demoted = |jid| changed("none", "participant", jid, Some("firstwitch"), None);
    alice.expect_xml(&result_from(room, ALICE, "mod2"))?;
    alice.expect_xml(&presence(thirdwitch, ALICE, &demoted(Some(BOB)), &[]))?;
    bob.expect_xml(&remote(presence(thirdwitch, BOB, &demoted(None), &[110])))?;
    carol.expect_xml(&presence(thirdwitch, CAROL, &demoted(None), &[]))?;
    dave.send(&format!(
        "<presence to='{fourthwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(fourthwitch, BOB, &participant(None), &[])))?;
    alice.expect_xml(&presence(fourthwitch, ALICE, &participant(Some(DAVE)), &[]))?;
    carol.expect_xml(&presence(fourthwitch, CAROL, &participant(None), &[]))?;
    dave.expect_xml(&presence(
        firstwitch,
        DAVE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    for occupant in [thirdwitch, secondwitch] {
        dave.expect_xml(&presence(occupant, DAVE, &participant(None), &[]))?;
    }
    dave.expect_xml(&presence(fourthwitch, DAVE, &participant(None), &[110]))?;
    dave.expect_xml(&subject(room, DAVE))?;

    depart(
        &mut dave,
        fourthwitch,
        &mut [&mut alice, &mut bob, &mut carol],
    )?;
    depart(&mut carol, secondwitch, &mut [&mut alice, &mut bob])?;
    remote_bob_leaves(&mut alice, &mut bob)?;
    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    carol.close()?;
    dave.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_occupant_gets_104_for_a_new_setting_and_322_when_the_room_closes_to_non_members()
-> TestResult {
    let mut pair = start_federated_muc(true)?;
    let (mut alice, mut bob) = room_with_remote_bob(&pair)?;
    let room = "room@conference.a.test";
    let firstwitch = "room@conference.a.test/firstwitch";
    let thirdwitch = "room@conference.a.test/thirdwitch";

    submit_to(
        &mut alice,
        room,
        "name1",
        &[field(ROOMNAME, &["A Dark Cave"])],
    )?;
    alice.expect_xml(&result_from(room, ALICE, "name1"))?;
    alice.expect_xml(&status_notice_from(room, ALICE, &[104]))?;
    bob.expect_xml(&remote(status_notice_from(room, BOB, &[104])))?;

    submit_to(&mut alice, room, "closed", &[field(MEMBERSONLY, &["1"])])?;
    let removed = |jid| item("none", "none", jid);
    bob.expect_xml(&remote(unavailable(
        thirdwitch,
        BOB,
        &removed(None),
        &[110, 322],
    )))?;
    alice.expect_xml(&result_from(room, ALICE, "closed"))?;
    alice.expect_xml(&unavailable(thirdwitch, ALICE, &removed(Some(BOB)), &[322]))?;
    alice.expect_xml(&status_notice_from(room, ALICE, &[104]))?;

    refused_join(&mut bob, "again1", thirdwitch)?;
    assert_refusal(
        bob.receive()?,
        &remote(presence_refusal(
            "again1",
            thirdwitch,
            BOB,
            &format!("<error type='auth'><registration-required xmlns='{STANZAS}'/></error>"),
        )),
    )?;
    say_in(&mut alice, room, "alone")?;
    alice.expect_xml(&groupchat(firstwitch, ALICE, "alone"))?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_owner_destroys_the_room() -> TestResult {
    let mut pair = start_federated_muc(true)?;
    pair.b.create_account("dave", PASSWORD)?;
    let mut alice = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut bob = pair.b.connect("bob", PASSWORD, "phone")?;
    let mut dave = pair.b.connect("dave", PASSWORD, "cave")?;
    let heath = "heath@conference.a.test";
    let firstwitch = "heath@conference.a.test/firstwitch";
    let thirdwitch = "heath@conference.a.test/thirdwitch";
    let destroy =
        "<destroy jid='coven@chat.shakespeare.lit'><reason>Macbeth doth come.</reason></destroy>";
    let request = |client: &mut Client, id: &str| {
        client.send(&format!(
            "<iq type='set' to='{heath}' id='{id}'><query xmlns='{MUC_OWNER}'>{destroy}</query></iq>"
        ))
    };
    let destroyed = |from: &str, to: &str, jid: Option<&str>| {
        format!(
            "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}{destroy}{}</x></presence>",
            item("none", "none", jid),
            statuses(&[110])
        )
    };
    let list = |client: &mut Client, id: &str| {
        client.send(&format!(
            "<iq type='get' to='{SERVICE}' id='{id}'><query xmlns='{DISCO_ITEMS}'/></iq>"
        ))
    };
    let listing = |id: &str, to: &str, items: &str| {
        format!(
            "<iq xmlns='{CLIENT}' type='result' id='{id}' from='{SERVICE}' to='{to}'><query xmlns='{DISCO_ITEMS}'>{items}</query></iq>"
        )
    };

    bob.send(&format!(
        "<presence to='{thirdwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    bob.expect_xml(&remote(presence(
        thirdwitch,
        BOB,
        &item("owner", "moderator", Some(BOB)),
        &[110, 201],
    )))?;
    bob.expect_xml(&remote(subject(heath, BOB)))?;
    submit_to(&mut bob, heath, "create1", &[field(PUBLICROOM, &["1"])])?;
    bob.expect_xml(&remote(result_from(heath, BOB, "create1")))?;
    bob.expect_xml(&remote(notice_from(heath, BOB)))?;
    alice.send(&format!(
        "<presence to='{firstwitch}'><x xmlns='{MUC}'/></presence>"
    ))?;
    alice.expect_xml(&presence(
        thirdwitch,
        ALICE,
        &item("owner", "moderator", None),
        &[],
    ))?;
    alice.expect_xml(&presence(
        firstwitch,
        ALICE,
        &item("none", "participant", None),
        &[110],
    ))?;
    alice.expect_xml(&subject(heath, ALICE))?;
    bob.expect_xml(&remote(presence(
        firstwitch,
        BOB,
        &item("none", "participant", Some(ALICE)),
        &[],
    )))?;

    request(&mut dave, "destroytest")?;
    assert_refusal(
        dave.receive()?,
        &remote(format!(
            "<iq xmlns='{CLIENT}' type='error' id='destroytest' from='{heath}' to='dave@b.test/cave'><error type='auth'><forbidden xmlns='{STANZAS}'/></error></iq>"
        )),
    )?;
    list(&mut bob, "before")?;
    bob.expect_xml(&remote(listing(
        "before",
        BOB,
        &format!("<item jid='{heath}'/>"),
    )))?;

    request(&mut bob, "begone")?;
    bob.expect_xml(&remote(destroyed(thirdwitch, BOB, Some(BOB))))?;
    bob.expect_xml(&remote(result_from(heath, BOB, "begone")))?;
    alice.expect_xml(&destroyed(firstwitch, ALICE, None))?;
    list(&mut bob, "after")?;
    bob.expect_xml(&remote(listing("after", BOB, "")))?;
    list(&mut alice, "after")?;
    alice.expect_xml(&listing("after", ALICE, ""))?;

    alice.close()?;
    bob.close()?;
    dave.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_user_is_refused_by_a_full_room() -> TestResult {
    let mut options = workflow_options();
    options.a_certificate_names = vec![SERVICE.into()];
    options.a_extra_toml = "[hosts.'a.test'.muc]\nmax_occupants_per_room=1".into();
    let mut pair = start_federated_muc_with(options)?;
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
    alice.expect_xml(&result_from(room, ALICE, "create1"))?;

    refused_join(&mut bob, "n13mt3l", thirdwitch)?;
    bob.expect_xml(&remote(presence_refusal(
        "n13mt3l",
        thirdwitch,
        BOB,
        &described_error(
            "wait",
            "service-unavailable",
            "The room is full. Try again later.",
        ),
    )))?;

    depart(&mut alice, firstwitch, &mut [])?;
    alice.close()?;
    bob.close()?;
    pair.stop()?;
    Ok(())
}
