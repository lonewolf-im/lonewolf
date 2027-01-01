// SPDX-License-Identifier: Apache-2.0

use super::{LONG_ID_BYTES, store_large_card};
use crate::support::federation::FederatedPair;
use crate::support::federation::single::{SingleServer, authenticated};
use crate::support::federation::workflow::{
    ACCOUNTS, iq_reply, stanza_error, traffic, workflow_options,
};
use crate::support::{PASSWORD, TestResult, declarations};

#[test]
fn vcard_of_remote_account_is_public() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let aj = format!("{an}@{ad}");
    let bj = format!("{bn}@{bd}");
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    b.send("<iq type='set' id='publish'><vCard xmlns='vcard-temp'><FN>Public remote name</FN></vCard></iq>")?;
    b.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='publish' to='{bj}/phone'/>"
    ))?;
    a.send(&format!(
        "<iq type='get' id='public-card' to='{bj}'><vCard xmlns='vcard-temp'/></iq>"
    ))?;
    let reply = iq_reply(&mut a, "public-card", "result", &bj, &format!("{aj}/desk"))?;
    assert_eq!(
        reply
            .child("vcard-temp", "vCard")?
            .child("vcard-temp", "FN")?
            .text,
        "Public remote name"
    );
    traffic(
        &pair,
        "vcard_of_remote_account_is_public",
        [0, 1, 0],
        [0, 1, 0],
    )?;
    a.close()?;
    b.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn remote_vcard_set_is_forbidden() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut options = workflow_options();
    // Disable the source vCard handler so the remote server must reject this SET.
    options.a_extensions = "'roster'".into();
    let mut pair = FederatedPair::start(ad, bd, options)?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let aj = format!("{an}@{ad}");
    let bj = format!("{bn}@{bd}");
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    b.send("<iq type='set' id='original-card'><vCard xmlns='vcard-temp'><FN>Original name</FN></vCard></iq>")?;
    b.expect_xml(&format!(
        "<iq xmlns='jabber:client' type='result' id='original-card' to='{bj}/phone'/>"
    ))?;
    a.send(&format!("<iq type='set' id='forbidden-card' to='{bj}'><vCard xmlns='vcard-temp'><FN>Unwanted change</FN></vCard></iq>"))?;
    stanza_error(
        &iq_reply(
            &mut a,
            "forbidden-card",
            "error",
            &bj,
            &format!("{aj}/desk"),
        )?,
        "forbidden",
    )?;
    b.send("<iq type='get' id='own-card'><vCard xmlns='vcard-temp'/></iq>")?;
    let reply = b.receive()?;
    assert_eq!(reply.attribute("type"), Some("result"));
    assert_eq!(reply.attribute("id"), Some("own-card"));
    assert_eq!(
        reply
            .child("vcard-temp", "vCard")?
            .child("vcard-temp", "FN")?
            .text,
        "Original name"
    );
    traffic(&pair, "remote_vcard_set_is_forbidden", [0, 1, 0], [0, 1, 0])?;
    a.close()?;
    b.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn vcard_stored_with_many_declarations_gets_a_resource_constraint_error_at_the_relay_and_keeps_the_link()
-> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
    pair.a.create_account(an, PASSWORD)?;
    let bj = format!("{bn}@{bd}");
    let stored = format!(
        "<vCard xmlns='vcard-temp'{} xml:lang='' xml:space='default'><FN>Stored name</FN></vCard>",
        declarations(100)
    );
    pair.reseed_b(|path| super::fixtures::seed(path, &[(&bj, stored.as_bytes())]))?;
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    a.send(&format!(
        "<iq type='get' id='legacy-card' to='{bj}'><vCard xmlns='vcard-temp'/></iq>"
    ))?;
    let reply = iq_reply(
        &mut a,
        "legacy-card",
        "error",
        &bj,
        &format!("{an}@{ad}/desk"),
    )?;
    stanza_error(&reply, "resource-constraint")?;
    assert_eq!(reply.children.len(), 1);
    assert_eq!(
        reply.child("jabber:client", "error")?.attribute("type"),
        Some("cancel")
    );
    pair.b.wait_for_metric(
        r#"lonewolf_s2s_admission_rejections_total{reason="namespace_limit"} 1"#,
    )?;
    a.send(&format!(
        "<iq type='get' id='after' to='{bd}'><ping xmlns='urn:xmpp:ping'/></iq>"
    ))?;
    let reply = a.receive()?;
    assert_eq!(reply.attribute("id"), Some("after"));
    assert_eq!(reply.attribute("type"), Some("result"));
    a.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn a_large_vcard_without_room_for_the_request_id_gets_an_error_and_keeps_the_link() -> TestResult {
    let mut fixture = SingleServer::start_bidirectional_with_extensions("", "'ping', 'vcard'")?;
    store_large_card(&fixture.suite)?;
    let mut peer = authenticated(&fixture)?;
    let long_id = "i".repeat(LONG_ID_BYTES);
    for (id, outcome) in [("short", "result"), (long_id.as_str(), "error")] {
        peer.send(&format!(
            "<iq type='get' id='{id}' from='bob@b.test/phone' to='alice@a.test'><vCard xmlns='vcard-temp'/></iq>"
        ))?;
        let reply = peer.receive()?;
        reply.assert_name("jabber:server", "iq");
        assert_eq!(reply.attribute("type"), Some(outcome));
        assert!(reply.attribute("id") == Some(id));
        if outcome == "error" {
            let error = reply.child("jabber:server", "error")?;
            assert_eq!(error.attribute("type"), Some("cancel"));
            error.child("urn:ietf:params:xml:ns:xmpp-stanzas", "resource-constraint")?;
        }
    }
    peer.send(
        "<iq type='get' id='after' from='bob@b.test/phone' to='a.test'><ping xmlns='urn:xmpp:ping'/></iq>",
    )?;
    peer.receive()?.assert_xml(
        "<iq xmlns='jabber:server' type='result' id='after' from='a.test' to='bob@b.test/phone'/>",
    )?;
    peer.close()?;
    fixture.stop()
}
