// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::FederatedPair;
use crate::support::federation::workflow::{
    ACCOUNTS, iq_reply, stanza_error, traffic, workflow_options,
};
use crate::support::{PASSWORD, TestResult};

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
    let declarations: String = (0..100)
        .map(|index| format!(" xmlns:p{index}='urn:p:{index}'"))
        .collect();
    let stored = format!(
        "<vCard xmlns='vcard-temp'{declarations} xml:lang='' xml:space='default'><FN>Stored name</FN></vCard>"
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
