// SPDX-License-Identifier: Apache-2.0

use super::{DIRECTIONS, iq_reply, stanza_error, traffic, workflow_options};
use crate::support::federation::subscribe_mutually;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult, barrier};
use crate::vcard::fixtures;

#[test]
fn disco_info_of_remote_server() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        a.send(&format!("<iq type='get' id='disco' to='{bd}'><query xmlns='http://jabber.org/protocol/disco#info'/></iq>"))?;
        let reply = iq_reply(&mut a, "disco", "result", bd, &format!("{aj}/desk"))?;
        let query = reply.child("http://jabber.org/protocol/disco#info", "query")?;
        let identity = query.child("http://jabber.org/protocol/disco#info", "identity")?;
        assert_eq!(identity.attribute("category"), Some("server"));
        assert_eq!(identity.attribute("type"), Some("im"));
        for feature in [
            "jabber:iq:roster",
            "msgoffline",
            "urn:xmpp:carbons:2",
            "urn:xmpp:ping",
            "vcard-temp",
        ] {
            assert!(query.children.iter().any(|child| child.name == "feature" && child.attribute("var") == Some(feature)));
        }
        traffic(&pair, "disco_info_of_remote_server", [0, 1, 0], [0, 1, 0])?;
        a.close()?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn ping_remote_account_requires_subscription() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let bj = format!("{bn}@{bd}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        a.send(&format!(
            "<iq type='get' id='private-ping' to='{bj}'><ping xmlns='urn:xmpp:ping'/></iq>"
        ))?;
        stanza_error(
            &iq_reply(&mut a, "private-ping", "error", &bj, &format!("{aj}/desk"))?,
            "service-unavailable",
        )?;
        subscribe_mutually(&mut a, &aj, &mut b, &bj)?;
        a.send(&format!(
            "<iq type='get' id='authorized-ping' to='{bj}'><ping xmlns='urn:xmpp:ping'/></iq>"
        ))?;
        assert!(
            iq_reply(
                &mut a,
                "authorized-ping",
                "result",
                &bj,
                &format!("{aj}/desk")
            )?
            .children
            .is_empty()
        );
        traffic(
            &pair,
            "ping_remote_account_requires_subscription",
            [0, 2, 3],
            [0, 2, 3],
        )?;
        a.close()?;
        super::presence(&mut b, &format!("{aj}/desk"), &bj, Some("unavailable"))?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn vcard_of_remote_account_is_public() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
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
    }
    Ok(())
}

#[test]
fn iq_to_remote_full_jid_after_subscription_is_answered_by_the_client() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let bj = format!("{bn}@{bd}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        subscribe_mutually(&mut a, &aj, &mut b, &bj)?;
        for kind in ["get", "set"] {
            a.send(&format!("<iq type='{kind}' id='client-iq' to='{bj}/phone'><query xmlns='urn:test:remote-client'/></iq>"))?;
            let request = b.receive()?;
            request.assert_name("jabber:client", "iq");
            assert_eq!(request.attribute("type"), Some(kind));
            assert_eq!(request.attribute("id"), Some("client-iq"));
            assert_eq!(
                request.attribute("from"),
                Some(format!("{aj}/desk").as_str())
            );
            assert_eq!(
                request.attribute("to"),
                Some(format!("{bj}/phone").as_str())
            );
            request.child("urn:test:remote-client", "query")?;
            b.send(&format!("<iq type='result' id='client-iq' to='{aj}/desk'><answer xmlns='urn:test:remote-client'>{kind}</answer></iq>"))?;
            let reply = iq_reply(
                &mut a,
                "client-iq",
                "result",
                &format!("{bj}/phone"),
                &format!("{aj}/desk"),
            )?;
            assert_eq!(reply.child("urn:test:remote-client", "answer")?.text, kind);
        }
        a.send(&format!("<iq type='get' id='client-error' to='{bj}/phone'><query xmlns='urn:test:remote-client'/></iq>"))?;
        let request = b.receive()?;
        request.assert_name("jabber:client", "iq");
        assert_eq!(request.attribute("type"), Some("get"));
        assert_eq!(request.attribute("id"), Some("client-error"));
        assert_eq!(
            request.attribute("from"),
            Some(format!("{aj}/desk").as_str())
        );
        assert_eq!(
            request.attribute("to"),
            Some(format!("{bj}/phone").as_str())
        );
        request.child("urn:test:remote-client", "query")?;
        b.send(&format!("<iq type='error' id='client-error' to='{aj}/desk'><query xmlns='urn:test:remote-client'/><error type='cancel'><feature-not-implemented xmlns='urn:ietf:params:xml:ns:xmpp-stanzas'/></error></iq>"))?;
        stanza_error(
            &iq_reply(
                &mut a,
                "client-error",
                "error",
                &format!("{bj}/phone"),
                &format!("{aj}/desk"),
            )?,
            "feature-not-implemented",
        )?;
        traffic(
            &pair,
            "iq_to_remote_full_jid_after_subscription_is_answered_by_the_client",
            [0, 3, 3],
            [0, 3, 3],
        )?;
        a.close()?;
        super::presence(&mut b, &format!("{aj}/desk"), &bj, Some("unavailable"))?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn iq_to_unknown_remote_resource_returns_service_unavailable() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let bj = format!("{bn}@{bd}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        subscribe_mutually(&mut a, &aj, &mut b, &bj)?;
        a.send(&format!("<iq type='get' id='missing-resource' to='{bj}/missing'><query xmlns='urn:test:remote-client'/></iq>"))?;
        stanza_error(
            &iq_reply(
                &mut a,
                "missing-resource",
                "error",
                &format!("{bj}/missing"),
                &format!("{aj}/desk"),
            )?,
            "service-unavailable",
        )?;
        for kind in ["get", "set"] {
            let missing = format!("missing@{bd}");
            a.send(&format!("<iq type='{kind}' id='missing-account' to='{missing}'><query xmlns='urn:test:remote-client'/></iq>"))?;
            stanza_error(
                &iq_reply(
                    &mut a,
                    "missing-account",
                    "error",
                    &missing,
                    &format!("{aj}/desk"),
                )?,
                "service-unavailable",
            )?;
        }
        crate::support::barrier(&mut b)?;
        traffic(
            &pair,
            "iq_to_unknown_remote_resource_returns_service_unavailable",
            [0, 3, 3],
            [0, 3, 3],
        )?;
        a.close()?;
        super::presence(&mut b, &format!("{aj}/desk"), &bj, Some("unavailable"))?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn remote_vcard_set_is_forbidden() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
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
    }
    Ok(())
}

#[test]
fn software_version_of_remote_server() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut pair = FederatedPair::start(
            ad,
            bd,
            PairOptions {
                a_extensions: "'roster', 'version'".into(),
                b_extensions: "'roster', 'version'".into(),
                ..PairOptions::default()
            },
        )?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let bj = format!("{bn}@{bd}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        a.send(&format!(
            "<iq type='get' id='server-version' to='{bd}'><query xmlns='jabber:iq:version'/></iq>"
        ))?;
        let reply = iq_reply(
            &mut a,
            "server-version",
            "result",
            bd,
            &format!("{aj}/desk"),
        )?;
        let query = reply.child("jabber:iq:version", "query")?;
        assert_eq!(query.child("jabber:iq:version", "name")?.text, "Lonewolf");
        assert_eq!(
            query.child("jabber:iq:version", "version")?.text,
            "integration-test"
        );
        assert!(!query.children.iter().any(|child| child.name == "os"));
        a.send(&format!(
            "<iq type='get' id='account-version' to='{bj}'><query xmlns='jabber:iq:version'/></iq>"
        ))?;
        stanza_error(
            &iq_reply(
                &mut a,
                "account-version",
                "error",
                &bj,
                &format!("{aj}/desk"),
            )?,
            "service-unavailable",
        )?;
        traffic(
            &pair,
            "software_version_of_remote_server",
            [0, 2, 0],
            [0, 2, 0],
        )?;
        a.close()?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn remote_software_version_follows_each_servers_settings() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: "'roster'".into(),
            b_extensions: "'roster', 'version'".into(),
            b_extra_toml: "[hosts.\"b.test\".version]\nshow_os = true".into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("alice", PASSWORD)?;
    pair.b.create_account("bob", PASSWORD)?;
    let mut a = pair.a.connect("alice", PASSWORD, "desk")?;
    let mut b = pair.b.connect("bob", PASSWORD, "phone")?;
    a.send(
        "<iq type='get' id='remote-version' to='b.test'><query xmlns='jabber:iq:version'/></iq>",
    )?;
    let reply = iq_reply(
        &mut a,
        "remote-version",
        "result",
        "b.test",
        "alice@a.test/desk",
    )?;
    let query = reply.child("jabber:iq:version", "query")?;
    assert_eq!(query.child("jabber:iq:version", "name")?.text, "Lonewolf");
    assert_eq!(
        query.child("jabber:iq:version", "version")?.text,
        "integration-test"
    );
    assert_eq!(
        query.child("jabber:iq:version", "os")?.text,
        std::env::consts::OS
    );
    b.send(
        "<iq type='get' id='local-version' to='a.test'><query xmlns='jabber:iq:version'/></iq>",
    )?;
    stanza_error(
        &iq_reply(
            &mut b,
            "local-version",
            "error",
            "a.test",
            "bob@b.test/phone",
        )?,
        "service-unavailable",
    )?;
    traffic(
        &pair,
        "remote_software_version_follows_each_servers_settings",
        [0, 2, 0],
        [0, 2, 0],
    )?;
    a.close()?;
    b.close()?;
    pair.stop()
}

#[test]
fn remote_private_xml_requests_are_forbidden() -> TestResult {
    for (ad, an, bd, bn) in DIRECTIONS {
        let mut options = workflow_options();
        options.a_extensions = "'roster'".into();
        options.b_extensions = "'roster', 'private'".into();
        let mut pair = FederatedPair::start(ad, bd, options)?;
        pair.a.create_account(an, PASSWORD)?;
        pair.b.create_account(bn, PASSWORD)?;
        let aj = format!("{an}@{ad}");
        let bj = format!("{bn}@{bd}");
        let mut a = pair.a.connect(an, PASSWORD, "desk")?;
        let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
        b.send("<iq type='set' id='original'><query xmlns='jabber:iq:private'><n xmlns='urn:n'>original</n></query></iq>")?;
        b.expect_xml(&format!(
            "<iq xmlns='jabber:client' type='result' id='original' to='{bj}/phone'/>"
        ))?;
        let full = format!("{bj}/phone");
        for (kind, target, payload) in [
            ("get", bj.as_str(), "<n xmlns='urn:n'/>"),
            ("set", bj.as_str(), "<n xmlns='urn:n'>remote</n>"),
            ("get", full.as_str(), "<n xmlns='urn:n'/>"),
            ("set", bd, "<n xmlns='urn:n'>remote</n>"),
        ] {
            a.send(&format!("<iq type='{kind}' id='remote' to='{target}'><query xmlns='jabber:iq:private'>{payload}</query></iq>"))?;
            let reply = iq_reply(&mut a, "remote", "error", target, &format!("{aj}/desk"))?;
            stanza_error(&reply, "forbidden")?;
            assert_eq!(reply.children.len(), 1);
        }
        barrier(&mut b)?;
        b.send("<iq type='get' id='own'><query xmlns='jabber:iq:private'><n xmlns='urn:n'/></query></iq>")?;
        b.expect_xml(&format!("<iq xmlns='jabber:client' type='result' id='own' to='{bj}/phone'><query xmlns='jabber:iq:private'><n xmlns='urn:n' xml:lang='' xml:space='default'>original</n></query></iq>"))?;
        traffic(
            &pair,
            "remote_private_xml_requests_are_forbidden",
            [0, 4, 0],
            [0, 4, 0],
        )?;
        a.close()?;
        b.close()?;
        pair.stop()?;
    }
    Ok(())
}

#[test]
fn private_xml_requests_to_remote_jids_never_leave_the_server() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: "'roster', 'private'".into(),
            b_extensions: "'roster', 'private'".into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("alice", PASSWORD)?;
    let mut a = pair.a.connect("alice", PASSWORD, "desk")?;
    for (kind, target) in [
        ("get", "bob@b.test"),
        ("set", "bob@b.test/phone"),
        ("set", "b.test"),
    ] {
        a.send(&format!("<iq type='{kind}' id='local' to='{target}'><query xmlns='jabber:iq:private'><n xmlns='urn:n'>1</n></query></iq>"))?;
        let reply = iq_reply(&mut a, "local", "error", target, "alice@a.test/desk")?;
        stanza_error(&reply, "forbidden")?;
        assert_eq!(reply.children.len(), 1);
    }
    traffic(
        &pair,
        "private_xml_requests_to_remote_jids_never_leave_the_server",
        [0, 0, 0],
        [0, 0, 0],
    )?;
    a.close()?;
    pair.stop()?;
    Ok(())
}

#[test]
fn vcard_stored_with_many_declarations_gets_a_resource_constraint_error_at_the_relay_and_keeps_the_link()
-> TestResult {
    let (ad, an, bd, bn) = DIRECTIONS[0];
    let mut pair = FederatedPair::start(ad, bd, workflow_options())?;
    pair.a.create_account(an, PASSWORD)?;
    let bj = format!("{bn}@{bd}");
    let declarations: String = (0..100)
        .map(|index| format!(" xmlns:p{index}='urn:p:{index}'"))
        .collect();
    let stored = format!(
        "<vCard xmlns='vcard-temp'{declarations} xml:lang='' xml:space='default'><FN>Stored name</FN></vCard>"
    );
    pair.reseed_b(|path| fixtures::seed(path, &[(&bj, stored.as_bytes())]))?;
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
