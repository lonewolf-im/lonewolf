// SPDX-License-Identifier: Apache-2.0

use std::net::Ipv4Addr;

use crate::support::federation::workflow::{ACCOUNTS, iq_reply, stanza_error, workflow_options};
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult};

use super::{CLIENT, DISCO_INFO, DISCO_ITEMS, assert_service_info};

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
