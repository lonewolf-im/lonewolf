// SPDX-License-Identifier: Apache-2.0

use super::{LONG_ID_BYTES, store_large_card};
use crate::support::component::{
    NAMESPACE,
    room::{CONFIG, DOMAIN, connect, ping, ping_result},
};
use crate::support::{C2sSuite, TestResult};

#[test]
fn a_large_vcard_without_room_for_the_request_id_gets_an_error_and_keeps_the_stream() -> TestResult
{
    let mut suite = C2sSuite::with_components_and_setup(
        CONFIG,
        "[hosts.localhost]\nextensions=['ping','vcard']",
        |_| Ok(()),
    )?;
    store_large_card(&suite)?;
    let mut component = connect(&suite)?;
    let long_id = "i".repeat(LONG_ID_BYTES);
    for (id, outcome) in [("short", "result"), (long_id.as_str(), "error")] {
        component.send(&format!(
            "<iq type='get' id='{id}' from='{DOMAIN}' to='alice@localhost'><vCard xmlns='vcard-temp'/></iq>"
        ))?;
        let reply = component.receive()?;
        reply.assert_name(NAMESPACE, "iq");
        assert_eq!(reply.attribute("type"), Some(outcome));
        assert!(reply.attribute("id") == Some(id));
        if outcome == "error" {
            let error = reply.child(NAMESPACE, "error")?;
            assert_eq!(error.attribute("type"), Some("cancel"));
            error.child("urn:ietf:params:xml:ns:xmpp-stanzas", "resource-constraint")?;
        }
    }
    ping(&mut component, "after")?;
    ping_result(&mut component, "after")?;
    component.close()?;
    suite.stop()
}
