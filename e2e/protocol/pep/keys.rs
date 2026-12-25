// SPDX-License-Identifier: Apache-2.0

use crate::support::xml::Element;
use crate::support::{C2sSuite, TestResult, mutually_subscribe};

use super::fixtures::{
    Refusal, TUNE, close, configuration_form, expect_items, expect_news, expect_refusal,
    expect_settings, item_with, manage, publish, publish_options, publish_with, publishing,
    receive_raw, request, retrieve_from, stored, user, want,
};

const DEVICES: &str = "eu.siacs.conversations.axolotl.devicelist";
const BUNDLE: &str = "eu.siacs.conversations.axolotl.bundles:31415";
const KEYS: &str = "<bundle xmlns='eu.siacs.conversations.axolotl'><signedPreKeyPublic signedPreKeyId='1'>QUJD</signedPreKeyPublic><identityKey>REVG</identityKey><prekeys><preKeyPublic preKeyId='1'>R0hJ</preKeyPublic></prekeys></bundle>";
const ALICE: &str = "alice@localhost";
const DESK: &str = "alice@localhost/desk";
const BOB: &str = "bob@localhost/desk";
const TO_BOB: [&str; 3] = [ALICE, BOB, DESK];
const CONFLICT: Refusal<'_> = ("cancel", "conflict", Some("precondition-not-met"));

fn device_list(ids: &[u32]) -> String {
    let devices: String = ids
        .iter()
        .map(|id| format!("<device id='{id}'/>"))
        .collect();
    format!("<list xmlns='eu.siacs.conversations.axolotl'>{devices}</list>")
}

/// The submission of a client that sends back every field of the form that it read, with one value changed.
fn filled_in(form: &Element, var: &str, value: &str) -> TestResult<String> {
    let fields: String = form
        .child("jabber:x:data", "x")?
        .children
        .iter()
        .filter(|child| child.name == "field")
        .map(|field| {
            let name = field.attribute("var").unwrap_or_default();
            let values: String = if name == var {
                format!("<value>{value}</value>")
            } else {
                let values = field.children.iter().filter(|child| child.name == "value");
                values
                    .map(|kept| format!("<value>{}</value>", kept.text))
                    .collect()
            };
            format!("<field var='{name}'>{values}</field>")
        })
        .collect();
    Ok(format!(
        "<configure node='{DEVICES}'><x xmlns='jabber:x:data' type='submit'>{fields}</x></configure>"
    ))
}

#[test]
fn a_client_opens_its_device_list_and_publishes_keys_that_anyone_can_fetch() -> TestResult {
    let suite = C2sSuite::start()?;
    let mut alice = user(&suite, "alice")?;
    let mut bob = user(&suite, "bob")?;
    let mut stranger = user(&suite, "stranger")?;
    mutually_subscribe(&mut alice, "alice", &mut bob, "bob")?;
    want(&mut bob, BOB, &[DEVICES], &[])?;

    let first = device_list(&[31415]);
    publish(&mut alice, DEVICES, "current", &first)?;
    expect_news(&mut bob, TO_BOB, &item_with(DEVICES, "current", &first))?;
    expect_settings(
        &mut alice,
        DEVICES,
        &[("pubsub#access_model", &["presence"])],
    )?;

    let both = device_list(&[31415, 27183]);
    let open = publish_options(&[("pubsub#access_model", "open")]);
    let publication = format!("{}{open}", publishing(DEVICES, "current", &both));
    expect_refusal(&mut alice, "set", &publication, CONFLICT)?;
    let kept = |payload| format!("<item id='current'>{}</item>", stored(payload));
    expect_items(&mut alice, DEVICES, &kept(&first))?;
    let form = configuration_form(&mut alice, Some(DEVICES))?;
    manage(
        &mut alice,
        &filled_in(&form, "pubsub#access_model", "open")?,
    )?;
    publish_with(&mut alice, DEVICES, "current", &both, &open)?;
    let devices = item_with(DEVICES, "current", &both);
    expect_news(&mut bob, TO_BOB, &devices)?;
    publish_with(&mut alice, BUNDLE, "current", KEYS, &open)?;

    bob.send("<presence type='unavailable'/>")?;
    want(&mut bob, BOB, &[DEVICES], &[(ALICE, DESK, devices)])?;

    for (node, payload) in [(DEVICES, both.as_str()), (BUNDLE, KEYS)] {
        let items = format!("<items node='{node}'/>");
        let page = retrieve_from(&mut stranger, Some(ALICE), &items)?;
        page.items.assert_xml(&format!(
            "<items xmlns='http://jabber.org/protocol/pubsub' node='{node}'>{}</items>",
            kept(payload)
        ))?;
    }
    publish(&mut alice, "tune", "1", TUNE)?;
    let mut ask = |owner| {
        stranger.send(&request("get", Some(owner), "<items node='tune'/>"))?;
        receive_raw(&mut stranger)
    };
    let hidden = ask(ALICE)?;
    assert!(hidden.contains("<service-unavailable "), "{hidden}");
    assert_eq!(hidden, ask("ghost@localhost")?.replace("ghost@", "alice@"));
    close([alice, bob, stranger])
}
