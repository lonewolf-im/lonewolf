// SPDX-License-Identifier: Apache-2.0

use super::{HELLO, stamp, stanza_id, stored_ids};
use crate::support::federation::workflow::ACCOUNTS;
use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult};

fn options() -> PairOptions {
    PairOptions {
        b_extensions: "'mam'".into(),
        ..PairOptions::default()
    }
}

#[test]
fn a_message_from_another_server_carries_the_archive_id_of_its_recipient() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, options())?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let (aj, bj) = (format!("{an}@{ad}"), format!("{bn}@{bd}"));
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    let mut b = pair.b.connect(bn, PASSWORD, "phone")?;
    let claims = format!(
        "{}{}",
        stamp(&bj.to_uppercase(), "forged"),
        stamp(&aj, "own")
    );
    a.send(&format!(
        "<message type='chat' to='{bj}/phone' id='m1'>{HELLO}{claims}</message>"
    ))?;
    let received = b.receive()?;
    let claimed = received
        .children
        .iter()
        .filter(|child| child.name == "stanza-id")
        .map(|child| child.attribute("by"))
        .collect::<Vec<_>>();
    assert_eq!(claimed, [Some(&*aj), Some(&*bj)]);
    let id = received
        .children
        .last()
        .and_then(|child| child.attribute("id"))
        .ok_or("no ID")?
        .to_owned();

    b.send(&format!(
        "<message type='chat' to='{aj}/desk' id='m2'>{HELLO}</message>"
    ))?;
    let answer = a.receive()?;
    assert!(stanza_id(&answer, &aj).is_err());
    assert!(stanza_id(&answer, &bj).is_err());
    a.close()?;
    b.close()?;
    pair.stop()?;
    let stored = stored_ids(&mut pair.b, &bj)?;
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0], id);
    Ok(())
}

#[test]
fn an_error_to_another_server_does_not_show_whether_the_recipient_exists() -> TestResult {
    let (ad, an, bd, bn) = ACCOUNTS;
    let mut pair = FederatedPair::start(ad, bd, options())?;
    pair.a.create_account(an, PASSWORD)?;
    pair.b.create_account(bn, PASSWORD)?;
    let mut a = pair.a.connect(an, PASSWORD, "desk")?;
    for to in [format!("{bn}@{bd}"), format!("nobody@{bd}")] {
        a.send(&format!(
            "<message type='chat' to='{to}' id='m1'>{HELLO}</message>"
        ))?;
        let error = a.receive()?;
        assert_eq!(error.attribute("type"), Some("error"));
        assert_eq!(error.attribute("from"), Some(&*to));
        let children = error
            .children
            .iter()
            .map(|child| child.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(children, ["body", "error"]);
    }
    a.close()?;
    pair.stop()?;
    assert_eq!(stored_ids(&mut pair.b, &format!("{bn}@{bd}"))?.len(), 1);
    Ok(())
}
