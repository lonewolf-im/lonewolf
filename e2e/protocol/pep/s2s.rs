// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult};

use super::fixtures::{
    EXTENSIONS, TUNE, assert_refused, publish, publishing, receive_raw, request,
};

#[test]
fn a_remote_stranger_cannot_tell_a_service_from_a_missing_account() -> TestResult {
    let mut pair = FederatedPair::start(
        "a.test",
        "b.test",
        PairOptions {
            a_extensions: "'roster'".into(),
            b_extensions: EXTENSIONS.into(),
            ..PairOptions::default()
        },
    )?;
    pair.a.create_account("romeo", PASSWORD)?;
    pair.b.create_account("alice", PASSWORD)?;
    let mut romeo = pair.a.connect("romeo", PASSWORD, "desk")?;
    let mut alice = pair.b.connect("alice", PASSWORD, "desk")?;
    publish(&mut alice, "tune", "1", TUNE)?;
    for (kind, actions) in [
        ("set", publishing("tune", "2", TUNE)),
        (
            "set",
            "<retract node='tune'><item id='1'/></retract>".into(),
        ),
        ("get", "<items node='tune'/>".into()),
        ("get", "<items node='missing'/>".into()),
    ] {
        romeo.send(&request(kind, Some("alice@b.test"), &actions))?;
        let hidden = receive_raw(&mut romeo)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        romeo.send(&request(kind, Some("ghost@b.test"), &actions))?;
        let missing = receive_raw(&mut romeo)?;
        assert_eq!(hidden, missing.replace("ghost@", "alice@"));
    }

    alice.send("<presence type='subscribed' to='romeo@a.test'/>")?;
    crate::support::barrier(&mut alice)?;
    romeo.send("<presence type='subscribe' to='alice@b.test'/>")?;
    romeo.send(&request(
        "get",
        Some("alice@b.test"),
        "<items node='tune'/>",
    ))?;
    let mut reply = romeo.receive()?;
    while reply.name == "presence" {
        reply = romeo.receive()?;
    }
    assert_refused(&reply, ("auth", "forbidden", None))?;
    romeo.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}
