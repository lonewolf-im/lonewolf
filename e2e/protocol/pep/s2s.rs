// SPDX-License-Identifier: Apache-2.0

use crate::support::federation::{FederatedPair, PairOptions};
use crate::support::{PASSWORD, TestResult};

use super::fixtures::{
    EXTENSIONS, OWNER, PUBSUB, TUNE, assert_refused, publish, publishing, receive_raw, request_in,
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
    for (namespace, kind, actions) in [
        (PUBSUB, "set", publishing("tune", "2", TUNE)),
        (
            PUBSUB,
            "set",
            "<retract node='tune'><item id='1'/></retract>".into(),
        ),
        (PUBSUB, "get", "<items node='tune'/>".into()),
        (PUBSUB, "get", "<items node='missing'/>".into()),
        (PUBSUB, "set", "<create node='tune'/>".into()),
        (OWNER, "get", "<configure node='tune'/>".into()),
        (OWNER, "get", "<configure node='missing'/>".into()),
        (OWNER, "get", "<default/>".into()),
        (OWNER, "set", "<purge node='tune'/>".into()),
        (OWNER, "set", "<delete node='tune'/>".into()),
    ] {
        romeo.send(&request_in(namespace, kind, Some("alice@b.test"), &actions))?;
        let hidden = receive_raw(&mut romeo)?;
        assert!(hidden.contains("<service-unavailable "), "{hidden}");
        romeo.send(&request_in(namespace, kind, Some("ghost@b.test"), &actions))?;
        let missing = receive_raw(&mut romeo)?;
        assert_eq!(hidden, missing.replace("ghost@", "alice@"));
    }

    alice.send("<presence type='subscribed' to='romeo@a.test'/>")?;
    crate::support::barrier(&mut alice)?;
    romeo.send("<presence type='subscribe' to='alice@b.test'/>")?;
    for (namespace, kind, actions) in [
        (PUBSUB, "get", "<items node='tune'/>"),
        (OWNER, "set", "<delete node='tune'/>"),
    ] {
        romeo.send(&request_in(namespace, kind, Some("alice@b.test"), actions))?;
        let mut reply = romeo.receive()?;
        while reply.name == "presence" {
            reply = romeo.receive()?;
        }
        assert_refused(&reply, ("auth", "forbidden", None))?;
    }
    romeo.close()?;
    alice.close()?;
    pair.stop()?;
    Ok(())
}
