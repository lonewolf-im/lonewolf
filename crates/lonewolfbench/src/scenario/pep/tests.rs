// SPDX-License-Identifier: Apache-2.0

use super::{super::setup::Setup, *};
use crate::{
    client::{ReceivedEvent, ReceivedKind},
    run::{events::RunEvent, tests::context},
};
use std::collections::VecDeque;
use tokio::time::Instant;

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn received(index: u32, kind: ReceivedKind) -> RunEvent {
    RunEvent::Received {
        index,
        event: ReceivedEvent {
            at: Instant::now(),
            kind,
        },
    }
}

fn published(index: u32) -> RunEvent {
    received(index, ReceivedKind::Published { correlation: None })
}

fn request(index: u32) -> RunEvent {
    received(index, ReceivedKind::CapabilitiesRequest { id: "7".into() })
}

fn item(index: u32, owner: u32, newest: bool) -> RunEvent {
    received(
        index,
        ReceivedKind::Notification {
            correlation: None,
            owner: Some(owner),
            newest,
            valid: true,
        },
    )
}

#[test]
fn every_node_has_an_item_before_sessions_arrive_and_get_the_items_of_their_group() -> TestResult {
    let (groups, members) = (3, 5);
    let mut setup = PepSetup::new(groups, members);
    let mut actions = Vec::new();
    setup.begin(&mut actions);
    let mut pending: VecDeque<_> = actions.drain(..).collect();
    let (mut publishes, mut arrivals) = (0, 0);
    while let Some((account, action)) = pending.pop_front() {
        assert!(!setup.is_done());
        assert!(pending.len() < 4);
        match action {
            Action::Publish => {
                assert_eq!((account, arrivals), (publishes, 0));
                publishes += 1;
                setup.observe(&published(account), &mut actions)?;
            }
            Action::Arrive => {
                assert_eq!((account, publishes), (arrivals, groups * members));
                arrivals += 1;
                setup.observe(&request(account), &mut actions)?;
                assert_eq!(actions.pop(), Some((account, Action::Describe("7".into()))));
                let first = account / members * members;
                for owner in (first..first + members).rev() {
                    assert!(actions.is_empty());
                    setup.observe(&item(account, owner, true), &mut actions)?;
                }
            }
            Action::Describe(_) => return Err("capabilities".into()),
        }
        pending.extend(actions.drain(..));
    }
    assert!(setup.is_done());
    assert_eq!(arrivals, groups * members);
    Ok(())
}

#[test]
fn every_setup_failure_has_its_own_context() -> TestResult {
    let filled: Vec<_> = (0..4).map(published).collect();
    let arrived: Vec<_> = (0..4).map(published).chain([item(0, 1, true)]).collect();
    let now = Instant::now();
    for (prepare, event, context) in [
        (
            &filled[..0],
            received(
                0,
                ReceivedKind::StanzaError {
                    correlation: None,
                    condition: "not-acceptable",
                },
            ),
            "pep_setup_refused",
        ),
        (
            &filled[..],
            RunEvent::ConnectionClosed { index: 1, at: now },
            "pep_setup_disconnected",
        ),
        (
            &filled[..],
            received(1, ReceivedKind::StreamError),
            "pep_setup_disconnected",
        ),
        (
            &filled[..],
            RunEvent::Invalid { index: 1, at: now },
            "pep_setup_unexpected",
        ),
        (
            &filled[..],
            received(1, ReceivedKind::Unexpected),
            "pep_setup_unexpected",
        ),
        (&filled[..1], published(0), "pep_setup_unexpected"),
        (&filled[..], published(0), "pep_setup_unexpected"),
        (&filled[..1], request(0), "pep_setup_unexpected"),
        (&filled[..1], item(0, 1, true), "pep_setup_unexpected"),
        (&filled[..1], item(0, 1, false), "pep_setup_unexpected"),
        (&filled[..], item(0, 2, false), "pep_setup_unexpected"),
        (&filled[..], item(0, 2, true), "pep_setup_unexpected"),
        (&arrived[..], item(0, 1, true), "pep_setup_unexpected"),
        (
            &filled[..],
            received(
                0,
                ReceivedKind::Notification {
                    correlation: None,
                    owner: Some(1),
                    newest: true,
                    valid: false,
                },
            ),
            "pep_setup_unexpected",
        ),
    ] {
        let mut setup = PepSetup::new(2, 2);
        let mut actions = Vec::new();
        setup.begin(&mut actions);
        for event in prepare {
            setup.observe(event, &mut actions)?;
        }
        let failure = setup.observe(&event, &mut actions).err();
        assert_eq!(
            failure.map(|error| error.context()),
            Some(context),
            "{event:?}"
        );
    }
    Ok(())
}

#[test]
fn a_session_that_has_every_newest_item_gets_no_other() -> TestResult {
    let mut setup = PepSetup::new(1, 2);
    let mut actions = Vec::new();
    setup.begin(&mut actions);
    for event in [
        published(0),
        published(1),
        item(0, 0, true),
        item(0, 1, true),
    ] {
        setup.observe(&event, &mut actions)?;
    }
    let failure = setup.observe(&item(0, 1, true), &mut actions).err();
    assert_eq!(
        failure.map(|error| error.context()),
        Some("pep_setup_unexpected")
    );
    Ok(())
}

#[test]
fn a_late_notification_of_a_first_item_does_not_replace_the_newest_item() -> TestResult {
    let mut setup = PepSetup::new(1, 2);
    let mut actions = Vec::new();
    setup.begin(&mut actions);
    for event in [
        published(0),
        published(1),
        item(0, 1, false),
        item(0, 0, true),
        item(0, 1, true),
        item(0, 1, false),
        item(1, 0, true),
    ] {
        setup.observe(&event, &mut actions)?;
        assert!(!setup.is_done());
    }
    setup.observe(&item(1, 1, true), &mut actions)?;
    assert!(setup.is_done());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_server_that_never_answers_fails_at_the_setup_deadline() -> TestResult {
    let (mut context, _signal) = context(2)?;
    for _ in 0..2 {
        context.connections.simulated_messages();
    }
    let failure = settle(&mut context, PepSetup::new(1, 2), "localhost", "xxx")
        .await
        .err();
    assert_eq!(
        failure.map(|error| error.context()),
        Some("pep_setup_deadline")
    );
    Ok(())
}
