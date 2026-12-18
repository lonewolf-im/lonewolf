// SPDX-License-Identifier: Apache-2.0

use std::time::{Duration, Instant};

use crate::support::{C2sSuite, Client, Signal, TestResult};

use super::occupants::forwarded;
use super::persistence::persistent_room;
use super::{
    ALICE, BOB, BODY, CAROL, CLIENT, FIRSTWITCH, MUC_USER, ROOM, SECONDWITCH, STANZAS, THIRDWITCH,
    alice, assert_refusal, create, depart, enter_as_participant, enter_with_history,
    expect_refusal, groupchat, item, join, open, presence, room_with_bob, stanza_error, statuses,
    unavailable, user,
};

const VERSION: &str = "<query xmlns='jabber:iq:version'/>";

fn say(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='{id}'><body>{BODY}</body></message>"
    ))
}

fn bounce(client: &mut Client, id: &str) -> TestResult {
    client.send(&format!(
        "<message type='error' to='{FIRSTWITCH}' id='{id}'>{}</message>",
        stanza_error("cancel", "service-unavailable")
    ))
}

#[test]
fn occupant_whose_client_answers_with_a_delivery_error_is_removed_and_joins_again() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    say(&mut alice, "unheard")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "unheard"))?;
    bob.expect_xml(&groupchat(FIRSTWITCH, BOB, "unheard"))?;
    bounce(&mut bob, "unheard")?;
    bob.expect_xml(&unavailable(
        THIRDWITCH,
        BOB,
        &item("none", "none", None),
        &[110, 333],
    ))?;
    alice.expect_xml(&unavailable(
        THIRDWITCH,
        ALICE,
        &item("none", "none", Some(BOB)),
        &[333],
    ))?;
    suite.wait_for_metric("lonewolf_muc_departures_total{reason=\"error_reply\"} 1")?;

    enter_with_history(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
        &[groupchat(FIRSTWITCH, BOB, "unheard")],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_whose_client_answers_replayed_history_with_a_delivery_error_stays() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    say(&mut alice, "earlier")?;
    alice.expect_xml(&groupchat(FIRSTWITCH, ALICE, "earlier"))?;
    enter_with_history(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
        &[groupchat(FIRSTWITCH, BOB, "earlier")],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;

    bounce(&mut bob, "earlier")?;

    say(&mut bob, "still-here")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "still-here"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupant_whose_client_refuses_a_request_with_service_unavailable_stays() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    alice.send(&format!(
        "<iq type='get' to='{THIRDWITCH}' id='version1'>{VERSION}</iq>"
    ))?;
    let id = forwarded(&mut bob, |id| {
        format!(
            "<iq xmlns='{CLIENT}' type='get' id='{id}' from='{FIRSTWITCH}' to='{BOB}'>{VERSION}</iq>"
        )
    })?;
    let refusal = stanza_error("cancel", "service-unavailable");
    bob.send(&format!(
        "<iq type='error' to='{FIRSTWITCH}' id='{id}'>{refusal}</iq>"
    ))?;
    expect_refusal(
        &mut alice,
        &format!(
            "<iq xmlns='{CLIENT}' type='error' id='version1' from='{THIRDWITCH}' to='{ALICE}'>{refusal}</iq>"
        ),
    )?;

    say(&mut bob, "still-here")?;
    for (client, to) in [(&mut alice, ALICE), (&mut bob, BOB)] {
        client.expect_xml(&groupchat(THIRDWITCH, to, "still-here"))?;
    }

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn occupants_get_their_own_shutdown_notice_before_their_streams_close() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;

    std::thread::scope(|scope| -> TestResult {
        let stopped = scope.spawn(|| suite.stop().map_err(|error| error.to_string()));
        alice.expect_xml(&unavailable(
            FIRSTWITCH,
            ALICE,
            &item("owner", "none", Some(ALICE)),
            &[110, 332],
        ))?;
        alice.expect_stream_error("system-shutdown")?;
        bob.expect_xml(&unavailable(
            THIRDWITCH,
            BOB,
            &item("none", "none", None),
            &[110, 332],
        ))?;
        bob.expect_stream_error("system-shutdown")?;
        stopped.join().map_err(|_| "shutdown thread panicked")??;
        Ok(())
    })
}

#[test]
fn server_with_rooms_stops_without_waiting_for_the_closing_bound() -> TestResult {
    let mut suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let cauldron = "cauldron@conference.localhost/secondwitch";
    create(&mut carol, CAROL, cauldron)?;

    let elapsed = std::thread::scope(|scope| -> TestResult<Duration> {
        let stopped = scope.spawn(|| {
            let started = Instant::now();
            suite
                .stop()
                .map(|()| started.elapsed())
                .map_err(|error| error.to_string())
        });
        for (client, occupant, real, affiliation) in [
            (&mut alice, FIRSTWITCH, ALICE, "owner"),
            (&mut bob, THIRDWITCH, BOB, "none"),
            (&mut carol, cauldron, CAROL, "owner"),
        ] {
            let jid = (affiliation == "owner").then_some(real);
            client.expect_xml(&unavailable(
                occupant,
                real,
                &item(affiliation, "none", jid),
                &[110, 332],
            ))?;
            client.expect_stream_error("system-shutdown")?;
        }
        Ok(stopped.join().map_err(|_| "shutdown thread panicked")??)
    })?;
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    Ok(())
}

#[test]
fn occupants_keep_their_order_and_queues_stay_bounded_while_one_stops_reading() -> TestResult {
    const BUSY: &str = "lonewolf_router_service_stanzas_total{outcome=\"busy\"}";
    const REFUSED: &str = "lonewolf_muc_command_refusals_total{reason=\"room_queue\"}";
    const HEAP: &str = "lonewolf_stanza_pool_heap_allocations_total 0";
    const BATCH: usize = 32;
    const LIMIT: usize = 2048;
    const BURST: usize = 320;
    const ROOM_QUEUE: usize = 256;
    let mut suite = C2sSuite::with_extensions_limits_and_setup(
        "'disco', 'muc', 'test-precommit-iq'",
        "incoming_stanzas_per_connection = { per_second = 1_000_000, burst = 1_000_000 }\nincoming_xml_per_connection = { bytes_per_second = 1_073_741_824, burst_bytes = 1_073_741_824 }",
        |_| Ok(()),
    )?;
    suite.use_default_stanza_pool()?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    let mut dave = user(&suite, "dave", "cave")?;
    persistent_room(&mut alice, &[])?;
    enter_as_participant(
        &mut bob,
        BOB,
        THIRDWITCH,
        &[presence(
            FIRSTWITCH,
            BOB,
            &item("owner", "moderator", None),
            &[],
        )],
    )?;
    alice.expect_xml(&presence(
        THIRDWITCH,
        ALICE,
        &item("none", "participant", Some(BOB)),
        &[],
    ))?;
    join(&mut carol, SECONDWITCH)?;
    alice.expect_xml(&presence(
        SECONDWITCH,
        ALICE,
        &item("none", "participant", Some(CAROL)),
        &[],
    ))?;
    bob.expect_xml(&presence(
        SECONDWITCH,
        BOB,
        &item("none", "participant", None),
        &[],
    ))?;

    let padding = "x".repeat(4096);
    let reflected = |index: usize, to: &str| {
        format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='run{index}' from='{FIRSTWITCH}' to='{to}'><body>{padding}</body></message>"
        )
    };
    let run = |first: usize, alice: &mut Client, bob: &mut Client| -> TestResult {
        let batch: String = (first..first + BATCH)
            .map(|index| {
                format!(
                    "<message type='groupchat' to='{ROOM}' id='run{index}'><body>{padding}</body></message>"
                )
            })
            .collect();
        alice.send(&batch)?;
        for index in first..first + BATCH {
            alice.expect_xml(&reflected(index, ALICE))?;
        }
        for index in first..first + BATCH {
            bob.expect_xml(&reflected(index, BOB))?;
        }
        Ok(())
    };
    let mut sent = 0;
    while sent < LIMIT && (sent == 0 || suite.metric_value(BUSY)? == 0) {
        run(sent, &mut alice, &mut bob)?;
        sent += BATCH;
    }
    assert!(
        suite.metric_value(BUSY)? > 0,
        "{sent} messages never filled the queue of the occupant who stopped reading"
    );
    run(sent, &mut alice, &mut bob)?;

    // The held storage writer stalls the room on the subject change of its persistent record.
    dave.send("<iq type='set' id='stalled'><stall xmlns='urn:lonewolf:test:precommit'/></iq>")?;
    suite.wait_for_signal(Signal::PrecommitHandlerWaiting, 1)?;
    let topic = "<subject>Fire Burn and Cauldron Bubble!</subject>";
    let burst: String = (0..BURST)
        .map(|index| {
            format!(
                "<presence to='{FIRSTWITCH}' id='away{index}'><status>{index}</status></presence>"
            )
        })
        .collect();
    alice.send(&format!(
        "<message type='groupchat' to='{ROOM}' id='topic'>{topic}</message>{burst}<message type='groupchat' to='{ROOM}' id='late'><body>{BODY}</body></message>"
    ))?;
    let error = stanza_error("wait", "resource-constraint");
    let refusal = |index: usize| {
        format!(
            "<presence xmlns='{CLIENT}' type='error' id='away{index}' from='{FIRSTWITCH}' to='{ALICE}'>{error}</presence>"
        )
    };
    let first = alice.receive()?;
    let accepted = first
        .attribute("id")
        .and_then(|id| id.strip_prefix("away"))
        .and_then(|index| index.parse::<usize>().ok())
        .ok_or_else(|| format!("{first:?}"))?;
    // The subject change can still hold one place in the queue when the burst arrives.
    assert!(
        (ROOM_QUEUE - 1..=ROOM_QUEUE).contains(&accepted),
        "{accepted} presence changes waited for the room"
    );
    assert_refusal(first, &refusal(accepted))?;
    for index in accepted + 1..BURST {
        expect_refusal(&mut alice, &refusal(index))?;
    }
    expect_refusal(
        &mut alice,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='late' from='{ROOM}' to='{ALICE}'>{error}</message>"
        ),
    )?;
    let refused = BURST - accepted + 1;
    suite.wait_for_metric(&format!("{REFUSED} {refused}"))?;

    bob.send("<iq type='get' to='localhost' id='release'><release xmlns='urn:lonewolf:test:precommit'/></iq>")?;
    bob.expect_xml(&format!(
        "<iq xmlns='{CLIENT}' type='result' id='release' from='localhost' to='{BOB}'/>"
    ))?;
    dave.expect_xml(
        "<iq xmlns='jabber:client' type='result' id='stalled' to='dave@localhost/cave'/>",
    )?;
    for (client, to, jid, codes) in [
        (&mut alice, ALICE, Some(ALICE), statuses(&[110])),
        (&mut bob, BOB, None, String::new()),
    ] {
        client.expect_xml(&format!(
            "<message xmlns='{CLIENT}' type='groupchat' id='topic' from='{FIRSTWITCH}' to='{to}'>{topic}</message>"
        ))?;
        let owner = item("owner", "moderator", jid);
        for index in 0..accepted {
            client.expect_xml(&format!(
                "<presence xmlns='{CLIENT}' from='{FIRSTWITCH}' to='{to}'><status>{index}</status><x xmlns='{MUC_USER}'>{owner}{codes}</x></presence>"
            ))?;
        }
    }
    suite.wait_for_metric(HEAP)?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    dave.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn each_delivery_error_from_an_occupant_removes_it_with_status_333() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let moved = "xmpp:bob@other.example";

    for (error_type, condition, address) in [
        ("cancel", "gone", moved),
        ("cancel", "item-not-found", ""),
        ("wait", "recipient-unavailable", ""),
        ("modify", "redirect", moved),
        ("cancel", "remote-server-not-found", ""),
        ("wait", "remote-server-timeout", ""),
    ] {
        for (kind, sender) in [("message", ROOM), ("presence", FIRSTWITCH)] {
            enter_as_participant(
                &mut bob,
                BOB,
                THIRDWITCH,
                &[presence(
                    FIRSTWITCH,
                    BOB,
                    &item("owner", "moderator", None),
                    &[],
                )],
            )?;
            alice.expect_xml(&presence(
                THIRDWITCH,
                ALICE,
                &item("none", "participant", Some(BOB)),
                &[],
            ))?;

            bob.send(&format!(
                "<{kind} type='error' to='{sender}'><error type='{error_type}'><{condition} xmlns='{STANZAS}'>{address}</{condition}></error></{kind}>"
            ))?;
            bob.expect_xml(&unavailable(
                THIRDWITCH,
                BOB,
                &item("none", "none", None),
                &[110, 333],
            ))
            .map_err(|error| format!("{kind} {condition}: {error}"))?;
            alice.expect_xml(&unavailable(
                THIRDWITCH,
                ALICE,
                &item("none", "none", Some(BOB)),
                &[333],
            ))?;
        }
    }

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}
