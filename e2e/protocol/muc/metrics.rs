// SPDX-License-Identifier: Apache-2.0

use crate::support::{C2sSuite, TestResult};

use super::affiliations::{affiliate, ban, forbidden_join, grant, registration_required};
use super::config::{MEMBERSONLY, PROTECTED, SECRET, field, notice_from, result_from, submit_to};
use super::invitations::invite_in;
use super::moderation::{REASON, changed, role, room_with_bob_and_carol, set_roles};
use super::nicknames::{register, registration_approval_form, unregister};
use super::{
    ALICE, BOB, CAROL, CLIENT, FIRSTWITCH, MUC, MUC_OWNER, MUC_USER, OTHER_HOST, ROOM, SECONDWITCH,
    THIRDWITCH, alice, create, depart, expect_refusal, item, open, presence_refusal, refused_join,
    room_with_bob, stanza_error, unavailable, user,
};

const OTHER_FIRSTWITCH: &str = "room@conference.other.localhost/firstwitch";

fn wait_for_samples(suite: &C2sSuite, samples: &[&str]) -> TestResult<String> {
    suite.wait_for_metrics(&samples.join(", "), |body| {
        samples
            .iter()
            .all(|sample| body.lines().any(|line| line == *sample))
    })
}

fn destroyed(from: &str, to: &str, jid: Option<&str>) -> String {
    format!(
        "<presence xmlns='{CLIENT}' type='unavailable' from='{from}' to='{to}'><x xmlns='{MUC_USER}'>{}<destroy/><status code='110'/></x></presence>",
        item("none", "none", jid)
    )
}

#[test]
fn joins_and_leaves_move_the_room_and_occupant_gauges() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let body = wait_for_samples(
        &suite,
        &["lonewolf_muc_rooms 0", "lonewolf_muc_occupants 0"],
    )?;
    assert!(!body.contains("lonewolf_muc_joins_total"), "{body}");

    let (mut alice, mut bob) = room_with_bob(&suite)?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_rooms 1",
            "lonewolf_muc_occupants 2",
            "lonewolf_muc_joins_total{outcome=\"admitted\"} 2",
        ],
    )?;

    depart(&mut bob, THIRDWITCH, &mut [&mut alice])?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_occupants 1",
            "lonewolf_muc_departures_total{reason=\"left\"} 1",
        ],
    )?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_rooms 0",
            "lonewolf_muc_occupants 0",
            "lonewolf_muc_departures_total{reason=\"left\"} 2",
        ],
    )?;
    bob.close()?;
    alice.close()
}

#[test]
fn refused_joins_are_counted_by_outcome() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    let mut carol = user(&suite, "carol", "tablet")?;
    create(&mut alice, ALICE, FIRSTWITCH)?;
    submit_to(
        &mut alice,
        ROOM,
        "protect",
        &[field(PROTECTED, &["1"]), field(SECRET, &["cauldronburn"])],
    )?;
    alice.expect_xml(&result_from(ROOM, ALICE, "protect"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;

    bob.send(&format!(
        "<presence to='{THIRDWITCH}' id='wrong1'><x xmlns='{MUC}'><password>cauldronburnt</password></x></presence>"
    ))?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "wrong1",
            THIRDWITCH,
            BOB,
            &stanza_error("auth", "not-authorized"),
        ),
    )?;

    affiliate(&mut alice, "ban1", &ban("carol@localhost", REASON))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "ban1"))?;
    refused_join(&mut carol, "banned1", SECONDWITCH)?;
    expect_refusal(&mut carol, &forbidden_join("banned1", SECONDWITCH, CAROL))?;

    bob.send(&format!(
        "<presence to='{FIRSTWITCH}' id='taken1'><x xmlns='{MUC}'><password>cauldronburn</password></x></presence>"
    ))?;
    expect_refusal(
        &mut bob,
        &presence_refusal(
            "taken1",
            FIRSTWITCH,
            BOB,
            &stanza_error("cancel", "conflict"),
        ),
    )?;

    submit_to(&mut alice, ROOM, "closed", &[field(MEMBERSONLY, &["1"])])?;
    alice.expect_xml(&result_from(ROOM, ALICE, "closed"))?;
    alice.expect_xml(&notice_from(ROOM, ALICE))?;
    refused_join(&mut bob, "closed1", THIRDWITCH)?;
    expect_refusal(&mut bob, &registration_required("closed1", THIRDWITCH, BOB))?;

    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_joins_total{outcome=\"admitted\"} 1",
            "lonewolf_muc_joins_total{outcome=\"banned\"} 1",
            "lonewolf_muc_joins_total{outcome=\"members_only\"} 1",
            "lonewolf_muc_joins_total{outcome=\"password\"} 1",
            "lonewolf_muc_joins_total{outcome=\"nickname_conflict\"} 1",
            "lonewolf_muc_occupants 1",
        ],
    )?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn kicks_and_destruction_are_counted_as_departures() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob, mut carol) = room_with_bob_and_carol(&suite)?;

    set_roles(&mut alice, "kick1", &role("thirdwitch", "none"))?;
    let kicked = |jid| changed("none", "none", jid, Some("firstwitch"), None);
    bob.expect_xml(&unavailable(THIRDWITCH, BOB, &kicked(None), &[110, 307]))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "kick1"))?;
    alice.expect_xml(&unavailable(THIRDWITCH, ALICE, &kicked(Some(BOB)), &[307]))?;
    carol.expect_xml(&unavailable(THIRDWITCH, CAROL, &kicked(None), &[307]))?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_occupants 2",
            "lonewolf_muc_departures_total{reason=\"kicked\"} 1",
        ],
    )?;

    alice.send(&format!(
        "<iq type='set' to='{ROOM}' id='begone'><query xmlns='{MUC_OWNER}'><destroy/></query></iq>"
    ))?;
    alice.expect_xml(&destroyed(FIRSTWITCH, ALICE, Some(ALICE)))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "begone"))?;
    carol.expect_xml(&destroyed(SECONDWITCH, CAROL, None))?;

    let body = wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_rooms 0",
            "lonewolf_muc_occupants 0",
            "lonewolf_muc_departures_total{reason=\"kicked\"} 1",
            "lonewolf_muc_departures_total{reason=\"destroyed\"} 2",
        ],
    )?;
    assert!(
        !body.contains("lonewolf_muc_departures_total{reason=\"left\"}"),
        "{body}"
    );
    carol.close()?;
    bob.close()?;
    alice.close()
}

#[test]
fn two_hosts_with_conference_services_export_each_family_once() -> TestResult {
    let suite = C2sSuite::with_hosts(&format!(
        "[hosts.localhost]\nextensions=['disco', 'muc']\n[hosts.'other.localhost']\nextensions=['disco', 'muc']\n{OTHER_HOST}"
    ))?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    create(&mut bob, BOB, OTHER_FIRSTWITCH)?;
    depart(&mut bob, OTHER_FIRSTWITCH, &mut [])?;

    let body = wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_rooms 1",
            "lonewolf_muc_occupants 1",
            "lonewolf_muc_joins_total{outcome=\"admitted\"} 2",
            "lonewolf_muc_departures_total{reason=\"left\"} 1",
        ],
    )?;
    for family in [
        "lonewolf_muc_rooms",
        "lonewolf_muc_occupants",
        "lonewolf_muc_joins",
        "lonewolf_muc_departures",
    ] {
        let declared = format!("# TYPE {family} ");
        assert_eq!(
            body.lines()
                .filter(|line| line.starts_with(&declared))
                .count(),
            1,
            "{family} in {body}"
        );
    }
    assert!(
        body.lines()
            .filter(|line| line.starts_with("lonewolf_muc_"))
            .all(|line| !line.contains("localhost")),
        "{body}"
    );
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn invitations_count_what_rooms_sent_and_what_their_budget_refused() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    let invites = |first: usize, count: usize| -> String {
        (first..first + count)
            .map(|index| format!("<invite to='guest{index}@localhost'/>"))
            .collect()
    };
    for (id, first) in [("inv1", 0), ("inv2", 16)] {
        invite_in(&mut alice, ROOM, id, &invites(first, 16))?;
    }
    invite_in(&mut alice, ROOM, "inv3", &invites(32, 2))?;
    expect_refusal(
        &mut alice,
        &format!(
            "<message xmlns='{CLIENT}' type='error' id='inv3' from='{ROOM}' to='{ALICE}'>{}</message>",
            stanza_error("wait", "resource-constraint")
        ),
    )?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_invitations_total{outcome=\"sent\"} 32",
            "lonewolf_muc_invitations_total{outcome=\"rate_limited\"} 2",
        ],
    )?;
    depart(&mut alice, FIRSTWITCH, &mut [])?;
    alice.close()
}

#[test]
fn registrations_count_the_nicknames_that_users_reserved_and_released() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let mut alice = alice(&suite)?;
    let mut bob = user(&suite, "bob", "phone")?;
    open(&mut alice, ALICE, FIRSTWITCH)?;
    affiliate(&mut alice, "member", &grant("member", "bob@localhost"))?;
    alice.expect_xml(&result_from(ROOM, ALICE, "member"))?;

    for (id, nick) in [("one", "thirdwitch"), ("two", "hag"), ("same", "hag")] {
        register(&mut bob, ROOM, id, nick)?;
        bob.expect_xml(&result_from(ROOM, BOB, id))?;
    }
    unregister(&mut bob, ROOM, "release")?;
    bob.expect_xml(&result_from(ROOM, BOB, "release"))?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_registrations_total{outcome=\"reserved\"} 2",
            "lonewolf_muc_registrations_total{outcome=\"released\"} 1",
        ],
    )?;

    depart(&mut alice, FIRSTWITCH, &mut [])?;
    bob.close()?;
    alice.close()
}

#[test]
fn requests_for_a_membership_count_as_forwarded_dropped_or_rate_limited() -> TestResult {
    let suite = C2sSuite::with_extensions("'disco', 'muc'")?;
    let (mut alice, mut bob) = room_with_bob(&suite)?;
    let mut carol = user(&suite, "carol", "tablet")?;

    for id in ["forwarded", "repeated"] {
        register(&mut bob, ROOM, id, "thirdwitch")?;
        bob.expect_xml(&result_from(ROOM, BOB, id))?;
    }
    alice.expect_xml(&registration_approval_form(
        ROOM,
        ALICE,
        "bob@localhost",
        "thirdwitch",
    ))?;
    depart(&mut alice, FIRSTWITCH, &mut [&mut bob])?;
    register(&mut carol, ROOM, "dropped", "secondwitch")?;
    carol.expect_xml(&result_from(ROOM, CAROL, "dropped"))?;
    wait_for_samples(
        &suite,
        &[
            "lonewolf_muc_registrations_total{outcome=\"forwarded\"} 1",
            "lonewolf_muc_registrations_total{outcome=\"dropped\"} 1",
            "lonewolf_muc_registrations_total{outcome=\"rate_limited\"} 1",
        ],
    )?;

    depart(&mut bob, THIRDWITCH, &mut [])?;
    for mut client in [alice, bob, carol] {
        client.close()?;
    }
    Ok(())
}
