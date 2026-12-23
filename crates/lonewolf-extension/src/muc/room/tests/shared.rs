// SPDX-License-Identifier: Apache-2.0

use super::affiliations::{affiliate, whole_list};
use super::{
    A, ALICE, BOB, CAROL, Rig, assert_invariants, command, decide_voice, forward, info, join,
    join_ranked, leave, moderated, moderation, nicks, presence, private, public, reals, roles,
    self_ping, submit, update_ranked, whois,
};
use crate::muc::room::{
    Affiliation, Change, Command, CommandKind, Event, InfoTarget, Occupant, PagePosition,
    PageRequest, Publicised, Reply, Role, Whois,
};

const BOB_PHONE: &str = "bob@localhost/phone";
const KEPT: &str = "<presence/>";

fn room_with_bob_twice() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB_PHONE, "bob"));
    rig
}

fn role_list(real: &str, role: Role) -> Command<A> {
    let page = PageRequest {
        paged: false,
        max: 256,
        position: PagePosition::Start,
        budget: 10_000,
    };
    command(real, CommandKind::RoleList { role, page })
}

fn shown(rig: &Rig, nick: &str) -> String {
    rig.room.nicks[nick].to_string()
}

fn real(occupant: Option<&Occupant>) -> Option<&str> {
    occupant.map(|occupant| &*occupant.member.real)
}

fn own(publicised: &Publicised) -> Vec<&str> {
    publicised
        .own
        .iter()
        .map(|occupant| &*occupant.member.real)
        .collect()
}

#[test]
fn a_second_session_of_the_user_joins_the_occupant_of_its_nickname() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    let first = rig.room.visits[BOB].number;

    let joined = rig.apply(join(BOB_PHONE, "bob"));
    assert_eq!(joined.change, Change::Joined);
    let Some(Event::Resynced {
        joiner,
        view,
        update: Some(update),
        ..
    }) = &joined.output.event
    else {
        panic!("expected the welcome of a session that joins an occupant");
    };
    assert_eq!(
        (&*joiner.member.real, joiner.member.shown),
        (BOB_PHONE, false)
    );
    assert_eq!(nicks(&view.members), ["alice", "bob", "bob"]);
    assert_eq!(
        real(update.shown.as_ref()),
        None,
        "the others see no change"
    );
    assert_eq!(
        own(update),
        [BOB],
        "the first session gets its own presence"
    );
    assert_eq!(update.skip, Some(joiner.visit));
    assert_eq!(rig.room.visits[BOB].number, first);
    assert_eq!((rig.room.visits.len(), rig.room.nicks.len()), (3, 2));
    assert_eq!(shown(&rig, "bob"), BOB);
    assert_eq!(rig.reply(join(CAROL, "bob")), Some(Reply::Conflict));
    assert_invariants(&rig.room);
}

#[test]
fn a_joining_session_takes_the_role_of_its_occupant() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));

    let joined = rig.apply(join(BOB_PHONE, "bob"));
    let Some(Event::Resynced { joiner, .. }) = &joined.output.event else {
        panic!("expected the welcome of a session that joins an occupant");
    };
    assert_eq!(joiner.member.role, Role::Moderator);
    assert_invariants(&rig.room);
}

#[test]
fn the_session_with_the_highest_priority_shows_the_occupant_and_keeps_it_on_a_tie() {
    let mut rig = room_with_bob_twice();
    assert_eq!(shown(&rig, "bob"), BOB, "the first session wins a tie");

    let raised = rig.apply(update_ranked(BOB_PHONE, "bob", KEPT, 5));
    let Some(Event::Updated(update)) = &raised.output.event else {
        panic!("expected a presence update");
    };
    assert_eq!(real(update.shown.as_ref()), Some(BOB_PHONE));
    assert_eq!(own(update), [BOB, BOB_PHONE]);
    assert_eq!(shown(&rig, "bob"), BOB_PHONE);

    let tied = rig.apply(update_ranked(BOB, "bob", KEPT, 5));
    let Some(Event::Updated(update)) = &tied.output.event else {
        panic!("expected a presence update");
    };
    assert_eq!(
        real(update.shown.as_ref()),
        None,
        "the others see no change"
    );
    assert_eq!(own(update), [BOB, BOB_PHONE]);
    assert_eq!(shown(&rig, "bob"), BOB_PHONE);

    let lowered = rig.apply(update_ranked(BOB_PHONE, "bob", KEPT, -1));
    let Some(Event::Updated(update)) = &lowered.output.event else {
        panic!("expected a presence update");
    };
    assert_eq!(real(update.shown.as_ref()), Some(BOB));
    assert_eq!(shown(&rig, "bob"), BOB);
    assert_invariants(&rig.room);
}

#[test]
fn a_session_with_a_higher_priority_shows_the_occupant_from_its_join() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));

    let joined = rig.apply(join_ranked(BOB_PHONE, "bob", KEPT, 1));
    let Some(Event::Resynced {
        update: Some(update),
        ..
    }) = &joined.output.event
    else {
        panic!("expected the welcome of a session that joins an occupant");
    };
    assert_eq!(real(update.shown.as_ref()), Some(BOB_PHONE));
    assert_eq!(shown(&rig, "bob"), BOB_PHONE);
    assert_invariants(&rig.room);
}

#[test]
fn a_session_that_leaves_an_occupant_with_other_sessions_tells_only_itself() {
    let mut rig = room_with_bob_twice();

    let left = rig.apply(leave(BOB_PHONE));
    let Some(Event::Departed {
        leaver,
        notify_leaver,
        targets,
        remaining,
        ..
    }) = &left.output.event
    else {
        panic!("expected a departure");
    };
    assert_eq!(&*leaver.member.real, BOB_PHONE);
    assert!(notify_leaver);
    assert!(targets.is_empty(), "nobody else hears of it");
    assert!(remaining.is_none(), "the shown session stays");
    assert_eq!(shown(&rig, "bob"), BOB);
    assert_invariants(&rig.room);
}

#[test]
fn the_shown_session_leaving_shows_another_session_of_the_occupant() {
    let mut rig = room_with_bob_twice();

    let left = rig.apply(leave(BOB));
    let Some(Event::Departed {
        targets,
        remaining: Some(remaining),
        ..
    }) = &left.output.event
    else {
        panic!("expected a departure that changes the shown session");
    };
    assert!(targets.is_empty());
    assert_eq!(real(remaining.shown.as_ref()), Some(BOB_PHONE));
    assert_eq!(own(remaining), [BOB_PHONE]);
    assert_eq!(reals(&remaining.targets), [ALICE, BOB_PHONE]);
    assert_eq!(shown(&rig, "bob"), BOB_PHONE);

    let last = rig.apply(leave(BOB_PHONE));
    let Some(Event::Departed {
        targets, remaining, ..
    }) = &last.output.event
    else {
        panic!("expected a departure");
    };
    assert_eq!(reals(targets), [ALICE], "the last session leaves the room");
    assert!(remaining.is_none());
    assert!(!rig.room.nicks.contains_key("bob"));
    assert_invariants(&rig.room);
}

#[test]
fn a_session_that_changes_its_nickname_leaves_the_other_sessions_behind() {
    let mut rig = room_with_bob_twice();

    let moved = rig.apply(presence(BOB_PHONE, "phone"));
    assert_eq!(moved.change, Change::Renamed);
    let Some(Event::Moved {
        old,
        mover,
        joined,
        vacated,
        entered,
        left: Some(left),
        ..
    }) = &moved.output.event
    else {
        panic!("expected one session to move");
    };
    assert_eq!(
        (&**old, &*mover.member.nick, real(joined.as_ref()), *vacated),
        ("bob", "phone", None, false)
    );
    assert_eq!(real(entered.shown.as_ref()), Some(BOB_PHONE));
    assert_eq!(
        reals(&left.targets),
        [BOB_PHONE],
        "only the mover sees the old nick"
    );
    assert_eq!(real(left.shown.as_ref()), Some(BOB));
    assert_eq!(
        (shown(&rig, "bob"), shown(&rig, "phone")),
        (BOB.into(), BOB_PHONE.into())
    );
    assert_invariants(&rig.room);
}

#[test]
fn the_shown_session_that_changes_its_nickname_shows_another_for_the_old_one() {
    let mut rig = room_with_bob_twice();

    let moved = rig.apply(presence(BOB, "desk"));
    let Some(Event::Moved {
        left: Some(left), ..
    }) = &moved.output.event
    else {
        panic!("expected one session to move");
    };
    assert_eq!(real(left.shown.as_ref()), Some(BOB_PHONE));
    assert_eq!(own(left), [BOB_PHONE]);
    assert_eq!(reals(&left.targets), [ALICE, BOB, BOB_PHONE]);
    assert_invariants(&rig.room);
}

#[test]
fn a_session_that_splits_off_takes_the_role_of_a_new_join() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    rig.apply(join(BOB_PHONE, "bob"));

    let moved = rig.apply(presence(BOB_PHONE, "phone"));
    let Some(Event::Moved { mover, entered, .. }) = &moved.output.event else {
        panic!("expected one session to move");
    };
    assert_eq!(mover.member.role, Role::Participant);
    assert_eq!(
        entered.shown.as_ref().map(|shown| shown.member.role),
        Some(Role::Participant)
    );
    assert!(
        !rig.room.targets[3].sees_jids,
        "a participant sees no real JIDs"
    );

    rig.apply(roles(ALICE, &[("bob", None)]));
    assert_eq!(
        rig.reply(roles(BOB_PHONE, &[("carol", None)])),
        Some(Reply::Forbidden),
        "the kick of bob ends the granted role"
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_session_that_takes_the_nickname_of_its_users_other_occupant_joins_it() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB_PHONE, "phone"));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));

    let moved = rig.apply(presence(BOB_PHONE, "bob"));
    let Some(Event::Moved {
        mover,
        joined,
        vacated,
        entered,
        left,
        ..
    }) = &moved.output.event
    else {
        panic!("expected one session to move");
    };
    assert_eq!(real(joined.as_ref()), Some(BOB));
    assert!(*vacated);
    assert!(left.is_none());
    assert_eq!(mover.member.role, Role::Moderator);
    assert_eq!(real(entered.shown.as_ref()), Some(BOB));
    assert_eq!(own(entered), [BOB]);
    assert!(!rig.room.nicks.contains_key("phone"));
    assert_invariants(&rig.room);
}

#[test]
fn a_private_message_reaches_every_session_of_the_occupant() {
    let mut rig = room_with_bob_twice();
    rig.apply(join(CAROL, "carol"));

    let sent = rig.apply(private(CAROL, "bob"));
    let Some(Event::Private { to, .. }) = &sent.output.event else {
        panic!("expected a private message");
    };
    assert_eq!(reals(to), [BOB, BOB_PHONE]);

    let echoed = rig.apply(private(BOB, "bob"));
    let Some(Event::Private { from_nick, to, .. }) = &echoed.output.event else {
        panic!("expected a private message");
    };
    assert_eq!(&**from_nick, "bob");
    assert_eq!(reals(to), [BOB, BOB_PHONE]);
}

#[test]
fn a_request_to_an_occupant_goes_to_its_shown_session() {
    let mut rig = room_with_bob_twice();
    rig.apply(update_ranked(BOB_PHONE, "bob", KEPT, 3));

    for sender in [ALICE, BOB, BOB_PHONE] {
        let forwarded = rig.apply(forward(sender, "bob"));
        let Some(Event::Forward { to, .. }) = &forwarded.output.event else {
            panic!("expected a forwarded request");
        };
        assert_eq!(&*to.real, BOB_PHONE, "{sender}");
    }
}

#[test]
fn the_room_answers_a_session_that_pings_its_own_occupant() {
    let mut rig = room_with_bob_twice();
    rig.apply(update_ranked(BOB_PHONE, "bob", KEPT, 3));

    for sender in [BOB, BOB_PHONE] {
        assert_eq!(
            rig.reply(self_ping(sender, "bob")),
            Some(Reply::Done),
            "{sender}"
        );
    }
    let pinged = rig.apply(self_ping(ALICE, "bob"));
    assert!(
        matches!(pinged.output.event, Some(Event::Forward { .. })),
        "a ping to another occupant goes to it"
    );

    rig.apply(leave(BOB));
    for nick in ["bob", "ghost"] {
        assert_eq!(
            rig.reply(self_ping(BOB, nick)),
            Some(Reply::NotOccupant),
            "{nick}"
        );
    }
}

#[test]
fn a_kick_removes_every_session_of_the_occupant() {
    let mut rig = room_with_bob_twice();

    let kicked = rig.apply(roles(ALICE, &[("bob", None)]));
    let (kicked_rows, regraded, _) = moderated(&kicked);
    assert_eq!(
        kicked_rows,
        [("bob", Role::Participant), ("bob", Role::Participant)]
    );
    assert!(regraded.is_empty());
    assert!(!rig.room.visits.contains_key(BOB) && !rig.room.visits.contains_key(BOB_PHONE));
    assert!(!rig.room.nicks.contains_key("bob"));
    assert_invariants(&rig.room);
}

#[test]
fn a_role_change_reaches_every_session_of_the_occupant() {
    let mut rig = room_with_bob_twice();

    let granted = rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    let (_, regraded, _) = moderated(&granted);
    assert_eq!(
        regraded,
        [("bob", Role::Moderator), ("bob", Role::Moderator)]
    );
    assert!(
        rig.room
            .members
            .iter()
            .filter(|member| *member.nick == *"bob")
            .all(|member| member.role == Role::Moderator)
    );
    assert_invariants(&rig.room);
}

#[test]
fn a_session_of_an_admin_cannot_kick_its_own_occupant() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Admin)));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB_PHONE, "bob"));
    assert_eq!(rig.room.members[1].role, Role::Moderator);

    assert_eq!(
        rig.reply(roles(BOB_PHONE, &[("bob", None)])),
        Some(Reply::NotAllowed)
    );
    assert_eq!(rig.room.visits.len(), 3);
}

#[test]
fn a_session_cannot_kick_its_own_occupant_with_the_role_of_its_users_other_occupant() {
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let mut rig = room_with_bob_twice();
    rig.apply(join(BOB_TABLET, "bobby"));
    rig.apply(roles(ALICE, &[("bobby", Some(Role::Moderator))]));

    for sender in [BOB_PHONE, BOB] {
        assert_eq!(
            rig.reply(roles(sender, &[("bob", None)])),
            Some(Reply::Forbidden),
            "{sender}"
        );
    }
    assert_eq!(rig.room.visits.len(), 4);

    assert_eq!(
        rig.reply(roles(BOB_TABLET, &[("bob", None)])),
        Some(Reply::Done),
        "another occupant of the same user can be kicked"
    );
    assert!(!rig.room.nicks.contains_key("bob"));
    assert_invariants(&rig.room);
}

#[test]
fn a_session_takes_no_moderator_role_from_its_users_other_occupant() {
    const BOB_TABLET: &str = "bob@localhost/tablet";
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(submit(ALICE, moderation(true)));
    rig.apply(join(BOB, "bobby"));
    rig.apply(join(BOB_PHONE, "bob2"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(roles(
        ALICE,
        &[
            ("bobby", Some(Role::Moderator)),
            ("bob2", Some(Role::Participant)),
        ],
    ));
    let before = rig.snapshot();

    for sender in [BOB_PHONE, BOB_TABLET] {
        for item in [("carol", None), ("carol", Some(Role::Participant))] {
            assert_eq!(
                rig.reply(roles(sender, &[item])),
                Some(Reply::Forbidden),
                "{sender} {item:?}"
            );
        }
        assert_eq!(
            rig.reply(role_list(sender, Role::Visitor)),
            Some(Reply::Forbidden),
            "{sender}"
        );
        assert_eq!(
            rig.reply(decide_voice(sender, "carol", CAROL, true)),
            Some(Reply::Forbidden),
            "{sender}"
        );
    }
    assert_eq!(rig.snapshot(), before);

    assert!(matches!(
        rig.reply(role_list(BOB, Role::Visitor)),
        Some(Reply::RoleList(_))
    ));
    assert_eq!(
        rig.reply(roles(BOB, &[("carol", Some(Role::Participant))])),
        Some(Reply::Done)
    );
    assert_eq!(rig.reply(roles(BOB, &[("carol", None)])), Some(Reply::Done));
    assert_invariants(&rig.room);
}

#[test]
fn only_a_session_in_a_non_anonymous_room_reads_the_lists_open_to_its_occupants() {
    let mut rig = room_with_bob_twice();
    rig.apply(submit(ALICE, whois(Whois::Anyone)));
    rig.apply(leave(BOB_PHONE));
    for affiliation in [Affiliation::Member, Affiliation::Admin, Affiliation::Owner] {
        assert!(
            matches!(
                rig.reply(whole_list(BOB, affiliation)),
                Some(Reply::AffiliationList { .. })
            ),
            "{affiliation:?}"
        );
        assert_eq!(
            rig.reply(whole_list(BOB_PHONE, affiliation)),
            Some(Reply::Forbidden),
            "{affiliation:?}"
        );
    }
}

#[test]
fn the_capacity_and_the_place_limits_count_sessions_and_the_discovery_counts_nicknames() {
    let mut rig = Rig::with_visitors(4, 2, usize::MAX);
    rig.open_room();
    rig.apply(submit(ALICE, public(true)));
    rig.apply(join(BOB, "bob"));
    rig.apply(join(BOB_PHONE, "bob"));

    assert_eq!(
        rig.reply(join("bob@localhost/tablet", "bob")),
        Some(Reply::ResourceConstraint)
    );
    rig.apply(join(CAROL, "carol"));
    assert_eq!(
        rig.reply(join("dave@localhost/desk", "dave")),
        Some(Reply::RoomFull)
    );
    let Some(Reply::RoomInfo(info)) = rig.reply(info(ALICE, InfoTarget::Room)) else {
        panic!("expected the room's information");
    };
    assert_eq!(info.occupants, Some(3));
}
