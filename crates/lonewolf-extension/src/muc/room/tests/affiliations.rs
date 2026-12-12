// SPDX-License-Identifier: Apache-2.0

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Waker};

use super::{
    A, ALICE, BOB, CAROL, RELIABLE_HEADROOM, ROOM, ROOM_MAILBOX, Rig, Stored, World,
    assert_invariants, decide_voice, join, join_giving, leave, moderated, moderated_room_with_bob,
    persistence, role_item, role_of, roles, submit, unlock, whois,
};
use crate::muc::room::budget::COMMAND_BYTES;
use crate::muc::room::rows::Listed;
use crate::muc::room::{
    AFFILIATION_BYTES_PER_ENTRY, Affiliation, AffiliationEntry, AffiliationItem, Command,
    CommandKind, Event, Occupant, Outcome, Output, PagePosition, PageRequest, Phase, RefusedItem,
    Removal, Reply, Role, RoomRecord, RoomSecret, StoredAffiliation, Submission, Whois,
};

const DAVE: &str = "dave@localhost/desk";
const ERIN: &str = "erin@localhost/desk";
const ROMEO: &str = "romeo@montague.lit/garden";
const BENVOLIO: &str = "benvolio@montague.lit/street";
const TREASON: &str = "Treason";

pub(super) fn grant(jid: &str, affiliation: Option<Affiliation>) -> AffiliationItem {
    AffiliationItem {
        jid: jid.into(),
        affiliation,
        reason: None,
    }
}

pub(super) fn ban(jid: &str, reason: &str) -> AffiliationItem {
    AffiliationItem {
        reason: Some(reason.into()),
        ..grant(jid, Some(Affiliation::Outcast))
    }
}

pub(super) fn set(real: &str, items: Vec<AffiliationItem>) -> CommandKind<A> {
    CommandKind::Affiliations {
        real: real.into(),
        items,
    }
}

pub(super) fn affiliate(real: &str, jid: &str, affiliation: Option<Affiliation>) -> CommandKind<A> {
    set(real, vec![grant(jid, affiliation)])
}

fn list(
    real: &str,
    affiliation: Affiliation,
    max: usize,
    position: PagePosition,
) -> CommandKind<A> {
    CommandKind::AffiliationList {
        real: real.into(),
        affiliation,
        page: PageRequest {
            paged: position != PagePosition::Start || max < 256,
            max,
            position,
            budget: 10_000,
        },
    }
}

fn whole_list(real: &str, affiliation: Affiliation) -> CommandKind<A> {
    list(real, affiliation, 256, PagePosition::Start)
}

fn listed(rig: &mut Rig, real: &str, affiliation: Affiliation) -> Vec<(String, Option<String>)> {
    let Some(Reply::AffiliationList { page, .. }) = rig.reply(whole_list(real, affiliation)) else {
        panic!("expected an affiliation list");
    };
    page.items
        .iter()
        .map(|entry| {
            (
                entry.jid.to_string(),
                entry.reason.as_deref().map(str::to_owned),
            )
        })
        .collect()
}

type Rows<'a> = Vec<(&'a str, Option<Affiliation>, Role)>;

fn rows<'a>(occupants: impl Iterator<Item = &'a Occupant>) -> Rows<'a> {
    occupants
        .map(|occupant| {
            let member = &occupant.member;
            (&*member.real, member.affiliation, member.role)
        })
        .collect()
}

/// The banned and the regraded visits of an affiliation change.
fn changes(outcome: &Outcome<A>) -> (Rows<'_>, Rows<'_>) {
    let Some(Event::Moderated {
        kicked, regraded, ..
    }) = &outcome.output.event
    else {
        panic!("expected an affiliation change");
    };
    assert!(
        kicked
            .iter()
            .all(|kicked| kicked.removal == Removal::Banned),
        "every removed visit is banned"
    );
    (
        rows(kicked.iter().map(|kicked| &kicked.occupant)),
        rows(regraded.iter().map(|regraded| &regraded.occupant)),
    )
}

/// Alice opens the room, bob and carol join, and alice makes erin an admin.
fn room_with_bob_carol_and_an_admin() -> Rig {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(affiliate(ALICE, "erin@localhost", Some(Affiliation::Admin)));
    rig
}

#[test]
fn an_affiliation_set_with_a_refused_item_changes_nothing() {
    let mut rig = room_with_bob_carol_and_an_admin();
    let before = rig.snapshot();
    let totals = rig.room.affiliations.totals();
    let refused = rig.apply(set(
        ALICE,
        vec![
            ban("bob@localhost", TREASON),
            ban("carol@localhost", TREASON),
            ban("alice@localhost", TREASON),
        ],
    ));
    assert_eq!(refused.output.reply, Some(Reply::Conflict));
    assert_eq!(
        refused.output.refused,
        Some(RefusedItem::Affiliation(ban("alice@localhost", TREASON)))
    );
    assert!(refused.output.event.is_none());
    assert_eq!(rig.snapshot(), before);
    assert_eq!(rig.room.affiliations.totals(), totals);
}

#[test]
fn an_owner_cannot_grant_or_change_owner_status_yet() {
    let mut rig = room_with_bob_carol_and_an_admin();
    for (item, reply) in [
        (
            grant("bob@localhost", Some(Affiliation::Owner)),
            Reply::NotAllowed,
        ),
        (
            grant("alice@localhost", Some(Affiliation::Member)),
            Reply::NotAllowed,
        ),
        (grant("alice@localhost", None), Reply::NotAllowed),
        (ban("alice@localhost", TREASON), Reply::Conflict),
    ] {
        let refused = rig.apply(set(ALICE, vec![item.clone()]));
        assert_eq!(refused.output.reply, Some(reply), "{item:?}");
        assert_eq!(refused.output.refused, Some(RefusedItem::Affiliation(item)));
    }
    rig.apply(set(
        ALICE,
        vec![
            grant("aaron@localhost", Some(Affiliation::Member)),
            ban("zed@localhost", TREASON),
        ],
    ));
    assert_eq!(
        rig.room.affiliations.own("alice@localhost"),
        Some(Affiliation::Owner)
    );
    assert_eq!(rig.room.owner_jid(), Some("alice@localhost"));
}

#[test]
fn an_admin_changes_only_members_outcasts_and_users_without_affiliation() {
    let mut rig = room_with_bob_carol_and_an_admin();
    rig.apply(affiliate(
        ALICE,
        "frank@localhost",
        Some(Affiliation::Admin),
    ));
    for (item, reply) in [
        (
            grant("carol@localhost", Some(Affiliation::Member)),
            Reply::Done,
        ),
        (ban("dave@localhost", TREASON), Reply::Done),
        (grant("dave@localhost", None), Reply::Done),
        (
            grant("carol@localhost", Some(Affiliation::Admin)),
            Reply::Forbidden,
        ),
        (
            grant("carol@localhost", Some(Affiliation::Owner)),
            Reply::Forbidden,
        ),
        (ban("alice@localhost", TREASON), Reply::NotAllowed),
        (
            grant("alice@localhost", Some(Affiliation::Member)),
            Reply::Forbidden,
        ),
        (ban("frank@localhost", TREASON), Reply::NotAllowed),
        (
            grant("frank@localhost", Some(Affiliation::Member)),
            Reply::Forbidden,
        ),
        (grant("erin@localhost", None), Reply::Forbidden),
        (ban("erin@localhost", TREASON), Reply::Conflict),
    ] {
        assert_eq!(
            rig.reply(set(ERIN, vec![item.clone()])),
            Some(reply),
            "{item:?}"
        );
    }
    for real in [BOB, CAROL] {
        assert_eq!(
            rig.reply(affiliate(real, "dave@localhost", Some(Affiliation::Member))),
            Some(Reply::Forbidden),
            "{real}"
        );
    }
}

#[test]
fn a_ban_removes_every_visit_of_the_address_and_one_set_regrades_the_rest() {
    let bob_laptop = "bob@localhost/laptop";
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(bob_laptop, "laptop"));
    rig.apply(join(DAVE, "dave"));
    let outcome = rig.apply(set(
        ALICE,
        vec![
            ban("bob@localhost", TREASON),
            grant("carol@localhost", Some(Affiliation::Member)),
        ],
    ));
    assert_eq!(outcome.output.reply, Some(Reply::Done));
    let outcast = Some(Affiliation::Outcast);
    assert_eq!(
        changes(&outcome),
        (
            vec![
                (BOB, outcast, Role::Participant),
                (bob_laptop, outcast, Role::Participant)
            ],
            vec![(CAROL, Some(Affiliation::Member), Role::Participant)]
        )
    );
    let Some(Event::Moderated {
        kicked,
        regraded,
        actor,
        ..
    }) = &outcome.output.event
    else {
        panic!("expected an affiliation change");
    };
    assert!(
        kicked
            .iter()
            .all(|kicked| kicked.reason.as_deref() == Some(TREASON))
    );
    assert_eq!(regraded[0].reason, None);
    assert_eq!(actor.as_deref(), Some("alice"));
    assert_eq!(rig.room.occupants(), 3);
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::Forbidden));
    assert_invariants(&rig.room);
}

#[test]
fn a_domain_ban_spares_addresses_with_their_own_entry() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(ROMEO, "romeo"));
    rig.apply(join(BENVOLIO, "benvolio"));
    rig.apply(join(BOB, "bob"));
    rig.apply(affiliate(
        ALICE,
        "benvolio@montague.lit",
        Some(Affiliation::Member),
    ));

    let banned = rig.apply(set(ALICE, vec![ban("montague.lit", TREASON)]));
    assert_eq!(
        changes(&banned),
        (
            vec![(ROMEO, Some(Affiliation::Outcast), Role::Participant)],
            Vec::new()
        )
    );
    assert_eq!(
        rig.reply(join("tybalt@montague.lit/street", "tybalt")),
        Some(Reply::Forbidden)
    );
    let second = rig.apply(join("benvolio@montague.lit/home", "home"));
    assert!(second.output.reply.is_none(), "{:?}", second.output.reply);

    let revoked = rig.apply(affiliate(ALICE, "benvolio@montague.lit", None));
    let (kicked, regraded) = changes(&revoked);
    assert_eq!(
        kicked,
        [
            (BENVOLIO, Some(Affiliation::Outcast), Role::Participant),
            (
                "benvolio@montague.lit/home",
                Some(Affiliation::Outcast),
                Role::Participant
            )
        ]
    );
    assert!(regraded.is_empty());
    assert_eq!(rig.room.occupants(), 2);
    assert_invariants(&rig.room);
}

#[test]
fn an_affiliation_change_gives_each_visit_the_role_of_its_new_affiliation() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    let member = rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    assert_eq!(
        changes(&member).1,
        [(BOB, Some(Affiliation::Member), Role::Participant)]
    );
    let admin = rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Admin),
    ));
    assert_eq!(
        changes(&admin).1,
        [(CAROL, Some(Affiliation::Admin), Role::Moderator)]
    );
    let former = rig.apply(affiliate(
        ALICE,
        "carol@localhost",
        Some(Affiliation::Member),
    ));
    assert_eq!(
        changes(&former).1,
        [(CAROL, Some(Affiliation::Member), Role::Participant)],
        "a former admin gets the default role of its new affiliation"
    );

    rig.apply(roles(ALICE, &[("bob", Some(Role::Moderator))]));
    let kept = rig.apply(affiliate(ALICE, "bob@localhost", None));
    assert_eq!(
        changes(&kept).1,
        [(BOB, None, Role::Moderator)],
        "a moderator who was never admin stays moderator"
    );
    let unaffiliated = rig.apply(affiliate(ALICE, "carol@localhost", None));
    assert_eq!(changes(&unaffiliated).1, [(CAROL, None, Role::Visitor)]);
    let unchanged = rig.apply(affiliate(ALICE, "carol@localhost", None));
    assert_eq!(unchanged.output.reply, Some(Reply::Done));
    assert!(unchanged.output.event.is_none());
    assert_invariants(&rig.room);
}

#[test]
fn entry_follows_the_affiliation_and_a_ban_is_checked_before_the_password() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(
        ALICE,
        Submission {
            moderated: Some(true),
            password_protected: Some(true),
            secret: RoomSecret::new("cauldron"),
            ..Submission::default()
        },
    ));
    rig.apply(set(
        ALICE,
        vec![
            grant("bob@localhost", Some(Affiliation::Member)),
            grant("carol@localhost", Some(Affiliation::Admin)),
            ban("dave@localhost", TREASON),
        ],
    ));
    rig.apply(join_giving(BOB, "bob", "cauldron"));
    rig.apply(join_giving(CAROL, "carol", "cauldron"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));
    assert_eq!(role_of(&rig.room, CAROL), Some(Role::Moderator));
    for (real, affiliation) in [(BOB, Affiliation::Member), (CAROL, Affiliation::Admin)] {
        let member = rig.room.members.iter().find(|m| &*m.real == real).unwrap();
        assert_eq!(member.affiliation, Some(affiliation), "{real}");
    }
    assert_eq!(rig.reply(join(DAVE, "dave")), Some(Reply::Forbidden));
    assert_eq!(
        rig.reply(join_giving(DAVE, "dave", "cauldron")),
        Some(Reply::Forbidden)
    );
    assert_eq!(
        rig.reply(join(ERIN, "erin")),
        Some(Reply::NotAuthorized),
        "a user without affiliation still needs the password"
    );
}

#[test]
fn admins_get_the_owners_places_above_capacity() {
    let mut rig = Rig::with(1);
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Admin)));
    assert_eq!(rig.reply(join(CAROL, "carol")), Some(Reply::RoomFull));
    let admitted = rig.apply(join(BOB, "bob"));
    assert!(
        admitted.output.reply.is_none(),
        "{:?}",
        admitted.output.reply
    );
    assert_eq!(rig.room.occupants(), 2);
}

#[test]
fn a_ban_that_removes_the_last_occupant_of_a_temporary_room_ends_the_room() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(leave(ALICE));
    let ended = rig.apply(set(ALICE, vec![ban("bob@localhost", TREASON)]));
    assert_eq!(ended.output.reply, Some(Reply::Done));
    assert_eq!(
        changes(&ended),
        (
            vec![(BOB, Some(Affiliation::Outcast), Role::Participant)],
            Vec::new()
        )
    );
    assert_eq!(rig.room.phase, Phase::Absent);
    assert_invariants(&rig.room);
}

#[test]
fn a_remembered_voice_decision_is_dropped_when_the_affiliation_changes() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(ROMEO, "romeo"));
    for (nick, real) in [("bob", BOB), ("carol", CAROL), ("romeo", ROMEO)] {
        rig.apply(decide_voice(ALICE, nick, real, true));
    }
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(affiliate(ALICE, "carol@localhost", None));
    assert_eq!(
        rig.room.remembered.held(),
        [
            ("carol@localhost", Role::Participant),
            ("romeo@montague.lit", Role::Participant)
        ],
        "only a change of affiliation drops the decision"
    );
    rig.apply(affiliate(ALICE, "bob@localhost", None));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Visitor));
    rig.apply(leave(BOB));
    rig.apply(join(BOB, "bob"));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Visitor));

    rig.apply(set(ALICE, vec![ban("montague.lit", TREASON)]));
    rig.apply(affiliate(ALICE, "montague.lit", None));
    assert_eq!(
        rig.room.remembered.held(),
        [("carol@localhost", Role::Participant)]
    );
    rig.apply(join(ROMEO, "romeo"));
    assert_eq!(role_of(&rig.room, ROMEO), Some(Role::Visitor));
}

fn rig_allowing(max_affiliations: usize) -> Rig {
    let mut rig = Rig::new();
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(max_affiliations).unwrap();
    rig.open_room();
    rig
}

#[test]
fn an_entry_past_the_setting_is_refused_and_changes_nothing() {
    for max in [1, 3, 1_024] {
        let mut rig = rig_allowing(max);
        let member =
            |index: usize| grant(&format!("m{index:04}@localhost"), Some(Affiliation::Member));
        let all: Vec<usize> = (0..max).collect();
        for chunk in all.chunks(64) {
            let items = chunk.iter().map(|index| member(*index)).collect();
            assert_eq!(rig.reply(set(ALICE, items)), Some(Reply::Done), "{max}");
        }
        let before = rig.snapshot();
        let refused = rig.apply(set(ALICE, vec![member(max)]));
        assert_eq!(
            refused.output.reply,
            Some(Reply::ResourceConstraint),
            "{max}"
        );
        assert_eq!(refused.output.refused, None);
        assert_eq!(rig.snapshot(), before);
        let swapped = set(ALICE, vec![grant("m0000@localhost", None), member(max)]);
        assert_eq!(rig.reply(swapped), Some(Reply::Done), "{max}");
        assert_eq!(rig.room.affiliations.totals().0, max);
    }
}

#[test]
fn the_byte_budget_follows_the_setting() {
    for max in [16, 1_024] {
        let mut rig = rig_allowing(max);
        let budget = max * AFFILIATION_BYTES_PER_ENTRY;
        let share = budget / 16;
        let address = |index: usize, len: usize| format!("{index:02}{}", "a".repeat(len - 2));
        let items = (0..15)
            .map(|index| grant(&address(index, share), Some(Affiliation::Member)))
            .collect();
        assert_eq!(rig.reply(set(ALICE, items)), Some(Reply::Done), "{max}");
        let banned = address(15, share / 2);
        assert_eq!(
            rig.reply(set(ALICE, vec![ban(&banned, &"r".repeat(share / 2))])),
            Some(Reply::Done),
            "{max}"
        );
        assert_eq!(rig.room.affiliations.totals(), (16, budget));
        let longer = rig.apply(set(ALICE, vec![ban(&banned, &"r".repeat(share / 2 + 1))]));
        assert_eq!(longer.output.reply, Some(Reply::ResourceConstraint));
        assert_eq!(rig.room.affiliations.totals(), (16, budget));
        assert_eq!(
            rig.reply(set(ALICE, vec![ban(&banned, "")])),
            Some(Reply::Done),
            "a new ban replaces the reason"
        );
    }
}

#[test]
fn a_page_counts_and_positions_only_the_requested_affiliation() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(set(
        ALICE,
        vec![
            ban("a@x", TREASON),
            grant("b@x", Some(Affiliation::Member)),
            grant("c@x", None),
            ban("c@x", TREASON),
            grant("d@x", Some(Affiliation::Member)),
            ban("e@x", TREASON),
        ],
    ));
    let Some(Reply::AffiliationList { affiliation, page }) =
        rig.reply(list(ALICE, Affiliation::Member, 1, PagePosition::Index(1)))
    else {
        panic!("expected an affiliation list");
    };
    assert_eq!(affiliation, Affiliation::Member);
    assert_eq!(
        page.items,
        [AffiliationEntry {
            jid: Arc::from("d@x"),
            reason: None
        }]
    );
    assert_eq!(
        page.set.map(|set| (set.index, set.count)),
        Some((Some(1), 2))
    );

    let reason = Some(TREASON.to_owned());
    assert_eq!(
        listed(&mut rig, ALICE, Affiliation::Outcast),
        [
            ("a@x".to_owned(), reason.clone()),
            ("c@x".to_owned(), reason.clone()),
            ("e@x".to_owned(), reason)
        ]
    );
    assert_eq!(
        listed(&mut rig, ALICE, Affiliation::Owner),
        [("alice@localhost".to_owned(), None)]
    );
    assert!(listed(&mut rig, ALICE, Affiliation::Admin).is_empty());
    let Some(Reply::AffiliationList { page, .. }) =
        rig.reply(whole_list(ALICE, Affiliation::Admin))
    else {
        panic!("expected an affiliation list");
    };
    assert_eq!(page.set, None, "an empty list carries no set");
}

#[test]
fn who_reads_each_list_follows_the_affiliation_and_the_room_anonymity() {
    let mut rig = room_with_bob_carol_and_an_admin();
    rig.apply(affiliate(
        ALICE,
        "dave@localhost",
        Some(Affiliation::Member),
    ));
    let lists = [
        Affiliation::Outcast,
        Affiliation::Member,
        Affiliation::Admin,
        Affiliation::Owner,
    ];
    let readable = |rig: &mut Rig, real: &str| -> Vec<Affiliation> {
        lists
            .into_iter()
            .filter(
                |affiliation| match rig.reply(whole_list(real, *affiliation)) {
                    Some(Reply::AffiliationList { .. }) => true,
                    Some(Reply::Forbidden) => false,
                    other => panic!("{real} {affiliation:?}: {other:?}"),
                },
            )
            .collect()
    };
    assert_eq!(readable(&mut rig, ALICE), lists);
    assert_eq!(
        readable(&mut rig, ERIN),
        [Affiliation::Outcast, Affiliation::Member]
    );
    for real in [BOB, DAVE] {
        assert!(readable(&mut rig, real).is_empty(), "{real}");
    }

    rig.apply(submit(ALICE, whois(Whois::Anyone)));
    assert_eq!(readable(&mut rig, ERIN), lists);
    for real in [BOB, DAVE] {
        assert_eq!(
            readable(&mut rig, real),
            [Affiliation::Member, Affiliation::Admin, Affiliation::Owner],
            "{real}"
        );
    }
    assert!(
        readable(&mut rig, "frank@localhost/desk").is_empty(),
        "a user who is neither in the room nor affiliated reads nothing"
    );
}

#[test]
fn admins_keep_their_role_and_only_an_owner_who_moderates_kicks_one() {
    let mut rig = room_with_bob_carol_and_an_admin();
    rig.apply(join(ERIN, "erin"));
    rig.apply(affiliate(
        ALICE,
        "frank@localhost",
        Some(Affiliation::Admin),
    ));
    rig.apply(join("frank@localhost/desk", "frank"));
    rig.apply(affiliate(
        ALICE,
        "dave@localhost",
        Some(Affiliation::Member),
    ));
    rig.apply(join(DAVE, "dave"));
    rig.apply(roles(
        ALICE,
        &[
            ("dave", Some(Role::Moderator)),
            ("carol", Some(Role::Moderator)),
        ],
    ));
    assert_eq!(role_of(&rig.room, ERIN), Some(Role::Moderator));

    for (requester, nick, role) in [
        (ALICE, "erin", Some(Role::Participant)),
        (ALICE, "erin", Some(Role::Visitor)),
        ("frank@localhost/desk", "erin", Some(Role::Visitor)),
        (DAVE, "erin", None),
        (ERIN, "frank", None),
        (ERIN, "alice", None),
        (ERIN, "erin", None),
    ] {
        let refused = rig.apply(roles(requester, &[(nick, role)]));
        assert_eq!(
            refused.output.reply,
            Some(Reply::NotAllowed),
            "{requester} {nick} {role:?}"
        );
        assert_eq!(
            refused.output.refused,
            Some(RefusedItem::Role(role_item(nick, role)))
        );
    }
    assert_eq!(
        rig.reply(roles(ERIN, &[("carol", None)])),
        Some(Reply::Done)
    );
    assert_eq!(
        rig.reply(roles(ERIN, &[("bob", Some(Role::Moderator))])),
        Some(Reply::Done)
    );
    assert_eq!(
        rig.reply(roles(ERIN, &[("bob", Some(Role::Visitor))])),
        Some(Reply::Done)
    );

    let kicked = rig.apply(roles(ALICE, &[("erin", None)]));
    assert_eq!(kicked.output.reply, Some(Reply::Done));
    rig.apply(join(ERIN, "erin"));
    assert_eq!(role_of(&rig.room, ERIN), Some(Role::Moderator));
    rig.apply(leave(ALICE));
    assert_eq!(
        rig.reply(roles(ALICE, &[("erin", None)])),
        Some(Reply::NotAllowed),
        "an owner outside the room does not kick an admin"
    );
}

#[test]
fn any_moderator_silences_and_kicks_a_member() {
    let mut rig = room_with_bob_carol_and_an_admin();
    rig.apply(join(DAVE, "dave"));
    rig.apply(affiliate(
        ALICE,
        "dave@localhost",
        Some(Affiliation::Member),
    ));
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(roles(
        ALICE,
        &[
            ("carol", Some(Role::Moderator)),
            ("bob", Some(Role::Moderator)),
        ],
    ));
    assert_eq!(
        rig.reply(roles(CAROL, &[("dave", Some(Role::Visitor))])),
        Some(Reply::Done)
    );
    assert_eq!(
        rig.reply(roles(CAROL, &[("dave", None)])),
        Some(Reply::Done)
    );
    rig.apply(join(DAVE, "dave"));
    assert_eq!(
        rig.reply(roles(BOB, &[("dave", Some(Role::Visitor))])),
        Some(Reply::Done)
    );
    assert_eq!(rig.reply(roles(BOB, &[("dave", None)])), Some(Reply::Done));
}

#[test]
fn an_admin_outside_the_room_bans_but_cannot_kick() {
    let mut rig = room_with_bob_carol_and_an_admin();
    for item in [("bob", None), ("bob", Some(Role::Visitor))] {
        assert_eq!(
            rig.reply(roles(ERIN, &[item])),
            Some(Reply::Forbidden),
            "{item:?}"
        );
    }
    let granted = rig.apply(roles(ERIN, &[("bob", Some(Role::Moderator))]));
    assert_eq!(
        moderated(&granted),
        (Vec::new(), vec![("bob", Role::Moderator)], None)
    );
    assert_eq!(
        rig.reply(roles(ERIN, &[("bob", Some(Role::Participant))])),
        Some(Reply::Done)
    );
    let banned = rig.apply(set(ERIN, vec![ban("bob@localhost", TREASON)]));
    let (kicked, _) = changes(&banned);
    assert_eq!(
        kicked,
        [(BOB, Some(Affiliation::Outcast), Role::Participant)]
    );
    let Some(Event::Moderated { actor, .. }) = &banned.output.event else {
        panic!("expected an affiliation change");
    };
    assert_eq!(*actor, None);
}

#[test]
fn a_locked_room_hides_its_lists_from_everyone_but_its_owner() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(affiliate(ALICE, "erin@localhost", Some(Affiliation::Admin)));
    assert_eq!(
        rig.reply(whole_list(ERIN, Affiliation::Owner)),
        Some(Reply::ItemNotFound),
        "an admin of a locked room is not its owner"
    );
    assert_eq!(
        rig.reply(affiliate(BOB, "dave@localhost", Some(Affiliation::Member))),
        Some(Reply::ItemNotFound)
    );
    assert!(matches!(
        rig.reply(whole_list(ALICE, Affiliation::Admin)),
        Some(Reply::AffiliationList { .. })
    ));
}

#[test]
fn a_persistent_room_without_occupants_keeps_its_lists_and_enforces_a_ban() {
    let mut rig = Rig::new();
    rig.apply(join(ALICE, "alice"));
    rig.apply(submit(ALICE, persistence(true)));
    rig.apply(set(
        ALICE,
        vec![
            ban("bob@localhost", TREASON),
            grant("carol@localhost", Some(Affiliation::Member)),
            grant("erin@localhost", Some(Affiliation::Admin)),
        ],
    ));
    let entries = rig.room.affiliations.entries();
    rig.apply(leave(ALICE));
    assert!(rig.sleep_and_wake());
    assert_eq!(rig.room.affiliations.entries(), entries);
    assert_eq!(
        listed(&mut rig, ALICE, Affiliation::Outcast),
        [("bob@localhost".to_owned(), Some(TREASON.to_owned()))]
    );
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::Forbidden));
    rig.apply(join(CAROL, "carol"));
    let carol = rig.room.members.iter().find(|m| &*m.real == CAROL).unwrap();
    assert_eq!(carol.affiliation, Some(Affiliation::Member));
}

#[test]
fn the_queued_bytes_of_an_affiliation_request_include_its_addresses_and_reasons() {
    let command = |kind| -> Command<A> {
        Command {
            request: None,
            kind,
            charge: None,
        }
    };
    let items = vec![
        ban("bob@localhost", TREASON),
        grant("carol@localhost", None),
    ];
    assert_eq!(
        command(set(ALICE, items)).queued_bytes(),
        COMMAND_BYTES
            + ALICE.len()
            + 2 * size_of::<AffiliationItem>()
            + "bob@localhost".len()
            + TREASON.len()
            + "carol@localhost".len()
    );
    let uid = "bob@localhost";
    assert_eq!(
        command(list(
            ALICE,
            Affiliation::Outcast,
            2,
            PagePosition::After(uid.into())
        ))
        .queued_bytes(),
        COMMAND_BYTES + ALICE.len() + uid.len()
    );
}

#[test]
fn remembered_voice_follows_the_setting_and_drops_the_oldest() {
    let mut rig = moderated_room_with_bob();
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(2).unwrap();
    rig.apply(join(CAROL, "carol"));
    rig.apply(join(DAVE, "dave"));
    for nick in ["bob", "carol", "dave"] {
        rig.apply(roles(ALICE, &[(nick, Some(Role::Participant))]));
    }
    assert_eq!(
        rig.room.remembered.held(),
        [
            ("carol@localhost", Role::Participant),
            ("dave@localhost", Role::Participant)
        ]
    );
}

#[test]
fn a_voice_decision_too_long_for_the_setting_drops_no_other() {
    let mut rig = moderated_room_with_bob();
    rig.limits.max_affiliations_per_room = NonZeroUsize::new(2).unwrap();
    let long = format!("{}@localhost/desk", "l".repeat(120));
    rig.apply(join(&long, "long"));
    rig.apply(roles(ALICE, &[("bob", Some(Role::Participant))]));
    rig.apply(roles(ALICE, &[("long", Some(Role::Participant))]));
    assert_eq!(
        rig.room.remembered.held(),
        [("bob@localhost", Role::Participant)]
    );
}

pub(super) fn forgotten(rig: &mut Rig, accounts: &[&str]) -> Output<A> {
    let accounts: Vec<Box<str>> = accounts.iter().map(|account| (*account).into()).collect();
    let output = rig.room.forget_accounts(&accounts);
    assert_invariants(&rig.room);
    output
}

#[test]
fn a_forgotten_accounts_visit_gets_its_default_role_without_an_actor_or_a_reason() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(set(
        ALICE,
        vec![
            AffiliationItem {
                reason: Some(TREASON.into()),
                ..grant("bob@localhost", Some(Affiliation::Member))
            },
            grant("carol@localhost", Some(Affiliation::Admin)),
        ],
    ));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));
    assert_eq!(role_of(&rig.room, CAROL), Some(Role::Moderator));

    let output = forgotten(&mut rig, &["bob@localhost", "carol@localhost"]);
    assert_eq!(output.reply, None);
    assert!(output.request.is_none());
    let Some(Event::Moderated {
        kicked,
        regraded,
        actor,
        targets,
        ..
    }) = &output.event
    else {
        panic!("expected the changed presence");
    };
    assert!(kicked.is_empty());
    assert_eq!(*actor, None);
    let changed: Vec<_> = regraded
        .iter()
        .map(|regrade| {
            let member = &regrade.occupant.member;
            (
                &*member.real,
                member.affiliation,
                member.role,
                regrade.reason.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        changed,
        [
            (BOB, None, Role::Visitor, None),
            (CAROL, None, Role::Visitor, None)
        ]
    );
    assert_eq!(targets.len(), 3);
    assert_eq!(
        rig.room.affiliations.entries(),
        [("alice@localhost".into(), Affiliation::Owner)]
    );
}

#[test]
fn a_forgotten_account_loses_its_remembered_voice_and_others_keep_theirs() {
    let mut rig = moderated_room_with_bob();
    rig.apply(join(CAROL, "carol"));
    rig.apply(roles(
        ALICE,
        &[
            ("bob", Some(Role::Participant)),
            ("carol", Some(Role::Participant)),
        ],
    ));

    let output = forgotten(&mut rig, &["bob@localhost"]);
    assert!(output.is_empty(), "no affiliation changed");
    assert_eq!(
        rig.room.remembered.held(),
        [("carol@localhost", Role::Participant)]
    );
    assert_eq!(
        role_of(&rig.room, BOB),
        Some(Role::Participant),
        "the visit keeps its role"
    );
}

#[test]
fn forgetting_an_account_keeps_the_ban_of_its_domain() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)));
    rig.apply(join(BOB, "bob"));
    rig.apply(set(ALICE, vec![ban("localhost", TREASON)]));
    assert_eq!(role_of(&rig.room, BOB), Some(Role::Participant));

    let output = forgotten(&mut rig, &["bob@localhost"]);
    let Some(Event::Moderated {
        kicked,
        regraded,
        actor,
        ..
    }) = &output.event
    else {
        panic!("expected the removal");
    };
    let kicked: Vec<_> = kicked
        .iter()
        .map(|kick| {
            (
                &*kick.occupant.member.real,
                kick.reason.as_deref(),
                kick.removal,
            )
        })
        .collect();
    assert_eq!(kicked, [(BOB, None, Removal::Banned)]);
    assert!(regraded.is_empty());
    assert_eq!(*actor, None);
    assert_eq!(
        rig.room.affiliations.own("localhost"),
        Some(Affiliation::Outcast)
    );
    assert_eq!(rig.reply(join(BOB, "bob")), Some(Reply::Forbidden));
}

#[test]
fn forgetting_an_account_without_an_entry_changes_nothing() {
    let mut rig = Rig::new();
    rig.open_room();
    rig.apply(join(BOB, "bob"));
    rig.apply(set(ALICE, vec![ban("bob@remote.example", TREASON)]));
    let before = rig.snapshot();

    assert!(forgotten(&mut rig, &["carol@localhost"]).is_empty());
    assert_eq!(rig.snapshot(), before);
}

fn running_room(world: &World, items: Vec<AffiliationItem>) {
    world.send(join(ALICE, "alice")).unwrap();
    world.send(unlock(ALICE)).unwrap();
    world.send(set(ALICE, items)).unwrap();
    world.step();
    world.outputs();
}

fn listed_in(output: &Output<A>) -> Vec<String> {
    let Some(Reply::AffiliationList { page, .. }) = &output.reply else {
        panic!("expected an affiliation list");
    };
    page.items
        .iter()
        .map(|entry| entry.jid.to_string())
        .collect()
}

#[test]
fn a_running_room_forgets_a_deleted_account_before_its_next_command() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![
            grant("bob@localhost", Some(Affiliation::Admin)),
            grant("carol@localhost", Some(Affiliation::Admin)),
            ban("dave@localhost", TREASON),
            ban("localhost.example", TREASON),
        ],
    );

    world.registry.forget("bob@localhost");
    world.registry.forget("dave@localhost");
    assert_eq!(world.registry.queued(ROOM), Some(2), "one wake per account");
    world.send(whole_list(ALICE, Affiliation::Admin)).unwrap();
    world.send(whole_list(ALICE, Affiliation::Outcast)).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), 2, "nobody in the room was affected");
    assert_eq!(listed_in(&outputs[0]), ["carol@localhost"]);
    assert_eq!(listed_in(&outputs[1]), ["localhost.example"]);
}

#[test]
fn a_full_mailbox_still_forgets_before_its_next_command() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![grant("bob@localhost", Some(Affiliation::Admin))],
    );
    for _ in 0..ROOM_MAILBOX {
        world.send(whole_list(ALICE, Affiliation::Admin)).unwrap();
    }
    let mut context = Context::from_waker(Waker::noop());
    for _ in 0..RELIABLE_HEADROOM {
        let command = world.command(whole_list(ALICE, Affiliation::Admin));
        let mut deliver = Box::pin(world.registry.deliver(ROOM, command));
        assert!(deliver.as_mut().poll(&mut context).is_ready());
    }
    let full = Some(ROOM_MAILBOX + RELIABLE_HEADROOM);
    assert_eq!(world.registry.queued(ROOM), full);

    world.registry.forget("bob@localhost");
    assert_eq!(world.registry.queued(ROOM), full, "the pass queued nothing");
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), ROOM_MAILBOX + RELIABLE_HEADROOM);
    assert!(outputs.iter().all(|output| listed_in(output).is_empty()));
}

#[test]
fn a_room_that_a_deleted_account_owns_ends_with_nothing_else_sent() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![grant("bob@localhost", Some(Affiliation::Member))],
    );
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();

    world.registry.forget("bob@localhost");
    world.registry.forget("alice@localhost");
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs.len(), 1, "only the destruction has output");
    assert!(matches!(
        &outputs[0].event,
        Some(Event::Destroyed { members, reason: None, .. }) if members.len() == 2
    ));
    assert_eq!(world.registry.entries(), 0);
}

#[test]
fn a_running_room_that_a_deleted_account_neither_owns_nor_lists_sends_nothing() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![grant("bob@localhost", Some(Affiliation::Member))],
    );
    world.send(join(CAROL, "carol")).unwrap();
    world.step();
    world.outputs();

    world.registry.forget("carol@localhost");
    world.step();

    assert!(world.outputs().is_empty());
    world.send(whole_list(ALICE, Affiliation::Member)).unwrap();
    world.step();
    assert_eq!(listed_in(&world.outputs()[0]), ["bob@localhost"]);
}

#[test]
fn a_room_without_occupants_forgets_a_deleted_account_at_once() {
    let world = World::new(16, 8);
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world
        .send(set(
            ALICE,
            vec![
                grant("bob@localhost", Some(Affiliation::Member)),
                grant("carol@localhost", Some(Affiliation::Member)),
                ban("dave@localhost", TREASON),
            ],
        ))
        .unwrap();
    world.send(leave(ALICE)).unwrap();
    world.step();
    world.outputs();
    assert!(world.registry.is_dormant(ROOM));
    let launched = world.outbound.detached.get();

    world.registry.forget("bob@localhost");
    world.registry.forget("dave@localhost");

    assert!(world.registry.is_dormant(ROOM));
    assert_eq!(world.outbound.detached.get(), launched, "no actor started");
    world.send(whole_list(ALICE, Affiliation::Member)).unwrap();
    world.send(whole_list(ALICE, Affiliation::Outcast)).unwrap();
    world.step();
    let outputs = world.outputs();
    assert_eq!(listed_in(&outputs[0]), ["carol@localhost"]);
    assert!(listed_in(&outputs[1]).is_empty());
}

fn stored(jid: &str, affiliation: Listed, reason: Option<&str>) -> StoredAffiliation {
    StoredAffiliation {
        jid: jid.into(),
        affiliation,
        reason: reason.map(Into::into),
    }
}

/// A persistent room that alice owns and occupies, with bob in it as a member, and nothing stored since.
fn stored_room(world: &World) {
    world.send(join(ALICE, "alice")).unwrap();
    world.send(submit(ALICE, persistence(true))).unwrap();
    world
        .send(affiliate(ALICE, "bob@localhost", Some(Affiliation::Member)))
        .unwrap();
    world.send(join(BOB, "bob")).unwrap();
    world.step();
    world.outputs();
    world.store.take();
}

#[test]
fn a_persistent_room_stores_each_changed_entry_before_it_answers() {
    let world = World::new(16, 8);
    stored_room(&world);

    world
        .send(set(
            ALICE,
            vec![
                ban("bob@localhost", TREASON),
                grant("carol@localhost", Some(Affiliation::Member)),
                grant("carol@localhost", Some(Affiliation::Admin)),
                grant("dave@localhost", None),
                ban("montague.lit", ""),
            ],
        ))
        .unwrap();
    world.step();
    assert_eq!(
        world.store.take(),
        [Stored::Affiliations(
            ROOM.into(),
            vec![
                stored("bob@localhost", Listed::Outcast, Some(TREASON)),
                stored("carol@localhost", Listed::Admin, None),
                stored("montague.lit", Listed::Outcast, Some("")),
            ],
            Vec::new(),
        )]
    );
    assert_eq!(world.outputs()[0].reply, Some(Reply::Done));

    world
        .send(set(
            ALICE,
            vec![
                ban("bob@localhost", TREASON),
                grant("carol@localhost", None),
                grant("erin@localhost", None),
            ],
        ))
        .unwrap();
    world
        .send(set(ALICE, vec![ban("bob@localhost", TREASON)]))
        .unwrap();
    world.step();
    assert_eq!(
        world.store.take(),
        [Stored::Affiliations(
            ROOM.into(),
            Vec::new(),
            vec!["carol@localhost".into()]
        )],
        "an unchanged entry is not written again"
    );
}

#[test]
fn a_set_of_64_items_is_one_store_write() {
    let world = World::new(16, 8);
    stored_room(&world);
    let items: Vec<AffiliationItem> = (0..64)
        .map(|index| ban(&format!("m{index:02}@localhost"), TREASON))
        .collect();

    world.send(set(ALICE, items)).unwrap();
    world.step();

    let writes = world.store.take();
    let [Stored::Affiliations(room, put, delete)] = &writes[..] else {
        panic!("expected one write, got {writes:?}");
    };
    assert_eq!(&**room, ROOM);
    assert_eq!(put.len(), 64);
    assert!(delete.is_empty());
}

#[test]
fn a_failed_store_answers_an_error_and_changes_no_list_or_occupant() {
    let world = World::new(16, 8);
    stored_room(&world);
    world.store.failing.store(true, Ordering::Relaxed);

    world
        .send(set(
            ALICE,
            vec![
                ban("bob@localhost", TREASON),
                grant("carol@localhost", Some(Affiliation::Admin)),
            ],
        ))
        .unwrap();
    world.send(whole_list(ALICE, Affiliation::Member)).unwrap();
    world.send(whole_list(ALICE, Affiliation::Outcast)).unwrap();
    world.send(whole_list(ALICE, Affiliation::Admin)).unwrap();
    world.step();

    let outputs = world.outputs();
    assert_eq!(outputs[0].reply, Some(Reply::StorageFailed));
    assert!(outputs[0].event.is_none(), "no presence is sent");
    assert_eq!(listed_in(&outputs[1]), ["bob@localhost"]);
    assert!(listed_in(&outputs[2]).is_empty());
    assert!(listed_in(&outputs[3]).is_empty());
    assert!(world.store.take().is_empty());
    world.send(leave(BOB)).unwrap();
    world.step();
    assert!(
        matches!(&world.outputs()[0].event, Some(Event::Departed { .. })),
        "bob is still in the room"
    );
}

#[test]
fn a_refused_set_calls_the_store_not_at_all() {
    let world = World::new(16, 8);
    stored_room(&world);
    let members = |batch: usize| -> Vec<AffiliationItem> {
        (0..64)
            .map(|index| {
                grant(
                    &format!("m{batch:02}{index:02}@localhost"),
                    Some(Affiliation::Member),
                )
            })
            .collect()
    };

    world
        .send(affiliate(BOB, "carol@localhost", Some(Affiliation::Member)))
        .unwrap();
    world
        .send(affiliate(
            ALICE,
            "alice@localhost",
            Some(Affiliation::Admin),
        ))
        .unwrap();
    for batch in 0..16 {
        world.send(set(ALICE, members(batch))).unwrap();
    }
    world.step();

    let replies: Vec<_> = world
        .outputs()
        .iter()
        .map(|output| output.reply.clone())
        .collect();
    assert_eq!(replies[0], Some(Reply::Forbidden));
    assert_eq!(replies[1], Some(Reply::NotAllowed));
    assert_eq!(replies[17], Some(Reply::ResourceConstraint));
    let stored = world.store.take();
    assert!(
        stored
            .iter()
            .all(|write| matches!(write, Stored::Affiliations(_, put, _) if put.len() == 64)),
        "only the accepted sets are stored: {stored:?}"
    );
    assert_eq!(stored.len(), 15, "the 16th set is refused");
}

#[test]
fn a_temporary_room_stores_nothing_and_stores_its_whole_lists_once_it_becomes_persistent() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![
            grant("erin@localhost", Some(Affiliation::Admin)),
            ban("bob@localhost", TREASON),
            grant("carol@localhost", Some(Affiliation::Member)),
        ],
    );
    assert!(world.store.take().is_empty());

    world.send(submit(ALICE, persistence(true))).unwrap();
    world
        .send(super::change_subject(ALICE, "<subject>Toil</subject>"))
        .unwrap();
    world.step();

    let writes = world.store.take();
    let [
        Stored::Put(_, _, Some(lists)),
        Stored::Put(
            _,
            RoomRecord {
                subject: Some(_), ..
            },
            None,
        ),
    ] = &writes[..]
    else {
        panic!("expected the record with the lists, then the record alone: {writes:?}");
    };
    assert_eq!(
        lists,
        &[
            stored("bob@localhost", Listed::Outcast, Some(TREASON)),
            stored("carol@localhost", Listed::Member, None),
            stored("erin@localhost", Listed::Admin, None),
        ]
    );
}

#[test]
fn a_running_persistent_room_unstores_a_deleted_accounts_entry_again_and_forgets_it() {
    let world = World::new(16, 8);
    stored_room(&world);
    world
        .send(set(
            ALICE,
            vec![
                grant("carol@localhost", Some(Affiliation::Admin)),
                ban("localhost.example", TREASON),
            ],
        ))
        .unwrap();
    world.step();
    world.outputs();
    world.store.take();

    world.registry.forget("dave@localhost");
    world.step();
    assert!(world.store.take().is_empty(), "no entry, no write");

    world.registry.forget("carol@localhost");
    world.step();
    assert_eq!(
        world.store.take(),
        [Stored::DeleteAffiliation(
            ROOM.into(),
            "carol@localhost".into()
        )]
    );

    world.store.failing.store(true, Ordering::Relaxed);
    world.registry.forget("bob@localhost");
    world.send(whole_list(ALICE, Affiliation::Member)).unwrap();
    world.send(whole_list(ALICE, Affiliation::Admin)).unwrap();
    world.step();
    let outputs = world.outputs();
    let lists: Vec<_> = outputs
        .iter()
        .filter(|output| output.reply.is_some())
        .map(|output| listed_in(output))
        .collect();
    assert_eq!(
        lists,
        [Vec::<String>::new(), Vec::new()],
        "a failed repeat still forgets"
    );
}

#[test]
fn a_temporary_room_forgets_a_deleted_account_without_a_write() {
    let world = World::new(16, 8);
    running_room(
        &world,
        vec![grant("bob@localhost", Some(Affiliation::Admin))],
    );

    world.registry.forget("bob@localhost");
    world.step();

    assert!(world.store.take().is_empty());
}
