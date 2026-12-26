// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;

use super::*;
use crate::caps::SHA_1;
use crate::pep::interest::directory::{Admission, Answer, Query, Sighting};

const EVICTED: &str = "pep_tracking_evictions_total";
pub(super) const TINY: Limits = Limits {
    contact_resources: 2,
    account_resources: 4,
    server_resources: 6,
    cached: 2,
    queries: 5,
    account_queries: 3,
    contact_queries: 2,
    domain_queries: 4,
    session_queries: 2,
    slot: REQUEST_TIMEOUT,
};

pub(super) struct Bench {
    metrics: Arc<PepMetrics>,
    pub(super) directory: Arc<Directory>,
}

impl Bench {
    pub(super) fn new(limits: Limits) -> Self {
        let metrics = Arc::<PepMetrics>::default();
        Self {
            directory: Arc::new(Directory::with_limits(Arc::clone(&metrics), limits)),
            metrics,
        }
    }

    pub(super) fn sight(&self, account: Option<&str>, jid: &str, ver: Option<&str>) -> Sighting {
        self.sight_hashed(account, jid, SHA_1, ver)
    }

    fn sight_hashed(
        &self,
        account: Option<&str>,
        jid: &str,
        hash: &str,
        ver: Option<&str>,
    ) -> Sighting {
        self.sight_as(account, jid, hash, ver, true)
    }

    /// Records presence as if the roster said this about the contact. Without an account, `jid` is a session.
    pub(super) fn sight_as(
        &self,
        account: Option<&str>,
        jid: &str,
        hash: &str,
        ver: Option<&str>,
        subscriber: bool,
    ) -> Sighting {
        let mut arena = Arena::<G>::try_new(Default::default()).unwrap();
        let jid = Jid::parse_in(jid, &mut arena).unwrap();
        let resource = jid.resolve(&arena).unwrap();
        let account = account.map(key);
        let tracked = match &account {
            Some(account) => Tracked::Remote { account, resource },
            None => Tracked::Local { session: resource },
        };
        let announced = ver.map(|ver| Announced {
            hash: Some(hash),
            node: CLIENT,
            ver,
        });
        match self.directory.sight(tracked, announced, None) {
            Sighting::Unknown { epoch } => {
                let admission = Admission { epoch, subscriber };
                self.directory.sight(tracked, announced, Some(admission))
            }
            sighting => sighting,
        }
    }

    pub(super) fn ask(&self, account: Option<&str>, jid: &str, ver: &str) -> Option<Query> {
        match self.sight(account, jid, Some(ver)) {
            Sighting::Ask(query) => Some(query),
            _ => None,
        }
    }

    fn learn(&self, jid: &str, ver: &str) {
        self.ask(None, jid, ver)
            .unwrap()
            .settle(Answer::Learned(vec![ver.into()]))
            .unwrap();
    }

    fn available(&self, account: &str, jid: &str) -> bool {
        self.directory.is_available(account, jid)
    }

    fn evicted(&self, reason: &str) -> u64 {
        self.sample(&format!("{EVICTED}{{reason=\"{reason}\"}}"))
    }

    pub(super) fn sample(&self, series: &str) -> u64 {
        sample(&self.metrics, series)
    }
}

#[test]
fn the_default_limits_are_the_documented_ones() {
    let limits = Limits::DEFAULT;
    assert_eq!(limits.contact_resources, 8);
    assert_eq!(limits.account_resources, 1_024);
    assert_eq!(limits.server_resources, 262_144);
    assert_eq!(limits.cached, 2_048);
    assert_eq!(limits.queries, 32);
    assert_eq!(limits.account_queries, 4);
    assert_eq!(limits.contact_queries, 2);
    assert_eq!(limits.domain_queries, 16);
    assert_eq!(limits.session_queries, 4);
    assert_eq!(limits.slot, Duration::from_secs(20));
}

#[test]
fn a_contact_replaces_only_its_own_least_recent_resource() {
    let bench = Bench::new(TINY);
    let other = "eve@remote.example/desk";
    bench.sight(Some(ALICE), other, None);
    for resource in ["1", "2", "1", "3"] {
        bench.sight(Some(ALICE), &format!("{BOB}/{resource}"), None);
    }
    assert!(bench.available(ALICE, &format!("{BOB}/1")));
    assert!(!bench.available(ALICE, &format!("{BOB}/2")));
    assert!(bench.available(ALICE, &format!("{BOB}/3")));
    assert!(bench.available(ALICE, other));
    assert_eq!(bench.evicted("contact_limit"), 1);
    assert_eq!(bench.evicted("account_limit"), 0);
    assert_eq!(bench.sample(REMOTE), 3);
}

#[test]
fn an_account_replaces_its_least_recent_contact_resource() {
    let bench = Bench::new(TINY);
    let carol = "carol@example.com";
    let resource = |index: usize| format!("c{index}@remote.example/desk");
    bench.sight(None, DESK, None);
    bench.sight(Some(carol), BOB_DESK, None);
    for index in [0, 1, 2, 3, 0, 4] {
        bench.sight(Some(ALICE), &resource(index), None);
    }
    let kept: Vec<_> = (0..5)
        .filter(|index| bench.available(ALICE, &resource(*index)))
        .collect();
    assert_eq!(kept, [0, 2, 3, 4]);
    assert!(bench.available(ALICE, DESK));
    assert!(bench.available(carol, BOB_DESK));
    assert_eq!(bench.evicted("account_limit"), 1);
    assert_eq!(bench.evicted("contact_limit"), 0);
}

#[test]
fn a_contact_that_may_not_see_the_account_gives_way_to_one_that_may() {
    let bench = Bench::new(TINY);
    let held = |jid: &str| {
        bench.sight_as(Some(ALICE), jid, SHA_1, Some("v"), false);
    };
    let resource = |index: usize| format!("c{index}@remote.example/desk");
    bench.sight(Some(ALICE), &resource(0), None);
    for index in [1, 2, 3, 4] {
        held(&resource(index));
    }
    assert!(!bench.available(ALICE, &resource(1)));
    for index in [5, 6, 7] {
        bench.sight(Some(ALICE), &resource(index), None);
    }
    held(&resource(8));
    let kept: Vec<_> = (0..9)
        .filter(|index| bench.available(ALICE, &resource(*index)))
        .collect();
    assert_eq!(kept, [0, 5, 6, 7]);
    assert_eq!(bench.evicted("account_limit"), 5);

    let carol = "carol@example.com";
    for resource in ["1", "2", "3"] {
        let jid = format!("{BOB}/{resource}");
        bench.sight_as(Some(carol), &jid, SHA_1, Some("v"), false);
    }
    assert!(!bench.available(carol, &format!("{BOB}/1")));
    assert_eq!(bench.evicted("contact_limit"), 1);
    assert_eq!(bench.sample(REMOTE), 6);
}

#[test]
fn a_held_contact_that_finds_no_room_for_its_request_is_asked_when_another_one_ends() {
    let bench = Bench::new(Limits {
        contact_resources: 3,
        ..TINY
    });
    let held = ["1", "2", "3"].map(|resource| format!("{BOB}/{resource}"));
    for jid in &held {
        bench.sight_as(Some(ALICE), jid, SHA_1, Some(jid), false);
    }
    let mut met = Introduction::default();
    bench.directory.introduce(ALICE, BOB, "a", &mut met);
    bench.directory.introduce(ALICE, BOB, "b", &mut met);
    assert!(met.known.is_empty());
    assert_eq!(met.queries.len(), 2);
    let mut asked = Vec::new();
    while let Some(mut query) = met.queries.pop() {
        let wanted = if asked.is_empty() { "other" } else { "a" };
        asked.push(query.target.to.to_string());
        query.settle(Answer::Learned(vec![wanted.into()]));
        met.queries.append(&mut query.others.queries);
    }
    asked.sort_unstable();
    assert_eq!(asked, held);
    let owed = held.map(|jid| bench.directory.take_owed(ALICE, &jid));
    assert_eq!(owed, [Some("a".into()), None, Some("a".into())]);
}

#[test]
fn a_contact_resource_that_left_frees_its_place() {
    let bench = Bench::new(TINY);
    bench.sight(Some(ALICE), "eve@remote.example/desk", None);
    for _ in 0..10 {
        bench.sight(Some(ALICE), BOB_DESK, None);
        bench.directory.end(ALICE, BOB_DESK);
    }
    assert!(bench.available(ALICE, "eve@remote.example/desk"));
    assert_eq!(bench.evicted("account_limit"), 0);
}

#[test]
fn a_full_server_refuses_new_contact_resources_but_no_sessions() {
    let bench = Bench::new(TINY);
    let account = |index: usize| format!("user{index}@example.com");
    for index in 0..7 {
        bench.sight(Some(&account(index)), BOB_DESK, Some("v"));
    }
    assert!(bench.available(&account(0), BOB_DESK));
    assert!(!bench.available(&account(6), BOB_DESK));
    assert_eq!(bench.evicted("server_limit"), 1);
    assert_eq!(bench.sample(REMOTE), 6);
    bench.sight(None, DESK, None);
    assert!(bench.available(ALICE, DESK));

    bench.directory.end(&account(0), BOB_DESK);
    bench.sight(Some(&account(6)), BOB_DESK, None);
    assert!(bench.available(&account(6), BOB_DESK));
}

#[test]
fn sessions_have_no_limit_of_their_own() {
    let bench = Bench::new(TINY);
    for index in 0..10 {
        bench.sight(None, &format!("{ALICE}/{index}"), None);
    }
    assert_eq!(bench.sample(LOCAL), 10);
    assert!((0..10).all(|index| bench.available(ALICE, &format!("{ALICE}/{index}"))));
}

#[test]
fn a_full_cache_drops_only_what_no_resource_uses() {
    let bench = Bench::new(TINY);
    bench.learn(DESK, "a");
    bench.learn(PHONE, "b");
    bench.learn("alice@example.com/tablet", "c");
    assert_eq!(bench.sample(CACHED), 2);
    let mut found = Vec::new();
    bench
        .directory
        .wanting((ALICE, ALICE), "c", None, &mut found);
    assert_eq!(found, ["alice@example.com/tablet".into()]);
    let other = "carol@example.com/desk";
    assert!(bench.ask(None, other, "c").is_some());

    bench.directory.end(ALICE, PHONE);
    bench.learn("alice@example.com/watch", "d");
    assert_eq!(bench.sample(CACHED), 2);
    assert!(bench.ask(None, other, "a").is_none());
    assert!(bench.ask(None, other, "d").is_none());
    assert!(bench.ask(None, other, "b").is_some());
}

#[test]
fn one_sender_cannot_take_the_requests_of_others() {
    let bench = Bench::new(Limits {
        contact_resources: 3,
        account_resources: 8,
        server_resources: 16,
        ..TINY
    });
    let mut held = Vec::new();
    let mut ask = |account: Option<&str>, jid: &str| {
        let ver = format!("v{}{jid}", account.unwrap_or_default());
        let query = bench.ask(account, jid, &ver);
        let asked = query.is_some();
        held.extend(query);
        asked
    };
    assert!(ask(Some(ALICE), "bob@slow.example/1"));
    assert!(ask(Some(ALICE), "bob@slow.example/2"));
    assert!(!ask(Some(ALICE), "bob@slow.example/3"), "contact share");
    assert!(ask(Some(ALICE), "eve@slow.example/1"));
    assert!(!ask(Some(ALICE), "dan@other.example/1"), "account share");
    assert!(ask(Some("carol@example.com"), "bob@slow.example/1"));
    assert!(
        !ask(Some("dave@example.com"), "eve@slow.example/1"),
        "domain share"
    );
    assert!(ask(Some("dave@example.com"), "eve@other.example/1"));
    assert!(
        !ask(Some("erin@example.com"), "eve@third.example/1"),
        "limit for contacts"
    );
    assert!(ask(None, "alice@example.com/1"));
    assert!(ask(None, "alice@example.com/2"));
    assert!(!ask(None, "alice@example.com/3"), "session share");
    for account in ["carol", "dave", "erin"] {
        assert!(ask(None, &format!("{account}@example.com/1")));
    }
    assert!(!ask(None, "frank@example.com/1"), "limit for sessions");
    assert_eq!(bench.sample(&queries("skipped")), 6);

    held.clear();
    assert_eq!(bench.sample(&queries("skipped")), 16);
    assert!(bench.ask(None, "frank@example.com/1", "v").is_some());
}

#[test]
fn neither_sessions_nor_contacts_can_take_the_requests_of_the_other() {
    let bench = Bench::new(Limits::DEFAULT);
    let account = |index: usize| format!("user{index}@example.com");
    let mut sessions = Vec::new();
    let mut contacts = Vec::new();
    for index in 0..7 {
        for resource in 0..8 {
            let session = format!("{}/{resource}", account(index));
            sessions.extend(bench.ask(None, &session, &session));
        }
    }
    assert_eq!(sessions.len(), 28);
    for resource in 0..8 {
        let session = format!("{}/{resource}", account(7));
        sessions.extend(bench.ask(None, &session, &session));
    }
    assert_eq!(sessions.len(), 32);
    assert!(bench.ask(None, "carol@example.com/1", "carol").is_none());

    for (domain, held) in [("slow", 16), ("silent", 32), ("third", 32)] {
        for index in 0..100 {
            for contact in 0..4 {
                let account = account(index);
                let jid = format!("c{contact}@{domain}.example/desk");
                contacts.extend(bench.ask(Some(&account), &jid, &format!("{index}{jid}")));
            }
        }
        assert_eq!(contacts.len(), held, "{domain}");
    }
    let mut by_account = BTreeMap::<Box<str>, usize>::new();
    for query in &contacts {
        *by_account.entry(query.target.from.clone()).or_default() += 1;
    }
    assert!(by_account.values().all(|held| *held <= 4));

    sessions.clear();
    assert!(bench.ask(Some(ALICE), BOB_DESK, "bob").is_none());
    assert!(bench.ask(None, "carol@example.com/1", "carol").is_some());
}

#[test]
fn a_slot_is_free_again_after_every_outcome() {
    let bench = Bench::new(TINY);
    for round in 0..20 {
        let ver = round.to_string();
        let mut query = bench.ask(Some(ALICE), BOB_DESK, &ver).unwrap();
        match round % 3 {
            0 => assert!(query.settle(Answer::Learned(Vec::new())).is_some()),
            1 => assert!(
                query
                    .settle(Answer::Failed(QueryOutcome::Timeout))
                    .is_some()
            ),
            _ => drop(query),
        }
    }
    assert_eq!(bench.sample(&queries("verified")), 7);
    assert_eq!(bench.sample(&queries("timeout")), 7);
    assert_eq!(bench.sample(&queries("skipped")), 6);
}

#[test]
fn a_dropped_request_leaves_its_waiting_resources_without_interest() {
    let bench = Bench::new(TINY);
    let query = bench.ask(None, DESK, "v").unwrap();
    assert!(bench.ask(None, PHONE, "v").is_none());
    drop(query);
    assert_eq!(bench.sample(&queries("skipped")), 2);
    assert!(bench.ask(None, PHONE, "v").is_some());
}

#[test]
fn a_domain_that_failed_is_asked_again_only_after_the_others() {
    let bench = Bench::new(TINY);
    let slow = |index: usize| format!("c{index}@slow.example/desk");
    let mut query = bench.ask(Some(ALICE), &slow(0), "v").unwrap();
    for index in 1..3 {
        assert!(bench.ask(Some(ALICE), &slow(index), "v").is_none());
    }
    assert!(bench.ask(Some(ALICE), BOB_DESK, "v").is_none());
    let mut asked = vec![query.target.to.to_string()];
    while query
        .settle(Answer::Failed(QueryOutcome::Timeout))
        .is_none()
    {
        asked.push(query.target.to.to_string());
    }
    assert_eq!(asked, [slow(0), BOB_DESK.into(), slow(1), slow(2)]);
    assert_eq!(bench.sample(&queries("timeout")), 4);
}

/// How many requests for `v` fail before `honest` is asked. `react` gets each resource that failed.
fn failures_before(
    bench: &Bench,
    query: &mut Query,
    honest: &str,
    mut react: impl FnMut(&Bench, &str),
) -> Option<usize> {
    for failures in 0..2_000 {
        let asked = query.target.to.to_string();
        if asked == honest {
            return Some(failures);
        }
        query.settle(Answer::Failed(QueryOutcome::Timeout));
        react(bench, &asked);
    }
    None
}

#[test]
fn an_account_with_silent_contacts_on_many_domains_delays_others_once() {
    let bot = |index: usize| format!("bot@d{index}.evil.example/desk");
    for domains in [2, 32, 33, 34, 300] {
        let bench = Bench::new(Limits::DEFAULT);
        let mut query = bench.ask(Some(ALICE), &bot(0), "v").unwrap();
        for index in 1..domains {
            assert!(bench.ask(Some(ALICE), &bot(index), "v").is_none());
        }
        let honest = "carol@example.com/desk";
        assert!(bench.ask(None, honest, "v").is_none());
        assert!(bench.ask(Some(ALICE), BOB_DESK, "v").is_none());
        let announce_again = |bench: &Bench, asked: &str| {
            assert!(bench.ask(Some(ALICE), asked, "v").is_none());
        };
        assert_eq!(
            failures_before(&bench, &mut query, honest, announce_again),
            Some(1)
        );
        assert_eq!(
            failures_before(&bench, &mut query, BOB_DESK, |bench, asked| {
                if asked != honest {
                    announce_again(bench, asked);
                }
            }),
            Some(domains),
            "a contact of the same account"
        );
    }
}

#[test]
fn a_client_that_joins_late_waits_for_two_requests_of_each_account_ahead_of_it_at_most() {
    for (accounts, domains, earlier, expected) in [
        (1, 128, 1, 2),
        (10, 128, 1, 11),
        (10, 128, 100, 20),
        (1, 1, 1, 1),
        (10, 1, 1, 1),
        (10, 1, 100, 1),
    ] {
        let bench = Bench::new(Limits::DEFAULT);
        let mut queries = Vec::new();
        for account in 0..accounts {
            for contact in 0..128 {
                let domain = if domains == 1 {
                    0
                } else {
                    account * domains + contact
                };
                for resource in 0..8 {
                    queries.extend(bench.ask(
                        Some(&format!("user{account}@example.com")),
                        &format!("c{contact}@d{domain}.example/{resource}"),
                        "v",
                    ));
                }
            }
        }
        let mut query = queries.pop().unwrap();
        for _ in 0..earlier {
            query.settle(Answer::Failed(QueryOutcome::Timeout));
        }
        let honest = "carol@example.com/desk";
        assert!(bench.ask(None, honest, "v").is_none());
        assert_eq!(
            failures_before(&bench, &mut query, honest, |_, _| ()),
            Some(expected),
            "{accounts} accounts, {domains} domains, after {earlier} failures"
        );
    }
}

#[test]
fn a_silent_user_of_a_shared_domain_cannot_keep_its_neighbors_waiting() {
    let honest = "bob@big.example/desk";
    for (account, failures) in [("carol@example.com", 1), (ALICE, 2)] {
        let bench = Bench::new(Limits::DEFAULT);
        let mut query = bench.ask(Some(ALICE), "eve@big.example/1", "v").unwrap();
        for (account, jid) in [(ALICE, "eve@big.example/2"), (account, honest)] {
            assert!(bench.ask(Some(account), jid, "v").is_none());
        }
        assert_eq!(
            failures_before(&bench, &mut query, honest, |bench, asked| {
                bench.sight(Some(ALICE), asked, Some("v"));
            }),
            Some(failures),
            "{account}"
        );
    }
}

#[test]
fn silent_clients_that_keep_coming_back_as_new_ones_never_overtake_those_who_wait() {
    const SILENT: usize = 40;
    let bot = |index: usize| {
        (
            format!("user{index}@example.com"),
            format!("bot@d{index}.evil.example/desk"),
        )
    };
    let neighbor = ("user0@example.com", "bob@d0.evil.example/desk");
    for ((account, honest), expected) in [((ALICE, BOB_DESK), SILENT), (neighbor, SILENT + 1)] {
        let bench = Bench::new(Limits::DEFAULT);
        let (first, jid) = bot(0);
        let mut query = bench.ask(Some(&first), &jid, "v").unwrap();
        let mut present: Vec<_> = (0..SILENT).map(bot).collect();
        for (account, jid) in &present[1..] {
            assert!(bench.ask(Some(account), jid, "v").is_none());
        }
        assert!(bench.ask(Some(account), honest, "v").is_none());
        let failures = failures_before(&bench, &mut query, honest, |bench, asked| {
            let (account, _) = present.iter().find(|(_, jid)| jid == asked).unwrap();
            bench.directory.end(account, asked);
            let (account, jid) = bot(present.len());
            assert!(bench.ask(Some(&account), &jid, "v").is_none());
            present.push((account, jid));
        });
        assert_eq!(failures, Some(expected), "{honest}");
    }
}

#[test]
fn a_client_that_leaves_while_it_is_asked_comes_back_at_the_end() {
    let bench = Bench::new(Limits::DEFAULT);
    let mut query = bench.ask(None, DESK, "v").unwrap();
    assert!(bench.ask(None, PHONE, "v").is_none());
    let mut asked = Vec::new();
    for _ in 0..4 {
        let jid = query.target.to.to_string();
        bench.directory.end(ALICE, &jid);
        assert!(bench.ask(None, &jid, "v").is_none());
        asked.push(jid);
        assert!(query.settle(Answer::Failed(QueryOutcome::Error)).is_none());
    }
    assert_eq!(asked, [DESK, PHONE, DESK, PHONE]);
}

#[test]
fn a_client_without_a_free_share_gets_a_second_turn_and_is_then_skipped() {
    let (carol, dave) = ("carol@example.com/desk", "dave@example.com/desk");
    for (stays_full, expected) in [
        (true, &[carol, dave][..]),
        (false, &[carol, BOB_DESK, dave]),
    ] {
        let bench = Bench::new(Limits {
            contact_queries: 1,
            ..TINY
        });
        let mut held = bench.ask(Some(ALICE), &format!("{BOB}/held"), "other");
        let mut query = bench.ask(None, "erin@example.com/desk", "v").unwrap();
        for (account, jid) in [(Some(ALICE), BOB_DESK), (None, carol), (None, dave)] {
            assert!(bench.ask(account, jid, "v").is_none());
        }
        let mut asked = Vec::new();
        while query.settle(Answer::Failed(QueryOutcome::Error)).is_none() {
            asked.push(query.target.to.to_string());
            if !stays_full {
                held = None;
            }
        }
        assert_eq!(asked, expected);
        drop(held);
        assert_eq!(
            bench.sample(&queries("skipped")),
            if stays_full { 2 } else { 1 }
        );
        assert!(bench.ask(Some(ALICE), BOB_DESK, "v").is_some());
    }
}

#[test]
fn an_account_without_a_free_share_loses_one_client_at_a_time() {
    let bench = Bench::new(Limits {
        account_queries: 1,
        ..TINY
    });
    let held = bench.ask(Some(ALICE), "eve@remote.example/desk", "other");
    let mut query = bench.ask(None, "user0@example.com/desk", "v").unwrap();
    for index in 0..3 {
        let contact = format!("c{index}@remote.example/desk");
        assert!(bench.ask(Some(ALICE), &contact, "v").is_none());
        let session = format!("user{}@example.com/desk", index + 1);
        assert!(bench.ask(None, &session, "v").is_none());
    }
    query.settle(Answer::Failed(QueryOutcome::Error));
    assert_eq!(*query.target.to, *"user1@example.com/desk");
    query.settle(Answer::Failed(QueryOutcome::Error));
    drop(held);
    assert_eq!(bench.sample(&queries("skipped")), 2);
}

#[test]
fn an_account_created_again_starts_clean_while_an_old_request_is_in_flight() {
    let carol = "carol@example.com/desk";
    let session = |index: usize| format!("{ALICE}/{index}");
    for (account, old) in [(None, DESK), (Some(ALICE), BOB_DESK)] {
        let bench = Bench::new(Limits {
            domain_queries: 1,
            ..Limits::DEFAULT
        });
        let mut query = bench.ask(account, old, "v").unwrap();
        let ask = |index| bench.ask(None, &session(index), &index.to_string());
        let mut held: Vec<_> = (0..3).filter_map(ask).collect();
        bench.directory.forget(ALICE);
        held.extend((3..7).filter_map(ask));
        assert_eq!(held.len(), 7);
        let neighbor = bench.ask(Some("carol@example.com"), "eve@remote.example/desk", "w");
        assert_eq!(neighbor.is_some(), account.is_none(), "domain share");
        held.clear();

        assert!(bench.ask(None, PHONE, "v").is_none());
        assert!(bench.ask(None, carol, "v").is_none());
        for next in [PHONE, carol] {
            query.settle(Answer::Failed(QueryOutcome::Timeout));
            assert_eq!(*query.target.to, *next);
        }
        let reports = query.settle(Answer::Learned(vec!["n".into()])).unwrap();
        assert_eq!(reports.len(), 1);
    }
}

#[test]
fn a_request_that_moves_to_another_resource_stays_within_its_share() {
    let others = ["bob@a.example/1", "bob@a.example/2", "eve@a.example/1"];
    for (others, has_share) in [(&others[..], false), (&others[..2], true)] {
        let bench = Bench::new(TINY);
        let ask = |jid: &&str| bench.ask(Some(ALICE), jid, jid).unwrap();
        let _held: Vec<_> = others.iter().map(ask).collect();
        let mut query = bench.ask(None, DESK, "v").unwrap();
        assert!(bench.ask(Some(ALICE), BOB_DESK, "v").is_none());
        let is_over = query.settle(Answer::Failed(QueryOutcome::Error)).is_some();
        assert_eq!(is_over, !has_share);
        assert_eq!(bench.sample(&queries("skipped")), u64::from(!has_share));
    }
}

#[test]
fn a_request_counts_for_the_resource_that_it_moved_to() {
    let bench = Bench::new(Limits {
        contact_resources: 4,
        contact_queries: 1,
        ..TINY
    });
    let resource = |index: usize| format!("{BOB}/{index}");
    let mut query = bench.ask(None, DESK, "v").unwrap();
    for index in 0..2 {
        assert!(bench.ask(Some(ALICE), &resource(index), "v").is_none());
    }
    for index in 0..2 {
        assert!(query.settle(Answer::Failed(QueryOutcome::Error)).is_none());
        assert_eq!(*query.target.to, resource(index));
        assert!(bench.ask(Some(ALICE), &resource(2), "other").is_none());
    }
    assert!(query.settle(Answer::Failed(QueryOutcome::Error)).is_some());
    let next = query.others.queries.pop().unwrap();
    assert_eq!(*next.target.to, resource(2));
}

#[test]
fn a_resource_that_waits_for_room_keeps_its_earlier_interest_until_it_is_asked() {
    let bench = Bench::new(Limits {
        session_queries: 1,
        ..TINY
    });
    bench.learn(DESK, "a");
    let mut query = bench.ask(None, PHONE, "b").unwrap();
    assert!(bench.ask(None, DESK, "c").is_none());
    let wants = || {
        let mut found = Vec::new();
        bench
            .directory
            .wanting((ALICE, ALICE), "a", None, &mut found);
        !found.is_empty()
    };
    assert!(wants());
    query.settle(Answer::Learned(Vec::new()));
    let mut next = query.others.queries.pop().unwrap();
    assert_eq!(*next.target.to, *DESK);
    assert!(wants());
    next.settle(Answer::Failed(QueryOutcome::Error));
    assert!(!wants());
}

#[test]
fn every_waiting_resource_learns_a_shared_outcome() {
    let bench = Bench::new(Limits::DEFAULT);
    let mut query = bench.ask(None, "user0@example.com/desk", "v").unwrap();
    for index in 1..1_000 {
        let session = format!("user{index}@example.com/desk");
        assert!(bench.ask(None, &session, "v").is_none());
    }
    let reports = query.settle(Answer::Learned(vec!["n".into()])).unwrap();
    assert_eq!(reports.len(), 1_000);
}

#[test]
fn a_roster_read_before_a_deletion_admits_nothing() {
    let bench = Bench::new(TINY);
    let account = key(ALICE);
    let mut arena = Arena::<G>::try_new(Default::default()).unwrap();
    let jid = Jid::parse_in(BOB_DESK, &mut arena).unwrap();
    let tracked = Tracked::Remote {
        account: &account,
        resource: jid.resolve(&arena).unwrap(),
    };
    let Sighting::Unknown { epoch } = bench.directory.sight(tracked, None, None) else {
        panic!("tracked without a roster");
    };
    bench.directory.forget(ALICE);
    assert!(matches!(
        bench.directory.sight(
            tracked,
            None,
            Some(Admission {
                epoch,
                subscriber: true
            })
        ),
        Sighting::Unknown { .. }
    ));
    assert!(!bench.available(ALICE, BOB_DESK));
}
