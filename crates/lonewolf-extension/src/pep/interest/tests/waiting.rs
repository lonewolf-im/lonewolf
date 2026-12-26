// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::pin::pin;
use std::task::{Context, Waker};

use super::limits::{Bench, TINY};
use super::*;
use crate::caps::SHA_1;
use crate::pep::interest::directory::{Answer, Query};

const TIMEOUT: Answer = Answer::Failed(QueryOutcome::Timeout);

/// A directory whose requests stay in flight until the test ends them.
struct Requests {
    bench: Bench,
    in_flight: Vec<Query>,
    /// Everyone who was ever asked, in this order.
    asked: Vec<String>,
    told: Vec<String>,
}

impl Requests {
    fn new(limits: Limits) -> Self {
        Self {
            bench: Bench::new(limits),
            in_flight: Vec::new(),
            asked: Vec::new(),
            told: Vec::new(),
        }
    }

    /// Announces capabilities. Without an account, `jid` is a session.
    fn announce(&mut self, account: Option<&str>, jid: &str, ver: &str) {
        let query = self.bench.ask(account, jid, ver);
        self.send(query);
    }

    fn send(&mut self, queries: impl IntoIterator<Item = Query>) {
        for query in queries {
            self.asked.push(query.target.to.to_string());
            self.in_flight.push(query);
        }
        self.check();
    }

    /// Ends the request that is in flight for the longest time.
    fn end_first(&mut self, answer: Answer) {
        self.end(0, answer);
    }

    /// Ends the request to this resource.
    fn end_of(&mut self, jid: &str, answer: Answer) {
        self.end(self.position(jid).unwrap(), answer);
    }

    fn end(&mut self, index: usize, answer: Answer) {
        let mut query = self.in_flight.remove(index);
        if matches!(answer, Answer::Failed(QueryOutcome::Timeout)) {
            query.held += REQUEST_TIMEOUT;
        }
        let reports = query.settle(answer);
        let others = std::mem::take(&mut query.others);
        if reports.is_none() {
            self.send([query]);
        }
        self.send(others.queries);
        for report in reports.iter().flatten().chain(&others.known) {
            let nodes: Vec<_> = report.nodes.iter().collect();
            self.told
                .push(format!("{}: {}", report.resource, nodes.join(" ")));
        }
        assert!(self.bench.directory.left_waiting().is_empty());
        assert!(self.bench.directory.most_moves() <= 3);
    }

    /// Lets every request that is in flight now time out.
    fn time_out_all(&mut self) {
        for _ in 0..self.in_flight.len() {
            self.end_first(TIMEOUT);
        }
    }

    fn position(&self, jid: &str) -> Option<usize> {
        self.in_flight
            .iter()
            .position(|query| *query.target.to == *jid)
    }

    fn is_asked(&self, jid: &str) -> bool {
        self.position(jid).is_some()
    }

    fn count(&self, holds: impl Fn(&Query) -> bool) -> usize {
        self.in_flight.iter().filter(|query| holds(query)).count()
    }

    fn check(&self) {
        let limits = Limits::DEFAULT;
        let mut shares = BTreeMap::<_, usize>::new();
        for query in &self.in_flight {
            let to = query.target.to.split_once('/').unwrap().0;
            let (keys, most) = match query.target.origin {
                Origin::Local => (
                    [("sessions", ""), ("sessions of", to), ("", "")],
                    [limits.queries, limits.session_queries, usize::MAX],
                ),
                Origin::Remote => (
                    [
                        ("contacts", ""),
                        ("contacts of", &*query.target.from),
                        ("domain", to.split_once('@').unwrap().1),
                    ],
                    [
                        limits.queries,
                        limits.account_queries,
                        limits.domain_queries,
                    ],
                ),
            };
            for (key, most) in keys.into_iter().zip(most) {
                let count = shares.entry(key).or_default();
                *count += 1;
                assert!(*count <= most, "{key:?}");
            }
            let of_contact = self.count(|other| {
                other.target.from == query.target.from
                    && other.target.to.split_once('/').unwrap().0 == to
            });
            assert!(
                query.target.origin == Origin::Local || of_contact <= limits.contact_queries,
                "{to}"
            );
        }
    }
}

fn learned(node: &str) -> Answer {
    Answer::Learned(vec![node.into()])
}

fn user(index: usize) -> String {
    format!("user{index}@example.com")
}

fn session(index: usize) -> String {
    format!("user{index}@example.com/desk")
}

#[test]
fn an_account_learns_the_interest_of_all_clients_without_a_new_presence() -> TestResult {
    let mut test = Harness::new()?;
    let nodes = ["a", "b", "c", "d", "e", "f", "g", "h", "i"];
    let client = |index: usize| format!("c{}@remote.example/{index}", index / 3);
    for (index, node) in nodes.into_iter().enumerate() {
        let contact = format!("c{}@remote.example", index / 3);
        test.subscribe(ALICE, &contact, SubscriptionState::Both)?;
        let available = ContactPresenceKind::Available;
        test.remote(ALICE, &client(index), available, &sha1(&[node]))?;
    }
    assert_eq!(test.requests().len(), 4);
    for answered in 0..nodes.len() {
        let request = test.requests()[0].clone();
        let node = nodes
            .into_iter()
            .find(|node| request.contains(&ver(&[node])));
        test.answer_with(&features(&[node.unwrap()]));
        let left = nodes.len() - answered - 1;
        assert!(test.requests().len() <= 4);
        assert_eq!(test.requests().is_empty(), left == 0);
    }
    let mut told = test.sink.take();
    told.sort_unstable();
    let expected = nodes.into_iter().enumerate();
    let expected = expected.map(|(index, node)| format!("{ALICE} sees {}: {node}", client(index)));
    assert!(told.into_iter().eq(expected));
    assert_eq!(test.sample(&queries("verified")), 9);
    Ok(())
}

#[test]
fn contacts_that_never_answer_do_not_keep_others_of_the_account_from_being_asked() {
    let mut requests = Requests::new(Limits::DEFAULT);
    for index in 0..100 {
        let silent = format!("c{index}@silent.example/desk");
        requests.announce(Some(ALICE), &silent, &silent);
    }
    requests.announce(Some(ALICE), BOB_DESK, "v");
    assert_eq!(requests.in_flight.len(), 4);
    assert!(!requests.is_asked(BOB_DESK));
    for ended in 1.. {
        requests.end_first(TIMEOUT);
        if requests.is_asked(BOB_DESK) {
            assert_eq!(ended, 2);
            break;
        }
    }
    requests.end_of(BOB_DESK, learned("a"));
    assert_eq!(requests.told, [format!("{BOB_DESK}: a")]);
}

#[test]
fn every_account_is_asked_after_a_restart_in_the_order_of_arrival() {
    let mut requests = Requests::new(Limits::DEFAULT);
    let sessions: Vec<_> = (0..200).map(session).collect();
    for session in &sessions {
        requests.announce(None, session, session);
    }
    assert_eq!(requests.in_flight.len(), 32);
    while let Some(query) = requests.in_flight.first() {
        let node = query.target.to.to_string();
        requests.end_first(learned(&node));
    }
    assert_eq!(requests.asked, sessions);
    let told: Vec<_> = sessions.iter().map(|jid| format!("{jid}: {jid}")).collect();
    assert_eq!(requests.told, told);
    for index in 0..200 {
        requests.bench.directory.forget(&user(index));
    }
    assert!(requests.bench.directory.is_empty());
}

#[test]
fn a_domain_that_never_answers_leaves_room_for_the_others() {
    let mut requests = Requests::new(Limits::DEFAULT);
    let silent = |index: usize| format!("eve{index}@silent.example/desk");
    let healthy = |index: usize| format!("bob{index}@healthy.example/desk");
    for index in 0..1_000 {
        requests.announce(Some(&user(index)), &silent(index), &silent(index));
    }
    for index in 0..1_000 {
        requests.announce(Some(&user(index)), &healthy(index), &healthy(index));
    }
    let held = |requests: &Requests, domain: &str| {
        requests.count(|query| query.target.to.contains(domain))
    };
    for answered in 0..1_000 {
        assert_eq!(held(&requests, "silent"), 16);
        assert_eq!(held(&requests, "healthy"), 16.min(1_000 - answered));
        requests.end_of(&healthy(answered), learned("a"));
    }
    assert_eq!(requests.told.len(), 1_000);
}

#[test]
fn an_account_waits_for_one_request_of_each_account_ahead_of_it_at_most() {
    for (accounts, rounds) in [(8, 1), (32, 2), (100, 4), (320, 11)] {
        let mut requests = Requests::new(Limits::DEFAULT);
        for client in 0..10 {
            for account in 0..accounts {
                let session = format!("{}/{client}", user(account));
                requests.announce(None, &session, &session);
            }
        }
        let honest = "carol@example.com/desk";
        requests.announce(None, honest, "v");
        let mut waited = 0;
        while !requests.is_asked(honest) {
            requests.time_out_all();
            waited += 1;
        }
        assert_eq!(waited, rounds, "{accounts} accounts");
    }
}

#[test]
fn a_request_with_many_silent_clients_gives_way_after_one_timeout() {
    let mut requests = Requests::new(Limits::DEFAULT);
    for client in 0..32 {
        for account in 0..8 {
            let jid = format!("eve{client}@d{account}.example/desk");
            let ver = format!("{account}/{}", client % 4);
            requests.announce(Some(&user(account)), &jid, &ver);
        }
    }
    assert_eq!(requests.in_flight.len(), 32);
    requests.announce(Some(ALICE), BOB_DESK, "v");
    for _ in 0..8 {
        requests.end_first(TIMEOUT);
        assert!(!requests.is_asked(BOB_DESK));
    }
    requests.end_first(TIMEOUT);
    assert!(requests.is_asked(BOB_DESK));
    assert_eq!(requests.in_flight.len(), 32);
}

#[test]
fn a_request_that_fails_early_keeps_its_slot_for_the_clients_that_wait_for_it() {
    let mut requests = Requests::new(Limits {
        session_queries: 1,
        ..Limits::DEFAULT
    });
    requests.announce(None, DESK, "v");
    requests.announce(None, PHONE, "v");
    let tablet = "alice@example.com/tablet";
    requests.announce(None, tablet, "w");
    requests.end_first(Answer::Failed(QueryOutcome::Error));
    assert_eq!(requests.asked, [DESK, PHONE]);
    requests.end_first(TIMEOUT);
    assert_eq!(requests.asked, [DESK, PHONE, tablet]);
}

#[test]
fn a_client_whose_request_gave_way_is_asked_before_those_that_came_later() {
    let mut requests = Requests::new(Limits {
        queries: 1,
        ..Limits::DEFAULT
    });
    requests.announce(None, &session(0), "v");
    requests.announce(None, &session(1), "v");
    requests.announce(None, &session(2), "w");
    for index in 3..40 {
        requests.announce(None, &session(index), "v");
    }
    for _ in 1..40 {
        requests.end_first(TIMEOUT);
    }
    let expected: Vec<_> = (0..40).map(session).collect();
    assert_eq!(requests.asked, expected);
    requests.end_first(TIMEOUT);
    assert!(requests.in_flight.is_empty());
}

#[test]
fn a_client_in_the_second_line_keeps_its_turn_when_the_request_ends() {
    let mut requests = Requests::new(Limits {
        queries: 1,
        ..Limits::DEFAULT
    });
    let contact = |index: usize| format!("c{index}@d{index}.example/desk");
    requests.announce(Some(&user(0)), &contact(0), "x");
    requests.announce(None, DESK, "v");
    requests.announce(Some(&user(1)), &contact(1), "v");
    requests.announce(Some(&user(2)), &contact(2), "w");
    requests.announce(None, PHONE, "v");
    requests.end_of(DESK, Answer::Failed(QueryOutcome::Error));
    requests.end_of(PHONE, TIMEOUT);
    requests.end_of(&contact(0), TIMEOUT);
    assert!(requests.is_asked(&contact(1)));
}

#[test]
fn clients_that_come_back_after_every_failure_do_not_overtake_one_that_waits() {
    const SILENT: usize = 64;
    let mut requests = Requests::new(Limits::DEFAULT);
    let mut round = 0;
    let announce = |requests: &mut Requests, round: usize| {
        for index in 0..SILENT {
            let ver = format!("{}", (index + round) % 40);
            requests.announce(None, &session(index), &ver);
        }
    };
    announce(&mut requests, round);
    let honest = "carol@example.com/desk";
    requests.announce(None, honest, "39");
    while !requests.is_asked(honest) {
        requests.time_out_all();
        round += 1;
        assert!(round <= 3, "never asked");
        announce(&mut requests, round);
    }
}

#[test]
fn a_client_that_failed_is_not_asked_again() {
    let mut requests = Requests::new(Limits::DEFAULT);
    let mut expected = Vec::new();
    for account in 0..20 {
        for client in 0..8 {
            let contact = format!("c{client}@d{account}.example/desk");
            requests.announce(Some(&user(account)), &contact, &format!("{}", client % 5));
            expected.push(contact);
            let session = format!("{}/{client}", user(account));
            requests.announce(None, &session, &format!("{}", client % 5));
            expected.push(session);
        }
    }
    while !requests.in_flight.is_empty() {
        requests.end_first(TIMEOUT);
    }
    requests.asked.sort_unstable();
    expected.sort_unstable();
    assert_eq!(requests.asked, expected);
    assert!(requests.told.is_empty());
}

#[test]
fn one_answer_serves_clients_that_wait_for_room_too() {
    let mut requests = Requests::new(Limits::DEFAULT);
    for index in 0..4 {
        requests.announce(None, &format!("{ALICE}/{index}"), &format!("{index}"));
    }
    requests.announce(None, DESK, "v");
    let carol = "carol@example.com/desk";
    requests.announce(None, carol, "v");
    assert!(!requests.is_asked(DESK));
    assert_eq!(requests.in_flight.len(), 5);
    requests.end_of(carol, learned("a"));
    assert_eq!(requests.told, [format!("{carol}: a"), format!("{DESK}: a")]);
    requests.time_out_all();
    assert_eq!(requests.asked.len(), 5);
}

#[test]
fn one_answer_serves_many_clients_that_wait_for_room_even_when_it_is_not_cached() {
    const CLIENTS: usize = 600;
    let mut requests = Requests::new(Limits {
        cached: 0,
        ..Limits::DEFAULT
    });
    for index in 0..32 {
        requests.announce(None, &session(index), &format!("{index}"));
    }
    for index in 32..32 + CLIENTS {
        requests.announce(None, &session(index), "v");
    }
    requests.end_first(TIMEOUT);
    assert_eq!(requests.asked.len(), 33);
    requests.end_of(&session(32), learned("a"));
    assert_eq!(requests.told.len(), CLIENTS);
    requests.time_out_all();
    assert_eq!(requests.asked.len(), 33);
}

#[test]
fn an_account_keeps_its_turn_when_more_of_its_clients_wait() {
    let mut requests = Requests::new(Limits {
        queries: 1,
        ..Limits::DEFAULT
    });
    let clients = [
        "carol@example.com/desk",
        DESK,
        "dave@example.com/desk",
        PHONE,
    ];
    for client in clients {
        requests.announce(None, client, client);
    }
    while !requests.in_flight.is_empty() {
        requests.end_first(TIMEOUT);
    }
    assert_eq!(requests.asked, clients);
}

#[test]
fn a_client_that_waits_for_room_is_asked_in_its_turn_although_its_hash_is_in_flight() {
    let mut requests = Requests::new(Limits {
        queries: 2,
        ..Limits::DEFAULT
    });
    for (index, ver) in ["a", "b", "v", "v", "w", "x"].into_iter().enumerate() {
        requests.announce(None, &session(index), ver);
    }
    requests.end_first(TIMEOUT);
    requests.end_first(TIMEOUT);
    assert_eq!(requests.asked, [0, 1, 2, 3].map(session));
    requests.announce(None, &session(6), "v");
    requests.end_first(Answer::Failed(QueryOutcome::Error));
    assert_eq!(requests.asked, [0, 1, 2, 3, 6].map(session));
}

#[test]
fn silent_accounts_with_one_hash_delay_others_like_those_with_different_ones() {
    for (accounts, rounds) in [(8, 1), (32, 1), (33, 2), (100, 4), (320, 10)] {
        for ver in ["v", "w"] {
            let mut requests = Requests::new(Limits::DEFAULT);
            for account in 0..accounts {
                requests.announce(None, &session(account), "v");
            }
            assert_eq!(requests.in_flight.len(), 1);
            for account in accounts..accounts + 31 {
                requests.announce(None, &session(account), &session(account));
            }
            let honest = "carol@example.com/desk";
            requests.announce(None, honest, ver);
            let mut waited = 0;
            while !requests.is_asked(honest) {
                requests.time_out_all();
                waited += 1;
            }
            assert_eq!(waited, rounds, "{accounts} accounts, {ver}");
        }
    }
}

#[test]
fn requests_for_one_hash_can_end_in_any_order() {
    let client = |index: usize| format!("c{index}@d{index}.example/desk");
    let late: [fn() -> Answer; 6] = [
        || learned("a"),
        || learned("b"),
        || TIMEOUT,
        || Answer::Failed(QueryOutcome::Error),
        || Answer::Withdrawn(None),
        || Answer::Withdrawn(Some(false)),
    ];
    for (cached, first, late) in [0, 8]
        .into_iter()
        .flat_map(|cached| [2, 3].map(|first| (cached, first)))
        .flat_map(|(cached, first)| late.map(|late| (cached, first, late)))
    {
        let mut requests = Requests::new(Limits {
            queries: 2,
            cached,
            ..Limits::DEFAULT
        });
        for index in 0..5 {
            let ver = ["x", "y", "v", "v", "v"][index];
            requests.announce(Some(&user(index)), &client(index), ver);
        }
        requests.end_first(TIMEOUT);
        requests.end_first(TIMEOUT);
        requests.announce(Some(&user(5)), &client(5), "v");
        assert_eq!(requests.asked, [0, 1, 2, 3].map(client));

        requests.end_of(&client(first), learned("a"));
        let told = |requests: &Requests| {
            let mut told = requests.told.clone();
            told.sort_unstable();
            told
        };
        let everyone = [2, 3, 4, 5].map(|index| format!("{}: a", client(index)));
        assert_eq!(told(&requests), everyone);
        assert_eq!(requests.bench.directory.in_flight(), 1);
        requests.announce(Some(&user(6)), &client(6), "w");
        requests.announce(Some(&user(7)), &client(7), "x");
        assert!(!requests.is_asked(&client(7)));

        let late = late();
        let is_withdrawn = matches!(late, Answer::Withdrawn(_));
        requests.end_of(&client(5 - first), late);
        assert_eq!(told(&requests), everyone);
        for index in 2..6 {
            let (account, client) = (user(index), client(index));
            let mut nodes = vec!["a".into(), "b".into()];
            let directory = &requests.bench.directory;
            directory.retain_wanted(&account, &client, &mut nodes);
            let kept: &[_] = if is_withdrawn && index == 5 - first {
                &[]
            } else {
                &["a".into()]
            };
            assert_eq!(nodes, kept);
        }
        requests.announce(Some(&user(8)), &client(8), "y");
        assert_eq!(requests.asked, [0, 1, 2, 3, 6, 7].map(client));
        if cached > 0 {
            let late = requests.bench.sight(Some(&user(9)), &client(9), Some("v"));
            let Sighting::Known(Some(nodes)) = late else {
                panic!("not known");
            };
            assert!(nodes.iter().eq(["a"]));
        }
    }
}

#[test]
fn a_request_that_fails_while_another_one_shares_the_answer_loses_nobody() {
    let client = |index: usize| format!("c{index}@d{index}.example/desk");
    for (cached, outcome) in [
        (0, QueryOutcome::Timeout),
        (0, QueryOutcome::Error),
        (8, QueryOutcome::Timeout),
        (8, QueryOutcome::Error),
    ] {
        let mut requests = Requests::new(Limits {
            queries: 2,
            cached,
            ..Limits::DEFAULT
        });
        let joined = 4 + BATCH;
        let everyone = 2..joined + 2;
        requests.announce(Some(&user(0)), &client(0), "x");
        requests.announce(Some(&user(1)), &client(1), "y");
        for index in 2..joined {
            requests.announce(Some(&user(index)), &client(index), "v");
        }
        requests.end_first(TIMEOUT);
        requests.end_first(TIMEOUT);
        for index in joined..joined + 2 {
            requests.announce(Some(&user(index)), &client(index), "v");
        }
        assert_eq!(requests.asked, [0, 1, 2, 3].map(client));

        let mut query = requests.in_flight.pop().unwrap();
        let reports = {
            let mut finish = pin!(query.finish(learned("a")));
            let mut context = Context::from_waker(Waker::noop());
            assert!(finish.as_mut().poll(&mut context).is_pending());
            requests.end_of(&client(2), Answer::Failed(outcome));
            for index in [2, joined, joined + 1] {
                assert!(requests.told.contains(&format!("{}: a", client(index))));
                assert!(!requests.is_asked(&client(index)));
            }
            block_on(finish)
        };
        for report in reports.iter().flatten().chain(&query.others.known) {
            requests.told.push(format!("{}: a", report.resource));
        }
        requests.time_out_all();
        requests.told.sort_unstable();
        let mut told: Vec<_> = everyone
            .map(|index| format!("{}: a", client(index)))
            .collect();
        told.sort_unstable();
        assert_eq!(requests.told, told);
    }
}

#[test]
fn a_failure_leaves_the_other_request_for_the_hash_alone() {
    let mut requests = Requests::new(Limits {
        queries: 2,
        ..Limits::DEFAULT
    });
    for (index, ver) in ["x", "y", "v", "v", "v"].into_iter().enumerate() {
        requests.announce(None, &session(index), ver);
    }
    requests.end_first(TIMEOUT);
    requests.end_first(TIMEOUT);
    requests.announce(None, &session(5), "v");
    requests.end_of(&session(2), Answer::Failed(QueryOutcome::Error));
    assert_eq!(requests.asked, [0, 1, 2, 3, 5].map(session));
    requests.end_of(&session(5), TIMEOUT);
    requests.end_of(&session(3), learned("a"));
    assert_eq!(
        requests.told,
        [3, 4].map(|index| format!("{}: a", session(index)))
    );
    requests.end_of(&session(4), TIMEOUT);
    assert_eq!(requests.told.len(), 2);
    assert!(requests.in_flight.is_empty());
}

#[test]
fn a_request_gives_way_to_another_client_once_its_time_is_up() -> TestResult {
    let mut test = Harness::with_limits(Limits {
        queries: 1,
        slot: Duration::from_nanos(1),
        ..Limits::DEFAULT
    })?;
    for (client, node) in [(DESK, "a"), (PHONE, "b"), ("carol@example.com/desk", "a")] {
        test.local(client, PresenceTransition::Initial, &sha1(&[node]))?;
    }
    test.answer(Err(DeliveryError));
    assert_eq!(
        test.requests(),
        [request_xml("example.com", PHONE, &ver(&["b"]))]
    );
    Ok(())
}

#[test]
fn a_client_that_waits_for_room_is_told_what_the_cache_knows_by_now() -> TestResult {
    let mut test = Harness::with_limits(Limits {
        queries: 1,
        ..Limits::DEFAULT
    })?;
    for (client, node) in [(DESK, "a"), (PHONE, "b")] {
        test.local(client, PresenceTransition::Initial, &sha1(&[node]))?;
    }
    test.directory.cache(&ver(&["b"]), "b");
    test.answer(Err(DeliveryError));
    assert_eq!(test.sink.take(), [format!("{PHONE}: b")]);
    assert!(test.requests().is_empty());
    Ok(())
}

#[test]
fn a_long_list_of_clients_is_told_in_turns_with_other_work() -> TestResult {
    const CLIENTS: usize = 3 * BATCH;
    let mut test = Harness::new()?;
    for index in 0..CLIENTS {
        test.local(&session(index), PresenceTransition::Initial, &sha1(&["a"]))?;
    }
    let told = Rc::new(RefCell::new(Vec::new()));
    let (sink, seen) = (Arc::clone(&test.sink), Rc::clone(&told));
    test.wire.spawner.spawn_local(async move {
        while seen.borrow().iter().sum::<usize>() < CLIENTS {
            seen.borrow_mut().push(sink.take().len());
            yield_to_runtime().await;
        }
    })?;
    test.answer_with(&features(&["a"]));
    assert!(told.borrow().iter().all(|told| *told <= BATCH));
    Ok(())
}

#[test]
fn answers_that_arrive_at_once_are_shared_in_turns_with_other_work() -> TestResult {
    let bob = ["a", "b", "c", "d"].map(|node| (BOB, node));
    let clients = [bob, ["e", "f", "g", "h"].map(|node| (DAVE, node))].concat();
    let mut test = Harness::new()?;
    test.subscribe(ALICE, BOB, SubscriptionState::To)?;
    test.subscribe(ALICE, DAVE, SubscriptionState::To)?;
    for (contact, node) in &clients {
        let available = ContactPresenceKind::Available;
        let jid = format!("{contact}/{node}");
        test.remote(ALICE, &jid, available, &sha1(&[node]))?;
    }
    test.subscribe(ALICE, BOB, SubscriptionState::Both)?;
    test.subscribe(ALICE, DAVE, SubscriptionState::Both)?;
    test.wire.full.set(true);
    test.publish("n")?;
    test.wire.full.set(false);
    test.publish("n")?;
    let asked: Vec<_> = test.wire.asked.borrow_mut().drain(..).collect();
    assert_eq!(asked.len(), 4);
    for Asked { xml, reply } in asked {
        let node = clients.iter().find(|(_, node)| xml.contains(&ver(&[node])));
        let answer = result(&features(&[node.unwrap().1]));
        reply.try_send(Ok(answer)).unwrap();
    }
    let known = Rc::new(RefCell::new(vec![0]));
    let (directory, seen) = (Arc::clone(&test.directory), Rc::clone(&known));
    test.wire.spawner.spawn_local(async move {
        while seen.borrow().last() != Some(&4) {
            let mut wanting = Vec::new();
            for (contact, node) in &clients {
                directory.wanting((ALICE, contact), node, None, &mut wanting);
            }
            seen.borrow_mut().push(wanting.len());
            yield_to_runtime().await;
        }
    })?;
    test.run();
    assert!(known.borrow().contains(&2), "{known:?}");
    Ok(())
}

#[test]
fn a_client_that_leaves_while_it_waits_is_not_asked() {
    let mut requests = Requests::new(Limits::DEFAULT);
    let client = |index: usize| format!("{ALICE}/{index}");
    for index in 0..10 {
        requests.announce(None, &client(index), &client(index));
    }
    let directory = Arc::clone(&requests.bench.directory);
    directory.end(ALICE, &client(4));
    requests.announce(None, &client(5), "changed");
    requests.bench.sight(None, &client(6), None);
    directory.end(ALICE, &client(7));
    requests.announce(None, &client(7), "again");
    requests.announce(None, &client(8), &client(8));
    let mut nodes = Vec::new();
    while let Some(query) = requests.in_flight.first() {
        nodes.push(query.target.node.replace(&format!("{CLIENT}#"), ""));
        requests.end_first(TIMEOUT);
    }
    let old = [0, 1, 2, 3, 8, 9].map(client);
    let expected = [&old[..], &["changed".into(), "again".into()]].concat();
    assert_eq!(nodes, expected);
    directory.forget(ALICE);
    assert!(directory.is_empty());
}

#[test]
fn a_deleted_account_leaves_no_client_that_waits() {
    let mut requests = Requests::new(Limits::DEFAULT);
    for index in 0..8 {
        let jid = format!("{ALICE}/{index}");
        requests.announce(None, &jid, &jid);
        let jid = format!("c{index}@remote.example/desk");
        requests.announce(Some(ALICE), &jid, "sha-1 of all");
        requests.announce(Some(ALICE), &format!("{jid}/2"), &jid);
    }
    let directory = Arc::clone(&requests.bench.directory);
    directory.forget(ALICE);
    let asked = requests.asked.len();
    for _ in 0..asked {
        requests.end_first(TIMEOUT);
    }
    assert_eq!(requests.asked.len(), asked);
    assert!(directory.is_empty());
}

#[test]
fn requests_that_are_dropped_leave_no_slot_behind() {
    let mut requests = Requests::new(Limits::DEFAULT);
    for index in 0..100 {
        requests.announce(None, &session(index), &format!("{}", index % 40));
    }
    requests.in_flight.clear();
    let directory = Arc::clone(&requests.bench.directory);
    assert_eq!(directory.in_flight(), 0);
    for index in 0..100 {
        directory.end(&user(index), &session(index));
    }
    assert!(directory.is_empty());
}

#[test]
fn the_domains_of_an_account_take_turns_and_so_do_the_contacts_of_a_domain() {
    let mut requests = Requests::new(Limits {
        account_queries: 1,
        ..Limits::DEFAULT
    });
    for jid in [
        "a@one.example/0",
        "a@one.example/1",
        "a@one.example/2",
        "b@one.example/0",
        "b@one.example/1",
        "c@two.example/0",
        "c@two.example/1",
    ] {
        requests.announce(Some(ALICE), jid, jid);
    }
    while !requests.in_flight.is_empty() {
        requests.end_first(TIMEOUT);
    }
    assert_eq!(
        requests.asked,
        [
            "a@one.example/0",
            "a@one.example/1",
            "c@two.example/0",
            "b@one.example/0",
            "c@two.example/1",
            "a@one.example/2",
            "b@one.example/1",
        ]
    );
}

#[test]
fn a_contact_that_the_account_no_longer_shares_its_presence_with_is_not_asked() -> TestResult {
    for (state, tracked) in [
        (SubscriptionState::To, true),
        (SubscriptionState::None, false),
    ] {
        let mut test = Harness::new()?;
        let clients = ["a", "b", "c", "d"].map(|node| (format!("{BOB}/{node}"), node));
        for (jid, node) in &clients {
            let available = ContactPresenceKind::Available;
            test.remote(ALICE, jid, available, &sha1(&[node]))?;
        }
        assert_eq!(test.requests().len(), 2);
        test.subscribe(ALICE, BOB, state)?;
        test.answer_with(&features(&["a"]));
        assert_eq!(test.requests().len(), 1);
        test.answer(Err(DeliveryError));
        assert!(test.requests().is_empty());
        for (jid, _) in &clients[2..] {
            assert_eq!(test.directory.is_available(ALICE, jid), tracked);
        }
        assert_eq!(test.sink.take().len(), 1);
        assert_eq!(test.sample(&queries("error")), 1);

        test.subscribe(ALICE, BOB, SubscriptionState::Both)?;
        let mut introduction = Introduction::default();
        test.directory.introduce(ALICE, BOB, "c", &mut introduction);
        assert_eq!(introduction.queries.len(), if tracked { 2 } else { 0 });
    }
    Ok(())
}

#[test]
fn a_contact_that_lost_its_subscription_starts_again_like_a_new_one() {
    let bench = Bench::new(Limits::DEFAULT);
    let ask = |ver: &str| bench.ask(Some(ALICE), BOB_DESK, ver).unwrap();
    ask("v").settle(learned("a"));
    let wanting = || {
        let mut found = Vec::new();
        let peer = (ALICE, BOB);
        bench.directory.wanting(peer, "a", None, &mut found);
        found.len()
    };
    let mut query = ask("w");
    assert_eq!(wanting(), 1);
    query.settle(Answer::Withdrawn(Some(false)));
    assert_eq!(wanting(), 0);

    let mut introduction = Introduction::default();
    bench
        .directory
        .introduce(ALICE, BOB, "a", &mut introduction);
    let mut query = introduction.queries.pop().unwrap();
    query.settle(Answer::Withdrawn(Some(false)));
    assert_eq!(ask("w").settle(learned("a")).unwrap().len(), 1);
    assert_eq!(bench.directory.take_owed(ALICE, BOB_DESK), None);
}

#[test]
fn a_contact_that_waits_for_the_answer_of_another_client_is_checked_before_it_is_asked()
-> TestResult {
    let mut test = Harness::new()?;
    test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
    let available = ContactPresenceKind::Available;
    test.remote(ALICE, BOB_DESK, available, &sha1(&["a"]))?;
    test.local(PHONE, PresenceTransition::Initial, &sha1(&["a"]))?;
    test.subscribe(ALICE, BOB, SubscriptionState::None)?;
    test.answer(Err(DeliveryError));
    assert!(!test.directory.is_available(ALICE, BOB_DESK));
    assert_eq!(
        test.requests(),
        [request_xml("example.com", PHONE, &ver(&["a"]))]
    );
    Ok(())
}

#[test]
fn a_contact_that_waited_and_was_never_asked_is_checked_after_a_new_hash_too() -> TestResult {
    for is_answered in [false, true] {
        let mut test = Harness::new()?;
        test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
        let available = ContactPresenceKind::Available;
        test.remote(ALICE, BOB_DESK, available, &sha1(&["a"]))?;
        if is_answered {
            test.answer_with(&features(&["a"]));
        }
        let earlier = test.requests();
        test.subscribe(ALICE, BOB, SubscriptionState::None)?;
        test.remote(ALICE, BOB_DESK, available, &sha1(&["b"]))?;
        assert_eq!(test.requests(), earlier);
        assert!(!test.directory.is_available(ALICE, BOB_DESK));
    }
    Ok(())
}

#[test]
fn a_contact_that_waited_is_checked_for_each_of_two_presences_in_a_row() -> TestResult {
    for (state, tracked) in [
        (SubscriptionState::To, true),
        (SubscriptionState::None, false),
    ] {
        let mut test = Harness::new()?;
        test.local(DESK, PresenceTransition::Initial, &sha1(&["a"]))?;
        let available = ContactPresenceKind::Available;
        test.remote(ALICE, BOB_DESK, available, &sha1(&["a"]))?;
        test.answer_with(&features(&["a"]));
        test.subscribe(ALICE, BOB, state)?;
        for node in ["b", "c"] {
            test.receive(ALICE, BOB_DESK, available, &sha1(&[node]))?;
        }
        test.run();
        assert!(test.requests().is_empty());
        assert_eq!(test.directory.is_available(ALICE, BOB_DESK), tracked);
        assert_eq!(test.wanting("a"), [DESK].map(Arc::from));
        test.remote(ALICE, BOB_DESK, available, &sha1(&["d"]))?;
        assert!(test.requests().is_empty());
    }
    Ok(())
}

/// Two of Bob's clients wait for the same hash and get a request each, the second one for `BOB/d`.
fn ask_two_that_waited(requests: &mut Requests) -> [Query; 2] {
    for (client, ver) in [("a", "a"), ("b", "b"), ("c", "v"), ("d", "v")] {
        requests.announce(Some(ALICE), &format!("{BOB}/{client}"), ver);
    }
    requests.end_first(TIMEOUT);
    requests.end_first(TIMEOUT);
    let asked = std::mem::take(&mut requests.in_flight);
    let asked: [Query; 2] = asked.try_into().ok().unwrap();
    assert!(asked.iter().all(|query| query.target.needs_check));
    asked
}

/// Whether the server would ask the resource for another hash without a look at the roster.
fn is_admitted(requests: &Requests, jid: &str) -> bool {
    let sighting = requests
        .bench
        .sight_as(Some(ALICE), jid, SHA_1, Some("other"), false);
    matches!(sighting, Sighting::Ask(query) if !query.target.needs_check)
}

#[test]
fn a_contact_that_waited_is_not_asked_unchecked_whatever_happens_during_the_check() {
    type Event = fn(&mut Requests, Query, &str);
    let events: [Event; 5] = [
        |_, other, _| drop(other),
        |requests, mut other, client| {
            other.settle(learned("a"));
            let wanted = &mut vec!["a".into()];
            requests
                .bench
                .directory
                .retain_wanted(ALICE, client, wanted);
            assert_eq!(wanted.len(), 1);
        },
        |requests, mut other, client| {
            other.settle(Answer::Failed(QueryOutcome::Error));
            requests.announce(Some(ALICE), client, "w");
            assert!(requests.in_flight[0].target.needs_check);
        },
        |requests, other, client| {
            requests.announce(Some(ALICE), client, "w");
            assert!(requests.in_flight.is_empty());
            drop(other);
        },
        |requests, _, client| {
            requests.bench.sight(Some(ALICE), client, None);
        },
    ];
    for (event, result) in events
        .into_iter()
        .flat_map(|event| [None, Some(false)].map(|result| (event, result)))
    {
        let mut requests = Requests::new(Limits::DEFAULT);
        let [mut checked, other] = ask_two_that_waited(&mut requests);
        let client = checked.target.to.clone();
        event(&mut requests, other, &client);
        checked.settle(Answer::Withdrawn(result));
        requests.in_flight.clear();
        assert_eq!(
            requests.bench.directory.is_available(ALICE, &client),
            result.is_some()
        );
        assert!(!is_admitted(&requests, &client));
    }
}

#[test]
fn a_roster_check_counts_for_the_time_before_it_began() {
    let client = &format!("{BOB}/c");
    let mut requests = Requests::new(Limits::DEFAULT);
    let [mut checked, mut other] = ask_two_that_waited(&mut requests);
    requests.announce(Some(ALICE), client, "w");
    checked.pass_check();
    other.settle(TIMEOUT);
    let asked = other.others.queries.pop().unwrap();
    assert_eq!(&*asked.target.to, client);
    assert!(asked.target.needs_check);
    asked.pass_check();
    checked.settle(TIMEOUT);
    assert!(is_admitted(&requests, client));
}

#[test]
fn an_old_roster_check_does_not_undo_a_newer_admission() {
    let client = &format!("{BOB}/c");
    let admissions: [fn(&mut Requests, &str); 4] = [
        |requests, client| {
            requests.announce(Some(ALICE), client, "w");
            requests.in_flight[0].pass_check();
        },
        |requests, client| {
            requests.bench.directory.end(ALICE, client);
            requests.announce(Some(ALICE), client, "w");
        },
        |requests, client| {
            requests.announce(Some(ALICE), client, "w");
            requests.end_first(Answer::Withdrawn(Some(false)));
            requests.announce(Some(ALICE), client, "x");
        },
        |requests, client| {
            requests.announce(Some(ALICE), client, "w");
            requests.end_first(Answer::Withdrawn(Some(false)));
            let mut introduction = Introduction::default();
            let directory = &requests.bench.directory;
            directory.introduce(ALICE, BOB, "n", &mut introduction);
            requests.send(introduction.queries);
        },
    ];
    for (admit, result) in admissions
        .into_iter()
        .flat_map(|admit| [None, Some(false)].map(|result| (admit, result)))
    {
        let mut requests = Requests::new(Limits::DEFAULT);
        let [mut checked, mut other] = ask_two_that_waited(&mut requests);
        other.settle(TIMEOUT);
        admit(&mut requests, client);
        assert!(requests.is_asked(client));
        checked.settle(Answer::Withdrawn(result));
        requests.end_of(client, learned("a"));
        assert_eq!(requests.told, [format!("{client}: a")]);
    }
}

#[test]
fn two_roster_checks_that_disagree_lead_to_another_one() {
    let client = &format!("{BOB}/c");
    let mut requests = Requests::new(Limits::DEFAULT);
    let [mut checked, mut other] = ask_two_that_waited(&mut requests);
    other.settle(TIMEOUT);
    requests.announce(Some(ALICE), client, "w");
    requests.in_flight[0].pass_check();
    checked.settle(Answer::Withdrawn(None));
    requests.end_of(client, TIMEOUT);
    assert!(requests.bench.directory.is_available(ALICE, client));
    assert!(!is_admitted(&requests, client));
}

#[test]
fn a_contact_whose_request_was_refused_is_checked_before_it_is_asked() -> TestResult {
    let mut test = Harness::new()?;
    let available = ContactPresenceKind::Available;
    test.wire.full.set(true);
    test.remote(ALICE, BOB_DESK, available, &sha1(&["a"]))?;
    test.wire.full.set(false);
    test.subscribe(ALICE, BOB, SubscriptionState::None)?;
    test.remote(ALICE, BOB_DESK, available, &sha1(&["b"]))?;
    assert!(test.requests().is_empty());
    assert!(!test.directory.is_available(ALICE, BOB_DESK));
    Ok(())
}

#[test]
fn a_contact_that_was_asked_after_it_waited_is_tracked_like_any_other() -> TestResult {
    let mut test = Harness::new()?;
    let available = ContactPresenceKind::Available;
    for node in ["a", "b", "c"] {
        let jid = format!("{BOB}/{node}");
        test.remote(ALICE, &jid, available, &sha1(&[node]))?;
    }
    for node in ["a", "b", "c"] {
        test.answer_with(&features(&[node]));
    }
    assert_eq!(test.sink.take().len(), 3);
    test.subscribe(ALICE, BOB, SubscriptionState::None)?;
    for node in ["a", "c"] {
        let jid = format!("{BOB}/{node}");
        test.remote(ALICE, &jid, available, &sha1(&[node, "z"]))?;
    }
    assert_eq!(test.requests().len(), 2);
    Ok(())
}

#[test]
fn clients_beside_the_places_of_refused_requests_are_asked_at_the_next_event() -> TestResult {
    let publish = |test: &mut Harness| test.publish("n");
    let announce = |test: &mut Harness| {
        test.local(DESK, PresenceTransition::Initial, &sha1(&["z"]))?;
        assert_eq!(test.requests().len(), 3);
        test.answer(Err(DeliveryError));
        Ok(())
    };
    let events: [fn(&mut Harness) -> TestResult; 2] = [publish, announce];
    for event in events {
        let mut test = Harness::new()?;
        test.subscribe(ALICE, BOB, SubscriptionState::To)?;
        for node in ["a", "b", "c", "d"] {
            let jid = format!("{BOB}/{node}");
            let available = ContactPresenceKind::Available;
            test.remote(ALICE, &jid, available, &sha1(&[node]))?;
        }
        test.subscribe(ALICE, BOB, SubscriptionState::Both)?;
        test.wire.full.set(true);
        test.publish("n")?;
        assert!(test.requests().is_empty());
        test.wire.full.set(false);
        event(&mut test)?;
        assert_eq!(test.requests().len(), 2);
    }
    Ok(())
}

#[test]
fn a_few_stanzas_do_not_move_the_same_clients_again_and_again() {
    const WAITING: usize = 200;
    const CYCLES: usize = 10;
    let mut requests = Requests::new(Limits::DEFAULT);
    let filler = |index: usize| format!("f@d{index}.example/desk");
    for index in 0..32 {
        requests.announce(Some(&user(index)), &filler(index), &filler(index));
    }
    let local = |index: usize| format!("mallory@example.com/{index}");
    requests.announce(None, &local(0), "v");
    for index in 0..WAITING {
        let jid = format!("c{index}@many.example/desk");
        requests.announce(Some(&user(1_000 + index)), &jid, "v");
    }
    for cycle in 0..CYCLES {
        for (asked, next) in [(0, 1), (1, 0)] {
            requests.announce(None, &local(next), "v");
            requests.end_of(&local(asked), Answer::Failed(QueryOutcome::Error));
        }
        requests.end_of(&filler(cycle), learned("a"));
        let fresh = filler(32 + cycle);
        requests.announce(Some(&user(cycle)), &fresh, &fresh);
    }
    let moved = requests.bench.sample(&queries("skipped"));
    assert!(moved <= (WAITING + CYCLES) as u64, "{moved} moves");
}

#[test]
fn limits_hold_and_nobody_waits_beside_free_room_whatever_happens() {
    let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
    let mut random = |below: usize| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed % below as u64) as usize
    };
    for round in 0..20 {
        let mut requests = Requests::new(Limits::DEFAULT);
        let (accounts, domains, vers) = (1 + random(60), 1 + random(6), 1 + random(400));
        let mut created = vec![0; accounts];
        for _ in 0..1_500 {
            let index = random(accounts);
            let account = user(1_000 * index + created[index]);
            let ver = format!("{}", random(vers));
            let jid = if random(3) == 0 {
                format!("{account}/{}", random(6))
            } else {
                format!("c{}@d{}.example/{}", random(4), random(domains), random(4))
            };
            let is_session = jid.starts_with(&account);
            match random(12) {
                0 => requests.bench.directory.end(&account, &jid),
                1 => {
                    requests.bench.directory.forget(&account);
                    created[index] += 1;
                }
                2..=4 if !requests.in_flight.is_empty() => {
                    let index = random(requests.in_flight.len());
                    let answer = match random(4) {
                        0 => learned(&ver),
                        1 => Answer::Failed(QueryOutcome::Error),
                        2 => Answer::Withdrawn(None),
                        _ => TIMEOUT,
                    };
                    requests.end(index, answer);
                }
                _ => requests.announce((!is_session).then_some(&*account), &jid, &ver),
            }
            assert!(requests.bench.directory.left_waiting().is_empty());
            assert_eq!(
                requests.bench.directory.in_flight(),
                requests.in_flight.len()
            );
        }
        for (index, created) in created.into_iter().enumerate() {
            let account = user(1_000 * index + created);
            requests.bench.directory.forget(&account);
        }
        while !requests.in_flight.is_empty() {
            requests.end_first(TIMEOUT);
        }
        assert!(requests.bench.directory.is_empty(), "round {round}");
    }
}

#[test]
fn presence_with_the_same_capabilities_keeps_the_turn_of_a_client_that_waits() {
    let mut requests = Requests::new(Limits { queries: 1, ..TINY });
    for index in 0..4 {
        requests.announce(None, &session(index), &format!("{index}"));
    }
    for index in [1, 2, 1] {
        requests.announce(None, &session(index), &format!("{index}"));
    }
    while !requests.in_flight.is_empty() {
        requests.end_first(TIMEOUT);
    }
    assert_eq!(requests.asked, [0, 1, 2, 3].map(session));
    assert_eq!(requests.bench.sample(&queries("skipped")), 3);
}

#[test]
fn a_request_that_holds_the_order_of_the_server_goes_on_while_clients_are_told() -> TestResult {
    const CLIENTS: usize = 12 * BATCH;
    for (is_telling, most_told) in [(false, 0), (true, CLIENTS / 2)] {
        let mut test = Harness::new()?;
        let initial = PresenceTransition::Initial;
        for (client, node) in [("0", "v"), ("1", "x"), ("2", "y"), ("3", "z")] {
            test.local(&format!("{ALICE}/{client}"), initial, &sha1(&[node]))?;
        }
        let carol = "carol@example.com/desk";
        test.local(carol, initial, &sha1(&["v"]))?;
        let available = ContactPresenceKind::Available;
        test.remote(ALICE, BOB_DESK, available, &sha1(&["v"]))?;
        let last = format!("{ALICE}/4");
        test.local(&last, initial, &sha1(&["n"]))?;
        test.answer(Err(DeliveryError));
        for index in 0..CLIENTS {
            test.local(&session(index), initial, &sha1(&["n"]))?;
        }

        let (done, reading) = async_channel::bounded(1);
        *test.wire.reading.borrow_mut() = Some((BOB_DESK.into(), reading));
        let asked = test.take_request(carol);
        asked.reply.try_send(Err(DeliveryError)).unwrap();
        test.run();
        assert!(test.wire.order.try_lock().is_none());
        let asked = test.take_request(&last);
        let answer = result(&features(&["n"]));
        asked.reply.try_send(Ok(answer)).unwrap();
        let (sink, order) = (Arc::clone(&test.sink), Rc::clone(&test.wire.order));
        test.wire.spawner.spawn_local(async move {
            let told = || sink.0.lock().len();
            while is_telling && told() == 0 {
                yield_to_runtime().await;
            }
            done.try_send(()).unwrap();
            let _order = order.lock().await;
            assert!(told() <= most_told, "{}", told());
        })?;
        test.run();
        assert_eq!(test.sink.take().len(), CLIENTS + 1);
    }
    Ok(())
}
